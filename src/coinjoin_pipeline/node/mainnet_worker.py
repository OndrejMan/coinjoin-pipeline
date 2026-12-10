"""What every job of a mainnet synchronization shares: its settings, the working dataset and
its lock, containers, Bitcoin Core, Dumplings and the single backups in S3.

The jobs themselves are ``mainnet_jobs``; ``mainnet_runtime`` runs one of them. Standard
library only and Python 3.8 syntax, like every module a PBS job ships.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:  # TypeGuard needs Python 3.10; the PBS node never evaluates annotations.
    from typing import TypeGuard

from exporters.artifact_paths import INDEX_MANIFEST_COPY, pbs_marker

from coinjoin_pipeline.node.apptainer import MISSING_RUNTIME, alias_binds, exec_command, find_runtime
from coinjoin_pipeline.node.index_store import MEMBERS as INDEX_MEMBERS
from coinjoin_pipeline.node.index_store import PBS_JOB_ID, pbs_job_ended
from coinjoin_pipeline.node.index_store import inventory as index_inventory
from coinjoin_pipeline.node.index_store import multijob_home, usage_report, utc_now
from coinjoin_pipeline.node.s5client import SHA256, S5Client, S5Error, new_staging, stream_sha256

# Core spans methods; cleanup below owns its lifetime rather than a single local with block.
# pylint: disable=consider-using-with


# Free-form JSON documents: manifests, progress records, Core RPC answers.
JsonObject = dict

# How long an offline Core must keep the same tip before Dumplings pins its height.
CORE_SETTLE_SECONDS = 10
# How often ResourceSampler records the job's memory besides every progress report.
SAMPLE_SECONDS = 30
# The processes whose own memory the sampler records, by their /proc name.
SAMPLED_PROCESSES = ("bitcoind", "dotnet")


class PbsResources(TypedDict):
    ncpus: int
    mem: str


class Settings(TypedDict, total=False):
    """settings.json, written by mainnet_sync.render_sync for one job."""

    run_id: str
    root: str
    index_dir: str
    log_root: str
    network: str
    scan_start_height: int | None
    target_height: int | None
    state_uri: str
    backup_uri: str
    blocks_uri: str
    dumplings_uri: str
    rebuild: list[str]
    index_backup_uri: str
    endpoint: str
    credentials: str
    profile: str
    core_image: str
    dumplings_image: str
    blocksci_image: str
    dbcache_mb: int
    reorg_reserve: int
    poll_seconds: float
    pbs_resources: PbsResources
    sync_stages: list[str]
    measure_download: bool
    walltime_seconds: int
    clear_after_sync: bool
    notebook_root: str | None
    # restore and blocksci write the index, the checkpoint reads it; producer leaves it alone.
    index_lock: str | None
    index_lock_seconds: int


CHUNK = 8 * 1024 * 1024
# The lists compared by a Dumplings version (exporters.version_rows.SCANNER_FILES).
SCANNER_LISTS = ("Wasabi2CoinJoins.txt", "WasabiCoinJoins.txt", "SamouraiCoinJoins.txt", "OtherCoinJoins.txt")


# The parser's resume point; its bytes tie an index to one Core block directory.
RESUME_CHECKPOINT = "parsed/parser/blockList.dat.resume.json"


def read_json(path: Path) -> JsonObject:
    return json.loads(path.read_text())


def is_count(value: object) -> TypeGuard[int]:
    """A plain non-negative integer; JSON booleans do not count."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def is_sha256(value: object) -> bool:
    return isinstance(value, str) and SHA256.fullmatch(value) is not None


def file_sizes(root: Path) -> dict[str, int]:
    """Relative path -> size of every regular file below root."""
    return {str(path.relative_to(root)): path.stat().st_size for path in sorted(root.rglob("*")) if path.is_file()}


def scanner_hashes(scanner: Path) -> dict[str, str]:
    """Fingerprint the detection lists so a reader can check even equal-sized replacements."""
    hashes = {}
    for name in SCANNER_LISTS:
        path = scanner / name
        if path.is_file():
            with path.open("rb") as stream:
                hashes[name] = stream_sha256(stream)
    return hashes


def megabytes_per_second(size: int, seconds: float) -> float:
    return round(size / 1e6 / max(seconds, 0.001), 1)


def last_line(path: Path, limit: int = 400) -> str:
    """The last non-empty line of a component log, so a failure names its cause and not just the file."""
    try:
        with path.open("rb") as handle:
            handle.seek(max(0, handle.seek(0, os.SEEK_END) - 8192))
            lines = [line.strip() for line in handle.read().decode("utf-8", "replace").splitlines() if line.strip()]
    except OSError:
        return ""
    return lines[-1][:limit] if lines else ""


def atomic_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w") as handle:
        json.dump(value, handle, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)


def scanner_complete(scanner: Path, height: int) -> None:
    if int((scanner / "LastProcessedBlockHeight.txt").read_text()) != height:
        raise ValueError("Dumplings did not reach the frozen Core height")
    # Missing evidence is a failure too, not an empty misses list.
    for name in ("Checkpoint.txt", "Tx0Candidates.txt", "Tx0CandidateMisses.txt", "ChainCheckpoint.json"):
        if not (scanner / name).is_file():
            raise ValueError(f"Dumplings recovery state is missing {name}")
    if (scanner / "Tx0CandidateMisses.txt").read_text().strip():
        raise ValueError("Dumplings has unresolved Tx0 candidates; publication/pruning refused")
    lines = (scanner / "Checkpoint.txt").read_text().splitlines()
    if not lines or int(lines[0]) != height:
        raise ValueError("Dumplings checkpoint and published height disagree")
    lengths = {}
    for line in lines[1:]:
        name, size = line.rsplit(" ", 1)
        if Path(name).name != name or int(size) < 0 or name in lengths:
            raise ValueError("Invalid Dumplings checkpoint file list")
        lengths[name] = int(size)
        path = scanner / name
        if (path.stat().st_size if path.is_file() else 0) != int(size):
            raise ValueError("Dumplings checkpoint file length mismatch: " + name)
    if not {"Tx0Candidates.txt", "Tx0CandidateMisses.txt"} <= lengths.keys():
        raise ValueError("Dumplings checkpoint has no Tx0 recovery state")
    anchor = read_json(scanner / "ChainCheckpoint.json")
    if anchor.get("height") != height or not is_sha256(anchor.get("hash")):
        raise ValueError("Dumplings checkpoint has no matching chain anchor")


def cgroup_memory(proc: Path = Path("/proc/self/cgroup"), root: Path = Path("/sys/fs/cgroup")) -> dict[str, int]:
    """This job's cgroup memory: anon (without the page cache PBS's mem counts), file and limit.

    cgroup v1 names the memory controller on its own line; v2 has the single line ``0::``.
    Missing values are left out, so a job outside a memory cgroup reports nothing.
    """
    try:
        lines = proc.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    paths: dict[str, str] = {}
    for line in lines:
        parts = line.split(":", 2)
        if len(parts) == 3:
            for controller in parts[1].split(",") if parts[1] else [""]:
                paths[controller] = parts[2]
    if "memory" in paths:
        directory = root / "memory" / paths["memory"].lstrip("/")
        keys, limit = {"total_rss": "anon", "total_cache": "file"}, "memory.limit_in_bytes"
    elif "" in paths:
        directory = root / paths[""].lstrip("/")
        keys, limit = {"anon": "anon", "file": "file"}, "memory.max"
    else:
        return {}
    values: dict[str, int] = {}
    try:
        for row in (directory / "memory.stat").read_text(encoding="utf-8").splitlines():
            name, _, value = row.partition(" ")
            if name in keys:
                values[keys[name]] = int(value)
    except (OSError, ValueError):
        return {}
    try:
        text = (directory / limit).read_text(encoding="utf-8").strip()
        if text.isdigit():
            values["limit"] = int(text)
    except OSError:
        pass
    return values


def cgroup_anon_bytes(proc: Path = Path("/proc/self/cgroup"), root: Path = Path("/sys/fs/cgroup")) -> int | None:
    """Anonymous memory of this job's cgroup, without the page cache that PBS's mem counts."""
    return cgroup_memory(proc, root).get("anon")


def process_memory(
    names: Sequence[str] = SAMPLED_PROCESSES, proc: Path = Path("/proc"), root: int | None = None
) -> dict[str, dict[str, int]]:
    """RssAnon and RssFile in bytes, summed over this job's processes of each name.

    Only descendants of ``root`` (this worker by default) count: a PBS node runs other jobs,
    which may run a bitcoind or a Dumplings of their own.
    """
    root = os.getpid() if root is None else root
    parents: dict[int, int] = {}
    candidates: list[tuple[int, str, dict[str, str]]] = []
    for status in proc.glob("[0-9]*/status"):
        try:
            fields = dict(
                line.split(":", 1) for line in status.read_text(encoding="utf-8").splitlines() if ":" in line
            )
            pid, parent = int(status.parent.name), int(fields.get("PPid", "0").strip() or 0)
        except (OSError, ValueError):
            continue
        parents[pid] = parent
        name = fields.get("Name", "").strip()
        if name in names:
            candidates.append((pid, name, fields))

    def descends(pid: int) -> bool:
        seen = set()
        while pid not in seen and pid > 1:
            if pid == root:
                return True
            seen.add(pid)
            pid = parents.get(pid, 0)
        return False

    totals: dict[str, dict[str, int]] = {}
    for pid, name, fields in candidates:
        if not descends(pid):
            continue
        entry = totals.setdefault(name, {"rss_anon": 0, "rss_file": 0, "processes": 0})
        entry["processes"] += 1
        for key, field in (("rss_anon", "RssAnon"), ("rss_file", "RssFile")):
            value = fields.get(field, "").split()
            if value and value[0].isdigit():
                entry[key] += int(value[0]) * 1024
    return totals


class ResourceSampler:
    """Record the job's memory: the cgroup's and Core's and Dumplings' own.

    It samples every SAMPLE_SECONDS and at every progress report, so a short phase is measured
    too. One JSON line per sample goes to ``resources.jsonl`` beside the component logs, with
    the job's phase and the heights it last reported; the peaks per phase go into its progress
    (``memory_peaks``). PBS's mem counts the page cache as well and overstates the need.
    """

    def __init__(self, worker: Worker, interval: float = SAMPLE_SECONDS) -> None:
        self.worker = worker
        self.interval = interval
        self.peaks: dict[str, dict[str, int]] = {}
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, name="resource-sampler", daemon=True)
        self.lock = threading.Lock()

    def sample(self) -> JsonObject:
        worker = self.worker
        record: JsonObject = {
            "t": utc_now(),
            "phase": worker.phase,
            "height": worker.last_height,
            "cgroup": cgroup_memory(),
            "processes": process_memory(),
        }
        try:
            record["dumplings_height"] = int((worker.dumps / "Scanner/LastProcessedBlockHeight.txt").read_text())
        except (OSError, ValueError):
            pass
        values = {f"cgroup_{key}": value for key, value in record["cgroup"].items() if key != "limit"}
        for name, entry in record["processes"].items():
            values[f"{name}_rss_anon"] = entry["rss_anon"]
            values[f"{name}_rss_file"] = entry["rss_file"]
        with self.lock:
            peaks = self.peaks.setdefault(worker.phase or "start", {})
            for key, value in values.items():
                peaks[key] = max(peaks.get(key, 0), value)
        return record

    def record(self) -> None:
        """Take one sample and append it to resources.jsonl; a failure is only reported."""
        try:
            record = self.sample()
            with self.lock:
                self.worker.logs.mkdir(parents=True, exist_ok=True)
                with (self.worker.logs / "resources.jsonl").open("a", encoding="utf-8") as log:
                    log.write(json.dumps(record) + "\n")
        except OSError as error:
            print(f"Resource sample failed: {error}", file=sys.stderr, flush=True)

    def run(self) -> None:
        while True:
            self.record()
            if self.stop.wait(self.interval):
                return

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout=10)

    def snapshot(self) -> dict[str, dict[str, int]]:
        with self.lock:
            return {phase: dict(values) for phase, values in self.peaks.items()}


@contextmanager
def stopped_core(datadir: Path) -> Iterator[None]:
    # A running Core holds a POSIX write lock on .lock: the shared lock fails while one
    # runs, and while it is held no Core can start and open the datadir mid-backup.
    with (datadir / ".lock").open("rb") as handle:
        fcntl.lockf(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
        if (datadir / ".cookie").exists():
            raise ValueError("Core still has an RPC cookie; checkpoint refused")
        yield


def resume_file(index: Path, blocks: Path) -> int:
    checkpoint = read_json(index / RESUME_CHECKPOINT)
    number = checkpoint.get("file_number")
    if checkpoint.get("schema_version") != 1 or not is_count(number):
        raise ValueError("Invalid BlockSci parser resume checkpoint")
    source = blocks / f"blk{number:05d}.dat"
    offset, size = checkpoint.get("data_offset"), checkpoint.get("block_size")
    if not is_count(offset) or not is_count(size) or offset < 8 or size < 80:
        raise ValueError("Invalid BlockSci parser resume offset")
    if not source.is_file() or source.stat().st_size < offset + size:
        raise ValueError("BlockSci parser resume file is missing or truncated")
    return number


# The resume bytes of the parser, recorded in the index manifest and the Core checkpoint.
SIGNATURE_KEYS = ("resume_file_number", "resume_file_prefix_size", "resume_file_prefix_sha256")


def resume_signature(index: Path, blocks: Path) -> dict[str, object]:
    number = resume_file(index, blocks)
    checkpoint = read_json(index / RESUME_CHECKPOINT)
    end = checkpoint["data_offset"] + checkpoint["block_size"]
    remaining, digest = end, hashlib.sha256()
    with (blocks / f"blk{number:05d}.dat").open("rb") as handle:
        while remaining:
            chunk = handle.read(min(remaining, CHUNK))
            if not chunk:
                raise ValueError("Parser resume source was truncated while hashing")
            remaining -= len(chunk)
            digest.update(chunk)
    return {
        "resume_file_number": number,
        "resume_file_prefix_size": end,
        "resume_file_prefix_sha256": digest.hexdigest(),
    }


class Worker:
    def __init__(self, settings: Settings, work: Path) -> None:
        self.c = settings
        self.work = work
        self.root = Path(settings["root"])
        self.network = settings.get("network", "bitcoin")
        self.chain = "regtest" if self.network == "bitcoin_regtest" else "main"
        self.datadir = self.root / "bitcoin"
        self.core_dir = self.datadir / "regtest" if self.chain == "regtest" else self.datadir
        self.scan_start = settings.get("scan_start_height") or (1 if self.chain == "regtest" else 336861)
        self.dumps = self.root / "dumplings"
        self.archive_state = self.root / "archive-state"
        # Left by a restore that brought pruned block files back; the producer reindexes Core.
        self.reindex_marker = self.root / "core-reindex.json"
        self.index = Path(settings["index_dir"])
        self.run_id = settings["run_id"]
        # One synchronization's state: each run replaces the previous one, only its logs stay.
        self.run = self.root / "sync"
        self.active = self.root / ".sync-active"
        self.remote = settings["state_uri"].rstrip("/")
        self.storage = S5Client(settings["endpoint"], settings["credentials"], settings["profile"])
        self.core: subprocess.Popen | None = None
        self.children: list[subprocess.Popen] = []
        # Manifest URI -> sizes of the backups this job uploaded, for done.json.
        self.uploaded: dict[str, JsonObject] = {}
        self.port: int | None = None
        self.stage = ""
        self.container = find_runtime()
        # What the last progress report said, for the resource samples.
        self.phase = ""
        self.last_height: object = None
        self.sampler: ResourceSampler | None = None

    def publish_json(self, uri: str, value: object) -> None:
        path = self.work / "publish.json"
        atomic_json(path, value)
        self.storage.copy(path, uri)

    def progress(
        self,
        phase: str,
        current: float | None = None,
        total: float | None = None,
        state: str = "running",
        **extra: object,
    ) -> None:
        percent = None if total is None or current is None or total <= 0 else round(min(100, 100 * current / total), 2)
        self.phase = phase
        self.last_height = extra.get("height", self.last_height)
        if self.sampler is not None:
            # Every report samples too, so a phase shorter than the interval is measured.
            self.sampler.record()
            extra = {**extra, "memory_peaks": self.sampler.snapshot()}
        value = {
            "run_id": self.run_id,
            "stage": self.stage,
            "phase": phase,
            "state": state,
            "current": current,
            "total": total,
            "percent": percent,
            "updated_at": utc_now(),
            **extra,
        }
        atomic_json(self.run / f"{self.stage}.json", value)
        self.publish_json(f"{self.remote}/{self.stage}.json", value)
        print(json.dumps(value), flush=True)

    def owns_dataset(self) -> bool:
        try:
            return read_json(self.active / "owner.json").get("run_id") == self.run_id
        except (OSError, ValueError):
            return False

    def acquire_dataset(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        # mkdir is atomic on the shared filesystem. No expiry guesses across queue waits.
        try:
            self.active.mkdir()
        except FileExistsError:
            holder = self.release_ended_dataset()
            if holder is None:
                try:
                    self.active.mkdir()
                except FileExistsError:
                    holder = "another job, which took it first"
            if holder is not None:
                raise RuntimeError(f"The working dataset is locked by {holder}; {self.active} stays") from None
            # That job's Core died with it; its cookie would make the Lab's cleanup refuse.
            (self.core_dir / ".cookie").unlink(missing_ok=True)
        atomic_json(self.active / "owner.json", {"run_id": self.run_id, "job_id": os.environ.get("PBS_JOBID")})

    def dataset_owner(self, lock: Path) -> str | None:
        try:
            job = read_json(lock / "owner.json").get("job_id")
        except (OSError, ValueError, AttributeError):
            return None
        return job if isinstance(job, str) and PBS_JOB_ID.fullmatch(job) else None

    def release_ended_dataset(self) -> str | None:
        """Set aside a lock whose PBS job has ended: None once it is, else who holds it.

        A job PBS kills (out of memory, walltime, node failure) never releases its lock, and
        afterok cancels the rest of its chain, so the next synchronization meets it. PBS must
        report the owner ended or unknown; a lock of this very job is a rerun's previous
        attempt. The lock is kept as .sync-active.ended-<job>-<run> for an audit.
        """
        job = self.dataset_owner(self.active)
        if job is None:
            return "a lock without a PBS job"
        ended = job == os.environ.get("PBS_JOBID") or pbs_job_ended(job)
        if ended is not True:
            return f"PBS job {job}, which is {'still queued or running' if ended is False else 'not answered for'}"
        kept = self.active.with_name(f"{self.active.name}.ended-{job.split('.')[0]}-{self.run_id}")
        try:
            self.active.rename(kept)
        except FileNotFoundError:
            return "another job, which released it first"
        if self.dataset_owner(kept) != job:
            # Another job took the lock between the check and the rename: give it back.
            kept.rename(self.active)
            return "another job"
        print(f"Released the dataset lock of ended PBS job {job}; it is kept in {kept}", flush=True)
        return None

    def release_dataset(self) -> None:
        if self.owns_dataset():
            shutil.rmtree(self.active)

    def complete(self, value: JsonObject) -> None:
        """Publish this job's .done marker, which releases its PBS dependents, and free the dataset."""
        self.publish_json(f"{self.remote}/{pbs_marker('mainnet-' + self.stage, 'done')}", value)
        self.release_dataset()

    def index_matches_inventory(self) -> bool:
        return (self.index / "files.txt").read_text() == index_inventory(self.index)

    def reset_state(self) -> None:
        """Clear the previous synchronization's state; its logs stay under logs/<run-id>/."""
        stages = self.c["sync_stages"]
        # <stage>.json is each job's progress; restore.json also says what the restore did.
        names = ("ready.json", "done.json", INDEX_MANIFEST_COPY, *(f"{stage}.json" for stage in stages))
        for name in (*names, *(f"{stage}.quiescent" for stage in stages if stage != self.stage)):
            (self.run / name).unlink(missing_ok=True)
        for name in names:
            self.storage.remove(f"{self.remote}/{name}")
        for stage in stages:
            for outcome in ("done", "failed"):
                self.storage.remove(f"{self.remote}/{pbs_marker('mainnet-' + stage, outcome)}")

    def container_command(
        self,
        image: str,
        *args: object,
        cwd: Path | None = None,
        readonly: bool = False,
        index_writable: bool = False,
        environment: dict[str, str] | None = None,
        binds: Sequence[str] = (),
    ) -> list[str]:
        """The dataset, the job directory and, for BlockSci, the index are bound at their own paths."""
        if self.container is None:
            raise RuntimeError(MISSING_RUNTIME)
        mounts = [*alias_binds(self.root, "ro" if readonly else "rw"), *alias_binds(self.work)]
        if self.index.exists() and image == self.c["blocksci_image"]:
            mounts += alias_binds(self.index, "rw" if index_writable else "ro")
        return exec_command(
            self.container,
            image,
            args,
            binds=[*mounts, *binds],
            environment=[f"{key}={value}" for key, value in (environment or {}).items()],
            cleanenv=True,
            pwd=cwd,
        )

    def run_command(self, command: list[str], name: str, poll: Callable[[], None] | None = None) -> subprocess.Popen:
        self.logs.mkdir(parents=True, exist_ok=True)
        with (self.logs / f"{name}.log").open("ab") as log:
            process = subprocess.Popen(
                command, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True
            )
            self.children.append(process)
            while process.poll() is None:
                if poll:
                    poll()
                time.sleep(self.c["poll_seconds"])
            if process.returncode:
                path = self.logs / f"{name}.log"
                raise RuntimeError(f"{name} exited with {process.returncode}: {last_line(path)} (see {path})")
        return process

    @property
    def logs(self) -> Path:
        """Small component logs live on the filesystem shared with the frontend."""
        return Path(self.c["log_root"]) / f"mainnet-{self.stage}"

    def rpc(self, method: str, *args: str) -> object:
        command = self.container_command(
            self.c["core_image"],
            "bitcoin-cli",
            f"-datadir={self.datadir}",
            f"-chain={self.chain}",
            f"-conf={self.work / 'bitcoin.conf'}",
            f"-rpcport={self.port}",
            "-rpcclienttimeout=15",
            method,
            *args,
        )
        output = subprocess.run(
            command, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=25
        ).stdout
        try:
            return json.loads(output)
        except ValueError:
            return output.strip()

    def rpc_info(self, method: str) -> JsonObject:
        """An RPC that answers with an object, such as getblockchaininfo."""
        value = self.rpc(method)
        if not isinstance(value, dict):
            raise ValueError(f"Core {method} did not return an object")
        return value

    def core_command(self, offline: bool, dbcache_mb: int | None = None, extra: Sequence[str] = ()) -> list[str]:
        """bitcoind for this dataset on a fresh local RPC port, after the dataset checks."""
        self.core_dir.mkdir(parents=True, exist_ok=True)
        xor = self.core_dir / "blocks/xor.dat"
        if xor.exists() and any(xor.read_bytes()):
            raise ValueError("Existing XOR block files are incompatible with BlockSci; migrate them explicitly")
        if any(path.name != "chainstate" for path in self.core_dir.glob("chainstate*")):
            raise ValueError("Multiple chainstates require an explicit migration before checkpointing")
        (self.work / "bitcoin.conf").write_text("")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        return self.container_command(
            self.c["core_image"],
            "bitcoind",
            f"-datadir={self.datadir}",
            f"-chain={self.chain}",
            *(["-fastprune=1"] if self.chain == "regtest" else []),
            f"-conf={self.work / 'bitcoin.conf'}",
            "-server=1",
            "-daemon=0",
            "-listen=0",
            "-prune=1",
            "-txindex=0",
            "-blocksxor=0",
            "-disablewallet=1",
            "-rpcbind=127.0.0.1",
            "-rpcallowip=127.0.0.1",
            f"-rpcport={self.port}",
            f"-dbcache={dbcache_mb or self.c['dbcache_mb']}",
            f"-networkactive={0 if offline or self.chain == 'regtest' else 1}",
            *extra,
        )

    def launch_core(self, command: list[str]) -> subprocess.Popen:
        self.logs.mkdir(parents=True, exist_ok=True)
        with (self.logs / f"core-{self.stage}.log").open("ab") as log:
            self.core = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        return self.core

    def start_core(self, offline: bool, dbcache_mb: int | None = None) -> JsonObject:
        core = self.launch_core(self.core_command(offline, dbcache_mb))
        while core.poll() is None:
            try:
                info = self.rpc_info("getblockchaininfo")
                if info.get("chain") != self.chain or info.get("automatic_pruning") is not False:
                    raise ValueError("Core must use the configured network and manual pruning")
                if self.rpc("getindexinfo"):
                    raise ValueError("The synchronization dataset must have txindex and optional indexes disabled")
                return info
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                self.progress("core-startup")
                time.sleep(self.c["poll_seconds"])
        raise RuntimeError(f"Core failed to start: {last_line(self.logs / f'core-{self.stage}.log')}")

    def reindex_core(self, dbcache_mb: int | None = None) -> None:
        """Rebuild Core's block index and chainstate offline from the block files on disk.

        Block files restored from the archive are unknown to the block index of a pruned
        Core. With -stopafterblockimport Core exits by itself once every file is imported
        and the chain connected, so a clean exit marks the end of the reindex.

        In prune mode -reindex first deletes every block file after a gap in the numbering
        (CleanupBlockRevFiles in Core 29.1), unarchived ones included, so a gap stops it here.
        """
        numbers = sorted(int(path.name[3:8]) for path in (self.core_dir / "blocks").glob("blk?????.dat"))
        missing = next((index for index, number in enumerate(numbers) if number != index), None)
        if missing is not None:
            raise ValueError(
                f"blk{missing:05d}.dat is missing, and Core's -reindex in prune mode would delete every "
                "block file after it; restore the missing files from the block archive first"
            )
        core = self.launch_core(self.core_command(True, dbcache_mb, extra=("-reindex", "-stopafterblockimport")))
        while core.poll() is None:
            try:
                info = self.rpc_info("getblockchaininfo")
                self.progress("core-reindex", info.get("blocks"), info.get("headers"), height=info.get("blocks"))
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired, ValueError):
                self.progress("core-reindex")
            time.sleep(self.c["poll_seconds"])
        self.core = None
        if core.returncode != 0:
            raise RuntimeError(f"Core reindex failed: {last_line(self.logs / f'core-{self.stage}.log')}")

    def stop_core(self, *, require_clean_exit: bool = True) -> None:
        if self.core is None:
            return
        if self.core.poll() is None:
            self.rpc("stop")
        # A checkpoint is forbidden until bitcoind has fully flushed and exited.
        code = self.core.wait(timeout=600)
        self.core = None
        if require_clean_exit and code != 0:
            raise RuntimeError("Core did not shut down cleanly")

    def archive(self, prune: bool = False, height: int = 0, number: int = 0) -> None:
        # Bitcoin Core 29.1 refuses pruning before these network thresholds.
        # The regtest worker starts Core with -fastprune.
        if prune and height < (100 if self.chain == "regtest" else 100000):
            print("Historical test chain is too short for Core pruning; retaining all blocks", flush=True)
            return
        wrapper = self.work / "archive-bitcoin-cli"
        wrapper.write_text(
            "#!/bin/sh\nexec bitcoin-cli -chain="
            + self.chain
            + " -conf="
            + shlex.quote(str(self.work / "bitcoin.conf"))
            + ' "$@"\n'
        )
        wrapper.chmod(0o700)
        command = self.container_command(
            self.c["core_image"],
            "bitcoin-block-archive",
            "--bitcoin-cli",
            wrapper,
            "--block-dir",
            self.core_dir / "blocks",
            "--state-dir",
            self.archive_state,
            "--bitcoin-datadir",
            self.datadir,
            "--rpc-port",
            self.port,
            "--destination",
            self.c["blocks_uri"],
            "--endpoint",
            self.c["endpoint"],
            "--profile",
            self.c["profile"],
            "--credentials",
            self.c["credentials"],
            "--rpc-timeout",
            "120",
            # Credentials are bound only to the archiver, never copied into the dataset.
            binds=alias_binds(self.c["credentials"], "ro"),
        )
        if prune:
            ceiling = self.work / "prune-ceiling.txt"
            ceiling.write_text(str(max(0, height - self.c["reorg_reserve"])))
            command += ["--prune-only", "--prune-ceiling-file", str(ceiling), "--prune-retain-from-file", str(number)]
        self.run_command(command, "pruning" if prune else "archiver")

    def backup(self, root: Path, members: Sequence[str], prefix: str, metadata: JsonObject, name: str) -> str:
        """Replace the single backup under prefix (s5client.replace_backup); its manifest URI."""
        manifest = self.storage.replace_backup(
            root, members, prefix, name, {**metadata, "run_id": self.run_id}, self.c["pbs_resources"]["ncpus"]
        )
        manifest_uri = prefix.rstrip("/") + "/manifest.json"
        self.uploaded[manifest_uri] = {key: manifest[key] for key in ("archive_size", "member_bytes")}
        return manifest_uri

    def publish_dumplings(self, height: int) -> str:
        """Mirror Scanner/ incrementally; manifest.json, written last, makes the copy readable.

        Only changed files travel. The copy is checked by object sizes, never read back.
        """
        scanner = self.dumps / "Scanner"
        scanner_complete(scanner, height)
        prefix = self.c["dumplings_uri"].rstrip("/")
        manifest_uri = prefix + "/manifest.json"
        files = file_sizes(scanner)
        self.storage.remove(manifest_uri)
        self.progress("dumplings-backup")
        self.storage.run("sync", "--delete", str(scanner) + "/", prefix + "/Scanner/", check=True, timeout=6 * 3600)
        if self.storage.sizes(prefix + "/Scanner/") != files:
            raise ValueError("The Dumplings copy in S3 does not match Scanner/")
        manifest = {
            "run_id": self.run_id,
            "last_processed_height": height,
            "files": files,
            "list_sha256": scanner_hashes(scanner),
            "upload_validation": "size-only",
            "uploaded_at": utc_now(),
        }
        self.publish_json(manifest_uri, manifest)
        return manifest_uri

    def restore_dumplings(self, manifest_uri: str, destination: Path) -> None:
        """Explicit recovery of Scanner/ into a new directory, checked against the manifest."""
        files = self.storage.cat_json(manifest_uri).get("files")
        if (
            not isinstance(files, dict)
            or not files
            or any(name.startswith("/") or ".." in Path(name).parts for name in files)
        ):
            raise ValueError("Invalid Dumplings manifest")
        staging = new_staging(destination)
        try:
            self.storage.copy(manifest_uri.rsplit("/", 1)[0] + "/Scanner/*", str(staging) + "/", timeout=6 * 3600)
            if file_sizes(staging) != files:
                raise ValueError("The restored Scanner/ does not match its manifest")
            staging.rename(destination)
        finally:
            if staging.exists():
                shutil.rmtree(staging)

    def settled_chain(self) -> JsonObject:
        """Wait until an offline Core stops connecting the blocks it already stored.

        Without peers Core still connects blocks downloaded ahead of its tip after a
        restart, so the height Dumplings pins must hold for CORE_SETTLE_SECONDS first.
        """
        info = self.rpc_info("getblockchaininfo")
        while True:
            time.sleep(CORE_SETTLE_SECONDS)
            later = self.rpc_info("getblockchaininfo")
            if later.get("blocks") == info.get("blocks") and later.get("bestblockhash") == info.get("bestblockhash"):
                return later
            info = later

    def synchronize_core(self) -> JsonObject:
        target = self.c.get("target_height")
        last_report = None
        while True:
            try:
                info = self.rpc_info("getblockchaininfo")
                if target is not None:
                    if info["blocks"] >= target:
                        break
                    now = time.monotonic()
                    if last_report is None or now - last_report >= self.c["poll_seconds"]:
                        self.progress(
                            "core-sync",
                            info["blocks"],
                            target,
                            height=info["blocks"],
                            headers=info.get("headers"),
                            target_height=target,
                        )
                        last_report = now
                else:
                    self.progress(
                        "core-sync",
                        info.get("verificationprogress", 0),
                        1,
                        height=info.get("blocks"),
                        headers=info.get("headers"),
                        estimated=True,
                    )
                    if (
                        not info.get("initialblockdownload", True)
                        and info["blocks"] == info["headers"]
                        and (self.chain == "regtest" or self.rpc_info("getnetworkinfo")["connections"] > 0)
                    ):
                        break
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                self.progress("core-rpc-wait")
            if self.core is None or self.core.poll() is not None:
                raise RuntimeError(
                    f"Core stopped during synchronization: {last_line(self.logs / f'core-{self.stage}.log')}"
                )
            # Bounded tests must not keep downloading for a full reporting interval.
            time.sleep(min(self.c["poll_seconds"], 1) if target is not None else self.c["poll_seconds"])
        self.rpc("setnetworkactive", "false")
        # Disabling P2P does not drain blocks already being validated, and an offline
        # restart still connects stored blocks; settled_chain waits for both to end.
        self.stop_core()
        self.start_core(True)
        frozen = self.settled_chain()
        if target is not None:
            if frozen["blocks"] < target:
                raise ValueError("Core fell below the requested height while freezing the chain")
            self.progress(
                "core-sync",
                frozen["blocks"],
                target,
                height=frozen["blocks"],
                target_height=target,
            )
        return frozen

    def dataset_members(self) -> list[Path]:
        """Working data that exist; locks, synchronization state and logs do not count."""
        index = (self.index / name for name in INDEX_MEMBERS)
        return [path for path in (self.datadir, self.dumps, self.archive_state, *index) if path.exists()]

    def discard_dataset(self) -> None:
        """Delete the working dataset and whatever else the root holds, such as old run logs.

        Only the synchronization state and its lock stay. Everything moves aside first, so a
        killed job never leaves a partial dataset that the producer would refuse; the restore
        job removes such leftovers.
        """
        self.progress("clearing")
        trash = self.root / f".clear-{self.run_id}"
        index_trash = self.index / f".clear-{self.run_id}"
        trash.mkdir()
        index_trash.mkdir()
        kept = {self.run, self.active, trash}
        for path in (*(path for path in self.root.iterdir() if path not in kept), *self.dataset_members()):
            if path.exists():
                path.rename((index_trash if path.parent == self.index else trash) / path.name)
        (self.index / ".writing").unlink(missing_ok=True)
        shutil.rmtree(trash)
        shutil.rmtree(index_trash)

    def cleanup(self) -> None:
        for process in self.children:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=30)
        if self.core is not None:
            # Cleanup needs proof of process termination; checkpoint callers
            # additionally require a successful exit before publishing data.
            self.stop_core(require_clean_exit=False)

    def report_storage(self) -> None:
        """Publish what the whole multijob now holds, so the lab needs no inspection job.

        Only a report: a failure here never decides the outcome of the job.
        """
        notebook = self.c.get("notebook_root")
        roots = [self.root, self.index, *([Path(notebook)] if notebook else [])]
        try:
            self.publish_json(
                self.remote + "/multijob-storage.json",
                usage_report(self.stage, roots, multijob_home(self.root), run_id=self.run_id),
            )
        except (OSError, subprocess.SubprocessError, S5Error) as error:
            print(f"Storage report failed: {error}", file=sys.stderr)

    def publish_logs(self) -> None:
        for path in sorted((*self.logs.glob("*.log"), *self.logs.glob("*.jsonl"))):
            self.storage.copy(path, f"{self.remote}/logs/{self.run_id}/{path.name}")
