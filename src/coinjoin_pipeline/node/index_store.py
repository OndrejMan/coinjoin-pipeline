"""Persistent BlockSci index shared by PBS jobs.

Standard library only and Python 3.8 syntax, like every module a PBS job ships.

The working copy (multijob scratch or /storage) holds parsed/, config.json,
manifest.json and files.txt (every other file with its size). It is complete when it
has no .writing marker and its files match files.txt.

The backup prefix holds one backup in the format of s5client.py (replace_backup,
restore_backup): blocksci_index.tar.zst, its .sha256 and manifest.json, written last.
A new backup deletes the old one first, so S3 never holds two copies; until its
manifest exists there is no valid backup. The mainnet checkpoint job writes the same
backup, so either job's backup restores in the other. A run's own index in
<run prefix>/blocksci-parse_data is a backup of this format too, of an index that
lived in the job's scratch.

Lock: one writer or many readers, as directories under <index>/.lock. Entries are built
aside and renamed into place, which is atomic on NFS and BeeGFS without flock. Each
holds its job ID and an expiry past the job's walltime, so an entry a killed job left
is cleared instead of blocking the index forever; an entry whose PBS job qstat reports
ended is cleared at once. scenario-lab's multijob cleanup reads the same entries.
"""

from __future__ import annotations

import json
import os
import random
import re
import shutil
import stat
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Mapping

from exporters.artifact_paths import BLOCKSCI_DIR

from coinjoin_pipeline.node.apptainer import alias_binds

if TYPE_CHECKING:
    from coinjoin_pipeline.node.s5client import S5Client

# Schema of the manifest every parsed index records, an S3 cache and a persistent index alike.
MANIFEST_SCHEMA = "1.1"
ARCHIVE = "blocksci_index.tar.zst"
# What a backup holds; everything else in the working copy is lock or job state.
MEMBERS = ("config.json", "files.txt", "manifest.json", "parsed")


# qstat states of a job that has ended: PBS Pro F (finished) and X (subjob), Torque C.
ENDED_JOB_STATES = frozenset({"F", "X", "C"})
PBS_JOB_ID = re.compile(r"[0-9]+(?:\.[A-Za-z0-9._-]+)?")


def pbs_job_ended(job_id: str) -> bool | None:
    """True when PBS reports the job ended or no longer knows it, None when it cannot tell."""
    try:
        reply = subprocess.run(
            ["qstat", "-x", "-f", job_id],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if reply.returncode != 0:
        detail = (reply.stderr or reply.stdout).lower()
        return True if "unknown job" in detail or "job has finished" in detail else None
    state = re.search(r"^\s*job_state\s*=\s*(\S+)", reply.stdout, re.MULTILINE)
    return state.group(1) in ENDED_JOB_STATES if state else None


class IndexStoreError(RuntimeError):
    """The index cannot be locked, is incomplete, or its backup is unusable."""


def require_zstd() -> None:
    """Packing and unpacking the archive need zstd; reading an index in place does not."""
    if shutil.which("zstd") is None:
        raise IndexStoreError("[index] zstd is required to pack or unpack the index archive")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def index_manifest(
    run_id: str,
    blocksci_image: str,
    source_kind: str,
    network: str,
    exported_max_block: int,
    extra: Mapping[str, object] | None = None,
) -> dict:
    """What a parse or update records about the index it produced.

    An update resumes only an index of the same image, source kind and network, from
    exported_max_block. ``extra`` holds what one kind of index adds: the archive of an
    S3 cache, the block hash of a verified chain, the resources of the job.
    """
    return {
        "schema_version": MANIFEST_SCHEMA,
        "run_id": run_id,
        "blocksci_image": blocksci_image,
        "source_kind": source_kind,
        "network": network,
        "exported_max_block": exported_max_block,
        **(extra or {}),
    }


def directory_usage(root: Path) -> dict[str, int]:
    """Apparent size and file count of a tree or one file; a missing one is empty."""
    size = files = 0
    trees = [(str(root.parent), [], [root.name])] if root.is_file() else os.walk(root)
    for directory, _, names in trees:
        for name in names:
            try:
                status = os.lstat(os.path.join(directory, name))
            except FileNotFoundError:  # another job deleted it meanwhile
                continue
            if not stat.S_ISLNK(status.st_mode):
                size += status.st_size
                files += 1
    return {"bytes": size, "files": files}


# The directory of one login on a multijob storage.
MULTIJOB_HOME = re.compile(r"/scratch/multijob-[^/]+/[^/]+")


def multijob_home(path: Path) -> Path | None:
    """The login's whole multijob storage that ``path`` lies on; None elsewhere."""
    match = MULTIJOB_HOME.match(str(path))
    return Path(match.group()) if match else None


def usage_report(stage: str, roots: Iterable[Path], home: Path | None = None, **extra: object) -> dict[str, object]:
    """What a job tells the lab about the multijob: its own directories and everything else in ``home``.

    ``complete`` names the home whose every entry is listed, so the lab knows that what an older
    report found there and this one does not list is gone.
    """
    listed = set(roots)
    if home is not None and home.is_dir():
        listed.update(path for path in home.iterdir() if not path.is_symlink())
        extra["complete"] = str(home)
    directories = {str(root): directory_usage(root) for root in sorted(listed)}
    return {**extra, "stage": stage, "measured_at": utc_now(), "directories": directories}


def inventory(index: Path) -> str:
    """``<path> <size>`` of every regular file, sorted; files.txt records it.

    Lock and job state, the record files themselves and temporaries are left out.
    """
    rows = []
    for directory, subdirectories, names in os.walk(index):
        here = Path(directory)
        if here == index:
            subdirectories[:] = [name for name in subdirectories if name not in {".lock", ".writing"}]
        for name in names:
            path = here / name
            if here == index and name == ".writing":
                continue
            if name in {"files.txt", "manifest.json"} or name.endswith(".tmp"):
                continue
            if path.is_symlink() or not path.is_file():
                continue
            rows.append(f"{path.relative_to(index)} {path.lstat().st_size}")
    return "".join(row + "\n" for row in sorted(rows))


class IndexStore:
    """One job's view of a persistent index: its lock entry, working copy and backup."""

    def __init__(
        self,
        index_dir: str,
        backup_uri: str | None,
        *,
        storage: S5Client | None = None,
        job_id: str | None = None,
        lock_seconds: int = 0,
        wait_seconds: float = 0,
        poll_seconds: float = 60,
    ) -> None:
        self.path = Path(index_dir)
        self.backup_uri = (backup_uri or "").rstrip("/")
        self.storage = storage
        self.job_id = job_id or os.environ.get("PBS_JOBID") or f"pid-{os.getpid()}"
        # Past this moment the job is gone, so its lock entry may be cleared.
        self.expires = int(time.time()) + lock_seconds
        self.wait_seconds = wait_seconds
        self.poll_seconds = poll_seconds
        self.lock = self.path / ".lock"
        self.held: Path | None = None

    # Lock -------------------------------------------------------------------

    def _create(self, target: Path) -> bool:
        staging = self.lock / f".new-{self.job_id}-{random.randrange(32768)}"
        staging.mkdir(parents=True)
        (staging / "job").write_text(f"{self.job_id}\n")
        (staging / "expires").write_text(f"{self.expires}\n")
        try:
            # rename() replaces only an empty directory, so an existing entry wins.
            os.rename(staging, target)
            return True
        except OSError:
            shutil.rmtree(staging, ignore_errors=True)
            return False

    def owner_ended(self, job: str) -> bool:
        """A PBS job's entry PBS reports ended, or this job's own entry from a rerun's earlier attempt."""
        if not PBS_JOB_ID.fullmatch(job):
            return False
        return job == os.environ.get("PBS_JOBID") or pbs_job_ended(job) is True

    def clear_expired(self) -> None:
        """Clear entries a killed job left: past their expiry, or of a job that has ended."""
        now = int(time.time())
        readers = self.lock / "readers"
        entries = [self.lock / "writer", *(sorted(readers.iterdir()) if readers.is_dir() else [])]
        for entry in entries:
            if not entry.is_dir() or entry == self.held:
                continue
            try:
                expires = int((entry / "expires").read_text().strip())
            except (OSError, ValueError):
                expires = 0
            try:
                job = (entry / "job").read_text().strip()
            except OSError:
                job = "unknown"
            if now >= expires:
                print(f"[index] clearing expired lock {entry.name} of job {job}", flush=True)
            elif self.owner_ended(job):
                print(f"[index] clearing lock {entry.name} of ended PBS job {job}", flush=True)
            else:
                continue
            shutil.rmtree(entry, ignore_errors=True)

    def _wait(self, deadline: float, message: str) -> None:
        if time.time() >= deadline:
            raise IndexStoreError(message)
        time.sleep(self.poll_seconds)

    def lock_shared(self) -> None:
        deadline = time.time() + self.wait_seconds
        entry = self.lock / "readers" / self.job_id
        (self.lock / "readers").mkdir(parents=True, exist_ok=True)
        while True:
            self.clear_expired()
            if not (self.lock / "writer").is_dir() and self._create(entry):
                # A writer that arrived in between waits for readers; step back so it can proceed.
                if not (self.lock / "writer").is_dir():
                    self.held = entry
                    return
                shutil.rmtree(entry, ignore_errors=True)
            self._wait(deadline, f"[index] {self.path} is being updated; gave up after {self.wait_seconds:g}s")

    def lock_exclusive(self) -> None:
        deadline = time.time() + self.wait_seconds
        readers = self.lock / "readers"
        readers.mkdir(parents=True, exist_ok=True)
        while not self._create(self.lock / "writer"):
            self.clear_expired()
            self._wait(deadline, f"[index] another job writes {self.path}; gave up after {self.wait_seconds:g}s")
        self.held = self.lock / "writer"
        # New readers now step back; wait for the ones already reading.
        while any(readers.iterdir()):
            self.clear_expired()
            if time.time() >= deadline:
                self.unlock()
                raise IndexStoreError(f"[index] readers still hold {self.path} after {self.wait_seconds:g}s")
            time.sleep(self.poll_seconds)

    def unlock(self) -> None:
        if self.held is not None:
            shutil.rmtree(self.held, ignore_errors=True)
            self.held = None

    # Working copy -----------------------------------------------------------

    def complete(self) -> bool:
        files = self.path / "files.txt"
        return (
            (self.path / "manifest.json").is_file()
            and files.is_file()
            and not (self.path / ".writing").exists()
            and inventory(self.path) == files.read_text()
        )

    def manifest(self) -> dict:
        value = json.loads((self.path / "manifest.json").read_text())
        if not isinstance(value, dict):
            raise IndexStoreError(f"[index] {self.path}/manifest.json is not a JSON object")
        return value

    def height(self) -> object:
        return self.manifest().get("exported_max_block")

    def begin_write(self) -> None:
        """Mark the working copy incomplete until publish."""
        self.path.mkdir(parents=True, exist_ok=True)
        (self.path / ".writing").touch()

    def publish(self, config: Path, manifest: dict, *, in_place: bool = True) -> dict:
        """Record a finished parse or update: config, file list and manifest, then completeness.

        The manifest gains when the index was recorded and, for an index kept in place, where;
        a run's index lives only in the job's scratch until its backup. It is returned as written.
        """
        location = {"storage": "persistent", "index_dir": str(self.path)} if in_place else {}
        manifest = {**manifest, **location, "published_at": utc_now()}
        if config.resolve() != (self.path / "config.json").resolve():
            shutil.copyfile(config, self.path / "config.json")
        for name, content in (
            ("files.txt", inventory(self.path)),
            ("manifest.json", json.dumps(manifest, indent=2) + "\n"),
        ):
            temporary = self.path / f"{name}.tmp"
            temporary.write_text(content)
            os.replace(temporary, self.path / name)
        (self.path / ".writing").unlink(missing_ok=True)
        return manifest

    def link_into_run(self, run_work: Path) -> None:
        """The run-local config names the shared parsed/ through a symlink the job binds at the same path."""
        (run_work / BLOCKSCI_DIR).mkdir(parents=True, exist_ok=True)
        (self.path / "parsed").mkdir(parents=True, exist_ok=True)
        link = run_work / BLOCKSCI_DIR / "parsed"
        if link.is_symlink() or link.exists():
            link.unlink()
        link.symlink_to(self.path / "parsed")

    def binds(self, mode: str) -> list[str]:
        """Bind the index's target; a multijob alias resolves through the node's symlink."""
        return alias_binds(self.path, mode)

    # Backup -----------------------------------------------------------------

    def _storage(self) -> S5Client:
        if self.storage is None or not self.backup_uri:
            raise IndexStoreError("[index] this job has no S3 backup of the index")
        return self.storage

    def backup_available(self) -> bool:
        return (
            bool(self.backup_uri)
            and self.storage is not None
            and self.storage.exists(f"{self.backup_uri}/manifest.json")
        )

    def backup(self, threads: int) -> None:
        """Replace the S3 backup with the working copy; run under at least the shared lock."""
        storage = self._storage()
        require_zstd()
        print(f"[index] replacing the S3 backup in {self.backup_uri} (height {self.height()})", flush=True)
        storage.replace_backup(self.path, MEMBERS, self.backup_uri, ARCHIVE, self.manifest(), threads)
        print("[index] S3 backup complete", flush=True)

    def discard(self) -> None:
        """Remove the working copy's data; the lock and the .writing marker stay."""
        for name in MEMBERS:
            path = self.path / name
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            elif path.exists() or path.is_symlink():
                path.unlink()

    def restore(self) -> None:
        """Under the writer lock: replace the working copy with the S3 backup.

        The old copy goes first, so the index never needs its space twice. The backup is
        extracted beside the data and moved in only after its SHA-256 was verified.
        """
        storage = self._storage()
        require_zstd()
        print(f"[index] restoring the working copy from {self.backup_uri}", flush=True)
        self.begin_write()
        self.discard()
        # A killed restore leaves its staging directory; the writer lock says none is in use.
        for leftover in self.path.glob(".restore-*"):
            shutil.rmtree(leftover, ignore_errors=True)
        staging = self.path / f".restore-{self.job_id}"
        try:
            storage.restore_backup(f"{self.backup_uri}/manifest.json", staging)
            for entry in staging.iterdir():
                entry.rename(self.path / entry.name)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
        (self.path / ".writing").unlink()
        if not self.complete():
            raise IndexStoreError("[index] the restored copy does not match its file list")

    def reconcile(self) -> None:
        """Under the writer lock: leave the working copy complete, from the S3 backup if needed."""
        if self.complete():
            return
        if not self.backup_available():
            raise IndexStoreError(
                f"[index] working copy {self.path} is incomplete and there is no S3 backup; parse again"
            )
        self.restore()
