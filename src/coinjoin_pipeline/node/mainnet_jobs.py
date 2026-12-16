"""After mainnet_restore restores the dataset: reindex, producer, blocksci,
checkpoint, pack and clear. Each is a function over its PBS job's ``Worker``.

Working data are downloaded only by the restore job and only into an empty working
dataset. Each backup has one place: the old archive is deleted, the new one streamed and
its size checked, and manifest.json, written last, makes it valid again.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from exporters.artifact_paths import INDEX_MANIFEST_COPY

from coinjoin_pipeline.node.mainnet_dumplings import publish_dumplings, scanner_complete
from coinjoin_pipeline.node.mainnet_memory import cgroup_anon_bytes, memory_mb
from coinjoin_pipeline.node.mainnet_worker import (
    RESUME_CHECKPOINT,
    JsonObject,
    Worker,
    atomic_json,
    is_count,
    is_sha256,
    read_json,
    resume_file,
    resume_signature,
    stopped_core,
)
from coinjoin_pipeline.node.index_store import ARCHIVE as INDEX_ARCHIVE
from coinjoin_pipeline.node.index_store import MEMBERS as INDEX_MEMBERS
from coinjoin_pipeline.node.index_store import IndexStore, index_manifest, utc_now
from coinjoin_pipeline.node.s5client import S5Error, stream_sha256


BLOCK_FILE = re.compile(r"blk[0-9]{5}\.dat")
# Reindex job 26528517 hit its 32 GiB cgroup limit with a 24 GiB Core cache.
REINDEX_DBCACHE_LIMIT_MIB = 16 * 1024
# The archive is read rarely and packed once, so the level favours size over time.
PACK_LEVEL = 19
PACK_RESERVE_SECONDS = 1800  # at most a quarter of the walltime, for short test budgets


def require_ready(ready: JsonObject, run_id: str) -> int:
    if ready.get("run_id") != run_id or ready.get("state") != "ready":
        raise ValueError("Missing ready checkpoint for this exact generation")
    height = ready.get("height")
    if not is_count(height) or not is_sha256(ready.get("hash")):
        raise ValueError("Invalid ready height/hash")
    if ready.get("dumplings_height") != height:
        raise ValueError("Dumplings has not completed this generation")
    return height


def generation_reference(worker: Worker) -> JsonObject | None:
    """Height and hash of the last generation Core held: its ready record, else its Core checkpoint."""
    try:
        ready = read_json(worker.root / "current-ready.json")
    except (OSError, ValueError):
        ready = {}
    if is_count(ready.get("height")) and is_sha256(ready.get("hash")):
        return ready
    manifest = worker.c["backup_uri"].rstrip("/") + "/manifest.json"
    if worker.storage.exists(manifest):
        backup = worker.storage.cat_json(manifest, timeout=120)
        if is_count(backup.get("height")) and is_sha256(backup.get("hash")):
            return backup
    return None


def reindex(worker: Worker) -> None:
    """Job 1: reindex Core over the block files the restore job brought back from the archive.

    Core's block index still records those files as pruned, so Core rebuilds its block index,
    chainstate and undo data from them, offline, before the producer starts it. Submitted only
    with mainnet.rebuild; when that restore found nothing to bring back (no reindex marker), the
    job ends at once. Its own
    PBS budget and memory record keep the reindex apart from the Dumplings scan, and a failed
    producer keeps the finished reindex.
    """
    worker.stage = "reindex"
    worker.acquire_dataset()
    if not worker.reindex_marker.exists():
        worker.progress("complete", state="done", action="skipped")
        worker.complete({"run_id": worker.run_id, "action": "skipped"})
        return
    restored = read_json(worker.reindex_marker)
    budget_mib = memory_mb(worker.c["pbs_resources"]["mem"])
    dbcache = min(REINDEX_DBCACHE_LIMIT_MIB, max(450, budget_mib * 3 // 4))
    started, cpu = time.monotonic(), sum(os.times()[:4])
    worker.progress("core-reindex", dbcache_mb=dbcache)
    worker.reindex_core(dbcache)
    seconds, cpu_seconds = round(time.monotonic() - started, 1), round(sum(os.times()[:4]) - cpu, 1)
    worker.start_core(True, dbcache_mb=min(1024, worker.c["dbcache_mb"]))
    frozen = worker.settled_chain()
    reference = generation_reference(worker)
    if reference is not None and (
        frozen["blocks"] < reference["height"] or worker.rpc("getblockhash", str(reference["height"])) != reference["hash"]
    ):
        raise ValueError(
            f"The reindexed chain ends at {frozen['blocks']} without the last generation's block "
            f"{reference['height']} {reference['hash']}"
        )
    worker.stop_core()
    worker.reindex_marker.unlink()
    result = {
        "run_id": worker.run_id,
        "action": "reindexed",
        "height": frozen["blocks"],
        "hash": frozen["bestblockhash"],
        "files": restored.get("files"),
        "bytes": restored.get("bytes"),
        "seconds": seconds,
        "cpu_seconds": cpu_seconds,
        "dbcache_mb": dbcache,
        "host": socket.gethostname(),
    }
    worker.progress("complete", state="done", **{key: value for key, value in result.items() if key != "run_id"})
    worker.complete(result)


def require_complete_dataset(worker: Worker) -> None:
    """Refuse a partly lost working dataset before Core starts.

    The restore job fills only an empty dataset or the parts deleted beside Core. An
    unfinished first synchronization (unpruned blocks, no index yet) continues, and so does
    a dataset whose pruned blocks came back from the archive; anything else missing is an error.
    """
    present = {
        "Core chainstate": (worker.core_dir / "chainstate").is_dir(),
        "Core blocks": (worker.core_dir / "blocks").is_dir(),
        "block archive state": worker.archive_state.is_dir(),
        "Dumplings Scanner": (worker.dumps / "Scanner/LastProcessedBlockHeight.txt").is_file(),
        "BlockSci index": (worker.index / "config.json").is_file(),
    }
    if not any(present.values()):
        try:
            restored = read_json(worker.run / "restore.json")
        except (OSError, ValueError):
            restored = {}
        if restored.get("run_id") != worker.run_id or restored.get("action") != "skipped-no-backup":
            raise ValueError("The working dataset is empty but this synchronization's restore job did not check S3")
        return
    missing = [name for name, found in present.items() if not found]
    # With every block file on disk, an unfinished first synchronization or a restore from
    # the block archive, the producer and BlockSci build a missing Scanner or index again.
    history = (worker.core_dir / "blocks/blk00000.dat").is_file()
    rebuildable = {"Dumplings Scanner", "BlockSci index"}
    if missing and not (history and (not present["BlockSci index"] or set(missing) <= rebuildable)):
        raise ValueError(
            "The working dataset is incomplete (missing: " + ", ".join(missing) + "). Remove "
            f"{worker.root} and {worker.index} entirely; the next synchronization restores both from S3."
        )


def producer(worker: Worker) -> None:
    worker.stage = "producer"
    worker.acquire_dataset()
    require_complete_dataset(worker)
    if worker.reindex_marker.exists():
        raise ValueError(
            "Core still needs the reindex of the block files restored from the archive; start the "
            "synchronization again as a reanalysis (mainnet.rebuild), whose reindex job does it"
        )
    atomic_json(worker.root / "current-ready.json", {"run_id": worker.run_id, "state": "preparing"})
    worker.progress("core-startup")
    worker.start_core(False)
    info = worker.synchronize_core()
    height, block_hash = info["blocks"], info["bestblockhash"]
    worker.dumps.mkdir(parents=True, exist_ok=True)
    scan_height = worker.dumps / "Scanner/LastProcessedBlockHeight.txt"
    start = int(scan_height.read_text()) + 1 if scan_height.exists() else worker.scan_start
    if info.get("pruneheight", 0) > start:
        raise ValueError("Dumplings needs blocks already pruned from this working copy; restore them first")
    scanner = worker.dumps / "Scanner"
    anchor_path = scanner / "ChainCheckpoint.json"
    if scan_height.exists():
        anchor = read_json(anchor_path)
        anchor_height = anchor.get("height")
        if not is_count(anchor_height) or not start - 1 <= anchor_height <= height:
            raise ValueError("Dumplings chain anchor does not cover its saved progress")
        if worker.rpc("getblockhash", str(anchor_height)) != anchor.get("hash"):
            raise ValueError("Dumplings checkpoint is on a different fork; explicit recovery required")
    # Bind even a partially completed scan to this frozen chain. A retry can
    # resume C# checkpoints, but never silently carry detections across a reorg.
    scanner.mkdir(parents=True, exist_ok=True)
    atomic_json(anchor_path, {"height": height, "hash": block_hash})

    misses = scanner / "Tx0CandidateMisses.txt"

    def scan_progress() -> None:
        # Dumplings never resolves a recorded miss, and scanner_complete refuses any, so stop now
        # instead of after the rest of the scan.
        try:
            first_miss = next(iter(misses.read_text().splitlines()), "")
        except OSError:
            first_miss = ""
        if first_miss:
            raise ValueError(f"Dumplings has unresolved Tx0 candidates (first: {first_miss}); scan stopped early")
        try:
            current = int(scan_height.read_text())
        except (OSError, ValueError):
            current = worker.scan_start - 1
        worker.progress(
            "dumplings-scan",
            max(0, current - worker.scan_start + 1),
            max(0, height - worker.scan_start + 1),
            height=height,
            scanner_height=current,
            target_height=height,
        )

    worker.run_command(
        worker.container_command(
            worker.c["dumplings_image"],
            "dotnet",
            "/app/Dumplings.Cli.dll",
            "sync",
            "--include-tip",
            f"--frozen-height={height}",
            f"--rpccookiefile={worker.core_dir / '.cookie'}",
            f"--rpcurl=http://127.0.0.1:{worker.port}/",
            f"--network={worker.chain}",
            *([f"--startheight={worker.scan_start}"] if worker.chain == "regtest" else []),
            cwd=worker.dumps,
        ),
        "dumplings",
        scan_progress,
    )
    scanner_complete(scanner, height)
    worker.progress("block-archive")
    worker.archive()
    if worker.rpc("getblockhash", str(height)) != block_hash or worker.rpc("getblockcount") != height:
        raise ValueError("Core changed while preparing the generation")
    worker.stop_core()
    ready = {
        "run_id": worker.run_id,
        "state": "ready",
        "height": height,
        "hash": block_hash,
        "dumplings_height": height,
        "source_dir": str(worker.core_dir),
        "network": worker.network,
        "requested_target_height": worker.c.get("target_height"),
    }
    atomic_json(worker.run / "ready.json", ready)
    atomic_json(worker.root / "current-ready.json", ready)
    worker.publish_json(worker.remote + "/ready.json", ready)
    worker.progress("ready-for-blocksci", state="done", height=height)
    worker.complete(ready)


def parse_progress(worker: Worker) -> None:
    path = worker.logs / "blocksci.log"
    if not path.exists():
        return
    with path.open("rb") as handle:
        handle.seek(max(0, path.stat().st_size - 8192))
        tail = handle.read().decode("utf-8", errors="replace")
    matches = re.findall(r"(\d+(?:\.\d+)?)%([^\r\n]*)", tail)
    worker.progress(
        "blocksci-parse",
        float(matches[-1][0]) if matches else None,
        100 if matches else None,
        detail=matches[-1][1].strip() if matches else None,
    )


def blocksci(worker: Worker) -> None:
    worker.stage = "blocksci"
    worker.acquire_dataset()
    ready = read_json(worker.run / "ready.json")
    height = require_ready(ready, worker.run_id)
    if ready.get("network", worker.network) != worker.network:
        raise ValueError("The ready generation uses a different network")
    current = read_json(worker.root / "current-ready.json")
    require_ready(current, worker.run_id)
    if current != ready:
        raise ValueError("The working dataset no longer matches this ready generation")
    if ready["source_dir"] != str(worker.core_dir):
        raise ValueError("Ready generation has a different block source")
    worker.index.mkdir(parents=True, exist_ok=True)
    marker = worker.index / ".writing"
    if marker.exists():
        raise ValueError("Index is incomplete; explicitly restore the previous checkpoint before retrying")
    config = worker.index / "config.json"
    previous = None
    if config.exists():
        if not worker.index_matches_inventory():
            raise ValueError("Persistent index does not match its file inventory; restore it before updating")
        previous = read_json(worker.index / "manifest.json")
        if (
            previous.get("source_dir") != str(worker.core_dir)
            or previous.get("blocksci_image") != worker.c["blocksci_image"]
        ):
            raise ValueError("Persistent index source/image changed; explicit migration required")
        signature = resume_signature(worker.index, worker.core_dir / "blocks")
        if any(previous.get(key) != value for key, value in signature.items()):
            raise ValueError("BlockSci resume bytes do not match this Core working copy; restore the matching pair")
    elif (worker.index / "parsed").exists():
        raise ValueError("Index has data but no configuration; refusing to overwrite it")
    elif not (worker.core_dir / "blocks/blk00000.dat").is_file():
        raise ValueError("Initial BlockSci parse requires the full block history; restore it explicitly")
    marker.touch()
    worker.progress("blocksci-config")
    image = worker.c["blocksci_image"]
    if not config.exists():
        worker.run_command(
            worker.container_command(
                image,
                "blocksci_parser",
                config,
                "generate-config",
                worker.network,
                worker.index / "parsed",
                "--disk",
                worker.core_dir,
                "--max-block",
                str(height + 1),
                readonly=True,
                index_writable=True,
            ),
            "blocksci-config",
        )
    else:
        value = read_json(config)
        value["parser"]["maxBlockNum"] = height + 1
        atomic_json(config, value)
    (worker.index / RESUME_CHECKPOINT).unlink(missing_ok=True)
    anon_peak = [0]

    def poll() -> None:
        parse_progress(worker)
        anon_peak[0] = max(anon_peak[0], cgroup_anon_bytes() or 0)

    worker.run_command(
        worker.container_command(image, "blocksci_parser", config, "update", readonly=True, index_writable=True),
        "blocksci",
        poll,
    )
    signature = resume_signature(worker.index, worker.core_dir / "blocks")
    output = worker.work / "verified.json"
    worker.progress("blocksci-verify")
    verify = [
        "/usr/bin/python3",
        str(worker.work / "verify_chain.py"),
        str(config),
        "--max-block",
        str(height),
        "--network",
        worker.network,
        "--expected-block-hash",
        ready["hash"],
        "--output",
        str(output),
    ]
    if previous is not None and previous.get("exported_max_block", height) < height:
        atomic_json(worker.work / "previous.json", previous)
        verify += ["--source-manifest", str(worker.work / "previous.json")]
    worker.run_command(
        worker.container_command(
            image,
            *verify,
            readonly=True,
            environment={"PYTHONPATH": "/blocksci/.venv/lib/python3.8/site-packages:/mnt/blocksci/blockscipy"},
        ),
        "blocksci-verify",
    )
    verified = read_json(output)
    manifest = index_manifest(
        worker.run_id,
        image,
        "external-bitcoin",
        worker.network,
        verified["exported_max_block"],
        {
            **verified,
            "source_dir": str(worker.core_dir),
            "pbs_resources": worker.c["pbs_resources"],
            "parser_anon_peak_bytes": anon_peak[0] or None,
            **signature,
        },
    )
    # The index is complete; its backup is the checkpoint job's, so a failed upload
    # leaves a usable working copy.
    manifest = IndexStore(str(worker.index), None).publish(config, manifest)
    worker.publish_json(worker.remote + "/" + INDEX_MANIFEST_COPY, manifest)
    worker.progress("indexed", state="done", height=height)
    worker.complete(manifest)


def checkpoint(worker: Worker) -> None:
    """Job 3: back up the index and Dumplings, prune Core and back up its checkpoint, with little memory.

    Holds the index reader lock: notebooks keep reading, index jobs cannot write.
    """
    worker.stage = "checkpoint"
    worker.acquire_dataset()
    ready = read_json(worker.run / "ready.json")
    height = require_ready(ready, worker.run_id)
    if read_json(worker.root / "current-ready.json") != ready:
        raise ValueError("The working dataset no longer matches this ready generation")
    manifest = read_json(worker.index / "manifest.json")
    if (
        (worker.index / ".writing").exists()
        or manifest.get("run_id") != worker.run_id
        or manifest.get("exported_max_block") != height
        or not worker.index_matches_inventory()
    ):
        raise ValueError("The index is not the one this synchronization's BlockSci job completed")
    number = resume_file(worker.index, worker.core_dir / "blocks")
    signature = resume_signature(worker.index, worker.core_dir / "blocks")
    if any(manifest.get(key) != value for key, value in signature.items()):
        raise ValueError("BlockSci resume bytes no longer match this Core working copy")
    worker.progress("index-backup")
    index_backup = worker.backup(worker.index, INDEX_MEMBERS, worker.c["index_backup_uri"], manifest, INDEX_ARCHIVE)
    # Here, not in the producer: a run that fails earlier must leave the S3 backups matching.
    dumplings_backup = publish_dumplings(worker, ready["dumplings_height"])
    worker.progress("pruning")
    # Offline Core only loads its chain for pruning; a large cache would just cost memory.
    info = worker.start_core(True, dbcache_mb=min(1024, worker.c["dbcache_mb"]))
    if info["blocks"] != height or info["bestblockhash"] != ready["hash"]:
        raise ValueError("Offline Core does not match the ready generation")
    worker.archive(prune=True, height=min(height, ready["dumplings_height"]), number=number)
    worker.stop_core()
    if resume_signature(worker.index, worker.core_dir / "blocks") != signature:
        raise ValueError("Core cleanup changed the BlockSci resume source; checkpoint refused")
    worker.progress("core-checkpoint")
    with stopped_core(worker.core_dir):
        core_checkpoint = worker.backup(
            worker.root,
            [
                str((worker.core_dir / "blocks").relative_to(worker.root)),
                str((worker.core_dir / "chainstate").relative_to(worker.root)),
                # Scanner/ is restored from its own incremental copy (publish_dumplings).
                "archive-state",
            ],
            worker.c["backup_uri"],
            {"height": height, "hash": ready["hash"], "index_backup": index_backup, **signature},
            "checkpoint.tar.zst",
        )
    done = {
        **ready,
        "state": "done",
        "core_checkpoint": core_checkpoint,
        "index_backup": index_backup,
        "dumplings_backup": dumplings_backup,
        # Measured while Core is stopped and no index job can write.
        "storage": {
            "measured_at": utc_now(),
            "multijob": {
                "core": worker.uploaded.get(core_checkpoint, {}).get("member_bytes"),
                "index": worker.uploaded.get(index_backup, {}).get("member_bytes"),
            },
            "s3": {
                "core_checkpoint": worker.uploaded.get(core_checkpoint, {}).get("archive_size"),
                "index_backup": worker.uploaded.get(index_backup, {}).get("archive_size"),
            },
        },
    }
    worker.progress("complete", state="done", height=height)
    worker.publish_json(worker.remote + "/done.json", done)
    worker.complete(done)
    atomic_json(worker.run / "done.json", done)


def pack_block(worker: Worker, name: str, work: Path) -> tuple[int, int]:
    """Replace one pruned raw block file in S3 by a verified .zst; safe to repeat.

    The raw object goes only after the uploaded archive was read back and its content
    matched the SHA-256 the archiver recorded in the sidecar, which stays unchanged.
    """
    raw = worker.c["blocks_uri"].rstrip("/") + "/" + name
    packed = raw + ".zst"
    sidecar = worker.storage.cat_json(raw + ".json")
    expected, size = sidecar.get("sha256"), sidecar.get("size")
    if not is_sha256(expected) or not is_count(size):
        raise ValueError("Invalid block sidecar: " + name)
    local = work / name
    worker.storage.copy(raw, str(local))
    try:
        with local.open("rb") as stream:
            digest = stream_sha256(stream)
        if digest != expected or local.stat().st_size != size:
            raise ValueError("Raw block object does not match its sidecar: " + name)
        archive = work / (name + ".zst")
        subprocess.run(["zstd", "-q", "-f", f"-{PACK_LEVEL}", "-T1", str(local), "-o", str(archive)], check=True)
        compressed = archive.stat().st_size
        worker.storage.copy(str(archive), packed)
    finally:
        local.unlink(missing_ok=True)
        (work / (name + ".zst")).unlink(missing_ok=True)
    worker.storage.require_size(packed, compressed)
    with worker.storage.unpacked(packed) as stream:
        digest = stream_sha256(stream)
    if digest != expected:
        raise ValueError("Packed block does not unpack to its sidecar checksum: " + name)
    if not worker.storage.remove(raw) or worker.storage.exists(raw):
        raise ValueError("Raw block object was not removed: " + name)
    return size, compressed


def pack(worker: Worker) -> None:
    """Job 4: compress the archive's block files that Core no longer keeps.

    Takes no dataset lock, so the next synchronization may start. Only files already
    pruned from disk qualify: pruning verifies the raw object of every file on disk.
    S3 is listed first, so a file uploaded meanwhile is seen on disk and skipped.
    """
    worker.stage = "pack"
    started = time.monotonic()
    if read_json(worker.run / "done.json").get("run_id") != worker.run_id:
        raise ValueError("This synchronization's checkpoint did not finish; packing refused")
    listed = worker.storage.listing(worker.c["blocks_uri"].rstrip("/") + "/*", timeout=None)
    raw = sorted(
        name for name in (str(entry["key"]).rsplit("/", 1)[-1] for entry in listed) if BLOCK_FILE.fullmatch(name)
    )
    on_disk = {path.name for path in (worker.core_dir / "blocks").glob("blk*.dat")}
    if not on_disk:
        raise ValueError("Core has no block files on disk; packing refused")
    pending = [name for name in raw if name not in on_disk]
    # Whatever is left stays raw for the next run; a running file takes a few minutes.
    walltime = worker.c["walltime_seconds"]
    deadline = started + walltime - min(PACK_RESERVE_SECONDS, walltime // 4)
    lock = threading.Lock()
    totals = {"packed": 0, "raw_bytes": 0, "packed_bytes": 0}
    failed: list[str] = []
    worker.progress("packing", 0, len(pending))

    def work(name: str) -> None:
        if time.monotonic() > deadline:
            return
        directory = Path(tempfile.mkdtemp(dir=worker.work))
        try:
            before, after = pack_block(worker, name, directory)
        except (ValueError, OSError, subprocess.SubprocessError, S5Error) as error:
            print(f"Packing {name} failed: {error}", file=sys.stderr, flush=True)
            with lock:
                failed.append(name)
            return
        finally:
            shutil.rmtree(directory, ignore_errors=True)
        with lock:
            totals["packed"] += 1
            totals["raw_bytes"] += before
            totals["packed_bytes"] += after
            done = totals["packed"]
        if done % 20 == 0:
            worker.progress("packing", done, len(pending))

    with ThreadPoolExecutor(worker.c["pbs_resources"]["ncpus"]) as pool:
        list(pool.map(work, pending))
    summary = {
        **totals,
        "failed": failed,
        "remaining": len(pending) - totals["packed"],
        "seconds": round(time.monotonic() - started, 1),
    }
    print("pack summary: " + json.dumps(summary), flush=True)
    if failed:
        raise ValueError(f"{len(failed)} block files could not be packed; they stay raw in S3")
    worker.progress("complete", totals["packed"], len(pending), "done", **summary)
    worker.complete({"run_id": worker.run_id, **summary})


def clear(worker: Worker) -> None:
    """Job 5: empty the working dataset; the next restore job refills it from S3."""
    worker.stage = "clear"
    worker.acquire_dataset()
    if read_json(worker.run / "done.json").get("run_id") != worker.run_id:
        raise ValueError("This synchronization's checkpoint did not finish; clearing refused")
    worker.discard_dataset()
    worker.progress("complete", state="done")
    worker.complete({"run_id": worker.run_id})
