"""Restore the working dataset and rebuild missing parts from the archived blocks."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shutil
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from coinjoin_pipeline.node.mainnet_worker import (
    CHUNK,
    SIGNATURE_KEYS,
    JsonObject,
    Worker,
    atomic_json,
    file_sizes,
    is_count,
    is_sha256,
    megabytes_per_second,
    read_json,
    resume_signature,
)
from coinjoin_pipeline.node.index_store import MEMBERS as INDEX_MEMBERS
from coinjoin_pipeline.node.index_store import inventory as index_inventory
from coinjoin_pipeline.node.mainnet_dumplings import restore_dumplings

ARCHIVE_MARKER = re.compile(r"(blk[0-9]{5}\.dat)\.json")
# Core writes undo data (rev*.dat) for every block it connects again: about a tenth of the
# block files. The share is rounded up so the reindex does not fill the multijob.
UNDO_SHARE = 6


def finish_restore(worker: Worker, action: str, **extra: object) -> None:
    worker.progress("complete", None, None, "done", action=action, **extra)
    worker.complete({"run_id": worker.run_id, "action": action, **extra})


def restore_part(worker: Worker, name: str, uri: str, downloaded: int, target: Path) -> JsonObject:
    """Run one restore step; download, unpacking and checks overlap, so it has one duration."""
    started, cpu = time.monotonic(), sum(os.times()[:4])
    if name == "dumplings":
        restore_dumplings(worker, uri, target)
    else:
        worker.storage.restore_backup(uri, target)
    seconds = time.monotonic() - started
    sizes = file_sizes(target)
    unpacked = sum(sizes.values())
    part = {
        "seconds": round(seconds, 1),
        "cpu_seconds": round(sum(os.times()[:4]) - cpu, 1),
        "downloaded_bytes": downloaded,
        "unpacked_bytes": unpacked,
        "files": len(sizes),
        "downloaded_mb_per_s": megabytes_per_second(downloaded, seconds),
        "unpacked_mb_per_s": megabytes_per_second(unpacked, seconds),
    }
    print(f"restore part {name}: {json.dumps(part)}", flush=True)
    return part


def raw_download(worker: Worker, name: str, uri: str, size: int) -> JsonObject:
    """Read an archive and discard it: the S3 speed without unpacking or disk writes."""
    started = time.monotonic()
    worker.storage.discard(uri)
    seconds = time.monotonic() - started
    raw = {"raw_download_seconds": round(seconds, 1), "raw_download_mb_per_s": megabytes_per_second(size, seconds)}
    print(f"raw download {name}: {json.dumps(raw)}", flush=True)
    return raw


def restore_missing(worker: Worker, backups: dict[str, str], skip: frozenset[str] = frozenset()) -> JsonObject | None:
    """Refill Dumplings or the index, deleted on their own, beside the Core data that stayed.

    Core is never restored alone: the index resumes from the bytes of Core's block files,
    and blocks downloaded again land elsewhere in them. A part without a backup stays
    missing, as in an unfinished first synchronization. Nothing takes its place before
    every part is downloaded and checked: the index against the block files here, the
    Scanner against its manifest. The producer checks the Scanner's chain anchor.
    """
    if not worker.datadir.exists():
        return None
    absent = missing_parts(worker)
    manifests = {
        name: worker.storage.cat_json(backups[name], timeout=120)
        for name, missing in absent.items()
        if missing and name not in skip and worker.storage.exists(backups[name])
    }
    if not manifests:
        return None
    started = time.monotonic()
    worker.progress("restore-download")
    staging = worker.root / f".restore-{worker.run_id}"
    index_staging = worker.index / f".restore-{worker.run_id}"
    scanner, index = staging / "Scanner", index_staging / "index"
    parts = {}
    try:
        if "dumplings" in manifests:
            staging.mkdir()
            parts["dumplings"] = restore_part(
                worker,
                "dumplings",
                backups["dumplings"],
                sum(manifests["dumplings"]["files"].values()),
                scanner,
            )
        if "index" in manifests:
            index_staging.mkdir(parents=True)
            parts["index"] = restore_part(
                worker,
                "index",
                backups["index"],
                manifests["index"]["archive_size"],
                index,
            )
            if (index / "files.txt").read_text() != index_inventory(index):
                raise ValueError("The restored index does not match its file inventory")
            try:
                signature = resume_signature(index, worker.core_dir / "blocks")
            except ValueError as error:
                raise ValueError(f"The index backup does not continue from the Core blocks here: {error}") from error
            if signature != {key: manifests["index"].get(key) for key in SIGNATURE_KEYS}:
                raise ValueError(
                    "The index backup does not continue from the Core blocks here; "
                    "delete the whole working dataset to restore both"
                )
        if "dumplings" in parts:
            worker.dumps.mkdir()
            scanner.rename(worker.dumps / "Scanner")
        if "index" in parts:
            for entry in index.iterdir():
                entry.rename(worker.index / entry.name)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
        shutil.rmtree(index_staging, ignore_errors=True)
    return {
        "backups": {name: backups[name] for name in parts},
        "parts": parts,
        "total_seconds": round(time.monotonic() - started, 1),
        "host": socket.gethostname(),
    }


def missing_parts(worker: Worker) -> dict[str, bool]:
    """Which of the parts built from the blocks, Dumplings and the index, are absent."""
    return {
        "dumplings": not worker.dumps.exists(),
        "index": not any((worker.index / name).exists() for name in INDEX_MEMBERS),
    }


def archived_files(worker: Worker, state: Path) -> dict[str, JsonObject]:
    """The archiver's marker of every block file it uploaded, by file name."""
    prefix = worker.c["blocks_uri"].rstrip("/") + "/"
    markers = {}
    for path in sorted(state.glob("blk*.dat.json")):
        match = ARCHIVE_MARKER.fullmatch(path.name)
        if match is None:
            continue
        marker, name = read_json(path), match.group(1)
        if (
            marker.get("file") != name
            or marker.get("destination") != prefix + name
            or not is_count(marker.get("size"))
            or not is_count(marker.get("mtime_ns"))
            or not is_sha256(marker.get("sha256"))
        ):
            raise ValueError("Invalid block archive marker " + path.name)
        markers[name] = marker
    return markers


def pruned_files(worker: Worker, blocks: Path, state: Path) -> list[str]:
    """The archived block files absent from ``blocks``, once the history is complete with them.

    Core keeps the newest files, the archive holds every older one: together they must be
    blk00000.dat onwards without a gap, or Core cannot rebuild its chain from them.
    """
    markers = archived_files(worker, state)
    present = {path.name for path in blocks.glob("blk*.dat")}
    numbers = sorted(int(name[3:8]) for name in present | markers.keys())
    if numbers != list(range(len(numbers))):
        raise ValueError("The block archive and Core's block files leave gaps; the history cannot be rebuilt")
    return sorted(markers.keys() - present)


def archive_objects(worker: Worker, names: list[str]) -> set[str]:
    """The block archive's object names, once every one of ``names`` is there raw or packed."""
    listed = worker.storage.listing(worker.c["blocks_uri"].rstrip("/") + "/*", timeout=None)
    objects = {str(entry["key"]).rsplit("/", 1)[-1] for entry in listed}
    absent = [name for name in names if name not in objects and name + ".zst" not in objects]
    if absent:
        raise ValueError(
            f"The block archive lacks {absent[0]}" + (f" and {len(absent) - 1} more" if absent[1:] else "")
        )
    return objects


def install_block_file(source: Path, destination: Path) -> None:
    """Retry a busy rename on multijob storage without downloading the verified file again."""
    for delay in (1, 2, 4, 8, 16):
        try:
            source.rename(destination)
            return
        except OSError as exc:
            if exc.errno != errno.EBUSY:
                raise
            time.sleep(delay)
    source.rename(destination)


def fetch_block_file(worker: Worker, marker: JsonObject, objects: set[str], staging: Path) -> int:
    """Download one archived block file, raw or packed, check it and give it back its mtime.

    The archiver recognises a file it uploaded by size and mtime; restoring the mtime keeps
    it from uploading the whole history again.
    """
    name = str(marker["file"])
    uri = worker.c["blocks_uri"].rstrip("/") + "/" + name
    target = staging / name
    digest = hashlib.sha256()
    if name in objects:
        worker.storage.copy(uri, str(target))
        with target.open("rb") as stream:
            while chunk := stream.read(CHUNK):
                digest.update(chunk)
    elif name + ".zst" in objects:
        with worker.storage.unpacked(uri + ".zst") as stream, target.open("wb") as output:
            while chunk := stream.read(CHUNK):
                digest.update(chunk)
                output.write(chunk)
    else:
        raise ValueError("The block archive lacks " + name)
    if digest.hexdigest() != marker["sha256"] or target.stat().st_size != marker["size"]:
        raise ValueError("Archived " + name + " does not match its marker")
    os.utime(target, ns=(int(marker["mtime_ns"]), int(marker["mtime_ns"])))
    install_block_file(target, worker.core_dir / "blocks" / name)
    return int(marker["size"])


def restore_archived_blocks(worker: Worker) -> JsonObject | None:
    """Bring the pruned block files back from the block archive, so Dumplings and BlockSci
    can scan the whole history again when their backups were deleted.

    Each file takes its place as soon as it checks out, so a killed job loses only the
    files in flight. The reindex marker is written first: the producer then rebuilds
    Core's block index, which still records these files as pruned.
    """
    blocks = worker.core_dir / "blocks"
    if not blocks.is_dir():
        return None
    missing = pruned_files(worker, blocks, worker.archive_state)
    if not missing:
        return None
    markers = archived_files(worker, worker.archive_state)
    needed = sum(int(markers[name]["size"]) for name in missing)
    free = shutil.disk_usage(blocks).free
    if free < needed + needed // UNDO_SHARE:
        raise ValueError(
            f"Restoring {len(missing)} block files needs {needed + needed // UNDO_SHARE} bytes "
            f"with Core's undo data; the multijob has {free} free"
        )
    objects = archive_objects(worker, missing)
    atomic_json(worker.reindex_marker, {"run_id": worker.run_id, "files": len(missing), "bytes": needed})
    started = time.monotonic()
    staging = worker.root / f".restore-{worker.run_id}" / "blocks"
    staging.mkdir(parents=True)
    lock = threading.Lock()
    done = [0]
    worker.progress("restore-blocks", 0, len(missing))

    def fetch(name: str) -> int:
        size = fetch_block_file(worker, markers[name], objects, staging)
        with lock:
            done[0] += 1
            if done[0] % 20 == 0:
                worker.progress("restore-blocks", done[0], len(missing))
        return size

    try:
        # Downloads wait on the network more than on zstd, so two per CPU.
        with ThreadPoolExecutor(2 * worker.c["pbs_resources"]["ncpus"]) as pool:
            restored = sum(pool.map(fetch, missing))
    finally:
        shutil.rmtree(staging.parent, ignore_errors=True)
    seconds = time.monotonic() - started
    return {
        "source": worker.c["blocks_uri"],
        "files": len(missing),
        "bytes": restored,
        "seconds": round(seconds, 1),
        "mb_per_s": megabytes_per_second(restored, seconds),
    }


def requested_rebuild(worker: Worker) -> frozenset[str]:
    """The parts mainnet.rebuild names (dumplings, index)."""
    return frozenset(worker.c.get("rebuild") or ())


def discard_parts(worker: Worker, parts: frozenset[str]) -> None:
    """Delete the parts mainnet.rebuild names from the working dataset; their S3 backups stay.

    The restore job holds the dataset and the index write lock. Everything moves aside first,
    so a killed job leaves only a .clear-* directory, which the next restore job removes.
    """
    trash = worker.root / f".clear-{worker.run_id}"
    index_trash = worker.index / f".clear-{worker.run_id}"
    moved = []
    if "dumplings" in parts and worker.dumps.exists():
        moved.append((worker.dumps, trash))
    if "index" in parts:
        moved += [(worker.index / name, index_trash) for name in INDEX_MEMBERS if (worker.index / name).exists()]
        (worker.index / ".writing").unlink(missing_ok=True)
    for path, destination in moved:
        destination.mkdir(parents=True, exist_ok=True)
        path.rename(destination / path.name)
    shutil.rmtree(trash, ignore_errors=True)
    shutil.rmtree(index_trash, ignore_errors=True)


def finish_rebuild(worker: Worker, blocks: JsonObject | None, refilled: JsonObject | None, **core: object) -> None:
    """Record a restore that left Dumplings or the index to be built again from the blocks."""
    refilled = refilled or {}
    finish_restore(
        worker,
        "rebuilt-from-archive",
        backups={**refilled.get("backups", {}), **({"core": core["backup"]} if core else {})},
        parts={**({"core": core["part"]} if core else {}), **refilled.get("parts", {})},
        blocks=blocks or {"files": 0},
        rebuilt=sorted(name for name, missing in missing_parts(worker).items() if missing),
        host=socket.gethostname(),
    )


def restore_core_checkpoint(worker: Worker, backup: str, manifest: JsonObject) -> JsonObject:
    """Put the Core checkpoint alone into an empty dataset whose other backups were deleted.

    Only when its block files and the archive together hold the whole history, so Core
    keeps the very files the archive was made from and nothing is downloaded again.
    """
    staging = worker.root / f".restore-{worker.run_id}"
    blocks = staging / "core" / worker.core_dir.relative_to(worker.root) / "blocks"
    try:
        staging.mkdir(parents=True)
        part = restore_part(
            worker,
            "core",
            backup,
            manifest["archive_size"],
            staging / "core",
        )
        archive_objects(worker, pruned_files(worker, blocks, staging / "core/archive-state"))
        for entry in (staging / "core").iterdir():
            entry.rename(worker.root / entry.name)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return part


def restore(worker: Worker) -> None:
    """Job 0: fill an empty working dataset from the S3 backups, or the part deleted from it.

    The working copy on multijob storage can expire. A completely empty one is restored
    from three backups of one synchronization. Where the Core data stayed, a missing
    Scanner or index comes back alone (``restore_missing``); any other partial dataset is
    never mixed with backups, and the producer refuses it. A dataset whose index a failed
    job left unfinished is emptied first, but only once the backups replacing it check out.
    """
    worker.stage = "restore"
    worker.acquire_dataset()
    worker.reset_state()
    # Only a killed restore leaves these; both locks are held, so none is in use.
    leftovers = (".restore-*", ".clear-*")
    for leftover in (path for base in (worker.root, worker.index) for name in leftovers for path in base.glob(name)):
        shutil.rmtree(leftover)
    # A reanalysis: the named parts are built again from the blocks, never refilled from S3.
    rebuild = requested_rebuild(worker)
    if rebuild:
        worker.progress("rebuild-discard", parts=sorted(rebuild))
        discard_parts(worker, rebuild)
    present = worker.dataset_members()
    unfinished = (worker.index / ".writing").exists()
    backups = {
        name: prefix.rstrip("/") + "/manifest.json"
        for name, prefix in (
            ("core", worker.c["backup_uri"]),
            ("index", worker.c["index_backup_uri"]),
            ("dumplings", worker.c["dumplings_uri"]),
        )
    }
    if present and not unfinished:
        refilled = restore_missing(worker, backups, rebuild)
        if any(missing_parts(worker).values()):
            blocks = restore_archived_blocks(worker)
            if blocks is not None:
                finish_rebuild(worker, blocks, refilled)
                return
        if refilled:
            finish_restore(worker, "restored-missing", **refilled)
        else:
            finish_restore(worker, "skipped-not-empty", present=[str(path) for path in present])
        return
    worker.progress("restore-check")
    manifests = {
        name: worker.storage.cat_json(uri, timeout=120) if worker.storage.exists(uri) else None
        for name, uri in backups.items()
    }
    # A part to build again is not taken from its backup, which stays until the checkpoint.
    found = {name: value for name, value in manifests.items() if value is not None and name not in rebuild}
    missing = sorted(backups.keys() - found.keys())
    if not found:
        if unfinished:
            raise ValueError("The index is unfinished and S3 holds no backups to replace it")
        if worker.storage.listing(worker.c["blocks_uri"].rstrip("/") + "/*"):
            raise ValueError(
                "S3 holds archived blocks but no backups; a new initial download would mix its block files "
                "with the archived ones. Restore the backups or empty " + worker.c["blocks_uri"]
            )
        finish_restore(worker, "skipped-no-backup")
        return
    if missing:
        if unfinished or "core" in missing:
            raise ValueError("S3 lacks the backups " + ", ".join(missing) + "; the working dataset cannot be restored")
        # Dumplings or the index backup was deleted on purpose, to scan again: Core comes back
        # with the archived block files, the deleted part is built again from them.
        try:
            core = restore_core_checkpoint(worker, backups["core"], found["core"])
        except ValueError as error:
            raise ValueError(
                "S3 lacks the backups " + ", ".join(missing) + f" and the block archive cannot replace them: {error}"
            ) from error
        refilled = restore_missing(worker, backups, rebuild)
        finish_rebuild(worker, restore_archived_blocks(worker), refilled, backup=backups["core"], part=core)
        return
    core, index, dumplings = found["core"], found["index"], found["dumplings"]
    mismatches = [
        label
        for label, matches in (
            ("the Core checkpoint names another index backup", core.get("index_backup") == backups["index"]),
            ("run IDs differ", core.get("run_id") == index.get("run_id") == dumplings.get("run_id")),
            (
                "heights differ",
                core.get("height") == index.get("exported_max_block") == dumplings.get("last_processed_height"),
            ),
            ("parser resume bytes differ", all(core.get(key) == index.get(key) for key in SIGNATURE_KEYS)),
        )
        if not matches
    ]
    if mismatches:
        raise ValueError("The S3 backups do not belong together: " + "; ".join(mismatches))
    if unfinished:
        worker.discard_dataset()
    started = time.monotonic()
    raw = {}
    if worker.c.get("measure_download"):
        worker.progress("raw-download", height=core["height"])
        raw = {
            name: raw_download(worker, name, value["archive_uri"], value["archive_size"])
            for name, value in (("core", core), ("index", index))
        }
    worker.progress("restore-download", height=core["height"])
    staging = worker.root / f".restore-{worker.run_id}"
    index_staging = worker.index / f".restore-{worker.run_id}"
    try:
        staging.mkdir()
        index_staging.mkdir(parents=True)
        parts = {
            "core": restore_part(
                worker,
                "core",
                backups["core"],
                core["archive_size"],
                staging / "core",
            ),
            "dumplings": restore_part(
                worker,
                "dumplings",
                backups["dumplings"],
                sum(dumplings["files"].values()),
                staging / "Scanner",
            ),
            "index": restore_part(
                worker,
                "index",
                backups["index"],
                index["archive_size"],
                index_staging / "index",
            ),
        }
        # Every backup is downloaded and verified; only now does any of it take its place.
        for entry in (staging / "core").iterdir():
            entry.rename(worker.root / entry.name)
        worker.dumps.mkdir()
        (staging / "Scanner").rename(worker.dumps / "Scanner")
        for entry in (index_staging / "index").iterdir():
            entry.rename(worker.index / entry.name)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
        shutil.rmtree(index_staging, ignore_errors=True)
    if not worker.index_matches_inventory():
        raise ValueError("The restored index does not match its file inventory")
    if resume_signature(worker.index, worker.core_dir / "blocks") != {key: core[key] for key in SIGNATURE_KEYS}:
        raise ValueError("The restored index and Core blocks do not belong together")
    finish_restore(
        worker,
        "restored",
        height=core["height"],
        hash=core["hash"],
        backups=backups,
        parts={name: {**part, **raw.get(name, {})} for name, part in parts.items()},
        total_seconds=round(time.monotonic() - started, 1),
        host=socket.gethostname(),
    )
