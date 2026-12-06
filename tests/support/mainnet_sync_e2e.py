"""Configuration, resource guards and recovery assertions for the real sync E2E.

Both networks run the production CLI and workers. This helper never starts a
container, contacts Bitcoin peers or reads a remote service.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil

import yaml

MAINNET_MAX_HEIGHT = 450_000
MAINNET_GENESIS = "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"


def read_json(path: Path) -> dict:
    return json.loads(path.read_text())


def configuration(work: Path, endpoint: str, run: str, mode: str, target: int) -> dict:
    if mode not in {"mainnet", "regtest"}:
        raise ValueError("Unknown test network")
    if not 1 <= target < MAINNET_MAX_HEIGHT:
        raise ValueError("Test target must stay below the mainnet height guard")
    network = {"network": "bitcoin", "reorg_reserve": 2016}
    if mode == "regtest":
        network = {"network": "bitcoin_regtest", "scan_start_height": 1, "reorg_reserve": 288}
    return {
        "action": "mainnet-sync",
        "run_id": run,
        "runs_root": str(work / "runs"),
        "artifacts": {
            "endpoint_url": endpoint,
            "credentials_file": str(work / "credentials"),
            "profile": "local",
        },
        "mainnet": {
            **network,
            "target_height": target,
            "root": str(work / "data"),
            "clear_after_sync": os.environ.get("MAINNET_TEST_CLEAR") == "1",
            "core_image": str(work / "images/core.sif"),
            "dumplings_image": str(work / "images/dumplings.sif"),
            "dbcache_mb": 1024 if mode == "mainnet" else 128,
            "poll_seconds": 1,
            "state_uri": "s3://local-mainnet-sync/sync",
            "blocks_uri": "s3://local-mainnet-sync/blocks",
            "dumplings_uri": "s3://local-mainnet-sync/dumplings",
            "backup_uri": "s3://local-mainnet-sync/core",
            # A reanalysis names the parts to build again (MAINNET_TEST_REBUILD=dumplings,index).
            "rebuild": [part for part in os.environ.get("MAINNET_TEST_REBUILD", "").split(",") if part],
        },
        "blocksci": {
            "index_dir": str(work / "index"),
            "index_backup_uri": "s3://local-mainnet-sync/index",
        },
        "images": {"blocksci": str(work / "images/blocksci.sif")},
        "pbs": {
            "restore": {
                "ncpus": 1,
                "mem": "2gb",
                "scratch": "2gb",
                "scratch_type": "local",
                "walltime": "01:00:00" if mode == "mainnet" else "00:20:00",
            },
            # A reindex only when the restore job brought block files back from the archive.
            "reindex": {
                "ncpus": 2,
                "mem": "8gb" if mode == "mainnet" else "2gb",
                "scratch": "2gb",
                "scratch_type": "local",
                "walltime": "03:00:00" if mode == "mainnet" else "00:20:00",
            },
            "producer": {
                "ncpus": 2,
                "mem": "8gb" if mode == "mainnet" else "4gb",
                "scratch": "2gb",
                "scratch_type": "local",
                "walltime": "06:00:00" if mode == "mainnet" else "00:25:00",
            },
            "blocksci": {
                "ncpus": 4,
                "mem": "16gb" if mode == "mainnet" else "8gb",
                "scratch": "4gb",
                "scratch_type": "local",
                "walltime": "08:00:00" if mode == "mainnet" else "00:20:00",
            },
            "checkpoint": {
                "ncpus": 2,
                "mem": "4gb" if mode == "mainnet" else "2gb",
                "scratch": "2gb",
                "scratch_type": "local",
                "walltime": "01:00:00" if mode == "mainnet" else "00:20:00",
            },
            "pack": {
                "ncpus": 2,
                "mem": "2gb",
                "scratch": "2gb",
                "scratch_type": "local",
                "walltime": "00:20:00",
            },
            "clear": {
                "ncpus": 1,
                "mem": "2gb",
                "scratch": "1gb",
                "scratch_type": "local",
                "walltime": "00:10:00",
            },
        },
    }


def guard(work: Path, mode: str, max_data_mb: int) -> None:
    if mode == "mainnet":
        for name in (work / "data/sync").glob("producer.json"):
            # The worker replaces progress atomically; no partially written JSON is read.
            height = read_json(name).get("height")
            if height is not None and height > MAINNET_MAX_HEIGHT:
                raise ValueError(f"Mainnet height guard exceeded: {height}")
    size = 0
    for directory in ("data", "index", "minio", "recovered", "recovered-index"):
        for path in (work / directory).rglob("*"):
            try:
                if not path.is_symlink() and path.is_file():
                    size += path.stat().st_size
            except FileNotFoundError:
                pass  # Core and MinIO may rotate files while the test checks the budget.
    if size > max_data_mb * 1024 * 1024:
        raise ValueError(f"Test data guard exceeded: {size // (1024 * 1024)} MiB > {max_data_mb} MiB")


def check_height(done: dict, mode: str, target: int) -> None:
    assert done["state"] == "done"
    assert done["network"] == ("bitcoin" if mode == "mainnet" else "bitcoin_regtest")
    assert done["requested_target_height"] == target
    assert done["dumplings_height"] == done["height"]
    if mode == "mainnet":
        assert target <= done["height"] <= MAINNET_MAX_HEIGHT, "Mainnet did not stop near the bounded target"
    else:
        assert done["height"] == target


def check_first(work: Path, done_path: Path, mode: str, target: int) -> None:
    check_height(read_json(done_path), mode, target)
    if mode == "regtest":
        files = sorted((work / "data/bitcoin/regtest/blocks").glob("blk*.dat"))
        assert files and files[0].name != "blk00000.dat", "Regtest must really prune old block files"
    assert not (work / "data/.sync-active").exists()


def requires_block_archive(work: Path, mode: str) -> bool:
    chain = "bitcoin" if mode == "mainnet" else "bitcoin/regtest"
    files = sorted((work / "data" / chain / "blocks").glob("blk*.dat"))
    assert files, "Core block files are missing"
    # The archiver retains its two newest files. A bounded mainnet can fit
    # entirely in those files; regtest must still exercise archival and pruning.
    return (
        mode == "regtest"
        or (work / "data/archive-state/blk00000.dat.json").is_file()
        or files[-1].name >= "blk00002.dat"
    )


def check_final(work: Path, token: str, mode: str, target: int) -> dict:
    first = read_json(work / "first-done.json")
    done = read_json(work / "second-done.json")
    assert done["run_id"] == f"local-sync-{token}-2", "second-done.json must hold the second run"
    check_height(done, mode, target)
    assert done["height"] > first["height"], "The second generation must advance the existing index"
    chain = "bitcoin" if mode == "mainnet" else "bitcoin/regtest"
    assert (work / "recovered" / chain / "chainstate").is_dir()
    scanner = work / "recovered/dumplings/Scanner"
    assert (scanner / "Tx0Candidates.txt").is_file()
    assert int((scanner / "LastProcessedBlockHeight.txt").read_text()) == done["height"]
    if mode == "regtest":
        assert not (work / "recovered/bitcoin/regtest/blocks/blk00000.dat").exists()
    index = read_json(work / "recovered-index-info.json")
    core = read_json(work / "recovered-core-info.json")
    assert index["blocks"] == done["height"] + 1
    assert index["height"] == core["blocks"] == done["height"]
    assert index["hash"] == core["bestblockhash"] == done["hash"]
    assert core["chain"] == ("main" if mode == "mainnet" else "regtest")
    assert index["genesis"] == (work / "recovered-genesis.txt").read_text().strip()
    if mode == "mainnet":
        assert index["genesis"] == MAINNET_GENESIS, "The test must use real Bitcoin mainnet"
        # This bounded history predates Dumplings' first supported CoinJoin height.
        assert not (scanner / "Tx0Candidates.txt").read_text().strip()
    assert core["pruned"] and not core["automatic_pruning"]
    assert read_json(work / "recovered-core-indexes.json") == {}
    archive_required = requires_block_archive(work, mode)
    # s5cmd ls lists by prefix: blk00000.dat comes with its blk00000.dat.json sidecar.
    lines = (work / "archived-oldest-block.json").read_text().splitlines()
    listed = [json.loads(line) for line in lines if line.strip()]
    archive = next((item for item in listed if not item.get("key", "").endswith(".json")), listed[0])
    if archive_required:
        assert archive["size"] > 0
        if mode == "regtest":
            assert archive["key"].endswith(".dat.zst"), "A pruned block file must be packed in S3"
    else:
        assert archive["state"] == "pending", "The active block files must stay in the Core checkpoint"
        assert (work / "recovered" / chain / "blocks/blk00000.dat").stat().st_size > 0
    core_backup = read_json(work / "core-manifest.json")
    assert core_backup["index_backup"] == done["index_backup"]
    assert core_backup["height"] == done["height"] and core_backup["hash"] == done["hash"]
    assert not (work / "data/.sync-active").exists()
    summary = {
        "network": mode,
        "first_height": first["height"],
        "target_height": target,
        "height": done["height"],
        "hash": done["hash"],
        "genesis": index["genesis"],
        "core_checkpoint": done["core_checkpoint"],
        "index_backup": done["index_backup"],
        "block_archive_verified": archive_required,
        "recovery_verified": True,
    }
    (work / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"PASS: {mode} two-generation Core/Dumplings/archive -> PBS/BlockSci -> verified backup recovery")
    return summary


def s3_listing(path: Path) -> dict[str, tuple[str, ...]]:
    """Key -> (date, time, size) from an `s5cmd ls` listing."""
    rows = {}
    for line in path.read_text().splitlines():
        *fields, key = line.split()
        rows[key] = tuple(fields)
    return rows


def check_restored(work: Path, token: str, mode: str, target: int) -> dict:
    """The third run started from an emptied working dataset that job 0 refilled from S3."""
    second = read_json(work / "second-done.json")
    restore = read_json(work / "third-restore.json")
    done = read_json(work / "data/sync/done.json")
    assert restore["run_id"] == done["run_id"] == f"local-sync-{token}-3"
    assert restore["action"] == "restored", restore
    assert restore["height"] == second["height"] and restore["hash"] == second["hash"]
    check_height(done, mode, target)
    assert done["height"] >= second["height"]
    # Restored archive markers: no block file archived before the restore is uploaded again.
    before, after = s3_listing(work / "blocks-before-restore.txt"), s3_listing(work / "blocks-after-restore.txt")
    assert before, "The block archive must not be empty before the restore"
    # A pruned file legitimately goes from raw to packed; only its content may not change.
    changed = sorted(key for key, value in before.items() if after.get(key) != value and key + ".zst" not in after)
    assert not changed, f"Block files archived again after the restore: {changed}"
    assert not (work / "data/.sync-active").exists()
    return {"restored_from_height": restore["height"], "height_after_restore": done["height"]}


def check_refused(work: Path, token: str) -> dict:
    """The fourth run found Core's chainstate gone and refused the rest before Core started."""
    restore = read_json(work / "data/sync/restore.json")
    producer = read_json(work / "data/sync/producer.json")
    assert restore["run_id"] == producer["run_id"] == f"local-sync-{token}-4"
    assert restore["action"] == "skipped-not-empty", restore
    assert producer["state"] == "failed", producer
    assert (work / "index/config.json").exists(), "The index that stayed must stay"
    assert not list((work / "data/bitcoin").glob("**/chainstate")), "Core must never be refilled alone"
    assert not (work / "data/sync/done.json").exists()
    assert not (work / "data/.sync-active").exists()
    return {"partial_dataset_refused": True}


def record(work: Path, extra: dict) -> None:
    path = work / "result.json"
    path.write_text(json.dumps({**read_json(path), **extra}, indent=2) + "\n")


def diagnostics(work: Path, result: Path, mode: str, status: int) -> None:
    result.mkdir(parents=True, exist_ok=True)
    (result / "exit-status").write_text(str(status) + "\n")
    (result / "test-network.txt").write_text(mode + "\n")
    # Keep full evidence in work. CI gets metadata and log tails, never large data or credentials.
    roots = [(work, result), (work / "data/sync", result / "workers"), (work / "runs", result / "submission")]
    for source, destination in roots:
        files = source.iterdir() if source == work else source.rglob("*")
        for path in files:
            if (
                not path.is_file()
                or path.is_symlink()
                or path.suffix not in {".json", ".yaml", ".log", ".txt", ".jobid"}
            ):
                continue
            output = destination / path.relative_to(source)
            output.parent.mkdir(parents=True, exist_ok=True)
            if path.suffix == ".log":
                with path.open("rb") as handle:
                    handle.seek(max(0, path.stat().st_size - 1024 * 1024))
                    output.write_bytes(handle.read())
            elif path.stat().st_size <= 4 * 1024 * 1024:
                shutil.copyfile(path, output)


def check_cleared(work: Path, token: str) -> None:
    """The last run's job emptied the working dataset and only state stayed behind."""
    assert read_json(work / "data/sync/done.json")["run_id"] == f"local-sync-{token}-5"
    assert read_json(work / "data/sync/clear.json")["state"] == "done"
    left = [path.name for path in (work / "data").iterdir()] + [path.name for path in (work / "index").iterdir()]
    assert not set(left) & {"bitcoin", "dumplings", "archive-state", "config.json", "parsed"}, left
    assert not any(name.startswith(".clear-") for name in left), left


def check_rebuilt(work: Path, token: str, mode: str, target: int) -> dict:
    """The sixth run found no Dumplings or index backup and built both from the block archive."""
    fifth = read_json(work / "fifth-done.json")
    restore = read_json(work / "data/sync/restore.json")
    producer = read_json(work / "data/sync/producer.json")
    done = read_json(work / "data/sync/done.json")
    run = f"local-sync-{token}-6"
    assert restore["run_id"] == done["run_id"] == run
    assert restore["action"] == "rebuilt-from-archive", restore
    assert restore["rebuilt"] == ["dumplings", "index"] and set(restore["parts"]) == {"core"}, restore
    if requires_block_archive(work, mode):
        assert restore["blocks"]["files"] > 0, restore
    check_height(done, mode, target)
    assert done["height"] == fifth["height"] and done["hash"] == fifth["hash"]
    assert producer["state"] == "done" and not (work / "data/core-reindex.json").exists()
    reindexed = read_json(work / "data/sync/reindex.json")
    assert reindexed["run_id"] == run, reindexed
    # Only block files brought back from the archive leave the reindex job work.
    assert reindexed["action"] == ("reindexed" if requires_block_archive(work, mode) else "skipped"), reindexed
    # A new scan from the first height and a new index of the whole history, at the same tip.
    dumplings = read_json(work / "dumplings-manifest-rebuilt.json")
    index = read_json(work / "index/manifest.json")
    assert dumplings["run_id"] == index["run_id"] == run
    assert dumplings["last_processed_height"] == index["exported_max_block"] == done["height"]
    # The restored files kept their archive markers: nothing was uploaded again.
    before, after = s3_listing(work / "blocks-before-rebuild.txt"), s3_listing(work / "blocks-after-rebuild.txt")
    changed = sorted(key for key, value in before.items() if after.get(key) != value and key + ".zst" not in after)
    assert before and not changed, f"Block files archived again after the rebuild: {changed}"
    assert not (work / "data/.sync-active").exists()
    return {"rebuilt_from_archive": restore["blocks"], "rebuilt_height": done["height"]}


def check_rebuild_requested(work: Path, token: str, mode: str, target: int) -> dict:
    """The seventh run built Dumplings and the index again on request: the restore job deleted
    them and brought the pruned blocks back, the reindex job reindexed Core, and the checkpoint
    replaced both backups."""
    sixth = read_json(work / "sixth-done.json")
    restore = read_json(work / "data/sync/restore.json")
    reindexed = read_json(work / "data/sync/reindex.json")
    producer = read_json(work / "data/sync/producer.json")
    done = read_json(work / "data/sync/done.json")
    run = f"local-sync-{token}-7"
    assert restore["run_id"] == reindexed["run_id"] == done["run_id"] == run
    assert (restore["action"], restore["rebuilt"]) == ("rebuilt-from-archive", ["dumplings", "index"]), restore
    if requires_block_archive(work, mode):
        assert restore["blocks"]["files"] > 0 and reindexed["action"] == "reindexed", (restore, reindexed)
    check_height(done, mode, target)
    assert done["height"] >= sixth["height"]
    dumplings = read_json(work / "dumplings-manifest-7.json")
    index = read_json(work / "index/manifest.json")
    assert dumplings["run_id"] == index["run_id"] == run
    assert dumplings["last_processed_height"] == index["exported_max_block"] == done["height"]
    # Every job records its real memory; Core runs through the reindex and the producer jobs.
    for job in (reindexed, producer):
        peaks = job.get("memory_peaks") or {}
        assert any(values.get("bitcoind_rss_anon", 0) > 0 for values in peaks.values()), (job["stage"], peaks)
    return {
        "rebuild_requested": {
            "height": done["height"],
            "reindex_seconds": reindexed.get("seconds"),
            "reindex_memory_peaks": reindexed["memory_peaks"],
            "producer_memory_peaks": producer["memory_peaks"],
        }
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action, names in {
        "config": ("work", "endpoint", "run", "mode", "target"),
        "guard": ("work", "mode", "max_data_mb"),
        "first": ("work", "done", "mode", "target"),
        "archive-required": ("work", "mode"),
        "final": ("work", "token", "mode", "target"),
        "restored": ("work", "token", "mode", "target"),
        "refused": ("work", "token"),
        "cleared": ("work", "token"),
        "rebuilt": ("work", "token", "mode", "target"),
        "rebuild-requested": ("work", "token", "mode", "target"),
        "diagnostics": ("work", "result", "mode", "status"),
    }.items():
        command = sub.add_parser(action)
        for name in names:
            command.add_argument(name, type=int if name in {"target", "max_data_mb", "status"} else str)
    args = parser.parse_args()
    work = Path(args.work)
    if args.action == "config":
        value = configuration(work, args.endpoint, args.run, args.mode, args.target)
        (work / f"{args.run}.yaml").write_text(yaml.safe_dump(value, sort_keys=False))
    elif args.action == "guard":
        guard(work, args.mode, args.max_data_mb)
    elif args.action == "first":
        check_first(work, Path(args.done), args.mode, args.target)
    elif args.action == "archive-required":
        print("yes" if requires_block_archive(work, args.mode) else "no")
    elif args.action == "final":
        check_final(work, args.token, args.mode, args.target)
    elif args.action == "cleared":
        check_cleared(work, args.token)
        print("PASS: the working dataset was cleared after the synchronization")
    elif args.action == "restored":
        record(work, check_restored(work, args.token, args.mode, args.target))
        print(f"PASS: {args.mode} emptied working dataset restored from S3 and synchronized again")
    elif args.action == "rebuilt":
        record(work, check_rebuilt(work, args.token, args.mode, args.target))
        print(f"PASS: {args.mode} Dumplings and BlockSci index rebuilt from the block archive")
    elif args.action == "rebuild-requested":
        record(work, check_rebuild_requested(work, args.token, args.mode, args.target))
        print(f"PASS: {args.mode} Dumplings and the index built again on request through the reindex job")
    elif args.action == "refused":
        record(work, check_refused(work, args.token))
        print("PASS: a partial working dataset is refused before Core starts")
    else:
        diagnostics(work, Path(args.result), args.mode, args.status)


if __name__ == "__main__":
    main()
