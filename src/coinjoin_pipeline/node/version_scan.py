"""The PBS job that scans the whole chain with every Dumplings version of a comparison.

Dumplings reads every block and its undo data from Bitcoin Core, and the synchronization keeps
Core pruned. The job rebuilds the whole chain once on its own scratch, from the Core checkpoint
and the block archive in S3, and lets all versions scan it at the same time. It uses the Core
side of the mainnet synchronization's worker (``mainnet_worker``, ``mainnet_restore``) over a
dataset of its own, so neither the synchronization's working data nor its backups change.

Standard library only and Python 3.8 syntax, like every module a job ships.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from pathlib import Path
from typing import cast

from exporters.artifact_paths import STAGED_EXPORTERS_DIR, VERSION_ROWS_DIR

from coinjoin_pipeline.node.mainnet_memory import memory_mb
from coinjoin_pipeline.node.mainnet_restore import restore_archived_blocks, restore_core_checkpoint
from coinjoin_pipeline.node.mainnet_dumplings import SCANNER_LISTS, scanner_hashes
from coinjoin_pipeline.node.mainnet_worker import Settings, Worker, is_count, read_json
from coinjoin_pipeline.node.stage import Stage, StageFailure
from coinjoin_pipeline.node.stage_settings import ScannedVersion, VersionScanSettings

POLL_SECONDS = 60
# Once the chain is rebuilt Core only serves blocks, and the memory is Dumplings'.
SERVING_DBCACHE_MB = 1024


def chain_worker(stage: Stage, settings: VersionScanSettings) -> Worker:
    """The synchronization's worker over a dataset on this job's scratch."""
    work = stage.scratch / "chain-work"
    root = stage.scratch / "chain"
    for directory in (work, root):
        directory.mkdir(parents=True)
    values: Settings = {
        "run_id": stage.run_id,
        "root": str(root),
        "index_dir": str(stage.scratch / "no-index"),
        "log_root": str(stage.scratch / "chain-logs"),
        "network": settings["network"],
        "state_uri": f"{stage.settings['log_prefix']}/{stage.name}",
        "backup_uri": settings["core_backup_uri"],
        "blocks_uri": settings["blocks_uri"],
        "dumplings_uri": settings["dumplings_uri"],
        "endpoint": stage.settings["endpoint"],
        "credentials": stage.settings["credentials"],
        "profile": stage.settings["profile"],
        "core_image": settings["core_image"],
        "blocksci_image": "",
        "dbcache_mb": SERVING_DBCACHE_MB,
        "poll_seconds": POLL_SECONDS if settings["network"] == "bitcoin" else 1,
        "pbs_resources": {"ncpus": stage.settings["ncpus"], "mem": settings["mem"]},
    }
    worker = Worker(values, work)
    worker.stage = "scan"
    return worker


def serve_chain(stage: Stage, worker: Worker, settings: VersionScanSettings) -> dict:
    """Rebuild the chain of the checkpoint and start Core over it, offline; the checkpoint's manifest."""
    backup = settings["core_backup_uri"].rstrip("/") + "/manifest.json"
    manifest = stage.storage.cat_json(backup)
    height, block_hash = manifest["height"], manifest["hash"]
    stage.log(f"restoring Core at height {height} from {backup}")
    restore_core_checkpoint(worker, backup, manifest)
    blocks = restore_archived_blocks(worker)
    if blocks is not None:
        stage.log(f"brought back {blocks['files']} block files in {blocks['seconds']} s; reindexing Core")
        started = time.monotonic()
        # Core is the only process of the reindex; the rest of the memory is its cache.
        worker.reindex_core(max(450, memory_mb(settings["mem"]) * 3 // 4))
        stage.log(f"reindex took {time.monotonic() - started:.0f} s")
    worker.start_core(True)
    frozen = worker.settled_chain()
    if frozen["blocks"] < height or worker.rpc("getblockhash", str(height)) != block_hash:
        raise StageFailure(f"Core ends at {frozen['blocks']} without the checkpoint's block {height} {block_hash}")
    # Core may hold blocks archived after the checkpoint; a version scans them too, as Dumplings takes only Core's tip.
    later = [worker.rpc("getblockhash", str(number)) for number in range(height + 1, frozen["blocks"] + 1)]
    return {
        "height": height, "hash": block_hash, "run_id": manifest["run_id"],
        "tip": frozen["blocks"], "later_blocks": later,
    }


def scan(worker: Worker, version: ScannedVersion, settings: VersionScanSettings, tip: int) -> Path:
    """Scan the chain with one version; its Scanner/."""
    directory = worker.root / version["stage"]
    directory.mkdir()
    regtest = worker.chain == "regtest"
    inputs = settings["min_ww2_inputs"]
    command = worker.container_command(
        str(version["image"]),
        "dotnet",
        "/app/Dumplings.Cli.dll",
        "sync",
        "--include-tip",
        f"--frozen-height={tip}",
        f"--rpccookiefile={worker.core_dir / '.cookie'}",
        f"--rpcurl=http://127.0.0.1:{worker.port}/",
        f"--network={worker.chain}",
        # Dumplings takes both only on regtest.
        *([f"--startheight={worker.scan_start}"] if regtest else []),
        *([f"--min-ww2-inputs={inputs}"] if regtest and inputs is not None else []),
        cwd=directory,
    )
    worker.run_command(command, version["stage"])
    scanner = directory / "Scanner"
    reached = int((scanner / "LastProcessedBlockHeight.txt").read_text())
    if reached != tip:
        raise StageFailure(f"{version['stage']} stopped at height {reached} of {tip}")
    return scanner


def published_copy(stage: Stage, settings: VersionScanSettings, chain: dict) -> Path:
    """Download one complete publication from the synchronization that produced the Core checkpoint."""
    uri = settings["dumplings_uri"].rstrip("/")
    manifest_uri = f"{uri}/manifest.json"
    manifest = stage.storage.cat_json(manifest_uri)
    found = manifest.get("last_processed_height")
    if not is_count(found) or found != chain["height"]:
        raise StageFailure(f"the published Dumplings copy ends at {found}, the Core checkpoint at {chain['height']}")
    if not manifest.get("run_id") or manifest["run_id"] != chain["run_id"]:
        raise StageFailure("the published Dumplings copy and Core checkpoint come from different synchronizations")
    files = manifest.get("files")
    scanner = stage.scratch / "published"
    scanner.mkdir()
    for name in (*SCANNER_LISTS, "ChainCheckpoint.json"):
        if not isinstance(files, dict) or not is_count(files.get(name)):
            raise StageFailure(f"the published Dumplings manifest lacks a valid size for {name}")
        path = scanner / name
        stage.storage.copy(f"{uri}/Scanner/{name}", str(path))
        if path.stat().st_size != files[name]:
            raise StageFailure(f"published Dumplings {name} does not match its manifest")
    # The publisher removes the manifest before replacing any of the lists and writes it last.
    if stage.storage.cat_json(manifest_uri) != manifest:
        raise StageFailure("the published Dumplings copy changed during download")
    anchor = read_json(scanner / "ChainCheckpoint.json")
    if anchor.get("height") != found or anchor.get("hash") != chain["hash"]:
        raise StageFailure("the published Dumplings chain anchor differs from the Core checkpoint")
    if "list_sha256" in manifest and scanner_hashes(scanner) != manifest["list_sha256"]:
        raise StageFailure("the published Dumplings list checksums do not match the manifest")
    return scanner


def tx0_notes(scanner: Path) -> list[str]:
    """Dumplings records one height, transaction ID and reason per missed Tx0."""
    misses = scanner / "Tx0CandidateMisses.txt"
    if not misses.is_file():
        return []
    with misses.open(encoding="utf-8") as lines:
        counts = Counter(line.split()[-1] for line in lines if line.strip())
    return [f"Tx0 candidates ({reason}): {count}" for reason, count in sorted(counts.items())]


def publish_rows(stage: Stage, version: ScannedVersion, scanner: Path, chain: dict) -> None:
    output = stage.scratch / "rows" / version["stage"]
    output.mkdir(parents=True)
    script = stage.work / STAGED_EXPORTERS_DIR / "version_rows.py"
    command = [sys.executable, str(script), "dumplings", str(scanner), str(output)]
    later = stage.scratch / "later-blocks.txt"
    later.write_text("".join(f"{block}\n" for block in chain["later_blocks"]))
    subprocess.run([*command, "--exclude-blocks", str(later)], check=True)
    record = {
        "input": {"height": chain["height"], "hash": chain["hash"]},
        # The synchronization refuses such a scan; here it is one of the version's results.
        "notes": tx0_notes(scanner),
    }
    (output / "version.json").write_text(json.dumps(record, indent=2) + "\n")
    stage.upload(output, f"{version['stage']}/{VERSION_ROWS_DIR}")


def publish_logs(stage: Stage, worker: Worker) -> None:
    """The output of Core and of every Dumplings version, whatever the outcome."""
    destination = f"{stage.settings['log_prefix']}/{stage.name}/"
    stage.storage.run("sync", f"{worker.logs}/", destination, check=True, timeout=None)


def chain_scan(stage: Stage) -> None:
    """Every Dumplings version over one Core holding the whole chain."""
    settings = cast(VersionScanSettings, stage.settings)
    stage.download(STAGED_EXPORTERS_DIR)
    worker = chain_worker(stage, settings)
    worker.logs.mkdir(parents=True)
    stage.finalizers.append(lambda: publish_logs(stage, worker))
    try:
        chain = serve_chain(stage, worker, settings)
        scanners = {
            version["stage"]: published_copy(stage, settings, chain)
            for version in settings["versions"] if version["image"] is None
        }
        scanned = [version for version in settings["versions"] if version["image"] is not None]
        stage.log(f"scanning to height {chain['tip']} with {len(scanned)} versions")
        with ThreadPoolExecutor(max(1, len(scanned))) as pool:
            jobs = {version["stage"]: pool.submit(scan, worker, version, settings, chain["tip"]) for version in scanned}
            ended, running = wait(jobs.values(), return_when=FIRST_EXCEPTION)
            if running:
                # One version failed: the comparison cannot be made, so the others need not finish.
                worker.cleanup()
                for job in ended:
                    job.result()
        scanners.update({name: job.result() for name, job in jobs.items()})
        worker.stop_core()
    finally:
        worker.cleanup()
    for version in settings["versions"]:
        publish_rows(stage, version, scanners[version["stage"]], chain)
    shutil.rmtree(worker.root, ignore_errors=True)
