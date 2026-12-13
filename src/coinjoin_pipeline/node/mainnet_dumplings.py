"""Validate the Scanner checkpoint and publish or restore its verified S3 mirror."""

from __future__ import annotations

import shutil
from pathlib import Path

from coinjoin_pipeline.node.index_store import utc_now
from coinjoin_pipeline.node.mainnet_worker import Worker, file_sizes, is_sha256, read_json
from coinjoin_pipeline.node.s5client import new_staging, stream_sha256

# The lists compared by a Dumplings version (exporters.version_rows.SCANNER_FILES).
SCANNER_LISTS = ("Wasabi2CoinJoins.txt", "WasabiCoinJoins.txt", "SamouraiCoinJoins.txt", "OtherCoinJoins.txt")


def scanner_hashes(scanner: Path) -> dict[str, str]:
    """Fingerprint the detection lists so a reader can check even equal-sized replacements."""
    hashes = {}
    for name in SCANNER_LISTS:
        path = scanner / name
        if path.is_file():
            with path.open("rb") as stream:
                hashes[name] = stream_sha256(stream)
    return hashes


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


def publish_dumplings(worker: Worker, height: int) -> str:
    """Mirror Scanner/ incrementally; manifest.json, written last, makes the copy readable.

    Only changed files travel. The copy is checked by object sizes, never read back.
    """
    scanner = worker.dumps / "Scanner"
    scanner_complete(scanner, height)
    prefix = worker.c["dumplings_uri"].rstrip("/")
    manifest_uri = prefix + "/manifest.json"
    files = file_sizes(scanner)
    worker.storage.remove(manifest_uri)
    worker.progress("dumplings-backup")
    worker.storage.run("sync", "--delete", str(scanner) + "/", prefix + "/Scanner/", check=True, timeout=6 * 3600)
    if worker.storage.sizes(prefix + "/Scanner/") != files:
        raise ValueError("The Dumplings copy in S3 does not match Scanner/")
    manifest = {
        "run_id": worker.run_id,
        "last_processed_height": height,
        "files": files,
        "list_sha256": scanner_hashes(scanner),
        "upload_validation": "size-only",
        "uploaded_at": utc_now(),
    }
    worker.publish_json(manifest_uri, manifest)
    return manifest_uri


def restore_dumplings(worker: Worker, manifest_uri: str, destination: Path) -> None:
    """Explicit recovery of Scanner/ into a new directory, checked against the manifest."""
    files = worker.storage.cat_json(manifest_uri).get("files")
    if (
        not isinstance(files, dict)
        or not files
        or any(name.startswith("/") or ".." in Path(name).parts for name in files)
    ):
        raise ValueError("Invalid Dumplings manifest")
    staging = new_staging(destination)
    try:
        worker.storage.copy(manifest_uri.rsplit("/", 1)[0] + "/Scanner/*", str(staging) + "/", timeout=6 * 3600)
        if file_sizes(staging) != files:
            raise ValueError("The restored Scanner/ does not match its manifest")
        staging.rename(destination)
    finally:
        if staging.exists():
            shutil.rmtree(staging)
