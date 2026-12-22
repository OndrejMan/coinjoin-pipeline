"""Verify a local run against its saved report without rerunning the analyzers."""

from __future__ import annotations

import argparse
from pathlib import Path

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    EMULATOR_DIR,
    LABEL_MANIFEST_FILE,
    REPORT_FILE,
    REPORT_EXPORTERS_DIR,
    STAGED_EXPORTERS_DIR,
)
from exporters.common import load_json, nested_get, tree_sha256
from exporters.emulator_data import verified_producer_label_sources
from exporters.manifest import exported_blocks_digest, report_input_hashes
from exporters.verify_chain import SHA256_HEX

from .console import EXIT_FAILURE, EXIT_OK, fail


def digest_status(expected: object, actual: str | None) -> str:
    if expected is None:
        return "UNRECORDED"
    if not isinstance(expected, str) or not SHA256_HEX.fullmatch(expected):
        return "INVALID"
    if actual is None:
        return "MISSING"
    return "OK" if expected == actual else "MODIFIED"


def verify_run(run: Path, exporters_dir: Path | None = None, blocksci_analysis: Path | None = None) -> dict[str, str]:
    """Only enumerate known inputs on disk. A report cannot supply paths to open."""
    manifest = load_json(run / REPORT_FILE).get("run_manifest")
    if not isinstance(manifest, dict) or not manifest:
        raise ValueError(f"No run_manifest in {run / REPORT_FILE}")
    expected = manifest.get("inputs", {})
    if not isinstance(expected, dict):
        raise ValueError("Invalid run_manifest.inputs")
    actual = report_input_hashes(run, blocksci_analysis)
    required = {ANALYSIS_ARTIFACT_FILE, BASELINE_FILE}
    emulator = manifest.get("mode") != "external"
    if emulator:
        required.add(LABEL_MANIFEST_FILE)
    checks = {
        name: digest_status(expected.get(name), actual.get(name))
        for name in sorted(required | expected.keys() | actual.keys())
    }
    if emulator and checks[LABEL_MANIFEST_FILE] == "OK":
        protocol = nested_get(manifest, ("execution", "coinjoin_type"))
        _, labels = verified_producer_label_sources(run / EMULATOR_DIR, str(protocol))
        checks["Emulator label sources"] = (
            "OK" if labels["independent"] else f"UNVERIFIED ({labels['unavailable_reason']})"
        )

    blocks = manifest.get("exported_blocks")
    count = blocks.get("count") if isinstance(blocks, dict) else None
    if blocks is None:
        checks["Exported blocks"] = "UNRECORDED"
    elif not isinstance(count, int) or isinstance(count, bool) or count < 0:
        checks["Exported blocks"] = "INVALID"
    else:
        local = exported_blocks_digest(run)
        status = digest_status(blocks.get("sha256"), local["sha256"])
        if local["count"] < count or (emulator and not local["count"]):
            status = "MISSING"
        elif local["count"] > count:
            status = "MODIFIED"
        checks[f"Exported blocks ({local['count']}/{count})"] = status

    if exporters_dir is None:
        exporters_dir = run / STAGED_EXPORTERS_DIR
        if not exporters_dir.exists():
            exporters_dir = run / REPORT_EXPORTERS_DIR
    checks["Exporter source code"] = digest_status(
        nested_get(manifest, ("source_trees", "exporters_sha256")),
        tree_sha256(exporters_dir),
    )
    return checks


def main(argv: list[str], *, runs_root: Path, explicit_runs_root: bool = False) -> int:
    parser = argparse.ArgumentParser(prog="cjp verify", description=__doc__)
    parser.add_argument("run", help="Run ID under --runs-root or a local directory (use ./name for a local copy).")
    parser.add_argument(
        "--exporters-dir", type=Path, help=f"Exporter source tree (default: RUN/{STAGED_EXPORTERS_DIR} or the report copy)."
    )
    parser.add_argument(
        "--blocksci-analysis", type=Path, help="Override the BlockSci artifact, absolute or relative to the run."
    )
    args = parser.parse_args(argv)
    run = Path(args.run).expanduser()
    if args.run == run.name and (explicit_runs_root or not run.exists()):
        run = runs_root / run
    print(f"Run: {run.absolute()}")
    try:
        checks = verify_run(run, args.exporters_dir, args.blocksci_analysis)
    except (OSError, ValueError) as error:
        return fail(str(error), code=EXIT_FAILURE)
    for name, status in checks.items():
        print(f"{name}: {status}")
    result = "OK" if all(status == "OK" for status in checks.values()) else "INCOMPLETE"
    if "MODIFIED" in checks.values():
        result = "MODIFIED"
    print(f"Integrity: {result}")
    return EXIT_OK if result == "OK" else EXIT_FAILURE
