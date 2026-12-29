"""Re-export stored runs offline into a fresh directory, optionally comparing an earlier export."""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BLOCKSCI_ANALYSIS_DIR,
    COINJOIN_ANALYSIS_DIR,
    DUMPLINGS_DIR,
    EMULATOR_DIR,
    LIQUIDITY_DATASET,
    LIQUIDITY_EVENTS_CSV,
    MAPPINGS_DIR,
    REPORT_DIR,
    REPORT_FILE,
)
from exporters.cli import main as export
from exporters.common import file_sha256, load_json

INPUT_DIRS = (BLOCKSCI_ANALYSIS_DIR, COINJOIN_ANALYSIS_DIR, EMULATOR_DIR, MAPPINGS_DIR, DUMPLINGS_DIR)
SIDECARS = ("emulator_data.json", LIQUIDITY_DATASET, LIQUIDITY_EVENTS_CSV)


def replay(source: Path, destination: Path) -> None:
    """Keep the original relative paths: label verification resolves sources inside the run."""
    analysis = load_json(source / ANALYSIS_ARTIFACT_FILE)
    destination.mkdir()
    for name in INPUT_DIRS:
        if (source / name).is_dir():
            shutil.copytree(source / name, destination / name)
    args = ["--run-dir", str(destination.resolve()), "--mode", analysis["mode"]]
    for key, value in analysis["parameters"].items():
        if key.startswith("joinmarket_") and value is None:
            continue
        args.extend(["--" + key.replace("_", "-"), "default" if value is None else str(value)])
    if export(args):
        raise RuntimeError(f"Export failed for {source}")


def differences(before: dict, after: dict) -> list[str]:
    """Compare every field, including newly added or missing keys and changes of JSON types."""
    return sorted(
        key
        for key in before.keys() | after.keys()
        if key not in before
        or key not in after
        or json.dumps(before[key], sort_keys=True) != json.dumps(after[key], sort_keys=True)
    )


def compare(before: Path, after: Path) -> dict:
    reports, inputs, provenance = [], [], []
    for root in (before, after):
        report = load_json(root / REPORT_FILE)
        manifest = report.pop("run_manifest")
        inputs.append({key: manifest.pop(key) for key in ("inputs", "exported_blocks")})
        # Only the absolute source location changes when replaying in separate directories.
        if report.get("scenario") is not None:
            manifest["scenario.source"] = report["scenario"].pop("source")
        manifest["comparison"] = report.pop("run_manifest_comparison")
        provenance.append(manifest)
        for name in SIDECARS:
            path = root / REPORT_DIR / name
            if path.exists():
                report[name] = file_sha256(path)
        reports.append(report)
    return {
        "inputs": differences(*inputs),
        "analytics": differences(*reports),
        "provenance": differences(*provenance),
        "exporters_sha256": [m["source_trees"]["exporters_sha256"] for m in provenance],
        "checked": sorted(reports[0]),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="New directory, never overwritten")
    parser.add_argument("--reference", type=Path, help="An earlier --out for these same run IDs")
    parser.add_argument("runs", type=Path, nargs="+")
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    results = {}
    for run in args.runs:
        output = args.out / run.name
        replay(run, output)
        if args.reference:
            results[run.name] = compare(args.reference / run.name, output)
    if args.reference:
        text = json.dumps(results, indent=2, sort_keys=True)
        (args.out / "comparison.json").write_text(text + "\n", encoding="utf-8")
        print(text)
    return int(any(result["inputs"] or result["analytics"] for result in results.values()))


if __name__ == "__main__":
    raise SystemExit(main())
