#!/usr/bin/env python3
"""Persist BlockSci detector, diagnostics, and clustering output for report assembly."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

if __package__ in {None, ""}:
    sys.path.append(str(Path(__file__).resolve().parents[2]))

from exporters.analysis_artifact import SCHEMA_VERSION, validate_detector_metadata
from exporters.artifact_paths import ANALYSIS_ARTIFACT_NAME, BASELINE_FILE, BLOCKSCI_ANALYSIS_DIR, EMULATOR_DIR
from exporters.blocksci_export.detector import (
    BLOCKSCI_IMPORT_ERROR,
    BlocksciBindings,
    baseline_block_heights,
    blocksci,
    export_blocksci_cluster_assignments_for_addresses,
    export_blocksci_mix_events,
    export_blocksci_records,
    export_subset_matching_records,
    open_chain,
    scan_window,
)
from exporters.common import JsonObject, load_json, save_json
from exporters.emulator_data import load_producer_labels, verified_producer_label_sources
from exporters.integration_diagnostics import build_integration_diagnostics
from exporters.normalization import iter_exported_blocks, load_first_wasabi2_block, output_address
from exporters.parameters import (
    INSPECTED_IMAGE_COMPONENTS,
    PRODUCER_IMAGE_COMPONENTS,
    Detector,
    ReportImages,
    add_detector_arguments,
    add_image_arguments,
    add_window_arguments,
)
from exporters.report_types import BlockSciAnalysisArtifact, SubsetMatchingAnalysis


def exported_addresses(run_dir: Path) -> set[str]:
    """Collect addresses from exported Bitcoin block JSON without baseline data."""
    addresses: set[str] = set()
    for _path, _height, block in iter_exported_blocks(run_dir):
        for tx in block.get("tx", []):
            for output in tx.get("vout", []):
                address = output_address(output)
                if address:
                    addresses.add(address)
    return addresses


def emulator_targets(run_dir: Path, protocol: str, diagnostics: JsonObject) -> dict[str, int | None]:
    """The baseline runs in parallel. Select confirmed rounds only after the independent scan."""
    raw = run_dir / EMULATOR_DIR
    sources, provenance = verified_producer_label_sources(raw, protocol)
    labels = load_producer_labels(raw, protocol, sources, provenance)
    if not provenance["independent"]:
        return {}
    return {
        row["txid"]: row["blocksci_block_height"]
        for row in diagnostics.get("target_txids", {}).get("details", [])
        if row["present_in_blocksci"] and row["txid"] in labels
    }


def export_explanations(
    module: BlocksciBindings,
    config: Path,
    detector: Detector,
    heights: dict[str, int | None],
    max_block: int | None,
    start_height: int | None,
    end_height: int | None,
) -> dict[str, JsonObject] | None:
    """Ask the same build and index as the bulk filter, never a Python approximation."""
    explain = getattr(module.heuristics, f"explain_{detector.coinjoin_type}", None)
    if explain is None:
        return None
    if not heights:
        return {}
    chain = open_chain(config, max_block)
    start, end = scan_window(chain, start_height, end_height)
    args = (detector.min_input_count,) if detector.coinjoin_type == "wasabi2" else ()
    return {
        txid: explain(chain.tx_with_hash(txid), *args)
        for txid, height in heights.items()
        if height is not None and start <= height < end
    }


def write_analysis(args: argparse.Namespace) -> Path:
    run_dir = args.run_dir.resolve()
    config_path = args.config.resolve()
    if blocksci is None:
        detail = f" Original import error: {BLOCKSCI_IMPORT_ERROR!r}." if BLOCKSCI_IMPORT_ERROR is not None else ""
        raise RuntimeError(
            f"BlockSci Python module is required to export BlockSci analysis.{detail}"
        ) from BLOCKSCI_IMPORT_ERROR

    pin_height = getattr(args, "pin_height", None)
    max_block = None if pin_height is None else pin_height + 1
    start_height = getattr(args, "scan_start_height", None)
    end_height = getattr(args, "scan_end_height", None)
    detector = Detector.from_args(args, load_first_wasabi2_block(config_path))
    records = export_blocksci_records(
        config_path,
        detector,
        max_block=max_block,
        start_height=start_height,
        end_height=end_height,
    )
    subset_matching: SubsetMatchingAnalysis | None = None
    subset_defaults = None
    if detector.coinjoin_type == "joinmarket" and getattr(args, "mode", "emulator") == "emulator":
        native_defaults = getattr(getattr(blocksci, "Blockchain", None), "subset_matching_defaults", None)
        if native_defaults is not None:
            subset_defaults = native_defaults()
        subset_matching = export_subset_matching_records(
            config_path,
            detector,
            max_block=max_block,
            start_height=start_height,
            end_height=end_height,
        )
    window_record, baseline_heights = None, None
    if getattr(args, "mode", "emulator") == "external":
        # The comparison may only judge heights both analyzers saw.
        chain = open_chain(config_path, max_block)
        start, end = scan_window(chain, start_height, end_height)
        window_record = {
            "start_height": start,
            "end_height": end,
            "end_exclusive": True,
            "index_blocks": len(chain),
            "index_last_block_hash": str(chain[len(chain) - 1].hash),
            "pin_height": pin_height,
        }
        baseline_path = run_dir / BASELINE_FILE
        if baseline_path.is_file():
            baseline_heights = baseline_block_heights(chain, load_json(baseline_path).get("coinjoins", {}))
    images = ReportImages.from_args(args)
    image_ids: dict[str, str | None] = {
        name: getattr(args, name + "_image_id", None) for name in INSPECTED_IMAGE_COMPONENTS
    }
    diagnostics = (
        build_integration_diagnostics(run_dir, config_path, blocksci, records, images, image_ids=image_ids)
        if getattr(args, "mode", "emulator") == "emulator"
        else None
    )
    targets = (
        emulator_targets(run_dir, detector.coinjoin_type, diagnostics) if diagnostics is not None else baseline_heights
    )
    explanations = export_explanations(
        blocksci, config_path, detector, targets or {}, max_block, start_height, end_height
    )
    denominations = getattr(blocksci.heuristics, "wasabi2_denominations", None)
    cluster_dir = config_path.parent / "clustering" / f"{args.coinjoin_type}_emulator_report"
    clusters, cluster_error = (
        export_blocksci_cluster_assignments_for_addresses(
            config_path,
            exported_addresses(run_dir),
            records,
            getattr(args, "cluster_output_dir", None) or cluster_dir,
        )
        if not getattr(args, "skip_clustering", False)
        else (None, "Clustering was explicitly skipped during analysis.")
    )
    mix_events, mix_events_error = (
        export_blocksci_mix_events(config_path, records)
        if getattr(args, "mode", "emulator") == "emulator"
        else (None, "Liquidity events are classified only for emulator runs.")
    )
    artifact: BlockSciAnalysisArtifact = {
        "schema_version": SCHEMA_VERSION,
        "mode": getattr(args, "mode", "emulator"),
        "run_id": run_dir.name,
        "parameters": detector.artifact_parameters(),
        "first_wasabi2_block": detector.first_wasabi2_block,
        "image_provenance": {
            name: {
                "reference": images.references[name],
                "image_id": getattr(args, name + "_image_id", None),
                "repo_digest": images.digests[name],
                **((diagnostics or {}).get("images", {}).get(name) or {}),
            }
            for name in PRODUCER_IMAGE_COMPONENTS
        },
        "records": records,
        "heuristic_explanations": explanations,
        "wasabi2_denominations": denominations() if denominations is not None else None,
        "wasabi2_threshold_change_block": getattr(blocksci.heuristics, "wasabi2_threshold_change_block", None),
        "subset_matching": subset_matching,
        "subset_matching_defaults": subset_defaults,
        "integration_diagnostics": diagnostics,
        "predicted_address_clusters": clusters,
        "cluster_export_error": cluster_error,
        "mix_events": mix_events,
        "mix_events_error": mix_events_error,
        "scan_window": window_record,
        "baseline_heights": baseline_heights,
    }
    validate_detector_metadata(artifact)
    output_dir = run_dir / BLOCKSCI_ANALYSIS_DIR
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / ANALYSIS_ARTIFACT_NAME
    save_json(output_path, artifact)
    print(f"BlockSci analysis saved to {output_path}")
    return output_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--mode", choices=("emulator", "external"), default="emulator")
    parser.add_argument("--skip-clustering", action="store_true")
    parser.add_argument("--cluster-output-dir", type=Path)
    add_detector_arguments(parser)
    add_window_arguments(parser)
    add_image_arguments(parser)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    write_analysis(parse_args(argv))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
