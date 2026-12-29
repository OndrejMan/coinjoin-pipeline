"""Command-line entrypoint for unified report export."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from exporters.analysis_artifact import load_analysis as load_blocksci_analysis
from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_NAME,
    BASELINE_FILE,
    BLOCKSCI_ANALYSIS_DIR,
    COINJOIN_ANALYSIS_DIR,
    DUMPLINGS_FILE,
    DUMPLINGS_SNAPSHOT_FILE,
    MAPPINGS_FILE,
    PREVIOUS_REPORT_FILE,
    REPORT_DIR,
    REPORT_JSON,
    SCENARIO_INCOMPLETE,
)
from exporters.common import (
    JsonObject,
    load_json,
    save_json,
    save_text,
)
from exporters.emulator_data import build_emulator_data
from exporters.liquidity import build_liquidity, save_liquidity_dataset
from exporters.manifest import ReportSource
from exporters.markdown_report import render_report
from exporters.normalization import (
    baseline_filter_summary,
    fill_missing_block_heights,
    filter_coinjoin_analysis_false_positives,
    load_exported_block_tx_index,
    load_false_positive_txids,
    normalize_coinjoin_analysis,
    restrict_baseline_to_window,
)
from exporters.parameters import Detector, ReportImages, add_detector_arguments, add_image_arguments
from exporters.report_builder import ReportInputs, ReportOptions, build_report
from exporters.report_types import BlockSciAnalysisArtifact
from exporters.scenario import load_early_end, load_scenario
from exporters.script_metadata import enrich_analyzer_records


def resolve_run_dir(runs_root: Path, run_dir_arg: str | Path) -> Path:
    run_dir = Path(run_dir_arg).expanduser()
    if not run_dir.is_absolute():
        run_dir = runs_root.expanduser() / run_dir
    return run_dir.resolve()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Write a unified BlockSci-vs-emulator JSON report.")
    parser.add_argument("--config", type=Path, help="BlockSci config; defaults to the selected run config.")
    parser.add_argument("--runs-root", type=Path, default=Path("/runs/emulation/logs"))
    parser.add_argument("--run-dir", required=True, help="Run folder path or name under --runs-root.")
    parser.add_argument("--engine", default=os.environ.get("COINJOIN_ENGINE"))
    parser.add_argument(
        "--mode",
        choices=("emulator", "external"),
        default="emulator",
        help="Report mode. External mode compares analyzer agreement without emulator ground truth.",
    )
    parser.add_argument("--network", default=None, help="Network name recorded for external-chain reports.")
    parser.add_argument("--output-name", default=REPORT_JSON)
    parser.add_argument(
        "--cluster-output-dir",
        type=Path,
        help="Directory for temporary BlockSci CoinJoin clustering data.",
    )
    parser.add_argument(
        "--skip-clustering",
        action="store_true",
        help="Skip BlockSci cluster assignment export and only report detection metrics.",
    )
    parser.add_argument(
        "--blocksci-analysis",
        type=Path,
        help="Consume a precomputed BlockSci analysis artifact instead of querying BlockSci.",
    )
    parser.add_argument(
        "--markdown",
        action="store_true",
        help="Also render a Markdown report next to the JSON output.",
    )
    add_detector_arguments(parser)
    add_image_arguments(parser)
    return parser.parse_args(argv)


def load_previous_run_manifest(output_path: Path) -> JsonObject | None:
    """The manifest of the report about to be replaced, for the reproducibility diff."""
    if not output_path.exists():
        return None
    try:
        previous = load_json(output_path).get("run_manifest")
        return previous if isinstance(previous, dict) else None
    except (OSError, ValueError):
        return None


def load_run_analysis(args: argparse.Namespace, run_dir: Path) -> BlockSciAnalysisArtifact:
    analysis_path = args.blocksci_analysis or ((run_dir / BLOCKSCI_ANALYSIS_DIR) / ANALYSIS_ARTIFACT_NAME)
    if not analysis_path.is_absolute():
        analysis_path = run_dir / analysis_path
    return load_blocksci_analysis(
        analysis_path,
        run_id=run_dir.name,
        expected_parameters=Detector.from_args(args).artifact_parameters(),
        mode=args.mode,
    )


def add_dumplings_snapshot(coverage: JsonObject | None, run_dir: Path) -> None:
    """Name the Dumplings snapshot an external baseline was cut from."""
    snapshot_path = run_dir / DUMPLINGS_SNAPSHOT_FILE
    if coverage is not None and snapshot_path.is_file():
        snapshot = load_json(snapshot_path)
        coverage["dumplings_last_processed_height"] = snapshot.get("last_processed_height")
        coverage["dumplings_commit"] = snapshot.get("dumplings_commit")


def load_report_inputs(args: argparse.Namespace, run_dir: Path) -> tuple[ReportInputs, ReportOptions]:
    """Read and normalize the run before creating or replacing any output."""
    baseline_path = run_dir / BASELINE_FILE
    if not baseline_path.exists():
        raise FileNotFoundError(f"Baseline coinjoin-analysis file not found: {baseline_path}")

    false_positive_txids, false_positive_sources = load_false_positive_txids((run_dir / COINJOIN_ANALYSIS_DIR))
    coinjoin_analysis_data, filtered_txids = filter_coinjoin_analysis_false_positives(
        load_json(baseline_path),
        false_positive_txids,
    )
    coinjoin_analysis = normalize_coinjoin_analysis(coinjoin_analysis_data)
    fill_missing_block_heights(coinjoin_analysis, load_exported_block_tx_index(run_dir))
    mapping_path = run_dir / MAPPINGS_FILE
    mapping_data = load_json(mapping_path) if args.coinjoin_type == "wasabi2" and mapping_path.is_file() else None
    dumplings_path = run_dir / DUMPLINGS_FILE
    dumplings_detection = load_json(dumplings_path) if args.mode == "emulator" and dumplings_path.is_file() else None
    emulator_data = None
    if args.mode == "emulator":
        emulator_data = build_emulator_data(run_dir, coinjoin_analysis_data, args.coinjoin_type)
    analysis = load_run_analysis(args, run_dir)
    coverage = None
    if args.mode == "external":
        coinjoin_analysis, coverage = restrict_baseline_to_window(
            coinjoin_analysis, analysis.get("scan_window"), analysis.get("baseline_heights")
        )
        add_dumplings_snapshot(coverage, run_dir)
    predicted_address_clusters = analysis.get("predicted_address_clusters")
    cluster_export_error = analysis.get("cluster_export_error")
    if args.skip_clustering:
        predicted_address_clusters = None
        cluster_export_error = "Clustering was explicitly skipped during report assembly."
    scenario = load_scenario(run_dir)
    amounts = analysis.get("wasabi2_denominations")
    denominations = frozenset(amounts) if amounts is not None else None
    liquidity_evaluation, liquidity_dataset = build_liquidity(
        run_dir,
        emulator_data,
        coinjoin_analysis_data,
        analysis.get("mix_events"),
        analysis.get("mix_events_error"),
        (scenario or {}).get("liquidity_groups"),
        denominations,
    )
    output_path = run_dir / REPORT_DIR / args.output_name
    previous_path = output_path
    if args.output_name == REPORT_JSON and not output_path.exists():
        previous_path = run_dir / PREVIOUS_REPORT_FILE
    enrich_analyzer_records(run_dir, coinjoin_analysis, analysis["records"])
    inputs = ReportInputs(
        source=ReportSource.read(run_dir, args.blocksci_analysis),
        early_end=load_early_end(run_dir, scenario) if args.mode == "emulator" else None,
        coinjoin_analysis=coinjoin_analysis,
        blocksci_records=analysis["records"],
        heuristic_explanations=analysis.get("heuristic_explanations"),
        wasabi2_denominations=denominations,
        wasabi2_threshold_change_block=analysis.get("wasabi2_threshold_change_block"),
        scenario=scenario,
        emulator_data=emulator_data,
        predicted_address_clusters=predicted_address_clusters,
        cluster_export_error=cluster_export_error,
        subset_matching=analysis.get("subset_matching"),
        previous_run_manifest=load_previous_run_manifest(previous_path),
        integration_diagnostics=analysis["integration_diagnostics"],
        coinjoin_mappings=mapping_data,
        dumplings_detection=dumplings_detection,
        image_provenance=analysis.get("image_provenance"),
        coverage=coverage,
        baseline_filter=baseline_filter_summary(false_positive_sources, false_positive_txids, filtered_txids),
        liquidity_evaluation=liquidity_evaluation,
        liquidity_dataset=liquidity_dataset,
    )
    options = ReportOptions(
        detector=Detector.from_args(args, analysis["first_wasabi2_block"], analysis.get("subset_matching_defaults")),
        skip_clustering=args.skip_clustering,
        engine=args.engine,
        images=ReportImages.from_args(args),
        mode=args.mode,
        network=args.network,
    )
    return inputs, options


def write_report(run_dir: Path, inputs: ReportInputs, report: JsonObject, *, output_name: str, markdown: bool) -> None:
    output_dir = run_dir / REPORT_DIR
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / output_name
    if inputs.emulator_data is not None:
        save_json(output_dir / "emulator_data.json", inputs.emulator_data)
    if inputs.liquidity_dataset is not None:
        save_liquidity_dataset(output_dir, inputs.liquidity_dataset)
    save_json(output_path, report)
    print(f"Unified report saved to {output_path}")
    if markdown:
        markdown_path = output_path.with_suffix(".md")
        save_text(markdown_path, render_report(report))
        print(f"Markdown report saved to {markdown_path}")
    # The Lab lists this marker without fetching the report. Only confirmed completion
    # clears an earlier warning, and the emulator's own early_end.json stays untouched.
    progress = report["scenario_completion"]
    if output_name == REPORT_JSON and progress:
        marker = output_dir / SCENARIO_INCOMPLETE
        if progress["complete"] is False:
            save_json(marker, progress)
        elif progress["complete"] is True:
            marker.unlink(missing_ok=True)


def assemble_report(args: argparse.Namespace) -> int:
    run_dir = resolve_run_dir(args.runs_root, args.run_dir)
    inputs, options = load_report_inputs(args, run_dir)
    report = build_report(inputs, options)
    write_report(run_dir, inputs, report, output_name=args.output_name, markdown=args.markdown)
    return 0


def main(argv: list[str] | None = None) -> int:
    return assemble_report(parse_args(argv))
