"""Assemble the unified report document."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

from exporters.common import (
    SCHEMA_VERSION,
    JsonObject,
    compute_optional_rate,
    compute_rate,
    parse_run_started_at,
)
from exporters.comparison import (
    build_detection_confusion_matrix,
    build_divergences,
    compare_records,
    evaluate_cluster_assignments,
)
from exporters.heuristics import add_output_denominations
from exporters.manifest import ReportSource, apply_mapping_provenance, build_run_manifest, compare_run_manifests
from exporters.normalization import baseline_filter_summary
from exporters.parameters import Detector, ReportImages
from exporters.report_types import SubsetMatchingAnalysis, TransactionRecord
from exporters.scenario import build_scenario_checks, scenario_completion

#: The Dumplings protocol a run's CoinJoins must carry; Dumplings calls JoinMarket-like rounds "other".
DUMPLINGS_PROTOCOLS = {"wasabi2": "wasabi2", "joinmarket": "other"}

MATCHED = "matched_by_both"
MISSED = "missed_by_blocksci"
BLOCKSCI_ONLY = "blocksci_only"


def dumplings_detected(detection: JsonObject | None, coinjoin_type: str) -> set[str] | None:
    """The txids Dumplings labelled with the run's protocol; None when the run has no Dumplings stage."""
    if not detection:
        return None
    protocol = DUMPLINGS_PROTOCOLS[coinjoin_type]
    return {txid for txid, label in (detection.get("coinjoins") or {}).items() if label == protocol}


def build_dumplings_comparison(
    detection: JsonObject | None, coinjoin_type: str, blocksci_records: dict[str, TransactionRecord]
) -> JsonObject | None:
    """Dumplings next to BlockSci: both detectors read only the chain.

    Rounds Dumplings gave another protocol count as missed in ``detector_evaluations.dumplings``
    and are listed here, so a wrong protocol is told apart from no detection.
    """
    detected = dumplings_detected(detection, coinjoin_type)
    if detection is None or detected is None:
        return None
    blocksci = set(blocksci_records)
    protocol = DUMPLINGS_PROTOCOLS[coinjoin_type]
    return {
        "schema_version": detection.get("schema_version"),
        "protocol": protocol,
        "parameters": detection.get("parameters"),
        "chain": detection.get("chain"),
        "images": detection.get("images"),
        "protocol_counts": detection.get("protocol_counts"),
        "detected_transactions": len(detected),
        "matched_by_blocksci": len(detected & blocksci),
        "dumplings_only_txids": sorted(detected - blocksci),
        "blocksci_only_txids": sorted(blocksci - detected),
        "other_protocol_txids": sorted(
            txid for txid, label in (detection.get("coinjoins") or {}).items() if label != protocol
        ),
    }


def mapping_summaries(coinjoin_mappings: JsonObject | None) -> tuple[JsonObject, JsonObject]:
    """The enumerator and Sake summaries of the mapping stage, empty when absent."""
    mappings = coinjoin_mappings or {}
    return (
        (mappings.get("enumerator") or {}).get("summary") or {},
        (mappings.get("sake") or {}).get("summary") or {},
    )


def _report_record(
    record: TransactionRecord | None, denominations: frozenset[int] | None
) -> TransactionRecord | None:
    """Only the transaction and its outputs receive additional report fields."""
    if record is None:
        return None
    annotated = record.copy()
    if "outputs" in record:
        annotated["outputs"] = [output.copy() for output in record["outputs"]]
        add_output_denominations(annotated["outputs"], denominations)
    return annotated


def compare_transactions(
    coinjoin_analysis: dict[str, TransactionRecord],
    blocksci_records: dict[str, TransactionRecord],
    explanations: dict[str, JsonObject] | None,
    denominations: frozenset[int] | None,
) -> JsonObject:
    """Both analyzers' record of every txid either reported, with the comparison status."""
    transactions: JsonObject = {}
    for txid in sorted(set(coinjoin_analysis) | set(blocksci_records)):
        coinjoin_analysis_record = _report_record(coinjoin_analysis.get(txid), denominations)
        blocksci_record = _report_record(blocksci_records.get(txid), denominations)
        if coinjoin_analysis_record is not None and explanations and txid in explanations:
            coinjoin_analysis_record["blocksci_heuristic_explanation"] = explanations[txid]
        field_mismatches: list[str] = []
        if coinjoin_analysis_record is not None and blocksci_record is not None:
            status = MATCHED
            field_mismatches = compare_records(coinjoin_analysis_record, blocksci_record)
        elif coinjoin_analysis_record is not None:
            status = MISSED
        else:
            status = BLOCKSCI_ONLY
        transactions[txid] = {
            "comparison": {"status": status, "field_mismatches": field_mismatches},
            "coinjoin_analysis": coinjoin_analysis_record,
            "blocksci": blocksci_record,
        }
    return transactions


def build_warnings(
    mode: str,
    coinjoin_type: str,
    min_input_count: int | None,
    blocksci_records: dict[str, TransactionRecord],
    emulator_data: JsonObject | None,
    wasabi2_threshold_change_block: int | None,
) -> list[JsonObject]:
    if wasabi2_threshold_change_block is None:
        return []
    warnings: list[JsonObject] = []
    emulator_block_heights = [
        int(record["block_height"])
        for record in ((emulator_data or {}).get("transactions") or {}).values()
        if record.get("block_height") is not None
    ]
    if (
        mode == "emulator"
        and coinjoin_type == "wasabi2"
        and min_input_count is None
        and not blocksci_records
        and emulator_block_heights
        and max(emulator_block_heights) < wasabi2_threshold_change_block
    ):
        warnings.append(
            {
                "code": "wasabi_production_threshold_zero_detections",
                "message": (
                    "BlockSci detected no Wasabi2 CoinJoins at regtest-height blocks while using "
                    "the production minimum-input threshold. Set an explicit min_input_count "
                    "for small emulated rounds, or keep this run as a production-threshold comparison."
                ),
            }
        )
    return warnings


def evaluation_scope(mode: str, independent_emulator_labels: bool) -> str:
    if mode == "external":
        return "baseline_agreement_only"
    return "emulator_ground_truth" if independent_emulator_labels else "emulator_labels_unavailable"


def build_summary(
    transactions: JsonObject,
    coinjoin_analysis: dict[str, TransactionRecord],
    blocksci_records: dict[str, TransactionRecord],
    coinjoin_type: str,
    scenario: JsonObject | None,
    emulator_data: JsonObject | None,
    coinjoin_mappings: JsonObject | None,
) -> JsonObject:
    statuses = Counter(transaction["comparison"]["status"] for transaction in transactions.values())
    detected_count = len(blocksci_records)
    coinjoin_analysis_count = len(coinjoin_analysis)
    blocksci_coverage = compute_rate(statuses[MATCHED], detected_count, 1.0 if coinjoin_analysis_count == 0 else 0.0)
    summary: JsonObject = {
        "coinjoin_analysis_coinjoins": coinjoin_analysis_count,
        "blocksci_detected_coinjoins": detected_count,
        MATCHED: statuses[MATCHED],
        BLOCKSCI_ONLY: statuses[BLOCKSCI_ONLY],
        MISSED: statuses[MISSED],
        "blocksci_agreement_rate": blocksci_coverage,  # Historical alias.
        "blocksci_coverage_by_coinjoin_analysis": blocksci_coverage,
        "coinjoin_analysis_coverage_by_blocksci": compute_rate(statuses[MATCHED], coinjoin_analysis_count, 1.0),
        "txid_jaccard": compute_optional_rate(statuses[MATCHED], len(transactions)),
        "scenario_checks": build_scenario_checks(scenario, coinjoin_analysis, coinjoin_type),
    }
    if emulator_data:
        emulator_summary = emulator_data.get("summary") or {}
        summary["emulator_data_transactions"] = emulator_summary.get("transactions")
        summary["emulator_data_coinjoins"] = emulator_summary.get("coinjoin_transactions")
        summary["emulator_data_unknown_transactions"] = emulator_summary.get("unknown_transactions")
    if coinjoin_mappings:
        enumerator_summary, sake_summary = mapping_summaries(coinjoin_mappings)
        summary.update(
            {
                "mapping_transactions": enumerator_summary.get("transactions"),
                "mapping_completed": enumerator_summary.get("completed"),
                "mapping_timed_out": enumerator_summary.get("timed_out"),
                "mapping_errors": enumerator_summary.get("errors"),
                "sake_output_match_rate": sake_summary.get("output_match_rate"),
                "sake_wallet_match_rate": sake_summary.get("wallet_match_rate"),
                "sake_full_coinjoin_match_rate": sake_summary.get("full_coinjoin_match_rate"),
            }
        )
    return summary


def build_subset_matching_comparison(
    subset_matching: SubsetMatchingAnalysis | None,
    coinjoin_analysis: dict[str, TransactionRecord],
    blocksci_records: dict[str, TransactionRecord],
    detector: Detector,
) -> JsonObject | None:
    """The deprecated subset-matching JoinMarket scan against coinjoin-analysis and the protocol heuristic."""
    if subset_matching is None:
        return None
    detected = set(subset_matching["records"])
    baseline = set(coinjoin_analysis)
    heuristic = set(blocksci_records)
    matched = detected & baseline
    return {
        "deprecated": True,
        "reason": (
            "BlockSci deprecates the input-subset-matching detectors: their backtracking is exponential in the "
            "number of inputs and impractically slow on mainnet. The report's BlockSci detection uses the "
            "JoinMarket protocol heuristic instead."
        ),
        "parameters": {
            "detector": detector.joinmarket_detector,
            "min_base_fee": detector.joinmarket_min_base_fee,
            "percentage_fee": detector.joinmarket_percentage_fee,
            "max_depth": detector.joinmarket_max_depth,
        },
        "summary": {
            "detected_coinjoins": len(detected),
            MATCHED: len(matched),
            BLOCKSCI_ONLY: len(detected - baseline),
            MISSED: len(baseline - detected),
            "agreement_rate": compute_rate(len(matched), len(detected), 1.0 if not baseline else 0.0),
            "coinjoin_analysis_coverage": compute_rate(len(matched), len(baseline), 1.0),
            "skipped": len(subset_matching["skipped_txids"]),
            "also_detected_by_blocksci_heuristic": len(detected & heuristic),
            "subset_matching_only": len(detected - heuristic),
            "blocksci_heuristic_only": len(heuristic - detected),
        },
        "blocksci_only_txids": sorted(detected - baseline),
        "missed_by_blocksci_txids": sorted(baseline - detected),
        "skipped_txids": subset_matching["skipped_txids"],
    }


@dataclass(frozen=True)
class ReportInputs:
    """Normalized analyzer records and the evidence attached to one run."""

    source: ReportSource
    coinjoin_analysis: dict[str, TransactionRecord]
    blocksci_records: dict[str, TransactionRecord]
    scenario: JsonObject | None = None
    emulator_data: JsonObject | None = None
    early_end: JsonObject | None = None
    predicted_address_clusters: dict[str, str] | None = None
    cluster_export_error: str | None = None
    subset_matching: SubsetMatchingAnalysis | None = None
    previous_run_manifest: JsonObject | None = None
    integration_diagnostics: JsonObject | None = None
    coinjoin_mappings: JsonObject | None = None
    dumplings_detection: JsonObject | None = None
    image_provenance: JsonObject | None = None
    coverage: JsonObject | None = None
    baseline_filter: JsonObject | None = None
    liquidity_evaluation: JsonObject | None = None
    liquidity_dataset: JsonObject | None = None
    heuristic_explanations: dict[str, JsonObject] | None = None
    wasabi2_denominations: frozenset[int] | None = None
    wasabi2_threshold_change_block: int | None = None


@dataclass(frozen=True)
class ReportOptions:
    """Detector, mode and execution metadata for this export."""

    detector: Detector
    skip_clustering: bool = False
    engine: str | None = None
    images: ReportImages | None = None
    mode: str = "emulator"
    network: str | None = None


def build_report(inputs: ReportInputs, options: ReportOptions) -> JsonObject:
    """Compute a report from the loaded snapshot without file access or changing either analyzer’s records."""
    coinjoin_type, min_input_count = options.detector.coinjoin_type, options.detector.min_input_count
    transactions = compare_transactions(
        inputs.coinjoin_analysis, inputs.blocksci_records, inputs.heuristic_explanations, inputs.wasabi2_denominations
    )

    independent_emulator_labels = bool(
        inputs.emulator_data and (inputs.emulator_data.get("label_provenance") or {}).get("independent")
    )
    detector_evaluations = (
        {
            "blocksci": build_detection_confusion_matrix(inputs.emulator_data, inputs.blocksci_records),
            "coinjoin_analysis": build_detection_confusion_matrix(inputs.emulator_data, inputs.coinjoin_analysis),
        }
        if independent_emulator_labels
        else None
    )
    dumplings = dumplings_detected(inputs.dumplings_detection, coinjoin_type)
    if detector_evaluations is not None and dumplings is not None:
        detector_evaluations["dumplings"] = build_detection_confusion_matrix(
            inputs.emulator_data, dict.fromkeys(dumplings, True)
        )
    if detector_evaluations is not None and inputs.subset_matching is not None:
        detector_evaluations["blocksci_subset_matching"] = build_detection_confusion_matrix(
            inputs.emulator_data, inputs.subset_matching["records"]
        )
    summary = build_summary(
        transactions,
        inputs.coinjoin_analysis,
        inputs.blocksci_records,
        coinjoin_type,
        inputs.scenario,
        inputs.emulator_data,
        inputs.coinjoin_mappings,
    )
    divergences = build_divergences(transactions)
    summary["divergence_counts"] = {name: len(items) for name, items in divergences.items()}
    run_manifest = build_run_manifest(
        inputs.source,
        inputs.scenario,
        options.detector,
        options.engine,
        options.images,
        image_provenance=inputs.image_provenance,
    )
    run_manifest["mode"] = options.mode
    run_manifest["network"] = options.network
    run_manifest["independent_emulator_labels"] = independent_emulator_labels if options.mode == "emulator" else None
    run_manifest["skip_clustering"] = options.skip_clustering
    apply_mapping_provenance(run_manifest, inputs.coinjoin_mappings)
    completion = None
    warnings = build_warnings(
        options.mode,
        coinjoin_type,
        min_input_count,
        inputs.blocksci_records,
        inputs.emulator_data,
        inputs.wasabi2_threshold_change_block,
    )
    if options.mode == "emulator":
        observed = summary.get("emulator_data_coinjoins") if independent_emulator_labels else None
        completion = scenario_completion(inputs.scenario, observed, inputs.early_end)
        if completion and completion["complete"] is False:
            warnings.append(
                {
                    "code": "scenario_incomplete",
                    "message": (
                        f"Only {completion['completed_rounds']} of {completion['requested_rounds']} requested "
                        "rounds completed. Detection metrics use the observed rounds only."
                    ),
                }
            )
    return {
        "schema_version": SCHEMA_VERSION,
        "run": {
            "id": inputs.source.run_id,
            "started_at": parse_run_started_at(inputs.source.run_id),
            "scenario_name": inputs.scenario.get("name") if inputs.scenario else None,
            "coinjoin_type": coinjoin_type,
            "blocksci_min_input_count": min_input_count,
            "scenario_sha256": inputs.scenario.get("sha256") if inputs.scenario else None,
            "mode": options.mode,
            "network": options.network,
        },
        "run_manifest": run_manifest,
        "run_manifest_comparison": compare_run_manifests(inputs.previous_run_manifest, run_manifest),
        "warnings": warnings,
        "integration_diagnostics": inputs.integration_diagnostics,
        "scenario": inputs.scenario,
        "scenario_completion": completion,
        "emulator_data": {
            "schema_version": inputs.emulator_data.get("schema_version"),
            "summary": inputs.emulator_data.get("summary"),
            "label_provenance": inputs.emulator_data.get("label_provenance"),
        }
        if inputs.emulator_data
        else None,
        "detector_evaluations": detector_evaluations,
        "evaluation_scope": evaluation_scope(options.mode, independent_emulator_labels),
        "clustering_evaluation": evaluate_cluster_assignments(
            inputs.emulator_data,
            inputs.predicted_address_clusters,
            unavailable_reason=inputs.cluster_export_error,
        ),
        "blocksci_subset_matching": build_subset_matching_comparison(
            inputs.subset_matching, inputs.coinjoin_analysis, inputs.blocksci_records, options.detector
        ),
        "coinjoin_mappings": inputs.coinjoin_mappings,
        "dumplings": build_dumplings_comparison(inputs.dumplings_detection, coinjoin_type, inputs.blocksci_records),
        # External mode only: the BlockSci scan window and where the baseline sits in it.
        "coverage": inputs.coverage,
        "baseline_filter": inputs.baseline_filter
        if inputs.baseline_filter is not None
        else baseline_filter_summary([], set(), []),
        "liquidity_evaluation": inputs.liquidity_evaluation,
        "summary": summary,
        "divergences": divergences,
        "transactions": transactions,
    }
