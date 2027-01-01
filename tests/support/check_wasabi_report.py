"""Check the Wasabi E2E report against the two analyzer outputs and exported labels."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import NoReturn


def fail(message: str) -> NoReturn:
    raise SystemExit(f"FAIL: Wasabi report: {message}")


def expect(section: str, data: dict, **fields: object) -> None:
    for key, expected in fields.items():
        actual = data.get(key)
        # JSON true compares equal to 1.0 in Python, but is never a score.
        if actual != expected or isinstance(actual, bool) != isinstance(expected, bool):
            fail(f"{section}.{key} is {actual!r}, expected {expected!r}")


def same_txids(name: str, actual: set[str], expected: set[str]) -> None:
    if actual != expected:
        fail(f"{name} TXIDs: missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}")


def check_detector(name: str, scores: dict, detected: set[str], universe: set[str], positives: set[str]) -> None:
    """Recount from the downloaded files independently of the exporter's scoring code."""
    in_scope = detected & universe
    tp = len(detected & positives)
    if not in_scope:
        fail(f"{name} detected no transactions in the exported chain")
    expect(
        name,
        scores,
        detected_transactions=len(detected),
        evaluated_transactions=len(universe),
        detected_in_scope=len(in_scope),
        out_of_scope_detected=len(detected - universe),
        out_of_scope_detected_txids=sorted(detected - universe),
        true_positives=tp,
        false_positives=len(in_scope - positives),
        false_negatives=len(positives - detected),
        false_positive_txids=sorted(in_scope - positives),
        false_negative_txids=sorted(positives - detected),
        true_negatives=len(universe - positives - detected),
        precision=round(tp / len(in_scope), 6),
        recall=round(tp / len(positives), 6),
        f1=round(2 * tp / (len(in_scope) + len(positives)), 6),
    )


def check_labels(report: dict, emulator: dict, scenario: dict) -> tuple[set[str], set[str]]:
    expect("report", report, evaluation_scope="emulator_ground_truth")
    provenance = report["emulator_data"]["label_provenance"]
    expect("label_provenance", provenance, independent=True, baseline_used_for_labels=False)
    if not isinstance(provenance.get("manifest"), str) or not provenance["manifest"]:
        fail("missing producer-label manifest")
    expect("emulator_data", emulator, label_provenance=provenance)
    labels = {txid: tx.get("is_coinjoin") for txid, tx in emulator["transactions"].items()}
    if not all(isinstance(value, bool) for value in labels.values()):
        fail("unknown ground-truth labels")
    positives = {txid for txid, label in labels.items() if label}
    if not positives:
        fail("no labelled CoinJoins")
    rounds = scenario.get("rounds")
    if rounds and rounds > 0:
        expect(
            "scenario_completion",
            report.get("scenario_completion") or {},
            requested_rounds=rounds,
            completed_rounds=len(positives),
            complete=True,
        )
        if len(positives) < rounds:
            fail(f"only {len(positives)} of {rounds} requested rounds completed")

    diagnostics = report["integration_diagnostics"]
    chain = diagnostics["chain"]
    if not chain.get("exported_block_count"):
        fail("no exported blocks")
    expect("chain", chain, status="ok", blocksci_block_count=chain["exported_block_count"])
    expect("target_txids", diagnostics["target_txids"], status="ok", total=len(labels), present=len(labels))
    return set(labels), positives


def check_reference(report: dict, baseline: dict, blocksci: dict) -> None:
    """Compare amounts and addresses even if the exporter wrongly declares a match."""
    for txid, row in report["transactions"].items():
        expect(txid, row["comparison"], status="matched_by_both", field_mismatches=[])
        for side in ("inputs", "outputs"):
            expected = {i: (item["value"], item.get("address")) for i, item in baseline[txid][side].items()}
            for name, record in (
                ("BlockSci artifact", blocksci[txid]),
                ("BlockSci report", row["blocksci"]),
                ("coinjoin-analysis report", row["coinjoin_analysis"]),
            ):
                items = record[side]
                actual = {item["index"]: (item["value"], item.get("address")) for item in items}
                if len(items) != len(expected) or actual != expected:
                    fail(f"{txid}: {name} {side} differ from coinjoin-analysis")
    for kind in ("blocksci_only", "missed_by_blocksci", "shared_tx_mismatches"):
        if report["divergences"][kind] or report["summary"]["divergence_counts"][kind] != 0:
            fail(f"unexpected {kind} in the reference scenario")


def check(results: Path, run_id: str, scenario: dict, *, dumplings: bool = False) -> str:
    report = json.loads((results / "unified_report.json").read_bytes())
    analysis = json.loads((results / "blocksci_analysis.json").read_bytes())
    emulator = json.loads((results / "emulator_data.json").read_bytes())
    baseline = json.loads((results / "coinjoin_tx_info.json").read_bytes())
    expect(
        "run",
        report["run"],
        id=run_id,
        scenario_name=scenario["name"],
        coinjoin_type="wasabi2",
        blocksci_min_input_count=15,
    )
    expect("blocksci_analysis", analysis, run_id=run_id)
    expect("parameters", analysis["parameters"], coinjoin_type="wasabi2", min_input_count=15)
    expect("emulator_data", emulator, run_id=run_id, coinjoin_type="wasabi2")
    universe, positives = check_labels(report, emulator, scenario)

    # This regtest job does not supply curated mainnet false-positive lists.
    baseline_ids = set(baseline["coinjoins"])
    blocksci_ids = set(analysis["records"])
    shared = baseline_ids & blocksci_ids
    union = baseline_ids | blocksci_ids
    rows = report["transactions"]
    same_txids("report", set(rows), union)
    evaluations = report["detector_evaluations"]
    reference = scenario["name"] == "overactive-local"
    for name, ids, records in (
        ("coinjoin_analysis", baseline_ids, baseline["coinjoins"]),
        ("blocksci", blocksci_ids, analysis["records"]),
    ):
        same_txids(name, {txid for txid, row in rows.items() if isinstance(row.get(name), dict)}, ids)
        for txid in ids:
            expect(f"{name} artifact {txid}", records[txid], txid=txid)
            expect(f"{name} row {txid}", rows[txid][name], txid=txid)
        if reference:
            same_txids(f"{name} vs emulator", ids, positives)
        check_detector(name, evaluations[name], ids, universe, positives)

    expect(
        "summary",
        report["summary"],
        emulator_data_coinjoins=len(positives),
        coinjoin_analysis_coinjoins=len(baseline_ids),
        blocksci_detected_coinjoins=len(blocksci_ids),
        matched_by_both=len(shared),
        blocksci_only=len(blocksci_ids - baseline_ids),
        missed_by_blocksci=len(baseline_ids - blocksci_ids),
        blocksci_agreement_rate=round(len(shared) / len(blocksci_ids), 6),
        blocksci_coverage_by_coinjoin_analysis=round(len(shared) / len(blocksci_ids), 6),
        coinjoin_analysis_coverage_by_blocksci=round(len(shared) / len(baseline_ids), 6),
        txid_jaccard=round(len(shared) / len(union), 6),
    )
    if reference:
        check_reference(report, baseline["coinjoins"], analysis["records"])
    summary = (
        f"{len(positives)} labelled, {len(baseline_ids)} baseline, {len(blocksci_ids)} BlockSci, {len(shared)} shared"
    )
    if dumplings:
        scores = evaluations.get("dumplings")
        if not isinstance(scores, dict) or not report.get("dumplings"):
            fail("the Dumplings stage left no evaluation in the report")
        if scores.get("false_positives") != 0 or scores.get("true_positives", 0) < 1:
            fail(f"Dumplings over the exported chain: {scores!r}")
        summary += (
            f", {scores['true_positives']} Dumplings ({report['dumplings']['matched_by_blocksci']} also BlockSci)"
        )
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("scenario", type=Path)
    parser.add_argument("--dumplings", action="store_true")
    args = parser.parse_args()
    try:
        summary = check(args.results, args.run_id, json.loads(args.scenario.read_bytes()), dumplings=args.dumplings)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        fail(f"missing or invalid artifact: {error}")
    print(f"PASS: wasabi2 via Kubernetes→S3 (MinIO)→PBS full-run: {summary}")
