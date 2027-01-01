"""Check the Wasabi E2E report against the two analyzer outputs and exported labels."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import NoReturn


def fail(message: str) -> NoReturn:
    raise SystemExit(f"FAIL: Wasabi report: {message}")


def expect(section: str, data: dict, **fields: object) -> None:
    for key, expected in fields.items():
        actual = data.get(key)
        # JSON true compares equal to 1.0 in Python, but is never a score.
        if key not in data or actual != expected or isinstance(actual, bool) != isinstance(expected, bool):
            fail(f"{section}.{key} is {actual!r}, expected {expected!r}")


def same_txids(name: str, actual: set[str], expected: set[str]) -> None:
    if actual != expected:
        fail(f"{name} TXIDs: missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}")


def check_requested(requested: object, stored: object, field: str = "scenario") -> None:
    """The emulator fills in omitted and null defaults when it saves the scenario."""
    if isinstance(requested, dict) and isinstance(stored, dict):
        for key, value in requested.items():
            if value is not None:
                check_requested(value, stored.get(key), f"{field}.{key}")
    elif isinstance(requested, list) and isinstance(stored, list) and len(requested) == len(stored):
        for index, value in enumerate(requested):
            check_requested(value, stored[index], f"{field}[{index}]")
    elif requested != stored or isinstance(requested, bool) != isinstance(stored, bool):
        fail(f"{field} differs from the requested scenario")


def check_manifest(results: Path, report: dict, scenario: dict, dumplings: bool) -> None:
    manifest = report["run_manifest"]
    paths = [
        "coinjoin_emulator_data/scenario.json",
        "coinjoin-analysis_data/coinjoin_tx_info.json",
        "blocksci-analysis_data/blocksci_analysis.json",
    ]
    if dumplings:
        paths.append("dumplings_data/dumplings_detection.json")
    for path in paths:
        raw = (results / Path(path).name).read_bytes()
        if manifest["inputs"].get(path) != hashlib.sha256(raw).hexdigest():
            fail(f"run_manifest hash mismatch for {path}")
    stored = json.loads((results / "scenario.json").read_bytes())
    check_requested(scenario, stored)
    canonical = json.dumps(stored, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(canonical).hexdigest()
    expect("run", report["run"], scenario_sha256=digest)
    expect("scenario", report["scenario"], name=stored["name"], sha256=digest)
    expect("run_manifest.scenario", manifest["scenario"], name=stored["name"], sha256=digest)
    expect("run_manifest", manifest, run_id=report["run"]["id"], independent_emulator_labels=True)
    expect("run_manifest.detector", manifest["detector"], coinjoin_type="wasabi2", blocksci_min_input_count=15)


def check_detector(name: str, scores: dict, detected: set[str], universe: set[str], positives: set[str]) -> None:
    """Recount from the downloaded files independently of the exporter's scoring code."""
    in_scope = detected & universe
    tp = len(detected & positives)
    negatives = universe - positives
    fp = len(in_scope - positives)
    tn = len(negatives) - fp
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
        false_positives=fp,
        false_negatives=len(positives - detected),
        false_positive_txids=sorted(in_scope - positives),
        false_negative_txids=sorted(positives - detected),
        true_negatives=tn,
        unknown=0,
        specificity=round(tn / len(negatives), 6) if negatives else None,
        false_positive_rate=round(fp / len(negatives), 6) if negatives else None,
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
    expect(
        "emulator_data.summary",
        emulator["summary"],
        transactions=len(labels),
        coinjoin_transactions=len(positives),
        non_coinjoin_transactions=len(labels) - len(positives),
        unknown_transactions=0,
    )
    expect("report.emulator_data", report["emulator_data"], summary=emulator["summary"])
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

    return set(labels), positives


def check_index(report: dict, analysis: dict, transactions: dict) -> None:
    diagnostics = report["integration_diagnostics"]
    chain = diagnostics["chain"]
    if not chain.get("exported_block_count"):
        fail("no exported blocks")
    expect("chain", chain, status="ok", blocksci_block_count=chain["exported_block_count"])
    targets = diagnostics["target_txids"]
    expect(
        "target_txids",
        targets,
        status="ok",
        total=len(transactions),
        present=len(transactions),
        missing=0,
        height_mismatches=0,
    )
    details = targets["details"]
    if len(details) != len(transactions):
        fail("wrong number of target_txids details")
    same_txids("target_txids", {item["txid"] for item in details}, set(transactions))
    for item in details:
        txid = item["txid"]
        height = transactions[txid]["block_height"]
        expect(
            f"target_txids {txid}",
            item,
            present_in_blocksci=True,
            exported_block_height=height,
            blocksci_block_height=height,
            detected_by_bulk_filter=txid in analysis["records"],
        )
    if diagnostics != analysis["integration_diagnostics"]:
        fail("integration_diagnostics differ from the BlockSci artifact")


# Only the reference regtest uses this fallback for images without a native denomination table.
REGTEST_DENOMINATIONS = {5_000, 134_375_000_000} | {
    factor * base**i
    for base, factor in ((2, 1), (3, 1), (3, 2), (10, 1), (10, 2), (10, 5))
    for i in range(1, 38)
    if 5_000 <= factor * base**i <= 134_375_000_000
}


def check_decision(txid: str, record: dict, analysis: dict, exported: dict) -> None:
    """Check the two reference thresholds against exported coins, including on hits."""
    detected = txid in analysis["records"]
    inputs = len(exported["inputs"])
    outputs = exported["outputs"]
    if not inputs or inputs != record["input_count"] or not outputs:
        fail(f"{txid}: inconsistent input count or empty outputs")
    too_small = inputs < analysis["parameters"]["min_input_count"]
    denominations = analysis.get("wasabi2_denominations") or REGTEST_DENOMINATIONS
    change = analysis.get("wasabi2_threshold_change_block")
    percent = 80 if change is None or exported["block_height"] < change else 75
    standard = sum(item["value"] in denominations for item in outputs)
    low_share = 100 * standard <= percent * len(outputs)
    if detected and (too_small or low_share):
        reason = "input" if too_small else "denomination"
        fail(f"{txid}: BlockSci detected a round below the {reason} threshold")
    if not detected and not (too_small or low_share):
        fail(f"{txid}: unexplained BlockSci miss with {inputs} inputs")

    trace = (analysis.get("heuristic_explanations") or {}).get(txid)
    if record.get("blocksci_heuristic_explanation") != trace:
        fail(f"{txid}: BlockSci explanation differs from the analysis artifact")
    if trace is None:
        return
    failed = [rule["name"] for rule in trace["rules"] if not rule["passed"]]
    expect(txid, trace, heuristic="wasabi2", is_coinjoin=detected, failed_rules=failed)
    reason = "input_count" if too_small else "wasabi2_denominations"
    if (detected and failed) or (not detected and reason not in failed):
        fail(f"{txid}: BlockSci explanation contradicts detection")
    for rule in trace["rules"]:
        if rule["name"] == "input_count":
            expect(txid, rule, observed=inputs, passed=not too_small)
        if rule["name"] == "wasabi2_denominations":
            expect(txid, rule, observed=standard, passed=not low_share)


def check_coins(txid: str, baseline: dict, exported: dict, records: dict) -> None:
    """Compare every position even if the exporter incorrectly declares a match."""
    metrics = {}
    for side in ("inputs", "outputs"):
        expected = {i: (item["value"], item.get("address")) for i, item in baseline[side].items()}
        for name, record in {"emulator export": exported, **records}.items():
            items = record[side]
            actual = {item["index"]: (item["value"], item.get("address")) for item in items}
            if len(items) != len(expected) or actual != expected:
                fail(f"{txid}: {name} {side} differ from coinjoin-analysis")
        metrics[f"{side[:-1]}_count"] = len(expected)
        metrics[f"total_{side[:-1]}_sats"] = sum(value for value, _ in expected.values())
    frequencies = Counter(item["value"] for item in baseline["outputs"].values())
    metrics["repeated_output_denominations"] = {str(v): n for v, n in frequencies.items() if n > 1}
    for name, record in records.items():
        expect(f"{name} {txid}", record, **metrics)


def check_reference(report: dict, baseline: dict, analysis: dict, emulator: dict) -> None:
    blocksci = analysis["records"]
    missed = baseline.keys() - blocksci.keys()
    for txid, row in report["transactions"].items():
        status = "missed_by_blocksci" if txid in missed else "matched_by_both"
        expect(txid, row["comparison"], status=status, field_mismatches=[])
        exported = emulator["transactions"][txid]
        check_decision(txid, row["coinjoin_analysis"], analysis, exported)
        records = {"coinjoin-analysis report": row["coinjoin_analysis"]}
        if txid in missed:
            if row["blocksci"] is not None:
                fail(f"{txid}: unexpected BlockSci record for missed round")
        else:
            records["BlockSci artifact"] = blocksci[txid]
            records["BlockSci report"] = row["blocksci"]
        check_coins(txid, baseline[txid], exported, records)
    for kind in ("blocksci_only", "missed_by_blocksci", "shared_tx_mismatches"):
        expected_ids = sorted(missed) if kind == "missed_by_blocksci" else []
        if sorted(item["txid"] for item in report["divergences"][kind]) != expected_ids:
            fail(f"incorrect {kind} TXIDs in the reference scenario")
        expect("divergence_counts", report["summary"]["divergence_counts"], **{kind: len(expected_ids)})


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
        same_txids("coinjoin_analysis vs emulator", baseline_ids, positives)
        same_txids("blocksci vs emulator", blocksci_ids, shared)
        check_reference(report, baseline["coinjoins"], analysis, emulator)
    check_index(report, analysis, emulator["transactions"])
    summary = (
        f"{len(positives)} labelled, {len(baseline_ids)} baseline, {len(blocksci_ids)} BlockSci, {len(shared)} shared"
    )
    if dumplings:
        scores = evaluations.get("dumplings")
        if not isinstance(scores, dict) or not report.get("dumplings"):
            fail("the Dumplings stage left no evaluation in the report")
        raw = json.loads((results / "dumplings_detection.json").read_bytes())["coinjoins"]
        ids = {txid for txid, protocol in raw.items() if protocol == "wasabi2"}
        check_detector("dumplings", scores, ids, universe, positives)
        expect(
            "dumplings",
            report["dumplings"],
            protocol="wasabi2",
            detected_transactions=len(ids),
            matched_by_blocksci=len(ids & blocksci_ids),
            dumplings_only_txids=sorted(ids - blocksci_ids),
            blocksci_only_txids=sorted(blocksci_ids - ids),
            other_protocol_txids=sorted(raw.keys() - ids),
        )
        if scores.get("false_positives") != 0 or scores.get("true_positives", 0) < 1:
            fail(f"Dumplings over the exported chain: {scores!r}")
        summary += (
            f", {scores['true_positives']} Dumplings ({report['dumplings']['matched_by_blocksci']} also BlockSci)"
        )
    check_manifest(results, report, scenario, dumplings)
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
