"""Exercise the Wasabi end-to-end checks with real exporter output and small local artifacts."""

import json
import re

import pytest

from exporters.artifact_paths import ANALYSIS_ARTIFACT_FILE, BASELINE_FILE, DUMPLINGS_FILE, SCENARIO_FILE
from exporters.manifest import ReportSource
from exporters.normalization import normalize_coinjoin_analysis
from exporters.parameters import Detector
from exporters.report_builder import ReportInputs, ReportOptions, build_report
from exporters.scenario import normalize_scenario
from support import check_wasabi_report

TXID, MISSED, NEGATIVE = "a" * 64, "b" * 64, "c" * 64


def write_run(
    path,
    *,
    name="overactive-local",
    missed_inputs=None,
    dumplings=False,
    standard_outputs=None,
    native=True,
    detected_inputs=15,
):
    positives = [TXID, MISSED] if missed_inputs is not None else [TXID]
    scenario = {"name": name, "rounds": len(positives), "wallets": [{"funds": [10000]} for _ in range(15)]}
    baseline = {"coinjoins": {}}
    for txid in positives:
        size = missed_inputs if txid == MISSED else detected_inputs
        standard = standard_outputs if txid == MISSED and standard_outputs is not None else size
        baseline["coinjoins"][txid] = {
            "txid": txid,
            "inputs": {str(i): {"value": 10000, "wallet_name": f"wallet-{i:03}"} for i in range(size)},
            "outputs": {str(i): {"value": 8192 if i < standard else 7100} for i in range(size)},
        }
    normalized = normalize_coinjoin_analysis(baseline)
    detector = Detector(min_input_count=15)
    records = {TXID: normalized[TXID]}
    diagnostics = {
        "chain": {"status": "ok", "exported_block_count": 201, "blocksci_block_count": 201},
        "target_txids": {
            "status": "ok",
            "total": len(positives) + 1,
            "present": len(positives) + 1,
            "missing": 0,
            "height_mismatches": 0,
            "details": [
                {
                    "txid": txid,
                    "present_in_blocksci": True,
                    "exported_block_height": 190,
                    "blocksci_block_height": 190,
                    "detected_by_bulk_filter": txid in records,
                }
                for txid in [*positives, NEGATIVE]
            ],
        },
    }
    blocksci = {
        "run_id": path.name,
        "parameters": detector.artifact_parameters(),
        "records": records,
        "integration_diagnostics": diagnostics,
    }
    if native and missed_inputs is not None:
        blocksci["wasabi2_denominations"] = [8192]
        blocksci["wasabi2_threshold_change_block"] = 1000
        rule = (
            {"name": "input_count", "passed": False, "observed": missed_inputs, "expected": ">= 15"}
            if standard_outputs is None
            else {"name": "wasabi2_denominations", "passed": False, "observed": standard_outputs, "expected": "> 12"}
        )
        blocksci["heuristic_explanations"] = {
            MISSED: {
                "heuristic": "wasabi2",
                "is_coinjoin": False,
                "failed_rules": [rule["name"]],
                "rules": [rule],
            }
        }
    emulator = {
        "run_id": path.name,
        "coinjoin_type": "wasabi2",
        "label_provenance": {
            "independent": True,
            "manifest": "coinjoin_label_manifest.json",
            "baseline_used_for_labels": False,
        },
        "summary": {
            "transactions": len(positives) + 1,
            "coinjoin_transactions": len(positives),
            "non_coinjoin_transactions": 1,
            "unknown_transactions": 0,
        },
        "transactions": {
            **{txid: {**normalized[txid], "is_coinjoin": True, "block_height": 190} for txid in positives},
            NEGATIVE: {"is_coinjoin": False, "block_height": 190},
        },
    }
    detection = {"coinjoins": {TXID: "wasabi2"}} if dumplings else None
    files = {ANALYSIS_ARTIFACT_FILE: blocksci, BASELINE_FILE: baseline, SCENARIO_FILE: scenario}
    if detection:
        files[DUMPLINGS_FILE] = detection
    for relative, data in files.items():
        source = path / relative
        source.parent.mkdir(exist_ok=True)
        source.write_text(json.dumps(data))
        (path / source.name).write_bytes(source.read_bytes())
    report = build_report(
        ReportInputs(
            ReportSource.read(path),
            normalized,
            records,
            scenario=normalize_scenario(scenario, path / "scenario.json"),
            emulator_data=emulator,
            integration_diagnostics=diagnostics,
            heuristic_explanations=blocksci.get("heuristic_explanations"),
            dumplings_detection=detection,
        ),
        ReportOptions(detector),
    )
    (path / "emulator_data.json").write_text(json.dumps(emulator))
    (path / "unified_report.json").write_text(json.dumps(report))
    return scenario


@pytest.mark.parametrize("dumplings", [False, True])
def test_agreeing_analyzers_pass(tmp_path, dumplings):
    scenario = write_run(tmp_path, dumplings=dumplings)
    assert check_wasabi_report.check(tmp_path, tmp_path.name, scenario, dumplings=dumplings)


@pytest.mark.parametrize(
    ("stem", "change", "reason"),
    [
        ("coinjoin_tx_info", lambda data: data.update(coinjoins={NEGATIVE: {"txid": NEGATIVE}}), "report TXIDs"),
        ("coinjoin_tx_info", lambda data: data["coinjoins"][TXID].update(txid=NEGATIVE), "coinjoin_analysis artifact"),
        ("blocksci_analysis", lambda data: data.update(records={NEGATIVE: {"txid": NEGATIVE}}), "report TXIDs"),
        ("blocksci_analysis", lambda data: data["parameters"].update(min_input_count=5), "parameters.min_input_count"),
        ("blocksci_analysis", lambda data: data["records"][TXID]["inputs"][0].update(value=1), "artifact inputs"),
        ("emulator_data", lambda data: data["label_provenance"].update(independent=False), "label_provenance"),
        ("emulator_data", lambda data: data["transactions"][NEGATIVE].update(is_coinjoin=None), "unknown ground-truth"),
        ("unified_report", lambda r: r["transactions"].pop(TXID), "report TXIDs"),
        ("unified_report", lambda r: r["transactions"][TXID].update(blocksci=None), "blocksci TXIDs"),
        ("unified_report", lambda r: r["run"].update(id="another-run"), "run.id"),
        ("unified_report", lambda r: r["scenario_completion"].update(complete=False), "scenario_completion.complete"),
        ("unified_report", lambda r: r["scenario_completion"].update(completed_rounds=0), "completed_rounds"),
        (
            "unified_report",
            lambda r: r["transactions"][TXID]["comparison"].update(field_mismatches=["inputs"]),
            "field_mismatches",
        ),
        (
            "unified_report",
            lambda r: r["transactions"][TXID]["blocksci"]["outputs"][0].update(address="wrong"),
            "report outputs",
        ),
        ("unified_report", lambda r: r["detector_evaluations"]["blocksci"].update(f1=0), "blocksci.f1"),
        (
            "unified_report",
            lambda r: r["detector_evaluations"]["coinjoin_analysis"].update(f1=True),
            "coinjoin_analysis.f1",
        ),
        ("unified_report", lambda r: r["summary"].update(blocksci_agreement_rate=0), "blocksci_agreement_rate"),
        ("unified_report", lambda r: r["summary"].update(txid_jaccard=0), "txid_jaccard"),
        ("unified_report", lambda r: r["emulator_data"]["summary"].update(coinjoin_transactions=42), "summary"),
        ("unified_report", lambda r: r["detector_evaluations"]["blocksci"].update(specificity=0), "specificity"),
        (
            "unified_report",
            lambda r: r["detector_evaluations"]["coinjoin_analysis"].update(false_positive_rate=1),
            "false_positive_rate",
        ),
        ("unified_report", lambda r: r["detector_evaluations"]["blocksci"].update(unknown=1), "unknown"),
        ("unified_report", lambda r: r["transactions"][TXID]["blocksci"].update(input_count=1), "input_count"),
        (
            "unified_report",
            lambda r: r["transactions"][TXID]["coinjoin_analysis"].update(total_output_sats=1),
            "total_output_sats",
        ),
        (
            "unified_report",
            lambda r: r["transactions"][TXID]["coinjoin_analysis"].update(blocksci_heuristic_explanation={}),
            "explanation",
        ),
        ("emulator_data", lambda e: e["transactions"][TXID]["inputs"][0].update(value=1), "emulator export inputs"),
        (
            "blocksci_analysis",
            lambda b: b["integration_diagnostics"]["chain"].update(status="bad"),
            "integration_diagnostics",
        ),
        (
            "unified_report",
            lambda r: r["integration_diagnostics"]["target_txids"]["details"][0].update(txid=NEGATIVE),
            "target_txids TXIDs",
        ),
        (
            "unified_report",
            lambda r: r["integration_diagnostics"]["target_txids"]["details"][0].update(blocksci_block_height=191),
            "blocksci_block_height",
        ),
        (
            "unified_report",
            lambda r: r["integration_diagnostics"]["target_txids"]["details"][0].update(detected_by_bulk_filter=False),
            "detected_by_bulk_filter",
        ),
        (
            "unified_report",
            lambda r: r["run_manifest"]["inputs"].update({ANALYSIS_ARTIFACT_FILE: "0" * 64}),
            "hash mismatch",
        ),
        ("coinjoin_tx_info", lambda c: c.update(extra="different input file"), "hash mismatch"),
        ("unified_report", lambda r: r["run"].update(scenario_sha256="wrong"), "scenario_sha256"),
        (
            "unified_report",
            lambda r: r["integration_diagnostics"]["target_txids"].update(status="not_ok"),
            "target_txids.status",
        ),
        (
            "unified_report",
            lambda r: r["integration_diagnostics"]["chain"].update(exported_block_count=200),
            "chain.blocksci_block_count",
        ),
    ],
)
def test_inconsistent_artifact_fails(tmp_path, stem, change, reason):
    scenario = write_run(tmp_path)
    path = tmp_path / f"{stem}.json"
    data = json.loads(path.read_text())
    change(data)
    path.write_text(json.dumps(data))
    with pytest.raises(SystemExit, match=re.escape(reason)):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


@pytest.mark.parametrize("native", [True, False])
def test_reference_accepts_a_short_round_and_counts_it_as_a_miss(tmp_path, native):
    scenario = write_run(tmp_path, missed_inputs=14, dumplings=True, native=native)
    summary = check_wasabi_report.check(tmp_path, tmp_path.name, scenario, dumplings=True)
    assert "2 labelled, 2 baseline, 1 BlockSci, 1 shared" in summary


@pytest.mark.parametrize("native", [True, False])
def test_only_the_reference_scenario_requires_an_explanation_at_the_threshold(tmp_path, native):
    scenario = write_run(tmp_path, name="small-rounds", missed_inputs=15, native=native)
    assert check_wasabi_report.check(tmp_path, tmp_path.name, scenario)
    reference = write_run(tmp_path, missed_inputs=15, native=native)
    with pytest.raises(SystemExit, match="unexplained BlockSci miss"):
        check_wasabi_report.check(tmp_path, tmp_path.name, reference)


@pytest.mark.parametrize("native", [True, False])
def test_reference_checks_denomination_rejection_against_actual_outputs(tmp_path, native):
    # At regtest heights BlockSci requires strictly more than 80% standard outputs.
    scenario = write_run(tmp_path, missed_inputs=15, standard_outputs=12, native=native)
    assert check_wasabi_report.check(tmp_path, tmp_path.name, scenario)
    scenario = write_run(tmp_path, missed_inputs=15, standard_outputs=13, native=native)
    with pytest.raises(SystemExit, match="unexplained BlockSci miss"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


def test_reference_rejects_detecting_a_short_round(tmp_path):
    scenario = write_run(tmp_path, detected_inputs=14)
    with pytest.raises(SystemExit, match="below the input threshold"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


def test_a_trace_copied_into_the_report_must_still_match_the_exported_input_count(tmp_path):
    scenario = write_run(tmp_path, missed_inputs=14)
    for stem in ("blocksci_analysis", "unified_report"):
        path = tmp_path / f"{stem}.json"
        data = json.loads(path.read_bytes())
        if stem == "blocksci_analysis":
            trace = data["heuristic_explanations"][MISSED]
        else:
            trace = data["transactions"][MISSED]["coinjoin_analysis"]["blocksci_heuristic_explanation"]
        trace["rules"][0]["observed"] = 20
        path.write_text(json.dumps(data))
    with pytest.raises(SystemExit, match="observed"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


def test_same_scenario_name_and_round_count_do_not_hide_different_wallet_funds(tmp_path):
    scenario = write_run(tmp_path)
    scenario["wallets"][0]["funds"][0] += 1
    with pytest.raises(SystemExit, match="differs from the requested scenario"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


def test_dumplings_scores_are_checked_against_the_download(tmp_path):
    scenario = write_run(tmp_path, dumplings=True)
    path = tmp_path / "unified_report.json"
    report = json.loads(path.read_bytes())
    report["detector_evaluations"]["dumplings"]["recall"] = 0
    path.write_text(json.dumps(report))
    with pytest.raises(SystemExit, match="dumplings.recall"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario, dumplings=True)


def test_reference_rejects_a_miss_when_exported_inputs_disagree(tmp_path):
    scenario = write_run(tmp_path, missed_inputs=14)
    path = tmp_path / "emulator_data.json"
    emulator = json.loads(path.read_bytes())
    emulator["transactions"][MISSED]["inputs"].append({"index": "14", "value": 10000})
    path.write_text(json.dumps(emulator))
    with pytest.raises(SystemExit, match="inconsistent input count"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda r: r["transactions"][MISSED]["comparison"].update(status="matched_by_both"), "status"),
        (lambda r: r["transactions"][MISSED]["coinjoin_analysis"]["inputs"].pop(), "report inputs"),
        (lambda r: r["transactions"][TXID]["blocksci"]["outputs"][0].update(value=1), "report outputs"),
        (lambda r: r["detector_evaluations"]["blocksci"].update(recall=1), "blocksci.recall"),
        (lambda r: r["divergences"]["missed_by_blocksci"][0].update(txid=TXID), "missed_by_blocksci"),
        (lambda r: r["summary"]["divergence_counts"].update(missed_by_blocksci=0), "missed_by_blocksci"),
    ],
)
def test_short_round_does_not_hide_report_errors(tmp_path, change, reason):
    scenario = write_run(tmp_path, missed_inputs=14)
    path = tmp_path / "unified_report.json"
    report = json.loads(path.read_bytes())
    change(report)
    path.write_text(json.dumps(report))
    with pytest.raises(SystemExit, match=reason):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario)


def test_dumplings_cannot_be_silently_skipped_when_requested(tmp_path):
    scenario = write_run(tmp_path)
    with pytest.raises(SystemExit, match="Dumplings stage"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario, dumplings=True)
