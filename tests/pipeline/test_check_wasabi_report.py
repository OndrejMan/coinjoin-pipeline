"""Exercise the Wasabi end-to-end checks with real exporter output and small local artifacts."""

import json
import re

import pytest

from exporters.manifest import ReportSource
from exporters.normalization import normalize_coinjoin_analysis
from exporters.parameters import Detector
from exporters.report_builder import ReportInputs, ReportOptions, build_report
from exporters.scenario import normalize_scenario
from support import check_wasabi_report

TXID, MISSED, NEGATIVE = "a" * 64, "b" * 64, "c" * 64


def write_run(path, *, name="overactive-local", missed=False, dumplings=False):
    positives = [TXID, MISSED] if missed else [TXID]
    scenario = {"name": name, "rounds": len(positives), "wallets": [{"funds": [10000]} for _ in range(15)]}
    baseline = {"coinjoins": {}}
    for txid in positives:
        size = 14 if txid == MISSED else 15  # The smaller round falls below the BlockSci threshold.
        baseline["coinjoins"][txid] = {
            "txid": txid,
            "inputs": {str(i): {"value": 10000, "wallet_name": f"wallet-{i:03}"} for i in range(size)},
            "outputs": {str(i): {"value": 9900} for i in range(size)},
        }
    normalized = normalize_coinjoin_analysis(baseline)
    detector = Detector(min_input_count=15)
    records = {TXID: normalized[TXID]}
    diagnostics = {
        "chain": {"status": "ok", "exported_block_count": 201, "blocksci_block_count": 201},
        "target_txids": {"status": "ok", "total": len(positives) + 1, "present": len(positives) + 1},
    }
    blocksci = {"run_id": path.name, "parameters": detector.artifact_parameters(), "records": records}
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
        "transactions": {txid: {"is_coinjoin": txid != NEGATIVE} for txid in [*positives, NEGATIVE]},
    }
    report = build_report(
        ReportInputs(
            ReportSource.read(path),
            normalized,
            records,
            scenario=normalize_scenario(scenario, path / "scenario.json"),
            emulator_data=emulator,
            integration_diagnostics=diagnostics,
            dumplings_detection={"coinjoins": {TXID: "wasabi2"}} if dumplings else None,
        ),
        ReportOptions(detector),
    )
    for stem, data in (
        ("coinjoin_tx_info", baseline),
        ("blocksci_analysis", blocksci),
        ("emulator_data", emulator),
        ("unified_report", report),
    ):
        (path / f"{stem}.json").write_text(json.dumps(data))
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


def test_a_real_blocksci_miss_is_allowed_only_outside_the_reference_scenario(tmp_path):
    scenario = write_run(tmp_path, name="small-rounds", missed=True)
    assert check_wasabi_report.check(tmp_path, tmp_path.name, scenario)
    reference = write_run(tmp_path, missed=True)
    with pytest.raises(SystemExit, match="blocksci vs emulator"):
        check_wasabi_report.check(tmp_path, tmp_path.name, reference)


def test_dumplings_cannot_be_silently_skipped_when_requested(tmp_path):
    scenario = write_run(tmp_path)
    with pytest.raises(SystemExit, match="Dumplings stage"):
        check_wasabi_report.check(tmp_path, tmp_path.name, scenario, dumplings=True)
