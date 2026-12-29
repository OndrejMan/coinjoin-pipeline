"""Report assembly through the exporter CLI and the helpers its sections share."""

import json
from pathlib import Path

from exporters import cli as report_cli
from exporters.artifact_paths import DUMPLINGS_SNAPSHOT_FILE, EXPORTED_BLOCKS_DIR
from exporters.common import f1_score, io_items, wallet_names
from exporters.comparison import evaluate_cluster_assignments, score_detections
from exporters.markdown_report import is_disagreement, render_run_manifest
from exporters.analysis_artifact import SCHEMA_VERSION
from exporters.parameters import Detector
from exporters.manifest import ReportSource
from exporters.normalization import iter_exported_blocks, normalize_coinjoin_analysis
from exporters.report_builder import ReportInputs, ReportOptions, build_report

TXID = "a" * 64


def write(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def external_run(tmp_path: Path) -> Path:
    run = tmp_path / "mainnet-compare"
    write(run / "coinjoin-analysis_data/coinjoin_tx_info.json", {"coinjoins": {TXID: {"txid": TXID}, "b" * 64: {}}})
    write(run / DUMPLINGS_SNAPSHOT_FILE, {"last_processed_height": 850100, "dumplings_commit": "abc123"})
    args = report_cli.parse_args(["--run-dir", str(run), "--mode", "external"])
    write(
        run / "blocksci-analysis_data/blocksci_analysis.json",
        {
            "schema_version": SCHEMA_VERSION,
            "mode": "external",
            "run_id": run.name,
            "parameters": Detector.from_args(args).artifact_parameters(),
            "first_wasabi2_block": 0,
            "records": {},
            "integration_diagnostics": None,
            "scan_window": {"start_height": 850000, "end_height": 850050, "end_exclusive": True},
            "baseline_heights": {TXID: 850010, "b" * 64: None},
        },
    )
    return run


def test_external_report_records_window_snapshot_and_its_inputs(tmp_path):
    run = external_run(tmp_path)

    assert report_cli.main(["--run-dir", str(run), "--mode", "external", "--network", "bitcoin"]) == 0

    report = json.loads((run / "coinjoinPipeline_data/unified_report.json").read_text())
    coverage = report["coverage"]
    assert coverage["baseline_in_window"] == 1
    assert coverage["baseline_not_in_index"] == 1
    assert coverage["dumplings_last_processed_height"] == 850100
    assert coverage["dumplings_commit"] == "abc123"
    assert report["evaluation_scope"] == "baseline_agreement_only"
    assert report["baseline_filter"]["enabled"] is False
    # The snapshot shapes the coverage, so changing it must mark the report stale.
    assert DUMPLINGS_SNAPSHOT_FILE in report["run_manifest"]["inputs"]


def test_report_compares_the_pbs_copy_then_prefers_the_last_local_report(tmp_path):
    from exporters.artifact_paths import PREVIOUS_REPORT_FILE, REPORT_FILE
    from coinjoin_pipeline import cli

    run = external_run(tmp_path)
    args = ["--run-dir", str(run), "--mode", "external"]
    assert report_cli.main(args) == 0
    previous = run / PREVIOUS_REPORT_FILE
    previous.parent.mkdir(parents=True, exist_ok=True)
    (run / REPORT_FILE).rename(previous)
    write(run / DUMPLINGS_SNAPSHOT_FILE, {"last_processed_height": 850101})
    assert report_cli.main(args) == 0
    comparison = json.loads((run / REPORT_FILE).read_text())["run_manifest_comparison"]
    assert comparison["matches"] is False
    assert [diff["field"] for diff in comparison["differences"]] == [f"inputs.{DUMPLINGS_SNAPSHOT_FILE}"]
    assert report_cli.main(args) == 0
    assert json.loads((run / REPORT_FILE).read_text())["run_manifest_comparison"]["matches"] is True
    assert cli.main(["verify", str(run), "--exporters-dir", str(Path(report_cli.__file__).parent)]) == 0


def test_report_and_verify_use_the_selected_blocksci_analysis(tmp_path):
    from coinjoin_pipeline import cli
    from exporters.artifact_paths import ANALYSIS_ARTIFACT_FILE

    run = external_run(tmp_path)
    artifact = run / ANALYSIS_ARTIFACT_FILE
    selected = run / "selected.json"
    selected.write_bytes(artifact.read_bytes() + b"\n")
    override = ["--blocksci-analysis", selected.name]
    assert report_cli.main(["--run-dir", str(run), "--mode", "external", *override]) == 0
    check = ["verify", str(run), "--exporters-dir", str(Path(report_cli.__file__).parent)]
    assert cli.main(check) == 5
    assert cli.main([*check, *override]) == 0


def test_report_replaces_a_previous_report_that_is_not_an_object(tmp_path):
    run = external_run(tmp_path)
    write(run / "coinjoinPipeline_data/unified_report.json", ["not", "a", "report"])

    assert report_cli.main(["--run-dir", str(run), "--mode", "external"]) == 0

    report = json.loads((run / "coinjoinPipeline_data/unified_report.json").read_text())
    assert report["run_manifest_comparison"]["available"] is False


def test_exported_blocks_are_read_in_height_order_with_file_name_fallback(tmp_path):
    for height in (10, 9, 2):
        write(
            tmp_path / EXPORTED_BLOCKS_DIR / f"block_{height}.json", {"tx": []} if height == 9 else {"height": height}
        )

    assert [(path.name, height) for path, height, _block in iter_exported_blocks(tmp_path)] == [
        ("block_2.json", 2),
        ("block_9.json", 9),
        ("block_10.json", 10),
    ]
    assert list(iter_exported_blocks(tmp_path / "missing")) == []


def test_shared_record_helpers():
    record = {
        "inputs": [{"wallet_name": "wallet-001"}, {"wallet_name": None}],
        "outputs": [{"wallet_name": "wallet-000"}, {"wallet_name": "wallet-001"}],
    }
    assert len(list(io_items(record))) == 4
    assert wallet_names(record) == ["wallet-000", "wallet-001"]
    assert wallet_names(None) == []


def test_f1_counts_any_failed_detection_as_zero_and_an_empty_union_as_undefined():
    assert f1_score(1, 1, 0) == 0.666667
    assert f1_score(0, 1, 1) == 0
    assert f1_score(0, 1, 0) == 0
    assert f1_score(0, 0, 1) == 0
    assert f1_score(0, 0, 0) is None
    assert score_detections({"a": True, "b": False}, {"b"})["f1"] == 0
    assert score_detections({"a": True}, set())["f1"] == 0
    assert score_detections({"a": None}, {"a", "outside"})["f1"] is None


def test_pairwise_f1_with_a_missed_pair():
    coins = [{"wallet_name": "same", "address": address} for address in ("x", "y")]
    data = {"transactions": {"a": {"outputs": coins}}}
    score = evaluate_cluster_assignments(data, {"x": "cluster1", "y": "cluster2"})
    assert score["pairwise_precision"] is None
    assert score["pairwise_recall"] == score["pairwise_f1"] == 0


def test_txid_jaccard_is_symmetric_and_independent_of_field_mismatches(tmp_path):
    baseline = normalize_coinjoin_analysis({"coinjoins": {"a": {}, "b": {}}})
    detected = normalize_coinjoin_analysis({"coinjoins": {"a": {"outputs": {"0": {"value": 5000}}}}})
    report = build_report(
        ReportInputs(ReportSource.read(tmp_path), baseline, detected),
        ReportOptions(Detector()),
    )
    summary = report["summary"]
    assert summary["blocksci_coverage_by_coinjoin_analysis"] == summary["blocksci_agreement_rate"] == 1
    assert summary["coinjoin_analysis_coverage_by_blocksci"] == 0.5
    assert summary["txid_jaccard"] == 0.5
    assert summary["divergence_counts"]["shared_tx_mismatches"] == 1
    assert build_report(
        ReportInputs(ReportSource.read(tmp_path), detected, baseline),
        ReportOptions(Detector()),
    )["summary"]["txid_jaccard"] == 0.5
    assert build_report(
        ReportInputs(ReportSource.read(tmp_path), {}, baseline),
        ReportOptions(Detector()),
    )["summary"]["txid_jaccard"] == 0
    assert build_report(
        ReportInputs(ReportSource.read(tmp_path), {}, {}),
        ReportOptions(Detector()),
    )["summary"]["txid_jaccard"] is None


def test_report_distinguishes_repetition_from_known_wasabi_values(tmp_path):
    values = (1_062_882, 16_434, 16_434, 50_000, 50_000, None)
    coins = {str(i): {"value": value} for i, value in enumerate(values)}
    coins["0"]["is_standard_denom"] = False
    data = {"coinjoins": {"a": {"outputs": coins}}}
    report = build_report(
        ReportInputs(
            ReportSource.read(tmp_path),
            normalize_coinjoin_analysis(data),
            normalize_coinjoin_analysis(data),
            wasabi2_denominations=frozenset({1_062_882, 50_000}),
        ),
        ReportOptions(Detector()),
    )
    for analyzer in ("blocksci", "coinjoin_analysis"):
        outputs = report["transactions"]["a"][analyzer]["outputs"]
        assert outputs[0]["is_standard_denom"] is False
        assert [o["output_value_frequency"] for o in outputs] == [1, 2, 2, 2, 2, None]
        assert [o["is_repeated_output_value"] for o in outputs] == [False, True, True, True, True, None]
        assert [o["is_wasabi2_denomination"] for o in outputs] == [True, False, False, True, True, None]


def test_liquidity_disagreement_compares_the_two_events():
    assert is_disagreement("inputs:MIX_ENTER->MIX_REMIX")
    assert not is_disagreement("outputs:MIX_STAY->MIX_STAY")


def test_run_manifest_lists_mapping_images_only_when_recorded():
    manifest = {"images": {"blocksci": "blocksci:1"}, "image_digests": {}, "source_trees": {"exporters_sha256": "f0"}}
    plain = "\n".join(render_run_manifest({"run_manifest": manifest}))
    assert "Sake image" not in plain
    assert "| exporters tree sha256 | f0 |" in plain

    manifest["images"]["sake"] = "sake:1"
    manifest["images"]["mappings_enumerator"] = "enumerator:1"
    with_mappings = "\n".join(render_run_manifest({"run_manifest": manifest}))
    assert "| Sake image | sake:1 |" in with_mappings
    assert "| mappings-enumerator image | enumerator:1 |" in with_mappings


def test_run_start_is_read_from_both_run_id_forms():
    from exporters.common import parse_run_started_at

    assert parse_run_started_at("2026-11-12_17-06-42_overactive-local") == "2026-11-12T17:06:42"
    assert parse_run_started_at("2026-05-24_15-42_default") == "2026-05-24T15:42:00"
    assert parse_run_started_at("2026-05-24_15-42_10-wallets") == "2026-05-24T15:42:00"
    assert parse_run_started_at("mainnet-index") is None


def test_the_manifest_identifies_the_exporters_by_their_tree_alone(tmp_path):
    from exporters.manifest import build_run_manifest
    from exporters.parameters import Detector as ReportDetector

    manifest = build_run_manifest(ReportSource.read(tmp_path / "run-a"), None, ReportDetector("wasabi2"))
    # The report job has no .git to read a commit from, and no command of the launch: the
    # emulator is named by its image digest, the launch by the run's research_manifest.json.
    assert "source_commits" not in manifest
    assert manifest["execution"] == {"engine": "wasabi", "coinjoin_type": "wasabi2"}
    assert list(manifest["source_trees"]) == ["exporters_sha256"]


def test_regression_replay_separates_inputs_analysis_and_provenance(tmp_path):
    import subprocess
    import sys
    from exporters.artifact_paths import REPORT_FILE

    run = external_run(tmp_path)
    script = Path(__file__).resolve().parents[2] / "scripts/report_regression.py"
    reference = tmp_path / "before"
    command = [sys.executable, str(script), str(run)]
    subprocess.run([*command, "--out", str(reference)], check=True)
    original = reference / run.name / REPORT_FILE
    expected = json.loads(original.read_text())
    expected["run_manifest"]["source_trees"]["exporters_sha256"] = "previous"
    write(original, expected)
    compare = [*command, "--reference", str(reference)]
    subprocess.run([*compare, "--out", str(tmp_path / "after")], check=True)
    result = json.loads((tmp_path / "after/comparison.json").read_text())[run.name]
    assert result["inputs"] == result["analytics"] == []
    assert result["provenance"] == ["source_trees"]
    assert not (run / REPORT_FILE).exists()
    expected["run_manifest"]["inputs"].clear()
    expected["transactions"] = []
    write(original, expected)
    failure = subprocess.run([*compare, "--out", str(tmp_path / "changed")], check=False)
    assert failure.returncode == 1
    result = json.loads((tmp_path / "changed/comparison.json").read_text())[run.name]
    assert result["inputs"] == ["inputs"]
    assert result["analytics"] == ["transactions"]


def test_build_report_uses_only_loaded_data_and_does_not_mutate_records(tmp_path, monkeypatch):
    from copy import deepcopy

    run = external_run(tmp_path)
    args = report_cli.parse_args(["--run-dir", str(run), "--mode", "external"])
    inputs, options = report_cli.load_report_inputs(args, run)
    inputs.blocksci_records.update(normalize_coinjoin_analysis({"coinjoins": {TXID: {"outputs": {"0": {"value": 5000}}}}}))
    before = deepcopy(inputs)

    def unexpected_access(*_args, **_kwargs):
        raise AssertionError("report assembly tried to read from disk")

    with monkeypatch.context() as blocked:
        for name in ("open", "is_file", "iterdir", "stat", "glob", "resolve"):
            blocked.setattr(Path, name, unexpected_access)
        first = build_report(inputs, options)
        second = build_report(inputs, options)
    assert first == second
    assert inputs == before
    assert "blocksci_heuristic_explanation" not in first["transactions"][TXID]["coinjoin_analysis"]
    assert first["transactions"][TXID]["blocksci"]["outputs"][0]["is_wasabi2_denomination"] is None
    assert first["transactions"][TXID]["blocksci"]["outputs"][0]["output_value_frequency"] == 1
