"""Local report integrity and manifest comparisons, without S3 or analysis jobs."""

import json
import shutil
from copy import deepcopy
from pathlib import Path

import pytest

from coinjoin_pipeline import cli
from coinjoin_pipeline.verify import verify_run
from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    DUMPLINGS_FILE,
    EMULATOR_DATA_DIR,
    EXPORTED_BLOCKS_DIR,
    LABEL_MANIFEST_FILE,
    REPORT_FILE,
    REPORT_EXPORTERS_DIR,
    STAGED_EXPORTERS_DIR,
    WALLETS_COINS_FILE,
    WALLETS_INFO_FILE,
)
from exporters.common import file_sha256, save_json, tree_sha256
from exporters.manifest import ReportSource, build_run_manifest, compare_run_manifests
from exporters.parameters import Detector


@pytest.fixture
def run(tmp_path: Path) -> Path:
    root = tmp_path / "example-run"
    for path in (ANALYSIS_ARTIFACT_FILE, BASELINE_FILE, f"{EXPORTED_BLOCKS_DIR}/block_2.json"):
        save_json(root / path, {})
    log = root / EMULATOR_DATA_DIR / "wasabi-coordinator/Logs.txt"
    log.parent.mkdir(parents=True)
    log.write_text("test")
    save_json(
        root / LABEL_MANIFEST_FILE,
        {
            "schema_version": "1.0",
            "complete": True,
            "engine": "wasabi",
            "sources": [{"path": "wasabi-coordinator/Logs.txt", "size_bytes": 4, "sha256": file_sha256(log)}],
        },
    )
    staged = root / STAGED_EXPORTERS_DIR
    staged.mkdir(parents=True)
    (staged / "worker.py").write_text("# original")
    manifest = build_run_manifest(ReportSource.read(root), None, Detector())
    manifest["mode"] = "emulator"
    manifest["source_trees"]["exporters_sha256"] = tree_sha256(staged)
    save_json(root / REPORT_FILE, {"run_manifest": manifest})
    return root


def test_local_verify_detects_replaced_and_absent_files_without_writing(run, capsys):
    original = (run / REPORT_FILE).read_bytes()
    assert cli.main(["verify", "--runs-root", str(run.parent), run.name]) == 0
    assert "Integrity: OK" in capsys.readouterr().out
    (run / BASELINE_FILE).write_text("{}")
    (run / ANALYSIS_ARTIFACT_FILE).unlink()
    (run / STAGED_EXPORTERS_DIR / "worker.py").write_text("# changed")
    assert cli.main(["verify", str(run)]) == 5
    output = capsys.readouterr().out
    assert f"{BASELINE_FILE}: MODIFIED" in output
    assert f"{ANALYSIS_ARTIFACT_FILE}: MISSING" in output
    assert "Exporter source code: MODIFIED" in output
    assert "Integrity: MODIFIED" in output
    assert (run / REPORT_FILE).read_bytes() == original


def test_verify_uses_downloaded_exporters_and_respects_explicit_source(run):
    copy = run / REPORT_EXPORTERS_DIR
    copy.parent.mkdir(parents=True)
    (run / STAGED_EXPORTERS_DIR).rename(copy)
    assert verify_run(run)["Exporter source code"] == "OK"
    assert verify_run(run, run / "absent")["Exporter source code"] == "MISSING"
    (copy / "worker.py").write_text("changed")
    assert verify_run(run)["Exporter source code"] == "MODIFIED"


def test_explicit_runs_root_always_selects_the_requested_copy(run, monkeypatch, capsys):
    monkeypatch.chdir(run.parent)
    root = run.parent / "other runs"
    args = ["verify", "--runs-root", str(root)]
    assert cli.main([*args, run.name]) == 5  # Missing under the chosen root.
    other = shutil.copytree(run, root / run.name)
    (other / BASELINE_FILE).write_text("modified")
    assert cli.main([*args, run.name]) == 5
    output = capsys.readouterr().out
    assert f"Run: {other}" in output
    assert f"{BASELINE_FILE}: MODIFIED" in output
    assert cli.main([*args, f"./{run.name}"]) == 0
    assert cli.main(["verify", run.name]) == 0


def test_local_verify_checks_the_sources_behind_an_unchanged_label_manifest(run):
    (run / EMULATOR_DATA_DIR / "wasabi-coordinator/Logs.txt").write_text("edit")
    checks = verify_run(run)
    assert checks[LABEL_MANIFEST_FILE] == "OK"
    assert "hash does not match" in checks["Emulator label sources"]
    assert checks[f"{EMULATOR_DATA_DIR}/wasabi-coordinator/Logs.txt"] == "MODIFIED"


def test_reexport_tracks_log_bytes_and_loss_of_independent_labels(run):
    from exporters import cli as report_cli
    from exporters.analysis_artifact import SCHEMA_VERSION

    args = ["--run-dir", str(run)]
    save_json(run / ANALYSIS_ARTIFACT_FILE, {
        "schema_version": SCHEMA_VERSION,
        "mode": "emulator",
        "run_id": run.name,
        "parameters": Detector.from_args(report_cli.parse_args(args)).artifact_parameters(),
        "first_wasabi2_block": 0,
        "records": {},
        "integration_diagnostics": {},
    })

    def export(*options):
        assert report_cli.main([*args, *options]) == 0
        return json.loads((run / REPORT_FILE).read_text())

    original = export()
    assert original["run_manifest"]["independent_emulator_labels"] is True
    assert export()["run_manifest_comparison"]["matches"] is True
    log = f"{EMULATOR_DATA_DIR}/wasabi-coordinator/Logs.txt"
    (run / log).write_text("edit")
    updated = export()
    assert updated["detector_evaluations"] is None
    changes = updated["run_manifest_comparison"]
    assert changes["matches"] is False
    assert {diff["field"] for diff in changes["differences"]} == {"independent_emulator_labels", f"inputs.{log}"}
    assert updated["run_manifest"]["inputs"][log] == file_sha256(run / log)
    skipped = export("--skip-clustering")["run_manifest_comparison"]
    assert skipped["differences"] == [{"field": "skip_clustering", "previous": False, "current": True}]
    assert export("--skip-clustering")["run_manifest_comparison"]["matches"] is True
    (run / log).write_text("test")
    restored = export()["run_manifest_comparison"]
    assert {diff["field"] for diff in restored["differences"]} == {
        "independent_emulator_labels", f"inputs.{log}", "skip_clustering"
    }


def test_manifest_does_not_follow_declared_logs_outside_the_run(run):
    outside = run.parent / "Logs.txt"
    outside.write_text("outside")
    (run / EMULATOR_DATA_DIR / "Logs.txt").symlink_to(outside)
    sources = [{"path": name} for name in ("Logs.txt", "../../../Logs.txt", str(outside), "invalid.txt")]
    save_json(run / LABEL_MANIFEST_FILE, {"engine": "wasabi", "sources": sources})
    manifest = build_run_manifest(ReportSource.read(run), None, Detector())
    assert file_sha256(outside) not in manifest["inputs"].values()


def test_wallet_labels_do_not_depend_on_analyzer_detections_or_conflicting_owners(tmp_path):
    from exporters.emulator_data import load_wallet_address_mapping

    snapshots = {
        "wallets_info": {"alice": {"a": {}, "conflict": {}}},
        "wallets_coins": {"bob": [{"address": "b"}, {"address": "conflict"}]},
    }
    data = {
        **snapshots,
        "address_wallet_mapping": {"a": "bob", "from_mapping": "alice"},
        "coinjoins": {"tx": {"outputs": {"0": {"address": "from_detector", "wallet_name": "bob"}}}},
    }
    assert load_wallet_address_mapping(tmp_path, data) == {"a": "alice", "b": "bob"}
    assert load_wallet_address_mapping(tmp_path, snapshots) == load_wallet_address_mapping(tmp_path, data)


@pytest.mark.parametrize("filename", [WALLETS_INFO_FILE, WALLETS_COINS_FILE])
def test_wallet_fallback_files_are_checked_and_compared_on_reexport(run, filename):
    from exporters.emulator_data import load_wallet_address_mapping

    path = run / filename
    save_json(path, {"alice": [{"address": "a"}]})
    assert load_wallet_address_mapping(path.parent, {}) == {"a": "alice"}
    assert verify_run(run)[filename] == "UNRECORDED"
    saved = build_run_manifest(ReportSource.read(run), None, Detector())
    saved["source_trees"]["exporters_sha256"] = tree_sha256(run / STAGED_EXPORTERS_DIR)
    save_json(run / REPORT_FILE, {"run_manifest": saved})
    assert cli.main(["verify", str(run)]) == 0

    save_json(path, {})
    assert load_wallet_address_mapping(path.parent, {}) == {}
    assert verify_run(run)[filename] == "MODIFIED"
    assert cli.main(["verify", str(run)]) == 5
    current = build_run_manifest(ReportSource.read(run), None, Detector())
    current["source_trees"] = saved["source_trees"]
    comparison = compare_run_manifests(saved, current)
    assert comparison["matches"] is False
    assert [diff["field"] for diff in comparison["differences"]] == [f"inputs.{filename}"]
    path.unlink()
    assert verify_run(run)[filename] == "MISSING"


def test_old_report_has_no_block_fingerprint_and_cannot_pass_verification(run, capsys):
    report = json.loads((run / REPORT_FILE).read_text())
    del report["run_manifest"]["exported_blocks"]
    save_json(run / REPORT_FILE, report)
    assert cli.main(["verify", str(run)]) == 5
    output = capsys.readouterr().out
    assert "Exported blocks: UNRECORDED" in output
    assert "Integrity: INCOMPLETE" in output


def test_block_hash_covers_bytes_names_and_missing_blocks(run):
    block = run / EXPORTED_BLOCKS_DIR / "block_2.json"
    original = block.read_bytes()
    block.write_text("{}")
    assert verify_run(run)["Exported blocks (1/1)"] == "MODIFIED"
    block.write_bytes(original)
    block = block.rename(block.with_name("block_3.json"))
    assert verify_run(run)["Exported blocks (1/1)"] == "MODIFIED"
    block.unlink()
    assert verify_run(run)["Exported blocks (0/1)"] == "MISSING"


def test_manifest_comparison_includes_changed_added_and_removed_inputs_and_code(run):
    previous = build_run_manifest(ReportSource.read(run), None, Detector())
    current = deepcopy(previous)
    assert compare_run_manifests(previous, current)["matches"] is True
    current["inputs"][BASELINE_FILE] = "a" * 64
    current["inputs"][DUMPLINGS_FILE] = "b" * 64
    del current["inputs"][ANALYSIS_ARTIFACT_FILE]
    current["source_trees"]["exporters_sha256"] = "c" * 64
    current["exported_blocks"]["sha256"] = "d" * 64
    comparison = compare_run_manifests(previous, current)
    assert comparison["matches"] is False
    assert {diff["field"] for diff in comparison["differences"]} == {
        f"inputs.{BASELINE_FILE}",
        f"inputs.{ANALYSIS_ARTIFACT_FILE}",
        f"inputs.{DUMPLINGS_FILE}",
        "source_trees.exporters_sha256",
        "exported_blocks",
    }
