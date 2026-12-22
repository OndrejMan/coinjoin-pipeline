"""What the CLI, the report worker and the PBS submission accept at their boundaries, and what
the report records about the images that produced a run."""

import json
from pathlib import Path
from unittest import mock

import pytest
from exporters import cli as report_cli
from exporters import worker
from exporters.analysis_artifact import SCHEMA_VERSION
from exporters.parameters import Detector

from coinjoin_pipeline import cli
from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.context import resolve_configuration



def report_inputs(run_dir: Path) -> None:
    baseline = run_dir / "coinjoin-analysis_data/coinjoin_tx_info.json"
    baseline.parent.mkdir(parents=True)
    baseline.write_text('{"coinjoins": {}}')
    scenario = run_dir / "coinjoin_emulator_data/scenario.json"
    scenario.parent.mkdir()
    scenario.write_text('{"name": "fixture"}')
    args = worker.parse_args(["report", "--run-dir", str(run_dir)])
    artifact = run_dir / "blocksci-analysis_data/blocksci_analysis.json"
    artifact.parent.mkdir()
    artifact.write_text(
        json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "mode": "emulator",
                "run_id": run_dir.name,
                "parameters": Detector.from_args(args).artifact_parameters(),
                "first_wasabi2_block": 0,
                "records": {},
                "integration_diagnostics": {"status": "ok"},
                "predicted_address_clusters": {},
                "cluster_export_error": None,
            }
        )
    )


def test_worker_really_assembles_report_from_path_object(tmp_path):
    run = tmp_path / "run-a"
    report_inputs(run)
    assert worker.main(["report", "--run-dir", str(run)]) == 0
    assert (run / "coinjoinPipeline_data/unified_report.json").is_file()
    assert (run / "coinjoinPipeline_data/unified_report.md").is_file()
    assert not (run / "coinjoinPipeline_data/scenario_incomplete.json").exists()


def test_short_run_publishes_progress_for_the_lab_without_an_early_end_record(tmp_path):
    run = tmp_path / "short"
    report_inputs(run)
    (run / "coinjoin_emulator_data/scenario.json").write_text('{"name": "short", "rounds": 20}')
    data = {"label_provenance": {"independent": True}, "summary": {"coinjoin_transactions": 13}}
    with mock.patch.object(report_cli, "build_emulator_data", return_value=data):
        assert worker.main(["report", "--run-dir", str(run)]) == 0
    directory = run / "coinjoinPipeline_data"
    progress = json.loads((directory / "scenario_incomplete.json").read_text())
    assert progress == json.loads((directory / "unified_report.json").read_text())["scenario_completion"]
    assert progress["complete"] is False
    assert progress["completion_ratio"] == 0.65
    assert progress["reason"] is None

    # A report without producer evidence must not turn a short run into a completed one.
    assert worker.main(["report", "--run-dir", str(run)]) == 0
    marker = directory / "scenario_incomplete.json"
    assert json.loads(marker.read_text()) == progress
    assert json.loads((directory / "unified_report.json").read_text())["scenario_completion"]["complete"] is None
    data["summary"]["coinjoin_transactions"] = 20
    with mock.patch.object(report_cli, "build_emulator_data", return_value=data):
        assert report_cli.main(["--run-dir", str(run), "--output-name", "custom.json"]) == 0
        assert marker.exists()
        assert worker.main(["report", "--run-dir", str(run)]) == 0
    assert json.loads((directory / "unified_report.json").read_text())["scenario_completion"]["complete"] is True
    assert not marker.exists()


def test_report_accepts_relative_runs_root(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    run = Path("runs/run-a")
    report_inputs(run)
    assert report_cli.main(["--runs-root", "runs", "--run-dir", "run-a"]) == 0
    assert (run / "coinjoinPipeline_data/unified_report.json").is_file()








def test_utility_help_belongs_to_selected_command(capsys):
    assert cli.main(["watch", "--help"]) == 0
    assert "--pbs-only" in capsys.readouterr().out




@pytest.mark.parametrize(
    "argv",
    [
        {"action": "full-run", "run_dir": "old-run"},
        {"action": "export"},
        {"action": "full-run", "artifacts.backend": "shared-storage"},
        {"action": "full-run", "driver": "docker"},
    ],
)
def test_unsupported_selectors_cannot_be_silently_ignored(argv):
    with pytest.raises(ValueError):
        resolve_configuration(PipelineConfiguration.from_paths(argv))


def test_worker_accepts_relative_run_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    run = Path("runs/run-a")
    report_inputs(run)
    assert worker.main(["report", "--run-dir", str(run)]) == 0
    assert (run / "coinjoinPipeline_data/unified_report.json").is_file()


@pytest.mark.parametrize("text", ["false", "0", "[]"])
def test_invalid_yaml_document_never_becomes_default_experiment(tmp_path, text):
    path = tmp_path / "experiment.yaml"
    path.write_text(text)
    with pytest.raises(ValueError, match="mapping"):
        load_configuration(["run", str(path)])


@pytest.mark.parametrize("entry", ["blocksci_export/analysis.py", "markdown_report.py", "worker.py"])
def test_analysis_script_is_standalone_without_host_package(tmp_path, entry):
    import os
    import shutil
    import subprocess
    import sys

    from coinjoin_pipeline.paths import EXPORTERS_ROOT

    target = tmp_path / "exporters"
    shutil.copytree(EXPORTERS_ROOT, target, ignore=shutil.ignore_patterns("__pycache__"))
    result = subprocess.run(
        [sys.executable, "-S", str(target / entry), "--help"],
        env={key: value for key, value in os.environ.items() if key != "PYTHONPATH"},
        cwd=tmp_path,
        text=True,
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout






def test_report_preserves_producer_image_instead_of_current_host_image(tmp_path):
    run = tmp_path / "run-a"
    report_inputs(run)
    path = run / "blocksci-analysis_data/blocksci_analysis.json"
    data = json.loads(path.read_text())
    data["image_provenance"] = {"blocksci": {"reference": "blocksci:producer", "repo_digest": "sha256:producer"}}
    path.write_text(json.dumps(data))
    assert (
        report_cli.main(
            ["--run-dir", str(run), "--blocksci-image", "blocksci:other", "--blocksci-image-digest", "sha256:other"]
        )
        == 0
    )
    report = json.loads((run / "coinjoinPipeline_data/unified_report.json").read_text())
    assert report["run_manifest"]["images"]["blocksci"] == "blocksci:producer"
    assert report["run_manifest"]["image_digests"]["blocksci"] == "sha256:producer"


def test_report_keeps_its_uploader_image_when_the_producer_recorded_none(tmp_path):
    run = tmp_path / "run-a"
    report_inputs(run)
    path = run / "blocksci-analysis_data/blocksci_analysis.json"
    data = json.loads(path.read_text())
    data["image_provenance"] = {"uploader": {"reference": None, "image_id": None, "repo_digest": None}}
    path.write_text(json.dumps(data))
    assert report_cli.main(["--run-dir", str(run), "--uploader-image", "uploader@sha256:" + "a" * 64]) == 0
    report = json.loads((run / "coinjoinPipeline_data/unified_report.json").read_text())
    assert report["run_manifest"]["images"]["uploader"] == "uploader@sha256:" + "a" * 64
    assert report["run_manifest"]["image_digests"]["uploader"] == "sha256:" + "a" * 64


@pytest.mark.parametrize("component", ["blocksci", "coinjoin_analysis", "coinjoin_emulator", "uploader"])
@pytest.mark.parametrize("pinned", [False, True])
def test_report_never_fills_producer_digest_from_current_host(tmp_path, monkeypatch, component, pinned):
    run = tmp_path / "run-a"
    report_inputs(run)
    path = run / "blocksci-analysis_data/blocksci_analysis.json"
    data = json.loads(path.read_text())
    producer_digest = "sha256:" + "a" * 64 if pinned else None
    reference = "image@" + producer_digest if pinned else "image:producer"
    data["image_provenance"] = {component: {"reference": reference, "repo_digest": None}}
    path.write_text(json.dumps(data))
    environment_prefix = "COINJOIN_UPLOADER" if component == "uploader" else component.upper()
    monkeypatch.setenv(environment_prefix + "_IMAGE_DIGEST", "sha256:" + "b" * 64)
    monkeypatch.setenv(environment_prefix + "_IMAGE", "image:other")
    assert report_cli.main(["--run-dir", str(run)]) == 0
    manifest = json.loads((run / "coinjoinPipeline_data/unified_report.json").read_text())["run_manifest"]
    assert manifest["images"][component] == reference
    assert manifest["image_digests"][component] == producer_digest




def test_invalid_timezone_is_an_input_error_before_run_id_generation(tmp_path, capsys):
    experiment = tmp_path / "experiment.yaml"
    experiment.write_text("action: emulate\nrun_timezone: missing/timezone\n", encoding="utf-8")
    assert cli.main(["run", str(experiment), "--dry-run"]) == 2
    assert "invalid run timezone" in capsys.readouterr().err


def test_pbs_resume_failure_does_not_rewrite_original_launcher_manifest(tmp_path, public_registry):
    run = tmp_path / "run-a"
    run.mkdir()
    manifest = run / "research_manifest.json"
    original = '{"host_launcher": {"status": "completed", "evidence": "original"}}'
    manifest.write_text(original)
    experiment = tmp_path / "experiment.yaml"
    experiment.write_text(
        "action: pbs-from-s3\nstages:\n  blocksci: true\nartifacts:\n  uri: s3://bucket/runs\n"
        "  endpoint_url: https://s3.example\n  credentials_file: /tmp/credentials\n  profile: test\n",
        encoding="utf-8",
    )
    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch("coinjoin_pipeline.execution.image_lock.s3_json", return_value=None),
        mock.patch.object(cli, "execute", side_effect=RuntimeError("active job")) as execute,
    ):
        assert cli.main(["run", str(experiment), "--runs-root", str(tmp_path), "--run-id", "run-a"]) == 5
    execute.assert_called_once()
    assert manifest.read_text() == original


def test_doctor_resolves_no_images(tmp_path):
    with (
        mock.patch.object(cli.RunContext, "prepare", side_effect=AssertionError("images resolved")),
        mock.patch.object(cli, "doctor_check", return_value=[]),
    ):
        assert cli.main(["doctor", "--runs-root", str(tmp_path)]) == 0


@pytest.mark.parametrize("utility", ["runs", "scenarios", "pull"])
def test_removed_local_utilities_are_unknown(utility, capsys):
    assert cli.main([utility, "list"]) == 2
    assert "unknown command" in capsys.readouterr().err
