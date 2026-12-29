import json
from types import SimpleNamespace

import pytest

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.execution.pbs.commands import blocksci_script_pbs_command, detector_arguments
from exporters import cli, worker
from exporters.analysis_artifact import validate_detector_metadata
from exporters.artifact_paths import BASELINE_FILE
from exporters.blocksci_export import analysis, detector


def test_only_explicit_overrides_travel_to_the_worker():
    config = PipelineConfiguration.from_paths({"coinjoin_type": "joinmarket", "joinmarket.min_base_fee": 0}).experiment
    arguments = detector_arguments(config)
    assert [arg for arg in arguments if arg.startswith("--joinmarket-")] == ["--joinmarket-min-base-fee"]
    assert arguments[arguments.index("--joinmarket-min-base-fee") + 1] == "0"
    command = blocksci_script_pbs_command("example", config)
    assert "JOINMARKET_MIN_BASE_FEE=" in command
    assert "JOINMARKET_MAX_DEPTH" not in command


@pytest.mark.parametrize("old_build", [False, True])
def test_subset_options_round_trip_from_native_scan_to_offline_report(tmp_path, monkeypatch, old_build):
    defaults = {"detector": "possible", "min_base_fee": 4321, "percentage_fee": 0.001, "max_depth": 777}
    calls = []

    class Chain:
        def __init__(self, _config):
            pass

        def __len__(self):
            return 5

        def filter_coinjoin_txes_raw(self, *_args):
            return []

        def scan_coinjoins_by_subset_matching(self, start, stop, **options):
            calls.append((start, stop, options))
            return [], []

    if not old_build:
        Chain.subset_matching_defaults = staticmethod(lambda: defaults)
    module = SimpleNamespace(Blockchain=Chain, heuristics=SimpleNamespace())
    monkeypatch.setattr(analysis, "blocksci", module)
    monkeypatch.setattr(detector, "blocksci", module)
    monkeypatch.setattr(analysis, "build_integration_diagnostics", lambda *args, **kwargs: {})
    config = tmp_path / "config.json"
    config.write_text('{"chainConfig":{"coinJoinConfiguration":{"FirstWasabi2Block":0}}}')
    baseline = tmp_path / BASELINE_FILE
    baseline.parent.mkdir()
    baseline.write_text('{"coinjoins":{}}')
    options = ["--config", str(config), "--run-dir", str(tmp_path), "--coinjoin-type", "joinmarket",
               "--skip-clustering", "--joinmarket-min-base-fee", "0"]
    artifact = analysis.write_analysis(worker.parse_args(["analyze", *options]))
    assert calls == [(0, 5, {"min_base_fee": 0})]
    assert json.loads(artifact.read_text())["subset_matching_defaults"] == (None if old_build else defaults)
    monkeypatch.setattr(analysis, "blocksci", None)
    monkeypatch.setattr(detector, "blocksci", None)
    inputs, report_options = cli.load_report_inputs(cli.parse_args(options), tmp_path)
    report = cli.build_report(inputs, report_options)
    expected = {key: None for key in defaults} if old_build else defaults.copy()
    expected["min_base_fee"] = 0
    assert report["blocksci_subset_matching"]["parameters"] == expected
    assert report["run_manifest"]["detector"]["joinmarket_max_depth"] == expected["max_depth"]
    with pytest.raises(ValueError, match="parameters do not match"):
        cli.load_report_inputs(cli.parse_args([*options, "--joinmarket-max-depth", "101"]), tmp_path)


@pytest.mark.parametrize("invalid", [{}, True, {"detector": "invalid"}, {"min_base_fee": False}])
def test_malformed_native_defaults_are_rejected(invalid):
    with pytest.raises(ValueError, match="subset_matching_defaults"):
        validate_detector_metadata({"subset_matching_defaults": invalid})
