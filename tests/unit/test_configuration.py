from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import resolve_configuration
from s3_settings import S3_SETTINGS


@pytest.mark.parametrize(
    "data",
    [
        {"unknown": True},
        {"blocksci": {"unknown": 1}},
        {"stages": {"analysis": "yes"}},
        {"pbs": {"analysis": {"ncpus": True}}},
        {"pbs": {"analysis": {"ncpus": 0}}},
        {"engine": "unknown"},
        {"min_input_count": 0},
        {"joinmarket": {"percentage_fee": -1}},
        {"joinmarket": {"percentage_fee": float("nan")}},
        {"action": ["full-run"]},
        {"engine": None},
        {"joinmarket": {"max_depth": 0}},
    ],
)
def test_rejects_invalid_values(data):
    with pytest.raises(ConfigurationError):
        PipelineConfiguration.from_mapping(data)


def test_null_is_accepted_only_where_the_field_is_optional():
    config = PipelineConfiguration.from_mapping(
        {"scenario": None, "min_input_count": None, "joinmarket": {"max_depth": None}}
    )
    assert config.experiment.joinmarket.max_depth is None
    assert (config.experiment.scenario, config.experiment.min_input_count, config.experiment.engine) == (None, None, "wasabi")
    with pytest.raises(ConfigurationError, match="runs_root is required"):
        PipelineConfiguration().launch.runs_path


def test_a_launch_override_changes_values_without_rendering_arguments(tmp_path):
    path = tmp_path / "experiment.yaml"
    path.write_text("action: full-run\nengine: wasabi\nrun_id: old\njoinmarket:\n  max_depth: 100\n")
    config = load_configuration(["run", str(path), "--run-id", "new", "--blocksci-image", "blocksci:test"])
    assert (config.experiment.engine, config.experiment.run_id, config.experiment.images.blocksci) == ("wasabi", "new", "blocksci:test")
    assert config.experiment.joinmarket.max_depth == 100
    with pytest.raises(FrozenInstanceError):
        config.experiment.engine = "joinmarket"
    with pytest.raises(SystemExit):
        load_configuration(["run", str(path), "--joinmarket-max-depth", "200"])


def test_shorthand_actions_may_follow_options(tmp_path):
    path = tmp_path / "experiment.yaml"
    path.write_text("action: pbs-from-s3\nengine: wasabi\n")
    config = load_configuration(["--runs-root", str(tmp_path), "--version", "v1", "run", str(path), "--dry-run"])
    assert (config.experiment.action, config.launch.runs_root, config.experiment.images.version, config.launch.dry_run) == (
        "pbs-from-s3",
        str(tmp_path),
        "v1",
        True,
    )
    # A value that happens to spell an action is not the action word.
    assert PipelineConfiguration.from_paths({"run_id": "run", "action": "emulate"}).experiment.action == "emulate"


def test_resources_enable_the_selected_pbs_stage():
    config = resolve_configuration(PipelineConfiguration.from_paths(
            {**S3_SETTINGS, "action": "pbs-from-s3", "run_id": "run-a", "pbs.analysis.ncpus": 4}
        ))
    assert config.experiment.stages.analysis
    assert not config.experiment.stages.blocksci
    assert config.experiment.pbs.analysis.ncpus == 4


def test_explicit_disabled_stage_rejects_attached_resources():
    config = PipelineConfiguration.from_mapping({"stages": {"analysis": False}, "pbs": {"analysis": {"ncpus": 4}}})
    with pytest.raises(ConfigurationError, match="resources require"):
        resolve_configuration(config)








def test_zero_is_a_supplied_maximum_height():
    config = PipelineConfiguration.from_mapping(
        {
            "action": "pbs-from-s3",
            "run_id": "genesis",
            "stages": {"blocksci": True},
            "blocksci": {
                "workflow": "reusable",
                "task": "parse",
                "bitcoin_blocks_uri": "s3://blocks/mainnet",
                "network": "bitcoin",
                "max_block": 0,
                "expected_block_hash": "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f",
            },
            "artifacts": {
                "uri": "s3://bucket/runs",
                "endpoint_url": "https://s3.example",
                "credentials_file": "/tmp/credentials",
                "profile": "test",
            },
        }
    )
    assert resolve_configuration(config).experiment.blocksci.max_block == 0




@pytest.mark.parametrize(
    "name",
    [
        "wasabi-s3-no-mappings.yaml",
        "wasabi-liquidity-s3.yaml",
        "metacentrum-mainnet-s3-blocks-parse.yaml",
        "metacentrum-mainnet-dumplings-report.yaml",
    ],
)
def test_existing_examples_load_directly(name):
    root = Path(__file__).resolve().parents[2]
    config = resolve_configuration(load_configuration(["run", str(root / "examples" / name), "--dry-run"]))
    assert config.launch.dry_run


@pytest.mark.parametrize("text", ["engine: wasabi\n", ""])
def test_a_yaml_configuration_must_name_its_action(tmp_path, text):
    path = tmp_path / "experiment.yaml"
    path.write_text(text)
    with pytest.raises(ConfigurationError, match="has no action"):
        load_configuration(["run", str(path)])


def test_an_action_word_is_no_way_around_the_yaml_file(tmp_path):
    path = tmp_path / "experiment.yaml"
    path.write_text("action: full-run\nengine: wasabi\n")
    with pytest.raises(ConfigurationError, match="put `action: full-run` in a file"):
        load_configuration(["full-run", "--run-id", "x"])
    with pytest.raises(ConfigurationError, match="unexpected argument 'extra'"):
        load_configuration(["run", str(path), "extra"])




def _s3_full_run(**overrides):
    mapping = {
        "action": "full-run",
        "run_id": "run-1",
        "kubernetes": {"namespace": "coinjoin-ns"},
        "artifacts": {
            "uri": "s3://bucket/runs",
            "endpoint_url": "https://s3.example",
            "secret_name": "coinjoin-s3",
            "credentials_file": "/credentials",
            "profile": "coinjoin",
        },
    }
    mapping.update(overrides)
    return PipelineConfiguration.from_mapping(mapping)


@pytest.mark.parametrize(
    "stages",
    [
        {"analysis": False, "blocksci": False},
        {"analysis": True, "blocksci": False},
        {"analysis": False, "blocksci": True},
        {"analysis": True, "blocksci": True, "mappings": True},
    ],
)
def test_s3_full_run_accepts_any_analyzer_subset(stages):
    resolve_configuration(_s3_full_run(stages=stages))


def test_s3_full_run_mappings_need_the_baseline_it_computes():
    with pytest.raises(ConfigurationError, match="stages.mappings requires stages.analysis"):
        resolve_configuration(_s3_full_run(stages={"analysis": False, "blocksci": True, "mappings": True}))


def test_s3_full_run_report_resources_need_both_analyzers():
    config = _s3_full_run(
        stages={"analysis": False, "blocksci": True},
        pbs={"unified_report": {"ncpus": 2}},
    )
    with pytest.raises(ConfigurationError, match="unified-report PBS resource overrides require a unified-report job"):
        resolve_configuration(config)


def test_every_example_resolves(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    monkeypatch.chdir(root)  # examples name checkout-relative scripts
    examples = sorted((root / "examples").glob("*.yaml"))
    assert examples
    for example in examples:
        assert resolve_configuration(load_configuration(["run", str(example), "--dry-run"])).launch.dry_run, example.name




def test_launch_overrides_are_never_part_of_the_experiment():
    changed = PipelineConfiguration.from_paths({
        "action": "full-run", "run_id": "same", "dry_run": True, "resume_run": True,
        "runs_root": "/other", "detach": True,
    })
    plain = PipelineConfiguration.from_paths({"action": "full-run", "run_id": "same"})
    assert changed.experiment == plain.experiment
    assert changed.experiment.provided == {"action", "run_id"}
    assert changed.launch != plain.launch
    assert not hasattr(changed.experiment, "dry_run")
    assert "launch" not in changed.as_mapping()
