"""Regression checks at the host CLI / wrapper boundary, without backends."""

from pathlib import Path
from unittest import mock

import pytest

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.cli import main
from coinjoin_pipeline.context import resolve_configuration
from coinjoin_pipeline.runs import run_id_for
from s3_settings import S3_SETTINGS


def test_relative_external_scenario_survives_launcher_working_directory(tmp_path: Path, monkeypatch) -> None:
    catalogue = tmp_path / "coinjoin-scenarios"
    catalogue.mkdir()
    scenario = catalogue / "fin-cliff.json"
    scenario.write_text('{"name": "fin-cliff"}')
    checkout = tmp_path / "coinjoin-pipeline"
    checkout.mkdir()
    monkeypatch.chdir(checkout)
    config = resolve_configuration(
        PipelineConfiguration.from_paths(
            {"action": "emulate", "scenario": "../coinjoin-scenarios/fin-cliff.json", **S3_SETTINGS}
        )
    )
    assert config.experiment.scenario == str(scenario)


EMULATE = (
    "action: emulate\nengine: wasabi\nscenario: scenarios/overactive-local.json\n"
    "artifacts:\n  uri: s3://bucket/runs\n  endpoint_url: https://s3.example\n"
    "  credentials_file: /tmp/credentials\n  profile: test\n"
)


def experiment(tmp_path: Path) -> str:
    path = tmp_path / "experiment.yaml"
    path.write_text(EMULATE, encoding="utf-8")
    return str(path)


@pytest.mark.parametrize(
    "arguments",
    [
        ["--run-id", "old-run", "--run-id", "new-run"],
        ["--run-id=old-run", "--run-id=new-run"],
        ["--run-id=old-run", "--run-id", "new-run"],
    ],
)
def test_host_run_id_matches_argparse_last_value(arguments: list[str], tmp_path: Path) -> None:
    config = load_configuration(["run", experiment(tmp_path), *arguments])
    assert config.experiment.run_id == "new-run"
    assert run_id_for(config.experiment) == "new-run"


def test_local_build_preserves_explicit_and_environment_image_overrides(
    tmp_path: Path, public_registry,
) -> None:
    with (
        mock.patch.dict("os.environ", {"BLOCKSCI_IMAGE": "blocksci:env"}, clear=True),
        mock.patch("coinjoin_pipeline.cli.doctor_check", return_value=[]),
        mock.patch("coinjoin_pipeline.cli.execute") as execute,
    ):
        argv = ["--runs-root", str(tmp_path), "run", experiment(tmp_path), "--run-id", "custom-images"]
        assert main([*argv, "--local-build", "--emulator-image", "emulator:custom"]) == 0
        images = execute.call_args.args[0].images
    assert images.emulator == "emulator:custom"
    assert images.blocksci == "blocksci:env"
    assert images.coinjoin_analysis == "coinjoin-analysis:local"


def test_local_build_rejects_invalid_image_overrides(tmp_path: Path) -> None:
    with mock.patch("coinjoin_pipeline.cli.doctor_check", return_value=[]):
        argv = ["run", experiment(tmp_path), "--local-build", "--emulator-image", "not an image", "--dry-run"]
        assert main(argv) == 2
