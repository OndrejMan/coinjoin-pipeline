import fcntl
import json
import os
import re
import shlex
from pathlib import Path
from unittest import mock

import pytest

from coinjoin_pipeline import cli
from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import PipelineConfiguration, set_mapping_path
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.doctor import (
    Capability,
    required_capabilities,
)
from coinjoin_pipeline.images import resolve_images
from coinjoin_pipeline.manifest import redact
from coinjoin_pipeline.runs import adopt_recorded_launches, run_id_for, store_host_manifest
from coinjoin_pipeline.run_ids import validate_run_id
from s3_settings import S3_SETTINGS


pytestmark = pytest.mark.usefixtures("public_registry")


def run_argv(tmp_path, values, *overrides):
    """`cjp run FILE.yaml OVERRIDES` for an experiment given as YAML paths."""
    data = {}
    if values.get("action") in {"full-run", "emulate", "pbs-from-s3"}:
        values = {**S3_SETTINGS, **values}
    for path, value in values.items():
        set_mapping_path(data, path, value)
    target = tmp_path / "experiment.yaml"
    target.write_text(json.dumps(data), encoding="utf-8")
    return ["run", str(target), *overrides]


def test_executes_typed_configuration_in_process(tmp_path):
    observed = []

    def execute(context):
        observed.append(context)
        assert context.config.experiment.run_id == "run-a"
        assert context.config.experiment.engine == "joinmarket"
        assert context.config.experiment.coinjoin_type == "joinmarket"

    argv = run_argv(
        tmp_path,
        {"action": "full-run", "engine": "joinmarket", "scenario": "scenarios/defaultJoinMarket.json"},
        "--runs-root",
        str(tmp_path),
        "--run-id",
        "run-a",
    )
    with (
        mock.patch.object(cli.shutil, "which", return_value=None),
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute", side_effect=execute),
    ):
        assert cli.main(argv) == 0
    data = json.loads((tmp_path / "run-a/research_manifest.json").read_text())
    assert data["mode"] == "emulator"
    assert data["run_id"] == "run-a"
    assert data["host_launcher"]["status"] == "completed"
    assert data["host_launcher"]["configuration"]["engine"] == "joinmarket"
    assert len(observed) == 1
    replay = data["host_launcher"]["user_command"]
    arguments = shlex.split(replay)
    assert arguments == [str(cli.PROJECT_ROOT / "runIt.sh"), *argv]


def test_failed_execution_finishes_manifest(tmp_path):
    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute", side_effect=RuntimeError("failed stage")),
    ):
        values = {"action": "emulate", "scenario": "scenarios/overactive-local.json"}
        assert cli.main(run_argv(tmp_path, values, "--runs-root", str(tmp_path), "--run-id", "failed-run")) == 5
    manifest = json.loads((tmp_path / "failed-run/research_manifest.json").read_text())
    assert manifest["host_launcher"]["status"] == "failed"
    assert manifest["host_launcher"]["exit_code"] == 5


@pytest.mark.parametrize("fails", [False, True])
def test_manifest_records_effective_environment_without_secrets(tmp_path, fails):
    inherited = {
        "COINJOIN_BTC_NODE_IMAGE": "btc-node:review",
        "COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT": "173",
        "KUBERNETES_IMAGE_PULL_POLICY": "IfNotPresent",
        "BLOCKSCI_IMAGE": "blocksci:inherited",
        "COINJOIN_API_TOKEN": "private-token",
        "PBS_PASSWORD": "private-password",
        "KUBERNETES_CLIENT_SECRET": "private-secret",
        "MAPPINGS_ACCESS_KEY_ID": "private-access-key",
        "SAKE_PRIVATE_KEY": "private-key",
        "COINJOIN_REGISTRY_CREDENTIALS": "private-credentials",
        "UNRELATED_REVIEW_SETTING": "unrelated-value",
    }
    target = tmp_path / "run-a/research_manifest.json"
    observed = []

    def execute(_context):
        prepared = json.loads(target.read_text())["host_launcher"]
        assert prepared["status"] == "prepared"
        environment = prepared["environment"]
        assert prepared["effective_images"]["blocksci"] == "blocksci:explicit"
        assert environment["COINJOIN_BTC_NODE_IMAGE"] == os.environ["COINJOIN_BTC_NODE_IMAGE"]
        assert environment["COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT"] == "173"
        assert environment["KUBERNETES_IMAGE_PULL_POLICY"] == "IfNotPresent"
        assert environment["BLOCKSCI_IMAGE"] == os.environ["BLOCKSCI_IMAGE"] == "blocksci:inherited"
        observed.append(environment)
        if fails:
            raise RuntimeError("failed stage")

    with (
        mock.patch.dict(os.environ, inherited, clear=True),
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute", side_effect=execute),
    ):
        code = cli.main(
            run_argv(
                tmp_path,
                {"action": "emulate", "scenario": "scenarios/overactive-local.json"},
                "--runs-root",
                str(tmp_path),
                "--run-id",
                "run-a",
                "--blocksci-image",
                "blocksci:explicit",
            )
        )
        assert code == (5 if fails else 0)
        assert dict(os.environ) == inherited
    text = target.read_text()
    finished = json.loads(text)["host_launcher"]
    assert finished["environment"] == observed[0]
    assert finished["status"] == ("failed" if fails else "completed")
    for key, value in inherited.items():
        if value.startswith("private-") or key == "UNRELATED_REVIEW_SETTING":
            assert key not in finished["environment"]
            assert value not in text


def test_dry_run_does_not_overwrite_manifest_or_preflight_runtime(tmp_path):
    run = tmp_path / "run-a"
    run.mkdir()
    manifest = run / "research_manifest.json"
    manifest.write_text('{"evidence": true}')
    with (
        mock.patch.object(cli, "doctor_check") as doctor,
        mock.patch.object(cli, "execute") as execute,
    ):
        assert (
            cli.main(
                run_argv(
                    tmp_path,
                    {"action": "full-run", "scenario": "scenarios/overactive-local.json"},
                    "--runs-root",
                    str(tmp_path),
                    "--run-id",
                    "run-a",
                    "--dry-run",
                )
            )
            == 0
        )
    doctor.assert_not_called()
    assert execute.call_args.args[0].config.launch.dry_run
    assert manifest.read_text() == '{"evidence": true}'
    assert not (tmp_path / ".notebooks").exists()


S3_FULL_RUN = {
    "action": "full-run",
    "scenario": "scenarios/overactive-local.json",
    "engine": "wasabi",
    "artifacts.secret_name": "coinjoin-s3",
    "artifacts.uri": "s3://bucket/runs",
    "artifacts.endpoint_url": "https://s3.example",
    "artifacts.credentials_file": "/tmp/credentials",
    "artifacts.profile": "test",
    "run_id": "run-a",
}
ORIGINAL_LAUNCH = {"host_launcher": {"status": "completed", "evidence": "original"}}


def recorded_run(root: Path) -> Path:
    manifest = root / "run-a/research_manifest.json"
    manifest.parent.mkdir()
    manifest.write_text(json.dumps(ORIGINAL_LAUNCH))
    return manifest


def test_resume_keeps_the_original_launch_record(tmp_path):
    manifest = recorded_run(tmp_path)
    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch("coinjoin_pipeline.execution.conductor.prepare_resume", side_effect=lambda context: context),
        mock.patch.object(cli, "execute") as execute,
    ):
        assert cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path), "--resume-run")) == 0
    execute.assert_called_once()
    data = json.loads(manifest.read_text())
    assert data["earlier_host_launchers"] == [ORIGINAL_LAUNCH["host_launcher"]]
    assert data["host_launcher"]["status"] == "completed"
    assert data["host_launcher"]["configuration"]["resume_run"] is True


def test_new_run_refuses_a_run_id_that_records_a_launch(tmp_path, capsys):
    manifest = recorded_run(tmp_path)
    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute") as execute,
    ):
        assert cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path))) == 2
    execute.assert_not_called()
    assert json.loads(manifest.read_text()) == ORIGINAL_LAUNCH
    assert "--resume-run" in capsys.readouterr().err


def test_command_on_a_locked_run_leaves_its_record_alone(tmp_path):
    manifest = recorded_run(tmp_path)
    with (
        (tmp_path / "run-a/.pipeline.lock").open("a") as running,
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute") as execute,
    ):
        # The process that still drives the run holds its lock.
        fcntl.flock(running.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path), "--resume-run")) == 5
    execute.assert_not_called()
    assert json.loads(manifest.read_text()) == ORIGINAL_LAUNCH


def test_s3_run_uploads_its_record_when_staged_and_when_finished(tmp_path):
    from coinjoin_pipeline.execution import run_manifest

    statuses = []

    def upload(_access, source, uri, **_options):
        statuses.append((uri, json.loads(source.read_text())["host_launcher"]["status"]))

    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(
            cli, "execute", side_effect=lambda context: context.publication.publish(context.config)
        ),
        mock.patch.object(run_manifest, "upload_s3_file", side_effect=upload),
    ):
        assert cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path))) == 0
    uri = "s3://bucket/runs/run-a/research_manifest.json"
    assert statuses == [(uri, "prepared"), (uri, "completed")]


def test_the_job_driving_a_run_records_the_runs_outcome_instead_of_its_own_record(tmp_path):
    from coinjoin_pipeline.execution import run_manifest

    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(cli, "execute", side_effect=RuntimeError("the emulation failed")),
        mock.patch.object(cli, "record_run_outcome") as outcome,
        mock.patch.object(run_manifest.ManifestPublication, "republish") as republish,
    ):
        code = cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path), "--drive"))
    assert code == cli.EXIT_FAILURE
    assert outcome.call_args.args[1] == cli.EXIT_FAILURE and outcome.call_args.args[0].run_id == "run-a"
    republish.assert_not_called()


def test_adopted_launches_precede_the_ones_the_run_directory_holds(tmp_path):
    target = tmp_path / "run-a/research_manifest.json"
    store_host_manifest(target, {"launch_id": "third"})
    store_host_manifest(target, {"launch_id": "fourth"})
    recorded = {"host_launcher": {"launch_id": "second"}, "earlier_host_launchers": [{"launch_id": "first"}]}
    adopt_recorded_launches(target, recorded)
    adopt_recorded_launches(target, recorded)
    data = json.loads(target.read_text())
    assert [item["launch_id"] for item in data["earlier_host_launchers"]] == ["first", "second", "third"]
    assert data["host_launcher"] == {"launch_id": "fourth"}


def test_an_invocation_updates_its_own_record_after_another_took_over(tmp_path):
    target = tmp_path / "run-a/research_manifest.json"
    store_host_manifest(target, {"launch_id": "first", "status": "prepared"})
    store_host_manifest(target, {"launch_id": "second", "status": "prepared"})
    store_host_manifest(target, {"launch_id": "first", "status": "completed"})
    data = json.loads(target.read_text())
    assert data["host_launcher"] == {"launch_id": "second", "status": "prepared"}
    assert data["earlier_host_launchers"] == [{"launch_id": "first", "status": "completed"}]


@pytest.mark.parametrize(
    "action,module",
    [
        ("watch", "watch"),
        ("download-report", "download_report"),
        ("clean-s3", "clean_s3"),
    ],
)
def test_utility_routes_without_container_preflight(action, module, tmp_path):
    with (
        mock.patch(f"coinjoin_pipeline.{module}.main", return_value=0) as handler,
        mock.patch.object(cli, "doctor_check") as doctor,
    ):
        assert cli.main(["--runs-root", str(tmp_path), action, "--run-id", "run-a"]) == 0
    doctor.assert_not_called()
    assert handler.call_args.args[0] == ["--run-id", "run-a"]
    assert handler.call_args.kwargs["runs_root"] == tmp_path


@pytest.mark.parametrize(
    "action", ["analyze", "export", "coinjoin-analysis", "mappings", "initialize", "clean", "external-analyze"]
)
def test_removed_local_actions_are_refused(action, tmp_path):
    with mock.patch.object(cli, "execute") as execute:
        assert cli.main(run_argv(tmp_path, {"action": action}, "--dry-run")) == 2
    execute.assert_not_called()


@pytest.mark.parametrize(
    "values,overrides",
    [
        ({"action": "full-run"}, ("--test-values", "--dry-run")),
        ({"action": "full-run"}, ("--engine", "joinmarket", "--dry-run")),
        ({"action": "full-run", "min_input_count": 0}, ("--dry-run",)),
        ({"action": "full-run", "test_values": True}, ("--dry-run",)),
    ],
)
def test_invalid_input_never_executes(values, overrides, tmp_path):
    with mock.patch.object(cli, "execute") as execute:
        assert cli.main(run_argv(tmp_path, values, *overrides)) == 2
    execute.assert_not_called()


@pytest.mark.parametrize("argv", [["builder"], ["full-run", "--dry-run"]])
def test_an_unknown_command_never_executes(argv):
    with mock.patch.object(cli, "execute") as execute:
        assert cli.main(argv) == 2
    execute.assert_not_called()


def test_images_resolve_once_before_pbs_rendering():
    config = PipelineConfiguration.from_paths(
        {
            **S3_SETTINGS,
            "action": "full-run",
            "stages.analysis": True,
            "stages.blocksci": True,
            "images.version": "stable",
            "images.blocksci": "registry/blocksci:chosen",
        }
    )
    context = RunContext.prepare(config)
    assert context.config.experiment.images.blocksci == "registry/blocksci:chosen"
    assert context.config.experiment.images.coinjoin_analysis.endswith(":stable")


def test_an_analyzer_image_takes_a_singularity_reference_and_the_emulator_does_not():
    settings = {**S3_SETTINGS, "action": "full-run", "stages.blocksci": True}
    context = RunContext.prepare(
        PipelineConfiguration.from_paths({**settings, "images.blocksci": "docker-archive:/storage/blocksci.tar"})
    )
    assert context.config.experiment.images.blocksci == "docker-archive:/storage/blocksci.tar"
    # The emulator runs on Kubernetes, which pulls only from a registry.
    with pytest.raises(ValueError, match="invalid container image reference"):
        RunContext.prepare(
            PipelineConfiguration.from_paths({**settings, "images.emulator": "docker-archive:/storage/emulator.tar"})
        )


def test_capabilities_follow_the_action():
    full_run = required_capabilities(PipelineConfiguration.from_paths({"action": "full-run"}))
    assert {Capability.QSUB, Capability.KUBECTL, Capability.S5CMD_FRONTEND} <= full_run
    reanalysis = required_capabilities(PipelineConfiguration.from_paths({"action": "pbs-from-s3"}))
    assert Capability.KUBECTL not in reanalysis
    assert {Capability.QSUB, Capability.QSTAT, Capability.QDEL, Capability.S5CMD_FRONTEND} <= reanalysis
    assert required_capabilities(PipelineConfiguration.from_paths({"action": "full-run", "dry_run": True})) == set()


def test_s3_capabilities_need_no_local_container():
    config = load_configuration(["run", str(Path(__file__).parents[2] / "examples/wasabi-s3-no-mappings.yaml")])
    assert {
        Capability.QSUB,
        Capability.QSTAT,
        Capability.QDEL,
        Capability.KUBECTL,
        Capability.S5CMD_FRONTEND,
    } <= required_capabilities(config)


def test_the_job_driving_a_run_needs_kubectl_on_its_node():
    """From the node or a module it loaded (pbs.conductor.modules); nothing downloads one."""
    example = str(Path(__file__).parents[2] / "examples/wasabi-s3-no-mappings.yaml")
    drive = required_capabilities(load_configuration(["run", example, "--drive"]))
    assert Capability.KUBECTL in drive
    assert {Capability.QSUB, Capability.QSTAT, Capability.QDEL, Capability.S5CMD_FRONTEND} <= drive


def test_images_reject_invalid_overrides():
    with pytest.raises(ValueError):
        resolve_images("bad tag", {})
    with pytest.raises(ValueError):
        resolve_images(None, {"blocksci": "bad image"})


def test_manifest_redacts_secrets():
    assert (
        redact({"configuration": {"artifacts": {"credentials_file": "/private/credentials"}}})["configuration"][
            "artifacts"
        ]["credentials_file"]
        == "<redacted>"
    )


def test_run_id_is_safe_and_bounded(tmp_path):
    scenario = tmp_path / "scenario.json"
    scenario.write_text(json.dumps({"name": "Příliš žluťoučký " * 20}))
    value = run_id_for(PipelineConfiguration.from_paths({"action": "emulate", "scenario": str(scenario)}).experiment)
    assert validate_run_id(value) == value
    assert len(value) <= 63
    # Seconds keep two launches within one minute apart.
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}_.+", value)


def test_yaml_keys_have_one_spelling() -> None:
    from coinjoin_pipeline.configuration import ConfigurationError

    config = PipelineConfiguration.from_paths(
        {"action": "pbs-from-s3", "stages.analysis": True, "stages.blocksci": True, "stages.mappings": True}
    )

    assert (config.experiment.stages.analysis, config.experiment.stages.blocksci, config.experiment.stages.mappings) == (True, True, True)
    for removed in ({"stages": {"analysisPbs": True}}, {"analysis_pbs": True}, {"blocksci": {"blocksciScript": "x"}}):
        with pytest.raises(ConfigurationError):
            PipelineConfiguration.from_mapping(removed)


def test_kubeconfig_defaults_to_the_first_file_of_the_environment(tmp_path, monkeypatch) -> None:
    from coinjoin_pipeline.execution.kubernetes import resolve_kubeconfig

    monkeypatch.setenv("KUBECONFIG", f"{tmp_path / 'first'}:{tmp_path / 'second'}")
    assert resolve_kubeconfig(None) == tmp_path / "first"
    assert resolve_kubeconfig(str(tmp_path / "explicit")) == tmp_path / "explicit"
    monkeypatch.delenv("KUBECONFIG")
    assert resolve_kubeconfig(None).parts[-2:] == (".kube", "config")


def test_a_failed_run_exits_with_the_failure_code_not_the_usage_code(capsys) -> None:
    from coinjoin_pipeline.console import EXIT_FAILURE
    from coinjoin_pipeline.console import exit_with_error

    with pytest.raises(SystemExit) as failure:
        exit_with_error(RuntimeError("the run failed"))

    assert failure.value.code == EXIT_FAILURE
    assert "[ERROR] the run failed" in capsys.readouterr().err


def test_image_registry_moves_every_default_image_but_not_explicit_ones(monkeypatch):
    monkeypatch.delenv("COINJOIN_IMAGE_REGISTRY", raising=False)
    config = PipelineConfiguration.from_paths(
        {
            **S3_SETTINGS,
            "action": "full-run",
            "stages.analysis": True,
            "images.registry": "ghcr.io/someone/",
            "images.blocksci": "registry/blocksci:chosen",
        }
    )
    context = RunContext.prepare(config)
    assert context.config.experiment.images.emulator == "ghcr.io/someone/emulator-manager:latest"
    assert context.config.experiment.images.coinjoin_analysis == "ghcr.io/someone/coinjoin-analysis:latest"
    assert context.config.experiment.images.blocksci == "registry/blocksci:chosen"


def test_image_registry_falls_back_to_the_environment_then_the_project(monkeypatch):
    monkeypatch.setenv("COINJOIN_IMAGE_REGISTRY", "registry.example:5000/lab")
    assert resolve_images(None, {}).sake == "registry.example:5000/lab/coinjoin-mappings-sake:latest"
    monkeypatch.delenv("COINJOIN_IMAGE_REGISTRY")
    assert resolve_images(None, {}).sake == "ghcr.io/ondrejman/coinjoin-mappings-sake:latest"
    with pytest.raises(ValueError):
        resolve_images(None, {}, registry="Bad Registry")

def test_manifest_ownership_is_local_and_locks_cover_both_writes(tmp_path, monkeypatch):
    from coinjoin_pipeline.execution import run_manifest

    sent = []
    original = cli.store_host_manifest

    def store(path, manifest):
        with (path.parent / ".pipeline.lock").open("a") as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        original(path, manifest)

    def upload(_access, source, _uri, **_kw):
        with (source.parent / ".pipeline.lock").open("a") as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sent.append((source.parent.name, json.loads(source.read_text())["host_launcher"]["status"]))

    def launch(context):
        context.publication.publish(context.config)
        if context.config.experiment.action == "full-run":
            context.publication.hand_over()

    monkeypatch.setattr(cli, "store_host_manifest", store)
    monkeypatch.setattr(cli, "execute", launch)
    monkeypatch.setattr(cli, "doctor_check", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(run_manifest, "upload_s3_file", upload)
    for action, name, status in (("full-run", "first", "handed-over"), ("emulate", "second", "completed")):
        settings = {**S3_FULL_RUN, "action": action, "run_id": name}
        assert cli.main(run_argv(tmp_path, settings, "--runs-root", str(tmp_path))) == 0
        record = json.loads((tmp_path / name / "research_manifest.json").read_text())
        assert record["host_launcher"]["status"] == status
        with (tmp_path / name / ".pipeline.lock").open("a") as other:
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert sent == [("first", "prepared"), ("second", "prepared"), ("second", "completed")]


def test_lock_released_even_if_final_record_write_fails(tmp_path, monkeypatch):
    original = cli.store_host_manifest

    def store(path, manifest):
        if manifest["status"] != "prepared":
            raise OSError("no space")
        original(path, manifest)

    monkeypatch.setattr(cli, "store_host_manifest", store)
    monkeypatch.setattr(cli, "execute", lambda _: None)
    monkeypatch.setattr(cli, "doctor_check", lambda *_args, **_kw: [])
    assert cli.main(run_argv(tmp_path, S3_FULL_RUN, "--runs-root", str(tmp_path))) != 0
    with (tmp_path / "run-a/.pipeline.lock").open("a") as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
