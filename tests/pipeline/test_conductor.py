"""The conductor: the PBS job that drives an S3 full-run, its bundle and the command that submits it."""

import json
import shutil
import os
import signal
import subprocess
import tarfile
import textwrap
import time
from pathlib import Path
from unittest import mock

import pytest
from test_s3_temporary_secret import emulation_args

from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.console import EXIT_FAILURE, EXIT_RETRYABLE
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution import orchestrator
from coinjoin_pipeline.execution import conductor, quota_admission
from coinjoin_pipeline.execution.run_manifest import ManifestPublication
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.markers import RunFailedError, RunSetupError
from coinjoin_pipeline.manifest import pipeline_source
from coinjoin_pipeline.option_rules import cross_option_errors
from coinjoin_pipeline.runs import store_host_manifest
from coinjoin_pipeline.storage.s3 import ArtifactTransportError, S3Target

PREFIX = "s3://bucket/runs/run-1"
SOURCE = {"origin": "checkout", "commit": "c5292fc", "dirty": True}
FULL_RUN = {
    "action": "full-run",
    "stages.analysis": True,
    "stages.blocksci": True,
    "emulation_retries": 2,
}


def full_run(tmp_path: Path, overrides=None) -> PipelineConfiguration:
    """A full-run as the orchestrator gets it: defaults resolved and every image named."""
    config = emulation_args(tmp_path, {**FULL_RUN, "runs_root": str(tmp_path / "runs"), **(overrides or {})})
    return RunContext.prepare(config).config


def script(tmp_path: Path, **overrides) -> str:
    values = {
        "target": S3Target.from_args(full_run(tmp_path).experiment),
        "queue": "oven",
        "mem": "150mb",
        "walltime": "10:00:00",
        "retries": 0,
        "source": SOURCE,
        "launch_id": "0a1b2c",
    }
    return conductor.render_conductor_script(**{**values, **overrides})


def test_the_bundled_experiment_carries_what_the_file_set_and_what_the_launcher_resolved(tmp_path: Path) -> None:
    args = full_run(tmp_path, {"detach": True, "pbs.conductor.queue": "oven"})

    experiment = conductor.conductor_configuration(args.experiment)

    # The conductor reads the bundle's scenario and gets its own launch settings.
    assert experiment["scenario"] == "scenario.json"
    assert not {"detach", "dry_run", "resume_run", "drive", "runs_root"} & set(experiment)
    assert experiment["run_id"] == "run-1"
    assert experiment["emulation_retries"] == 2
    assert experiment["pbs"]["conductor"] == {"queue": "oven"}
    # Resolved here, so the node's environment cannot name other images.
    assert experiment["images"]["emulator"] == args.experiment.images.emulator
    assert experiment["images"]["unified_report"] == args.experiment.images.unified_report
    assert experiment["images"]["blocksci"] == args.experiment.images.blocksci
    # What the bundle holds decodes to the same run as the launcher's configuration.
    decoded = RunContext.prepare(PipelineConfiguration.from_mapping(experiment)).config
    assert decoded.experiment.images == args.experiment.images
    assert decoded.experiment.stages == args.experiment.stages
    assert decoded.experiment.kubernetes.namespace == "shared-ns"


def test_the_bundle_is_a_checkout_the_conductor_can_run_from(tmp_path: Path) -> None:
    bundle = conductor.write_bundle(full_run(tmp_path).experiment, SOURCE, tmp_path, walltime="48:00:00")

    with tarfile.open(bundle) as archive:
        names = set(archive.getnames())
        experiment = json.load(archive.extractfile("experiment.yaml"))
        assert archive.extractfile("scenario.json").read() == b'{"name": "fin"}'
        assert json.load(archive.extractfile("source.json")) == SOURCE
    # paths.py derives the exporters and the package data from this layout.
    assert {
        "src/coinjoin_pipeline/cli.py",
        "src/coinjoin_pipeline/execution/resume.py",
        "src/coinjoin_pipeline/execution/quota_admission.py",
        "src/coinjoin_pipeline/execution/emulation_quota.py",
        "src/coinjoin_pipeline/execution/emulator_resources.json",
        "src/coinjoin_pipeline/execution/pbs/templates/conductor.sh",
        "pipeline/exporters/worker.py",
    } <= names
    assert not [name for name in names if "__pycache__" in name or name.endswith((".pyc", ".egg-info"))]
    assert experiment["scenario"] == "scenario.json"


def test_a_run_whose_scenario_file_is_missing_is_refused(tmp_path: Path) -> None:
    args = full_run(tmp_path, {"scenario": str(tmp_path / "missing.json")})
    with pytest.raises(RuntimeError, match="Scenario file not found"):
        conductor.bundled_scenario(args.experiment)


def test_the_walltime_covers_every_emulation_attempt_and_every_stage(tmp_path: Path) -> None:
    args = full_run(tmp_path, {"emulation_timeout": 3600, "pbs.walltime": "02:00:00"})
    plan = conductor.full_run_plan_from_args(args.experiment)
    stages = len(plan.scheduled())
    assert stages >= 3

    # Three attempts of one hour plus the 30 min a Job may take to start; each stage two hours
    # plus its one-hour queue margin; one shared block of quota waits and half an hour of overhead.
    expected = 3 * (3600 + 1800) + stages * (2 * 3600 + 3600) + 10 * 330 + 1800
    assert (
        conductor.conductor_walltime(args.experiment, plan) == f"{expected // 3600:02d}:{expected % 3600 // 60:02d}:00"
    )

    week = full_run(tmp_path, {"emulation_timeout": 30 * 24 * 3600})
    assert conductor.conductor_walltime(week.experiment, plan) == "720:00:00"


def test_emulation_only_walltime_allows_all_ten_longest_quota_waits(tmp_path, monkeypatch):
    args = full_run(tmp_path, {
        "stages.analysis": False, "stages.blocksci": False, "stages.dumplings": False,
        "emulation_timeout": 21600, "emulation_retries": 0,
    }).experiment
    plan = conductor.full_run_plan_from_args(args)
    assert not plan.scheduled()
    walltime = conductor.conductor_walltime(args, plan)
    assert walltime == "07:55:00"
    monkeypatch.setenv("COINJOIN_CONDUCTOR_DEADLINE", str(conductor.walltime_to_seconds(walltime)))
    gate = quota_admission.QuotaBudget()
    with (
        mock.patch.object(quota_admission, "time") as clock,
        mock.patch("coinjoin_pipeline.node.polling.random.randint", side_effect=lambda _low, high: high),
    ):
        clock.time.return_value = 20
        for _ in range(10):
            gate.wait(args, 1, "busy")
            clock.sleep.assert_called_with(330)
            clock.time.return_value += 330
        gate.check_time(args)
        with pytest.raises(RunFailedError, match="exhausted 10"):
            gate.wait(args, 1, "busy")


def test_the_conductor_asks_for_little_memory_on_the_shared_node(tmp_path: Path) -> None:
    # The oven node is shared and has 8 GB; there 250 MB jobs were killed at up to 400 MB.
    assert full_run(tmp_path).experiment.pbs.conductor.mem == "500mb"
    assert "#PBS -l select=1:ncpus=1:mem=150mb\n" in script(tmp_path, mem="150mb")


def test_the_script_names_the_queue_the_run_and_the_launchers_source(tmp_path: Path) -> None:
    text = script(tmp_path)

    assert "#PBS -q oven\n" in text
    assert "#PBS -l select=1:ncpus=1:mem=150mb\n" in text
    assert "#PBS -l walltime=10:00:00\n" in text
    # The submit host is a container the node cannot reach; see pbs/scripts.directives.
    assert "#PBS -o localhost:/dev/null\n" in text
    assert f"CONDUCTOR_PREFIX={PREFIX}/.pipeline/conductor\n" in text
    assert "export COINJOIN_PIPELINE_SOURCE='" + json.dumps(SOURCE, sort_keys=True) + "'\n" in text
    assert "export COINJOIN_LAUNCH_ID=0a1b2c\n" in text
    assert "DRIVE_RETRIES=0\n" in text
    assert 'sleep "$((300 + RANDOM % 61 - 30))" &' in text
    assert "run experiment.yaml --drive" in text
    assert subprocess.run(["bash", "-n"], input=text, text=True, check=False).returncode == 0
    assert "#PBS -q" not in script(tmp_path, queue=None)


@pytest.mark.parametrize(
    "overrides",
    [{"queue": "oven; rm -rf ~"}, {"mem": "lots"}, {"walltime": "soon"}, {"retries": -1}],
)
def test_the_script_refuses_values_that_would_leave_their_directive(tmp_path: Path, overrides) -> None:
    with pytest.raises(PBSError):
        script(tmp_path, **overrides)


def test_the_launchers_source_record_survives_into_a_tree_without_git(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("coinjoin_pipeline.manifest.PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("COINJOIN_PIPELINE_SOURCE", json.dumps(SOURCE))
    assert pipeline_source() == SOURCE


class Launch:
    """launch_full_run with S3, PBS and the registry replaced; records what it did in order."""

    def __init__(self, *, bundle=True, staged=True, live=None, saved=None):
        self.saved = saved
        self.events: list[str] = []
        self.uploads: dict[str, str] = {}
        self.script = ""
        self.bundle, self.staged, self.live = bundle, staged, live

    def run(self, args):
        def upload(_access, source, uri):
            self.events.append(f"upload {uri.removeprefix(PREFIX)}")
            self.uploads[uri] = Path(source).name

        def submit(text):
            self.events.append("qsub")
            self.script = text
            return "77.pbs-m1.metacentrum.cz"

        def record(_access, _prefix, stage, path):
            self.events.append(f"record {stage} {Path(path).read_text().strip()}")

        def download(_access, command, uri, path):
            assert command == "cp" and uri == f"{PREFIX}/.pipeline/conductor/bundle.tar.gz"
            if self.saved is not None:
                shutil.copyfile(self.saved, path)
            else:
                conductor.write_bundle(args.experiment, SOURCE, Path(path).parent, walltime="48:00:00")
            return subprocess.CompletedProcess([], 0, "", "")

        if not args.launch.dry_run:
            # The record the CLI writes before it executes the command.
            store_host_manifest(args.launch.runs_path / "run-1" / "research_manifest.json", {"launch_id": "launch-1"})

        with (
            mock.patch.object(conductor, "pin_emulation_images", side_effect=lambda value: value) as pin,
            mock.patch.object(conductor, "pipeline_source", return_value=SOURCE),
            mock.patch.object(conductor, "require_qsub"),
            mock.patch.object(conductor, "s3_access_preflight"),
            mock.patch.object(conductor, "stage_kubernetes_run", side_effect=lambda *_: self.events.append("stage")),
            mock.patch.object(
                conductor,
                "staged_exporters_state",
                side_effect=lambda *_: ("complete" if self.staged else "missing", []),
            ),
            mock.patch.object(conductor, "s3_object_exists", side_effect=lambda *_: self.bundle),
            mock.patch.object(conductor, "live_conductor", side_effect=lambda *_: self.live),
            mock.patch.object(conductor, "upload_s3_file", upload),
            mock.patch.object(conductor, "run_s5cmd", download),
            mock.patch.object(
                conductor, "clear_s3_stage_markers", side_effect=lambda *_: self.events.append("clear markers")
            ),
            mock.patch.object(conductor, "submit_pbs", submit),
            mock.patch.object(conductor, "upload_s3_job_id", record),
            mock.patch.object(
                conductor, "follow_conductor", side_effect=lambda *_: self.events.append("follow")
            ) as follow,
            mock.patch.object(conductor, "print_full_run_plan") as plan,
            mock.patch.object(
                ManifestPublication, "publish", side_effect=lambda *_, **__: self.events.append("publish record")
            ),
            mock.patch.object(
                ManifestPublication, "hand_over", side_effect=lambda: self.events.append("hand over record")
            ),
        ):
            self.pin, self.follow, self.plan = pin, follow, plan
            context = RunContext.prepare(args)
            if args.launch.resume_run and not args.launch.dry_run:
                context = conductor.prepare_resume(context)
            self.context = context
            conductor.launch_full_run(context)
        return self


def test_a_new_run_is_staged_bundled_and_handed_to_the_conductor(tmp_path: Path) -> None:
    args = full_run(
        tmp_path,
        {
            "pbs.conductor.queue": "oven",
            "pbs.conductor.modules": ["kubectl/1.22.2"],
        },
    )

    launch = Launch(bundle=False).run(args)

    # The stale markers go before the job that writes the new ones exists; the record follows the qsub.
    assert launch.events == [
        "stage",
        "upload /.pipeline/conductor/bundle.tar.gz",
        "clear markers",
        "qsub",
        # The job now owns the launch record in S3: this command's own end must not replace its outcome.
        "hand over record",
        "record conductor 77.pbs-m1.metacentrum.cz",
        "follow",
    ]
    launch.pin.assert_called_once()
    assert "#PBS -q oven\n" in launch.script
    assert "#PBS -l select=1:ncpus=1:mem=500mb\n" in launch.script
    assert "export COINJOIN_LAUNCH_ID=launch-1\n" in launch.script
    assert "CONDUCTOR_MODULES=kubectl/1.22.2\n" in launch.script
    assert (tmp_path / "runs" / "run-1" / ".pbs" / "conductor.jobid").read_text() == "77.pbs-m1.metacentrum.cz\n"
    assert launch.follow.call_args.args[2] == "77.pbs-m1.metacentrum.cz"


def test_a_run_id_already_handed_to_a_conductor_is_refused_before_the_prefix_is_touched(tmp_path: Path) -> None:
    """Before its emulation Job exists, the namespace cannot tell that the run ID is taken."""
    launch = Launch(bundle=True)
    with pytest.raises(RuntimeError, match="already handed to a conductor job"):
        launch.run(full_run(tmp_path))
    assert launch.events == []


def test_a_launch_the_bundle_cannot_carry_is_refused_before_the_prefix_is_touched(tmp_path: Path) -> None:
    launch = Launch(bundle=False)
    with (
        mock.patch.object(conductor, "bundled_scenario", side_effect=RuntimeError("Scenario file not found")),
        pytest.raises(RuntimeError, match="Scenario file not found"),
    ):
        launch.run(full_run(tmp_path))
    assert launch.events == []


def test_detach_returns_once_the_conductor_is_recorded(tmp_path: Path, capsys) -> None:
    launch = Launch(bundle=False).run(full_run(tmp_path, {"detach": True}))

    assert launch.events[-2:] == ["hand over record", "record conductor 77.pbs-m1.metacentrum.cz"]
    launch.follow.assert_not_called()
    assert "Detached; PBS job 77.pbs-m1.metacentrum.cz drives run run-1" in capsys.readouterr().out


def test_resume_submits_a_new_conductor_over_the_bundle_the_run_has(tmp_path: Path) -> None:
    """The continued run keeps its code, images and settings: nothing is staged, pinned or bundled again."""
    launch = Launch().run(full_run(tmp_path, {"resume_run": True, "detach": True}))

    # The resume is a launch of its own in the record, published before its job can write an outcome.
    assert launch.events == [
        "publish record",
        "clear markers",
        "qsub",
        "hand over record",
        "record conductor 77.pbs-m1.metacentrum.cz",
    ]
    launch.pin.assert_not_called()


def test_resume_uses_the_bundled_experiment_and_only_the_current_launch_options(tmp_path: Path):
    original = full_run(tmp_path, {"pbs.blocksci.walltime": "48:00:00", "pbs.conductor.queue": "original"})
    saved_source = {"origin": "checkout", "commit": "frozen", "dirty": False}
    plan = conductor.full_run_plan_from_args(original.experiment)
    expected = conductor.conductor_walltime(original.experiment, plan)
    bundle = conductor.write_bundle(original.experiment, saved_source, tmp_path, walltime=expected)
    request = full_run(
        tmp_path,
        {
            "resume_run": True,
            "detach": True,
            "pbs.blocksci.walltime": "02:00:00",
            "pbs.conductor.queue": "changed",
            "emulation_retries": 0,
            "stages.analysis": False,
        },
    )
    launch = Launch(saved=bundle).run(request)
    assert f"#PBS -l walltime={expected}\n" in launch.script
    assert "#PBS -q original\n" in launch.script
    assert "DRIVE_RETRIES=2\n" in launch.script
    assert "frozen" in launch.script
    assert launch.context.config.experiment.stages == original.experiment.stages
    assert launch.context.config.launch == request.launch
    launch.follow.assert_not_called()


def test_resume_refuses_a_foreign_bundle_before_publication(tmp_path: Path):
    stored = full_run(tmp_path, {"run_id": "other-run"})
    launch = Launch(saved=conductor.write_bundle(stored.experiment, SOURCE, tmp_path, walltime="48:00:00"))
    with pytest.raises(RuntimeError, match="does not describe this run"):
        launch.run(full_run(tmp_path, {"resume_run": True}))
    assert not launch.events


def test_resume_dry_run_does_not_invent_resources_from_the_local_yaml(tmp_path, capsys):
    launch = Launch(bundle=False).run(full_run(tmp_path, {"resume_run": True, "dry_run": True}))
    output = capsys.readouterr().out
    assert "bundle.tar.gz" in output and "#PBS" not in output
    assert not launch.events


@pytest.mark.parametrize(
    ("state", "message"),
    [
        ({"bundle": False}, "has no conductor bundle"),
        ({"staged": False}, "has no conductor bundle"),
        ({"live": "70.pbs-m1.metacentrum.cz"}, "still driven by PBS job 70.pbs-m1.metacentrum.cz"),
    ],
    ids=["no-bundle", "never-staged", "live-conductor"],
)
def test_resume_refuses_a_run_it_cannot_or_must_not_continue(tmp_path: Path, state, message) -> None:
    launch = Launch(**state)
    with pytest.raises(RuntimeError, match=message):
        launch.run(full_run(tmp_path, {"resume_run": True}))
    assert "qsub" not in launch.events


def test_a_dry_run_prints_the_plan_and_the_script_and_touches_nothing(tmp_path: Path, capsys) -> None:
    launch = Launch().run(full_run(tmp_path, {"dry_run": True}))

    assert launch.events == []
    launch.plan.assert_called_once()
    output = capsys.readouterr().out
    assert f"Would upload the conductor bundle to {PREFIX}/.pipeline/conductor/bundle.tar.gz" in output
    assert "[dry-run] PBS script for conductor:\n#!/bin/bash\n#PBS -N cjp_conductor" in output


@pytest.mark.parametrize(
    ("recorded", "state", "expected"),
    [
        (None, None, None),
        ("70.pbs", "R", "70.pbs"),
        ("70.pbs", "Q", "70.pbs"),
        ("70.pbs", "F", None),
        ("70.pbs", "MISSING", None),
    ],
)
def test_a_conductor_is_live_while_pbs_lists_it_unfinished(recorded, state, expected) -> None:
    with (
        mock.patch.object(conductor, "s3_text", return_value=None if recorded is None else f"{recorded}\n"),
        mock.patch.object(conductor, "qstat_job_state", return_value=state),
    ):
        assert conductor.live_conductor(mock.sentinel.access, PREFIX) == expected


def test_a_conductor_whose_state_pbs_cannot_tell_blocks_a_second_one() -> None:
    with (
        mock.patch.object(conductor, "s3_text", return_value="70.pbs\n"),
        mock.patch.object(conductor, "qstat_job_state", return_value=None),
        pytest.raises(RuntimeError, match="cannot confirm the state of the run's conductor job 70.pbs"),
    ):
        conductor.live_conductor(mock.sentinel.access, PREFIX)


def test_following_waits_for_the_conductors_marker_and_prints_its_log(capsys) -> None:
    with (
        mock.patch.object(conductor, "wait_for_s3_marker") as wait,
        mock.patch.object(conductor, "pbs_job_probe", return_value=mock.sentinel.probe),
        mock.patch.object(conductor, "read_s3_text", return_value="[full-run] Completed\n"),
    ):
        conductor.follow_conductor(mock.sentinel.access, PREFIX, "77.pbs", "10:00:00")

    assert wait.call_args.args[:3] == (
        "conductor",
        f"{PREFIX}/.pipeline/conductor/done",
        f"{PREFIX}/.pipeline/conductor/failed",
    )
    assert wait.call_args.kwargs == {"timeout_seconds": 36000, "probe": mock.sentinel.probe}
    assert "[full-run] Completed" in capsys.readouterr().out


def test_a_conductor_that_ends_without_a_marker_leaves_the_run_resumable(capsys) -> None:
    with (
        mock.patch.object(conductor, "wait_for_s3_marker", side_effect=ArtifactTransportError("job left PBS")),
        mock.patch.object(conductor, "pbs_job_probe"),
        mock.patch.object(conductor, "read_s3_text", side_effect=ArtifactTransportError("no log")),
        pytest.raises(ArtifactTransportError, match="job left PBS.*resumable with --resume-run"),
    ):
        conductor.follow_conductor(mock.sentinel.access, PREFIX, "77.pbs", "10:00:00")
    assert "uploaded no log" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("overrides", "called", "renews"),
    [({}, "launch", True), ({"detach": True}, "launch", False), ({"drive": True}, "drive", True)],
    ids=["follow", "detach", "drive"],
)
def test_the_orchestrator_launches_a_full_run_and_drives_only_inside_the_conductor(
    tmp_path: Path, overrides, called, renews
) -> None:
    args = full_run(tmp_path, overrides)
    with (
        mock.patch.object(orchestrator, "launch_full_run") as launch,
        mock.patch.object(orchestrator, "resume_full_run") as drive,
        mock.patch.object(orchestrator, "kerberos_ticket_renewal") as renewal,
    ):
        orchestrator.run_configuration(RunContext.prepare(args))

    assert (launch.call_count, drive.call_count) == ((1, 0) if called == "launch" else (0, 1))
    # One qsub needs no ticket that lasts for hours; following or driving does.
    assert renewal.call_count == int(renews)


@pytest.mark.parametrize(
    ("overrides", "error", "code"),
    [
        ({"drive": True}, RunFailedError("S3-compatible stage failed: blocksci"), EXIT_FAILURE),
        ({"drive": True}, ArtifactTransportError("s5cmd cat failed"), EXIT_RETRYABLE),
        ({"drive": True}, PBSError("qsub failed"), EXIT_RETRYABLE),
        ({"drive": True}, RuntimeError("cannot inspect Kubernetes Job"), EXIT_RETRYABLE),
        ({}, ArtifactTransportError("s5cmd cat failed"), EXIT_FAILURE),
        # The run's setup: another drive would only repeat it.
        ({"drive": True}, RunSetupError("Kubeconfig not found: /home/alice/.kube/config"), EXIT_FAILURE),
        (
            {"drive": True},
            RuntimeError(
                "cannot inspect Kubernetes Job cj-r1: error: You must be logged in to the server (Unauthorized)"
            ),
            EXIT_FAILURE,
        ),
        (
            {"drive": True},
            RuntimeError(
                'Error from server (Forbidden): jobs.batch is forbidden: User "alice" cannot create '
                'resource "jobs" in API group "batch" in the namespace "alice-ns"'
            ),
            EXIT_FAILURE,
        ),
        ({"drive": True}, PBSError("qsub failed (exit 160): qsub: Unknown queue"), EXIT_FAILURE),
        # A quota that is full for now passes, as does a server that does not answer.
        (
            {"drive": True},
            RuntimeError('pods "cj-r1" is forbidden: exceeded quota: q, requested: requests.cpu=2'),
            EXIT_RETRYABLE,
        ),
    ],
    ids=["run-failed", "s3", "pbs", "kubernetes", "launcher", "kubeconfig", "credentials", "rbac", "queue", "quota"],
)
def test_only_the_job_driving_a_run_reports_an_infrastructure_failure_as_retryable(
    tmp_path: Path, overrides, error, code
) -> None:
    args = full_run(tmp_path, overrides)
    with (
        mock.patch.object(orchestrator, "launch_full_run", side_effect=error),
        mock.patch.object(orchestrator, "resume_full_run", side_effect=error),
        mock.patch.object(orchestrator, "kerberos_ticket_renewal"),
        pytest.raises(SystemExit) as exited,
    ):
        orchestrator.run_configuration(RunContext.prepare(args))

    assert exited.value.code == code


def test_detach_and_drive_belong_to_the_s3_full_run(tmp_path: Path) -> None:
    assert not cross_option_errors(full_run(tmp_path, {"detach": True}))
    reanalysis = emulation_args(tmp_path, {"action": "pbs-from-s3", "stages.analysis": True, "detach": True})
    assert any("detach applies only" in error for error in cross_option_errors(reanalysis))
    with pytest.raises(ConfigurationError, match="drive and detach exclude each other"):
        full_run(tmp_path, {"detach": True, "drive": True})


# --- the job script itself, run with stand-ins for s5cmd and python3 ------------------------------


NEWER_PYTHONS = ("python3.13", "python3.12", "python3.11", "python3.10")


def run_job(
    tmp_path: Path,
    pipeline: str,
    *,
    terminate_after: float | None = None,
    suitable: tuple[str, ...] = ("python3",),
    home: Path | None = None,
    retries: int = 0,
    retry_seconds: int = 0,
    modules: tuple[str, ...] = (),
) -> tuple[int, Path]:
    """Run the rendered conductor script; ``pipeline`` is the body of the fake Pythons.

    Each fake answers the script's version probe (``-c``) by whether it is in ``suitable``.
    With ``modules`` a stand-in ``module`` function puts ``<module>/bin`` on PATH and refuses
    ``missing/1``.
    """
    remote, tools, bundle = tmp_path / "s3", tmp_path / "bin", tmp_path / "bundle-source"
    for directory in (remote, tools, bundle, tmp_path / "scratch"):
        directory.mkdir(exist_ok=True)
    (bundle / "experiment.yaml").write_text("{}\n")
    subprocess.run(["tar", "-czf", str(remote / "bundle.tar.gz"), "-C", str(bundle), "."], check=True)
    fake_s5cmd = textwrap.dedent(
        f"""\
        #!/bin/bash
        # s5cmd <three options with values> cp SOURCE DESTINATION, against a directory in place of the prefix.
        shift 6
        [ "$1" = cp ] || exit 2
        source=${{2/#s3:\\/\\/bucket\\/runs\\/run-1\\/.pipeline\\/conductor/{remote}}}
        destination=${{3/#s3:\\/\\/bucket\\/runs\\/run-1\\/.pipeline\\/conductor/{remote}}}
        cp "$source" "$destination"
        """
    )
    fakes = {"s5cmd": fake_s5cmd}
    for name in ("python3", *NEWER_PYTHONS):
        probe = 0 if name in suitable else 1
        fakes[name] = f'#!/bin/bash\n[ "$1" = -c ] && exit {probe}\necho "interpreter: {name}"\n{pipeline}\n'
    for name, text in fakes.items():
        (tools / name).write_text(text)
        (tools / name).chmod(0o755)
    job = tmp_path / "conductor.sh"
    job.write_text(script(tmp_path, retries=retries, modules=modules))
    environment = {
        **os.environ,
        "PATH": f"{tools}:{os.environ['PATH']}",
        "SCRATCHDIR": str(tmp_path / "scratch"),
        "PBS_JOBID": "77.pbs",
        "HOME": str(home or tmp_path),
        "DRIVE_RETRY_SECONDS": str(retry_seconds),
        # What the node's profile defines: the environment-modules shell function.
        "BASH_FUNC_module%%": (
            '() { echo "module $*"; [ "$2" = missing/1 ] && return 1; '
            f'export PATH="{tmp_path}/modules/$2/bin:$PATH" LOADEDMODULES="${{LOADEDMODULES:+$LOADEDMODULES:}}$2"; }}'
        ),
    }
    # A timer left running after the final upload would keep this pipe open for five minutes.
    process = subprocess.Popen(["bash", str(job)], env=environment, start_new_session=True, stdout=subprocess.PIPE)
    if terminate_after is not None:
        time.sleep(terminate_after)
        # PBS signals the whole job, the shell and the pipeline alike.
        os.killpg(process.pid, signal.SIGTERM)
    process.communicate(timeout=60)
    return process.returncode, remote


def test_walltime_deadline_starts_on_the_node_and_survives_drive_retries(tmp_path: Path) -> None:
    before = int(time.time())
    code, remote = run_job(tmp_path, 'echo "deadline=$COINJOIN_CONDUCTOR_DEADLINE"; exit 75', retries=1)
    assert code == 75
    deadlines = [int(line.split("=")[1]) for line in (remote / "log").read_text().splitlines() if line.startswith("deadline=")]
    assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
    assert before + 36000 <= deadlines[0] <= int(time.time()) + 36000


def test_the_job_runs_the_bundle_and_marks_the_run_done(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, 'echo "pipeline ran: $* in $(pwd) with $COINJOIN_PIPELINE_SOURCE"')

    assert code == 0
    assert (remote / "done").is_file() and not (remote / "failed").exists()
    log = (remote / "log").read_text()
    assert "PBS job 77.pbs" in log
    assert "pipeline ran: -m coinjoin_pipeline.cli run experiment.yaml --drive --runs-root" in log
    assert "/bundle with " + json.dumps(SOURCE, sort_keys=True) in log
    # The scratch copy is gone; the log and the marker are in S3.
    assert not list((tmp_path / "scratch").iterdir())


def test_a_failed_pipeline_marks_the_run_failed_and_keeps_its_exit_code(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, "echo '[full-run] the emulation failed' >&2; exit 5")

    assert code == 5
    assert (remote / "failed").is_file() and not (remote / "done").exists()
    assert "[full-run] the emulation failed" in (remote / "log").read_text()


def test_a_terminated_job_writes_no_marker_so_the_run_stays_resumable(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, "echo waiting; sleep 30", terminate_after=1.5)

    assert code == 143
    assert not (remote / "done").exists() and not (remote / "failed").exists()
    assert "Terminated before the run ended; continue it with --resume-run" in (remote / "log").read_text()


# The fake pipeline counts its runs in $HOME/drives and exits with the code its run number picks.
COUNTED = 'n=$(( $(cat "$HOME/drives" 2>/dev/null || echo 0) + 1 )); echo "$n" >"$HOME/drives"; echo "drive $n: $*"'


def drives(tmp_path: Path) -> int:
    return int((tmp_path / "drives").read_text())


def test_an_infrastructure_failure_drives_the_run_again_while_the_retries_allow(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, COUNTED + '; [ "$n" -lt 3 ] && exit 75; exit 0', retries=2)

    assert code == 0 and drives(tmp_path) == 3
    assert (remote / "done").is_file() and not (remote / "failed").exists()
    log = (remote / "log").read_text()
    assert "driving it again in 0 s (retry 1 of 2)" in log and "(retry 2 of 2)" in log
    # Each attempt starts from the records in S3, in a directory of its own.
    assert "--runs-root " in log and "/runs/1" in log and "/runs/3" in log


def test_an_infrastructure_failure_fails_the_run_once_the_retries_are_used(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, COUNTED + "; exit 75", retries=1)

    assert code == 75 and drives(tmp_path) == 2
    assert (remote / "failed").is_file() and not (remote / "done").exists()


def test_without_retries_an_infrastructure_failure_fails_the_run(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, COUNTED + "; exit 75")

    assert code == 75 and drives(tmp_path) == 1
    assert (remote / "failed").is_file()
    assert "driving it again" not in (remote / "log").read_text()


def test_a_run_that_failed_itself_is_not_driven_again(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, COUNTED + "; exit 5", retries=2)

    assert code == 5 and drives(tmp_path) == 1
    assert (remote / "failed").is_file()


def test_a_job_cancelled_while_it_waits_to_drive_again_writes_no_marker(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, COUNTED + "; exit 75", retries=2, retry_seconds=30, terminate_after=1.5)

    assert code == 143 and drives(tmp_path) == 1
    assert not (remote / "done").exists() and not (remote / "failed").exists()
    assert "Terminated before the run ended" in (remote / "log").read_text()


def test_the_job_uses_a_newer_python_when_the_default_one_is_too_old(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, "exit 0", suitable=("python3.12", "python3.11"))

    assert code == 0
    assert "interpreter: python3.12" in (remote / "log").read_text()


def test_a_node_without_a_supported_python_fails_the_run_with_the_reason(tmp_path: Path) -> None:
    code, remote = run_job(tmp_path, "exit 0", suitable=())

    assert code == 1
    assert (remote / "failed").is_file()
    assert "no Python 3.10 or newer with PyYAML" in (remote / "log").read_text()


def test_the_job_loads_the_sites_modules_before_the_pipeline(tmp_path: Path) -> None:
    # The site names the module without a version; the record says which one the job got.
    kubectl = tmp_path / "modules/kubectl/bin/kubectl"
    kubectl.parent.mkdir(parents=True)
    kubectl.write_text(
        "#!/bin/bash\n"
        """echo '{"clientVersion": {"major": "1", "gitVersion": "v1.36.1"}, "kustomizeVersion": "v5"}'\n"""
    )
    kubectl.chmod(0o755)
    code, remote = run_job(tmp_path, 'echo "kubectl at $(command -v kubectl)"', modules=("kubectl", "missing/1"))

    assert code == 0
    log = (remote / "log").read_text()
    assert "module add kubectl" in log
    # A module that does not load only says so; the pipeline's check then names what is missing.
    assert "Module missing/1 did not load" in log
    assert f"kubectl at {kubectl}" in log
    assert f"[conductor] kubectl: {kubectl} (v1.36.1); modules: kubectl" in log
    record = json.loads((remote / "tools-77.pbs.json").read_text())
    assert record["pbs_job"] == "77.pbs"
    assert (record["modules"], record["kubectl"], record["kubectl_version"]) == ("kubectl", str(kubectl), "v1.36.1")


def test_the_script_names_the_modules_and_refuses_one_that_would_leave_its_line(tmp_path: Path) -> None:
    text = script(tmp_path, modules=("kubectl/1.22.2", "node-js/22.11.0-gcc-10.2.1-dkhprr3"))
    assert "CONDUCTOR_MODULES='kubectl/1.22.2 node-js/22.11.0-gcc-10.2.1-dkhprr3'\n" in text
    assert "CONDUCTOR_MODULES=''\n" in script(tmp_path)
    with pytest.raises(PBSError, match="pbs.conductor.modules"):
        script(tmp_path, modules=("kubectl; rm -rf ~",))


def test_a_job_that_continues_a_run_continues_its_log(tmp_path: Path) -> None:
    (tmp_path / "s3").mkdir()
    (tmp_path / "s3" / "log").write_text("[conductor] PBS job 70.pbs on node1 drives run run-1\n")

    code, remote = run_job(tmp_path, "echo second conductor")

    assert code == 0
    lines = (remote / "log").read_text().splitlines()
    assert lines[0] == "[conductor] PBS job 70.pbs on node1 drives run run-1"
    assert "second conductor" in lines and any("PBS job 77.pbs" in line for line in lines)


def test_a_missing_bundle_fails_the_run_instead_of_hanging(tmp_path: Path) -> None:
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    code, remote = run_job(job_dir, "exit 0")
    assert code == 0
    (remote / "bundle.tar.gz").unlink()
    for marker in ("done", "log"):
        (remote / marker).unlink()

    process = subprocess.run(
        ["bash", str(job_dir / "conductor.sh")],
        env={**os.environ, "PATH": f"{job_dir / 'bin'}:{os.environ['PATH']}", "SCRATCHDIR": str(job_dir / "scratch")},
        check=False,
        timeout=60,
    )

    assert process.returncode == 1
    assert (remote / "failed").is_file()


def test_unsafe_stage_budget_is_rejected_before_launching_the_conductor(tmp_path):
    launch = Launch(bundle=False)
    with pytest.raises(PBSError, match="Unsupported PBS memory"):
        launch.run(full_run(tmp_path, {"pbs.unified_report.mem": "invalid"}))
    assert launch.events == []
    launch.pin.assert_not_called()


def test_corrupt_bundle_never_reaches_submission(tmp_path: Path):
    broken = tmp_path / "broken.tar.gz"
    broken.write_bytes(b"partial")
    launch = Launch(saved=broken)
    with pytest.raises(RuntimeError, match="Invalid conductor bundle"):
        launch.run(full_run(tmp_path, {"resume_run": True}))
    assert not launch.events


def test_resume_of_an_older_bundle_derives_its_budget_from_the_original_stages(tmp_path: Path):
    original = full_run(tmp_path, {"pbs.blocksci.walltime": "48:00:00"})
    path = tmp_path / "previous.tar.gz"
    with tarfile.open(path, "w:gz") as archive:
        conductor._add_text(archive, "experiment.yaml", json.dumps(conductor.conductor_configuration(original.experiment)))
        conductor._add_text(archive, "source.json", json.dumps(SOURCE))
    request = full_run(tmp_path, {"resume_run": True, "pbs.blocksci.walltime": "02:00:00"})
    launch = Launch(saved=path).run(request)
    plan = conductor.full_run_plan_from_args(original.experiment)
    expected = conductor.conductor_walltime(original.experiment, plan)
    assert f"#PBS -l walltime={expected}\n" in launch.script


def test_refused_resume_stays_in_local_history_without_overwriting_s3(tmp_path: Path):
    from coinjoin_pipeline import cli

    original = full_run(tmp_path)
    root = original.launch.runs_path
    target = root / "run-1/research_manifest.json"
    store_host_manifest(target, {"launch_id": "original", "status": "handed-over"})
    request = tmp_path / "resume.yaml"
    request.write_text(json.dumps(conductor.conductor_configuration(original.experiment)))
    saved = conductor.write_bundle(original.experiment, SOURCE, tmp_path, walltime="01:23:00")

    def download(_access, _command, _uri, path):
        shutil.copyfile(saved, path)
        return subprocess.CompletedProcess([], 0, "", "")

    with (
        mock.patch.object(cli, "doctor_check", return_value=[]),
        mock.patch.object(conductor, "require_qsub"),
        mock.patch.object(conductor, "s3_access_preflight"),
        mock.patch.object(conductor, "staged_exporters_state", return_value=("complete", [])),
        mock.patch.object(conductor, "s3_object_exists", return_value=True),
        mock.patch.object(conductor, "run_s5cmd", download),
        mock.patch.object(conductor, "live_conductor", return_value="123.pbs"),
        mock.patch.object(ManifestPublication, "publish") as publish,
        mock.patch.object(conductor, "submit_pbs") as submit,
    ):
        result = cli.main(["run", str(request), "--runs-root", str(root), "--resume-run", "--detach"])
    assert result == EXIT_FAILURE
    publish.assert_not_called()
    submit.assert_not_called()
    record = json.loads(target.read_text())
    assert record["earlier_host_launchers"][0]["launch_id"] == "original"
    assert record["host_launcher"]["status"] == "failed"
    assert record["host_launcher"]["configuration"]["pbs"]["conductor"]["walltime"] == "01:23:00"
