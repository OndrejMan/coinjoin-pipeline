from __future__ import annotations

import json
import os
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from unittest import mock

import pytest

from coinjoin_pipeline import watch
from coinjoin_pipeline.execution.pbs.status import parse_qstat as _parse_qstat
from coinjoin_pipeline.run_records import StageState
from coinjoin_pipeline.watch import (
    PbsJob,
    _job_ids_from_frontend_log,
    _kubernetes_log_command,
    _newest_pod,
    _pbs_reader,
    build_parser,
    main,
)


def test_newest_pod_selects_latest_creation_timestamp() -> None:
    payload = json.dumps(
        {
            "items": [
                {
                    "metadata": {
                        "name": "old",
                        "creationTimestamp": "2026-07-22T10:00:00Z",
                    }
                },
                {
                    "metadata": {
                        "name": "new",
                        "creationTimestamp": "2026-07-22T11:00:00Z",
                    }
                },
            ]
        }
    )

    assert _newest_pod(payload) == "new"


def test_default_namespace_matches_pipeline_default() -> None:
    args = build_parser().parse_args(["--run-id", "run-1"])

    assert args.namespace == "coinjoin"


def test_watch_deadline_includes_pod_discovery_and_reaps_a_silent_reader(tmp_path: Path, capsys) -> None:
    assert watch.LIVE_WATCH_SECONDS == 120
    before = signal.getsignal(signal.SIGALRM)
    real_popen = subprocess.Popen
    children = []

    def launch(*args, **kwargs):
        process = real_popen(*args, **kwargs)
        children.append(process)
        return process

    def discover(*_args):
        time.sleep(0.1)
        return "mock", {"controller": [sys.executable, "-c", "import time; time.sleep(5)"]}

    with (
        mock.patch.object(watch, "LIVE_WATCH_SECONDS", 0.3),
        mock.patch.object(watch, "_kubernetes_sources", side_effect=discover),
        mock.patch.object(watch.subprocess, "Popen", side_effect=launch),
    ):
        assert main(["--run-id", "r1", "--save", str(tmp_path / "log")]) == 0
    assert "Two-minute limit" in capsys.readouterr().out
    assert len(children) == 1 and children[0].poll() is not None
    assert signal.getsignal(signal.SIGALRM) == before
    assert signal.getitimer(signal.ITIMER_REAL)[0] == 0


def test_watch_can_time_out_before_pod_discovery_finishes(capsys) -> None:
    with (
        mock.patch.object(watch, "LIVE_WATCH_SECONDS", 0.05),
        mock.patch.object(watch, "_kubernetes_sources", side_effect=lambda *_: time.sleep(2)),
        mock.patch.object(watch, "stream_sources") as stream,
    ):
        assert main(["--run-id", "r1"]) == 0
    stream.assert_not_called()
    assert "Two-minute limit" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("probe", "interrupt"),
    [("marker", None), ("log", signal.SIGINT), ("qstat", signal.SIGTERM)],
)
def test_watch_reaps_inflight_reads_before_exit(tmp_path: Path, probe, interrupt) -> None:
    # Isolate the CLI and its signals from pytest. Only the two local fakes are on PATH.
    busy = tmp_path / "busy"
    for tool, body in {
        "s5cmd": """
case "$*" in
    *jobid*) exit 0 ;;
    *" cat "*) step=log ;;
    *) step=marker ;;
esac
""",
        "qstat": """
if [ ! -f queried ]; then
    echo first > queried
    echo 'job_state = R'
    echo "Output_Path = localhost:$PWD/output"
    exit 0
fi
step=qstat
""",
    }.items():
        path = tmp_path / tool
        path.write_text(
            "#!/bin/sh\n" + body + 'echo "$step" >> calls\n'
            + f'[ "$step" = "{probe}" ] || exit 0\necho $$ > busy\nexec /bin/sleep 8\n'
        )
        path.chmod(0o700)
    argv = ["--run-id", "r1", "--pbs-only", "--pbs-job", "report=1", "--run-dir", str(tmp_path)]
    if probe != "qstat":
        argv += [
            "--conductor-log", "--artifact-uri", "s3://mock/runs", "--s3-endpoint-url", "https://s3.invalid",
            "--s3-profile", "mock", "--s3-credentials-file", str(tmp_path / "s5cmd"),
        ]
    program = (
        "from coinjoin_pipeline import watch\n"
        f"watch.LIVE_WATCH_SECONDS = {5 if interrupt else 0.6}\n"
        f"watch.PBS_STATUS_POLL_SECONDS = {0 if probe == 'qstat' else 60}\n"
        "raise SystemExit(watch.main())"
    )
    env = {"HOME": str(tmp_path), "PATH": str(tmp_path), "PYTHONPATH": os.pathsep.join(sys.path)}
    with subprocess.Popen(
        [sys.executable, "-c", program, *argv], cwd=tmp_path, env=env, stdout=subprocess.PIPE, text=True
    ) as viewer:
        try:
            if interrupt:
                until = time.monotonic() + 3
                while not busy.exists() and viewer.poll() is None and time.monotonic() < until:
                    time.sleep(0.01)
                assert busy.exists()
                viewer.send_signal(interrupt)
            output, _ = viewer.communicate(timeout=3)
            assert viewer.returncode == (130 if interrupt else 0), output
            assert ("interrupted" if interrupt else "Two-minute limit") in output
            assert (tmp_path / "calls").read_text().splitlines()[-1] == probe
            with pytest.raises(ProcessLookupError):
                os.kill(int(busy.read_text()), 0)
        finally:
            if viewer.poll() is None:
                viewer.kill()


def test_watch_starts_no_further_probe_after_cancellation_or_expiry() -> None:
    stopped = watch._WatchReads(time.monotonic() + 10)
    stopped.stop.set()
    expired = watch._WatchReads(time.monotonic() - 1)
    with mock.patch.object(subprocess, "Popen") as launch:
        for reads in (stopped, expired):
            with pytest.raises(watch._WatchExpired):
                reads.run(["qstat", "-f", "1"])
        launch.assert_not_called()


def test_live_s3_read_timeout_does_not_change_other_transfers(tmp_path: Path, monkeypatch) -> None:
    assert watch.S3_READ_SECONDS == 20
    tool = tmp_path / "s5cmd"
    tool.write_text("#!/bin/sh\nexec /bin/sleep 5\n")
    tool.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr(watch, "S3_READ_SECONDS", 0.1)
    reads = watch._WatchReads(time.monotonic() + 10)
    client = watch._WatchS5Client("mock", "/dev/null", "test", reads=reads)
    with pytest.raises(watch.ArtifactTransportError, match="timed out after 0.1 s"):
        client.run("cat", "s3://mock/log")
    with mock.patch("subprocess.run") as run:
        watch.run_s5cmd(watch.S3Access("mock", "/dev/null", "test"), "cp", "file", "s3://mock/data")
        assert run.call_args.kwargs["timeout"] is None


def test_watch_limits_remote_polling() -> None:
    assert watch.CONDUCTOR_LOG_POLL_SECONDS == 60
    assert watch.PBS_STATUS_POLL_SECONDS == 60
    missing = subprocess.CompletedProcess([], 0, '{"items":[]}', "")
    found = subprocess.CompletedProcess([], 0, '{"items":[{"metadata":{"name":"pod"}}]}', "")
    with (
        mock.patch.object(watch.subprocess, "run", side_effect=[missing, found]),
        mock.patch.object(watch.time, "sleep") as pause,
    ):
        assert watch._discover_pod(["kubectl"], "selector", wait_seconds=120, description="test") == "pod"
    pause.assert_called_once_with(10)


def test_kubernetes_log_command_supports_follow_and_timestamps() -> None:
    command = _kubernetes_log_command(
        ["kubectl", "--namespace", "coinjoin-ns"],
        "outer-pod",
        "controller",
        tail=200,
        follow=True,
    )

    assert command == [
        "kubectl",
        "--namespace",
        "coinjoin-ns",
        "logs",
        "pod/outer-pod",
        "-c",
        "controller",
        "--tail=200",
        "--timestamps=true",
        "--follow=true",
    ]


def test_main_builds_unified_all_component_sources() -> None:
    with tempfile.NamedTemporaryFile() as kubeconfig:
        with (
            mock.patch(
                "coinjoin_pipeline.watch._discover_engine",
                return_value="wasabi",
            ),
            mock.patch(
                "coinjoin_pipeline.watch._discover_pod",
                side_effect=["outer-pod", "coordinator-pod"],
            ) as discover,
            mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
        ):
            code = main(
                [
                    "--run-id",
                    "run-1",
                    "--namespace",
                    "coinjoin-ns",
                    "--kubeconfig",
                    kubeconfig.name,
                    "--all",
                    "--no-follow",
                ]
            )

    assert code == 0
    sources = stream.call_args.args[0]
    assert set(sources) == {"controller", "uploader", "engine"}
    assert sources["controller"][-1] == "--timestamps=true"
    assert "--follow=true" not in sources["controller"]
    assert discover.call_args_list[0].args[1] == ("app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=run-1")
    assert discover.call_args_list[1].args[1] == ("app=wasabi-coordinator,coinjoin.run-id=run-1")


def test_main_all_discovers_joinmarket_engine_service() -> None:
    with tempfile.NamedTemporaryFile() as kubeconfig:
        with (
            mock.patch(
                "coinjoin_pipeline.watch._discover_engine",
                return_value="joinmarket",
            ),
            mock.patch(
                "coinjoin_pipeline.watch._discover_pod",
                side_effect=["outer-pod", "joinmarket-pod"],
            ) as discover,
            mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
        ):
            code = main(
                [
                    "--run-id",
                    "run-1",
                    "--namespace",
                    "coinjoin-ns",
                    "--kubeconfig",
                    kubeconfig.name,
                    "--all",
                    "--no-follow",
                ]
            )

    assert code == 0
    assert set(stream.call_args.args[0]) == {"controller", "uploader", "engine"}
    assert discover.call_args_list[0].args[1] == ("app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=run-1")
    assert discover.call_args_list[1].args[1] == ("app=joinmarket-distributor,coinjoin.run-id=run-1")


def test_parse_qstat_extracts_state_and_wrapped_output_path() -> None:
    fields = _parse_qstat(
        """Job Id: 123.server
    Job_Name = blocksci_analysis_s3
    job_state = R
    Output_Path = frontend:/storage/brno2/home/user/
        blocksci_analysis_s3.o123
"""
    )

    assert fields["job_state"] == "R"
    assert fields["Output_Path"] == ("frontend:/storage/brno2/home/user/blocksci_analysis_s3.o123")


def test_frontend_log_discovers_all_s3_pbs_jobs() -> None:
    with tempfile.NamedTemporaryFile(mode="w+", encoding="utf-8") as log:
        log.write("[pbs] Submitted coinjoin-analysis S3-compatible PBS job: 101.server\n")
        log.write("[pbs] Submitted blocksci S3-compatible PBS job: 102.server\n")
        log.flush()

        assert _job_ids_from_frontend_log(Path(log.name)) == {
            "coinjoin-analysis": "101.server",
            "blocksci": "102.server",
        }


def test_main_pbs_only_does_not_require_kubeconfig() -> None:
    job = PbsJob(
        stage="blocksci",
        observed=StageState.from_qstat("102.server", "R"),
        output_path=Path("/tmp/blocksci.o102"),
    )
    with (
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job),
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(
            [
                "--run-id",
                "run-1",
                "--pbs-only",
                "--pbs-job",
                "blocksci=102.server",
                "--no-follow",
            ]
        )

    assert code == 0
    assert stream.call_args.args[0] == {}
    assert stream.call_args.kwargs["pbs_jobs"] == {"pbs:blocksci": job}


def test_main_uses_host_runs_root_for_pbs_job_discovery(tmp_path: Path) -> None:
    marker_dir = tmp_path / "run-1" / ".pbs"
    marker_dir.mkdir(parents=True)
    (marker_dir / "blocksci.jobid").write_text("102.server\n", encoding="utf-8")
    job = PbsJob(
        stage="blocksci",
        observed=StageState.from_qstat("102.server", "R"),
        output_path=tmp_path / "blocksci.o102",
    )

    with (
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job) as details,
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(
            ["--run-id", "run-1", "--pbs-only", "--no-follow"],
            runs_root=tmp_path,
        )

    assert code == 0
    details.assert_called_once_with("blocksci", "102.server", None)
    assert stream.call_args.kwargs["pbs_jobs"] == {"pbs:blocksci": job}


def test_main_skips_stale_pbs_jobs_and_still_watches_live_ones(tmp_path: Path, capsys) -> None:
    """One unresolvable .jobid must not hide every other stage.

    .jobid files are never pruned, so an old job that qstat can no longer
    describe would otherwise make the whole watcher exit before showing
    anything.
    """
    marker_dir = tmp_path / "run-1" / ".pbs"
    marker_dir.mkdir(parents=True)
    (marker_dir / "blocksci.jobid").write_text("102.server\n", encoding="utf-8")
    (marker_dir / "coinjoin-analysis.jobid").write_text("7.server\n", encoding="utf-8")
    job = PbsJob(
        stage="blocksci",
        observed=StageState.from_qstat("102.server", "R"),
        output_path=tmp_path / "blocksci.o102",
    )

    def details(stage: str, job_id: str, reads) -> PbsJob:
        if job_id == "7.server":
            raise RuntimeError("cannot inspect PBS job 7.server: Unknown Job Id")
        return job

    with (
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", side_effect=details),
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(
            ["--run-id", "run-1", "--pbs-only", "--no-follow"],
            runs_root=tmp_path,
        )

    assert code == 0
    assert stream.call_args.kwargs["pbs_jobs"] == {"pbs:blocksci": job}
    assert "skipping coinjoin-analysis=7.server" in capsys.readouterr().err


def test_main_fails_when_no_pbs_job_can_be_inspected(tmp_path: Path, capsys) -> None:
    marker_dir = tmp_path / "run-1" / ".pbs"
    marker_dir.mkdir(parents=True)
    (marker_dir / "blocksci.jobid").write_text("102.server\n", encoding="utf-8")

    with (
        mock.patch(
            "coinjoin_pipeline.watch._pbs_job_details",
            side_effect=RuntimeError("Unknown Job Id"),
        ),
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(
            ["--run-id", "run-1", "--pbs-only", "--no-follow"],
            runs_root=tmp_path,
        )

    assert code == 2
    stream.assert_not_called()
    assert "none of the discovered PBS jobs could be inspected" in capsys.readouterr().err


def test_frontend_log_is_replayed_whole_while_pbs_keeps_the_tail(tmp_path: Path) -> None:
    log = tmp_path / "frontend.log"
    log.write_text("[dry-run] action: full-run\n")
    job = PbsJob(stage="blocksci", observed=StageState.from_qstat("102.server", "R"), output_path=Path("/tmp/blocksci.o102"))
    with (
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job),
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(["--run-id", "run-1", "--pbs-only", "--frontend-log", str(log), "--pbs-job", "blocksci=102.server"])

    assert code == 0
    assert stream.call_args.args[0] == {"frontend": ["tail", "-n", "+1", "-f", str(log)]}
    assert stream.call_args.kwargs["tail"] == 200


def test_main_discovers_mainnet_component_logs_in_the_selected_run(tmp_path: Path) -> None:
    run = tmp_path / "run-1"
    markers = run / ".pbs"
    markers.mkdir(parents=True)
    (markers / "mainnet-producer.jobid").write_text("101.server")
    job = PbsJob("mainnet-producer", StageState.from_qstat("101.server", "R"), tmp_path / "pbs.out")
    with (
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job),
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        assert main(["--run-id", "run-1", "--run-dir", str(run), "--pbs-only", "--no-follow"]) == 0
    discovered = stream.call_args.kwargs["pbs_jobs"]["pbs:mainnet-producer"]
    assert discovered.log_dir == run / "logs/mainnet-producer"


def test_pbs_reader_streams_late_component_logs_without_pbs_stdout(tmp_path: Path) -> None:
    logs = tmp_path / "logs/mainnet-producer"
    job = PbsJob("mainnet-producer", StageState.from_qstat("101.server", "R"), tmp_path / "not-delivered.out", logs)
    messages = queue.Queue()
    stop = mock.Mock()
    stop.is_set.return_value = False
    polls = 0

    def advance(_seconds):
        nonlocal polls
        polls += 1
        if polls == 1:
            logs.mkdir(parents=True)
            (logs / "core-producer.log").write_text("old\rcore 1\rcore 2\r")
            # A neighbouring stage/run must never be picked up.
            (logs.parent / "other-stage").mkdir()
            (logs.parent / "other-stage/dumplings.log").write_text("foreign\n")
        elif polls == 2:
            with (logs / "core-producer.log").open("a") as file:
                file.write("core 3\n")
            (logs / "dumplings.log").write_text("scanner started\n")
        else:
            stop.is_set.return_value = True

    stop.wait.side_effect = advance
    with mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job) as query:
        _pbs_reader("pbs:producer", job, messages, stop, tail=2, follow=True)
    query.assert_not_called()
    lines = [line for _source, line in messages.queue]
    assert lines[2:] == [
        "[core-producer] core 1",
        "[core-producer] core 2",
        "[core-producer] core 3",
        "[dumplings] scanner started",
        None,
    ]


def test_pbs_reader_polls_active_job_once_a_minute_while_reading_logs_every_two_seconds(tmp_path: Path) -> None:
    job = PbsJob("report", StageState.from_qstat("102.server", "Q"), tmp_path / "pbs.out")
    running = PbsJob("report", StageState.from_qstat("102.server", "R"), job.output_path)
    messages = queue.Queue()
    stop = mock.Mock()
    elapsed = 0
    queries = []

    def advance(seconds):
        nonlocal elapsed
        assert seconds == 2
        elapsed += seconds
        if elapsed == 4:
            job.output_path.write_text("output before state check\n")

    def refresh(stage, job_id, reads):
        queries.append((elapsed, stage, job_id))
        return running

    stop.is_set.side_effect = lambda: elapsed > 120
    stop.wait.side_effect = advance
    with (
        mock.patch("coinjoin_pipeline.watch.time.monotonic", side_effect=lambda: elapsed),
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", side_effect=refresh),
    ):
        _pbs_reader("pbs:report", job, messages, stop, tail=20, follow=True)
    assert queries == [(60, "report", "102.server"), (120, "report", "102.server")]
    assert [line for _, line in messages.queue][2:] == ["output before state check", "state=R", None]


def test_pbs_reader_no_follow_reads_components_and_pbs_with_independent_tails(tmp_path: Path) -> None:
    logs = tmp_path / "mainnet-blocksci"
    logs.mkdir()
    (logs / "blocksci.log").write_text("old parse\nparse 50%\n")
    output = tmp_path / "pbs.out"
    output.write_text("old PBS\njob done\n")
    job = PbsJob("mainnet-blocksci", StageState.from_qstat("102.server", "F"), output, logs)
    messages = queue.Queue()
    with mock.patch("coinjoin_pipeline.watch._pbs_job_details") as query:
        _pbs_reader("pbs:blocksci", job, messages, threading.Event(), tail=1, follow=False)
    assert [line for _, line in messages.queue][1:] == ["job done", "[blocksci] parse 50%", None]
    query.assert_not_called()


def test_pbs_reader_drains_final_component_lines_after_job_finishes(tmp_path: Path) -> None:
    logs = tmp_path / "mainnet-blocksci"
    logs.mkdir()
    output = logs / "blocksci.log"
    output.write_text("parsing\n")
    job = PbsJob("mainnet-blocksci", StageState.from_qstat("102.server", "R"), tmp_path / "pbs.out", logs)
    finished = PbsJob("mainnet-blocksci", StageState.from_qstat("102.server", "F"), job.output_path, logs)
    stop = mock.Mock()
    stop.is_set.return_value = False
    polls = 0

    def advance(_seconds):
        nonlocal polls
        polls += 1
        if polls == 2:
            with output.open("a") as file:
                file.write("finished\n")
        assert polls <= 4, "watcher should finish after draining terminal logs"

    stop.wait.side_effect = advance
    messages = queue.Queue()
    with (
        mock.patch("coinjoin_pipeline.watch.time.monotonic", side_effect=lambda: polls * 60),
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=finished) as query,
    ):
        _pbs_reader("pbs:blocksci", job, messages, stop, tail=200, follow=True)
    query.assert_called_once_with("mainnet-blocksci", "102.server", None)
    lines = [line for _, line in messages.queue]
    assert "[blocksci] parsing" in lines
    assert "[blocksci] finished" in lines
    assert lines[-1] is None


# --- the log of the PBS job that drives an S3 full-run -------------------------------------------------


def _conductor_lines(uploads: list[str], markers: list[str | None], *, follow: bool = True) -> list[str | None]:
    """Run the conductor-log reader over successive states of the log in S3 and of the job's marker."""
    states = iter(uploads)
    messages: queue.Queue[tuple[str, str | None]] = queue.Queue()
    stop = threading.Event()
    with (
        mock.patch.object(
            watch, "run_s5cmd", side_effect=lambda *_: subprocess.CompletedProcess([], 0, next(states), "")
        ),
        mock.patch.object(watch, "marker_state", side_effect=markers),
        mock.patch.object(stop, "wait", return_value=False),
    ):
        watch._conductor_log_reader(
            "conductor", messages, stop, access=mock.sentinel.access, run_prefix="s3://bucket/runs/run-1", follow=follow
        )
    lines = []
    while not messages.empty():
        lines.append(messages.get()[1])
    return lines


def test_conductor_log_is_replayed_then_followed_until_the_jobs_marker() -> None:
    lines = _conductor_lines(
        ["[conductor] PBS job 7.pbs drives run run-1\n", "[conductor] PBS job 7.pbs drives run run-1\nwaiting\n", "a\nb\nc\n"],
        [None, None, "done"],
    )
    # Each line once, although every read returns the whole log; the read after the marker is the last.
    assert lines == ["[conductor] PBS job 7.pbs drives run run-1", "waiting", "c", None]


def test_conductor_log_without_follow_prints_what_is_there() -> None:
    assert _conductor_lines(["one\ntwo\n"], [None], follow=False) == ["one", "two", None]


def test_conductor_log_that_s3_cannot_serve_ends_the_source_with_the_reason() -> None:
    from coinjoin_pipeline.storage.s3 import ArtifactTransportError

    messages: queue.Queue[tuple[str, str | None]] = queue.Queue()
    with mock.patch.object(watch, "marker_state", side_effect=ArtifactTransportError("endpoint down")):
        watch._conductor_log_reader(
            "conductor", messages, threading.Event(), access=mock.sentinel.access, run_prefix="s3://b/r", follow=True
        )
    assert messages.get() == ("conductor", "S3 unavailable: endpoint down")
    assert messages.get() == ("conductor", None)


def test_main_follows_the_conductor_log_and_reads_the_stage_jobs_from_s3(tmp_path: Path) -> None:
    job = PbsJob(stage="blocksci", observed=StageState.from_qstat("102.server", "R"), output_path=Path("/dev/null"))
    credentials = tmp_path / "credentials"
    credentials.write_text("")
    with (
        mock.patch("shutil.which", return_value="/usr/bin/s5cmd"),
        mock.patch(
            "coinjoin_pipeline.watch.s3_job_ids", return_value={"conductor": "100.server", "blocksci": "102.server"}
        ) as job_ids,
        mock.patch("coinjoin_pipeline.watch._pbs_job_details", return_value=job) as details,
        mock.patch("coinjoin_pipeline.watch.stream_sources", return_value=0) as stream,
    ):
        code = main(
            [
                "--run-id", "run-1", "--pbs-only", "--conductor-log", "--no-follow", "--run-dir", str(tmp_path),
                "--artifact-uri", "s3://bucket/runs", "--s3-endpoint-url", "https://s3.example",
                "--s3-credentials-file", str(credentials), "--s3-profile", "coinjoin",
            ]  # fmt: skip
        )

    assert code == 0
    assert job_ids.call_args.args[1] == "s3://bucket/runs/run-1"
    # The driving job is followed through its log in S3, not through PBS output.
    assert [call.args for call in details.call_args_list] == [("blocksci", "102.server", None)]
    assert list(stream.call_args.kwargs["readers"]) == ["conductor"]
    assert list(stream.call_args.kwargs["pbs_jobs"]) == ["pbs:blocksci"]


def test_main_refuses_the_conductor_log_without_an_s3_run_root(capsys) -> None:
    with mock.patch.dict("os.environ", {}, clear=False):
        code = main(["--run-id", "run-1", "--pbs-only", "--conductor-log", "--artifact-uri", ""])
    assert code != 0
    assert "--conductor-log: --artifact-uri is required" in capsys.readouterr().err
