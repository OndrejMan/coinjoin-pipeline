import errno
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "pipeline"))

from coinjoin_pipeline.paths import EXECUTION_ROOT
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_TERMINAL, PROBE_UNKNOWN
from coinjoin_pipeline.execution import markers
from coinjoin_pipeline.execution.markers import RunFailedError, wait_for_s3_marker
from coinjoin_pipeline.run_ids import validate_run_id
from coinjoin_pipeline.storage.s3 import (
    AWS_SCRUB_VARIABLES,
    ArtifactTransportError,
    S3Access,
    clear_s3_stage_markers,
    ensure_empty_run_prefix,
    run_s5cmd,
    s3_job_ids,
    s3_json,
    s3_object_exists,
    s5_client,
    stage_marker_uri,
    upload_s3_file,
    upload_s3_job_id,
    validate_artifact_uri,
    validate_credentials_file,
    validate_s3_endpoint_url,
)

ACCESS = S3Access(
    endpoint_url="https://s3.cl4.du.cesnet.cz",
    credentials_file="/storage/user/.aws/credentials",
    profile="coinjoin",
)


def _completed(returncode: int, stderr: str = "", stdout: str = "") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(args=["s5cmd"], returncode=returncode, stdout=stdout, stderr=stderr)


def _listed(*keys: str) -> subprocess.CompletedProcess:
    """What ``s5cmd --json ls`` prints for these objects."""
    return _completed(0, stdout="".join(json.dumps({"key": key, "type": "file", "size": 1}) + "\n" for key in keys))


def test_validates_s3_compatible_parameters() -> None:
    assert validate_artifact_uri("s3://bucket/runs/") == "s3://bucket/runs"
    assert validate_run_id("wasabi-test_001.2") == "wasabi-test_001.2"
    assert validate_s3_endpoint_url("https://s3.cl4.du.cesnet.cz/") == "https://s3.cl4.du.cesnet.cz"
    assert validate_credentials_file("/storage/user/.aws/credentials").startswith("/storage/")


@pytest.mark.parametrize(
    "run_id",
    ["", "../run", "run/id", "run id", "run;id", "a..b", "run-", "run_", "run."],
)
def test_rejects_unsafe_run_ids(run_id: str) -> None:
    with pytest.raises(ValueError):
        validate_run_id(run_id)


def test_kubernetes_s5_wrapper_uses_only_s5cmd_and_scrubs_every_aws_variable() -> None:
    header = (EXECUTION_ROOT / "k8s_s3_access.sh").read_text(encoding="utf-8")
    wrapper = header[header.index("s5() {") : header.index("}", header.index("s5() {"))]
    assert "s5cmd --credentials-file /credentials/credentials" in wrapper
    assert "--profile" in wrapper and "--endpoint-url" in wrapper
    for variable in AWS_SCRUB_VARIABLES:
        assert f"-u {variable}" in wrapper


def test_scrubbed_environment_drops_aws_variables_and_keeps_others() -> None:
    environment = {
        "AWS_ACCESS_KEY_ID": "x",
        "AWS_SECRET_ACCESS_KEY": "y",
        "AWS_SESSION_TOKEN": "z",
        "AWS_PROFILE": "p",
        "AWS_DEFAULT_PROFILE": "p",
        "AWS_REGION": "r",
        "AWS_DEFAULT_REGION": "r",
        "PATH": "/usr/bin",
    }
    with mock.patch.dict(os.environ, {**environment, "AWS_CA_BUNDLE": "/ca"}, clear=True):
        scrubbed = s5_client(ACCESS).environment
    assert scrubbed == {"PATH": "/usr/bin"}


def test_s3_object_exists_distinguishes_absent_from_errors() -> None:
    marker = "s3://bucket/runs/run-1/.k8s/upload.done"
    with mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", return_value=_listed(marker)):
        assert s3_object_exists(ACCESS, marker) is True
    with mock.patch(
        "coinjoin_pipeline.node.s5client.subprocess.run",
        return_value=_completed(1, 'ERROR "ls s3://...": no object found'),
    ):
        assert s3_object_exists(ACCESS, "s3://bucket/runs/run-1/.k8s/upload.done") is False
    with mock.patch(
        "coinjoin_pipeline.node.s5client.subprocess.run",
        return_value=_completed(1, "InvalidAccessKeyId"),
    ):
        with pytest.raises(ArtifactTransportError, match="InvalidAccessKeyId"):
            s3_object_exists(ACCESS, "s3://bucket/runs/run-1/.k8s/upload.done")


def test_s3_object_exists_ignores_longer_keys_that_ls_also_lists() -> None:
    # s5cmd 2.3 lists s3://b/k.old for "ls s3://b/k" and exits 0 when k itself is absent.
    marker = "s3://bucket/runs/run-1/.pbs/blocksci.done"
    with mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", return_value=_listed(marker + ".old")):
        assert s3_object_exists(ACCESS, marker) is False


def test_run_s5cmd_reports_missing_binary() -> None:
    with mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", side_effect=FileNotFoundError):
        with pytest.raises(ArtifactTransportError, match="s5cmd is required"):
            run_s5cmd(ACCESS, "ls", "s3://bucket/key")


def test_ensure_empty_run_prefix_rejects_every_existing_artifact() -> None:
    with mock.patch("coinjoin_pipeline.storage.s3.s3_listing", return_value=[{"key": "x"}]) as listing:
        with pytest.raises(ArtifactTransportError, match="fresh --run-id"):
            ensure_empty_run_prefix(ACCESS, "s3://bucket/runs", "run-1")
    listing.assert_called_once_with(ACCESS, "s3://bucket/runs/run-1/*")
    with mock.patch("coinjoin_pipeline.storage.s3.s3_listing", return_value=[]):
        ensure_empty_run_prefix(ACCESS, "s3://bucket/runs", "run-1")


def test_clear_stage_markers_removes_both_in_one_call_and_checks_once() -> None:
    markers = ["s3://bucket/runs/run-1/.pbs/blocksci.failed", "s3://bucket/runs/run-1/.pbs/blocksci.done"]
    with (
        mock.patch(
            "coinjoin_pipeline.storage.s3.run_s5cmd", return_value=_completed(1, "ERROR rm: no object found")
        ) as s5cmd,
        mock.patch(
            "coinjoin_pipeline.storage.s3.s3_listing",
            return_value=[{"key": "s3://bucket/runs/run-1/.pbs/blocksci.jobid"}],
        ) as listing,
    ):
        clear_s3_stage_markers(ACCESS, "s3://bucket/runs/run-1", "blocksci")

    s5cmd.assert_called_once_with(ACCESS, "rm", *markers)
    listing.assert_called_once_with(ACCESS, "s3://bucket/runs/run-1/.pbs/blocksci.*")


def test_upload_job_id_copies_the_local_record_to_the_stage_key(tmp_path) -> None:
    record = tmp_path / "blocksci.jobid"
    with mock.patch("coinjoin_pipeline.storage.s3.run_s5cmd", return_value=_completed(0)) as s5cmd:
        upload_s3_job_id(ACCESS, "s3://bucket/runs/run-1", "blocksci", record)
    s5cmd.assert_called_once_with(ACCESS, "cp", str(record), "s3://bucket/runs/run-1/.pbs/blocksci.jobid")


def test_upload_job_id_raises_on_a_failed_copy(tmp_path) -> None:
    with (
        mock.patch("coinjoin_pipeline.storage.s3.run_s5cmd", return_value=_completed(1, "AccessDenied")),
        pytest.raises(ArtifactTransportError, match="blocksci job ID.*AccessDenied"),
    ):
        upload_s3_job_id(ACCESS, "s3://bucket/runs/run-1", "blocksci", tmp_path / "blocksci.jobid")


def test_upload_file_reports_a_failed_and_an_unfinished_copy(tmp_path) -> None:
    uri = "s3://bucket/runs/run-1/research_manifest.json"
    with mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", return_value=_completed(0)) as s5cmd:
        upload_s3_file(ACCESS, tmp_path / "research_manifest.json", uri, timeout=120)
    assert s5cmd.call_args.args[0][-3:] == ["cp", str(tmp_path / "research_manifest.json"), uri]
    assert s5cmd.call_args.kwargs["timeout"] == 120
    with (
        mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", return_value=_completed(1, "AccessDenied")),
        pytest.raises(ArtifactTransportError, match="research_manifest.json failed.*AccessDenied"),
    ):
        upload_s3_file(ACCESS, tmp_path / "research_manifest.json", uri)
    with (
        mock.patch(
            "coinjoin_pipeline.node.s5client.subprocess.run", side_effect=subprocess.TimeoutExpired("s5cmd", 120)
        ),
        pytest.raises(ArtifactTransportError, match="did not finish in 120 s"),
    ):
        upload_s3_file(ACCESS, tmp_path / "research_manifest.json", uri, timeout=120)


def test_s3_json_reads_an_existing_object_only() -> None:
    uri = "s3://bucket/runs/run-1/research_manifest.json"
    with mock.patch("coinjoin_pipeline.node.s5client.subprocess.run", return_value=_listed(uri + ".old")):
        assert s3_json(ACCESS, uri) is None
    with mock.patch(
        "coinjoin_pipeline.node.s5client.subprocess.run",
        side_effect=[_listed(uri), _completed(0, stdout='{"run_id": "run-1"}')],
    ):
        assert s3_json(ACCESS, uri) == {"run_id": "run-1"}


def test_s3_job_ids_reads_each_listed_record_by_stage() -> None:
    prefix = "s3://bucket/runs/run-1"
    listed = [
        {"key": f"{prefix}/.pbs/blocksci.jobid"},
        {"key": f"{prefix}/.pbs/unified-report.jobid"},
        # ls lists by prefix: a longer key and an empty record are no job IDs.
        {"key": f"{prefix}/.pbs/blocksci.jobid.tmp"},
        {"key": f"{prefix}/.pbs/empty.jobid"},
    ]
    contents = {
        f"{prefix}/.pbs/blocksci.jobid": "7.pbs\n",
        f"{prefix}/.pbs/unified-report.jobid": "8.pbs\n",
        f"{prefix}/.pbs/empty.jobid": "",
    }
    with (
        mock.patch("coinjoin_pipeline.storage.s3.s3_listing", return_value=listed) as listing,
        mock.patch("coinjoin_pipeline.storage.s3.s3_object_exists", return_value=False),
        mock.patch(
            "coinjoin_pipeline.storage.s3.run_s5cmd",
            side_effect=lambda access, command, key: _completed(0, stdout=contents[key]),
        ),
    ):
        assert s3_job_ids(ACCESS, prefix) == {"blocksci": "7.pbs", "unified-report": "8.pbs"}
    listing.assert_called_once_with(ACCESS, f"{prefix}/.pbs/*.jobid")


def test_s3_job_ids_puts_the_driving_job_first() -> None:
    """Its record lies below .pipeline, where the prefix may hold objects before the upload."""
    prefix = "s3://bucket/runs/run-1"
    contents = {
        f"{prefix}/.pipeline/conductor/jobid": "5.pbs\n",
        f"{prefix}/.pbs/blocksci.jobid": "7.pbs\n",
    }
    with (
        mock.patch("coinjoin_pipeline.storage.s3.s3_listing", return_value=[{"key": f"{prefix}/.pbs/blocksci.jobid"}]),
        mock.patch("coinjoin_pipeline.storage.s3.s3_object_exists", return_value=True) as exists,
        mock.patch(
            "coinjoin_pipeline.storage.s3.run_s5cmd",
            side_effect=lambda access, command, key: _completed(0, stdout=contents[key]),
        ),
    ):
        assert list(s3_job_ids(ACCESS, prefix).items()) == [("conductor", "5.pbs"), ("blocksci", "7.pbs")]
    exists.assert_called_once_with(ACCESS, f"{prefix}/.pipeline/conductor/jobid")


def test_the_driving_job_keeps_its_markers_below_dot_pipeline() -> None:
    prefix = "s3://bucket/runs/run-1"
    assert stage_marker_uri(prefix, "conductor", "done") == f"{prefix}/.pipeline/conductor/done"
    assert stage_marker_uri(prefix, "blocksci", "done") == f"{prefix}/.pbs/blocksci.done"


def test_clear_stage_markers_propagates_delete_errors() -> None:
    with (
        mock.patch("coinjoin_pipeline.storage.s3.run_s5cmd", return_value=_completed(1, "AccessDenied")),
        pytest.raises(ArtifactTransportError, match="AccessDenied"),
    ):
        clear_s3_stage_markers(ACCESS, "s3://bucket/runs/run-1", "blocksci")


def test_clear_stage_markers_refuses_a_marker_that_survived() -> None:
    survivor = "s3://bucket/runs/run-1/.pbs/blocksci.done"
    with (
        mock.patch("coinjoin_pipeline.storage.s3.run_s5cmd", return_value=_completed(0)),
        mock.patch("coinjoin_pipeline.storage.s3.s3_listing", return_value=[{"key": survivor}]),
        pytest.raises(ArtifactTransportError, match="still exist"),
    ):
        clear_s3_stage_markers(ACCESS, "s3://bucket/runs/run-1", "blocksci")


def _wait(done: str, failed: str, exists, probe=None, timeout: int = 60) -> None:
    with mock.patch("coinjoin_pipeline.execution.markers.s3_object_exists", side_effect=exists):
        wait_for_s3_marker(
            "stage",
            done,
            failed,
            ACCESS,
            timeout_seconds=timeout,
            poll_interval=0,
            probe=probe,
        )


def test_wait_for_s3_marker_returns_on_done() -> None:
    _wait("s3://b/r/.done", "s3://b/r/.failed", lambda access, uri: uri.endswith(".done"))


@pytest.mark.parametrize("offset", [-30, 0, 30])
def test_marker_and_status_checks_wait_five_minutes_then_stop_at_the_deadline(offset: int) -> None:
    probe = mock.Mock(return_value=PROBE_RUNNING)
    with (
        mock.patch("coinjoin_pipeline.node.polling.random.randint", return_value=offset) as jitter,
        mock.patch.object(markers, "time") as clock,
        mock.patch.object(markers, "s3_object_exists", return_value=False) as exists,
        pytest.raises(ArtifactTransportError, match="Timed out"),
    ):
        clock.monotonic.side_effect = [0, 0, 300 + offset, 345]
        wait_for_s3_marker("stage", "done", "failed", ACCESS, timeout_seconds=345, probe=probe)

    assert jitter.call_args_list == [mock.call(-30, 30)] * 2
    assert clock.sleep.call_args_list == [mock.call(300 + offset), mock.call(45 - offset)]
    assert exists.call_args_list == [mock.call(ACCESS, "failed"), mock.call(ACCESS, "done")] * 3
    assert probe.call_count == 3


def test_wait_for_s3_marker_raises_on_failed_marker() -> None:
    # The run failed itself; the job driving it must not drive it again.
    with pytest.raises(RunFailedError, match="stage failed"):
        _wait(
            "s3://b/r/.done",
            "s3://b/r/.failed",
            lambda access, uri: uri.endswith(".failed"),
        )


def test_wait_for_s3_marker_outlasts_a_short_s3_outage() -> None:
    outage = [ArtifactTransportError("s5cmd ls: connection reset")] * 3

    def exists(access, uri: str) -> bool:
        if outage:
            raise outage.pop()
        return uri.endswith(".done")

    _wait("s3://b/r/.done", "s3://b/r/.failed", exists)
    assert not outage


@pytest.mark.parametrize("running", [True, False])
def test_s3_retry_checks_at_the_execution_or_scheduling_deadline(running) -> None:
    now = 0
    reads = []

    def sleep(seconds):
        nonlocal now
        now += seconds

    def list_marker(command, **_kwargs):
        uri = command[-1]
        if uri == "failed":
            reads.append(now)
        if 3540 <= now < 3550:
            return _completed(1, stderr="S3 unavailable")
        return _listed("done") if uri == "done" and now >= 3660 else _listed()

    with (
        mock.patch.object(markers, "time") as clock,
        mock.patch.object(markers, "poll_delay", return_value=295),
        mock.patch.object(subprocess, "run", side_effect=list_marker),
        pytest.raises(ArtifactTransportError, match="Timed out"),
    ):
        clock.monotonic.side_effect = lambda: now
        clock.sleep.side_effect = sleep
        wait_for_s3_marker(
            "stage", "done", "failed", ACCESS, timeout_seconds=3600, start_timeout_seconds=3600,
            probe=lambda: PROBE_RUNNING if running else PROBE_QUEUED,
        )
    assert reads[-2:] == [3540, 3600]


@pytest.mark.parametrize("slow_reply", [False, True])
@pytest.mark.parametrize("uploaded", ["00:05:44", "00:05:45", "00:05:46", None])
def test_s3_outage_across_execution_deadline_checks_when_the_marker_was_written(uploaded, slow_reply) -> None:
    now = 0
    waits = []

    def sleep(seconds):
        nonlocal now
        assert seconds > 0
        waits.append(seconds)
        now += seconds

    items = [{"key": "done.bak", "last_modified": "1970-01-01T00:01:00Z"}]
    if uploaded:
        items.append({"key": "done", "last_modified": f"1970-01-01T{uploaded}Z"})

    def list_marker(command, **_kwargs):
        nonlocal now
        if now == 300 or (now == 345 and not slow_reply):
            return _completed(1, stderr="S3 unavailable")
        if now < 345 or command[-1] == "failed":
            return _listed()
        if slow_reply:
            now += 2
        return _completed(0, stdout="\n".join(map(json.dumps, items)))

    with (
        mock.patch.object(markers, "time") as clock,
        mock.patch.object(markers, "poll_delay", return_value=300),
        mock.patch.object(subprocess, "run", side_effect=list_marker) as listing,
    ):
        clock.monotonic.side_effect = clock.time.side_effect = lambda: now
        clock.sleep.side_effect = sleep
        if uploaded in ("00:05:44", "00:05:45"):
            wait_for_s3_marker("stage", "done", "failed", ACCESS, timeout_seconds=345, probe=lambda: PROBE_RUNNING)
        else:
            with pytest.raises(ArtifactTransportError, match="Timed out"):
                wait_for_s3_marker("stage", "done", "failed", ACCESS, timeout_seconds=345, probe=lambda: PROBE_RUNNING)
    assert waits == ([300, 45] if slow_reply else [300, 45, 300])
    assert [call.args[0][-1] for call in listing.call_args_list].count("done") == 2


@pytest.mark.parametrize("stamp", [None, "invalid", "1970-01-01T00:05:44"])
def test_unverifiable_completion_after_an_outage_is_a_storage_error(stamp):
    with (
        mock.patch.object(markers, "time") as clock,
        mock.patch.object(markers, "s3_listing", return_value=[{"key": "done", "last_modified": stamp}]),
        pytest.raises(ArtifactTransportError, match="Cannot verify S3 marker time") as raised,
    ):
        clock.monotonic.return_value = clock.time.return_value = 347
        markers._done_marker(ACCESS, "done", 345)
    assert not isinstance(raised.value, RunFailedError)


def test_wait_for_s3_marker_gives_up_when_s3_stays_down(monkeypatch) -> None:
    monkeypatch.setattr(markers, "S3_OUTAGE_TOLERANCE_SECONDS", 0)

    def exists(access, uri: str) -> bool:
        raise ArtifactTransportError("s5cmd ls: connection reset")

    with pytest.raises(ArtifactTransportError, match="connection reset") as raised:
        _wait("s3://b/r/.done", "s3://b/r/.failed", exists)
    assert not isinstance(raised.value, RunFailedError)


def test_wait_for_s3_marker_times_out() -> None:
    with pytest.raises(ArtifactTransportError, match="Timed out"):
        _wait("s3://b/r/.done", "s3://b/r/.failed", lambda access, uri: False, timeout=0)


def test_wait_for_s3_marker_raises_after_terminal_probe_grace_cycle() -> None:
    probe_calls = []

    def probe() -> str:
        probe_calls.append("probe")
        return PROBE_TERMINAL

    with pytest.raises(ArtifactTransportError, match="ended without marker"):
        _wait("s3://b/r/.done", "s3://b/r/.failed", lambda access, uri: False, probe=probe)
    assert probe_calls == ["probe"]  # one grace cycle after the terminal report


def test_wait_for_s3_marker_extends_start_deadline_while_job_queued() -> None:
    # Queue time does not consume the execution budget.
    outcomes = iter([False, False, True])

    def exists(access, uri) -> bool:
        return uri.endswith(".done") and next(outcomes)

    _wait(
        "s3://b/r/.done",
        "s3://b/r/.failed",
        exists,
        probe=lambda: PROBE_QUEUED,
        timeout=0,
    )


def test_wait_for_s3_marker_enforces_explicit_queued_start_deadline() -> None:
    with (
        mock.patch("coinjoin_pipeline.execution.markers.s3_object_exists", return_value=False),
        pytest.raises(ArtifactTransportError, match="Timed out"),
    ):
        wait_for_s3_marker(
            "stage",
            "s3://b/r/.done",
            "s3://b/r/.failed",
            ACCESS,
            timeout_seconds=60,
            start_timeout_seconds=0,
            poll_interval=0,
            probe=lambda: PROBE_QUEUED,
        )


def test_wait_for_s3_marker_does_not_extend_running_deadline() -> None:
    with pytest.raises(ArtifactTransportError, match="Timed out"):
        _wait(
            "s3://b/r/.done",
            "s3://b/r/.failed",
            lambda access, uri: False,
            probe=lambda: PROBE_RUNNING,
            timeout=0,
        )


def test_wait_for_s3_marker_keeps_polling_on_unknown_probe() -> None:
    reports = iter([PROBE_UNKNOWN, PROBE_RUNNING, PROBE_TERMINAL])
    outcomes = iter([False, False, False, False, False, False, False, True])

    def exists(access, uri) -> bool:
        return next(outcomes)

    _wait("s3://b/r/.done", "s3://b/r/.failed", exists, probe=lambda: next(reports))


def test_wait_for_s3_marker_survives_transient_spawn_failure() -> None:
    outcomes = iter([BlockingIOError(errno.EAGAIN, "Resource temporarily unavailable"), False, True])

    def exists(access, uri) -> bool:
        outcome = next(outcomes)
        if isinstance(outcome, OSError):
            raise outcome
        return uri.endswith(".done") and outcome

    _wait("s3://b/r/.done", "s3://b/r/.failed", exists)


def test_wait_for_s3_marker_survives_transient_probe_failure() -> None:
    reports = iter([OSError(errno.ENOMEM, "Cannot allocate memory"), PROBE_RUNNING])
    outcomes = iter([False, False, False, False, False, True])

    def probe() -> str:
        report = next(reports)
        if isinstance(report, OSError):
            raise report
        return report

    _wait("s3://b/r/.done", "s3://b/r/.failed", lambda access, uri: next(outcomes), probe=probe)


def test_wait_for_s3_marker_times_out_during_transient_spawn_failures() -> None:
    def exists(access, uri) -> bool:
        raise BlockingIOError(errno.EAGAIN, "Resource temporarily unavailable")

    with pytest.raises(ArtifactTransportError, match="Timed out"):
        _wait("s3://b/r/.done", "s3://b/r/.failed", exists, timeout=0)


def test_wait_for_s3_marker_propagates_other_os_errors() -> None:
    def exists(access, uri) -> bool:
        raise PermissionError(errno.EACCES, "Permission denied")

    with pytest.raises(PermissionError):
        _wait("s3://b/r/.done", "s3://b/r/.failed", exists)
