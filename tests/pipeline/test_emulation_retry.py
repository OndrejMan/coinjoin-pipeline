"""emulation_retries: a failed S3 emulation runs again under the same run ID, its artifacts archived."""

import subprocess
from pathlib import Path
from unittest import mock

import pytest
from test_s3_temporary_secret import emulation_args

from coinjoin_pipeline.execution import kubernetes
from coinjoin_pipeline.execution import emulation_retry
from coinjoin_pipeline.execution import emulation_drive, quota_admission
from coinjoin_pipeline.execution.markers import RunFailedError
from coinjoin_pipeline.option_rules import cross_option_errors as configuration_errors
from coinjoin_pipeline.storage.s3 import ArtifactTransportError, S3Access

PREFIX = "s3://bucket/runs/run-1"
ACCESS = S3Access("https://s3.example.invalid", "/credentials", "coinjoin")
OK = subprocess.CompletedProcess([], 0, "", "")


def full_run(tmp_path: Path, retries: int):
    return emulation_args(
        tmp_path,
        {"action": "full-run", "emulation_retries": retries},
    )


ACTIVE = {"status": {"active": 1}}


class Run:
    """The records drive_emulation reads and the effects of what it calls, in place of S3 and Kubernetes."""

    def __init__(self, *, upload=None, job=None, submitted=0, waits=(), staged=True, failures=()):
        self.upload, self.job, self.submitted, self.staged = upload, job, submitted, staged
        self.waits = list(waits)
        self.started: list[int] = []
        self.prepared: list[int | str] = []
        self.failures = iter(failures)
        self.receipts: dict[str, str] = {}
        self.launch_error: Exception | None = None

    def launch(self, _args):
        if self.launch_error:
            raise self.launch_error
        self.job, self.upload = ACTIVE, None

    def record(self, _access, _prefix, attempt):
        self.submitted = attempt
        self.started.append(attempt)

    def wait(self, _args, _prefix, _access):
        outcome = self.waits.pop(0)
        if outcome is None:
            self.upload = "done"
            return
        # The wait deletes the failed Job after collecting its diagnostics.
        self.job, self.upload = None, "failed"
        raise outcome

    def prepare(self, _args, _prefix, _access, failed_attempt):
        self.prepared.append(failed_attempt)
        self.job = self.upload = None

    def drive(self, args, *, cluster=None):
        with (
            mock.patch.object(
                quota_admission, "kubectl", side_effect=cluster,
                return_value=subprocess.CompletedProcess([], 0, '{"items":[]}', ""),
            ),
            mock.patch.object(emulation_drive, "marker_state", side_effect=lambda *_: self.upload),
            mock.patch.object(emulation_drive, "s3_text", side_effect=lambda *_: next(self.failures, "failed\n")),
            mock.patch.object(emulation_drive, "write_s3_text", side_effect=lambda _, v, k: self.receipts.update({k: v})),
            mock.patch.object(emulation_drive, "emulation_job", side_effect=lambda _args: self.job),
            mock.patch.object(emulation_drive, "submitted_emulation_attempt", side_effect=lambda *_: self.submitted),
            mock.patch.object(emulation_drive, "record_emulation_attempt", self.record),
            mock.patch.object(emulation_drive, "run_kubernetes_emulation", self.launch),
            mock.patch.object(emulation_drive, "wait_for_emulation_upload", self.wait),
            mock.patch.object(emulation_drive, "prepare_emulation_retry", self.prepare),
            mock.patch.object(
                emulation_drive,
                "staged_exporters_state",
                side_effect=lambda *_: ("complete" if self.staged else "missing", []),
            ),
        ):
            emulation_drive.drive_emulation(args, PREFIX, ACCESS)
        return self


def test_a_new_run_starts_its_emulation_and_records_the_attempt(tmp_path: Path) -> None:
    run = Run(waits=[None]).drive(full_run(tmp_path, 3))
    assert run.started == [1]
    assert run.prepared == []


def test_without_retries_a_failed_emulation_ends_the_run(tmp_path: Path) -> None:
    run = Run(waits=[ArtifactTransportError("upload failed")])
    with pytest.raises(RunFailedError, match="upload failed"):
        run.drive(full_run(tmp_path, 0))
    assert run.started == [1]
    assert run.prepared == []


def test_a_failed_attempt_is_archived_and_the_emulation_runs_again(tmp_path: Path) -> None:
    waits = [ArtifactTransportError("first"), ArtifactTransportError("second"), None]
    run = Run(waits=waits).drive(full_run(tmp_path, 2))
    assert run.started == [1, 2, 3]
    assert run.prepared == [1, 2]


def test_the_last_failure_is_raised_once_the_retries_are_used(tmp_path: Path) -> None:
    run = Run(waits=[ArtifactTransportError("first"), ArtifactTransportError("second")])
    with pytest.raises(RunFailedError, match="second"):
        run.drive(full_run(tmp_path, 1))
    assert run.started == [1, 2]


def test_a_job_that_cannot_be_created_is_not_retried(tmp_path: Path) -> None:
    run = Run()
    run.launch_error = RuntimeError("apply failed")
    with pytest.raises(RuntimeError, match="apply failed"):
        run.drive(full_run(tmp_path, 3))
    assert run.started == run.prepared == []


def test_a_continued_run_waits_for_its_active_emulation_without_starting_one(tmp_path: Path) -> None:
    run = Run(job=ACTIVE, submitted=1, waits=[None]).drive(full_run(tmp_path, 0))
    assert run.started == []


def test_an_active_job_nobody_recorded_is_adopted(tmp_path: Path) -> None:
    """The conductor died between kubectl apply and the attempt record."""
    run = Run(job=ACTIVE, submitted=0, waits=[None]).drive(full_run(tmp_path, 0))
    assert run.started == []


@pytest.mark.parametrize(
    ("upload", "job"),
    [("failed", None), (None, None), (None, {"status": {"succeeded": 1}})],
    ids=["failed-marker", "job-gone", "job-ended-without-marker"],
)
def test_a_continued_run_retries_the_attempt_its_previous_conductor_left_failed_or_lost(tmp_path, upload, job) -> None:
    """The count survives the conductor: attempt 1 is on record, so the retry is attempt 2 of 2."""
    run = Run(upload=upload, job=job, submitted=1, waits=[None]).drive(full_run(tmp_path, 1))
    assert run.prepared == [1]
    assert run.started == [2]


def test_a_continued_run_does_not_exceed_the_retries_its_previous_conductors_used(tmp_path: Path) -> None:
    run = Run(upload="failed", submitted=2)
    with pytest.raises(ArtifactTransportError, match="emulation of run run-1 failed"):
        run.drive(full_run(tmp_path, 1))
    assert run.started == run.prepared == []


@pytest.mark.parametrize(
    ("upload", "job", "submitted", "message"),
    [
        ("failed", None, 1, "emulation of run run-1 failed"),
        # A failed marker without an attempt record is still an attempt that ran.
        ("failed", None, 0, "emulation of run run-1 failed"),
        (None, None, 1, "is gone without an upload marker"),
        (None, {"status": {"succeeded": 1}}, 1, r"ended \(done\) without an upload marker"),
    ],
)
def test_without_retries_a_run_whose_emulation_left_nothing_is_refused(tmp_path, upload, job, submitted, message):
    run = Run(upload=upload, job=job, submitted=submitted)
    with pytest.raises(RuntimeError, match=message):
        run.drive(full_run(tmp_path, 0))
    assert run.started == run.prepared == []


def test_a_prefix_that_was_never_staged_starts_no_emulation(tmp_path: Path) -> None:
    """A mistyped run ID with --resume-run must not create a run."""
    run = Run(staged=False)
    with pytest.raises(RuntimeError, match="was never prepared"):
        run.drive(full_run(tmp_path, 0))
    assert run.started == []


@pytest.mark.parametrize(
    "state",
    [{}, {"job": ACTIVE, "submitted": 1}, {"upload": "failed", "submitted": 1}],
    ids=["new", "active", "failed"],
)
def test_a_dry_run_starts_waits_for_and_archives_nothing(tmp_path: Path, state) -> None:
    args = emulation_args(
        tmp_path,
        {
            "action": "full-run",
            "emulation_retries": 1,
            "dry_run": True,
        },
    )
    run = Run(**state).drive(args)
    assert run.started == run.prepared == []
    assert run.waits == []


def test_the_attempt_record_is_one_number_below_dot_pipeline(tmp_path: Path) -> None:
    uploaded = {}

    def upload(_access, text, uri):
        uploaded[uri] = text

    with mock.patch.object(emulation_drive, "write_s3_text", upload):
        emulation_drive.record_emulation_attempt(ACCESS, PREFIX, 2)
    assert uploaded == {f"{PREFIX}/.pipeline/conductor/emulation-attempt": "2\n"}
    for stored, expected in (("2\n", 2), ("", None), ("two", None)):
        with mock.patch.object(emulation_drive, "s3_text", return_value=stored):
            if expected is None:
                with pytest.raises(ArtifactTransportError, match="cannot read the emulation attempt"):
                    emulation_drive.submitted_emulation_attempt(ACCESS, PREFIX)
            else:
                assert emulation_drive.submitted_emulation_attempt(ACCESS, PREFIX) == expected
    with mock.patch.object(emulation_drive, "s3_text", return_value=None):
        assert emulation_drive.submitted_emulation_attempt(ACCESS, PREFIX) == 0


def test_retries_apply_only_to_the_s3_emulation(tmp_path: Path) -> None:
    assert not configuration_errors(full_run(tmp_path, 2))
    reanalysis = emulation_args(tmp_path, {"action": "pbs-from-s3", "stages.analysis": True, "emulation_retries": 2})
    assert any("emulation_retries applies only" in error for error in configuration_errors(reanalysis))
    emulate = emulation_args(
        tmp_path, {"action": "emulate", "emulation_retries": 1}
    )
    assert "emulation_retries is not supported for emulate" in configuration_errors(emulate)


def listing(*keys: str) -> list[dict[str, object]]:
    return [{"key": f"{PREFIX}/{key}"} for key in keys]


def test_archiving_keeps_the_staged_exporters_launch_record_and_lab_metadata() -> None:
    before = listing(
        ".pipeline/exporters/worker.py",
        ".pipeline/attempts/1/.k8s/upload.failed",
        "research_manifest.json",
        ".lab/run.json",
        ".k8s/upload.failed",
        "coinjoin_emulator_data/data/wallet.log",
        "stray.txt",
    )
    with (
        mock.patch.object(emulation_retry, "s3_listing", side_effect=[before, before[:4]]),
        mock.patch.object(emulation_retry, "run_s5cmd", return_value=OK) as s5cmd,
    ):
        emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 2)
    destination = f"{PREFIX}/.pipeline/attempts/2"
    assert [call.args[1:] for call in s5cmd.call_args_list] == [
        ("mv", f"{PREFIX}/.k8s/*", f"{destination}/.k8s/"),
        ("mv", f"{PREFIX}/coinjoin_emulator_data/*", f"{destination}/coinjoin_emulator_data/"),
        ("mv", f"{PREFIX}/stray.txt", f"{destination}/stray.txt"),
    ]


def test_archiving_reads_directory_rows_of_a_flat_listing() -> None:
    rows = listing(".pipeline/", "research_manifest.json", ".k8s/")
    with (
        mock.patch.object(emulation_retry, "s3_listing", side_effect=[rows, rows[:2]]),
        mock.patch.object(emulation_retry, "run_s5cmd", return_value=OK) as s5cmd,
    ):
        emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)
    assert s5cmd.call_args.args[1:] == ("mv", f"{PREFIX}/.k8s/*", f"{PREFIX}/.pipeline/attempts/1/.k8s/")


def test_an_attempt_left_in_the_prefix_stops_the_retry() -> None:
    left = listing(".k8s/upload.failed")
    with (
        mock.patch.object(emulation_retry, "s3_listing", side_effect=[left, left]),
        mock.patch.object(emulation_retry, "run_s5cmd", return_value=OK),
        pytest.raises(ArtifactTransportError, match=r"still holds \.k8s after archiving attempt 1"),
    ):
        emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)


def test_a_failed_move_stops_the_retry() -> None:
    refused = subprocess.CompletedProcess([], 1, "", "AccessDenied")
    with (
        mock.patch.object(emulation_retry, "s3_listing", return_value=listing(".k8s/upload.failed")),
        mock.patch.object(emulation_retry, "run_s5cmd", return_value=refused),
        pytest.raises(ArtifactTransportError, match="AccessDenied"),
    ):
        emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)


def test_the_retry_deletes_the_run_objects_and_waits_before_archiving(tmp_path: Path) -> None:
    args = full_run(tmp_path, 1)
    order = mock.Mock()
    with (
        mock.patch.object(emulation_retry, "delete_emulation_run_resources", order.delete),
        mock.patch.object(emulation_retry, "wait_until_run_id_unused", order.wait),
        mock.patch.object(emulation_retry, "archive_failed_attempt", order.archive),
    ):
        emulation_retry.prepare_emulation_retry(args.experiment, PREFIX, ACCESS, failed_attempt=1)
    assert [call[0] for call in order.mock_calls] == ["delete", "wait", "archive"]
    assert order.delete.call_args.kwargs == {"temporary_secret": True}
    assert order.delete.call_args.args[2] == "app.kubernetes.io/name=coinjoin-s3,coinjoin.run-id=run-1,!coinjoin.owner"
    assert order.wait.call_args.kwargs == {"secrets": True}
    order.archive.assert_called_once_with(ACCESS, PREFIX, 1)


def test_the_wait_lists_services_and_returns_once_nothing_carries_the_run_id(tmp_path: Path) -> None:
    busy = subprocess.CompletedProcess([], 0, "pod/btc-node-run-1\nservice/btc-node-run-1\n", "")
    with (
        mock.patch.object(kubernetes.subprocess, "run", side_effect=[busy, OK]) as run,
        mock.patch.object(kubernetes.time, "sleep") as sleep,
    ):
        kubernetes.wait_until_run_id_unused(tmp_path / "kubeconfig", "shared-ns", "run-1", secrets=True)
    assert run.call_args.args[0][5:7] == ["get", "jobs.batch,pods,services,secrets"]
    sleep.assert_called_once()


def test_cleanup_rechecks_back_off_and_respect_the_remaining_time(tmp_path: Path) -> None:
    busy = subprocess.CompletedProcess([], 0, "pod/old\n", "")
    with (
        mock.patch.object(kubernetes.subprocess, "run", side_effect=[busy] * 6 + [OK]),
        mock.patch.object(kubernetes.time, "monotonic", side_effect=[0, 0, 5, 15, 35, 75, 135]),
        mock.patch.object(kubernetes.time, "sleep") as pause,
    ):
        kubernetes.wait_until_run_id_unused(
            tmp_path / "kubeconfig", "shared-ns", "run-1", secrets=True, timeout_seconds=142
        )
    assert [call.args[0] for call in pause.call_args_list] == [5, 10, 20, 40, 60, 7]


def test_the_wait_gives_up_at_its_deadline(tmp_path: Path) -> None:
    busy = subprocess.CompletedProcess([], 0, "pod/btc-node-run-1\n", "")
    with (
        mock.patch.object(kubernetes.subprocess, "run", return_value=busy),
        pytest.raises(RuntimeError, match="still in namespace shared-ns .*pod/btc-node-run-1"),
    ):
        kubernetes.wait_until_run_id_unused(
            tmp_path / "kubeconfig", "shared-ns", "run-1", secrets=False, timeout_seconds=0
        )


def test_a_refused_listing_ends_the_wait_at_once(tmp_path: Path) -> None:
    refused = subprocess.CompletedProcess([], 1, "", 'services is forbidden: User "x" cannot list')
    with (
        mock.patch.object(kubernetes.subprocess, "run", return_value=refused),
        mock.patch.object(kubernetes.time, "sleep") as sleep,
        pytest.raises(RuntimeError, match="cannot list the objects of run run-1"),
    ):
        kubernetes.wait_until_run_id_unused(tmp_path / "kubeconfig", "shared-ns", "run-1", secrets=False)
    sleep.assert_not_called()
