"""emulation_retries: a failed S3 emulation runs again under the same run ID, its artifacts archived."""

import subprocess
from pathlib import Path
from unittest import mock

import pytest
from test_s3_temporary_secret import emulation_args

from coinjoin_pipeline.execution import kubernetes, s3_emulation_retry, s3_workflow
from coinjoin_pipeline.option_rules import cross_option_errors as configuration_errors
from coinjoin_pipeline.storage.s3 import ArtifactTransportError, S3Access

PREFIX = "s3://bucket/runs/run-1"
ACCESS = S3Access("https://s3.example.invalid", "/credentials", "coinjoin")
OK = subprocess.CompletedProcess([], 0, "", "")


def full_run(tmp_path: Path, retries: int):
    return emulation_args(
        tmp_path, {"action": "full-run", "driver": "kubernetes", "artifacts.backend": "s3", "emulation_retries": retries}
    )


def run_attempts(args, outcomes: list[Exception | None]):
    """Drive run_emulation_attempts with one wait outcome per attempt; return the mocks."""
    launch, prepare = mock.Mock(), mock.Mock()
    wait = mock.Mock(side_effect=outcomes)
    with (
        mock.patch.object(s3_workflow, "run_s3_kubernetes_emulation", launch),
        mock.patch.object(s3_workflow, "wait_for_emulation_upload", wait),
        mock.patch.object(s3_workflow, "prepare_emulation_retry", prepare),
    ):
        s3_workflow.run_emulation_attempts(args, PREFIX, ACCESS)
    return launch, wait, prepare


def test_without_retries_a_failed_emulation_ends_the_run(tmp_path: Path) -> None:
    with pytest.raises(ArtifactTransportError, match="upload failed"):
        run_attempts(full_run(tmp_path, 0), [ArtifactTransportError("upload failed")])


def test_a_failed_attempt_is_archived_and_the_emulation_runs_again(tmp_path: Path) -> None:
    args = full_run(tmp_path, 2)
    launch, wait, prepare = run_attempts(args, [ArtifactTransportError("first"), ArtifactTransportError("second"), None])
    assert launch.call_count == wait.call_count == 3
    assert [call.kwargs["failed_attempt"] for call in prepare.call_args_list] == [1, 2]


def test_a_successful_first_attempt_needs_no_retry(tmp_path: Path) -> None:
    launch, _, prepare = run_attempts(full_run(tmp_path, 3), [None])
    assert launch.call_count == 1
    prepare.assert_not_called()


def test_the_last_failure_is_raised_once_the_retries_are_used(tmp_path: Path) -> None:
    with pytest.raises(ArtifactTransportError, match="second"):
        run_attempts(full_run(tmp_path, 1), [ArtifactTransportError("first"), ArtifactTransportError("second")])


def test_a_job_that_cannot_be_created_is_not_retried(tmp_path: Path) -> None:
    args = full_run(tmp_path, 3)
    with (
        mock.patch.object(s3_workflow, "run_s3_kubernetes_emulation", side_effect=RuntimeError("apply failed")),
        mock.patch.object(s3_workflow, "prepare_emulation_retry") as prepare,
        pytest.raises(RuntimeError, match="apply failed"),
    ):
        s3_workflow.run_emulation_attempts(args, PREFIX, ACCESS)
    prepare.assert_not_called()


def test_retries_apply_only_to_the_s3_emulation(tmp_path: Path) -> None:
    assert not configuration_errors(full_run(tmp_path, 2))
    local = emulation_args(tmp_path, {"action": "full-run", "emulation_retries": 2})
    assert any("emulation_retries applies only" in error for error in configuration_errors(local))
    emulate = emulation_args(
        tmp_path, {"action": "emulate", "driver": "kubernetes", "artifacts.backend": "s3", "emulation_retries": 1}
    )
    assert "emulation_retries is not supported for emulate" in configuration_errors(emulate)


def listing(*keys: str) -> list[dict[str, object]]:
    return [{"key": f"{PREFIX}/{key}"} for key in keys]


def test_archiving_moves_everything_but_the_staged_exporters_and_the_launch_record() -> None:
    before = listing(
        ".pipeline/exporters/worker.py",
        ".pipeline/attempts/1/.k8s/upload.failed",
        "research_manifest.json",
        ".k8s/upload.failed",
        "coinjoin_emulator_data/data/wallet.log",
        "stray.txt",
    )
    with (
        mock.patch.object(s3_emulation_retry, "s3_listing", side_effect=[before, before[:3]]),
        mock.patch.object(s3_emulation_retry, "run_s5cmd", return_value=OK) as s5cmd,
    ):
        s3_emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 2)
    destination = f"{PREFIX}/.pipeline/attempts/2"
    assert [call.args[1:] for call in s5cmd.call_args_list] == [
        ("mv", f"{PREFIX}/.k8s/*", f"{destination}/.k8s/"),
        ("mv", f"{PREFIX}/coinjoin_emulator_data/*", f"{destination}/coinjoin_emulator_data/"),
        ("mv", f"{PREFIX}/stray.txt", f"{destination}/stray.txt"),
    ]


def test_archiving_reads_directory_rows_of_a_flat_listing() -> None:
    rows = listing(".pipeline/", "research_manifest.json", ".k8s/")
    with (
        mock.patch.object(s3_emulation_retry, "s3_listing", side_effect=[rows, rows[:2]]),
        mock.patch.object(s3_emulation_retry, "run_s5cmd", return_value=OK) as s5cmd,
    ):
        s3_emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)
    assert s5cmd.call_args.args[1:] == ("mv", f"{PREFIX}/.k8s/*", f"{PREFIX}/.pipeline/attempts/1/.k8s/")


def test_an_attempt_left_in_the_prefix_stops_the_retry() -> None:
    left = listing(".k8s/upload.failed")
    with (
        mock.patch.object(s3_emulation_retry, "s3_listing", side_effect=[left, left]),
        mock.patch.object(s3_emulation_retry, "run_s5cmd", return_value=OK),
        pytest.raises(ArtifactTransportError, match=r"still holds \.k8s after archiving attempt 1"),
    ):
        s3_emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)


def test_a_failed_move_stops_the_retry() -> None:
    refused = subprocess.CompletedProcess([], 1, "", "AccessDenied")
    with (
        mock.patch.object(s3_emulation_retry, "s3_listing", return_value=listing(".k8s/upload.failed")),
        mock.patch.object(s3_emulation_retry, "run_s5cmd", return_value=refused),
        pytest.raises(ArtifactTransportError, match="AccessDenied"),
    ):
        s3_emulation_retry.archive_failed_attempt(ACCESS, PREFIX, 1)


def test_the_retry_deletes_the_run_objects_and_waits_before_archiving(tmp_path: Path) -> None:
    args = full_run(tmp_path, 1)
    order = mock.Mock()
    with (
        mock.patch.object(s3_emulation_retry, "delete_s3_emulation_run_resources", order.delete),
        mock.patch.object(s3_emulation_retry, "wait_until_run_id_unused", order.wait),
        mock.patch.object(s3_emulation_retry, "archive_failed_attempt", order.archive),
    ):
        s3_emulation_retry.prepare_emulation_retry(args, PREFIX, ACCESS, failed_attempt=1)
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
