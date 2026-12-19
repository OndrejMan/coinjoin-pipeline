"""S3 marker waiting and best-effort PBS cancellation for one S3 run."""

from __future__ import annotations

import errno
import re
import sys
import time
from collections.abc import Callable
from datetime import datetime

from coinjoin_pipeline.execution.pbs.submission import pbs_job_probe, qdel_pbs_job
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.pbs_settings import pbs_wait_timeout
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_TERMINAL
from coinjoin_pipeline.node.polling import poll_delay
from coinjoin_pipeline.storage.s3 import ArtifactTransportError, S3Access, s3_listing, s3_object_exists, stage_marker_uri

S3_POLL_INTERVAL_SECONDS = 5 * 60
# A frontend at its per-user task limit (MetaCentrum caps user cgroups at pids.max)
# briefly cannot spawn s5cmd or kubectl; that says nothing about the remote stage.
TRANSIENT_SPAWN_ERRNOS = frozenset({errno.EAGAIN, errno.ENOMEM, errno.EMFILE, errno.ENFILE})
# How long the S3 endpoint may keep failing one wait's reads before the wait gives up. An
# outage says nothing about the stage, which goes on and uploads its marker meanwhile.
S3_OUTAGE_TOLERANCE_SECONDS = 15 * 60


class RunFailedError(ArtifactTransportError):
    """A stage or the emulation reported its own failure: the run failed, and driving it again changes nothing.

    Every other error that stops the job driving a run is the infrastructure's (S3,
    Kubernetes, PBS), after which that job may drive the run again (``conductor.sh``),
    unless it is the run's setup (``is_setup_error``).
    """


class RunSetupError(RuntimeError):
    """What the run needs on the node that drives it is missing: its kubeconfig, its scenario, a kubectl.

    Driving the run again changes nothing until the user fixes it, so the job that drives
    the run fails it at once instead of trying again.
    """


#: What Kubernetes and PBS answer when the run's setup is wrong rather than they are down:
#: credentials they reject, RBAC that denies the run, a namespace or queue that does not
#: exist, a resource request the queue never grants. A quota that is full for now is not one.
SETUP_REFUSALS = re.compile(
    r"\(Unauthorized\)|You must be logged in to the server|cannot \w+ resource"
    r'|namespaces "[^"]*" not found|Unknown queue|Illegal attribute or resource value'
    r"|exceeds queue resource limits|violates queue and/or server resource limits"
)


def is_setup_error(error: BaseException) -> bool:
    """Whether the error is the run's setup, which another drive would only repeat."""
    return isinstance(error, RunSetupError) or bool(SETUP_REFUSALS.search(str(error)))


def _done_marker(access: S3Access, uri: str, recovery_deadline: float | None) -> bool:
    """After an outage spanning the execution deadline, only accept a timely upload."""
    if recovery_deadline is None:
        return s3_object_exists(access, uri)

    # A retry started on time can finish after the deadline. Keep the metadata
    # from that same listing so no second request can race the first.
    for item in s3_listing(access, uri):
        if item.get("key") != uri:
            continue
        now = time.monotonic()
        if now <= recovery_deadline:
            return True
        cutoff = time.time() - (now - recovery_deadline)
        try:
            uploaded = datetime.fromisoformat(str(item.get("last_modified")).replace("Z", "+00:00"))
            if uploaded.tzinfo is None:
                raise ValueError("missing time zone")
        except ValueError as error:
            raise ArtifactTransportError(f"Cannot verify S3 marker time for {uri}") from error
        return uploaded.timestamp() <= cutoff
    return False


def wait_for_s3_marker(
    stage: str,
    done_uri: str,
    failed_uri: str,
    access: S3Access,
    *,
    timeout_seconds: int,
    start_timeout_seconds: int | None = None,
    poll_interval: int = S3_POLL_INTERVAL_SECONDS,
    probe: Callable[[], str] | None = None,
) -> None:
    """Block until the stage uploads its S3 marker, with probe and deadline fallbacks.

    ``probe`` reports remote state (``PROBE_QUEUED``/``PROBE_RUNNING``/
    ``PROBE_TERMINAL``/``PROBE_UNKNOWN``). Queue time may extend the start
    deadline when ``start_timeout_seconds`` is omitted (the PBS queueing
    contract), but callers can supply a finite scheduling deadline. The
    execution deadline starts once the job is observed running and is never
    extended. After a terminal report one extra poll cycle runs so a marker
    upload that races the probe still wins. Reads S3 cannot answer are tried
    again for up to ``S3_OUTAGE_TOLERANCE_SECONDS`` in a row.
    """
    start_budget = timeout_seconds if start_timeout_seconds is None else start_timeout_seconds
    start_deadline = time.monotonic() + start_budget
    execution_deadline: float | None = None
    terminal_seen = False
    outage_since: float | None = None
    while True:
        deadline = execution_deadline if execution_deadline is not None else start_deadline
        try:
            failed = s3_object_exists(access, failed_uri)
            done = not failed and _done_marker(access, done_uri, execution_deadline if outage_since is not None else None)
            # Not probed during the grace cycle: the terminal report already landed.
            probe_state = probe() if probe is not None and not terminal_seen and not (failed or done) else None
        except OSError as error:
            if error.errno not in TRANSIENT_SPAWN_ERRNOS:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ArtifactTransportError(f"Timed out waiting for S3 stage marker: {stage} ({done_uri})") from error
            delay = min(poll_delay(poll_interval), remaining)
            print(f"[WARN] {stage} poll could not run ({error}); retrying in {delay:g}s", file=sys.stderr)
            time.sleep(delay)
            continue
        except ArtifactTransportError as error:
            now = time.monotonic()
            outage_since = now if outage_since is None else outage_since
            remaining = S3_OUTAGE_TOLERANCE_SECONDS - (now - outage_since)
            if remaining <= 0:
                raise
            # Try at the deadline even after a failed read. If S3 is still down
            # then, keep the outage budget without spinning on an expired timer.
            if now < deadline:
                remaining = min(remaining, deadline - now)
            delay = min(poll_delay(poll_interval), remaining)
            print(f"[WARN] {stage}: S3 did not answer ({error}); retrying in {delay:g}s", file=sys.stderr)
            time.sleep(delay)
            continue
        outage_since = None
        if failed:
            raise RunFailedError(f"S3-compatible stage failed: {stage} (marker {failed_uri})")
        if done:
            return
        now = time.monotonic()
        if probe_state == PROBE_RUNNING and execution_deadline is None:
            deadline = execution_deadline = now + timeout_seconds
        if now >= deadline:
            if execution_deadline is not None or probe_state != PROBE_QUEUED or start_timeout_seconds is not None:
                raise ArtifactTransportError(f"Timed out waiting for S3 stage marker: {stage} ({done_uri})")
            # Shared-cluster queue time must not consume the execution budget.
            deadline = start_deadline = now + timeout_seconds
            print(
                f"[WARN] {stage} exceeded its {timeout_seconds}s start budget but the job "
                f"is still queued; extending the start deadline.",
                file=sys.stderr,
            )
        if terminal_seen:
            raise ArtifactTransportError(f"S3-compatible stage ended without marker: {stage}")
        if probe_state == PROBE_TERMINAL:
            terminal_seen = True
        time.sleep(min(poll_delay(poll_interval), deadline - now))


def wait_for_pbs_stage(*, stage: str, job_id: str, run_prefix: str, access: S3Access, walltime: str) -> None:
    """Wait for one PBS stage using the common S3 marker/probe contract."""
    print(f"[full-run] Waiting for {stage} marker (PBS job {job_id})")
    wait_for_s3_marker(
        stage,
        stage_marker_uri(run_prefix, stage, "done"),
        stage_marker_uri(run_prefix, stage, "failed"),
        access,
        timeout_seconds=pbs_wait_timeout(walltime),
        probe=pbs_job_probe(job_id),
    )


def _cancel(log_prefix: str, stage: str, job_id: str) -> bool:
    """qdel one job; a scheduler or spawn error counts as not cancelled, reported with the stage."""
    try:
        return qdel_pbs_job(job_id)
    except (OSError, PBSError, RuntimeError) as error:
        print(f"[{log_prefix}] Could not cancel {stage} job {job_id}: {error}", file=sys.stderr)
        return False


def cancel_dependent_pbs_job(stage_name: str, job_id: str) -> bool:
    """Cancel a dependent stage after an upstream wait failed, and say so.

    Reports the recovery command when qdel is missing or refused, so the
    operator is never told a job was cancelled when it is still queued.
    """
    print(
        f"[full-run] Cancelling dependent {stage_name} PBS job {job_id}",
        file=sys.stderr,
    )
    cancelled = _cancel("full-run", stage_name, job_id)
    if not cancelled:
        print(
            f"[full-run] {stage_name} PBS job {job_id} may still be queued or running; cancel it with: qdel {job_id}",
            file=sys.stderr,
        )
    return cancelled


def rollback_pbs_submissions(submitted_jobs: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Cancel every job obtained before an S3 PBS graph submission failed.

    Rollback is best effort: report exactly which jobs are still queued or
    running so the operator can finish the job, instead of implying the graph
    was fully withdrawn. Returns those ``(stage, job_id)`` pairs.
    """
    failed: list[tuple[str, str]] = []
    for stage, job_id in reversed(submitted_jobs):
        print(f"[pbs] Rolling back submitted {stage} job {job_id}", file=sys.stderr)
        if not _cancel("pbs", stage, job_id):
            failed.append((stage, job_id))
    if failed:
        print(
            "[pbs] ROLLBACK INCOMPLETE: the following jobs may still be queued "
            "or running and will consume allocation until cancelled manually:",
            file=sys.stderr,
        )
        for stage, job_id in failed:
            print(f"[pbs]   {stage}: qdel {job_id}", file=sys.stderr)
    elif submitted_jobs:
        print(
            f"[pbs] Rolled back {len(submitted_jobs)} submitted job(s).",
            file=sys.stderr,
        )
    return failed
