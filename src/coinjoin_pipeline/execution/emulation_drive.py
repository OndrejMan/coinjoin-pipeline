"""Bring an S3 full-run's emulation to its upload, whichever process drives the run.

``drive_emulation`` is where the conductor (``resume``) starts: it applies the
emulation Job, waits for the uploader's marker and runs a failed attempt again
(``emulation_retry``). The number of the last applied attempt lives in the run's
prefix, so a second driving process continues where the first one stopped.
"""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration, required
from coinjoin_pipeline.execution.kubernetes import (
    EMULATION_JOB_START_TIMEOUT_SECONDS,
    SubmissionQuotaError,
    collect_emulation_diagnostics,
    delete_emulation_job,
    delete_temporary_s3_secret,
    kubectl,
    kubernetes_job_probe,
    resolve_kubeconfig,
    emulation_job_name,
    wait_until_run_id_unused,
)
from coinjoin_pipeline.execution.emulation import run_kubernetes_emulation
from coinjoin_pipeline.execution.emulation_retry import prepare_emulation_retry
from coinjoin_pipeline.execution.markers import RunFailedError, RunSetupError, wait_for_s3_marker
from coinjoin_pipeline.execution.quota_admission import QuotaBudget, admission
from coinjoin_pipeline.execution.staging import STAGED_EXPORTERS_COMPLETE, staged_exporters_state
from coinjoin_pipeline.run_records import emulation_job_state, marker_state
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    conductor_uri,
    s3_text,
    upload_marker_uri,
    write_s3_text,
)


def emulation_attempt_uri(run_prefix: str) -> str:
    """``.pipeline/conductor/emulation-attempt``: the number of the attempt whose Job was last applied."""
    return conductor_uri(run_prefix, "emulation-attempt")


@dataclass(frozen=True)
class QuotaWait:
    """Keep the same attempt across a restart, even after its rejection marker was archived."""

    attempt: int
    token: str


def submitted_emulation_attempt(access: S3Access, run_prefix: str) -> int | QuotaWait:
    """The applied attempt, a pending same-number resubmission, or 0 before first submission."""
    uri = emulation_attempt_uri(run_prefix)
    recorded = s3_text(access, uri)
    if recorded is None:
        return 0
    text = recorded.strip()
    waiting = re.fullmatch(r"quota-wait:([1-9][0-9]*):([0-9a-f]{32})", text)
    if waiting:
        return QuotaWait(int(waiting[1]), waiting[2])
    if not text.isdigit() or int(text) < 1:
        raise ArtifactTransportError(f"cannot read the emulation attempt of the run from {uri}: {text!r}")
    return int(text)


def record_emulation_attempt(access: S3Access, run_prefix: str, attempt: int) -> None:
    """Record that this attempt's Job was applied, for whoever drives the run after this process."""
    write_s3_text(access, f"{attempt}\n", emulation_attempt_uri(run_prefix))


def _quota_wait(access: S3Access, run_prefix: str, attempt: int) -> QuotaWait | None:
    """Only the manager's explicit startup outcome exempts a submitted Job."""
    marker = s3_text(access, upload_marker_uri(run_prefix, "failed"))
    match = re.fullmatch(r"startup-quota-v1:([0-9a-f]{32})\n?", marker or "")
    return QuotaWait(max(attempt, 1), match[1]) if match else None


def emulation_job(args: Experiment) -> dict | None:
    """The run's emulation Job, None when Kubernetes says it does not exist."""
    kubeconfig = resolve_kubeconfig(args.kubernetes.kubeconfig)
    if not kubeconfig.is_file():
        # The conductor reads the kubeconfig the experiment names on its own node (MetaCentrum's
        # home), a second copy beside the launcher's: no attempt more brings it there.
        raise RunSetupError(f"Kubeconfig not found: {kubeconfig}")
    name = emulation_job_name(required(args.run_id, "run_id"))
    try:
        result = kubectl(kubeconfig, "get", "job", name, "-o", "json", namespace=args.kubernetes.namespace)
    except FileNotFoundError as error:
        raise RuntimeError("kubectl is required to drive a run whose emulation has not uploaded yet") from error
    if result.returncode != 0:
        if "notfound" in (result.stderr or "").lower().replace(" ", ""):
            return None
        raise RuntimeError(f"cannot inspect Kubernetes Job {name}: {(result.stderr or '').strip()}")
    return json.loads(result.stdout)


def _start_emulation_attempt(
    args: PipelineConfiguration, run_prefix: str, access: S3Access, attempt: int, budget: QuotaBudget
) -> None:
    experiment = args.experiment
    cluster = experiment.kubernetes
    while True:
        try:
            with admission(args, attempt, budget) as admitted:
                if attempt > 1:
                    print(f"[full-run] Starting emulation attempt {attempt} of {experiment.emulation_retries + 1}", flush=True)
                run_kubernetes_emulation(admitted)
            break
        except SubmissionQuotaError as error:
            # A different workload may have filled the namespace since the last read.
            # No Job was admitted. Let partial support resources disappear, then resample.
            budget.wait(experiment, attempt, str(error))
            wait_until_run_id_unused(
                resolve_kubeconfig(cluster.kubeconfig),
                cluster.namespace,
                required(experiment.run_id, "run_id"),
                secrets=experiment.artifacts.secret_name is None,
            )
    record_emulation_attempt(access, run_prefix, attempt)


def _resubmit_after_quota(
    args: PipelineConfiguration, run_prefix: str, access: S3Access, waiting: QuotaWait, budget: QuotaBudget
) -> None:
    """Persist before cleanup. Repeated denials must not overwrite an earlier archive."""
    number = waiting.attempt
    write_s3_text(access, f"quota-wait:{number}:{waiting.token}\n", emulation_attempt_uri(run_prefix))
    print(f"[quota] Startup refused, releasing the partial allocation and keeping attempt {number}", flush=True)
    prepare_emulation_retry(args.experiment, run_prefix, access, failed_attempt=f"quota-{waiting.token}")
    budget.wait(args.experiment, number, "emulator startup exceeded quota")
    _start_emulation_attempt(args, run_prefix, access, number, budget)


def drive_emulation(args: PipelineConfiguration, run_prefix: str, access: S3Access) -> None:
    """Bring the run's emulation to its upload from wherever its records say it is.

    The one entry for a new run and for a run whose driving process died: it starts an
    emulation that was never applied, waits for one that is active and runs a failed one
    again, at most ``emulation_retries`` times more, each attempt with the whole
    ``emulation_timeout``. Quota rechecks are bounded per drive. The upload marker, the Job
    and the number of the last applied attempt (``emulation_attempt_uri``) tell the state,
    so a second process continues where the first stopped.

    Only a failed, timed-out or lost attempt is retried: a Job that could not be created
    is not an attempt. When the setup refused it (a missing kubeconfig, credentials or RBAC
    Kubernetes rejects: ``markers.is_setup_error``) the run fails; when Kubernetes was
    down, the conductor job drives the run again (``conductor.sh``). The
    attempt record follows the ``kubectl apply``; a process that dies between the two
    leaves an active Job this function adopts under the previous number, which can cost
    one attempt more than configured but never one less.
    """
    run_id = required(args.experiment.run_id, "run_id")
    attempts = args.experiment.emulation_retries + 1
    budget = QuotaBudget()
    done_uri, failed_uri = upload_marker_uri(run_prefix, "done"), upload_marker_uri(run_prefix, "failed")
    receipt = submitted_emulation_attempt(access, run_prefix)
    submitted = receipt.attempt if isinstance(receipt, QuotaWait) else receipt
    while True:
        upload = marker_state(access, done_uri, failed_uri)
        if upload == "done":
            print("[full-run] Emulation uploaded its artifacts")
            return
        if upload == "failed":
            failure = f"the emulation of run {run_id} failed ({failed_uri}); there is nothing to resume"
        else:
            job = emulation_job(args.experiment)
            if isinstance(receipt, QuotaWait):
                if job is None:
                    if args.launch.dry_run:
                        print(f"[dry-run] Would recheck quota for attempt {submitted}")
                        return
                    _resubmit_after_quota(args, run_prefix, access, receipt, budget)
                    receipt = submitted
                    continue
                # The replacement was applied before the conductor could update its receipt.
                if not args.launch.dry_run:
                    record_emulation_attempt(access, run_prefix, submitted)
                receipt = submitted
            if job is None and submitted == 0:
                if staged_exporters_state(access, run_prefix)[0] != STAGED_EXPORTERS_COMPLETE:
                    raise RuntimeError(
                        f"run {run_id} was never prepared: {run_prefix}/ holds no staged exporters; "
                        "start it without --resume-run"
                    )
                if args.launch.dry_run:
                    print(f"[dry-run] Would start the emulation and wait for {done_uri}")
                    return
                _start_emulation_attempt(args, run_prefix, access, 1, budget)
                submitted = 1
                job = emulation_job(args.experiment)
            state = None if job is None else emulation_job_state(job)
            if job is not None and state not in {"done", "failed"}:
                if args.launch.dry_run:
                    print(f"[dry-run] Would keep waiting for {done_uri}")
                    return
                print("[full-run] Emulation Job is active; waiting for its upload")
                try:
                    wait_for_emulation_upload(args.experiment, run_prefix, access)
                    return
                except ArtifactTransportError as error:
                    failure = str(error)
            else:
                # The uploader writes a marker before the Job ends, so an ended Job without one lost its data.
                ended = "is gone" if job is None else f"ended ({state})"
                failure = f"the emulation Job of run {run_id} {ended} without an upload marker; its artifacts are lost"
        waiting = _quota_wait(access, run_prefix, submitted)
        if waiting:
            if args.launch.dry_run:
                print(f"[dry-run] Would recheck quota for attempt {waiting.attempt}")
                return
            _resubmit_after_quota(args, run_prefix, access, waiting, budget)
            receipt = submitted = waiting.attempt
            continue
        # A predecessor may have applied the Job but died before recording it.
        # Preserve its number before archiving the only evidence and waiting for room.
        if max(submitted, 1) >= attempts:
            raise RunFailedError(f"{failure}, start a new run")
        if args.launch.dry_run:
            print(f"[dry-run] Would check quota and run the emulation again as attempt {max(submitted, 1) + 1} of {attempts}")
            return
        if not submitted:
            submitted = 1
            record_emulation_attempt(access, run_prefix, submitted)
        print(f"[full-run] Emulation attempt {submitted} of {attempts} failed: {failure}", file=sys.stderr)
        prepare_emulation_retry(args.experiment, run_prefix, access, failed_attempt=submitted)
        _start_emulation_attempt(args, run_prefix, access, submitted + 1, budget)
        submitted += 1
        receipt = submitted


def wait_for_emulation_upload(args: Experiment, run_prefix: str, access: S3Access) -> None:
    """Wait for the uploader's marker; a failure collects diagnostics and deletes the Job.

    The upload marker, or its failure or timeout, ends the Job's use of its S3 key, so a
    temporary Secret goes then instead of when the finished Job expires. An interrupted
    frontend leaves it: the Job may still be waiting for its pod, which a ``--resume-run``
    then needs to start, and the Job's deletion removes the Secret in any case.
    """
    kubeconfig_path = resolve_kubeconfig(args.kubernetes.kubeconfig)
    run_id = required(args.run_id, "run_id")
    temporary = args.artifacts.secret_name is None
    try:
        _wait_for_emulation_upload(args, run_prefix, access, kubeconfig_path, run_id)
    except ArtifactTransportError:
        if temporary:
            delete_temporary_s3_secret(kubeconfig_path, args.kubernetes.namespace, run_id, args.kubernetes.owner)
        raise
    if temporary:
        delete_temporary_s3_secret(kubeconfig_path, args.kubernetes.namespace, run_id, args.kubernetes.owner)


def _wait_for_emulation_upload(
    args: Experiment, run_prefix: str, access: S3Access, kubeconfig_path: Path, run_id: str
) -> None:
    job_name = emulation_job_name(run_id)
    print(f"[full-run] Waiting for emulation upload marker {upload_marker_uri(run_prefix, 'done')}")
    try:
        wait_for_s3_marker(
            "kubernetes-emulation",
            upload_marker_uri(run_prefix, "done"),
            upload_marker_uri(run_prefix, "failed"),
            access,
            timeout_seconds=args.emulation_timeout,
            start_timeout_seconds=EMULATION_JOB_START_TIMEOUT_SECONDS,
            probe=kubernetes_job_probe(kubeconfig_path, args.kubernetes.namespace, job_name),
        )
    except ArtifactTransportError:
        print(
            collect_emulation_diagnostics(kubeconfig_path, args.kubernetes.namespace, job_name),
            file=sys.stderr,
        )
        delete_emulation_job(kubeconfig_path, args.kubernetes.namespace, job_name)
        print(
            f"[full-run] Requested deletion of failed Kubernetes Job {job_name} after collecting diagnostics.",
            file=sys.stderr,
        )
        raise
