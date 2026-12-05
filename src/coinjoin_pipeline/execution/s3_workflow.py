"""High-level Kubernetes-to-S3-to-PBS full-run orchestration.

The module owns only ordering, marker waiting, and the deliberately asymmetric
cancellation policy, and derives all three from the stage graph in ``stages``.
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

from exporters.artifact_paths import (
    BLOCKSCI_ANALYSIS_DIR,
    BLOCKSCI_PARSE_DIR,
    COINJOIN_ANALYSIS_DIR,
    EMULATION_ATTEMPTS_DIR,
    LOGS_DIR,
    DUMPLINGS_DIR,
    MAPPINGS_DIR,
    REPORT_DIR,
)

from coinjoin_pipeline.configuration import PipelineConfiguration, required
from coinjoin_pipeline.execution.kubernetes import (
    S3_JOB_START_TIMEOUT_SECONDS,
    collect_s3_emulation_diagnostics,
    delete_s3_emulation_job,
    delete_temporary_s3_secret,
    kubectl,
    kubernetes_job_probe,
    resolve_kubeconfig,
    s3_emulation_job_name,
)
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.pbs_settings import stage_pbs_resources
from coinjoin_pipeline.execution.s3_emulation import run_s3_kubernetes_emulation
from coinjoin_pipeline.execution.s3_emulation_retry import prepare_emulation_retry
from coinjoin_pipeline.execution.s3_markers import (
    RunFailedError,
    RunSetupError,
    cancel_dependent_pbs_job,
    wait_for_s3_marker,
    wait_for_s3_pbs_stage,
)
from coinjoin_pipeline.execution.s3_staging import (
    STAGED_EXPORTERS_COMPLETE,
    staged_exporters_state,
)
from coinjoin_pipeline.execution.s3_submission import s3_full_run_plan_from_args, submit_s3_pbs_graph
from coinjoin_pipeline.execution.stages import StageGraph, StagePlan, RESOURCE_GROUPS
from coinjoin_pipeline.run_records import emulation_job_state, marker_state
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    conductor_uri,
    run_prefix_uri,
    run_s5cmd,
    s3_object_exists,
    stage_marker_uri,
    upload_marker_uri,
    upload_s3_file,
)


def _wait_for_pbs_stage(
    *,
    plan: StageGraph,
    stage: StagePlan,
    job_id: str,
    pending: tuple[tuple[StagePlan, str], ...],
    run_prefix: str,
    access: S3Access,
    walltime: str,
) -> None:
    """Wait for a PBS marker and cancel only the stages the graph blocks.

    A failure invalidates exactly the transitive dependents of the failed
    stage.  Everything else still queued is deliberately left running: those
    jobs publish artifacts of their own, so cancelling them would throw away
    work the failure did not affect.
    """
    try:
        wait_for_s3_pbs_stage(
            stage=stage.name,
            job_id=job_id,
            run_prefix=run_prefix,
            access=access,
            walltime=walltime,
        )
    except (ArtifactTransportError, PBSError):
        blocked = {dependent.name for dependent in plan.dependents_of(stage.name)}
        for pending_stage, pending_job_id in pending:
            if pending_stage.name in blocked:
                cancel_dependent_pbs_job(pending_stage.name, pending_job_id)
            else:
                print(
                    f"[full-run] {pending_stage.name} PBS job {pending_job_id} is left "
                    "running; its results still upload to the bucket "
                    f"(cancel with: qdel {pending_job_id})",
                    file=sys.stderr,
                )
        raise


def print_s3_full_run_plan(args: PipelineConfiguration) -> None:
    """Dry run of a new S3 full-run: the emulation's resources, the waits and the PBS graph, nothing applied."""
    target = S3Target.from_args(args)
    run_prefix = run_prefix_uri(target.artifact_uri, target.run_id)
    plan = s3_full_run_plan_from_args(args)
    run_s3_kubernetes_emulation(args)
    print(f"[dry-run] Would wait for {upload_marker_uri(run_prefix, 'done')} (timeout {args.emulation_timeout}s)")
    if args.emulation_retries:
        print(
            f"[dry-run] A failed emulation would run again up to {args.emulation_retries} times under the "
            f"same run ID, each failed attempt archived below {run_prefix}/{EMULATION_ATTEMPTS_DIR}/"
        )
    # Without analyzers the run ends at the emulation upload and submits no stage.
    if plan.scheduled():
        submit_s3_pbs_graph(args)
    for stage in plan.scheduled():
        print(f"[dry-run] Would wait for {stage_marker_uri(run_prefix, stage.name, 'done')}")


def emulation_attempt_uri(run_prefix: str) -> str:
    """``.pipeline/conductor/emulation-attempt``: the number of the attempt whose Job was last applied."""
    return conductor_uri(run_prefix, "emulation-attempt")


def submitted_emulation_attempt(access: S3Access, run_prefix: str) -> int:
    """The attempt recorded as applied, 0 when the run never applied an emulation Job."""
    uri = emulation_attempt_uri(run_prefix)
    if not s3_object_exists(access, uri):
        return 0
    result = run_s5cmd(access, "cat", uri)
    text = (result.stdout or "").strip()
    if result.returncode != 0 or not text.isdigit() or int(text) < 1:
        raise ArtifactTransportError(
            f"cannot read the emulation attempt of the run from {uri}: {text or result.stderr!r}"
        )
    return int(text)


def record_emulation_attempt(access: S3Access, run_prefix: str, attempt: int) -> None:
    """Record that this attempt's Job was applied, for whoever drives the run after this process."""
    with tempfile.TemporaryDirectory(prefix="coinjoin-attempt-") as directory:
        record = Path(directory) / "emulation-attempt"
        record.write_text(f"{attempt}\n", encoding="utf-8")
        upload_s3_file(access, record, emulation_attempt_uri(run_prefix))


def emulation_job(args: PipelineConfiguration) -> dict | None:
    """The run's emulation Job, None when Kubernetes says it does not exist."""
    kubeconfig = resolve_kubeconfig(args.kubernetes.kubeconfig)
    if not kubeconfig.is_file():
        # The conductor reads the kubeconfig the experiment names on its own node (MetaCentrum's
        # home), a second copy beside the launcher's: no attempt more brings it there.
        raise RunSetupError(f"Kubeconfig not found: {kubeconfig}")
    name = s3_emulation_job_name(required(args.run_id, "run_id"))
    try:
        result = kubectl(kubeconfig, "get", "job", name, "-o", "json", namespace=args.kubernetes.namespace)
    except FileNotFoundError as error:
        raise RuntimeError("kubectl is required to drive a run whose emulation has not uploaded yet") from error
    if result.returncode != 0:
        if "notfound" in (result.stderr or "").lower().replace(" ", ""):
            return None
        raise RuntimeError(f"cannot inspect Kubernetes Job {name}: {(result.stderr or '').strip()}")
    return json.loads(result.stdout)


def _start_emulation_attempt(args: PipelineConfiguration, run_prefix: str, access: S3Access, attempt: int) -> None:
    attempts = args.emulation_retries + 1
    if attempt > 1:
        print(f"[full-run] Starting emulation attempt {attempt} of {attempts}")
    run_s3_kubernetes_emulation(args)
    record_emulation_attempt(access, run_prefix, attempt)


def drive_emulation(args: PipelineConfiguration, run_prefix: str, access: S3Access) -> None:
    """Bring the run's emulation to its upload from wherever its records say it is.

    The one entry for a new run and for a run whose driving process died: it starts an
    emulation that was never applied, waits for one that is active and runs a failed one
    again, at most ``emulation_retries`` times more, each attempt with the whole
    ``emulation_timeout``. Nothing here lives in the process: the upload marker, the Job
    and the number of the last applied attempt (``emulation_attempt_uri``) tell the state,
    so a second process continues where the first stopped.

    Only a failed, timed-out or lost attempt is retried: a Job that could not be created
    is not an attempt. When the setup refused it (a missing kubeconfig, credentials or RBAC
    Kubernetes rejects: ``s3_markers.is_setup_error``) the run fails; when Kubernetes was
    down, the conductor job drives the run again (``conductor.sh``). The
    attempt record follows the ``kubectl apply``; a process that dies between the two
    leaves an active Job this function adopts under the previous number, which can cost
    one attempt more than configured but never one less.
    """
    run_id = required(args.run_id, "run_id")
    attempts = args.emulation_retries + 1
    done_uri, failed_uri = upload_marker_uri(run_prefix, "done"), upload_marker_uri(run_prefix, "failed")
    submitted = submitted_emulation_attempt(access, run_prefix)
    while True:
        upload = marker_state(access, done_uri, failed_uri)
        if upload == "done":
            print("[full-run] Emulation uploaded its artifacts")
            return
        if upload == "failed":
            failure = f"the emulation of run {run_id} failed ({failed_uri}); there is nothing to resume"
        else:
            job = emulation_job(args)
            if job is None and submitted == 0:
                if staged_exporters_state(access, run_prefix)[0] != STAGED_EXPORTERS_COMPLETE:
                    raise RuntimeError(
                        f"run {run_id} was never prepared: {run_prefix}/ holds no staged exporters; "
                        "start it without --resume-run"
                    )
                if args.dry_run:
                    print(f"[dry-run] Would start the emulation and wait for {done_uri}")
                    return
                submitted = 1
                _start_emulation_attempt(args, run_prefix, access, submitted)
                job = emulation_job(args)
            state = None if job is None else emulation_job_state(job)
            if job is not None and state not in {"done", "failed"}:
                if args.dry_run:
                    print(f"[dry-run] Would keep waiting for {done_uri}")
                    return
                print("[full-run] Emulation Job is active; waiting for its upload")
                try:
                    wait_for_emulation_upload(args, run_prefix, access)
                    return
                except ArtifactTransportError as error:
                    failure = str(error)
            else:
                # The uploader writes a marker before the Job ends, so an ended Job without one lost its data.
                ended = "is gone" if job is None else f"ended ({state})"
                failure = f"the emulation Job of run {run_id} {ended} without an upload marker; its artifacts are lost"
        # An attempt nobody recorded still happened: its marker or its Job is the evidence.
        submitted = max(submitted, 1)
        if submitted >= attempts:
            raise RunFailedError(f"{failure}, start a new run")
        if args.dry_run:
            print(f"[dry-run] Would run the emulation again as attempt {submitted + 1} of {attempts}")
            return
        print(f"[full-run] Emulation attempt {submitted} of {attempts} failed: {failure}", file=sys.stderr)
        prepare_emulation_retry(args, run_prefix, access, failed_attempt=submitted)
        submitted += 1
        _start_emulation_attempt(args, run_prefix, access, submitted)


def wait_for_emulation_upload(args: PipelineConfiguration, run_prefix: str, access: S3Access) -> None:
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
    args: PipelineConfiguration, run_prefix: str, access: S3Access, kubeconfig_path: Path, run_id: str
) -> None:
    job_name = s3_emulation_job_name(run_id)
    print(f"[full-run] Waiting for emulation upload marker {upload_marker_uri(run_prefix, 'done')}")
    try:
        wait_for_s3_marker(
            "kubernetes-emulation",
            upload_marker_uri(run_prefix, "done"),
            upload_marker_uri(run_prefix, "failed"),
            access,
            timeout_seconds=args.emulation_timeout,
            start_timeout_seconds=S3_JOB_START_TIMEOUT_SECONDS,
            probe=kubernetes_job_probe(kubeconfig_path, args.kubernetes.namespace, job_name),
        )
    except ArtifactTransportError:
        print(
            collect_s3_emulation_diagnostics(kubeconfig_path, args.kubernetes.namespace, job_name),
            file=sys.stderr,
        )
        delete_s3_emulation_job(kubeconfig_path, args.kubernetes.namespace, job_name)
        print(
            f"[full-run] Requested deletion of failed Kubernetes Job {job_name} after collecting diagnostics.",
            file=sys.stderr,
        )
        raise


def wait_for_pbs_graph(
    args: PipelineConfiguration, plan: StageGraph, jobs: dict[str, str], run_prefix: str, access: S3Access
) -> None:
    """Wait for every submitted or adopted stage in graph order; stages without a job are skipped."""
    submitted: list[tuple[StagePlan, str]] = [
        (stage, jobs[stage.name]) for stage in plan.scheduled() if stage.name in jobs
    ]
    for index, (stage, job_id) in enumerate(submitted):
        _wait_for_pbs_stage(
            plan=plan,
            stage=stage,
            job_id=job_id,
            pending=tuple(submitted[index + 1 :]),
            run_prefix=run_prefix,
            access=access,
            walltime=stage_pbs_resources(args, RESOURCE_GROUPS[stage.kind]).walltime,
        )


def print_full_run_completed(run_prefix: str) -> None:
    print(
        f"[full-run] Completed; results under {run_prefix}/ "
        f"({COINJOIN_ANALYSIS_DIR}/, {BLOCKSCI_ANALYSIS_DIR}/, "
        f"{MAPPINGS_DIR}/ and {DUMPLINGS_DIR}/ when requested, {BLOCKSCI_PARSE_DIR}/ when reusable, "
        f"{REPORT_DIR}/, {LOGS_DIR}/)"
    )
