"""High-level Kubernetes-to-S3-to-PBS full-run orchestration.

The module owns only ordering, marker waiting, and the deliberately asymmetric
cancellation policy, and derives all three from the stage graph in ``stages``.
"""

from __future__ import annotations

import sys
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
    kubernetes_job_probe,
    resolve_kubeconfig,
    s3_emulation_job_name,
)
from coinjoin_pipeline.execution.pbs.validation import PBSError, require_qsub
from coinjoin_pipeline.execution.pbs_settings import stage_pbs_resources
from coinjoin_pipeline.execution.s3_emulation import pin_emulation_images, run_s3_kubernetes_emulation
from coinjoin_pipeline.execution.s3_emulation_retry import prepare_emulation_retry
from coinjoin_pipeline.execution.s3_markers import cancel_dependent_pbs_job, wait_for_s3_marker, wait_for_s3_pbs_stage
from coinjoin_pipeline.execution.s3_staging import stage_kubernetes_s3_run
from coinjoin_pipeline.execution.s3_submission import s3_full_run_plan_from_args, submit_s3_pbs_graph
from coinjoin_pipeline.execution.stages import StageGraph, StagePlan, RESOURCE_GROUPS
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    run_prefix_uri,
    stage_marker_uri,
    upload_marker_uri,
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


def run_s3_full_run(args: PipelineConfiguration) -> None:
    """Run the canonical S3 full-run graph and wait for its terminal report."""
    args = pin_emulation_images(args)
    target = S3Target.from_args(args)
    access = target.access
    run_prefix = run_prefix_uri(target.artifact_uri, target.run_id)
    plan = s3_full_run_plan_from_args(args)
    # Without analyzers the run ends at the emulation upload and never touches PBS.
    analyzed = bool(plan.scheduled())

    if args.dry_run:
        run_s3_kubernetes_emulation(args)
        print(f"[dry-run] Would wait for {upload_marker_uri(run_prefix, 'done')} (timeout {args.emulation_timeout}s)")
        if args.emulation_retries:
            print(
                f"[dry-run] A failed emulation would run again up to {args.emulation_retries} times under the "
                f"same run ID, each failed attempt archived below {run_prefix}/{EMULATION_ATTEMPTS_DIR}/"
            )
        if analyzed:
            submit_s3_pbs_graph(args)
        for stage in plan.scheduled():
            print(f"[dry-run] Would wait for {stage_marker_uri(run_prefix, stage.name, 'done')}")
        return

    if analyzed:
        require_qsub()
    stage_kubernetes_s3_run(args)
    run_emulation_attempts(args, run_prefix, access)

    if not analyzed:
        print(f"[full-run] Completed emulation only; artifacts under {run_prefix}/")
        return
    wait_for_pbs_graph(args, plan, submit_s3_pbs_graph(args), run_prefix, access)
    print_full_run_completed(run_prefix)


def run_emulation_attempts(args: PipelineConfiguration, run_prefix: str, access: S3Access) -> None:
    """Run the emulation Job until it uploads, at most ``emulation_retries`` times more after a failure.

    Only a failed or timed-out upload is retried: a Job that could not be created is a
    configuration or permission problem that another attempt would repeat. Each attempt
    gets the whole ``emulation_timeout``.
    """
    attempts = args.emulation_retries + 1
    for attempt in range(1, attempts + 1):
        if attempt > 1:
            prepare_emulation_retry(args, run_prefix, access, failed_attempt=attempt - 1)
            print(f"[full-run] Starting emulation attempt {attempt} of {attempts}")
        run_s3_kubernetes_emulation(args)
        try:
            wait_for_emulation_upload(args, run_prefix, access)
        except ArtifactTransportError as error:
            if attempt == attempts:
                raise
            print(f"[full-run] Emulation attempt {attempt} of {attempts} failed: {error}", file=sys.stderr)
            continue
        return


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
