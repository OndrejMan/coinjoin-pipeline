"""The PBS half of an S3 full-run: waiting for the stage graph, and what a run prints.

The module owns the order of the waits and the deliberately asymmetric cancellation
policy, both derived from the stage graph in ``stages``, plus the dry-run plan and the
completion line. The emulation before the graph is ``s3_emulation_drive``'s.
"""

from __future__ import annotations

import sys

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

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.pbs_settings import stage_pbs_resources
from coinjoin_pipeline.execution.s3_emulation import run_s3_kubernetes_emulation
from coinjoin_pipeline.execution.s3_markers import (
    cancel_dependent_pbs_job,
    wait_for_s3_pbs_stage,
)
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
