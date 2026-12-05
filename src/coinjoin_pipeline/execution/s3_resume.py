"""Drive an S3 full-run from its records to its report (``full-run --drive``).

This is what the conductor job runs (``s3_conductor``), for a run that has
only been prepared as for one whose previous conductor died. No state lives in
the process: the upload marker, the Kubernetes Job and the attempt record of the
emulation, the ``.pbs/<stage>.jobid`` records and the stage markers tell where
the run is. Driving starts or continues the emulation (``drive_emulation``),
keeps finished stages and live jobs whose inputs are still coming, submits the
rest of the graph and waits for the report.

Given the same configuration, driving is idempotent: a second conductor finds
the jobs the first one submitted and adopts them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.execution.pbs.submission import (
    pbs_job_probe,
    persist_pbs_job_id,
    qdel_error,
    read_pbs_job_id,
)
from coinjoin_pipeline.execution.pbs.validation import require_qsub
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_UNKNOWN
from coinjoin_pipeline.execution.s3_submission import ResumedGraph, s3_full_run_plan_from_args, submit_s3_pbs_graph
from coinjoin_pipeline.execution.s3_emulation_drive import drive_emulation
from coinjoin_pipeline.execution.s3_workflow import print_full_run_completed, wait_for_pbs_graph
from coinjoin_pipeline.execution.stages import StageGraph
from coinjoin_pipeline.run_records import marker_state
from coinjoin_pipeline.storage.s3 import (
    S3Target,
    run_prefix_uri,
    s3_access_preflight,
    s3_job_ids,
    stage_marker_uri,
)

LIVE = (PROBE_QUEUED, PROBE_RUNNING)


@dataclass(frozen=True)
class ResumeDecision:
    """Per-stage outcome of reading a run's records."""

    completed: frozenset[str] = frozenset()
    #: Live jobs kept as they are, by stage.
    adopted: dict[str, str] = field(default_factory=dict)
    #: Live jobs waiting for a dependency that is resubmitted; they would never start.
    cancel: dict[str, str] = field(default_factory=dict)
    resubmit: tuple[str, ...] = ()
    #: The job each resubmitted stage had before, for the stages that had one.
    earlier: dict[str, str] = field(default_factory=dict)


def decide_resume(
    plan: StageGraph,
    markers: Mapping[str, str | None],
    jobs: Mapping[str, str],
    probes: Mapping[str, str],
) -> ResumeDecision:
    """Keep what still serves the graph and resubmit everything else, in graph order.

    A stage is finished when its ``done`` marker exists. A live job is kept when it
    has no ``failed`` marker and each PBS stage it depends on is finished or kept:
    a job that depends on a resubmitted stage still points at the old job ID, so
    PBS would never release it.
    """
    pbs_stages = {stage.name for stage in plan.scheduled()}
    completed: set[str] = set()
    adopted: dict[str, str] = {}
    cancel: dict[str, str] = {}
    resubmit: list[str] = []
    for stage in plan.scheduled():
        marker = markers.get(stage.name)
        if marker == "done":
            completed.add(stage.name)
            continue
        job_id = jobs.get(stage.name) if probes.get(stage.name) in LIVE else None
        inputs_kept = all(
            dependency in completed or dependency in adopted
            for dependency in stage.dependencies
            if dependency in pbs_stages
        )
        if job_id is not None and marker != "failed" and inputs_kept:
            adopted[stage.name] = job_id
            continue
        if job_id is not None:
            cancel[stage.name] = job_id
        resubmit.append(stage.name)
    earlier = {name: jobs[name] for name in resubmit if name in jobs}
    return ResumeDecision(frozenset(completed), adopted, cancel, tuple(resubmit), earlier)


def _restore_job_records(args: PipelineConfiguration, target: S3Target, run_prefix: str) -> None:
    """Copy the job IDs the run recorded in S3 into this process's run directory.

    A conductor starts with an empty directory on another node than the one before it,
    so the copies in the run prefix are the only record of the jobs already submitted.
    """
    run_dir = args.runs_path / target.run_id
    for stage, job_id in s3_job_ids(target.access, run_prefix).items():
        if read_pbs_job_id(run_dir, stage) != job_id:
            persist_pbs_job_id(run_dir, stage, job_id)


def _read_stage_records(
    args: PipelineConfiguration, plan: StageGraph, target: S3Target, run_prefix: str
) -> ResumeDecision:
    run_dir = args.runs_path / target.run_id
    jobs = {stage.name: job_id for stage in plan.scheduled() if (job_id := read_pbs_job_id(run_dir, stage.name))}
    # Probe before reading markers: a job that ends in between has written its marker by then.
    probes = {stage: pbs_job_probe(job_id)() for stage, job_id in jobs.items()}
    unknown = sorted(stage for stage, state in probes.items() if state == PROBE_UNKNOWN)
    if unknown:
        raise RuntimeError(
            f"PBS cannot confirm the state of {', '.join(unknown)}; resuming now could run a stage twice, retry later"
        )
    markers = {
        stage.name: marker_state(
            target.access,
            stage_marker_uri(run_prefix, stage.name, "done"),
            stage_marker_uri(run_prefix, stage.name, "failed"),
        )
        for stage in plan.scheduled()
    }
    return decide_resume(plan, markers, jobs, probes)


def _report(decision: ResumeDecision) -> None:
    """What a continued run keeps and submits again; a run with no stage recorded yet says nothing."""
    if not (decision.completed or decision.adopted or decision.cancel or decision.earlier):
        return
    for stage in sorted(decision.completed):
        print(f"[resume] {stage}: finished, kept")
    for stage, job_id in decision.adopted.items():
        print(f"[resume] {stage}: PBS job {job_id} still active, adopted")
    for stage, job_id in decision.cancel.items():
        print(f"[resume] {stage}: PBS job {job_id} waits for a resubmitted stage, cancelling")
    for stage in decision.resubmit:
        earlier = decision.earlier.get(stage)
        if earlier:
            print(f"[resume] {stage}: resubmitting in place of PBS job {earlier}")
        else:
            print(f"[resume] {stage}: not submitted yet, submitting")


def resume_s3_full_run(args: PipelineConfiguration) -> None:
    """Bring the S3 full-run of ``args.run_id`` from its records to its report.

    The images are the ones in the configuration as given: the conductor's bundle carries
    the references its launcher resolved and pinned, so nothing is resolved again here.
    """
    target = S3Target.from_args(args)
    run_prefix = run_prefix_uri(target.artifact_uri, target.run_id)
    plan = s3_full_run_plan_from_args(args)
    s3_access_preflight(target.access, target.artifact_uri)
    if plan.scheduled() and not args.dry_run:
        require_qsub()
    drive_emulation(args, run_prefix, target.access)
    if not plan.scheduled():
        print(f"[full-run] Completed emulation only; artifacts under {run_prefix}/")
        return
    if not args.dry_run:
        _restore_job_records(args, target, run_prefix)
    decision = _read_stage_records(args, plan, target, run_prefix)
    _report(decision)
    if args.dry_run:
        submit_s3_pbs_graph(args, ResumedGraph(decision.completed, decision.adopted))
        return
    for stage, job_id in decision.cancel.items():
        error = qdel_error(job_id)
        if error:
            raise RuntimeError(f"cannot cancel the stale {stage} job before resubmitting: {error}")
    jobs = submit_s3_pbs_graph(args, ResumedGraph(decision.completed, decision.adopted))
    wait_for_pbs_graph(args, plan, jobs, run_prefix, target.access)
    print_full_run_completed(run_prefix)
