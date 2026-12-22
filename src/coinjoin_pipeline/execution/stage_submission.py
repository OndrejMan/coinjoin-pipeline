"""Submit prepared PBS jobs and persist their IDs for recovery."""

from __future__ import annotations

from dataclasses import dataclass, field

from exporters.artifact_paths import BLOCKSCI_PARSE_DIR, STAGED_EXPORTERS_DIR

from coinjoin_pipeline.configuration import PipelineConfiguration, required
from coinjoin_pipeline.execution.locks import ensure_no_active_pbs_submission
from coinjoin_pipeline.execution.markers import rollback_pbs_submissions
from coinjoin_pipeline.execution.pbs.submission import PBSJobSpec, pbs_job_id_path, persist_pbs_job_id, submit_pbs_job
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.plan import full_run_plan_from_args
from coinjoin_pipeline.execution.stages import ExecutionPlan, StagePlan
from coinjoin_pipeline.execution.stage_scripts import StageScripts
from coinjoin_pipeline.execution.run_manifest import record_analysis_submission
from coinjoin_pipeline.images import with_singularity_scheme
from coinjoin_pipeline.execution.staging import ensure_staged_exporters
from coinjoin_pipeline.node.index_store import ARCHIVE as INDEX_ARCHIVE
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Target,
    clear_s3_stage_markers,
    ensure_empty_run_prefix,
    run_prefix_uri,
    s3_access_preflight,
    s3_object_exists,
    upload_s3_job_id,
)


@dataclass(frozen=True)
class ResumedGraph:
    """What a resumed run keeps: finished stages and live jobs that still serve the graph."""

    completed: frozenset[str] = frozenset()
    adopted: dict[str, str] = field(default_factory=dict)


def _check_index_cache(target: S3Target, source_run_id: str | None, *, jupyter: bool = False) -> None:
    """Check all cache objects before scheduling any jobs. Never fall back to a parse."""
    run_id = source_run_id or target.run_id
    prefix = f"{run_prefix_uri(target.artifact_uri, run_id)}/{BLOCKSCI_PARSE_DIR}"
    for name in ("manifest.json", INDEX_ARCHIVE, f"{INDEX_ARCHIVE}.sha256"):
        if not s3_object_exists(target.access, f"{prefix}/{name}"):
            raise ArtifactTransportError(
                f"Missing BlockSci index for run {run_id}: {prefix}/{name}. "
                "Choose a complete cache or request parsing explicitly."
            )
    if source_run_id:
        ensure_empty_run_prefix(target.access, target.artifact_uri, target.run_id, allow_notebook_seed=jupyter)


def _check_inputs(
    args: PipelineConfiguration, target: S3Target, pending: tuple[StagePlan, ...], stored: frozenset[str]
) -> None:
    """Check exact keys for reused analyzer results and the three files of a stored index."""
    # The exporter tree has a separate completeness check and may be staged on demand.
    files = sorted(
        {
            path
            for stage in pending
            for path in stage.artifacts.required_files
            if path in stored and not path.startswith(f"{STAGED_EXPORTERS_DIR}/")
        }
    )
    cache = BLOCKSCI_PARSE_DIR in stored
    if not files and not cache:
        return
    s3_access_preflight(target.access, target.artifact_uri)
    if cache:
        _check_index_cache(
            target, args.experiment.blocksci.cache_source_run_id, jupyter=args.experiment.blocksci.jupyter
        )
    for path in files:
        if not s3_object_exists(target.access, f"{target.run_prefix}/{path}"):
            raise ArtifactTransportError(f"This plan requires an existing {path} for run {target.run_id}")


@dataclass(frozen=True)
class PreparedJob:
    """A rendered job. A fixed mainnet dataset manages its own remote markers on the node."""

    job: StagePlan
    script: str
    target: S3Target | None


def print_job(job: StagePlan, *, label: str) -> None:
    budget = job.resources
    print(
        f"[{label}] {job.name} afterok={','.join(job.dependencies) or '-'} "
        f"ncpus={budget.ncpus} mem={budget.mem} scratch_{budget.scratch_type}={budget.scratch} "
        f"walltime={budget.walltime}"
    )
    print(f"  images: {', '.join(job.images) or '-'}")
    if job.cache_source_run_id:
        print(f"  cache_source_run_id: {job.cache_source_run_id}")
    print(f"  inputs: {', '.join(job.artifacts.inputs) or '-'}")
    print(f"  outputs: {', '.join(job.artifacts.outputs) or '-'}")


def submit_prepared(
    args: PipelineConfiguration, scripts: list[PreparedJob], adopted: dict[str, str] | None = None
) -> dict[str, str]:
    """Translate the prepared jobs' remaining edges to PBS IDs and record each submission immediately."""
    jobs = dict(adopted or {})
    if args.launch.dry_run:
        for item in scripts:
            print_job(item.job, label="dry-run")
        for item in scripts:
            if item.target is not None:
                print(f"[dry-run] Would clear stale .pbs/{item.job.name}.done|failed markers of {item.target.run_id}")
            submit_pbs_job(PBSJobSpec(item.job.name, item.script), True)
        return jobs

    submitted: list[tuple[str, str]] = []
    try:
        for item in scripts:
            job, target = item.job, item.target
            spec = PBSJobSpec(job.name, item.script, tuple(jobs[name] for name in job.dependencies))
            if target is not None:
                clear_s3_stage_markers(target.access, target.run_prefix, job.name)
            job_id = submit_pbs_job(spec, False)
            if not job_id:
                raise PBSError(f"No PBS job ID for {job.name}")
            submitted.append((job.name, job_id))
            jobs[job.name] = job_id
            owner = target.run_id if target else required(args.experiment.run_id, "run_id")
            run_dir = args.launch.runs_path / owner
            persist_pbs_job_id(run_dir, job.name, job_id)
            if target is not None:
                upload_s3_job_id(target.access, target.run_prefix, job.name, pbs_job_id_path(run_dir, job.name))
    except BaseException as error:
        # Adopted jobs remain owned by their original submission.
        failed = rollback_pbs_submissions(submitted)
        if failed:
            raise RuntimeError(
                f"Submission failed ({error}), could not cancel PBS jobs {[job for _, job in failed]}"
            ) from error
        raise
    return jobs


def submit_pbs_graph(
    args: PipelineConfiguration, resumed: ResumedGraph | None = None, *, plan: ExecutionPlan | None = None,
    image_lock: dict[str, dict[str, str]] | None = None,
) -> dict[str, str]:
    """Submit an analysis graph, optionally keeping jobs from an earlier conductor."""
    target = S3Target.from_args(args.experiment)
    plan = plan or full_run_plan_from_args(args.experiment)
    kept = resumed or ResumedGraph()
    pending = plan.pending(kept.completed, kept.adopted)
    if not args.launch.dry_run:
        if resumed is None:
            ensure_no_active_pbs_submission(args.launch.runs_path / target.run_id)
        _check_inputs(args, target, pending, plan.stored_inputs(kept.completed, kept.adopted))

    renderer = StageScripts(args.experiment, target)
    if image_lock and "images.blocksci" in image_lock:
        # Standalone jobs also read existing caches identified by their configured tag.
        renderer.pins.index_name = with_singularity_scheme(image_lock["images.blocksci"]["requested"])
    scripts = [PreparedJob(stage, renderer.render(stage), target) for stage in pending]
    if not args.launch.dry_run and (
        args.experiment.stage_exporters or any(STAGED_EXPORTERS_DIR in stage.artifacts.downloads for stage in pending)
    ):
        ensure_staged_exporters(args.experiment)
    if not args.launch.dry_run and image_lock:
        record_analysis_submission(args, target, image_lock)
    return submit_prepared(args, scripts, kept.adopted)
