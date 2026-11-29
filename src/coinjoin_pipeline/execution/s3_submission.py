"""Submit one S3 PBS graph: the stage adapters, marker resets, job bookkeeping and rollback."""

from __future__ import annotations

from pathlib import Path

from dataclasses import dataclass, field

from exporters.artifact_paths import BASELINE_FILE, BLOCKSCI_PARSE_DIR

from coinjoin_pipeline.configuration import PipelineConfiguration, required
from coinjoin_pipeline.execution.locks import acquire_lock, ensure_no_active_s3_pbs_submission, pbs_submit_lock_path
from coinjoin_pipeline.execution.pbs.commands import (
    blocksci_analysis_pbs_command,
    blocksci_export_pbs_command,
    blocksci_external_report_pbs_command,
    blocksci_notebook_pbs_command,
    blocksci_parse_pbs_command,
    blocksci_pbs_command,
    blocksci_script_pbs_command,
    blocksci_update_pbs_command,
    coinjoin_analysis_pbs_command,
)
from coinjoin_pipeline.execution.pbs.submission import PBSJobSpec, pbs_job_id_path, persist_pbs_job_id, submit_pbs_job
from coinjoin_pipeline.execution.pbs.templates_s3 import (
    render_blocksci_analyze_s3_pbs,
    render_blocksci_index_backup_s3_pbs,
    render_blocksci_parse_s3_pbs,
    render_blocksci_s3_pbs,
    render_blocksci_update_s3_pbs,
    render_coinjoin_analysis_dumplings_s3_pbs,
    render_coinjoin_analysis_s3_pbs,
    render_coinjoin_tools_s3_pbs,
    render_dumplings_s3_pbs,
    render_mappings_s3_pbs,
    render_unified_report_s3_pbs,
)
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.images import resolve_unified_report_image, resolve_uploader_image
from coinjoin_pipeline.execution.pbs_settings import pbs_image, stage_pbs_resources, with_singularity_scheme
from coinjoin_pipeline.execution.s3_markers import rollback_s3_pbs_submissions
from coinjoin_pipeline.execution.s3_staging import ensure_staged_exporters, pbs_stages_need_exporters
from coinjoin_pipeline.execution.stages import StageGraph, StageKind, StagePlan, s3_full_run_plan
from coinjoin_pipeline.registry import pinned_reference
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


def s3_full_run_plan_from_args(args: PipelineConfiguration) -> StageGraph:
    """Build the stage graph this invocation submits, waits for, and cancels."""
    return s3_full_run_plan(
        analysis_pbs=args.stages.analysis,
        blocksci_pbs=args.stages.blocksci,
        mappings_pbs=args.stages.mappings,
        dumplings_pbs=args.stages.dumplings,
        blocksci_workflow=args.blocksci.workflow,
        blocksci_task=args.blocksci.task,
        action=args.action,
    )


@dataclass
class S3StageRunner:
    """Submit the PBS implementation of each stage of a declarative stage graph.

    ``StagePlan`` carries only logical identity, runner, and dependencies; this
    adapter is the one place that turns a stage kind into a rendered PBS job.
    Every job goes through ``_submit``, so none can skip the marker reset its
    wait depends on or the bookkeeping that rollback and dependencies read.
    """

    args: PipelineConfiguration
    target: S3Target
    plan: StageGraph
    submitted_jobs: list[tuple[str, str]]
    jobs: dict[str, str] = field(default_factory=dict)
    #: Stages a resumed run already finished: never submitted, and satisfied as dependencies.
    completed: frozenset[str] = frozenset()

    def submit_all(self) -> None:
        """Submit the selected graph nodes in the established qsub order.

        Stages already in ``jobs`` (live jobs a resume adopts) or in ``completed``
        are skipped; their dependents depend on the adopted job or on nothing.
        """
        handlers = {
            StageKind.BASELINE: self._analysis,
            StageKind.MAPPINGS: self._mappings,
            StageKind.DUMPLINGS: self._dumplings,
            StageKind.BLOCKSCI_UPDATE: self._update,
            StageKind.BLOCKSCI_PARSE: self._parse,
            StageKind.BLOCKSCI_WORK: self._blocksci_work,
            StageKind.REPORT: self._report,
        }
        for stage in self.plan.scheduled():
            if stage.name not in self.jobs and stage.name not in self.completed:
                handlers[stage.kind](stage)

    def _submit(self, stage: StagePlan, script: str, *, depends: bool = False) -> None:
        dependencies = self.plan.dependency_ids(stage.name, self.jobs) if depends else ()
        if self.args.dry_run:
            print(f"[dry-run] Would clear stale .pbs/{stage.name}.done|failed markers")
        else:
            clear_s3_stage_markers(self.target.access, self.target.run_prefix, stage.name)
        job_id = submit_pbs_job(PBSJobSpec(stage.name, script, dependencies), self.args.dry_run)
        if job_id:
            self.submitted_jobs.append((stage.name, job_id))
            self.jobs[stage.name] = job_id
            run_dir = self.args.runs_path / self.target.run_id
            persist_pbs_job_id(run_dir, stage.name, job_id)
            upload_s3_job_id(
                self.target.access, self.target.run_prefix, stage.name, pbs_job_id_path(run_dir, stage.name)
            )

    def _index(self) -> dict:
        """Renderer arguments of a job over a BlockSci index: its settings and the multijob scratch it is on."""
        blocksci = self.args.blocksci
        return {"blocksci": blocksci, "multijob": self.args.pbs.blocksci.multijob if blocksci.index_dir else None}

    def _analysis(self, stage: StagePlan) -> None:
        common: dict = {
            "target": self.target,
            "image": pbs_image(self.args, "coinjoin_analysis"),
            "resources": stage_pbs_resources(self.args, "analysis"),
        }
        if self.args.coinjoin_analysis.program:
            script = render_coinjoin_tools_s3_pbs(**common, options=self.args.coinjoin_analysis)
        elif self.args.dumplings_uri:
            # Mainnet: the baseline comes from the latest Dumplings snapshot, not an emulation.
            script = render_coinjoin_analysis_dumplings_s3_pbs(
                **common,
                dumplings_uri=self.args.dumplings_uri,
                coinjoin_type=self.args.coinjoin_type,
                explorer_uri=self.args.explorer_uri,
                explorer_source=Path(self.args.explorer_source).expanduser() if self.args.explorer_source else None,
            )
        else:
            script = render_coinjoin_analysis_s3_pbs(**common, command=coinjoin_analysis_pbs_command("collect_docker"))
        self._submit(stage, script)

    def _mappings(self, stage: StagePlan) -> None:
        script = render_mappings_s3_pbs(
            target=self.target,
            enumerator_image=pbs_image(self.args, "mappings_enumerator"),
            sake_image=pbs_image(self.args, "sake"),
            settings=self.args.mappings,
            resources=stage_pbs_resources(self.args, "mappings"),
        )
        self._submit(stage, script, depends=True)

    def _dumplings(self, stage: StagePlan) -> None:
        dumplings = self.args.dumplings
        script = render_dumplings_s3_pbs(
            target=self.target,
            core_image=with_singularity_scheme(dumplings.core_image),
            dumplings_image=with_singularity_scheme(dumplings.image),
            min_ww2_inputs=self.args.min_input_count,
            resources=stage_pbs_resources(self.args, "dumplings"),
        )
        self._submit(stage, script, depends=True)

    def _blocksci(self) -> dict:
        """Renderer arguments every BlockSci job shares."""
        return {
            "target": self.target,
            "image": pbs_image(self.args, "blocksci"),
            "resources": stage_pbs_resources(self.args, "blocksci"),
        }

    def _update(self, stage: StagePlan) -> None:
        script = render_blocksci_update_s3_pbs(
            **self._blocksci(), **self._index(), command=blocksci_update_pbs_command(self.target.run_id)
        )
        self._submit(stage, script)

    def _parse(self, stage: StagePlan) -> None:
        blocksci = self.args.blocksci
        if blocksci.external_bitcoin_datadir or blocksci.bitcoin_blocks_uri:
            # An external chain is mounted as the coin directory itself, bounded by the requested height.
            command = blocksci_parse_pbs_command(
                self.target.run_id,
                coin_type=required(blocksci.network, "blocksci.network"),
                disk_path="/mnt/data",
                max_block_expression=str(required(blocksci.max_block, "blocksci.max_block") + 1),
            )
        else:
            command = blocksci_parse_pbs_command(self.target.run_id)
        script = render_blocksci_parse_s3_pbs(**self._blocksci(), **self._index(), command=command)
        self._submit(stage, script)

    def _blocksci_work(self, stage: StagePlan) -> None:
        blocksci, task = self.args.blocksci, self.args.blocksci.task
        if task == "backup":
            # The backup only archives the index; it runs no BlockSci image.
            script = render_blocksci_index_backup_s3_pbs(
                target=self.target, resources=stage_pbs_resources(self.args, "blocksci"), **self._index()
            )
            self._submit(stage, script)
            return
        if stage.name == "blocksci":
            # The combined workflow admits only the detect task, whose report has its own stage.
            script = render_blocksci_s3_pbs(
                **self._blocksci(),
                command=blocksci_pbs_command(self.target.run_id, self.args, include_report=False),
                include_report=False,
                export_analysis=True,
            )
            self._submit(stage, script)
            return
        commands = {
            "detect": lambda: blocksci_analysis_pbs_command(self.target.run_id, self.args),
            "external": lambda: blocksci_external_report_pbs_command(self.target.run_id, self.args),
            "script": lambda: blocksci_script_pbs_command(self.target.run_id, self.args),
            "notebook": lambda: blocksci_notebook_pbs_command(blocksci.notebook_port),
        }
        script = render_blocksci_analyze_s3_pbs(
            **self._blocksci(), **self._index(), command=commands[task](), mode=stage.name
        )
        self._submit(stage, script, depends=True)

    def _report(self, stage: StagePlan) -> None:
        satisfied = len(self.plan.dependency_ids(stage.name, self.jobs)) + len(self.completed & set(stage.dependencies))
        if not self.args.dry_run and satisfied != len(stage.dependencies):
            raise PBSError("Could not obtain analyzer job IDs for the unified report dependency")
        report_image = resolve_unified_report_image(self.args)
        script = render_unified_report_s3_pbs(
            target=self.target,
            image=with_singularity_scheme(report_image),
            command=blocksci_export_pbs_command(
                self.target.run_id,
                self.args,
                uploader_image=resolve_uploader_image(self.args),
                unified_report_image=pinned_reference(report_image),
            ),
            resources=stage_pbs_resources(self.args, "unified_report"),
            include_mappings=self.args.stages.mappings,
            include_dumplings=self.args.stages.dumplings,
        )
        self._submit(stage, script, depends=True)


@dataclass(frozen=True)
class ResumedGraph:
    """What a resumed run keeps: finished stages and live jobs that still serve the graph."""

    completed: frozenset[str] = frozenset()
    adopted: dict[str, str] = field(default_factory=dict)


def submit_s3_pbs_graph(args: PipelineConfiguration, resumed: ResumedGraph | None = None) -> dict[str, str]:
    """Serialise one S3 PBS submission and roll it back on submit failure; return job IDs by stage.

    With ``resumed`` only the stages it neither completed nor adopted are submitted;
    the returned mapping includes the adopted jobs, and rollback cancels only new ones.
    """
    if not args.dry_run:
        run_id = required(args.run_id, "run_id")
        acquire_lock(pbs_submit_lock_path(args.runs_path, run_id))
        if resumed is None:
            # A resume adopts the live jobs this check refuses, after cancelling the rest itself.
            ensure_no_active_s3_pbs_submission(args.runs_path / run_id)

    submitted_jobs: list[tuple[str, str]] = []
    try:
        return _submit_s3_pbs_stages(args, submitted_jobs, resumed)
    except BaseException:
        rollback_s3_pbs_submissions(submitted_jobs)
        raise


def _submit_s3_pbs_stages(
    args: PipelineConfiguration, submitted_jobs: list[tuple[str, str]], resumed: ResumedGraph | None = None
) -> dict[str, str]:
    """Submit the concrete S3 PBS DAG while preserving marker semantics."""
    target = S3Target.from_args(args)
    access = target.access
    plan = s3_full_run_plan_from_args(args)
    source_run_id = args.blocksci.cache_source_run_id
    # Update and read-only analyses both start a fresh run from another run's published cache.
    if source_run_id and not args.dry_run and resumed is None:
        s3_access_preflight(access, target.artifact_uri)
        if not s3_object_exists(
            access,
            f"{run_prefix_uri(target.artifact_uri, source_run_id)}/{BLOCKSCI_PARSE_DIR}/manifest.json",
        ):
            raise ArtifactTransportError(f"source BlockSci cache manifest does not exist for run {source_run_id}")
        ensure_empty_run_prefix(access, target.artifact_uri, target.run_id)
    reads_baseline = any(stage.kind in (StageKind.REPORT, StageKind.MAPPINGS) for stage in plan.stages)
    if not args.dry_run and not args.stages.analysis and reads_baseline:
        s3_access_preflight(access, target.artifact_uri)
        if not s3_object_exists(
            access,
            f"{run_prefix_uri(target.artifact_uri, target.run_id)}/{BASELINE_FILE}",
        ):
            raise ArtifactTransportError(
                f"resuming without stages.analysis requires an existing {BASELINE_FILE} for run {target.run_id}"
            )
    if not args.dry_run and (args.stage_exporters or pbs_stages_need_exporters(args)):
        ensure_staged_exporters(args)
    resumed = resumed or ResumedGraph()
    runner = S3StageRunner(args, target, plan, submitted_jobs, dict(resumed.adopted), resumed.completed)
    runner.submit_all()
    return runner.jobs
