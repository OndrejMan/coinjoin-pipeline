"""Resolve the PBS part of a stage graph without rendering scripts or contacting a service."""

from __future__ import annotations

from dataclasses import replace

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    BITCOIN_DATA_DIR,
    BLOCKSCI_PARSE_DIR,
    COINJOIN_ANALYSIS_TOOLS_DIR,
    DUMPLINGS_FILE,
    EMULATOR_DIR,
    EXPORTED_BLOCKS_DIR,
    INDEX_BACKUP_MANIFEST_COPY,
    INDEX_MANIFEST_COPY,
    MAPPINGS_FILE,
    REPORT_FILE,
    STAGED_EXPORTERS_DIR,
)

from coinjoin_pipeline.configuration import BlockSciConfiguration, Experiment, config_value, required
from coinjoin_pipeline.execution.pbs.analysis_modes import MODE_OUTPUTS
from coinjoin_pipeline.execution.pbs_settings import stage_pbs_resources, with_singularity_scheme
from coinjoin_pipeline.images import resolve_unified_report_image
from coinjoin_pipeline.execution.stages import (
    BASELINE_STAGE,
    BLOCKSCI_STAGE,
    DUMPLINGS_STAGE,
    EMULATION_STAGE,
    REPORT_STAGE,
    RESOURCE_GROUPS,
    Artifacts,
    ExecutionPlan,
    StageKind,
    StagePlan,
)


def resolve_stage(
    config: Experiment,
    stage: StagePlan,
    *,
    images: tuple[str, ...],
    multijob: str | None = None,
) -> StagePlan:
    budget = stage_pbs_resources(config, RESOURCE_GROUPS[stage.kind])
    cache_source = None
    if BLOCKSCI_PARSE_DIR in stage.artifacts.prefixes:
        cache_source = config.blocksci.cache_source_run_id or config.run_id
    return replace(stage, budget=budget, images=images, multijob=multijob, cache_source_run_id=cache_source)


def report_artifacts(*, mappings: bool = False, dumplings: bool = False) -> Artifacts:
    """The report contract, shared by preflight, preview, rendering and the shipped worker."""
    files = [f"{STAGED_EXPORTERS_DIR}/worker.py", BASELINE_FILE, ANALYSIS_ARTIFACT_FILE]
    if mappings:
        files.append(MAPPINGS_FILE)
    if dumplings:
        files.append(DUMPLINGS_FILE)
    return Artifacts((STAGED_EXPORTERS_DIR, EMULATOR_DIR), (REPORT_FILE,), tuple(files))


def _blocksci_stages(blocksci: BlockSciConfiguration) -> tuple[StagePlan, ...]:
    """The parser must finish before an index reader, even for an index mounted in place."""
    upload = (EMULATION_STAGE,)
    cache = () if blocksci.index_dir else (BLOCKSCI_PARSE_DIR,)
    published = cache or (INDEX_MANIFEST_COPY,)
    operation = blocksci.operation
    if operation == "update":
        files = Artifacts((STAGED_EXPORTERS_DIR, *cache), published)
        return (StagePlan("blocksci-update", StageKind.BLOCKSCI_UPDATE, "pbs", upload, artifacts=files),)
    if blocksci.workflow == "combined":
        files = Artifacts(
            (STAGED_EXPORTERS_DIR, BITCOIN_DATA_DIR, EMULATOR_DIR), (BLOCKSCI_PARSE_DIR, ANALYSIS_ARTIFACT_FILE)
        )
        return (StagePlan(BLOCKSCI_STAGE, StageKind.BLOCKSCI_WORK, "pbs", upload, artifacts=files),)

    stages = []
    after = upload
    if blocksci.workflow == "reusable":
        external = blocksci.bitcoin_blocks_uri or blocksci.external_bitcoin_datadir or blocksci.external_blocksci_dir
        source = () if external else (BITCOIN_DATA_DIR, EXPORTED_BLOCKS_DIR)
        files = Artifacts((STAGED_EXPORTERS_DIR, *source), published)
        parser = StagePlan("blocksci-parse", StageKind.BLOCKSCI_PARSE, "pbs", upload, artifacts=files)
        if operation == "parse":
            return (parser,)
        stages.append(parser)
        after = (parser.name,)

    name = f"blocksci-{operation}"
    if operation == "backup":
        files = Artifacts(outputs=(INDEX_BACKUP_MANIFEST_COPY,))
    elif operation == "external":
        files = Artifacts((STAGED_EXPORTERS_DIR, *cache), (REPORT_FILE,))
    elif operation in ("script", "notebook"):
        files = Artifacts(cache, (MODE_OUTPUTS[name],))
    else:
        files = Artifacts((STAGED_EXPORTERS_DIR, EMULATOR_DIR, *cache), (ANALYSIS_ARTIFACT_FILE,))
    stages.append(StagePlan(name, StageKind.BLOCKSCI_WORK, "pbs", after, artifacts=files))
    return tuple(stages)


def _consumer(name: str, kind: StageKind, files: Artifacts, upstream: list[StagePlan]) -> StagePlan:
    """Only exact files in this run create edges. Unproduced files are checked in storage."""
    inputs = set(files.required_files)
    producers = tuple(job.name for job in upstream if not inputs.isdisjoint(job.artifacts.outputs))
    return StagePlan(name, kind, "pbs", producers or (EMULATION_STAGE,), artifacts=files)


def full_run_stages(args: Experiment) -> tuple[StagePlan, ...]:
    """Logical graph and artifacts without PBS budgets, image resolution or storage access."""
    selected = args.stages
    upload = (EMULATION_STAGE,)
    stages = [StagePlan(EMULATION_STAGE, StageKind.EMULATION, "kubernetes")]
    if selected.analysis:
        if args.coinjoin_analysis.program:
            files = Artifacts(outputs=(COINJOIN_ANALYSIS_TOOLS_DIR,))
        else:
            files = Artifacts(() if args.dumplings_uri else (EMULATOR_DIR,), (BASELINE_FILE,))
        stages.append(StagePlan(BASELINE_STAGE, StageKind.BASELINE, "pbs", upload, artifacts=files))
    if selected.blocksci:
        stages.extend(_blocksci_stages(args.blocksci))
    if selected.mappings:
        files = Artifacts(required_files=(BASELINE_FILE,), outputs=(MAPPINGS_FILE,))
        stages.append(_consumer("coinjoin-mappings", StageKind.MAPPINGS, files, stages))
    if selected.dumplings:
        files = Artifacts((EXPORTED_BLOCKS_DIR,), (DUMPLINGS_FILE,))
        stages.append(StagePlan(DUMPLINGS_STAGE, StageKind.DUMPLINGS, "pbs", upload, artifacts=files))
    if selected.runs_unified_report(args.action, args.blocksci.operation):
        files = report_artifacts(mappings=selected.mappings, dumplings=selected.dumplings)
        stages.append(_consumer(REPORT_STAGE, StageKind.REPORT, files, stages))
    return tuple(stages)


def stage_image_paths(args: Experiment, stage: StagePlan) -> tuple[str, ...]:
    """The configuration keys of exactly the images this stage runs."""
    if stage.kind is StageKind.BASELINE:
        return ("images.coinjoin_analysis",)
    if stage.kind is StageKind.MAPPINGS:
        return ("images.mappings", "images.sake")
    if stage.kind is StageKind.DUMPLINGS:
        return ("dumplings.core_image", "dumplings.image")
    if stage.kind is StageKind.REPORT:
        return ("images.unified_report",)
    if stage.kind is StageKind.BLOCKSCI_WORK and args.blocksci.task == "backup":
        return ()
    return ("images.blocksci",)


def _images(args: Experiment, stage: StagePlan) -> tuple[str, ...]:
    """The Apptainer references for the plan, frozen before submission."""
    images = []
    for path in stage_image_paths(args, stage):
        image = resolve_unified_report_image(args) if path == "images.unified_report" else config_value(args, path)
        images.append(with_singularity_scheme(required(image, path)))
    return tuple(images)


def full_run_plan_from_args(args: Experiment) -> ExecutionPlan:
    """Plan a full-run or an analysis over stored data."""
    stages = []
    for stage in full_run_stages(args):
        if stage.runner == "pbs":
            index_job = stage.kind in (StageKind.BLOCKSCI_PARSE, StageKind.BLOCKSCI_WORK, StageKind.BLOCKSCI_UPDATE)
            stage = resolve_stage(
                args,
                stage,
                images=_images(args, stage),
                multijob=args.pbs.blocksci.multijob if index_job and args.blocksci.index_dir else None,
            )
        stages.append(stage)
    return ExecutionPlan(tuple(stages))
