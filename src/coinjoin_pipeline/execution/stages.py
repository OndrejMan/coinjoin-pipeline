"""Declarative stage plans for the CoinJoin analysis pipeline.

No Docker, Kubernetes, PBS or subprocess code lives here: this is the dependency
graph, defined once. Submission derives its scheduler dependencies from it, the
orchestrator its wait order and cancellation policy, and ``--dry-run`` prints it.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Literal

RunnerName = Literal["kubernetes", "pbs"]
# Stage names are part of the marker and log protocol; scenario-lab reads them through run_layout.
EMULATION_STAGE = "kubernetes-emulation"
BASELINE_STAGE = "coinjoin-analysis"
BLOCKSCI_STAGE = "blocksci"
REPORT_STAGE = "unified-report"
COMPARISON_STAGE = "version-comparison"
DUMPLINGS_STAGE = "dumplings"
# The configuration takes this from here, so the dependency graph imports nothing of the package.
BlockSciWorkflow = Literal["combined", "reusable", "cached"]
BlockSciTask = Literal["analyze", "parse", "update", "backup"]
# An analysis selector chooses the worker, its output contract and its PBS markers.
BlockSciOperation = BlockSciTask | Literal["script", "notebook", "external"]


def default_blocksci_workflow(action: str, operation: BlockSciOperation) -> BlockSciWorkflow:
    """Only a fresh emulation or explicit parse should build an index by default."""
    if operation == "parse":
        return "reusable"
    return "combined" if action == "full-run" else "cached"


class StageKind(Enum):
    """What kind of work a stage performs, independent of its stage name.

    Stage *names* are part of the marker and log protocol and vary with the
    selected BlockSci workflow and task (``blocksci`` versus
    ``blocksci-analyze`` versus ``blocksci-script``).  Runners and job
    bookkeeping dispatch on the kind instead, so renaming a marker cannot
    silently break a dispatch table.
    """

    EMULATION = "emulation"
    BASELINE = "baseline"
    MAPPINGS = "mappings"
    DUMPLINGS = "dumplings"
    BLOCKSCI_PARSE = "blocksci-parse"
    BLOCKSCI_UPDATE = "blocksci-update"
    BLOCKSCI_WORK = "blocksci-work"
    REPORT = "report"
    VERSION_ANALYSIS = "version-analysis"
    VERSION_BLOCKSCI = "version-blocksci"
    VERSION_DUMPLINGS = "version-dumplings"
    VERSION_PARSE = "version-parse"
    VERSION_SCAN = "version-scan"
    VERSION_COMPARISON = "version-comparison"


#: Several stage names share one PBS budget: every BlockSci job is budgeted
#: as ``blocksci`` whether it parses, analyzes, or runs a notebook.
RESOURCE_GROUPS: dict[StageKind, str] = {
    StageKind.BASELINE: "analysis",
    StageKind.MAPPINGS: "mappings",
    StageKind.DUMPLINGS: "dumplings",
    StageKind.BLOCKSCI_PARSE: "blocksci",
    StageKind.BLOCKSCI_UPDATE: "blocksci",
    StageKind.BLOCKSCI_WORK: "blocksci",
    StageKind.REPORT: "unified_report",
    StageKind.VERSION_ANALYSIS: "analysis",
    StageKind.VERSION_BLOCKSCI: "blocksci",
    StageKind.VERSION_DUMPLINGS: "dumplings",
    StageKind.VERSION_PARSE: "blocksci_parse",
    StageKind.VERSION_SCAN: "chain_scan",
    StageKind.VERSION_COMPARISON: "unified_report",
}


@dataclass(frozen=True)
class StagePlan:
    """One logical stage and the runner selected for it.

    ``dependencies`` refer to logical stage names, rather than job IDs.  The
    runner translates them into local ordering or scheduler dependencies.
    """

    name: str
    kind: StageKind
    runner: RunnerName
    dependencies: tuple[str, ...] = ()


@dataclass(frozen=True)
class StageGraph:
    """An ordered stage DAG plus the queries its executors need.

    ``stages`` is ordered by completion: a stage never precedes one it
    depends on, and the order is the order in which a sequential orchestrator
    waits for the stages.
    """

    stages: tuple[StagePlan, ...]
    # Checked and computed once; iterating the graph only replays it.
    _ordered: tuple[StagePlan, ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        object.__setattr__(self, "_ordered", self._order())

    def ordered(self) -> tuple[StagePlan, ...]:
        return self._ordered

    def _order(self) -> tuple[StagePlan, ...]:
        names = {stage.name for stage in self.stages}
        if len(names) != len(self.stages):
            raise ValueError("Stage names must be unique")
        if any(set(stage.dependencies) - names for stage in self.stages):
            raise ValueError("Stage dependency is absent from the graph")
        pending = list(self.stages)
        ordered = []
        completed: set[str] = set()
        while pending:
            ready = next(
                (stage for stage in pending if set(stage.dependencies) <= completed),
                None,
            )
            if ready is None:
                raise ValueError("Stage dependencies contain a cycle")
            pending.remove(ready)
            completed.add(ready.name)
            ordered.append(ready)
        return tuple(ordered)

    def __iter__(self) -> Iterator[StagePlan]:
        return iter(self.ordered())

    def __len__(self) -> int:
        return len(self.stages)

    def get(self, name: str) -> StagePlan | None:
        """Return the stage called ``name``, or ``None`` when absent."""
        for stage in self.stages:
            if stage.name == name:
                return stage
        return None

    def scheduled(self) -> tuple[StagePlan, ...]:
        """Return the stages submitted to the batch scheduler, in wait order."""
        return tuple(stage for stage in self.ordered() if stage.runner == "pbs")

    def dependents_of(self, name: str) -> tuple[StagePlan, ...]:
        """Return every stage that transitively depends on ``name``.

        Used as the cancellation policy: when a stage fails, exactly its
        dependents can no longer run, while unrelated stages keep going and
        publish their own artifacts.
        """
        blocked = {name}
        dependents: list[StagePlan] = []
        for stage in self.ordered():
            if stage.name in blocked:
                continue
            if blocked.intersection(stage.dependencies):
                blocked.add(stage.name)
                dependents.append(stage)
        return tuple(dependents)

    def dependency_ids(self, name: str, jobs: Mapping[str, str]) -> tuple[str, ...]:
        """Return the submitted job IDs a stage must wait for, in graph order."""
        stage = self.get(name)
        if stage is None:
            return ()
        return tuple(jobs[dependency] for dependency in stage.dependencies if dependency in jobs)


def _mappings_stage(after: StagePlan) -> StagePlan:
    """Mappings read the baseline output, or the emulation upload when no baseline runs."""
    return StagePlan("coinjoin-mappings", StageKind.MAPPINGS, "pbs", (after.name,))


def _dumplings_stage(emulation: StagePlan) -> StagePlan:
    """Dumplings reads only the exported chain, so it waits for the emulation upload alone."""
    return StagePlan(DUMPLINGS_STAGE, StageKind.DUMPLINGS, "pbs", (emulation.name,))


def _report_stage(runner: RunnerName, *analyzers: StagePlan | None) -> StagePlan:
    """The unified report waits for every analyzer present in the graph."""
    return StagePlan(
        REPORT_STAGE,
        StageKind.REPORT,
        runner,
        tuple(stage.name for stage in analyzers if stage is not None),
    )


def runs_unified_report(
    *, action: str, analysis_pbs: bool, blocksci_pbs: bool, blocksci_operation: BlockSciOperation, dumplings_pbs: bool = False
) -> bool:
    """Whether an S3 invocation has a unified-report stage.

    The report joins BlockSci detection with the coinjoin-analysis baseline. A
    pbs-from-s3 resume may join a baseline stored by an earlier invocation; a
    full-run has one only if it computes it. A pbs-from-s3 that only adds Dumplings
    to a finished run rebuilds the report over the analyzer outputs already in S3.
    """
    if blocksci_pbs:
        return blocksci_operation == "analyze" and (analysis_pbs or action != "full-run")
    return dumplings_pbs and action == "pbs-from-s3"


def _blocksci_stages(
    *,
    emulation: StagePlan,
    blocksci_pbs: bool,
    blocksci_workflow: BlockSciWorkflow,
    blocksci_operation: BlockSciOperation,
) -> tuple[StagePlan | None, StagePlan | None]:
    """Return the ``(parse, work)`` BlockSci stages for one S3 invocation.

    A reusable workflow publishes a cache in its own stage; a cached workflow
    consumes one published earlier, so its work stage only waits for the
    emulation upload.  ``combined`` keeps parsing and analysis in one job.
    """
    if not blocksci_pbs:
        return None, None
    if blocksci_operation == "update":
        return None, StagePlan(
            name="blocksci-update",
            kind=StageKind.BLOCKSCI_UPDATE,
            runner="pbs",
            dependencies=(emulation.name,),
        )
    if blocksci_workflow == "combined":
        # The combined worker downloads the emulation bundle from the same S3
        # prefix as the baseline worker, so it cannot start before the
        # Kubernetes uploader has published it either.
        return None, StagePlan(
            name=BLOCKSCI_STAGE,
            kind=StageKind.BLOCKSCI_WORK,
            runner="pbs",
            dependencies=(emulation.name,),
        )
    parse = (
        StagePlan(
            name="blocksci-parse",
            kind=StageKind.BLOCKSCI_PARSE,
            runner="pbs",
            dependencies=(emulation.name,),
        )
        if blocksci_workflow == "reusable"
        else None
    )
    if blocksci_operation == "parse":
        return parse, None
    work = StagePlan(
        name=f"blocksci-{blocksci_operation}",
        kind=StageKind.BLOCKSCI_WORK,
        runner="pbs",
        dependencies=((parse or emulation).name,),
    )
    return parse, work


def full_run_plan(
    *,
    mappings_pbs: bool,
    dumplings_pbs: bool = False,
    blocksci_workflow: BlockSciWorkflow | None = None,
    analysis_pbs: bool = True,
    blocksci_pbs: bool = True,
    blocksci_operation: BlockSciOperation = "analyze",
    action: str = "pbs-from-s3",
) -> StageGraph:
    """Build the canonical Kubernetes → S3 → PBS graph for one invocation.

    The two PBS analyzers are intentionally independent.  They publish their
    own artifacts, and only ``unified-report`` depends on both of them.  The
    report is a separate stage whenever ``runs_unified_report`` says so: a
    full-run without coinjoin-analysis has no baseline to compare.
    """
    emulation = StagePlan(
        name=EMULATION_STAGE,
        kind=StageKind.EMULATION,
        runner="kubernetes",
    )
    baseline = (
        StagePlan(
            name=BASELINE_STAGE,
            kind=StageKind.BASELINE,
            runner="pbs",
            dependencies=(emulation.name,),
        )
        if analysis_pbs
        else None
    )
    mappings = _mappings_stage(baseline or emulation) if mappings_pbs else None
    parse, work = _blocksci_stages(
        emulation=emulation,
        blocksci_pbs=blocksci_pbs,
        blocksci_workflow=blocksci_workflow or default_blocksci_workflow(action, blocksci_operation),
        blocksci_operation=blocksci_operation,
    )
    dumplings = _dumplings_stage(emulation) if dumplings_pbs else None
    # Completion order: the analyzers publish independently, and mappings and
    # Dumplings are waited for after BlockSci because they are shorter tails.
    stages = [stage for stage in (emulation, baseline, parse, work, mappings, dumplings) if stage is not None]
    if runs_unified_report(
        action=action,
        analysis_pbs=analysis_pbs,
        blocksci_pbs=blocksci_pbs,
        blocksci_operation=blocksci_operation,
        dumplings_pbs=dumplings_pbs,
    ):
        stages.append(_report_stage("pbs", baseline, work, mappings, dumplings))
    return StageGraph(tuple(stages))


def version_comparison_plan(versions: Sequence[StagePlan]) -> StageGraph:
    """The jobs of every version of an analyzer, and the comparison after the last of them."""
    comparison = StagePlan(COMPARISON_STAGE, StageKind.VERSION_COMPARISON, "pbs", tuple(stage.name for stage in versions))
    return StageGraph((*versions, comparison))
