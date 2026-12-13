"""Declarative stage plans for the CoinJoin analysis pipeline.

This module builds the dependency graph without accessing external services. Submission derives its scheduler dependencies from it, the
orchestrator its wait order and cancellation policy, and ``--dry-run`` prints it.
"""

from __future__ import annotations

from collections.abc import Collection, Iterator, Sequence
from dataclasses import dataclass, replace
from enum import Enum
from typing import Literal

from .pbs.defaults import PBSResources
from .pbs.validation import require_safe_pbs_resources

RunnerName = Literal["kubernetes", "pbs"]
# Stage names are part of the marker and log protocol; scenario-lab reads them through run_layout.
EMULATION_STAGE = "kubernetes-emulation"
BASELINE_STAGE = "coinjoin-analysis"
BLOCKSCI_STAGE = "blocksci"
REPORT_STAGE = "unified-report"
COMPARISON_STAGE = "version-comparison"
DUMPLINGS_STAGE = "dumplings"
# Configuration imports these names, so keep the graph independent of configuration.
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
    MAINNET_SYNC = "mainnet-sync"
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
class Artifacts:
    """Inputs and primary outputs, relative to their run or synchronization state prefix."""

    prefixes: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()
    required_files: tuple[str, ...] = ()

    @property
    def inputs(self) -> tuple[str, ...]:
        return self.prefixes + self.required_files

    @property
    def downloads(self) -> tuple[str, ...]:
        """Sync each input directory once, including the parents of mandatory files."""
        parents = (path.rpartition("/")[0] for path in self.required_files if "/" in path)
        return tuple(dict.fromkeys((*self.prefixes, *parents)))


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
    budget: PBSResources | None = None
    artifacts: Artifacts = Artifacts()
    images: tuple[str, ...] = ()
    multijob: str | None = None
    cache_source_run_id: str | None = None

    @property
    def resources(self) -> PBSResources:
        """Only resolved PBS stages have a scheduler budget."""
        if self.budget is None:
            raise ValueError(f"{self.name} has no resolved PBS budget")
        return self.budget


@dataclass(frozen=True)
class ExecutionPlan:
    """An ordered stage DAG plus the queries its executors need.

    ``stages`` is ordered by completion: a stage never precedes one it
    depends on, and the order is the order in which a sequential orchestrator
    waits for the stages.
    """

    stages: tuple[StagePlan, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, "stages", self._order())
        # A real full-run submits its conductor before the worker calls pending().
        for stage in self.scheduled():
            if stage.budget is not None:
                require_safe_pbs_resources(stage.budget, stage.multijob)

    def ordered(self) -> tuple[StagePlan, ...]:
        return self.stages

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

    def pending(self, completed: Collection[str] = (), adopted: Collection[str] = ()) -> tuple[StagePlan, ...]:
        """Project the graph onto PBS. Keep afterok edges to live jobs, omit satisfied and Kubernetes edges."""
        scheduled = self.scheduled()
        for stage in scheduled:
            if stage.budget is None:
                raise ValueError(f"{stage.name} has no resolved PBS budget")
        waiting = {stage.name for stage in scheduled if stage.name not in completed}
        return tuple(
            replace(stage, dependencies=tuple(name for name in stage.dependencies if name in waiting))
            for stage in scheduled
            if stage.name in waiting and stage.name not in adopted
        )

    def stored_inputs(self, completed: Collection[str] = (), adopted: Collection[str] = ()) -> frozenset[str]:
        """Inputs that must come from storage because no upstream PBS job supplies them."""
        available: dict[str, set[str]] = {}
        stored: set[str] = set()
        # Completed jobs no longer supply a future result. Adopted jobs still do,
        # but their own inputs have already been handed to the scheduler.
        for job in self.scheduled():
            if job.name in completed:
                continue
            supplied = {path for name in job.dependencies for path in available.get(name, ())}
            if job.name not in adopted:
                stored.update(path for path in job.artifacts.inputs if path not in supplied)
            available[job.name] = supplied.union(job.artifacts.outputs)
        return frozenset(stored)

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


def version_comparison_stages(versions: Sequence[StagePlan]) -> tuple[StagePlan, ...]:
    """The jobs of every version of an analyzer, and the comparison after the last of them."""
    comparison = StagePlan(
        COMPARISON_STAGE, StageKind.VERSION_COMPARISON, "pbs", tuple(stage.name for stage in versions)
    )
    return (*versions, comparison)
