"""Non-mutating host preflight checks."""

from __future__ import annotations

import os
import shutil
from enum import Enum, auto
from pathlib import Path

from .configuration import PipelineConfiguration
from .execution.kubernetes import resolve_kubeconfig
from .runs import scenario_file


class Capability(Enum):
    """Host tools an action actually needs, derived from the action itself."""

    KUBECTL = auto()
    QSUB = auto()
    QSTAT = auto()
    QDEL = auto()
    S5CMD_FRONTEND = auto()


def required_capabilities(settings: PipelineConfiguration) -> set[Capability]:
    config = settings.experiment
    if settings.launch.dry_run:
        return set()
    # Every action moves its artifacts through S3 with s5cmd.
    capabilities = {Capability.S5CMD_FRONTEND}
    stages = config.stages
    uses_pbs = any((stages.analysis, stages.blocksci, stages.mappings, stages.dumplings)) or config.action in {
        "full-run",
        "pbs-from-s3",
        "compare-versions",
        "mainnet-sync",
    }
    # The job that drives a full-run too: conductor.sh loads pbs.conductor.modules before.
    if config.action in {"full-run", "emulate"} and not settings.launch.resume_run:
        capabilities.add(Capability.KUBECTL)
    if uses_pbs:
        capabilities.update((Capability.QSUB, Capability.QSTAT, Capability.QDEL))
    return capabilities


def validate_arguments(settings: PipelineConfiguration) -> list[str]:
    """Check host-visible inputs after effective configuration is resolved."""
    config, launch = settings.experiment, settings.launch
    errors: list[str] = []
    if config.action in {"emulate", "full-run"} and not launch.resume_run and not config.scenario:
        errors.append(f"{config.action} requires scenario; there is no default scenario")
    if not launch.resume_run and config.scenario and scenario_file(config.scenario) is None:
        errors.append(
            f"scenario not found: {config.scenario}; pass a scenario JSON path or the name "
            "of a catalogue scenario in coinjoin-scenarios"
        )
    if config.action in {"emulate", "full-run"} and not (launch.dry_run or launch.resume_run):
        kubeconfig = resolve_kubeconfig(config.kubernetes.kubeconfig)
        if not kubeconfig.is_file():
            errors.append(f"kubeconfig not found: {kubeconfig}")
    return errors


def check(runs_root: Path, *, capabilities: set[Capability] | None = None) -> list[str]:
    """Missing host tools and an unwritable runs root; ``None`` (cjp doctor) checks every tool."""
    errors: list[str] = []
    for capability, command, purpose in (
        (Capability.KUBECTL, "kubectl", "the Kubernetes emulation"),
        (Capability.QSUB, "qsub", "PBS execution"),
        (Capability.QSTAT, "qstat", "PBS job state polling"),
        (Capability.QDEL, "qdel", "PBS graph rollback"),
        (Capability.S5CMD_FRONTEND, "s5cmd", "S3 artifact transport"),
    ):
        if (capabilities is None or capability in capabilities) and shutil.which(command) is None:
            errors.append(f"{command} command not found for {purpose}")
    probe = runs_root if runs_root.exists() else runs_root.parent
    if not probe.exists() or not os.access(probe, os.W_OK):
        errors.append(f"output directory is not writable: {runs_root}")
    return errors
