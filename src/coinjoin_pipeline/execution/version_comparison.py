"""Resolve analyzer versions and plan their PBS dependencies."""

from __future__ import annotations

import urllib.request
from dataclasses import dataclass, replace

from coinjoin_pipeline.configuration import PipelineConfiguration, required
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.pbs_settings import pbs_image, with_singularity_scheme
from coinjoin_pipeline.execution.stages import StageKind, StagePlan, version_comparison_plan as version_comparison_plan
from coinjoin_pipeline.execution.version_rules import COMPONENTS, PUBLISHED, parse_version
from coinjoin_pipeline.registry import pinned_reference

GITHUB_TIMEOUT_SECONDS = 15
#: One job for every Dumplings version over mainnet.
SCAN_STAGE = "dumplings-scan"
PARSE_SUFFIX = "-parse"
KINDS = {
    "coinjoin_analysis": StageKind.VERSION_ANALYSIS,
    "blocksci": StageKind.VERSION_BLOCKSCI,
    "dumplings": StageKind.VERSION_DUMPLINGS,
}


@dataclass(frozen=True)
class VersionRun:
    """One version of one component, as its job runs it."""

    stage: str
    component: str
    name: str
    # The Singularity reference, pinned when lookup succeeded, or the published Dumplings URI.
    image: str
    # (owner/repository, full commit) of the source that replaces the one in the image.
    source: tuple[str, str] | None = None
    # Mainnet: run with this version's curated data/ instead of its own, for the version at `of`.
    data_from: VersionRun | None = None
    of: str | None = None

    def record(self) -> dict[str, object]:
        """What the report says of the version (exporters.version_comparison)."""
        return {
            "stage": self.stage,
            "version": self.name,
            "image": self.image,
            "source": "@".join(self.source) if self.source else None,
            "data_from": self.data_from.stage if self.data_from else None,
            "of": self.of,
        }


def github_commit(repository: str, ref: str) -> str:
    """The full commit a branch, tag or short hash of a GitHub repository names now."""
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repository}/commits/{ref}", headers={"Accept": "application/vnd.github.sha"}
    )
    try:
        with urllib.request.urlopen(request, timeout=GITHUB_TIMEOUT_SECONDS) as response:
            commit = response.read().decode("ascii").strip()
    except (OSError, ValueError) as error:
        raise PBSError(f"GitHub does not name a commit for {repository}@{ref}: {error}") from error
    if len(commit) != 40:
        raise PBSError(f"GitHub returned an unexpected commit for {repository}@{ref}: {commit!r}")
    return commit


def version_runs(config: PipelineConfiguration) -> list[VersionRun]:
    """Every job of the comparison: each version, and over mainnet each later one with the first's data."""
    runs: list[VersionRun] = []
    for component in COMPONENTS:
        stage = component.replace("_", "-")
        own: list[VersionRun] = []
        for number, name in enumerate(getattr(config.versions, component), start=1):
            version = parse_version(component, name, config.images.registry)
            # A source runs in the configured image of its component.
            if component == "dumplings" and name == PUBLISHED:
                own.append(VersionRun(f"{stage}-v{number}", component, name, required(config.dumplings_uri, name)))
                continue
            image = with_singularity_scheme(version.image) if version.image else pbs_image(config, component)
            source = None
            if version.repository and version.ref:
                source = version.repository, github_commit(version.repository, version.ref)
            own.append(VersionRun(f"{stage}-v{number}", component, name, pinned_reference(image), source))
        runs += own
        # Only coinjoin-analysis ships curated data that may differ from version to version.
        if component == "coinjoin_analysis" and config.dumplings_uri and config.versions.separate_data:
            runs += [
                replace(run, stage=f"{run.stage}-data-v1", data_from=own[0], of=run.stage)
                for run in own[1:]
            ]
    return runs


def comparison_plan(config: PipelineConfiguration, runs: list[VersionRun]) -> dict[str, object]:
    """comparison_plan.json: what the report compares and which differences it expects."""
    components: dict[str, list[dict[str, object]]] = {}
    for run in runs:
        components.setdefault(run.component.replace("_", "-"), []).append(run.record())
    source = (
        {"kind": "mainnet", "uri": config.dumplings_uri}
        if config.dumplings_uri
        else {"kind": "emulation", "run_id": config.versions.source_run_id}
    )
    return {
        "run_id": config.run_id,
        "source": source,
        "coinjoin_type": config.coinjoin_type,
        "expected": list(config.versions.expected),
        "components": components,
    }


def reads_own_index(config: PipelineConfiguration, run: VersionRun) -> bool:
    """Whether this BlockSci version parses the mainnet itself; the reference reads the kept index."""
    return bool(config.versions.index_root) and run.component == "blocksci" and not run.stage.endswith("-v1")


def version_stages(config: PipelineConfiguration, runs: list[VersionRun]) -> list[StagePlan]:
    """The jobs that run the versions, which over mainnet is not always one per version."""
    mainnet = config.dumplings_uri is not None
    stages = []
    for run in runs:
        if mainnet and run.component == "dumplings":
            continue
        dependencies: tuple[str, ...] = ()
        if reads_own_index(config, run):
            stages.append(StagePlan(f"{run.stage}{PARSE_SUFFIX}", StageKind.VERSION_PARSE, "pbs"))
            dependencies = (f"{run.stage}{PARSE_SUFFIX}",)
        stages.append(StagePlan(run.stage, KINDS[run.component], "pbs", dependencies))
    if mainnet and any(run.component == "dumplings" for run in runs):
        # One Core holds the chain for every version.
        stages.append(StagePlan(SCAN_STAGE, StageKind.VERSION_SCAN, "pbs"))
    return stages
