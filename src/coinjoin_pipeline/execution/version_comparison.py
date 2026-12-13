"""compare-versions: run several versions of an analyzer over the same stored data and compare them.

Every version is a PBS job of its own, all submitted at once; the comparison job waits for
them and fails when the versions differ in a way the configuration does not expect. The
comparison has its own run prefix, so the stored run it reads stays as it was:

    <run prefix>/versions/<stage>/…       what one version left, under the usual directory names
    <run prefix>/versionComparison_data/  the report (exporters/version_comparison.py)
"""

from __future__ import annotations

import shlex
import urllib.request
from dataclasses import dataclass, replace
from functools import cached_property
from pathlib import Path

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    BITCOIN_DATA_DIR,
    DUMPLINGS_FILE,
    EMULATOR_DIR,
    EXPORTED_BLOCKS_DIR,
    INDEX_MANIFEST_COPY,
    STAGED_EXPORTERS_DIR,
    VERSION_COMPARISON_DIR,
    VERSION_COMPARISON_FILE,
    VERSION_ROWS_DIR,
    VERSIONS_DIR,
)

from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration, required
from coinjoin_pipeline.execution.locks import ensure_no_active_pbs_submission
from coinjoin_pipeline.execution.markers import RunFailedError
from coinjoin_pipeline.execution.pbs.commands import (
    blocksci_parse_pbs_command,
    blocksci_pbs_command,
    coinjoin_analysis_pbs_command,
)
from coinjoin_pipeline.execution.pbs.renderers import (
    DUMPLINGS_JOBS,
    EXPLORER_OUTPUT,
    VERSION_JOBS,
    VERSION_SCAN,
    JobSettings,
    dumplings_settings,
    pbs_resource_settings,
    render_blocksci_parse_pbs,
    render_blocksci_rows_pbs,
    render_python_stage,
)
from coinjoin_pipeline.execution.pbs.defaults import BLOCKSCI_IMAGE_PYTHON_COMMAND
from coinjoin_pipeline.execution.pbs.scripts import validated_s3_uri
from coinjoin_pipeline.execution.pbs.validation import PBSError, multijob_location, require_safe_image
from coinjoin_pipeline.execution.pbs_settings import pbs_image, with_singularity_scheme
from coinjoin_pipeline.execution.plan import resolve_stage
from coinjoin_pipeline.execution.stage_submission import PreparedJob, submit_prepared
from coinjoin_pipeline.execution.staging import ensure_staged_exporters
from coinjoin_pipeline.execution.stages import Artifacts, ExecutionPlan, StageKind, StagePlan, version_comparison_stages
from coinjoin_pipeline.execution.version_rules import COMPONENTS, PUBLISHED, parse_version
from coinjoin_pipeline.execution.workflow import wait_for_pbs_graph
from coinjoin_pipeline.images import resolve_unified_report_image
from coinjoin_pipeline.node.stage import CONTAINER_RUNS_ROOT
from coinjoin_pipeline.node.stage_settings import JobPlace, VersionComparisonSettings, VersionRowsSettings, VersionScanSettings
from coinjoin_pipeline.registry import pinned_reference
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Target,
    ensure_empty_run_prefix,
    run_prefix_uri,
    s3_access_preflight,
    s3_json,
    s3_object_exists,
    upload_marker_uri,
)

GITHUB_TIMEOUT_SECONDS = 15
#: One job for every Dumplings version over mainnet.
SCAN_STAGE = "dumplings-scan"
PARSE_SUFFIX = "-parse"
KINDS = {
    "coinjoin_analysis": StageKind.VERSION_ANALYSIS,
    "blocksci": StageKind.VERSION_BLOCKSCI,
    "dumplings": StageKind.VERSION_DUMPLINGS,
}
#: The result the comparison reads of each component's version over an emulation.
RESULT_FILES = {
    "coinjoin_analysis": BASELINE_FILE,
    "blocksci": ANALYSIS_ARTIFACT_FILE,
    "dumplings": DUMPLINGS_FILE,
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


def version_runs(config: Experiment, *, pin: bool = True) -> list[VersionRun]:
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
                ref = github_commit(version.repository, version.ref) if pin else version.ref
                source = version.repository, ref
            own.append(VersionRun(f"{stage}-v{number}", component, name, pinned_reference(image) if pin else image, source))
        runs += own
        # Only coinjoin-analysis ships curated data that may differ from version to version.
        if component == "coinjoin_analysis" and config.dumplings_uri and config.versions.separate_data:
            runs += [
                replace(run, stage=f"{run.stage}-data-v1", data_from=own[0], of=run.stage)
                for run in own[1:]
            ]
    return runs


def comparison_plan(config: Experiment, runs: list[VersionRun]) -> dict[str, object]:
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


def reads_own_index(config: Experiment, run: VersionRun) -> bool:
    """Whether this BlockSci version parses the mainnet itself; the reference reads the kept index."""
    return bool(config.versions.index_root) and run.component == "blocksci" and not run.stage.endswith("-v1")


def version_stages(config: Experiment, runs: list[VersionRun]) -> list[StagePlan]:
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


@dataclass(frozen=True)
class VersionScripts:
    """The artifact paths and scripts specific to a comparison."""

    args: Experiment
    target: S3Target
    runs: list[VersionRun]

    @property
    def mainnet(self) -> bool:
        return self.args.dumplings_uri is not None

    def _result_dir(self, run: VersionRun) -> str:
        relative = VERSION_ROWS_DIR if self.mainnet else RESULT_FILES[run.component].split("/", 1)[0]
        return f"{VERSIONS_DIR}/{run.stage}/{relative}"

    def images(self, stage: StagePlan) -> tuple[str, ...]:
        if stage.kind is StageKind.VERSION_COMPARISON:
            return (with_singularity_scheme(resolve_unified_report_image(self.args)),)
        if stage.kind is StageKind.VERSION_SCAN:
            scans = (run.image for run in self.runs if run.component == "dumplings" and run.name != PUBLISHED)
            return (with_singularity_scheme(self.args.dumplings.core_image), *scans)
        run = self.by_stage[stage.name.removesuffix(PARSE_SUFFIX)]
        if stage.kind is StageKind.VERSION_DUMPLINGS:
            return (with_singularity_scheme(self.args.dumplings.core_image), run.image)
        return (run.image, run.data_from.image) if run.data_from else (run.image,)

    def plan(self) -> ExecutionPlan:
        logical = version_comparison_stages(version_stages(self.args, self.runs))
        stages = []
        for stage in logical:
            multijob = None
            if self.mainnet and stage.kind in (StageKind.VERSION_PARSE, StageKind.VERSION_BLOCKSCI):
                run = self.by_stage[stage.name.removesuffix(PARSE_SUFFIX)]
                if reads_own_index(self.args, run):
                    multijob = multijob_location(self._own_index(run))
                elif not self.args.blocksci.index_in_scratch:
                    multijob = multijob_location(required(self.args.blocksci.index_dir, "blocksci.index_dir"))
            stage = replace(stage, artifacts=self.artifacts(stage))
            stages.append(resolve_stage(self.args, stage, images=self.images(stage), multijob=multijob))
        return ExecutionPlan(tuple(stages))

    def artifacts(self, stage: StagePlan) -> Artifacts:
        if stage.kind is StageKind.VERSION_COMPARISON:
            results = tuple(self._result_dir(run) for run in self.runs)
            source = () if self.mainnet else (EMULATOR_DIR,)
            return Artifacts((STAGED_EXPORTERS_DIR, *source, *results), (VERSION_COMPARISON_FILE,))
        if stage.kind is StageKind.VERSION_SCAN:
            outputs = tuple(self._result_dir(run) for run in self.runs if run.component == "dumplings")
            return Artifacts((STAGED_EXPORTERS_DIR,), outputs)
        if stage.kind is StageKind.VERSION_PARSE:
            prefix = stage.name.removesuffix(PARSE_SUFFIX)
            return Artifacts((STAGED_EXPORTERS_DIR,), (f"{VERSIONS_DIR}/{prefix}/{INDEX_MANIFEST_COPY}",))
        run = self.by_stage[stage.name]
        inputs: tuple[str, ...]
        if self.mainnet:
            inputs = (STAGED_EXPORTERS_DIR,)
        elif stage.kind is StageKind.VERSION_ANALYSIS:
            inputs = (EMULATOR_DIR,)
        elif stage.kind is StageKind.VERSION_BLOCKSCI:
            inputs = (STAGED_EXPORTERS_DIR, BITCOIN_DATA_DIR, EMULATOR_DIR)
        else:
            inputs = (EXPORTED_BLOCKS_DIR,)
        return Artifacts(inputs, (self._result_dir(run),))

    @cached_property
    def by_stage(self) -> dict[str, VersionRun]:
        return {run.stage: run for run in self.runs}

    def render(self, stage: StagePlan) -> str:
        if stage.kind is StageKind.VERSION_COMPARISON:
            return self._comparison(stage)
        if stage.kind is StageKind.VERSION_SCAN:
            return self._scan(stage)
        if stage.kind is StageKind.VERSION_PARSE:
            return self._mainnet_parse(stage, self.by_stage[stage.name.removesuffix(PARSE_SUFFIX)])
        if stage.kind is StageKind.VERSION_BLOCKSCI and self.mainnet:
            return self._mainnet_rows(stage, self.by_stage[stage.name])
        return self._version(stage, self.by_stage[stage.name])

    def _place(self, run: VersionRun) -> JobPlace:
        """Where a version's job reads the emulation and leaves its results.

        Over an emulation its run tree is the stored run's: results carry that run ID.
        """
        place: JobPlace = {"output_prefix": f"{self.target.run_prefix}/{VERSIONS_DIR}/{run.stage}"}
        source_run_id = self.args.versions.source_run_id
        if source_run_id:
            place["run_id"] = source_run_id
            place["input_prefix"] = run_prefix_uri(self.target.artifact_uri, source_run_id)
        if run.source:
            place["image_source"] = list(run.source)
        return place

    def _version(self, stage: StagePlan, run: VersionRun) -> str:
        resources = stage.resources
        image: str | None = run.image
        settings: JobSettings
        extra_files: tuple[Path, ...] = ()
        if run.component == "coinjoin_analysis":
            extra_files = (VERSION_JOBS,)
            if self.args.dumplings_uri:
                data = run.data_from
                settings = VersionRowsSettings(
                    dumplings_uri=validated_s3_uri(self.args.dumplings_uri, "Dumplings snapshot URI"),
                    data_image=data.image if data else None,
                    data_source=list(data.source) if data and data.source else None,
                )
                job, extra_files = "version-rows", (VERSION_JOBS, EXPLORER_OUTPUT)
            else:
                job, settings = "version-coinjoin-analysis", {"command": coinjoin_analysis_pbs_command()}
        elif run.component == "blocksci":
            config = replace(self.args, images=replace(self.args.images, blocksci=run.image))
            command = blocksci_pbs_command(required(self.args.versions.source_run_id, "versions.source_run_id"), config)
            job = "blocksci"
            settings = {"command": command, "pbs_resources": pbs_resource_settings(resources)}
        else:
            core = with_singularity_scheme(self.args.dumplings.core_image)
            job, extra_files, image = "dumplings", (DUMPLINGS_JOBS,), None
            settings = dumplings_settings(core, run.image, self.args.min_input_count)
        return render_python_stage(
            stage.name,
            self.target,
            resources,
            image,
            settings,
            job=job,
            extra_files=extra_files,
            place=self._place(run),
        )

    def _own_index(self, run: VersionRun) -> str:
        root = required(self.args.versions.index_root, "versions.index_root").rstrip("/")
        return f"{root}/{self.target.run_id}/{run.stage}"

    def _mainnet_parse(self, stage: StagePlan, run: VersionRun) -> str:
        """Parse the archived mainnet blocks with this version into an index only this comparison reads."""
        blocksci = self.args.blocksci
        index_dir = self._own_index(run)
        return render_blocksci_parse_pbs(
            self.target,
            run.image,
            blocksci_parse_pbs_command(
                self.target.run_id,
                coin_type=required(blocksci.network, "blocksci.network"),
                disk_path="/mnt/data",
                max_block_expression=str(required(blocksci.max_block, "blocksci.max_block") + 1),
            ),
            stage.resources,
            blocksci=replace(blocksci, index_dir=index_dir, index_backup_uri=None, index_in_scratch=False),
            multijob=stage.multijob,
            stage=stage.name,
            place=self._place(run),
        )

    def _mainnet_rows(self, stage: StagePlan, run: VersionRun) -> str:
        """List what this BlockSci version detects in the kept mainnet index, or in the one it parsed."""
        blocksci, place = self.args.blocksci, self._place(run)
        if reads_own_index(self.args, run):
            index_dir = self._own_index(run)
            blocksci = replace(blocksci, index_dir=index_dir, index_backup_uri=None, index_in_scratch=False)
            place["discard_index"] = index_dir
        else:
            # Only a job that fills the multijob or frees it has something to report.
            blocksci = replace(blocksci, storage_report_uri=None)
        command = [f"/mnt/exporters/version_blocksci.py --run-dir {CONTAINER_RUNS_ROOT}/{self.target.run_id}"]
        if blocksci.max_block is not None:
            command.append(f"--max-block {blocksci.max_block}")
        if blocksci.expected_block_hash is not None:
            command.append(f"--expected-block-hash {blocksci.expected_block_hash}")
        if self.args.min_input_count is not None:
            command.append(f"--min-input-count {self.args.min_input_count}")
        return render_blocksci_rows_pbs(
            self.target,
            run.image,
            " ".join((BLOCKSCI_IMAGE_PYTHON_COMMAND, *command)),
            stage.resources,
            stage=stage.name,
            blocksci=blocksci,
            # A copy in the job's own scratch needs no multijob.
            multijob=stage.multijob,
            place=place,
        )

    def _scan(self, stage: StagePlan) -> str:
        """Every Dumplings version over one Bitcoin Core holding the whole chain."""
        resources = stage.resources
        versions = [run for run in self.runs if run.component == "dumplings"]
        core_image = pinned_reference(with_singularity_scheme(self.args.dumplings.core_image))
        for image in (core_image, *(run.image for run in versions if run.name != PUBLISHED)):
            require_safe_image(image)
        settings: VersionScanSettings = {
            "network": self.args.blocksci.network or "bitcoin",
            "core_image": core_image,
            "core_backup_uri": validated_s3_uri(
                required(self.args.versions.core_backup_uri, "versions.core_backup_uri"), "Core checkpoint URI"
            ),
            "blocks_uri": validated_s3_uri(
                required(self.args.blocksci.bitcoin_blocks_uri, "blocksci.bitcoin_blocks_uri"), "block archive URI"
            ),
            "dumplings_uri": validated_s3_uri(required(self.args.dumplings_uri, "dumplings_uri"), "Dumplings URI"),
            "versions": [
                {"stage": run.stage, "image": None if run.name == PUBLISHED else run.image} for run in versions
            ],
            "min_ww2_inputs": self.args.min_input_count,
            "mem": resources.mem,
        }
        return render_python_stage(
            stage.name,
            self.target,
            resources,
            None,
            settings,
            job="version-scan",
            extra_files=VERSION_SCAN,
            place={"output_prefix": f"{self.target.run_prefix}/{VERSIONS_DIR}"},
        )

    def _comparison(self, stage: StagePlan) -> str:
        emulation = not self.mainnet
        run_dir = f"{CONTAINER_RUNS_ROOT}/{self.target.run_id}"
        settings: VersionComparisonSettings = {
            "command": shlex.join(("python3", "/mnt/exporters/version_comparison.py", "--run-dir", run_dir)),
            "plan": comparison_plan(self.args, self.runs),
            "downloads": [path for path in stage.artifacts.inputs if path.startswith(f"{VERSIONS_DIR}/")],
            "emulation": emulation,
        }
        place: JobPlace = {}
        if emulation:
            place["input_prefix"] = run_prefix_uri(
                self.target.artifact_uri, required(self.args.versions.source_run_id, "versions.source_run_id")
            )
        return render_python_stage(
            stage.name,
            self.target,
            stage.resources,
            stage.images[0],
            settings,
            extra_files=(VERSION_JOBS,),
            place=place,
        )


def _check_storage(config: Experiment, target: S3Target) -> None:
    """The data to compare over must be complete, and the comparison's own prefix empty."""
    s3_access_preflight(target.access, target.artifact_uri)
    needed = {}
    if config.dumplings_uri:
        for name, uri in (
            ("Dumplings copy", config.dumplings_uri),
            ("Core checkpoint", config.versions.core_backup_uri if config.versions.dumplings else None),
        ):
            if uri:
                needed[f"{uri.rstrip('/')}/manifest.json"] = f"the {name} at {uri} is incomplete or being replaced"
    else:
        source_run_id = required(config.versions.source_run_id, "versions.source_run_id")
        marker = upload_marker_uri(run_prefix_uri(target.artifact_uri, source_run_id), "done")
        needed[marker] = f"run {source_run_id} has no finished emulation in {target.artifact_uri}"
    for uri, missing in needed.items():
        if not s3_object_exists(target.access, uri):
            raise ArtifactTransportError(f"{missing} ({uri} does not exist)")
    ensure_empty_run_prefix(target.access, target.artifact_uri, target.run_id)


def submit_comparison(config: PipelineConfiguration, scripts: VersionScripts, plan: ExecutionPlan) -> dict[str, str]:
    """Apply comparison-specific storage checks under the shared PBS submission lock."""
    args, target = scripts.args, scripts.target
    if not config.launch.dry_run:
        ensure_no_active_pbs_submission(config.launch.runs_path / target.run_id)
        _check_storage(args, target)
    prepared = [PreparedJob(stage, scripts.render(stage), target) for stage in plan.pending()]
    if not config.launch.dry_run:
        ensure_staged_exporters(args)
    return submit_prepared(config, prepared)


def print_result(target: S3Target) -> None:
    """The lines the report sums the comparison up in; nothing when the comparison did not run."""
    report = s3_json(target.access, f"{target.run_prefix}/{VERSION_COMPARISON_FILE}")
    if report:
        lines = report.get("summary")
        for line in lines if isinstance(lines, list) else []:
            print(f"[compare-versions] {line}")
        print(f"[compare-versions] Report: {target.run_prefix}/{VERSION_COMPARISON_DIR}/")


def compare_versions(config: PipelineConfiguration) -> None:
    """Submit the comparison and follow it to its result, which fails the command when versions differ."""
    runs = version_runs(config.experiment)
    target = S3Target.from_args(config.experiment)
    scripts = VersionScripts(config.experiment, target, runs)
    plan = scripts.plan()
    jobs = submit_comparison(config, scripts, plan)
    if config.launch.dry_run:
        return
    if config.launch.detach:
        watch = shlex.join(["cjp", "watch", "--run-id", target.run_id, "--pbs-only", "--runs-root", str(config.launch.runs_path)])
        print(f"[compare-versions] Detached. Follow the jobs with `{watch}`.")
        return
    try:
        wait_for_pbs_graph(plan, jobs, target.run_prefix, target.access)
    except RunFailedError:
        print_result(target)
        raise
    print_result(target)
