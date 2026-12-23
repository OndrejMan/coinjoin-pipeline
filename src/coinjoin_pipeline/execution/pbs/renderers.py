"""The PBS job renderers of the stages.

Every job is ``directives`` and a few lines of shell that write the stage worker's
modules (``scripts.STAGE_RUNTIME_MODULES``) and a ``settings.json`` to the node's
scratch and run them. The renderers here validate the options and assemble those
settings; the work itself is ``analyzer_jobs``', ``blocksci_jobs``' and
``blocksci_analysis_jobs``'.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TypedDict, Union

from exporters.artifact_paths import (
    COINJOIN_ANALYSIS_TOOLS_DIR,
    DUMPLINGS_SNAPSHOT_FILE,
    STAGED_EXPORTERS_DIR,
    VERSION_ROWS_DIR,
)

from coinjoin_pipeline.configuration import (
    BlockSciConfiguration,
    CoinjoinAnalysisConfiguration,
    MappingsConfiguration,
    required,
)
from coinjoin_pipeline.execution.coinjoin_tools import (
    WORKFLOW_SCRIPTS,
    command as coinjoin_tools_command,
    command_argv,
)
from coinjoin_pipeline.execution.stages import Artifacts
from coinjoin_pipeline.registry import ImagePins, pinned_reference
from coinjoin_pipeline.run_ids import validate_run_id
from coinjoin_pipeline.storage.s3 import (
    S3Target,
    validate_artifact_uri,
    validate_credentials_file,
    validate_s3_endpoint_url,
    validate_s3_profile,
)

from coinjoin_pipeline.execution.pbs.analysis_modes import MODE_OUTPUTS, analysis_mode_settings
from coinjoin_pipeline.execution.pbs.defaults import BLOCKSCI_IMAGE_PYTHON_COMMAND, DEFAULT_RESOURCES, PBSResources
from coinjoin_pipeline.execution.pbs.scripts import (
    NODE,
    STAGE_RUNTIME_MODULES,
    MAINNET_SHARED_MODULES,
    PARSER_MODULES,
    directives,
    mappings_run,
    launcher,
    package_files,
    validated_s3_uri,
    write_files,
)
from coinjoin_pipeline.node.stage_settings import (
    BlocksciAnalysisSettings,
    BlocksciParseSettings,
    BlocksciSettings,
    BlocksciUpdateSettings,
    CoinjoinToolsSettings,
    CommandSettings,
    DumplingsBaselineSettings,
    DumplingsSettings,
    JobPlace,
    MappingsSettings,
    PbsResourceSettings,
    PersistentJobSettings,
    PersistentSettings,
    SourceSettings,
    StageSettings,
    UnifiedReportSettings,
    VersionComparisonSettings,
    VersionRowsSettings,
    VersionScanSettings,
)
from coinjoin_pipeline.execution.pbs.validation import (
    PBSError,
    require_existing_path,
    require_safe_image,
    require_safe_pbs_token,
    require_storage_path,
    walltime_to_seconds,
)

# Standalone helpers some jobs ship besides the worker.
BLOCK_ARCHIVE = NODE / "block_archive.py"
NOTEBOOK_SERVER = NODE / "blocksci_notebook.py"
# Only the Dumplings baseline imports it; every other job script stays smaller.
EXPLORER_OUTPUT = NODE / "explorer_output.py"
REPRODUCTION = NODE / "reproduction.py"
DUMPLINGS_JOBS = NODE / "dumplings_jobs.py"
VERSION_JOBS = NODE / "version_jobs.py"
# A chain scan runs Core and Dumplings as the mainnet synchronization's worker does.
VERSION_SCAN = (NODE / "version_scan.py", *MAINNET_SHARED_MODULES)
BLOCKSCI = DEFAULT_RESOURCES["blocksci"]
# The fields one job adds to the common StageSettings; its job function reads them.
JobSettings = Union[
    CommandSettings,
    UnifiedReportSettings,
    CoinjoinToolsSettings,
    DumplingsBaselineSettings,
    DumplingsSettings,
    MappingsSettings,
    BlocksciSettings,
    BlocksciParseSettings,
    BlocksciUpdateSettings,
    BlocksciAnalysisSettings,
    PersistentJobSettings,
    VersionRowsSettings,
    VersionScanSettings,
    VersionComparisonSettings,
]


def render_coinjoin_analysis_pbs(
    target: S3Target, image: str, command: str, resources: PBSResources = DEFAULT_RESOURCES["analysis"],
    *,
    pins: ImagePins | None = None,
) -> str:
    """Render the baseline job that runs coinjoin-analysis over the emulator logs."""
    return render_python_stage("coinjoin-analysis", target, resources, image, {"command": command}, pins=pins)


def render_coinjoin_tools_pbs(
    target: S3Target,
    image: str,
    options: CoinjoinAnalysisConfiguration,
    resources: PBSResources = DEFAULT_RESOURCES["analysis"],
) -> str:
    """Run a shipped analyzer CLI on a copy; publish all files apart from the baseline."""
    program = options.program or ""
    files: dict[str, str] = {}
    if program in WORKFLOW_SCRIPTS:
        files = {f"{program}.sh": WORKFLOW_SCRIPTS[program].read_text(encoding="utf-8")}
    return render_python_stage(
        "coinjoin-analysis",
        target,
        resources,
        image,
        {
            "program": program,
            "output_directory": COINJOIN_ANALYSIS_TOOLS_DIR,
            "input_uri": validated_s3_uri(options.input_uri, "analysis input URI") if options.input_uri else None,
            "invocation": {
                "argv": command_argv(options, target.run_id),
                "image": image,
                "input_uri": options.input_uri,
            },
            "files": files,
            "command": "cd /work && " + coinjoin_tools_command(options, target.run_id),
        },
        job="coinjoin-tools",
    )


# coinjoin-analysis names per protocol: --cjtype, the Scanner/ output folder, data/<name>/false_cjtxs.json.
DUMPLINGS_PROTOCOLS = {
    "wasabi2": ("ww2", "wasabi2", "wasabi2"),
    "joinmarket": ("jm", "joinmarket_all", "joinmarket"),
}


# CoinJoin Explorer's files its static export needs; scenario-lab's renderer ships the same set.
EXPLORER_ASSETS = (
    "__init__.py",
    "model.py",
    "server.py",
    "export_browser_static.py",
    "static/index.html",
    "static/app.js",
    "static/style.css",
    "static/service-worker.js",
)
# The export imports server.py, which imports filelock; only the live server takes locks.
FILELOCK_STUB = '''"""Stand-in for filelock: CoinJoin Explorer's static export never takes a lock."""


class Timeout(Exception):
    pass


class FileLock:
    def __init__(self, *_args, **_kwargs):
        raise RuntimeError("file locks are not available in the explorer job")
'''


def explorer_files(source: Path) -> dict[str, str]:
    """Explorer's sources at the layout its export expects (cj_browser below coinjoin-analysis/src)."""
    missing = [name for name in EXPLORER_ASSETS if not (source / name).is_file()]
    if missing:
        raise PBSError(f"CoinJoin Explorer source {source} lacks {', '.join(missing)}")
    files = {
        f"explorer/coinjoin-analysis/src/cj_browser/{name}": (source / name).read_text(encoding="utf-8")
        for name in EXPLORER_ASSETS
    }
    files["explorer/stubs/filelock.py"] = FILELOCK_STUB
    return files


def render_coinjoin_analysis_dumplings_pbs(
    target: S3Target,
    image: str,
    *,
    dumplings_uri: str,
    coinjoin_type: str,
    resources: PBSResources = DEFAULT_RESOURCES["analysis"],
    explorer_uri: str | None = None,
    explorer_source: Path | None = None,
    pins: ImagePins | None = None,
) -> str:
    """Render the mainnet baseline: coinjoin-analysis over the published Dumplings copy.

    ``<dumplings_uri>/Scanner/`` is the copy mainnet-sync keeps incrementally and
    ``manifest.json`` (written last) its height and file sizes. The run gets
    ``coinjoin_tx_info.json``, the image's curated ``false_cjtxs.json`` and the manifest as
    ``dumplings-snapshot.json`` for the external comparison. With ``explorer_uri`` the job
    parses every protocol and updates the CoinJoin Explorer data under that fixed prefix;
    ``explorer_source`` (Explorer's ``cj_browser`` directory) adds the rendered offline page.
    """
    uri = validated_s3_uri(dumplings_uri, "Dumplings snapshot URI")
    explorer = None if explorer_uri is None else validated_s3_uri(explorer_uri, "Explorer data URI")
    if explorer is not None and (explorer.rstrip("/") + "/").startswith(uri.rstrip("/") + "/"):
        raise PBSError("The explorer data must not lie inside the Dumplings copy")
    if explorer_source is not None and explorer is None:
        raise PBSError("The Explorer page needs an explorer data URI")
    if coinjoin_type not in DUMPLINGS_PROTOCOLS:
        raise PBSError(f"Dumplings baselines cover wasabi2 and joinmarket, not {coinjoin_type}")
    cjtype, mix_id, false_cjtxs = DUMPLINGS_PROTOCOLS[coinjoin_type]
    return render_python_stage(
        "coinjoin-analysis",
        target,
        resources,
        image,
        {
            "dumplings_uri": uri,
            "mix_id": mix_id,
            "false_cjtxs": false_cjtxs,
            "snapshot_file": DUMPLINGS_SNAPSHOT_FILE,
            "command": f"python -m cj_process.parse_dumplings --cjtype {cjtype} --action process_dumplings "
            "--target-path /work/dumplings",
            "explorer_uri": explorer,
            "explorer_page": explorer_source is not None,
        },
        job="dumplings-baseline",
        extra_files=(EXPLORER_OUTPUT,),
        named_files=explorer_files(explorer_source) if explorer_source is not None else None,
        pins=pins,
    )


def render_mappings_pbs(
    target: S3Target,
    enumerator_image: str,
    sake_image: str,
    settings: MappingsConfiguration = MappingsConfiguration(),
    resources: PBSResources = DEFAULT_RESOURCES["mappings"],
) -> str:
    """Render the Wasabi mappings/Sake stage over S3-backed inputs."""
    require_safe_image(enumerator_image, "enumerator image")
    require_safe_image(sake_image, "Sake image")
    return render_python_stage(
        "coinjoin-mappings",
        target,
        resources,
        None,
        {
            "script": mappings_run(settings),
            # Pinned like every other stage image, so the provenance records the registry digest.
            "enumerator_image": pinned_reference(enumerator_image),
            "sake_image": pinned_reference(sake_image),
        },
    )


def dumplings_settings(core_image: str, dumplings_image: str, min_ww2_inputs: int | None) -> DumplingsSettings:
    require_safe_image(core_image, "Bitcoin Core image")
    require_safe_image(dumplings_image, "Dumplings image")
    return {
        # Pinned like every other stage image, so the detection record names the registry digest.
        "core_image": pinned_reference(core_image),
        "dumplings_image": pinned_reference(dumplings_image),
        "min_ww2_inputs": min_ww2_inputs,
    }


def render_dumplings_pbs(
    target: S3Target,
    core_image: str,
    dumplings_image: str,
    min_ww2_inputs: int | None,
    resources: PBSResources = DEFAULT_RESOURCES["dumplings"],
) -> str:
    """Render the stage that loads the exported chain into regtest Core and scans it with Dumplings."""
    settings = dumplings_settings(core_image, dumplings_image, min_ww2_inputs)
    return render_python_stage("dumplings", target, resources, None, settings, extra_files=(DUMPLINGS_JOBS,))


def render_blocksci_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources = BLOCKSCI,
    *,
    pins: ImagePins | None = None,
) -> str:
    """Parse and analyze in one job, publishing the same index archive as the split workflow."""
    return render_python_stage(
        "blocksci", target, resources, image, {"command": command, "pbs_resources": pbs_resource_settings(resources)},
        pins=pins,
    )


def _bitcoin_datadir(path: Path) -> str:
    """A shared Bitcoin Core coin directory the job reads blocks from."""
    bitcoin_path = path.expanduser().resolve()
    require_storage_path(bitcoin_path)
    require_existing_path(bitcoin_path, "external Bitcoin coin directory")
    if not (bitcoin_path / "blocks").is_dir():
        raise PBSError(f"External Bitcoin coin directory must contain blocks/: {bitcoin_path}")
    return str(bitcoin_path)


def _block_source(blocksci: BlockSciConfiguration) -> SourceSettings:
    """The single block source of a parse or update; kind becomes the cache manifest's source_kind.

    The configuration rules allow one source and require its network and last height;
    an update takes only a Bitcoin datadir or a block archive.
    """
    if blocksci.external_bitcoin_datadir:
        return {
            "kind": "external-bitcoin",
            "network": required(blocksci.network, "blocksci.network"),
            "description": "external Bitcoin Core block directory",
            "datadir": _bitcoin_datadir(Path(blocksci.external_bitcoin_datadir)),
            "max_block": required(blocksci.max_block, "blocksci.max_block"),
        }
    if blocksci.bitcoin_blocks_uri:
        return {
            "kind": "bitcoin-blocks-s3",
            "network": required(blocksci.network, "blocksci.network"),
            "description": "verified Bitcoin block archive from S3",
            "max_block": required(blocksci.max_block, "blocksci.max_block"),
            "blocks_uri": validated_s3_uri(blocksci.bitcoin_blocks_uri, "Bitcoin block archive URI"),
            "expected_hash": blocksci.expected_block_hash,
        }
    if blocksci.external_blocksci_dir:
        blocksci_path = Path(blocksci.external_blocksci_dir).expanduser().resolve()
        require_storage_path(blocksci_path)
        require_existing_path(blocksci_path, "external BlockSci directory")
        for relative in ("config.json", "parsed/chain/block.dat"):
            if not (blocksci_path / relative).is_file():
                raise PBSError(f"External BlockSci directory must contain {relative}: {blocksci_path}")
        return {
            "kind": "external-blocksci",
            "network": "from-config",
            "description": "existing external BlockSci index",
            "blocksci_dir": str(blocksci_path),
        }
    return {
        "kind": "emulator",
        "network": "bitcoin_regtest",
        "description": "emulator Bitcoin and exported-block inputs",
    }


def _persistent_settings(blocksci: BlockSciConfiguration, walltime: str) -> PersistentSettings | None:
    """A BlockSci index kept in a directory shared by jobs; None when the job uses the S3 cache.

    ``index_dir`` is the working copy jobs read and update in place; ``backup_uri`` is the
    S3 prefix of its single backup, written by the backup job and read to restore an
    incomplete working copy. With ``in_scratch`` a reading job restores that backup, and
    the Dumplings copy at ``dumplings_uri``, into its own scratch and leaves index_dir alone.
    With ``restore`` it fills an incomplete index_dir from the backup and leaves it there,
    with the Dumplings copy beside it, for later jobs until it is deleted explicitly.
    """
    if not blocksci.index_dir:
        return None
    if blocksci.dumplings_uri is not None:
        validated_s3_uri(blocksci.dumplings_uri, "Dumplings URI")
    seconds = walltime_to_seconds(walltime)
    return {
        "index_dir": blocksci.index_dir,
        "backup_uri": blocksci.index_backup_uri,
        "in_scratch": blocksci.index_in_scratch,
        "restore": blocksci.restore_index,
        "dumplings_uri": blocksci.dumplings_uri,
        "dumplings_dir": blocksci.dumplings_dir,
        "storage_report_uri": blocksci.storage_report_uri,
        # Past the walltime the job is gone, so its lock entry may be cleared.
        "lock_seconds": seconds + 600,
        "wait_seconds": max(60, seconds // 2),
        "poll_seconds": 60,
    }


class _IndexJobSettings(TypedDict):
    pbs_resources: PbsResourceSettings
    python_command: str


def pbs_resource_settings(resources: PBSResources) -> PbsResourceSettings:
    """The resources of a job that writes an index, recorded in the index manifest."""
    return {"ncpus": resources.ncpus, "mem": resources.mem}


def _index_job_settings(resources: PBSResources) -> _IndexJobSettings:
    """What parse and update jobs record in an index manifest and need to verify a chain."""
    return {"pbs_resources": pbs_resource_settings(resources), "python_command": BLOCKSCI_IMAGE_PYTHON_COMMAND}


def _parser_files(blocksci: BlockSciConfiguration) -> tuple[Path, ...]:
    archive = (BLOCK_ARCHIVE,) if blocksci.bitcoin_blocks_uri else ()
    return archive + PARSER_MODULES if blocksci.network == "bitcoin" else archive


def render_blocksci_parse_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources = BLOCKSCI,
    *,
    blocksci: BlockSciConfiguration = BlockSciConfiguration(),
    multijob: str | None = None,
    stage: str = "blocksci-parse",
    place: JobPlace | None = None,
    pins: ImagePins | None = None,
) -> str:
    """Render a parser-only job that publishes a checksummed reusable index.

    With ``blocksci.index_dir`` the index is parsed straight into that directory and
    recorded there instead of being archived to S3.
    """
    return render_python_stage(
        stage,
        target,
        resources,
        image,
        {
            "command": command,
            "source": _block_source(blocksci),
            "persistent": _persistent_settings(blocksci, resources.walltime),
            **_index_job_settings(resources),
        },
        job="blocksci-parse",
        multijob=multijob,
        extra_files=_parser_files(blocksci),
        place=place,
        pins=pins,
    )


def render_blocksci_rows_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources,
    *,
    stage: str,
    blocksci: BlockSciConfiguration,
    multijob: str | None,
    place: JobPlace,
) -> str:
    """Render one version of a comparison reading a persistent mainnet index."""
    record = f"{VERSION_ROWS_DIR}/version.json"
    settings: BlocksciAnalysisSettings = {
        "command": command,
        "output": {"relative": VERSION_ROWS_DIR},
        "inputs": [{"run": STAGED_EXPORTERS_DIR}],
        "output_check": [record, f"This BlockSci version left no {record}"],
        "source_run_id": None,
        "artifact_uri": validate_artifact_uri(target.artifact_uri),
        "persistent": _persistent_settings(blocksci, resources.walltime),
    }
    return render_python_stage(
        stage,
        target,
        resources,
        image,
        settings,
        job="version-blocksci-rows",
        multijob=multijob,
        extra_files=(VERSION_JOBS,),
        place={**place, "any_index_image": True},
    )


def render_blocksci_update_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources = BLOCKSCI,
    *,
    blocksci: BlockSciConfiguration,
    multijob: str | None = None,
    pins: ImagePins | None = None,
) -> str:
    """Render a job that incrementally updates one S3 cache into a fresh run.

    The cache must come from the same source: BlockSci remembers each block by
    its file number and offset, which only that Bitcoin datadir or block
    archive can resolve. With ``blocksci.index_dir`` the job instead updates that
    index in place under the writer lock, first restoring it from the S3 backup
    when the working copy is incomplete.
    """
    return render_python_stage(
        "blocksci-update",
        target,
        resources,
        image,
        {
            "command": command,
            "source": _block_source(blocksci),
            "source_run_id": blocksci.cache_source_run_id,
            "artifact_uri": validate_artifact_uri(target.artifact_uri),
            "persistent": _persistent_settings(blocksci, resources.walltime),
            **_index_job_settings(resources),
        },
        multijob=multijob,
        extra_files=_parser_files(blocksci),
        pins=pins,
    )


def render_blocksci_analyze_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources = BLOCKSCI,
    *,
    mode: str = "blocksci-analyze",
    blocksci: BlockSciConfiguration = BlockSciConfiguration(),
    multijob: str | None = None,
    pins: ImagePins | None = None,
) -> str:
    """Render analysis, custom-script, or notebook work over a cached index.

    With ``blocksci.cache_source_run_id`` the index comes read-only from that run's cache
    while outputs, markers, and logs stay under the target run, so several analyses
    can share one published index without touching it. With ``blocksci.index_dir`` the
    index is read in place under the shared lock instead of being downloaded.
    """
    if mode not in MODE_OUTPUTS:
        raise PBSError(f"Unsupported reusable BlockSci mode: {mode}")
    return render_python_stage(
        mode,
        target,
        resources,
        image,
        {
            **analysis_mode_settings(mode, blocksci),
            "command": command,
            "source_run_id": blocksci.cache_source_run_id,
            "artifact_uri": validate_artifact_uri(target.artifact_uri),
            "persistent": _persistent_settings(blocksci, resources.walltime),
        },
        job="blocksci-analysis",
        multijob=multijob,
        vnode=blocksci.notebook_vnode if mode == "blocksci-notebook" else None,
        extra_files=(NOTEBOOK_SERVER,) if mode == "blocksci-notebook" else (),
        pins=pins,
    )


def render_blocksci_index_backup_pbs(
    target: S3Target,
    *,
    blocksci: BlockSciConfiguration,
    multijob: str | None = None,
    resources: PBSResources = BLOCKSCI,
) -> str:
    """Render a job that replaces the S3 backup of the working index.

    It only reads the index, so it holds the shared lock: analyses go on and only an update
    waits. The old backup is deleted first; the new one is valid once its S3 size matches the
    uploaded stream and its ``manifest.json`` is written.
    """
    return render_python_stage(
        "blocksci-backup",
        target,
        resources,
        None,
        {"persistent": _persistent_settings(blocksci, resources.walltime)},
        multijob=multijob,
    )


def render_python_stage(
    stage: str,
    target: S3Target,
    resources: PBSResources,
    image: str | None,
    settings: JobSettings,
    *,
    job: str | None = None,
    multijob: str | None = None,
    vnode: str | None = None,
    extra_files: tuple[Path, ...] = (),
    named_files: dict[str, str] | None = None,
    place: JobPlace | None = None,
    pins: ImagePins | None = None,
) -> str:
    """The job script: write the worker's modules and settings.json to scratch and run ``stage_runtime``.

    ``place`` replaces common settings of a job that reads one run and writes to another, as a
    version comparison's do.

    The worker publishes the job's terminal marker; only an absent SCRATCHDIR or python3
    ends the job before it can.
    """
    require_safe_pbs_token(stage, "PBS stage")
    common: StageSettings = {
        "stage": stage,
        "job": job or stage,
        "run_id": validate_run_id(target.run_id),
        "run_prefix": validate_artifact_uri(target.run_prefix),
        "endpoint": validate_s3_endpoint_url(target.access.endpoint_url),
        "credentials": validate_credentials_file(target.access.credentials_file),
        "profile": validate_s3_profile(target.access.profile),
        "log_prefix": target.log_prefix,
        # The whole output goes to S3, so no stage needs PBS to copy its output file back.
        "job_log": f"{stage}.pbs.log",
        "ncpus": resources.ncpus,
    }
    image_settings: dict[str, str] = {}
    if image is not None:
        require_safe_image(image)
        # The job runs the digest the tag names now; index manifests keep the configured
        # name, so a rebuilt image under the same tag still reuses an existing index.
        index_name = pins.index_name if pins and stage.startswith("blocksci") else None
        image_settings = {"image": (pins or ImagePins()).resolve(image), "image_name": index_name or image}
    files = {
        # One flat object: the worker reads it as StageSettings and as the job's own type.
        "settings.json": json.dumps({**common, **(place or {}), **settings, **image_settings}, indent=2),
        "run.py": launcher("coinjoin_pipeline.node.stage_runtime"),
        **package_files(*STAGE_RUNTIME_MODULES, *extra_files),
        **(named_files or {}),
    }
    return "\n".join(
        (
            directives(stage.replace("-", "_"), resources, multijob, vnode=vnode),
            "set -euo pipefail",
            'test -n "${SCRATCHDIR:-}" || { echo "SCRATCHDIR is not set" >&2; exit 1; }',
            'JOB="$SCRATCHDIR/.stage-runtime"',
            'mkdir -p "$JOB"',
            write_files("$JOB", files),
            # -s: a coinjoin_pipeline installed in the user's site-packages never shadows the shipped one.
            'exec python3 -s "$JOB/run.py" "$JOB/settings.json"',
            "",
        )
    )


def render_unified_report_pbs(
    target: S3Target,
    image: str,
    command: str,
    resources: PBSResources = DEFAULT_RESOURCES["unified_report"],
    *,
    artifacts: Artifacts,
    pins: ImagePins | None = None,
) -> str:
    """Ship the plan's report contract verbatim to the node."""
    settings: UnifiedReportSettings = {
        "command": command,
        "downloads": list(artifacts.downloads),
        "required_files": list(artifacts.required_files),
        "outputs": list(artifacts.outputs),
    }
    return render_python_stage(
        "unified-report", target, resources, image, settings, pins=pins, extra_files=(REPRODUCTION,)
    )
