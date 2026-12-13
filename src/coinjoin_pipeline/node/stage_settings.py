"""The settings.json of an S3 PBS job: the fields every job has and those of each job.

renderers.render_python_stage writes the file; the worker on the node reads it.
Standard library only and Python 3.8 syntax, like every module a job ships.
"""

from __future__ import annotations

from typing import TypedDict


class _SourceKind(TypedDict):
    kind: str
    network: str


class SourceSettings(_SourceKind, total=False):
    """The single block source of a parse or update; ``kind`` becomes the manifest's source_kind."""

    # What a parse logs it is preparing.
    description: str
    # The last height to parse; an imported BlockSci index names its own.
    max_block: int
    # external-bitcoin: the shared Bitcoin Core coin directory.
    datadir: str
    # bitcoin-blocks-s3: the block archive and the hash the parsed chain must end with.
    blocks_uri: str
    expected_hash: str | None
    # external-blocksci: an existing index to import.
    blocksci_dir: str


class PersistentSettings(TypedDict):
    """A BlockSci index kept in a directory shared by jobs instead of the S3 cache."""

    index_dir: str
    backup_uri: str | None
    # A reading job restores the backup into its own scratch, or fills index_dir and keeps it.
    in_scratch: bool
    restore: bool
    dumplings_uri: str | None
    dumplings_dir: str | None
    storage_report_uri: str | None
    # How long the job's lock entry lives, and how long the job waits for the lock.
    lock_seconds: int
    wait_seconds: int
    poll_seconds: int


class PbsResourceSettings(TypedDict):
    """The job's CPU and memory, recorded in the index manifest."""

    ncpus: int
    mem: str


class _OutputDirectory(TypedDict):
    # Run-relative directory uploaded after the job.
    relative: str


class OutputSettings(_OutputDirectory, total=False):
    """Where an analysis over an index writes."""

    # A notebook writes to the submitting user's home, or to notebooks_dir.
    notebook: bool
    notebooks_dir: str


class InputSettings(TypedDict, total=False):
    """One download before an analysis: a run directory, or an object placed at a run-relative path."""

    run: str
    uri: str
    to: str
    optional: bool


class _AnalysisIO(TypedDict):
    output: OutputSettings
    inputs: list[InputSettings]
    # A run-relative file the work must leave, and the failure message when it did not.
    output_check: list[str] | None


class AnalysisModeSettings(_AnalysisIO, total=False):
    """What detection, an external comparison, a user script or a notebook needs (analysis_modes)."""

    user_script: str
    script_text: str
    initial_notebook: dict[str, object]
    connection_help: list[str]


class _CommonSettings(TypedDict):
    stage: str
    # The worker function in JOBS; several jobs share a stage name and its markers.
    job: str
    run_id: str
    run_prefix: str
    endpoint: str
    credentials: str
    profile: str
    log_prefix: str
    # A log the job's whole output goes to, uploaded beside the run's logs.
    job_log: str
    ncpus: int


class JobPlace(TypedDict, total=False):
    """compare-versions: what a job reads and writes outside its own run."""

    # The stored run whose emulation the job reads; its results carry that run ID.
    run_id: str
    input_prefix: str
    # Where its outputs go; markers, logs and exporters stay in the run prefix.
    output_prefix: str
    # The GitHub source (owner/repository, full commit) that replaces the one in the image.
    image_source: list[str]
    # The index may have been written by another BlockSci image: comparing images over it is the point.
    any_index_image: bool
    # An index the comparison parsed for itself, deleted once its rows are in S3.
    discard_index: str


class StageSettings(_CommonSettings, total=False):
    """settings.json, written by renderers.render_python_stage for one job.

    It holds these fields and, in the same object, those of the job's own settings type
    below; each job function reads the latter through ``cast``.
    """

    # Every job but coinjoin-mappings and blocksci-backup runs one image.
    image: str
    # The configured image name; index manifests record it so a rebuilt tag still matches.
    image_name: str
    # JobPlace, of a version comparison's jobs only.
    input_prefix: str
    output_prefix: str
    image_source: list[str]
    any_index_image: bool
    discard_index: str


class CommandSettings(TypedDict):
    """The coinjoin-analysis baseline's settings, and the start of most others."""

    # The shell command run in the image.
    command: str


class UnifiedReportSettings(CommandSettings):
    downloads: list[str]
    required_files: list[str]
    outputs: list[str]


class CoinjoinToolsSettings(CommandSettings):
    """One invocation of a shipped analyzer CLI."""

    program: str
    output_directory: str
    input_uri: str | None
    invocation: dict[str, object]
    files: dict[str, str]


class DumplingsBaselineSettings(CommandSettings):
    dumplings_uri: str
    mix_id: str
    false_cjtxs: str
    # Run-relative path of the manifest copy the external comparison reads.
    snapshot_file: str
    # Fixed prefix of the CoinJoin Explorer data: set, every protocol is parsed and uploaded there.
    explorer_uri: str | None
    # The job ships CoinJoin Explorer and renders its offline page into the explorer data.
    explorer_page: bool


class VersionRowsSettings(TypedDict):
    """One coinjoin-analysis version over the mainnet Dumplings copy."""

    dumplings_uri: str
    # The version whose curated data/ the job uses; null for the one its own image or source ships.
    data_image: str | None
    data_source: list[str] | None


class ScannedVersion(TypedDict):
    """One Dumplings version of a chain scan; without an image it is the published copy."""

    stage: str
    image: str | None


class VersionScanSettings(TypedDict):
    """Every Dumplings version over the whole chain of one Bitcoin Core on the job's scratch."""

    network: str
    core_image: str
    core_backup_uri: str
    blocks_uri: str
    dumplings_uri: str
    versions: list[ScannedVersion]
    # Regtest only: the smallest Wasabi 2 round Dumplings accepts.
    min_ww2_inputs: int | None
    mem: str


class VersionComparisonSettings(CommandSettings):
    """The comparison of every version's results."""

    # What was compared, written to comparison_plan.json for the report (exporters.version_comparison).
    plan: dict[str, object]
    # Run directories the comparison reads, and those some versions lack.
    downloads: list[str]
    emulation: bool


class MappingsSettings(TypedDict):
    """The enumerator and Sake shell of the mappings job, and its images."""

    script: str
    enumerator_image: str
    sake_image: str


class DumplingsSettings(TypedDict):
    """Bitcoin Core and Dumplings over the exported regtest chain."""

    core_image: str
    dumplings_image: str
    # The run's min_input_count, so Dumplings and BlockSci use one threshold; None keeps Dumplings' 15.
    min_ww2_inputs: int | None


class IndexWriterSettings(CommandSettings):
    """A job that writes an index records its resources in the index manifest."""

    pbs_resources: PbsResourceSettings


class BlocksciSettings(IndexWriterSettings):
    """The combined parse and analysis of an emulation."""


class PersistentJobSettings(TypedDict):
    """A job over an index: None when it uses the S3 cache instead of a persistent index."""

    persistent: PersistentSettings | None


class BlocksciParseSettings(IndexWriterSettings, PersistentJobSettings):
    source: SourceSettings
    # How the BlockSci image runs verify_chain.py.
    python_command: str


class BlocksciUpdateSettings(BlocksciParseSettings):
    # The run whose S3 cache is extended; a persistent index names its own.
    source_run_id: str | None
    artifact_uri: str


class BlocksciAnalysisSettings(CommandSettings, AnalysisModeSettings, PersistentJobSettings):
    # The run whose S3 cache is read, by default this one.
    source_run_id: str | None
    artifact_uri: str
