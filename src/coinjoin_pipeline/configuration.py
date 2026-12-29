"""Typed configuration of one experiment, decoded from its YAML file.

Each field is declared once, and its model path is its YAML key. Execution
consumes the model directly.
"""

import math
from dataclasses import asdict, dataclass, field, fields, is_dataclass, replace
from pathlib import Path
from types import NoneType, UnionType
from typing import Literal, Mapping, TypeVar, Union, get_args, get_origin

from coinjoin_pipeline.execution.pbs.defaults import PBSMultijob, PBSScratchType
from coinjoin_pipeline.execution.pod_overrides import PodOverrides, parse_overrides
from coinjoin_pipeline.execution.stages import BlockSciOperation, BlockSciTask, BlockSciWorkflow

T = TypeVar("T")


class ConfigurationError(ValueError):
    """Invalid configuration at the input boundary."""


def required(value: T | None, name: str) -> T:
    """Return a value that validation already requires in the current mode."""
    if value is None:
        raise ConfigurationError(f"{name} is required")
    return value


# The local Docker, Podman and shared-storage paths (with the driver, artifacts.backend and
# kubernetes.reuse_namespace keys) were removed on 2026-12-05: everything runs on Kubernetes, S3 and PBS.
PipelineAction = Literal["full-run", "emulate", "pbs-from-s3", "compare-versions", "mainnet-sync"]
Engine = Literal["wasabi", "joinmarket"]
CoinjoinType = Literal["wasabi2", "joinmarket"]
BlockSciNetwork = Literal["bitcoin", "bitcoin_testnet", "bitcoin_regtest"]
JoinMarketDetector = Literal["possible", "definite"]
MappingMode = Literal["numeric", "all"]
ImagePullPolicy = Literal["Always", "IfNotPresent", "Never"]


def option(default=None, *, minimum=None, actions=None):
    """One configuration field (help text lives in arguments.py)."""
    # Called only inside the dataclass bodies below; pylint cannot see through the helper.
    return field(  # pylint: disable=invalid-field-call
        default=default, metadata={"minimum": minimum, "actions": actions}
    )


def any_option_set(model) -> bool:
    """Whether any field holds a value other than null, false or an empty list."""
    return any(
        (value := getattr(model, item.name)) is not None and value is not False and value != ()
        for item in fields(model)
    )


class ConfigurationModel:
    @classmethod
    def from_mapping(cls, value, location=None):
        return decode_model(cls, value, location or cls.__name__)


@dataclass(frozen=True, slots=True)
class KubernetesConfiguration(ConfigurationModel):
    namespace: str = option("coinjoin")
    kubeconfig: str | None = option(None)
    image_prefix: str = option("ghcr.io/ondrejman/")
    pod_images: dict[str, str] | None = option(None, actions=("full-run", "emulate"))
    # Overrides the S3 emulation Job forwards to its controller; the emulator's defaults apply when unset.
    distributor_startup_timeout: int | None = option(None, minimum=1)
    btc_node_image: str | None = option(None)
    btc_node_initial_block_count: int | None = option(None, minimum=0)
    image_pull_policy: ImagePullPolicy | None = option(None)
    # Who launched the run, as the coinjoin.owner label of its Kubernetes objects.
    owner: str | None = option(None)
    # The run's peak quota as JSON, kept on the Job so any Lab reserves it before the pods exist.
    planned_quota: str | None = option(None)
    resources: PodOverrides | None = option(None, actions=("full-run", "emulate"))
    personal_limits: str | None = option(None)


@dataclass(frozen=True, slots=True)
class ArtifactConfiguration(ConfigurationModel):
    uri: str | None = option(None)
    endpoint_url: str | None = option(None)
    secret_name: str | None = option(None)
    credentials_file: str | None = option(None)
    profile: str | None = option(None)


@dataclass(frozen=True, slots=True)
class ImageConfiguration(ConfigurationModel):
    version: str | None = option(None)
    registry: str | None = option(None)
    local_build: bool = option(False)
    emulator: str | None = option(None)
    coinjoin_analysis: str | None = option(None)
    blocksci: str | None = option(None)
    mappings: str | None = option(None)
    sake: str | None = option(None)
    uploader: str | None = option(None)
    unified_report: str | None = option(None)


@dataclass(frozen=True, slots=True)
class BlockSciConfiguration(ConfigurationModel):
    workflow: BlockSciWorkflow = option("combined")
    task: BlockSciTask = option("analyze")
    script: str | None = option(None)
    notebook: str | None = option(None)
    jupyter: bool = option(False)
    cache_source_run_id: str | None = option(None)
    notebook_port: int = option(8888, minimum=1)
    notebook_vnode: str | None = option(None, actions=("pbs-from-s3",))
    notebooks_dir: str | None = option(None)
    external_bitcoin_datadir: str | None = option(None)
    bitcoin_blocks_uri: str | None = option(None)
    external_blocksci_dir: str | None = option(None)
    external_baseline_uri: str | None = option(None)
    # Curated Dumplings false positives (coinjoin-analysis data/<protocol>/false_cjtxs.json).
    external_false_cjtxs_uri: str | None = option(None)
    network: BlockSciNetwork | None = option(None)
    max_block: int | None = option(None, minimum=0)
    expected_block_hash: str | None = option(None)
    # Scripts and external comparisons: the last height the analysis may see (Blockchain(config, pin_height + 1))
    # and the half-open range [scan_start_height, scan_end_height) it scans.
    pin_height: int | None = option(None, minimum=0)
    scan_start_height: int | None = option(None, minimum=0)
    scan_end_height: int | None = option(None, minimum=1)
    # A persistent index in place of the S3 cache: the working copy and the S3 prefix of
    # its single backup (written by backup, read to restore it).
    index_dir: str | None = option(None)
    index_backup_uri: str | None = option(None)
    # Fixed S3 prefix of the index jobs (parse, update, backup) in place of runs/<run-id>/.
    index_state_uri: str | None = option(None)
    # A reading job restores the backup into its own scratch instead of reading index_dir;
    # with restore_index it fills an incomplete index_dir instead and leaves the copy there.
    # dumplings_uri adds the Dumplings Scanner/ copy next to the index.
    index_in_scratch: bool = option(False)
    restore_index: bool = option(False)
    dumplings_uri: str | None = option(None)
    # A notebook over index_dir in place reads this Scanner/ in place too.
    dumplings_dir: str | None = option(None)
    # With restore_index: S3 object where the job reports the size of the kept copy.
    storage_report_uri: str | None = option(None)

    @property
    def operation(self) -> BlockSciOperation:
        """Resolve the public task into one job. Validation rejects conflicting selectors."""
        if self.task != "analyze":
            return self.task
        if self.script is not None:
            return "script"
        if self.notebook is not None or self.jupyter:
            return "notebook"
        if self.external_baseline_uri is not None:
            return "external"
        return "analyze"


@dataclass(frozen=True, slots=True)
class JoinMarketConfiguration(ConfigurationModel):
    detector: JoinMarketDetector | None = option(None)
    min_base_fee: int | None = option(None, minimum=0)
    percentage_fee: float | None = option(None, minimum=0)
    max_depth: int | None = option(None, minimum=1)


@dataclass(frozen=True, slots=True)
class MappingsConfiguration(ConfigurationModel):
    mining_fee_rate: int = option(1, minimum=0)
    coordination_fee_rate: float = option(0.003, minimum=0)
    max_decomposition_fee: int = option(6000, minimum=0)
    mode: MappingMode = option("numeric")
    timeout: int = option(60, minimum=1)
    retry_timeout: int = option(600, minimum=1)
    sake_seed: int = option(20260704, minimum=0)


@dataclass(frozen=True, slots=True)
class DumplingsConfiguration(ConfigurationModel):
    """The Dumplings stage: Bitcoin Core loads the exported regtest chain, Dumplings scans it."""

    image: str = option("ghcr.io/ondrejman/dumplings:latest")
    core_image: str = option("ghcr.io/ondrejman/bitcoin-block-archive:latest")


@dataclass(frozen=True, slots=True)
class VersionsConfiguration(ConfigurationModel):
    """compare-versions: several versions of one analyzer over the same stored data."""

    # The emulation every version reads; unset for mainnet, whose source is the Dumplings copy at dumplings_uri.
    source_run_id: str | None = option(None)
    # Per component at least two versions; the first is the one the others are compared with.
    coinjoin_analysis: tuple[str, ...] = option(())
    blocksci: tuple[str, ...] = option(())
    dumplings: tuple[str, ...] = option(())
    # Kinds of difference that do not fail the comparison (exporters.version_comparison.CATEGORIES).
    expected: tuple[str, ...] = option(())
    # Mainnet BlockSci: the directory in which each later version parses an index of its own from
    # blocksci.bitcoin_blocks_uri; unset, every version reads the index at blocksci.index_dir.
    index_root: str | None = option(None)
    # Mainnet Dumplings: the Core checkpoint mainnet-sync keeps, which with the archived blocks
    # at blocksci.bitcoin_blocks_uri gives the chain every version scans.
    core_backup_uri: str | None = option(None)
    # Mainnet coinjoin-analysis: run each later version also with the first one's data/, which
    # tells a difference its code makes from one the curated lists it ships make.
    separate_data: bool = option(True)


@dataclass(frozen=True, slots=True)
class StageConfiguration(ConfigurationModel):
    analysis: bool = option(False)
    blocksci: bool = option(False)
    mappings: bool = option(False)
    dumplings: bool = option(False)

    @property
    def blocksci_alone(self) -> bool:
        return self.blocksci and not self.analysis

    def runs_unified_report(self, action: PipelineAction, operation: BlockSciOperation) -> bool:
        """A reanalysis can reuse a stored baseline or add only Dumplings to an existing report."""
        if self.blocksci:
            return operation == "analyze" and (self.analysis or action != "full-run")
        return self.dumplings and action == "pbs-from-s3"


@dataclass(frozen=True, slots=True)
class PBSResourceConfiguration(ConfigurationModel):
    ncpus: int | None = option(None, minimum=1)
    mem: str | None = option(None)
    scratch: str | None = option(None)
    scratch_type: PBSScratchType | None = option(None)
    walltime: str | None = option(None)
    # MetaCentrum multijob scratch that outlives one job; only the BlockSci stage uses it.
    multijob: PBSMultijob | None = option(None)

    @property
    def configured(self) -> bool:
        return any_option_set(self)


@dataclass(frozen=True, slots=True)
class PBSConductorConfiguration(ConfigurationModel):
    """The PBS job that drives an S3 full-run after the command that launched it returned."""

    # Site-specific: MetaCentrum has the oven queue for such jobs. Unset means the server's default queue.
    queue: str | None = option(None)
    # Site-specific: environment modules the job loads on its node first, for what the node lacks
    # beside its Python, s5cmd and PBS client (MetaCentrum's oven: kubectl, the newest installed).
    modules: tuple[str, ...] = option(())
    # On MetaCentrum's oven node the conductor typically uses 120–205 MB, but PBS killed three
    # 250 MB jobs at 351–400 MB while they created the emulation, with kubectl 1.22.2
    # (2026-12-06) and 1.36.7 (2026-12-10). Which process took it is not known.
    mem: str = option("500mb")
    walltime: str | None = option(None)


@dataclass(frozen=True, slots=True)
class PBSConfiguration(ConfigurationModel):
    ncpus: int | None = option(None, minimum=1)
    mem: str | None = option(None)
    scratch: str | None = option(None)
    scratch_type: PBSScratchType | None = option(None)
    walltime: str | None = option(None)
    analysis: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    blocksci: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    mappings: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    dumplings: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    unified_report: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    # compare-versions over mainnet only: a BlockSci version's own index, and Core with Dumplings.
    blocksci_parse: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    chain_scan: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    producer: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    restore: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    reindex: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    checkpoint: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    conductor: PBSConductorConfiguration = field(default_factory=PBSConductorConfiguration)
    pack: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)
    clear: PBSResourceConfiguration = field(default_factory=PBSResourceConfiguration)


@dataclass(frozen=True, slots=True)
class MainnetSyncConfiguration(ConfigurationModel):
    target_height: int | None = option(None, minimum=1)
    network: Literal["bitcoin", "bitcoin_regtest"] = option("bitcoin")
    scan_start_height: int | None = option(None, minimum=1)
    root: str | None = option(None)
    # Fixed S3 prefix of the synchronization's state, markers and per-run logs.
    state_uri: str | None = option(None)
    backup_uri: str | None = option(None)
    blocks_uri: str | None = option(None)
    dumplings_uri: str | None = option(None)
    # A reanalysis: build these parts again from the archived blocks (dumplings, index). The
    # restore job deletes them from the multijob instead of refilling them from S3 and brings the
    # pruned block files back, the reindex job reindexes Core, and the checkpoint replaces their
    # backups, which stay until then.
    rebuild: tuple[str, ...] = option(())
    core_image: str = option("ghcr.io/ondrejman/bitcoin-block-archive:latest")
    dumplings_image: str = option("ghcr.io/ondrejman/dumplings:latest")
    dbcache_mb: int = option(4096, minimum=1)
    reorg_reserve: int = option(2016, minimum=288)
    poll_seconds: int = option(300, minimum=1)
    # Empty the working dataset after the last job; the next restore job refills it from S3.
    clear_after_sync: bool = option(False)
    # Run ID of a Dumplings baseline that brings the CoinJoin Explorer data up to this
    # synchronization; it waits only for the checkpoint, which publishes the Dumplings copy.
    explorer_run_id: str | None = option(None)
    # Kept notebook data beside the dataset; only measured, so the storage report covers it.
    notebook_root: str | None = option(None)


@dataclass(frozen=True, slots=True)
class CoinjoinAnalysisConfiguration(ConfigurationModel):
    program: (
        Literal[
            "parse_cj_logs",
            "parse_dumplings",
            "ww2_analyze_client",
            "scan_results_plot",
            "file_check",
            "visualize_coordinators",
            "perf_processing",
            "coinjoin_statistics",
        ]
        | None
    ) = option(None)
    actions: tuple[str, ...] = option(())
    cjtype: Literal["ww1", "ww2", "sw", "jm"] = option("ww2")
    target_paths: tuple[str, ...] = option(())
    load_config: str | None = option(None)
    env_vars: str | None = option(None)
    input_uri: str | None = option(None)
    filename: str | None = option(None)
    data_mode: Literal["emulation", "mainnet"] = option("emulation")


@dataclass(frozen=True, slots=True)
class LaunchOptions(ConfigurationModel):
    """Settings for this command only. Never sent to a conductor as experiment data."""

    runs_root: str | None = option(None)
    dry_run: bool = option(False)
    resume_run: bool = option(False)
    detach: bool = option(False)
    drive: bool = option(False)

    @property
    def runs_path(self) -> Path:
        return Path(required(self.runs_root, "runs_root"))


@dataclass(frozen=True, slots=True)
class Experiment(ConfigurationModel):
    """The reproducible run, including its identity, inputs, images and PBS budgets."""

    action: PipelineAction = option("full-run")
    engine: Engine = option("wasabi")
    coinjoin_type: CoinjoinType = option("wasabi2")
    scenario: str | None = option(None)
    run_id: str | None = option(None)
    run_timezone: str = option("Europe/Prague")
    min_input_count: int | None = option(None, minimum=1)
    # Mainnet baseline: the S3 prefix holding the Dumplings Scanner/ copy and its manifest.json.
    dumplings_uri: str | None = option(None)
    # With the baseline: the fixed prefix of the CoinJoin Explorer data the job brings up to date.
    explorer_uri: str | None = option(None)
    # CoinJoin Explorer's cj_browser directory on this host; the job then also renders its offline page.
    explorer_source: str | None = option(None)
    emulation_timeout: int = option(21600, minimum=1)
    emulation_retries: int = option(0, minimum=0, actions=("full-run",))
    kubernetes: KubernetesConfiguration = field(default_factory=KubernetesConfiguration)
    artifacts: ArtifactConfiguration = field(default_factory=ArtifactConfiguration)
    images: ImageConfiguration = field(default_factory=ImageConfiguration)
    coinjoin_analysis: CoinjoinAnalysisConfiguration = field(default_factory=CoinjoinAnalysisConfiguration)
    blocksci: BlockSciConfiguration = field(default_factory=BlockSciConfiguration)
    mainnet: MainnetSyncConfiguration = field(default_factory=MainnetSyncConfiguration)
    joinmarket: JoinMarketConfiguration = field(default_factory=JoinMarketConfiguration)
    mappings: MappingsConfiguration = field(default_factory=MappingsConfiguration)
    dumplings: DumplingsConfiguration = field(default_factory=DumplingsConfiguration)
    stages: StageConfiguration = field(default_factory=StageConfiguration)
    versions: VersionsConfiguration = field(default_factory=VersionsConfiguration)
    pbs: PBSConfiguration = field(default_factory=PBSConfiguration)
    stage_exporters: bool = option(False)
    _provided: frozenset[str] = field(default_factory=frozenset, repr=False, compare=False)

    @property
    def provided(self) -> frozenset[str]:
        """Model paths the input set explicitly, as opposed to defaults."""
        return self._provided

    @property
    def requested_stages(self) -> StageConfiguration:
        """Validation only considers explicit selections, including stages enabled by their PBS budgets."""
        return StageConfiguration(
            analysis=self.stages.analysis and "stages.analysis" in self.provided,
            blocksci=self.stages.blocksci and "stages.blocksci" in self.provided,
            mappings=self.stages.mappings and "stages.mappings" in self.provided,
            dumplings=self.stages.dumplings and "stages.dumplings" in self.provided,
        )

    @classmethod
    def from_mapping(cls, value, location=None):
        data = require_mapping(value, location or "configuration")
        model = decode_model(cls, data, location or "configuration")
        return replace(model, _provided=frozenset(flatten_mapping(data)))


LAUNCH_KEYS = frozenset(item.name for item in fields(LaunchOptions))


@dataclass(frozen=True, slots=True)
class PipelineConfiguration:
    """One flat YAML document, split at the input boundary into two independent values."""

    experiment: Experiment = field(default_factory=Experiment)
    launch: LaunchOptions = field(default_factory=LaunchOptions)

    @classmethod
    def from_mapping(cls, value):
        data = dict(require_mapping(value, "configuration"))
        launch = {key: data.pop(key) for key in LAUNCH_KEYS if key in data}
        return cls(Experiment.from_mapping(data), LaunchOptions.from_mapping(launch, "configuration"))

    def as_mapping(self) -> dict[str, object]:
        data = asdict(self.experiment)
        data.pop("_provided")
        data.update(asdict(self.launch))
        return data

    @classmethod
    def from_paths(cls, values: Mapping[str, object]):
        """A configuration from YAML paths such as ``artifacts.uri``, as command-line overrides give them."""
        mapping: dict[str, object] = {}
        for path, value in values.items():
            set_mapping_path(mapping, path, value)
        return cls.from_mapping(mapping)

    def validate(self) -> None:
        from .option_rules import cross_option_errors

        errors = cross_option_errors(self)
        if errors:
            raise ConfigurationError("; ".join(errors))


def require_mapping(value, location):
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{location} must be a mapping")
    return value


def without_none(annotation):
    """``X`` of ``X | None``; any other annotation unchanged."""
    if get_origin(annotation) in (Union, UnionType):
        return next(item for item in get_args(annotation) if item is not NoneType)
    return annotation


def decode_value(annotation, value, location):
    if annotation == dict[str, str]:
        mapping = require_mapping(value, location)
        if not mapping or not all(isinstance(k, str) and isinstance(v, str) for k, v in mapping.items()):
            raise ConfigurationError(f"{location} must map image names to digest references")
        return dict(mapping)
    if annotation == PodOverrides:
        try:
            return parse_overrides(value)
        except ValueError as error:
            raise ConfigurationError(f"{location}: {error}") from error
    if is_dataclass(annotation):
        return decode_model(annotation, value, location)
    origin, arguments = get_origin(annotation), get_args(annotation)
    if origin in (Union, UnionType):
        if value is None and NoneType in arguments:
            return None
        return decode_value(without_none(annotation), value, location)
    if origin is Literal:
        if value not in arguments or isinstance(value, bool):
            raise ConfigurationError(f"{location} must be one of: {', '.join(map(str, arguments))}")
        return value
    if origin is tuple:
        if arguments[0] is not str:
            if not isinstance(value, (list, tuple)):
                raise ConfigurationError(f"{location} must be a list")
            return tuple(decode_value(arguments[0], item, f"{location}[{index}]") for index, item in enumerate(value))
        values = [value] if isinstance(value, str) else value
        if not isinstance(values, (list, tuple)) or not all(isinstance(item, str) for item in values):
            raise ConfigurationError(f"{location} must be a string or a list of strings")
        return tuple(values)
    # Exact type: bool is an int subclass and must not pass as a number.
    valid = type(value) is annotation  # pylint: disable=unidiomatic-typecheck
    if annotation is float:
        valid = type(value) in (int, float) and math.isfinite(value)  # pylint: disable=unidiomatic-typecheck
        if valid:
            return float(value)
    if not valid:
        expected = {
            str: "a string",
            bool: "true or false",
            int: "an integer",
            float: "a finite number",
        }.get(annotation, str(annotation))
        raise ConfigurationError(f"{location} must be {expected}")
    return value


def decode_model(model_type, value, location):
    data = require_mapping(value, location)
    schema = {item.name: item for item in fields(model_type) if not item.name.startswith("_")}
    unknown = set(data) - schema.keys()
    if unknown:
        raise ConfigurationError(f"unsupported {location} key(s): {', '.join(sorted(map(str, unknown)))}")
    values = {}
    for key, raw in data.items():
        item = schema[key]
        value = decode_value(item.type, raw, f"{location}.{key}")
        minimum = item.metadata.get("minimum")
        if value is not None and minimum is not None and value < minimum:
            label = "positive" if minimum == 1 else "non-negative"
            raise ConfigurationError(f"{location}.{key} must be {label}")
        values[key] = value
    return model_type(**values)


def option_specs(model_type=None, prefix=""):
    """Yield (model path, field) for every setting the model declares."""
    if model_type is None:
        yield from option_specs(Experiment)
        yield from option_specs(LaunchOptions)
        return
    for item in fields(model_type):
        if item.name.startswith("_") or item.name == "action":
            continue
        path = f"{prefix}.{item.name}" if prefix else item.name
        annotation = item.type
        if is_dataclass(annotation):
            yield from option_specs(annotation, path)
        else:
            yield path, item


def flatten_mapping(data, prefix=""):
    for key, value in data.items():
        path = f"{prefix}.{key}" if prefix else key
        if isinstance(value, Mapping) and path not in {"kubernetes.resources", "kubernetes.pod_images"}:
            yield from flatten_mapping(value, path)
        else:
            yield path


def set_mapping_path(mapping, path, value):
    parts = path.split(".")
    for part in parts[:-1]:
        if mapping.get(part) is None:
            mapping[part] = {}
        if not isinstance(mapping[part], dict):
            raise ConfigurationError(f"{part} must be a mapping")
        mapping = mapping[part]
    mapping[parts[-1]] = value


def config_value(config, path):
    for part in path.split("."):
        config = getattr(config, part)
    return config


def replace_path(config, path, value):
    head, *tail = path.split(".", 1)
    if tail:
        value = replace_path(getattr(config, head), tail[0], value)
    return replace(config, **{head: value})
