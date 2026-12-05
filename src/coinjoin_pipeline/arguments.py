"""Command-line input: an experiment's YAML file and the few values one launch overrides."""

from __future__ import annotations

import argparse
import json
from dataclasses import MISSING, Field, fields
from functools import lru_cache
from pathlib import Path
from typing import Literal, get_args, get_origin, get_type_hints

import yaml

from .configuration import (
    ConfigurationError,
    ImageConfiguration,
    PipelineAction,
    PipelineConfiguration,
    option_specs,
    set_mapping_path,
    without_none,
)
from .console import EXIT_CODES
from .images import IMAGE_ENVIRONMENT


@lru_cache(maxsize=None)
def field_type(path: str):
    model = PipelineConfiguration
    for part in path.split("."):
        model = get_type_hints(model)[part]
    return without_none(model)


# Host commands that need no experiment; DELEGATING_UTILITIES parse their own arguments.
UTILITIES = (
    "version",
    "doctor",
    "pull",
    "watch",
    "status",
    "stop",
    "download-report",
    "clean-s3",
    "runs",
    "scenarios",
)
DELEGATING_UTILITIES = frozenset({"watch", "status", "stop", "download-report", "clean-s3", "runs", "scenarios"})
UTILITY_SUMMARIES = {
    "version": "print the CLI version and the default component images",
    "doctor": "check the container runtime, the runs root and the default images",
    "pull": "pull every component image with the container runtime",
    "watch": "stream Kubernetes and PBS logs of one run",
    "status": "report the PBS, Kubernetes and S3 marker state of runs",
    "stop": "delete a run's Kubernetes resources and cancel its PBS jobs",
    "download-report": "download the finished unified report of an S3 run",
    "clean-s3": "delete S3 artifacts of one run or a whole run root",
    "runs": "list, inspect or validate local run directories",
    "scenarios": "list, show or validate the packaged scenarios",
}
ACTION_SUMMARIES = {
    "full-run": "emulate a new run, then analyze it and export its report",
    "emulate": "emulate a new run only",
    "analyze": "BlockSci analysis of run_dir",
    "export": "unified report of run_dir",
    "coinjoin-analysis": "baseline coinjoin-analysis of run_dir or all_runs",
    "mappings": "Wasabi mappings and Sake of run_dir on PBS",
    "pbs-from-s3": "submit PBS analysis jobs for a run already in S3",
    "mainnet-sync": "synchronize Bitcoin Core, Dumplings and the BlockSci index on PBS",
    "initialize": "pull the emulation and analysis images through Compose",
    "clean": "remove the local pipeline containers and volumes (needs yes: true)",
    "external-analyze": "analyze an external Bitcoin datadir against a baseline",
}

# The command line sets only what belongs to one launch or to this host, never the experiment.
# They override the YAML file; the utilities accept the host ones (runtime, runs root, images).
OVERRIDES = {
    "dry_run": "--dry-run",
    "run_id": "--run-id",
    "run_dir": "--run-dir",
    "resume_run": "--resume-run",
    "detach": "--detach",
    "drive": "--drive",
    "runs_root": "--runs-root",
    "runtime": "--runtime",
    "images.version": "--version",
    "images.registry": "--image-registry",
    "images.local_build": "--local-build",
    **{
        f"images.{item.name}": f"--{item.name.replace('_', '-')}-image"
        for item in fields(ImageConfiguration)
        if item.name not in {"version", "registry", "local_build"}
    },
}
HOST_OVERRIDES = frozenset(path for path in OVERRIDES if path in {"runtime", "runs_root"} or path.startswith("images."))
# Replaces one YAML key for this launch; the manifest records the command and the resolved configuration.
SET_FLAG = "--set"

# Sections of the YAML reference by the first segment of the model path; top-level keys are "".
SECTIONS = {
    "": ("run options", None),
    "kubernetes": ("Kubernetes driver", "Used with driver kubernetes."),
    "artifacts": ("artifact backend", "Required by artifacts.backend s3 and by pbs-from-s3."),
    "images": (
        "component images",
        "Each image is its key or override, else its environment variable, else the images.local_build tag, "
        "else the release tag images.version.",
    ),
    "stages": ("PBS stages", "Run an analyzer as a PBS job instead of a local container."),
    "blocksci": ("BlockSci", "Reusable tasks are submitted with pbs-from-s3 stages.blocksci."),
    "joinmarket": ("JoinMarket detector", None),
    "mappings": ("Wasabi mappings and Sake", "Used with stages.mappings (Wasabi runs only)."),
    "dumplings": ("Dumplings over the emulated chain", "Used with stages.dumplings (S3 runs only)."),
    "coinjoin_analysis": (
        "coinjoin-analysis programs",
        "Run one upstream program instead of the default baseline; see docs/coinjoin-analysis-operations.md.",
    ),
    "pbs": (
        "PBS resources and images",
        "A stage's pbs.<stage>.* value overrides the shared pbs.* fallback, which overrides the stage's default.",
    ),
    "mainnet": ("mainnet-sync", "Only for action mainnet-sync; see docs/mainnet-synchronization.md."),
    "external": ("external-analyze", "Only for action external-analyze."),
}

# Help text by model path. The default is appended automatically.
HELP = {
    "runtime": "container runtime for local stages",
    "runs_root": "directory holding the run directories (default: $EMULATION_LOGS_DIR, else ./coinjoin-runs)",
    "engine": "CoinJoin implementation to emulate and analyze",
    "coinjoin_type": "protocol the analyzers look for (default: joinmarket for engine joinmarket)",
    "driver": "where the emulation runs",
    "scenario": "scenario JSON file, or the file name of a packaged scenario",
    "run_dir": "existing run, as a name inside the runs root or a path to it",
    "run_id": "run ID; emulate and full-run generate <timestamp>_<scenario> when omitted",
    "run_timezone": "IANA timezone of generated run IDs",
    "min_input_count": (
        "Wasabi minimum input count for BlockSci detection and clustering "
        "(default: BlockSci's height-aware threshold; small regtest rounds need an explicit value)"
    ),
    "dry_run": "validate and print the plan without starting containers, jobs or uploads",
    "parallel": "run the local analysis stages of a full-run in parallel",
    "resume_run": (
        "continue the S3 full-run of run_id from its markers and recorded PBS jobs "
        "after the process that drove it died; give the original configuration"
    ),
    "detach": (
        "S3 full-run: return once the PBS job that drives the run is submitted, instead of "
        "following it to its end; the run goes on without this command either way"
    ),
    "drive": (
        "S3 full-run: drive the run in this process from its records in S3 instead of submitting "
        "the PBS job that does; this is what that job itself runs"
    ),
    "pbs.conductor.queue": "PBS queue of the job that drives an S3 full-run (MetaCentrum: oven); unset: the default queue",
    "pbs.conductor.modules": (
        "environment modules that job loads on its node before the pipeline (module add), for what the "
        "node lacks beside its Python 3.10+ with PyYAML, s5cmd and PBS client (MetaCentrum: kubectl/1.22.2)"
    ),
    "pbs.conductor.mem": "memory of that job",
    "pbs.conductor.walltime": (
        "walltime of that job; unset: every emulation attempt and every stage's walltime with its queue margin"
    ),
    "all_runs": "run coinjoin-analysis over every run in the runs root",
    "yes": "confirm the destructive clean action",
    "analysis_action": "collect_docker collects the emulator logs first; analyze_only needs an existing baseline",
    "dumplings_uri": "S3 prefix holding the Dumplings Scanner/ copy and its manifest.json, used as the mainnet baseline",
    "explorer_uri": (
        "with dumplings_uri: parse every protocol and update the CoinJoin Explorer data under this fixed S3 prefix"
    ),
    "explorer_source": "CoinJoin Explorer's cj_browser directory; with explorer_uri the job also renders its page",
    "emulation_timeout": "seconds to wait for the emulation before giving up",
    "emulation_retries": (
        "S3 full-run: how many times a failed or timed-out emulation runs again under the same run ID; "
        "each failed attempt moves to .pipeline/attempts/<n>/ of the run prefix. The job that drives the "
        "run also drives it again that many times after S3, Kubernetes or PBS failed it, not after a "
        "setup only the user can fix (a missing kubeconfig, credentials Kubernetes rejects)"
    ),
    "stage_exporters": "always upload the exporters into the S3 run prefix, even when no PBS stage needs them",
    "kubernetes.namespace": "namespace of the run's Kubernetes resources",
    "kubernetes.reuse_namespace": "use an existing namespace instead of creating and deleting one",
    "kubernetes.kubeconfig": "kubeconfig file (default: ~/.kube/config)",
    "kubernetes.image_prefix": "registry prefix the emulator uses for its infrastructure images",
    "kubernetes.btc_datadir": "shared Bitcoin datadir of the Kubernetes emulation (shared-storage backend only)",
    "kubernetes.copy_to_host": "copy the emulation's Bitcoin data to the host (shared-storage backend only)",
    "kubernetes.infrastructure_local_build": "let the emulator build its infrastructure images locally",
    "kubernetes.distributor_startup_timeout": (
        "seconds the Wasabi distributor may take to start in the S3 emulation Job (default: the emulator's own)"
    ),
    "kubernetes.btc_node_image": "Bitcoin node image of the S3 emulation",
    "kubernetes.btc_node_initial_block_count": ("blocks the S3 emulation's Bitcoin node mines before the run"),
    "kubernetes.image_pull_policy": ("imagePullPolicy of the S3 emulation's pods"),
    "kubernetes.planned_quota": (
        "JSON object of the run's peak ResourceQuota use, e.g. "
        '\'{"requests.cpu": "21.7", "requests.memory": "68719476736"}\'; the S3 emulation Job '
        "carries it as the coinjoin.io/planned-quota annotation so a queue can reserve the space "
        "before the emulator has created every pod"
    ),
    "kubernetes.owner": (
        "login of whoever launches the run, set as the coinjoin.owner label of the S3 emulation's "
        "Job, Secret and pods so a shared namespace shows whose they are"
    ),
    "artifacts.backend": "where run artifacts are kept between stages",
    "artifacts.uri": "S3 run root, for example s3://bucket/runs",
    "artifacts.endpoint_url": "S3-compatible HTTP(S) endpoint URL",
    "artifacts.secret_name": (
        "existing Kubernetes Secret with the S3 credentials of the emulation Job; without it the "
        "frontend creates a temporary Secret per run from artifacts.credentials_file and deletes it after the upload"
    ),
    "artifacts.credentials_file": "absolute path of the s5cmd credentials file on the frontend",
    "artifacts.profile": "profile name inside the credentials file",
    "images.version": "release tag of every component image; `cjp version` prints the CLI version",
    "images.registry": (
        "registry and owner of the project's images, e.g. ghcr.io/you (also $COINJOIN_IMAGE_REGISTRY; "
        "default: ghcr.io/ondrejman)"
    ),
    "images.local_build": "use the images ./run-all.sh local builds (*:local)",
    "images.uploader": "S3 uploader image (default: container/uploader.image)",
    "images.unified_report": ("unified-report job image (default: container/unified-report.image)"),
    "stages.analysis": "run coinjoin-analysis as a PBS job",
    "stages.blocksci": "run BlockSci as a PBS job",
    "stages.mappings": "run the Wasabi mappings enumerator and Sake as PBS jobs",
    "stages.dumplings": (
        "run Dumplings over the exported regtest chain as a PBS job (S3 runs; on by default for a full-run over S3 "
        "that runs an analyzer)"
    ),
    "dumplings.image": "image running the Dumplings scanner of stages.dumplings",
    "dumplings.core_image": "image running the regtest Bitcoin Core that serves the chain to Dumplings",
    "blocksci.workflow": "combined parses and detects in one job; reusable keeps the index; cached reuses one",
    "blocksci.task": "what the BlockSci job does; detect is the regular analysis",
    "blocksci.script": "Python script run over the parsed index (local analyze, or blocksci.task script)",
    "blocksci.cache_source_run_id": "run whose BlockSci index cache this task reads",
    "blocksci.notebook_port": "preferred Jupyter port of blocksci.task notebook (1024-65535)",
    "blocksci.notebook_vnode": "require this PBS vnode for blocksci.task notebook",
    "blocksci.notebooks_dir": "notebook directory of blocksci.task notebook",
    "blocksci.external_bitcoin_datadir": "Bitcoin datadir to parse (reusable parse or cached update)",
    "blocksci.bitcoin_blocks_uri": "S3 prefix of a bitcoin-block-archive to parse (reusable parse or cached update)",
    "blocksci.external_blocksci_dir": "existing BlockSci index directory for a reusable parse",
    "blocksci.external_baseline_uri": "S3 URI of the baseline compared by blocksci.task external",
    "blocksci.external_false_cjtxs_uri": "S3 URI of curated Dumplings false positives (false_cjtxs.json)",
    "blocksci.network": "chain of an external Bitcoin source",
    "blocksci.max_block": "last height to parse from an external Bitcoin source",
    "blocksci.expected_block_hash": "expected block hash at blocksci.max_block (required for mainnet archives)",
    "blocksci.pin_height": "script or external task: the last height the analysis may see",
    "blocksci.scan_start_height": "script or external task: first scanned height (inclusive)",
    "blocksci.scan_end_height": "script or external task: end of the scanned range (exclusive)",
    "blocksci.index_dir": (
        "persistent BlockSci index under /storage/ or /scratch/multijob-<location>/ instead of the S3 cache"
    ),
    "blocksci.index_backup_uri": "S3 prefix of the persistent index's backup (one archive and its manifest)",
    "blocksci.index_state_uri": (
        "Fixed S3 prefix of the persistent index's parse, update and backup jobs in place of the run prefix; "
        "each job replaces its markers and manifest there and keeps its logs under logs/<run-id>/"
    ),
    "blocksci.index_in_scratch": "script, external or notebook task: restore the index backup into the job's scratch",
    "blocksci.restore_index": "notebook task: fill an incomplete index directory from the backup and keep it there",
    "blocksci.dumplings_uri": (
        "with blocksci.index_in_scratch or blocksci.restore_index: S3 prefix of the Dumplings copy placed "
        "next to the index, seen at /mnt/dumplings"
    ),
    "blocksci.dumplings_dir": "notebook task over an index read in place: Scanner/ read in place, seen at /mnt/dumplings",
    "blocksci.storage_report_uri": "with blocksci.restore_index: S3 object receiving the kept copy's size",
    "pbs.image": "Singularity image of every PBS stage without its own pbs.*_image",
    "pbs.bitcoin_datadir": "Bitcoin datadir the PBS BlockSci stage reads",
    "coinjoin_analysis.actions": "program operation (repeatable)",
    "coinjoin_analysis.target_paths": "program target path (repeatable)",
    "coinjoin_analysis.input_uri": "S3 input of the program (pbs-from-s3)",
    "coinjoin_analysis.input_dir": "local input directory of the program (coinjoin-analysis)",
    "coinjoin_analysis.research.input_indices": "input index (repeatable)",
    "coinjoin_analysis.research.output_indices": "output index (repeatable)",
    "external.bitcoin_datadir": "Bitcoin datadir to analyze",
    "external.baseline": "baseline to compare the detections against",
    "external.false_cjtxs": "false_cjtxs.json applied to the baseline (repeatable)",
    "external.min_free_gb": "free space the run directory needs, in GiB (default: 20)",
    "external.resume": "resume the external analysis of run_id",
    "external.network": "chain of the external Bitcoin datadir",
    "joinmarket.detector": "deprecated subset-matching JoinMarket scan of the report; definite matches more strictly",
    "joinmarket.min_base_fee": (
        "deprecated subset-matching scan: smallest fee allowance of one participant, in satoshis"
    ),
    "joinmarket.percentage_fee": (
        "deprecated subset-matching scan: fee allowance as a fraction of the participant's amount, if larger"
    ),
    "joinmarket.max_depth": "deprecated subset-matching scan: backtracking steps per transaction before it gives up",
    "mappings.mining_fee_rate": "enumerator: mining fee rate deducted from the inputs, in sat/vB",
    "mappings.coordination_fee_rate": "enumerator: coordination fee rate deducted from the inputs, as a fraction",
    "mappings.max_decomposition_fee": (
        "enumerator: largest difference between the inputs and outputs of one sub-mapping, in satoshis"
    ),
    "mappings.mode": "enumerator: numeric counts mappings between amounts, all counts every mapping between coins",
    "mappings.timeout": "enumerator: seconds per transaction before its first attempt stops",
    "mappings.retry_timeout": "enumerator: seconds of the one retry a timed-out transaction gets",
    "mappings.sake_seed": "seed of Sake's random decompositions; one seed reproduces a result",
    "mainnet.target_height": (
        "height at which Core stops downloading and the chain is frozen for the other jobs (default: the tip)"
    ),
    "mainnet.network": "chain to synchronize; bitcoin_regtest is for isolated validation runs",
    "mainnet.scan_start_height": "regtest validation only: first height Dumplings scans (mainnet: 336861)",
    "mainnet.root": "dataset directory on the multijob scratch holding Core, Dumplings and the block archive state",
    "mainnet.state_uri": "fixed S3 prefix of the synchronization's markers, progress and per-run logs",
    "mainnet.backup_uri": "S3 prefix of the Core checkpoint backup",
    "mainnet.blocks_uri": "S3 prefix of the bitcoin-block-archive the producer writes",
    "mainnet.dumplings_uri": "S3 prefix of the published Dumplings Scanner/ copy and its manifest",
    "mainnet.core_image": "image running Bitcoin Core and the block archiver",
    "mainnet.dumplings_image": "image running the Dumplings scanner",
    "mainnet.dbcache_mb": "Core -dbcache in MB; at most a quarter of the producer job's memory, Dumplings needs the rest",
    "mainnet.reorg_reserve": "blocks below the frozen tip that pruning keeps, so a reorganization can be undone",
    "mainnet.poll_seconds": "seconds between progress checks of the running jobs",
    "mainnet.clear_after_sync": "empty the dataset after the last job; the next restore job refills it from S3",
    "mainnet.explorer_run_id": (
        "run ID of a Dumplings baseline after the checkpoint that updates the CoinJoin Explorer data at explorer_uri"
    ),
    "mainnet.notebook_root": "notebook data kept beside the dataset, measured in the storage report",
    "coinjoin_analysis.program": (
        "coinjoin-analysis program to run alone: locally with coinjoin-analysis, on PBS with pbs-from-s3"
    ),
    "coinjoin_analysis.cjtype": "--cjtype of the program; parse_cj_logs and the positional programs take none",
    "coinjoin_analysis.load_config": "configuration file of parse_cj_logs or parse_dumplings, relative to the input",
    "coinjoin_analysis.env_vars": "the program's --env_vars: KEY=VALUE pairs separated by ';' that set its switches",
    "coinjoin_analysis.filename": "scan_results_plot: the Scanner file to plot, without .json",
    "coinjoin_analysis.data_mode": "whether the input is labelled emulation data or unlabelled mainnet data",
    "coinjoin_analysis.research.txid": "analyze_tx_size: transaction to analyze",
    "coinjoin_analysis.research.tx_hex": "analyze_tx_size: raw transaction hex, instead of looking it up",
    "coinjoin_analysis.research.transaction_file": "analyze_tx_size: input file holding the raw transaction",
    "coinjoin_analysis.research.allow_network": (
        "mainnet only: let analyze_tx_size fetch the transaction and update_txids_with_wabisator the coordinators"
    ),
    "coinjoin_analysis.research.min_wallets": "generate_llm_inputs: fewest wallets a coinjoin needs to be included",
    "coinjoin_analysis.research.depth": "generate_llm_inputs: how many coinjoins deep the inputs are traced",
    "coinjoin_analysis.research.permute_inputs": "generate_llm_inputs: shuffle the inputs of each sample",
    "coinjoin_analysis.research.permute_outputs": "generate_llm_inputs: shuffle the outputs of each sample",
    "coinjoin_analysis.research.force_limit_anon_score": "generate_llm_inputs: cap on the anonymity score of a coin",
    "coinjoin_analysis.research.plot": "generate_llm_inputs: also plot where the wallets leave the coinjoins",
    "coinjoin_analysis.research.coordinator_file": (
        "update_txids_with_wabisator: coordinator mapping to update (default: the image's txid_coord.json)"
    ),
    **{
        f"images.{component}": f"{component.replace('_', '-')} image (also ${variable})"
        for component, variable in IMAGE_ENVIRONMENT.items()
    },
    **{
        f"pbs.{component}_image": f"Singularity image of the {component.replace('_', '-')} PBS stage"
        for component in ("blocksci", "coinjoin_analysis", "mappings_enumerator", "sake")
    },
    **{
        f"pbs.{name}": f"shared fallback {name.replace('_', '-')} of every PBS stage"
        for name in ("ncpus", "mem", "scratch", "scratch_type", "walltime")
    },
}


def option_help(path: str, item: Field) -> str:
    """Help text of one setting with its effective default."""
    parts = path.split(".")
    if path in HELP:
        text = HELP[path]
    elif parts[0] == "pbs" and len(parts) == 3:
        stage, name = parts[1], parts[2]
        text = f"{stage.replace('_', '-')} PBS job {name.replace('_', '-')}"
        if name == "multijob":
            text += " scratch location"
        else:
            text += f"; falls back to pbs.{name}"
    else:
        text = HELP.get(path, "")
    default = item.default
    if default is not MISSING and default not in (None, False, ()):
        text += f" [default: {default}]"
    return text


def _metavar(path: str) -> str:
    if path.startswith("images.") and path != "images.version":
        return "IMAGE"
    return path.rsplit(".", 1)[-1].upper()


def action_index(argv: list[str]) -> int | None:
    """Return the position of the command word, skipping options and their values."""
    takes_value = {SET_FLAG, *(flag for path, flag in OVERRIDES.items() if field_type(path) is not bool)}
    index = 0
    while index < len(argv):
        token = argv[index]
        if token == "--":
            return None
        if not token.startswith("-"):
            return index
        index += 2 if token in takes_value else 1
    return None


def action_word(argv: list[str]) -> str | None:
    index = action_index(argv)
    return None if index is None else argv[index]


def yaml_reference() -> list[str]:
    """Every YAML key with its help text, grouped like the model."""
    sections: dict[str, list[str]] = {section: [] for section in SECTIONS}
    for path, item in option_specs():
        sections[path.split(".", 1)[0] if "." in path else ""].append(f"    {path}  {option_help(path, item)}")
    lines = []
    for section, (title, text) in SECTIONS.items():
        lines += ["", f"  {title}:" + (f" {text}" if text else ""), *sections[section]]
    return lines


def _epilog() -> str:
    width = max(map(len, (*ACTION_SUMMARIES, *UTILITY_SUMMARIES)))
    lines = ["actions (the YAML key action):"]
    lines += [f"  {name:<{width}}  {summary}" for name, summary in ACTION_SUMMARIES.items()]
    delegating = [name for name in UTILITIES if name in DELEGATING_UTILITIES]
    own_help = ", ".join(delegating[:-1]) + " and " + delegating[-1]
    lines += ["", f"utilities ({own_help} accept their own --help):"]
    lines += [f"  {name:<{width}}  {summary}" for name, summary in UTILITY_SUMMARIES.items()]
    lines += [
        "",
        "examples:",
        "  cjp run examples/metacentrum-regtest-s3.yaml --dry-run",
        "  cjp run examples/stages/analyze.yaml --run-dir <run-id>",
        "  cjp run examples/metacentrum-regtest-s3.yaml --set pbs.ncpus=4 --set stages.mappings=false --dry-run",
        "  cjp watch --run-id <run-id> --pbs-only",
        "",
        "YAML keys:",
        *yaml_reference(),
        "",
        "exit codes:",
    ]
    lines += [f"  {code:<3}  {meaning}" for code, meaning in EXIT_CODES]
    return "\n".join(lines)


def build_parser(paths: set[str] | frozenset[str] | None = None, *, add_help: bool = True) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cjp",
        usage="cjp run CONFIG.yaml [OVERRIDES]\n       cjp UTILITY [UTILITY OPTIONS]",
        description="Run a CoinJoin experiment described by a YAML file.",
        add_help=add_help,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=_epilog(),
    )
    parser.add_argument("command", nargs="?", default=argparse.SUPPRESS, help="run, or a utility (listed below)")
    group = parser.add_argument_group("overrides", "Replace the YAML file's value for this launch.")
    if paths is None:
        group.add_argument(
            SET_FLAG,
            dest=SET_FLAG,
            action="append",
            default=argparse.SUPPRESS,
            metavar="KEY=VALUE",
            help=(
                "set one YAML key listed below (repeatable); a string key takes VALUE as written, "
                'any other reads it as JSON (true, 4, 1.5, ["a", "b"], null)'
            ),
        )
    for path, flag in OVERRIDES.items():
        if paths is not None and path not in paths:
            continue
        annotation = field_type(path)
        options: dict[str, object] = {"dest": path, "default": argparse.SUPPRESS, "help": HELP.get(path, "")}
        if annotation is bool:
            options["action"] = "store_true"
        elif get_origin(annotation) is Literal:
            options.update(choices=get_args(annotation))
        else:
            options.update(type=annotation, metavar=_metavar(path))
        group.add_argument(flag, **options)  # type: ignore[arg-type]
    return parser


def _read_yaml(path: Path) -> dict[str, object]:
    try:
        data = yaml.safe_load(path.expanduser().read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as error:
        raise ConfigurationError(f"cannot read configuration {path}: {error}") from error
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise ConfigurationError("configuration must be a mapping")
    if "action" not in data:
        raise ConfigurationError(f"configuration {path} has no action; add one, e.g. `action: full-run`")
    return data


def parse_setting(item: str) -> tuple[str, object]:
    """The YAML key and value of one `--set KEY=VALUE`."""
    path, separator, raw = item.partition("=")
    if not separator or not path:
        raise ConfigurationError(f"{SET_FLAG} expects KEY=VALUE, got {item!r}")
    if path in OVERRIDES:
        raise ConfigurationError(f"{SET_FLAG} {path}: use {OVERRIDES[path]} instead")
    if path != "action" and path not in {known for known, _ in option_specs()}:
        raise ConfigurationError(f"{SET_FLAG}: unknown YAML key {path!r}; cjp --help lists them")
    annotation = field_type(path)
    # A string is taken as written, so 00:30:00 or a JSON quota stays the text the key expects.
    if annotation is str or get_origin(annotation) is Literal:
        return path, raw
    if get_origin(annotation) is tuple and get_args(annotation)[0] is str and not raw.startswith("["):
        return path, raw
    try:
        return path, json.loads(raw)
    except ValueError:
        # The configuration rejects it and names the type the key expects.
        return path, raw


def load_configuration(argv: list[str]) -> PipelineConfiguration:
    """Decode `cjp run CONFIG.yaml [OVERRIDES]` into one configuration."""
    index = action_index(argv)
    word = None if index is None else argv[index]
    if index is None or word != "run":
        if word in get_args(PipelineAction):
            raise ConfigurationError(
                f"experiments run from YAML: put `action: {word}` in a file and start it with cjp run FILE.yaml"
            )
        raise ConfigurationError(
            f"unknown command {word!r}; start an experiment with cjp run CONFIG.yaml, "
            f"or a utility: {', '.join(UTILITIES)}"
        )
    head, tail = argv[:index], argv[index + 1 :]
    if tail[:1] and tail[0] in {"-h", "--help"}:
        build_parser().parse_args(["--help"])
    if not tail or tail[0].startswith("-"):
        raise ConfigurationError("run requires a YAML configuration path: cjp run CONFIG.yaml")
    data = _read_yaml(Path(tail[0]))
    parsed = vars(build_parser().parse_args([*head, *tail[1:]]))
    if "command" in parsed:
        raise ConfigurationError(f"unexpected argument {parsed['command']!r} after the configuration path")
    # The named overrides come last, so --run-id and the others never lose to a key below them.
    for item in parsed.pop(SET_FLAG, []):
        set_mapping_path(data, *parse_setting(item))
    for path, value in parsed.items():
        set_mapping_path(data, path, value)
    return PipelineConfiguration.from_mapping(data)
