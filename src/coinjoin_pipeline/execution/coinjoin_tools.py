"""Adapters for the existing public coinjoin-analysis commands; no analyzer extensions."""

from __future__ import annotations

from pathlib import Path, PurePosixPath
import shlex
from typing import TYPE_CHECKING

from coinjoin_pipeline.storage.s3 import validate_artifact_uri

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import CoinjoinAnalysisConfiguration, PipelineConfiguration

PROGRAM_ACTIONS = {
    "parse_cj_logs": ("collect_local", "collect_docker", "analyze_only"),
    "parse_dumplings": (
        "process_dumplings",
        "detect_false_positives",
        "detect_coordinators",
        "split_coordinators",
        "plot_coinjoins",
    ),
    "ww2_analyze_client": ("process_as25as38", "process_emulations", "compute_num_predict_matrix"),
    "scan_results_plot": (),
    "file_check": (),
    "visualize_coordinators": (),
    "perf_processing": (),
    # The CRoCS daily workflow over a Dumplings snapshot; its operations are the protocols to process.
    "coinjoin_statistics": ("wasabi2", "wasabi1", "joinmarket"),
}
POSITIONAL_PROGRAMS = frozenset({"scan_results_plot", "file_check", "visualize_coordinators", "perf_processing"})
# Sequences of existing coinjoin-analysis commands, run by a shipped shell script.
WORKFLOW_PROGRAMS = frozenset({"coinjoin_statistics"})
WORKFLOW_SCRIPTS = {"coinjoin_statistics": Path(__file__).parent / "pbs/templates/coinjoin_statistics.sh"}
MAINNET_PROGRAMS = frozenset({"parse_dumplings", "visualize_coordinators", "coinjoin_statistics"})


def relative_path(value: str) -> bool:
    path = PurePosixPath(value)
    return bool(value) and not path.is_absolute() and ".." not in path.parts and "\x00" not in value


def needs_external_input(options: CoinjoinAnalysisConfiguration) -> bool:
    return (
        options.program in {"parse_dumplings", *POSITIONAL_PROGRAMS, *WORKFLOW_PROGRAMS}
        or options.actions == ("collect_local",)
        or (options.program == "ww2_analyze_client" and options.actions != ("process_emulations",))
    )


def option_errors(config: PipelineConfiguration) -> list[str]:
    options = config.coinjoin_analysis
    if options.program is None:
        return (
            ["coinjoin_analysis options require coinjoin_analysis.program"]
            if any(path.startswith("coinjoin_analysis.") for path in config.provided)
            else []
        )
    return [
        *_data_mode_errors(options),
        *_placement_errors(config),
        *_operation_errors(options),
        *_input_errors(config),
    ]


def _data_mode_errors(options: CoinjoinAnalysisConfiguration) -> list[str]:
    """Mainnet operations read public-chain data; emulation operations need wallet labels."""
    errors = []
    if options.program in MAINNET_PROGRAMS and options.data_mode != "mainnet":
        errors.append(f"{options.program} is a mainnet operation; set coinjoin_analysis.data_mode mainnet")
    if options.program == "parse_cj_logs" and options.data_mode != "emulation":
        errors.append(f"{options.program} requires emulation data with wallet labels")
    if options.program == "ww2_analyze_client":
        if options.data_mode == "mainnet" and "process_emulations" in options.actions:
            errors.append("process_emulations belongs to emulation data")
        if options.data_mode == "emulation" and any(action != "process_emulations" for action in options.actions):
            errors.append("as25/as38 client experiments and their prediction matrix belong to mainnet")
    return errors


def _placement_errors(config: PipelineConfiguration) -> list[str]:
    """Analyzer operations run alone on PBS through pbs-from-s3."""
    errors = []
    if config.action != "pbs-from-s3":
        errors.append("coinjoin_analysis.program requires pbs-from-s3")
    elif not config.stages.analysis:
        errors.append("coinjoin_analysis.program on PBS requires stages.analysis")
    if config.stages.blocksci or config.stages.mappings or config.dumplings_uri:
        errors.append("coinjoin-analysis operations run alone; disable BlockSci and mappings")
    return errors


def _operation_errors(options: CoinjoinAnalysisConfiguration) -> list[str]:
    """The selected operations and the switches the program accepts."""
    errors = []
    program = options.program or ""
    allowed = PROGRAM_ACTIONS[program]
    if allowed and not options.actions:
        errors.append("choose at least one coinjoin_analysis.actions")
    if any(action not in allowed for action in options.actions):
        errors.append(f"invalid operation for {program}; choose from {', '.join(allowed)}")
    if program == "parse_cj_logs" and len(options.actions) != 1:
        errors.append("parse_cj_logs accepts exactly one operation")
    if program == "scan_results_plot":
        filename = options.filename
        if not filename or not relative_path(filename) or "/" in filename or filename.endswith(".json"):
            errors.append("scan_results_plot requires coinjoin_analysis.filename (a filename without .json)")
    elif options.filename is not None:
        errors.append("coinjoin_analysis.filename is only supported by scan_results_plot")
    if program in POSITIONAL_PROGRAMS and (options.env_vars or options.load_config):
        errors.append(f"{program} has no --env_vars or --load-config option")
    if program in WORKFLOW_PROGRAMS:
        if options.env_vars or options.load_config or options.target_paths:
            errors.append(f"{program} sets its own switches and paths; choose only its protocols")
        if len(set(options.actions)) != len(options.actions):
            errors.append(f"{program} lists each protocol once")
    if options.load_config and program not in {"parse_cj_logs", "parse_dumplings"}:
        errors.append("coinjoin_analysis.load_config is supported by parse_cj_logs and parse_dumplings")
    return errors


def _input_errors(config: PipelineConfiguration) -> list[str]:
    """Target paths stay inside the input dataset, which comes from S3."""
    options = config.coinjoin_analysis
    errors = []
    if options.program != "parse_cj_logs" and len(options.target_paths) > 1:
        errors.append(f"{options.program} accepts only one target path")
    if options.program == "perf_processing" and not options.target_paths:
        errors.append("perf_processing requires coinjoin_analysis.target_paths pointing to a CSV file")
    if any(
        not relative_path(path)
        for path in (*options.target_paths, *([options.load_config] if options.load_config else []))
    ):
        errors.append("analysis target/config paths must be relative to the input and must not contain '..'")
    if needs_external_input(options) and not options.input_uri:
        errors.append("this operation needs its own input dataset (coinjoin_analysis.input_uri)")
    if options.input_uri:
        try:
            validate_artifact_uri(options.input_uri)
        except ValueError as error:
            errors.append(f"invalid analysis input URI: {error}")
        if config.action != "pbs-from-s3":
            errors.append("coinjoin_analysis.input_uri requires pbs-from-s3")
    return errors


def command_argv(options: CoinjoinAnalysisConfiguration, run_id: str) -> list[str]:
    """Pass public CLI flags as values, retaining multiple actions/targets where supported."""
    if options.program not in PROGRAM_ACTIONS:
        raise ValueError("select a coinjoin-analysis program")
    if options.program in WORKFLOW_PROGRAMS:
        return ["bash", f"/work/{options.program}.sh", *options.actions]
    default = (
        run_id if options.program == "ww2_analyze_client" and not options.input_uri else "."
    )
    targets = [str(PurePosixPath("/work/input") / path) for path in options.target_paths or (default,)]
    module = "helpers.perf_processing" if options.program == "perf_processing" else f"cj_process.{options.program}"
    argv = ["python", "-m", module]
    if options.program in POSITIONAL_PROGRAMS:
        return [*argv, targets[0], *([options.filename or ""] if options.program == "scan_results_plot" else [])]
    if options.program != "parse_cj_logs":
        argv.extend(["--cjtype", options.cjtype])
    for action in options.actions:
        argv.extend(["--action", action])
    for target in targets:
        argv.extend(["--target-path", target])
    if options.load_config:
        argv.extend(["--load-config", str(PurePosixPath("/work/input") / options.load_config)])
    if options.env_vars:
        argv.extend(["--env_vars", options.env_vars])
    return argv


def command(options: CoinjoinAnalysisConfiguration, run_id: str) -> str:
    return shlex.join(command_argv(options, run_id))
