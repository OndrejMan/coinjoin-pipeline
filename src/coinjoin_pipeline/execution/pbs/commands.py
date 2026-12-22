"""In-container command builders for PBS stages."""

from __future__ import annotations

import shlex
from typing import Literal

from exporters.artifact_paths import BLOCKSCI_CONFIG_FILE, BLOCKSCI_CUSTOM_ANALYSIS_DIR

from coinjoin_pipeline.configuration import Experiment
from coinjoin_pipeline.execution.pbs_settings import pbs_image
from coinjoin_pipeline.registry import ImagePins
from coinjoin_pipeline.storage.s3 import shell_assignment

from coinjoin_pipeline.node.stage import CONTAINER_RUNS_ROOT, CONTAINER_SELECTED_ROOT
from .defaults import BLOCKSCI_IMAGE_PYTHON_COMMAND
from .validation import require_notebook_port, require_safe_image


def blocksci_pbs_command(run_id: str, config: Experiment, *, pins: ImagePins | None = None) -> str:
    """Parse and detect in one job; the report is a stage of its own."""
    return worker_command("run", run_id, config, pins=pins)


def blocksci_parse_pbs_command(
    run_id: str,
    *,
    coin_type: str = "bitcoin_regtest",
    disk_path: str = "/mnt/data/regtest",
    max_block_expression: str = "$((PBS_EXPORTED_MAX_BLOCK + 1))",
) -> str:
    return (
        f"{BLOCKSCI_IMAGE_PYTHON_COMMAND} /mnt/exporters/worker.py parse "
        f"--run-dir {shlex.quote(CONTAINER_RUNS_ROOT + '/' + run_id)} "
        f"--network {shlex.quote(coin_type)} --disk {shlex.quote(disk_path)} "
        f"--max-block {max_block_expression}"
    )


def blocksci_update_pbs_command(run_id: str) -> str:
    return (
        f"{BLOCKSCI_IMAGE_PYTHON_COMMAND} /mnt/exporters/worker.py update "
        f"--run-dir {shlex.quote(CONTAINER_RUNS_ROOT + '/' + run_id)}"
    )


def blocksci_analysis_pbs_command(
    run_id: str,
    config: Experiment,
    *, pins: ImagePins | None = None,
) -> str:
    return worker_command("analyze", run_id, config, pins=pins)


def blocksci_external_report_pbs_command(
    run_id: str,
    config: Experiment,
    *, pins: ImagePins | None = None,
) -> str:
    window = "".join(
        f" {flag} {value}"
        for flag, value in (
            ("--pin-height", config.blocksci.pin_height),
            ("--scan-start-height", config.blocksci.scan_start_height),
            ("--scan-end-height", config.blocksci.scan_end_height),
        )
        if value is not None
    )
    return (
        worker_command("analyze", run_id, config, pins=pins)
        + " --mode external --network bitcoin --skip-clustering --report"
        + window
    )


def blocksci_script_pbs_command(
    run_id: str,
    config: Experiment,
) -> str:
    """Build custom-script execution over an already parsed BlockSci index."""
    run_dir = f"{CONTAINER_RUNS_ROOT}/{run_id}"
    config_path = f"{run_dir}/{BLOCKSCI_CONFIG_FILE}"
    output = f"{run_dir}/{BLOCKSCI_CUSTOM_ANALYSIS_DIR}"
    environment = {
        "ACTIVE_RUN_ID": run_id,
        "BLOCKSCI_CONFIG": config_path,
        "BLOCKSCI_RUN_DIR": run_dir,
        "BLOCKSCI_OUTPUT_DIR": output,
        "COINJOIN_TYPE": config.coinjoin_type,
        "JOINMARKET_DETECTOR": config.joinmarket.detector,
        "JOINMARKET_MIN_BASE_FEE": str(config.joinmarket.min_base_fee),
        "JOINMARKET_PERCENTAGE_FEE": str(config.joinmarket.percentage_fee),
        "JOINMARKET_MAX_DEPTH": str(config.joinmarket.max_depth),
    }
    if config.min_input_count is not None:
        environment["MIN_INPUT_COUNT"] = str(config.min_input_count)
    # Blockchain(config, n) shows blocks [0, n); the pin is the last height the script may see.
    if config.blocksci.pin_height is not None:
        environment["BLOCKSCI_MAX_BLOCK"] = str(config.blocksci.pin_height + 1)
    if config.blocksci.scan_start_height is not None:
        environment["SCAN_START_HEIGHT"] = str(config.blocksci.scan_start_height)
    if config.blocksci.scan_end_height is not None:
        environment["SCAN_END_HEIGHT"] = str(config.blocksci.scan_end_height)
    assignments = " ".join(shell_assignment(name, value) for name, value in environment.items())
    return f"{assignments} {BLOCKSCI_IMAGE_PYTHON_COMMAND} /mnt/user-analysis.py"


def blocksci_notebook_pbs_command(notebook_port: int) -> str:
    """Build notebook execution without rebuilding or reparsing BlockSci."""
    return f"{BLOCKSCI_IMAGE_PYTHON_COMMAND} /mnt/blocksci_notebook.py {require_notebook_port(notebook_port)}"


def blocksci_export_pbs_command(
    run_id: str,
    config: Experiment,
    uploader_image: str | None = None,
    unified_report_image: str | None = None,
) -> str:
    command = worker_command("report", run_id, config)
    for flag, image in (
        ("--uploader-image", uploader_image),
        ("--unified-report-image", unified_report_image),
    ):
        if image:
            require_safe_image(image, f"{flag} value")
            command += f" {flag} {shlex.quote(image)}"
    return command


def coinjoin_analysis_pbs_command(action: str = "collect_docker") -> str:
    """Build the in-container command for the coinjoin-analysis PBS stage."""
    return f"python -m cj_process.parse_cj_logs --action {action} --target-path {CONTAINER_SELECTED_ROOT}"


def detector_arguments(config: Experiment) -> list[str]:
    """Render detector settings once for analysis and report workers."""
    arguments: list[str] = []
    for name, value in (
        ("coinjoin-type", config.coinjoin_type),
        ("min-input-count", config.min_input_count if config.min_input_count is not None else "default"),
        ("joinmarket-detector", config.joinmarket.detector),
        ("joinmarket-min-base-fee", config.joinmarket.min_base_fee),
        ("joinmarket-percentage-fee", config.joinmarket.percentage_fee),
        ("joinmarket-max-depth", config.joinmarket.max_depth),
    ):
        arguments.extend(["--" + name, str(value)])
    return arguments


def analysis_image_arguments(config: Experiment, pins: ImagePins | None = None) -> list[str]:
    """Name the images of this run for the analysis artifact's provenance.

    ``singularity exec --cleanenv`` drops the job's environment, so the PBS worker
    receives them as options.
    """
    pins = pins or ImagePins()
    baseline = pbs_image(config, "coinjoin_analysis")
    arguments: list[str] = []
    for flag, image in (
        # The same pinned references the jobs run, so the artifact carries their digests.
        ("--blocksci-image", pins.resolve(pbs_image(config, "blocksci"))),
        # A stored baseline may have been produced before the tag moved.
        ("--coinjoin-analysis-image", pins.resolve(baseline) if config.stages.analysis else baseline),
        ("--coinjoin-emulator-image", config.images.emulator),
        ("--uploader-image", config.images.uploader),
    ):
        if image:
            require_safe_image(image, f"{flag} value")
            arguments.extend([flag, image])
    return arguments


def worker_command(
    phase: Literal["run", "analyze", "report"],
    run_id: str,
    config: Experiment,
    *, pins: ImagePins | None = None,
) -> str:
    arguments = [
        "/mnt/exporters/worker.py",
        phase,
        "--run-dir",
        f"{CONTAINER_RUNS_ROOT}/{run_id}",
        # --cleanenv drops $COINJOIN_ENGINE, so the engine travels as an option like the images.
        "--engine",
        config.engine,
        *detector_arguments(config),
    ]
    if phase != "report":
        arguments.extend(analysis_image_arguments(config, pins))
    python = "python3" if phase == "report" else BLOCKSCI_IMAGE_PYTHON_COMMAND
    return python + " " + shlex.join(arguments)
