"""Inputs, outputs and checks of the work a job runs over an existing BlockSci index."""

from __future__ import annotations

from pathlib import Path, PurePosixPath

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    BLOCKSCI_ANALYSIS_DIR,
    BLOCKSCI_CUSTOM_ANALYSIS_DIR,
    BLOCKSCI_NOTEBOOKS_DIR,
    DUMPLINGS_SNAPSHOT_FILE,
    EMULATOR_DIR,
    FALSE_CJTXS_FILE,
    REPORT_DIR,
    REPORT_FILE,
    STAGED_EXPORTERS_DIR,
)

from coinjoin_pipeline.configuration import BlockSciConfiguration, required

from coinjoin_pipeline.node.blocksci_analysis_jobs import validate_notebook_seed
from coinjoin_pipeline.node.stage import StageFailure
from coinjoin_pipeline.node.stage_settings import AnalysisModeSettings, InputSettings, OutputSettings
from .scripts import validated_s3_uri
from .validation import SHARED_STORAGE_ROOTS, PBSError, require_storage_path

# The run directory each mode writes: uploaded after the job, with the manifest of the index it read.
MODE_OUTPUTS = {
    "blocksci-analyze": BLOCKSCI_ANALYSIS_DIR,
    "blocksci-script": BLOCKSCI_CUSTOM_ANALYSIS_DIR,
    "blocksci-external": REPORT_DIR,
    "blocksci-notebook": BLOCKSCI_NOTEBOOKS_DIR,
}


def analysis_mode_settings(mode: str, blocksci: BlockSciConfiguration) -> AnalysisModeSettings:
    """Settings of detection, an external comparison, a user script or a notebook (blocksci_analysis_jobs)."""
    output: OutputSettings = {"relative": MODE_OUTPUTS[mode]}
    inputs: list[InputSettings] = []
    settings: AnalysisModeSettings = {"output": output, "inputs": inputs, "output_check": None}
    if mode == "blocksci-analyze":
        inputs += [{"run": STAGED_EXPORTERS_DIR}, {"run": EMULATOR_DIR}]
        settings["output_check"] = [
            ANALYSIS_ARTIFACT_FILE,
            f"Reusable BlockSci analysis did not produce {ANALYSIS_ARTIFACT_FILE}",
        ]
    elif mode == "blocksci-external":
        baseline_uri = validated_s3_uri(
            required(blocksci.external_baseline_uri, "blocksci.external_baseline_uri"), "Dumplings baseline URI"
        )
        settings["output_check"] = [REPORT_FILE, "External BlockSci report did not produce unified_report.json"]
        inputs += [{"run": STAGED_EXPORTERS_DIR}, {"uri": baseline_uri, "to": BASELINE_FILE}]
        if baseline_uri.endswith("/coinjoin_tx_info.json"):
            # A Dumplings baseline keeps the snapshot it came from next to it; optional.
            name = PurePosixPath(DUMPLINGS_SNAPSHOT_FILE).name
            inputs.append(
                {"uri": baseline_uri.rsplit("/", 1)[0] + "/" + name, "to": DUMPLINGS_SNAPSHOT_FILE, "optional": True}
            )
        if blocksci.external_false_cjtxs_uri is not None:
            # The report filters the baseline with every false_cjtxs.json* it finds there.
            inputs.append(
                {
                    "uri": validated_s3_uri(blocksci.external_false_cjtxs_uri, "false-positive list URI"),
                    "to": FALSE_CJTXS_FILE,
                }
            )
    elif mode == "blocksci-script":
        script_path = Path(required(blocksci.script, "blocksci.script")).expanduser().resolve()
        settings["user_script"] = str(script_path)
        if str(script_path).startswith(SHARED_STORAGE_ROOTS):
            require_storage_path(script_path)
        else:
            # The compute node cannot see the submitter's local checkout.
            settings["script_text"] = script_path.read_bytes().decode("utf-8")
    else:
        output["notebook"] = True
        if blocksci.notebook is not None:
            path = Path(blocksci.notebook).expanduser()
            if path.suffix != ".ipynb":
                raise PBSError("blocksci.notebook requires an .ipynb file")
            try:
                seed: dict[str, object] = {
                    "name": path.name, "text": path.read_bytes().decode("utf-8"), "run": True, "exitOnFinish": True
                }
                validate_notebook_seed(seed)
            except (OSError, StageFailure, ValueError) as error:
                raise PBSError(f"Invalid blocksci.notebook {path}: {error}") from error
            settings["initial_notebook"] = seed
        if blocksci.notebooks_dir:
            notebook_path = Path(blocksci.notebooks_dir).expanduser().resolve()
            require_storage_path(notebook_path)
            # A submitting container's /storage is not the compute node's shared disk.
            # The worker validates existence there before starting Jupyter.
            output["notebooks_dir"] = str(notebook_path)
        settings["connection_help"] = [
            f"[blocksci-notebook] Preferred Jupyter port: {blocksci.notebook_port}",
            "[blocksci-notebook] Connection details follow once JupyterLab has started.",
        ]
    return settings
