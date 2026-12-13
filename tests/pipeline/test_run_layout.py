"""Job templates spell run directories out; they must use the layout's names."""

from __future__ import annotations

import re

import exporters.artifact_paths as layout

from coinjoin_pipeline.execution.mainnet_sync import MAINNET_RUNTIME_MODULES
from coinjoin_pipeline.execution.pbs.scripts import STAGE_RUNTIME_MODULES
from coinjoin_pipeline.paths import EXECUTION_ROOT, PIPELINE_ROOT

RUN_DIRECTORIES = {
    value
    for name, value in vars(layout).items()
    if name.endswith("_DIR") and isinstance(value, str) and value.endswith("_data")
}
# Scratch directories and volumes inside a job, not entries of a run directory.
SCRATCH_DIRECTORIES = {"btc_data", "source-blocksci-parse_data"}
DIRECTORY_TOKEN = re.compile(r"\b[A-Za-z][A-Za-z_-]*_data\b")
JOB_SOURCES = (
    *sorted(EXECUTION_ROOT.glob("*.sh")),
    *sorted((EXECUTION_ROOT / "pbs" / "templates").glob("*.sh")),
    EXECUTION_ROOT / "pbs" / "renderers.py",
    EXECUTION_ROOT / "pbs" / "analysis_modes.py",
    EXECUTION_ROOT / "kubernetes.py",
    # The Python jobs a compute node runs; they import the names, so anything left is a literal.
    *(module for module in (*STAGE_RUNTIME_MODULES, *MAINNET_RUNTIME_MODULES) if module.name != "artifact_paths.py"),
    *sorted(PIPELINE_ROOT.glob("*.sh")),
)


def test_job_templates_use_only_layout_directory_names():
    unknown = {
        path.name: sorted(names)
        for path in JOB_SOURCES
        if (names := set(DIRECTORY_TOKEN.findall(path.read_text())) - RUN_DIRECTORIES - SCRATCH_DIRECTORIES)
    }
    assert unknown == {}


def test_a_misspelled_directory_would_be_caught():
    assert set(DIRECTORY_TOKEN.findall('sync "$RUN_WORK/coinjoin_analysis_data/"')) - RUN_DIRECTORIES


def test_in_cluster_preflight_checks_every_required_exporter():
    import json

    from coinjoin_pipeline.configuration import PipelineConfiguration
    from coinjoin_pipeline.execution.kubernetes import render_emulation_resources
    from coinjoin_pipeline.paths import REQUIRED_EXPORTERS

    resources = json.loads(
        render_emulation_resources(
            PipelineConfiguration.from_paths(
                {
                    "kubernetes.namespace": "coinjoin",
                    "run_id": "run-1",
                    "engine": "wasabi",
                    "kubernetes.image_prefix": "ghcr.io/ondrejman/",
                    "images.emulator": "emulator:latest",
                    "images.uploader": "pipeline:latest",
                    "artifacts.uri": "s3://bucket/runs",
                    "artifacts.endpoint_url": "https://s3.example",
                    "artifacts.secret_name": "coinjoin-s3",
                }
            ).experiment,
            "{}",
        )
    )
    job = next(item for item in resources["items"] if item["kind"] == "Job")
    preflight = job["spec"]["template"]["spec"]["initContainers"][0]["command"][-1]
    assert f"for required in {' '.join(REQUIRED_EXPORTERS)}; do" in preflight
