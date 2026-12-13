"""What a configuration renders: the settings and scheduler directives of every S3 PBS job.

Each case is loaded as a user would (YAML, defaults, validation) and rendered by the real
renderers in dry-run; nothing is submitted. The result is compared with a stored JSON in
``rendered_jobs/``, so a change in how options travel from the configuration into a job's
``settings.json`` shows up as a diff.

After an intended change, refresh the stored files and review their diff:

    UPDATE_RENDERED_JOBS=1 uv run --extra test pytest tests/pipeline/test_rendered_jobs.py
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest
import yaml

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution import stage_submission
from coinjoin_pipeline.execution.pbs import analysis_modes
from coinjoin_pipeline.execution.pbs import renderers
from coinjoin_pipeline.execution.pbs.validation import PBSError
from job_scripts import embedded_file
from coinjoin_pipeline.images import IMAGE_ENVIRONMENT, REGISTRY_ENVIRONMENT

REPO = Path(__file__).resolve().parents[2]
STORED = Path(__file__).with_name("rendered_jobs")
# Every example that submits S3 PBS jobs; mainnet-sync and external-analyze render elsewhere.
EXAMPLES = sorted(
    path.stem for pattern in ("metacentrum-*.yaml", "wasabi-*.yaml") for path in REPO.glob(f"examples/{pattern}")
)

S3 = {
    "uri": "s3://bucket/runs",
    "endpoint_url": "https://s3.example",
    "credentials_file": "/storage/home/user/.aws/credentials",
    "profile": "test",
}
INDEX = "/scratch/multijob-brno/user/blocksci-mainnet"
BACKUP = "s3://bucket/mainnet/blocksci-index"
DUMPLINGS = "s3://bucket/mainnet/dumplings"
BLOCKS = "s3://bucket/mainnet/blocks"
MULTIJOB = {"blocksci": {"multijob": "brno"}}


def index_job(run_id: str, pbs: dict | None = None, **blocksci: object) -> dict:
    """A BlockSci-only pbs-from-s3 job over an existing index."""
    return {
        "action": "pbs-from-s3",
        "run_id": run_id,
        "artifacts": S3,
        "stages": {"blocksci": True},
        "blocksci": {"workflow": "cached", **blocksci},
        **({"pbs": pbs} if pbs else {}),
    }


# Paths the examples leave out: every way a job reaches a persistent index, and the tools job.
CASES: dict[str, dict] = {
    "notebook-over-the-index-in-place": index_job(
        "notebook-in-place",
        MULTIJOB,
        jupyter=True,
        index_dir=INDEX,
        dumplings_dir="/scratch/multijob-brno/user/mainnet/dumplings/Scanner",
        notebook_port=9000,
        notebooks_dir="/storage/home/user/notebooks",
    ),
    "notebook-with-the-index-in-its-scratch": index_job(
        "notebook-in-scratch",
        MULTIJOB,
        jupyter=True,
        index_dir=INDEX,
        index_backup_uri=BACKUP,
        index_in_scratch=True,
        dumplings_uri=DUMPLINGS,
    ),
    "notebook-restoring-a-kept-index": index_job(
        "notebook-restore",
        MULTIJOB,
        jupyter=True,
        index_dir=INDEX,
        index_backup_uri=BACKUP,
        restore_index=True,
        dumplings_uri=DUMPLINGS,
        storage_report_uri="s3://bucket/mainnet/notebook-storage.json",
    ),
    "script-over-the-persistent-index": index_job(
        "script-persistent",
        MULTIJOB,
        task="analyze",
        script="scripts/blocksci_script_smoke.py",
        index_dir=INDEX,
        pin_height=850000,
        scan_start_height=800000,
        scan_end_height=850001,
    ),
    "external-report-with-false-positives": index_job(
        "external-report",
        MULTIJOB,
        task="analyze",
        index_dir=INDEX,
        index_backup_uri=BACKUP,
        index_in_scratch=True,
        external_baseline_uri="s3://bucket/dumplings/wasabi2/coinjoin_tx_info.json",
        external_false_cjtxs_uri="s3://bucket/dumplings/wasabi2/false_cjtxs.json",
        pin_height=850000,
    ),
    "parse-into-a-persistent-index": index_job(
        "persistent-parse",
        MULTIJOB,
        workflow="reusable",
        task="parse",
        index_dir=INDEX,
        index_backup_uri=BACKUP,
        bitcoin_blocks_uri=BLOCKS,
        network="bitcoin_regtest",
        max_block=200,
    ),
    "update-of-another-runs-cache": index_job(
        "cache-update",
        task="update",
        cache_source_run_id="cache-parse",
        bitcoin_blocks_uri=BLOCKS,
        network="bitcoin_regtest",
        max_block=300,
    ),
    "dumplings-over-a-finished-run": {
        "action": "pbs-from-s3",
        "run_id": "dumplings-later",
        "artifacts": S3,
        "min_input_count": 10,
        "stages": {"dumplings": True},
    },
    "coinjoin-analysis-program": {
        "action": "pbs-from-s3",
        "run_id": "tools",
        "artifacts": S3,
        "stages": {"analysis": True},
        "coinjoin_analysis": {"program": "parse_cj_logs", "actions": ["analyze_only"], "env_vars": "DEBUG=False"},
    },
}


@pytest.fixture(autouse=True)
def fixed_environment(monkeypatch, tmp_path):
    """Nothing of this host reaches a rendered job: its environment, checkout path or filesystem."""
    for name in (*IMAGE_ENVIRONMENT.values(), REGISTRY_ENVIRONMENT, "EMULATION_LOGS_DIR"):
        monkeypatch.delenv(name, raising=False)
    # Relative scenario and script paths of the examples resolve from the checkout.
    monkeypatch.chdir(REPO)
    # Submission probes shared storage, which only a MetaCentrum frontend has.
    monkeypatch.setattr(renderers, "_bitcoin_datadir", str)
    monkeypatch.setattr(analysis_modes, "require_storage_path", lambda path: None)


def render(arguments: list[str], tmp_path: Path) -> dict:
    """Stage name -> what the job would run."""
    # The committed image locks change with every published image; the jobs get fixed names.
    fixed_images = [
        "--uploader-image",
        "ghcr.io/example/uploader:fixed",
        "--unified-report-image",
        "ghcr.io/example/unified-report:fixed",
    ]
    arguments = [*arguments, *fixed_images, "--runs-root", str(tmp_path), "--dry-run"]
    config = RunContext.prepare(load_configuration(arguments)).config
    scripts: dict[str, str] = {}

    def record(job, _dry_run):
        scripts[job.stage] = job.script

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(stage_submission, "submit_pbs_job", record)
        stage_submission.submit_pbs_graph(config)
    return {stage: describe(script) for stage, script in scripts.items()}


def describe(script: str) -> dict:
    settings = json.loads(embedded_file(script, "settings.json"))
    if "script_text" in settings:
        assert settings.pop("script_text") == Path(settings["user_script"]).read_text(encoding="utf-8")
    if "files" in settings:
        # Sources shipped with a tools job: their names matter here, their text does not.
        settings["files"] = sorted(settings["files"])
    return {
        "directives": [line for line in script.splitlines() if line.startswith("#PBS")],
        "shipped_files": re.findall(r'^cat >"\$JOB/([^"]+)" <<', script, flags=re.MULTILINE),
        "settings": settings,
    }


def check(name: str, rendered: dict) -> None:
    text = json.dumps(rendered, indent=2, sort_keys=True).replace(str(REPO), "<repo>") + "\n"
    stored = STORED / f"{name}.json"
    if os.environ.get("UPDATE_RENDERED_JOBS"):
        STORED.mkdir(exist_ok=True)
        stored.write_text(text, encoding="utf-8")
    assert stored.is_file(), f"{stored} is missing; see this module's docstring"
    assert text == stored.read_text(encoding="utf-8")


@pytest.mark.parametrize("name", EXAMPLES)
def test_an_example_renders_the_stored_jobs(name, tmp_path):
    path = REPO / "examples" / f"{name}.yaml"
    # A full-run without a run ID would generate one from the clock.
    run_id = [] if "run_id" in yaml.safe_load(path.read_text(encoding="utf-8")) else ["--run-id", "example-run"]

    check(name, render(["run", str(path), *run_id], tmp_path))


@pytest.mark.parametrize("name", CASES)
def test_a_configuration_renders_the_stored_jobs(name, tmp_path):
    path = tmp_path / "configuration.yaml"
    path.write_text(yaml.safe_dump(CASES[name]), encoding="utf-8")

    check(name, render(["run", str(path)], tmp_path))


def test_every_stored_file_belongs_to_a_case():
    assert {path.stem for path in STORED.glob("*.json")} == {*EXAMPLES, *CASES}


def test_notebook_can_require_one_pbs_vnode(tmp_path):
    path = tmp_path / "notebook.yaml"
    path.write_text(yaml.safe_dump(CASES["notebook-over-the-index-in-place"]), encoding="utf-8")
    command = ["run", str(path), "--set", "blocksci.notebook_vnode=compute-01[0]"]
    job = render(command, tmp_path)["blocksci-notebook"]
    line = next(line for line in job["directives"] if line.startswith("#PBS -l select="))
    assert line.endswith(":multijob=brno:vnode=compute-01[0]")

    with pytest.raises(renderers.PBSError, match="Invalid PBS vnode"):
        render(["run", str(path), "--set", "blocksci.notebook_vnode=^compute-01"], tmp_path)


def test_cli_notebook_runs_an_editable_copy_then_exits_without_a_report(tmp_path):
    from types import SimpleNamespace
    from coinjoin_pipeline.node.blocksci_analysis_jobs import seed_notebook

    source = tmp_path / "example.ipynb"
    source.write_text(json.dumps({"nbformat": 4, "cells": [], "metadata": {}}))
    data = index_job("batch", task="analyze", notebook=str(source))
    del data["blocksci"]["workflow"]
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(data))
    jobs = render(["run", str(path)], tmp_path)
    assert list(jobs) == ["blocksci-notebook"]
    settings = jobs["blocksci-notebook"]["settings"]
    assert settings["output"]["notebook"]
    output = tmp_path / "workspace"
    output.mkdir()
    assert seed_notebook(SimpleNamespace(), output, settings["initial_notebook"]) == {
        "name": source.name, "exit": True,
    }
    assert (output / source.name).read_bytes() == source.read_bytes()


@pytest.mark.parametrize("name, text", [
    ("bad.ipynb", "invalid"),
    ("bad.ipynb", '{"nbformat": 3, "cells": []}'),
    ("bad.ipynb", '{"nbformat": 4, "cells": [123]}'),
    ("not-a-notebook.py", "print(1)"),
])
def test_bad_notebook_refused_before_submission(tmp_path, name, text):
    source = tmp_path / name
    source.write_text(text)
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(index_job("batch", task="analyze", notebook=str(source))))
    with pytest.raises(PBSError, match=r"blocksci\.notebook"):
        render(["run", str(path)], tmp_path)
