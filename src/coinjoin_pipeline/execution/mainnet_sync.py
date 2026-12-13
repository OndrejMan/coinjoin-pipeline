"""Manual restore → Core/Dumplings → BlockSci → checkpoint → pack → clear PBS chain over a shared working directory.

This module renders and submits the jobs; mainnet_sync_rules.py decides which settings a run accepts.
"""

from __future__ import annotations

from dataclasses import asdict
import json
import shlex
from pathlib import Path
from typing import TYPE_CHECKING

from exporters.artifact_paths import BASELINE_FILE, INDEX_MANIFEST_COPY, pbs_marker

from coinjoin_pipeline.configuration import required
from coinjoin_pipeline.paths import EXPORTERS_ROOT
from coinjoin_pipeline.storage.s3 import S3Access, S3Target
from coinjoin_pipeline.execution.pbs.renderers import render_coinjoin_analysis_dumplings_pbs
from coinjoin_pipeline.execution.stage_submission import PreparedJob, submit_prepared
from coinjoin_pipeline.execution.stages import Artifacts, ExecutionPlan, StageKind, StagePlan

from .pbs.defaults import PBSResources
from .pbs.scripts import (
    APPTAINER,
    ARTIFACT_PATHS,
    INDEX_STORE,
    MAINNET_SHARED_MODULES,
    NODE,
    S5CLIENT,
    directives,
    launcher,
    package_files,
    runtime_source,
    write_files,
)
from .pbs.validation import walltime_to_seconds
from .pbs_settings import pbs_image, stage_pbs_resources, with_singularity_scheme
from .mainnet_sync_rules import SYNC_STAGES, resources

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration

# Unpacks a whole dataset (about 143 GB at height 500027) into scratch; only streams otherwise.
RESTORE_CHECK_RESOURCES = PBSResources(2, "4gb", "200gb", "12:00:00")
# Stands for the job's scratch directory, known only when the job starts.
WORK_TOKEN = "@WORK@"
# The mainnet worker: its entry point and every module it imports; each stays stdlib-only Python 3.8.
MAINNET_RUNTIME_MODULES = (
    NODE / "mainnet_runtime.py",
    NODE / "mainnet_jobs.py",
    *MAINNET_SHARED_MODULES,
    INDEX_STORE,
    APPTAINER,
    ARTIFACT_PATHS,
    S5CLIENT,
)


EXPLORER_STAGE = "coinjoin-analysis"


def sync_settings(settings: PipelineConfiguration, stage: str, budget: PBSResources) -> dict[str, object]:
    """The settings.json of one job; it holds the credentials path, never the keys."""
    config = settings.experiment
    run_id = required(config.run_id, "run_id")
    return {
        **asdict(config.mainnet),
        "run_id": run_id,
        "sync_stages": SYNC_STAGES,
        "log_root": str(settings.launch.runs_path / run_id / "logs"),
        "endpoint": config.artifacts.endpoint_url,
        "credentials": required(config.artifacts.credentials_file, "artifacts.credentials_file"),
        "profile": config.artifacts.profile,
        "index_dir": config.blocksci.index_dir,
        "index_backup_uri": config.blocksci.index_backup_uri,
        "blocksci_image": pbs_image(config, "blocksci"),
        "pbs_resources": {"ncpus": budget.ncpus, "mem": budget.mem},
        "core_image": with_singularity_scheme(config.mainnet.core_image),
        "dumplings_image": with_singularity_scheme(config.mainnet.dumplings_image),
        # Restore and BlockSci write the index; the checkpoint only reads it, so readers stay.
        "index_lock": {
            "restore": "exclusive",
            "blocksci": "exclusive",
            "checkpoint": "shared",
            "clear": "exclusive",
        }.get(stage),
        # Past the walltime the job is gone, so its lock entry may be cleared.
        "index_lock_seconds": walltime_to_seconds(budget.walltime) + 600,
        "walltime_seconds": walltime_to_seconds(budget.walltime),
    }


def job_script(
    config: Experiment,
    stage: str,
    name: str,
    budget: PBSResources,
    settings: dict[str, object],
    prepare: str = "",
    cleanup: str = "",
) -> str:
    """The PBS script of one job: it ships its modules and settings.json; the data stay on the multijob."""
    run_id = required(config.run_id, "run_id")
    credentials = required(config.artifacts.credentials_file, "artifacts.credentials_file")
    files = {
        "settings.json": json.dumps(settings),
        "run.py": launcher("coinjoin_pipeline.node.mainnet_runtime"),
        **package_files(*MAINNET_RUNTIME_MODULES),
        # Run by the BlockSci image's Python, from the bound job directory.
        "verify_chain.py": runtime_source(EXPORTERS_ROOT / "verify_chain.py"),
    }
    identity = f"STAGE=mainnet-{stage}\nRUN_ID={shlex.quote(run_id)}\n"
    return f"""{directives(name, budget, getattr(config.pbs, stage).multijob)}
set -euo pipefail
umask 077
export PATH="/usr/local/bin:$PATH"
{identity}
test -n "${{SCRATCHDIR:-}}" || {{ echo 'PBS SCRATCHDIR is required' >&2; exit 1; }}
WORK=$(mktemp -d "$SCRATCHDIR/mainnet.XXXXXX")
export TMPDIR="$WORK" SINGULARITY_CACHEDIR="$WORK/images" SINGULARITY_TMPDIR="$WORK"
export APPTAINER_CACHEDIR="$WORK/images" APPTAINER_TMPDIR="$WORK"
{write_files("$WORK", files)}
{prepare}
STARTED=0
finish() {{
  status=$?
  trap - EXIT TERM INT
  if [ "$status" -ne 0 ]; then
    python3 -s "$WORK/run.py" "$WORK/settings.json" failed "$STAGE" "$STARTED" || true
  fi
  {cleanup}
  # WORK is job-private; never clean the shared data directories.
  exit "$status"
}}
trap finish EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
test -r {shlex.quote(credentials)} || {{ echo 'S3 credentials file is not readable' >&2; exit 1; }}
for tool in s5cmd tar zstd; do command -v "$tool" >/dev/null || {{ echo "Required tool missing: $tool" >&2; exit 1; }}; done
s5cmd pipe --help >/dev/null || {{ echo 's5cmd with pipe support is required' >&2; exit 1; }}
STARTED=1
python3 -s "$WORK/run.py" "$WORK/settings.json" {stage}
"""


def render_sync(config: PipelineConfiguration, stage: str, budget: PBSResources | None = None) -> str:
    budget = budget or resources(config.experiment, stage)
    return job_script(config.experiment, stage, "mainnet_" + stage, budget, sync_settings(config, stage, budget))


def render_restore_check(command: PipelineConfiguration) -> str:
    """The real restore job, run into the job's own scratch instead of the working dataset.

    It reads the three backups and proves they restore; the multijob data, the backups and
    the synchronization state stay untouched, because restore clears its state prefix.
    restore.json reports duration and speed per part, for estimating a full-chain restore.
    """
    config = command.experiment
    budget = RESTORE_CHECK_RESOURCES
    run_id = required(config.run_id, "run_id")
    settings = {
        **sync_settings(command, "restore", budget),
        "root": WORK_TOKEN + "/dataset/core",
        "index_dir": WORK_TOKEN + "/dataset/index",
        "log_root": WORK_TOKEN + "/logs",
        "state_uri": f"{required(config.mainnet.state_uri, 'mainnet.state_uri').rstrip('/')}-restore-check/{run_id}",
        "index_lock": None,
        "measure_download": True,
        # It proves the backups restore, so it restores every part.
        "rebuild": [],
    }
    return job_script(
        config,
        "restore",
        "mainnet_restore_check",
        budget,
        settings,
        prepare=f'sed -i "s#{WORK_TOKEN}#$WORK#g" "$WORK/settings.json"',
        cleanup='du -sh "$WORK/dataset" || true\n  rm -rf "$WORK/dataset"',
    )


def sync_plan(config: Experiment) -> ExecutionPlan:
    """The state prefix belongs to restore under the dataset lock. Explorer owns another run."""
    core = with_singularity_scheme(config.mainnet.core_image)
    images = {
        "reindex": (core,),
        "producer": (core, with_singularity_scheme(config.mainnet.dumplings_image)),
        "blocksci": (pbs_image(config, "blocksci"),),
        "checkpoint": (core,),
    }
    # Published files in the fixed state prefix. Working data stay on shared scratch.
    inputs = {"blocksci": ("ready.json",), "checkpoint": ("ready.json",), "pack": ("done.json",), "clear": ("done.json",)}
    outputs = {"producer": ("ready.json",), "blocksci": (INDEX_MANIFEST_COPY,), "checkpoint": ("done.json",)}
    jobs: list[StagePlan] = []
    for stage in SYNC_STAGES:
        if stage == "reindex" and not config.mainnet.rebuild:
            continue
        if stage == "clear" and not config.mainnet.clear_after_sync:
            continue
        name = f"mainnet-{stage}"
        artifacts = Artifacts(
            required_files=inputs.get(stage, ()), outputs=(*outputs.get(stage, ()), pbs_marker(name, "done"))
        )
        jobs.append(StagePlan(
            name, StageKind.MAINNET_SYNC, "pbs", (jobs[-1].name,) if jobs else (),
            budget=resources(config, stage), artifacts=artifacts, images=images.get(stage, ()),
            multijob=getattr(config.pbs, stage).multijob,
        ))
    if config.mainnet.explorer_run_id:
        # The checkpoint publishes the Dumplings copy. Pack and clear do not gate Explorer.
        jobs.append(StagePlan(
            EXPLORER_STAGE, StageKind.BASELINE, "pbs", ("mainnet-checkpoint",),
            budget=stage_pbs_resources(config, "analysis"), artifacts=Artifacts(outputs=(BASELINE_FILE,)),
            images=(pbs_image(config, "coinjoin_analysis"),),
        ))
    return ExecutionPlan(tuple(jobs))


def submit_sync(config: PipelineConfiguration) -> None:
    """Prepare the entire graph, then submit it with the same bookkeeping as analysis jobs."""
    scripts = []
    for job in sync_plan(config.experiment).pending():
        if job.kind is StageKind.MAINNET_SYNC:
            script = render_sync(config, job.name.removeprefix("mainnet-"), job.resources)
            scripts.append(PreparedJob(job, script, None))
        else:
            scripts.append(explorer_job(config.experiment, job))
    submit_prepared(config, scripts)


def explorer_job(config: Experiment, job: StagePlan) -> PreparedJob:
    """Explorer has its own S3 markers and job ID, separate from the fixed dataset state."""
    target = S3Target(
        artifact_uri=required(config.artifacts.uri, "artifacts.uri"),
        run_id=required(config.mainnet.explorer_run_id, "mainnet.explorer_run_id"),
        access=S3Access(
            endpoint_url=required(config.artifacts.endpoint_url, "artifacts.endpoint_url"),
            credentials_file=required(config.artifacts.credentials_file, "artifacts.credentials_file"),
            profile=required(config.artifacts.profile, "artifacts.profile"),
        ),
    )
    script = render_coinjoin_analysis_dumplings_pbs(
        target,
        job.images[0],
        dumplings_uri=required(config.mainnet.dumplings_uri, "mainnet.dumplings_uri"),
        coinjoin_type="wasabi2",
        resources=job.resources,
        explorer_uri=config.explorer_uri,
        explorer_source=Path(config.explorer_source).expanduser() if config.explorer_source else None,
    )
    return PreparedJob(job, script, target)
