"""Manual restore → Core/Dumplings → BlockSci → checkpoint → pack → clear PBS chain over a shared working directory.

This module renders and submits the jobs; mainnet_sync_rules.py decides which settings a run accepts.
"""

from __future__ import annotations

from dataclasses import asdict
import json
import shlex
from pathlib import Path
from typing import TYPE_CHECKING

from coinjoin_pipeline.configuration import required
from coinjoin_pipeline.paths import EXPORTERS_ROOT
from coinjoin_pipeline.storage.s3 import (
    S3Access,
    S3Target,
    clear_s3_stage_markers,
    upload_s3_job_id,
)
from coinjoin_pipeline.execution.pbs.renderers import render_coinjoin_analysis_dumplings_pbs
from coinjoin_pipeline.execution.markers import rollback_pbs_submissions

from .pbs.defaults import PBSResources
from .pbs.scripts import (
    APPTAINER,
    ARTIFACT_PATHS,
    INDEX_STORE,
    NODE,
    S5CLIENT,
    directives,
    launcher,
    package_files,
    runtime_source,
    write_files,
)
from .pbs.submission import PBSJobSpec, pbs_job_id_path, persist_pbs_job_id, submit_pbs_job
from .pbs.validation import walltime_to_seconds
from .pbs_settings import pbs_image, stage_pbs_resources, with_singularity_scheme
from .mainnet_sync_rules import SYNC_STAGES, resources

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import PipelineConfiguration

# Unpacks a whole dataset (about 143 GB at height 500027) into scratch; only streams otherwise.
RESTORE_CHECK_RESOURCES = PBSResources(2, "4gb", "200gb", "12:00:00")
# Stands for the job's scratch directory, known only when the job starts.
WORK_TOKEN = "@WORK@"
# The mainnet worker: its entry point and every module it imports; each stays stdlib-only Python 3.8.
MAINNET_RUNTIME_MODULES = (
    *(NODE / f"mainnet_{name}.py" for name in ("runtime", "jobs", "worker")),
    INDEX_STORE,
    APPTAINER,
    ARTIFACT_PATHS,
    S5CLIENT,
)


EXPLORER_STAGE = "coinjoin-analysis"


def sync_settings(config: PipelineConfiguration, stage: str, budget: PBSResources) -> dict[str, object]:
    """The settings.json of one job; it holds the credentials path, never the keys."""
    run_id = required(config.run_id, "run_id")
    return {
        **asdict(config.mainnet),
        "run_id": run_id,
        "sync_stages": SYNC_STAGES,
        "log_root": str(config.runs_path / run_id / "logs"),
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
    config: PipelineConfiguration,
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


def render_sync(config: PipelineConfiguration, stage: str) -> str:
    budget = resources(config, stage)
    return job_script(config, stage, "mainnet_" + stage, budget, sync_settings(config, stage, budget))


def render_restore_check(config: PipelineConfiguration) -> str:
    """The real restore job, run into the job's own scratch instead of the working dataset.

    It reads the three backups and proves they restore; the multijob data, the backups and
    the synchronization state stay untouched, because restore clears its state prefix.
    restore.json reports duration and speed per part, for estimating a full-chain restore.
    """
    budget = RESTORE_CHECK_RESOURCES
    run_id = required(config.run_id, "run_id")
    settings = {
        **sync_settings(config, "restore", budget),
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


def submit_sync(config: PipelineConfiguration) -> None:
    """Persist every ID immediately and roll back partial submissions.

    The S3 state prefix is fixed: the restore job clears the previous run's state once it
    holds the dataset lock, so submission checks nothing there.
    """
    run_id = required(config.run_id, "run_id")
    # The reindex job is needed only by a reanalysis, which is known at submission; an ordinary
    # synchronization does not wait in the queue for its large slot.
    stages = tuple(
        stage
        for stage in SYNC_STAGES
        if (stage != "reindex" or config.mainnet.rebuild) and (stage != "clear" or config.mainnet.clear_after_sync)
    )
    scripts = {stage: render_sync(config, stage) for stage in stages}
    # Rendered first, so a bad Explorer setting refuses the whole submission before any qsub.
    explorer = explorer_job(config) if config.mainnet.explorer_run_id is not None else None
    submitted: list[tuple[str, str]] = []
    try:
        for stage, script in scripts.items():
            spec = PBSJobSpec(f"mainnet-{stage}", script, tuple(job for _, job in submitted[-1:]))
            job = submit_pbs_job(spec, config.dry_run)
            if job:
                submitted.append((spec.stage, job))
                persist_pbs_job_id(config.runs_path / run_id, spec.stage, job)
        checkpoint = dict(submitted).get("mainnet-checkpoint")
        if explorer is not None and (checkpoint or config.dry_run):
            submit_explorer(config, *explorer, checkpoint, submitted)
    except BaseException as error:
        failed = rollback_pbs_submissions(submitted)
        if failed:
            raise RuntimeError(f"Submission failed; could not cancel PBS jobs {[job for _, job in failed]}") from error
        raise


def explorer_job(config: PipelineConfiguration) -> tuple[S3Target, str]:
    """The Dumplings baseline that updates the CoinJoin Explorer data: its run and its script.

    It is its own pbs-from-s3 run (markers under ``<artifacts.uri>/<explorer_run_id>``), so the
    Lab follows it like a baseline it launched. It reads the Dumplings copy in S3, not the
    multijob, so pack and clear run beside it, and its failure leaves the synchronization done.
    """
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
        pbs_image(config, "coinjoin_analysis"),
        dumplings_uri=required(config.mainnet.dumplings_uri, "mainnet.dumplings_uri"),
        coinjoin_type="wasabi2",
        resources=stage_pbs_resources(config, "analysis"),
        explorer_uri=config.explorer_uri,
        explorer_source=Path(config.explorer_source).expanduser() if config.explorer_source else None,
    )
    return target, script


def submit_explorer(
    config: PipelineConfiguration,
    target: S3Target,
    script: str,
    checkpoint: str | None,
    submitted: list[tuple[str, str]],
) -> None:
    """Submit the Explorer baseline afterok the checkpoint, which publishes the Dumplings copy."""
    run_id = target.run_id
    if config.dry_run:
        print(f"[dry-run] Would clear stale .pbs/{EXPLORER_STAGE}.done|failed markers of {run_id}")
    else:
        clear_s3_stage_markers(target.access, target.run_prefix, EXPLORER_STAGE)
    job = submit_pbs_job(PBSJobSpec(EXPLORER_STAGE, script, (checkpoint,) if checkpoint else ()), config.dry_run)
    if job:
        submitted.append((EXPLORER_STAGE, job))
        run_dir = config.runs_path / run_id
        persist_pbs_job_id(run_dir, EXPLORER_STAGE, job)
        upload_s3_job_id(target.access, target.run_prefix, EXPLORER_STAGE, pbs_job_id_path(run_dir, EXPLORER_STAGE))
