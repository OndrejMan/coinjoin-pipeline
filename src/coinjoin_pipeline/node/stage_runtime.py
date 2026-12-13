"""Entry point of every S3 PBS job: ``python3 run.py settings.json`` on the compute node.

A job ships this module, the modules it imports and its ``settings.json`` to the
node's scratch at their paths below ``src/`` or ``pipeline/`` (``scripts.package_files``),
so they import each other there exactly as on the frontend. Standard library only and
Python 3.8 syntax.

Whatever happens, the job writes and uploads ``.pbs/<stage>.done`` or
``.pbs/<stage>.failed`` (the frontend waits on them) after its outputs, then empties
the job's scratch directory. The exit status is the work's; a failed output or marker
upload turns success into that upload's status.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
from pathlib import Path

from exporters.artifact_paths import LOGS_DIR, PBS_MARKER_DIR

from coinjoin_pipeline.node import analyzer_jobs
from coinjoin_pipeline.node import blocksci_analysis_jobs
from coinjoin_pipeline.node import blocksci_jobs
from coinjoin_pipeline.node.stage import Stage, StageFailure, with_job_log
from coinjoin_pipeline.node.stage_settings import StageSettings


def run_job(stage: Stage) -> None:
    """Optional workers ship only with the jobs that use them. Keep those imports local."""
    job = stage.settings["job"]
    if job == "blocksci-parse":
        blocksci_jobs.blocksci_parse(stage)
    elif job == "blocksci-update":
        blocksci_jobs.blocksci_update(stage)
    elif job == "blocksci-analysis":
        blocksci_analysis_jobs.blocksci_analysis(stage)
    elif job == "blocksci-backup":
        blocksci_jobs.blocksci_backup(stage)
    elif job == "blocksci":
        blocksci_jobs.blocksci(stage)
    elif job == "coinjoin-mappings":
        analyzer_jobs.coinjoin_mappings(stage)
    elif job == "unified-report":
        analyzer_jobs.unified_report(stage)
    elif job == "coinjoin-analysis":
        analyzer_jobs.coinjoin_analysis(stage)
    elif job == "coinjoin-tools":
        analyzer_jobs.coinjoin_tools(stage)
    elif job == "dumplings-baseline":
        analyzer_jobs.dumplings_baseline(stage)
    elif job == "dumplings":
        from coinjoin_pipeline.node import dumplings_jobs

        dumplings_jobs.dumplings(stage)
    elif job == "version-scan":
        from coinjoin_pipeline.node import version_scan

        version_scan.chain_scan(stage)
    elif job == "version-coinjoin-analysis":
        from coinjoin_pipeline.node.version_jobs import coinjoin_analysis

        coinjoin_analysis(stage)
    elif job == "version-rows":
        from coinjoin_pipeline.node.version_jobs import version_rows

        version_rows(stage)
    elif job == "version-blocksci-rows":
        from coinjoin_pipeline.node.version_jobs import blocksci_rows

        blocksci_rows(stage)
    elif job == "version-comparison":
        from coinjoin_pipeline.node.version_jobs import version_comparison

        version_comparison(stage)
    else:
        raise StageFailure(f"Unknown PBS job {job!r}")


def clean_scratch(scratch: Path) -> None:
    """Empty the scratch once the markers are in S3; MetaCentrum would keep it for 14 days.

    Only the contents go: the system removes the directory itself.
    """
    if shutil.which("clean_scratch"):
        subprocess.run(["clean_scratch"], check=False)
        return
    if not scratch.is_dir():
        return
    for entry in scratch.iterdir():
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry, ignore_errors=True)
        else:
            entry.unlink()


def run(stage: Stage) -> int:
    """The job body; the exit status a shell job with ``set -e`` would end with."""
    try:
        if stage.settings.get("job_log"):
            # Before any check, so even a missing credential reaches the uploaded log.
            with_job_log(stage, str(stage.settings["job_log"]))
        if not os.access(stage.settings["credentials"], os.R_OK):
            raise StageFailure(f"S3 credentials file is not readable: {stage.settings['credentials']}")
        if shutil.which("s5cmd") is None:
            raise StageFailure("s5cmd is required")
        for directory in (stage.work / PBS_MARKER_DIR, stage.work / LOGS_DIR):
            directory.mkdir(parents=True, exist_ok=True)
        run_job(stage)
    except subprocess.CalledProcessError as error:
        print(f"[{stage.name}] {error}", file=sys.stderr)
        return error.returncode or 1
    except Exception as error:
        # Any failure, a lock or transfer error included, must still publish the failed marker.
        print(f"[{stage.name}] {error}", file=sys.stderr)
        return 1
    except SystemExit as error:
        return error.code if isinstance(error.code, int) else 1
    return 0


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    scratch = os.environ.get("SCRATCHDIR")
    if not scratch:
        print("SCRATCHDIR is not set", file=sys.stderr)
        return 1
    settings: StageSettings = json.loads(Path(arguments[0]).read_text(encoding="utf-8"))
    for name in ("TMPDIR", "SINGULARITY_CACHEDIR", "SINGULARITY_TMPDIR", "SINGULARITY_LOCALCACHEDIR"):
        os.environ[name] = scratch
    stage = Stage(settings, Path(scratch))

    def terminated(_signum: int, _frame: object) -> None:
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, terminated)
    status = stage.finish(stage.finalize(run(stage)))
    clean_scratch(stage.scratch)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
