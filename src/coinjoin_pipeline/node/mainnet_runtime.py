"""Entry point of a mainnet synchronization PBS job: ``python3 run.py settings.json <stage>``.

The job ships this module and those it imports at their paths below ``src/`` or
``pipeline/`` (``pbs.scripts.package_files``), as the S3 stage worker does. Besides a stage, the
arguments can name an explicit recovery (``restore <manifest> <new directory>``,
``restore-dumplings <manifest> <new directory>``) or ``failed <stage> <started>``, which
the job's shell trap runs. Standard library only and Python 3.8 syntax.
"""

from __future__ import annotations

import json
import signal
import sys
import traceback
from pathlib import Path

from exporters.artifact_paths import pbs_marker

from coinjoin_pipeline.node.mainnet_jobs import blocksci, checkpoint, clear, pack, producer, reindex
from coinjoin_pipeline.node.mainnet_dumplings import restore_dumplings
from coinjoin_pipeline.node.mainnet_memory import ResourceSampler
from coinjoin_pipeline.node.mainnet_restore import restore
from coinjoin_pipeline.node.mainnet_worker import Worker, atomic_json, read_json
from coinjoin_pipeline.node.index_store import IndexStore


def run_job(worker: Worker) -> None:
    stage = worker.stage
    if stage == "restore":
        restore(worker)
    elif stage == "reindex":
        reindex(worker)
    elif stage == "producer":
        producer(worker)
    elif stage == "blocksci":
        blocksci(worker)
    elif stage == "checkpoint":
        checkpoint(worker)
    elif stage == "pack":
        pack(worker)
    elif stage == "clear":
        clear(worker)
    else:
        raise ValueError(f"Unknown synchronization stage {stage!r}")


GENERIC_ERROR = "PBS stage failed before the worker recorded a cause; inspect the persistent job logs"


def record_error(worker: Worker, error: Exception) -> None:
    """Keep the cause for the shell trap's ``failed`` call and the traceback beside the uploaded logs.

    The job's own output goes only to the PBS output file, which a frontend in a container
    never receives, so the stage's progress JSON in S3 is where the lab can read the cause.
    """
    try:
        atomic_json(
            worker.run / f"{worker.stage}.error",
            {"run_id": worker.run_id, "error": f"{type(error).__name__}: {error}"[:1000]},
        )
        worker.logs.mkdir(parents=True, exist_ok=True)
        with (worker.logs / f"worker-{worker.stage}.log").open("a", encoding="utf-8") as log:
            traceback.print_exception(type(error), error, error.__traceback__, file=log)
    except OSError as failure:
        print(f"Recording the failure failed: {failure}", file=sys.stderr)


def recorded_error(worker: Worker) -> str:
    try:
        recorded = read_json(worker.run / f"{worker.stage}.error")
    except (OSError, ValueError):
        return GENERIC_ERROR
    error = recorded.get("error")
    return error if recorded.get("run_id") == worker.run_id and isinstance(error, str) else GENERIC_ERROR


def main(argv: list[str] | None = None) -> None:
    args = argv or sys.argv[1:]
    settings = Path(args[0])
    worker = Worker(json.loads(settings.read_text(encoding="utf-8")), settings.parent)
    # Explicit recovery: restore <manifest> <new directory>; the restore job takes no arguments.
    if args[1] == "restore" and len(args) == 4:
        worker.storage.restore_backup(args[2], Path(args[3]))
        return
    if args[1] == "restore-dumplings":
        restore_dumplings(worker, args[2], Path(args[3]))
        return
    if args[1] == "failed":
        worker.stage = args[2][len("mainnet-") :] if args[2].startswith("mainnet-") else args[2]
        if (len(args) > 3 and args[3] == "0") or (worker.run / f"{worker.stage}.quiescent").is_file():
            worker.release_dataset()
        worker.progress("failed", state="failed", error=recorded_error(worker))
        failed = pbs_marker("mainnet-" + worker.stage, "failed")
        worker.publish_json(f"{worker.remote}/{failed}", {"run_id": worker.run_id})
        worker.report_storage()
        return
    worker.stage = args[1]
    if worker.stage not in worker.c["sync_stages"]:
        raise ValueError(f"Unknown synchronization stage {worker.stage!r}")
    # The fixed state directory may hold the markers of an earlier run of this stage.
    (worker.run / f"{worker.stage}.quiescent").unlink(missing_ok=True)
    (worker.run / f"{worker.stage}.error").unlink(missing_ok=True)

    def interrupted(_signum: int, _frame: object) -> None:
        raise InterruptedError("PBS job interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    worker.sampler = ResourceSampler(worker.logs / "resources.jsonl", worker.resource_context)
    worker.sampler.start()
    # Fail at once on an active notebook or index job instead of holding an allocation waiting.
    index = IndexStore(worker.c["index_dir"], None, lock_seconds=worker.c.get("index_lock_seconds", 0), poll_seconds=1)
    try:
        mode = worker.c.get("index_lock")
        if mode == "exclusive":
            index.lock_exclusive()
        elif mode == "shared":
            index.lock_shared()
        run_job(worker)
    except Exception as error:
        record_error(worker, error)
        raise
    finally:
        index.unlock()
        worker.sampler.close()
        try:
            worker.cleanup()
            worker.run.mkdir(parents=True, exist_ok=True)
            (worker.run / f"{worker.stage}.quiescent").touch()
        finally:
            worker.report_storage()
            try:
                worker.publish_logs()
            except Exception as error:
                print(f"Log upload failed; logs remain in {worker.run}: {error}", file=sys.stderr)


if __name__ == "__main__":
    main()
