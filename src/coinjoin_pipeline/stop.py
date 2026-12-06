"""Stop one run: cancel the job that drives it, delete its Kubernetes resources and cancel every recorded PBS job.

The driving job of a full-run goes first and the command waits until PBS no longer
lists it: a conductor that is still alive could submit a stage after this command read
the run's records. A driving process that is not a PBS job (a ``cjp run`` of another
action waiting in a shell) is not signalled; stop it first.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

from exporters.artifact_paths import CONDUCTOR_STAGE

from .console import EXIT_FAILURE, EXIT_OK, fail
from .execution.kubernetes import RUN_ID_LABEL, kubectl, kubectl_command, resolve_kubeconfig
from .execution.pbs.status import job_ended
from .execution.pbs.submission import qdel_error, qstat_job_state
from .run_records import RUN_RESOURCE_TYPES, add_namespace_argument, add_record_arguments, recorded_jobs
from .run_ids import validate_run_id
from .storage.s3 import (
    ArtifactTransportError,
    add_s3_arguments,
    conductor_uri,
    s3_arguments_root,
    upload_s3_file,
)

#: How long the stop waits for a cancelled driving job to leave the scheduler. It ends in
#: seconds as a rule, but MetaCentrum's oven queue gives it 120 s between SIGTERM and
#: SIGKILL, and the Lab's frontend ends the whole stop after 110 s (scenario-lab
#: server/frontend_remote.py). So the wait ends after a minute: the Kubernetes resources and
#: the stages are then cleaned up all the same, and only the result says to stop again.
CONDUCTOR_STOP_TIMEOUT_SECONDS = 60
CONDUCTOR_STOP_POLL_SECONDS = 3
#: The pod logs saved by a stop, beside the driving job's own records in the run's prefix.
STOP_POD_LOGS = "stop-pods.log"
#: The copy of all pod logs gets this long, read a few pods at a time, so that a stop of a
#: 31-wallet run still ends within the Lab's frontend limit above.
POD_LOGS_TIMEOUT_SECONDS = 15
POD_LOGS_PARALLEL = 8


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="coinjoin-pipeline stop",
        description=(
            "Cancel the PBS job driving the run, delete the run's labelled Kubernetes resources and "
            "qdel every PBS job recorded in <runs-root>/<run-id>/.pbs/ and, with --artifact-uri, in "
            "the run's S3 prefix. Artifacts in S3 and the run directory are kept."
        ),
    )
    parser.add_argument("--run-id", required=True, help="Run to stop.")
    add_namespace_argument(parser)
    parser.add_argument("--pbs-only", action="store_true", help="Cancel PBS jobs only; leave Kubernetes alone.")
    parser.add_argument(
        "--save-pod-logs",
        type=Path,
        help="Append the run's pod logs to this file before deleting the pods; with --artifact-uri "
        f"the file is also copied to the run's prefix as .pipeline/conductor/{STOP_POD_LOGS}.",
    )
    add_s3_arguments(
        parser,
        "S3 run root: also cancel the jobs the run recorded only in its prefix, as the stages "
        "its driving job submitted (default: $ARTIFACT_URI).",
    )
    add_record_arguments(parser)
    return parser


def _left_scheduler(job_id: str) -> bool | None:
    """Whether PBS no longer runs the job; None when qstat cannot tell."""
    state = qstat_job_state(job_id)
    if state is None:
        return None
    return job_ended(state)


def _wait_until_left_scheduler(job_id: str) -> bool:
    """Wait for a cancelled job to end; False when it is still listed or qstat stopped answering."""
    deadline = time.monotonic() + CONDUCTOR_STOP_TIMEOUT_SECONDS
    while True:
        left = _left_scheduler(job_id)
        if left:
            return True
        if left is None or time.monotonic() >= deadline:
            return False
        time.sleep(CONDUCTOR_STOP_POLL_SECONDS)


def _pod_log(kubeconfig: Path, namespace: str, pod: str, deadline: float) -> str | None:
    """One pod's output with every container prefixed; None when kubectl could not give it in time."""
    command = kubectl_command(
        kubeconfig, "logs", pod, "--all-containers=true", "--prefix", "--tail=-1", namespace=namespace
    )
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, check=False, timeout=max(deadline - time.monotonic(), 1)
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result.stdout if result.returncode == 0 else None


def _save_pod_logs(kubeconfig: Path, namespace: str, run_id: str, path: Path) -> str | None:
    """Preserve the current pod output; None when every pod's log was saved.

    Each pod is read on its own: one ``kubectl logs -l`` stops at the first container that has
    not started yet and then writes nothing for the pods that ran, so a stop during the
    emulation's start-up saved an empty file.
    """
    deadline = time.monotonic() + POD_LOGS_TIMEOUT_SECONDS
    listing = kubectl_command(kubeconfig, "get", "pods", "-l", f"{RUN_ID_LABEL}={run_id}", "-o", "name", namespace=namespace)
    try:
        listed = subprocess.run(
            listing, capture_output=True, text=True, check=False, timeout=POD_LOGS_TIMEOUT_SECONDS
        )
    except (OSError, subprocess.TimeoutExpired):
        return "Pod logs could not be saved before stopping the run."
    if listed.returncode != 0:
        return "Pod logs could not be saved before stopping the run."
    pods = listed.stdout.split()
    with ThreadPoolExecutor(max_workers=POD_LOGS_PARALLEL) as pool:
        logs = list(pool.map(lambda pod: _pod_log(kubeconfig, namespace, pod, deadline), pods))
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as stream:
            stream.writelines(log for log in logs if log)
    except OSError:
        return "Pod logs could not be saved before stopping the run."
    missing = [pod for pod, log in zip(pods, logs, strict=True) if log is None]
    if missing:
        return f"The logs of {len(missing)} of {len(pods)} pods could not be saved: {', '.join(missing)}."
    return None


def _delete_resources(kubeconfig: Path, namespace: str, run_id: str) -> str | None:
    """Delete every labelled resource without waiting; None on success."""
    try:
        result = kubectl(
            kubeconfig,
            "delete",
            RUN_RESOURCE_TYPES,
            "-l",
            f"{RUN_ID_LABEL}={run_id}",
            "--ignore-not-found",
            "--wait=false",
            namespace=namespace,
        )
    except FileNotFoundError:
        return "kubectl is missing; the run's Kubernetes resources were not deleted."
    if result.returncode != 0:
        return (result.stderr or "").strip() or "Deleting the run's Kubernetes resources failed."
    return None


@dataclass
class StopResult:
    run_id: str
    complete: bool = True
    cancelled: dict[str, str] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)

    def fail(self, warning: str) -> None:
        self.warnings.append(warning)
        self.complete = False

    def as_json(self) -> dict[str, object]:
        return {"runId": self.run_id, "complete": self.complete, "cancelled": self.cancelled, "warnings": self.warnings}


def _stop_conductor(result: StopResult, job_id: str) -> None:
    """Cancel the driving job and wait until it can no longer submit a stage."""
    error = qdel_error(job_id)
    if error:
        result.fail(f"{CONDUCTOR_STAGE}: {error}")
        return
    result.cancelled[CONDUCTOR_STAGE] = job_id
    if not _wait_until_left_scheduler(job_id):
        result.fail(
            f"{CONDUCTOR_STAGE}: PBS still lists job {job_id} after qdel; a stage it submits now "
            "is not cancelled, run stop again"
        )


def stop_run(args: argparse.Namespace, roots: list[Path]) -> StopResult:
    result = StopResult(validate_run_id(args.run_id))
    s3 = s3_arguments_root(args) if args.artifact_uri else None
    jobs, job_warnings = recorded_jobs([result.run_id], roots, s3, merge_s3=True)
    conductor = jobs[result.run_id].get(CONDUCTOR_STAGE)
    if conductor:
        _stop_conductor(result, conductor)
        # Read again: the conductor may have submitted a stage between the first read and its end.
        jobs, job_warnings = recorded_jobs([result.run_id], roots, s3, merge_s3=True)
    if not args.pbs_only:
        kubeconfig = resolve_kubeconfig(args.kubeconfig)
        if args.save_pod_logs is not None:
            warning = _save_pod_logs(kubeconfig, args.namespace, result.run_id, args.save_pod_logs)
            if warning:
                # The logs are evidence, not cleanup: a failed copy leaves the stop complete.
                result.warnings.append(warning)
            if s3 is not None and args.save_pod_logs.is_file():
                uri = conductor_uri(s3.run(result.run_id).run_prefix, STOP_POD_LOGS)
                try:
                    upload_s3_file(s3.access, args.save_pod_logs, uri, timeout=60)
                except ArtifactTransportError as transport_error:
                    result.warnings.append(f"The saved pod logs were not copied to {uri}: {transport_error}")
        error = _delete_resources(kubeconfig, args.namespace, result.run_id)
        if error:
            result.fail(error)
    for warning in job_warnings:
        result.fail(warning)
    for stage, job_id in jobs[result.run_id].items():
        if stage == CONDUCTOR_STAGE:
            continue
        error = qdel_error(job_id)
        if error:
            result.fail(f"{stage}: {error}")
        else:
            result.cancelled[stage] = job_id
    return result


def main(argv: list[str] | None = None, *, runs_root: Path | None = None) -> int:
    args = build_parser().parse_args(argv)
    roots = args.search_root or ([runs_root] if runs_root is not None else [])
    try:
        result = stop_run(args, [root.expanduser() for root in roots])
    except ValueError as error:
        return fail(str(error))
    if args.json:
        print(json.dumps(result.as_json(), sort_keys=True))
    else:
        for stage, job_id in result.cancelled.items():
            print(f"[stop] {stage}: PBS job {job_id} cancelled or already finished")
        for warning in result.warnings:
            print(f"WARNING: {warning}")
        state = "stopped" if result.complete else "not fully stopped; see the warnings"
        print(f"[stop] {result.run_id}: {state}")
    return EXIT_OK if result.complete else EXIT_FAILURE


if __name__ == "__main__":
    raise SystemExit(main())
