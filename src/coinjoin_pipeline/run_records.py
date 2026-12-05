"""What the pipeline itself recorded about a run, read by ``status``, ``stop`` and ``--resume``.

A run leaves three records outside any process: the PBS job IDs in
``<runs-root>/<run-id>/.pbs/<stage>.jobid`` (S3 runs also copy them to their prefix), the Kubernetes resources labelled
``coinjoin.run-id=<run-id>`` and the terminal markers in its S3 prefix. Reading
them here keeps their names in one place instead of in every client.
"""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import subprocess
from collections.abc import Iterable
from pathlib import Path

from .execution.kubernetes import RUN_ID_LABEL, S3_EMULATION_APP_LABEL, kubectl
from .execution.pbs.status import LEFT_SCHEDULER, PBS_COMMAND_TIMEOUT_SECONDS, job_phase
from .execution.pbs.submission import persist_pbs_job_id, recorded_pbs_job_ids
from .execution.probes import PROBE_RUNNING, PROBE_TERMINAL
from .execution.pbs.validation import PBSError, require_safe_pbs_token
from .configuration import KubernetesConfiguration
from .storage.s3 import (
    ArtifactTransportError,
    S3Access,
    run_prefix_uri,
    s3_job_ids,
    s3_object_exists,
    stage_marker_uri,
    upload_marker_uri,
)

# The pipeline's own default, so a run started without --namespace is found without it.
DEFAULT_NAMESPACE = KubernetesConfiguration().namespace


def add_namespace_argument(parser: argparse.ArgumentParser, *, repeatable: bool = False) -> None:
    """--namespace and --kubeconfig, worded and defaulted the same in every utility."""
    if repeatable:
        parser.add_argument(
            "--namespace",
            action="append",
            help=f"Kubernetes namespace of the runs (repeatable; default: {DEFAULT_NAMESPACE}).",
        )
    else:
        parser.add_argument(
            "--namespace",
            default=DEFAULT_NAMESPACE,
            help=f"Kubernetes namespace of the run (default: {DEFAULT_NAMESPACE}).",
        )
    parser.add_argument(
        "--kubeconfig", help="kubeconfig file (default: the first file of $KUBECONFIG, else ~/.kube/config)."
    )


def add_record_arguments(parser: argparse.ArgumentParser) -> None:
    """--search-root and --json of the utilities that read a run's records."""
    parser.add_argument(
        "--search-root",
        action="append",
        type=Path,
        help="Runs root holding <run-id>/.pbs/*.jobid (repeatable, earlier wins; default: the runs root).",
    )
    parser.add_argument("--json", action="store_true", help="Print one JSON object instead of text.")


#: Resources an S3 emulation creates under the run label. The Role and RoleBinding
#: carry no run label; owner references on the Job remove them.
RUN_RESOURCE_TYPES = "jobs,pods,services,configmaps,serviceaccounts"

QUEUED = "queued"
RUNNING = "running"
FINISHED = "finished"


def recorded_jobs(
    run_ids: Iterable[str],
    roots: Iterable[Path],
    s3: tuple[S3Access, str] | None = None,
    *,
    merge_s3: bool = False,
) -> tuple[dict[str, dict[str, str]], list[str]]:
    """Recorded PBS job IDs by run and stage; an earlier root wins for the same stage.

    With ``s3`` (access, artifact URI), a run with no local record takes the copies in its
    S3 prefix, so its jobs are found from any frontend and after its directory is gone.
    ``merge_s3`` reads those copies for every run and lets them win over the roots: the job
    that drives a full-run submits and resubmits the stages from another host, so the
    frontend that launched the run holds at best an older copy. A run whose S3 copies
    cannot be read keeps what the roots record.
    """
    jobs: dict[str, dict[str, str]] = {}
    warnings: list[str] = []
    roots = tuple(roots)
    for run_id in run_ids:
        found: dict[str, str] = {}
        records = [(str(root / run_id / ".pbs"), recorded_pbs_job_ids(root / run_id)) for root in roots]
        if s3 is not None and (merge_s3 or not any(recorded for _, recorded in records)):
            prefix = run_prefix_uri(s3[1], run_id)
            try:
                records.insert(0 if merge_s3 else len(records), (f"{prefix}/.pbs", s3_job_ids(s3[0], prefix)))
            except ArtifactTransportError as error:
                warnings.append(f"{run_id}: S3 job IDs are unavailable: {error}")
        for location, recorded in records:
            for stage, job_id in recorded.items():
                if stage in found:
                    continue
                try:
                    require_safe_pbs_token(job_id, "PBS job ID")
                except PBSError:
                    warnings.append(f"Invalid PBS job ID in {location}/{stage}.jobid; check that job manually.")
                    continue
                found[stage] = job_id
        jobs[run_id] = found
    return jobs, warnings


def refresh_records(root: Path, jobs: dict[str, dict[str, str]]) -> None:
    """Write the job IDs a root's record lacks or holds differently, so later reads need no S3.

    A resubmitted stage has a new job ID in S3; the local copy follows it.
    """
    for run_id, stages in jobs.items():
        recorded = recorded_pbs_job_ids(root / run_id)
        for stage, job_id in stages.items():
            if recorded.get(stage) != job_id:
                persist_pbs_job_id(root / run_id, stage, job_id)


#: The first column of a job's row in qstat's table: ``123.server``, an array job ``123[].server``.
_LISTED_JOB = re.compile(r"\d+(?:\[\d*\])?\.\S+")


def _short(job_id: str) -> str:
    return job_id.split(".", 1)[0]


def scheduler_states(user: str | None = None) -> dict[str, str] | None:
    """Every listed job of the user by short job ID and qstat state, or None when PBS is unavailable.

    One ``qstat -w -u`` answers for any number of runs; a job missing from it has left the queue.
    The listing is qstat's table (job ID first, state before the elapsed time): ``-u`` selects
    it and OpenPBS then ignores ``-f``, so the full format cannot be asked for by user.
    """
    user = user or os.environ.get("USER") or getpass.getuser()
    try:
        result = subprocess.run(
            ["qstat", "-w", "-u", user],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=PBS_COMMAND_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    states: dict[str, str] = {}
    for line in result.stdout.splitlines():
        columns = line.split()
        if len(columns) >= 3 and _LISTED_JOB.fullmatch(columns[0]):
            states[_short(columns[0])] = columns[-2]
    return states


def job_state(job_id: str, states: dict[str, str]) -> str:
    """``queued``, ``running`` or ``finished`` for one job of a ``scheduler_states`` listing.

    A job missing from the listing has left the queue; an undocumented state still holds its place there.
    """
    phase = job_phase(states.get(_short(job_id), LEFT_SCHEDULER))
    return {PROBE_TERMINAL: FINISHED, PROBE_RUNNING: RUNNING}.get(phase or "", QUEUED)


def emulation_job_state(job: dict) -> str:
    """The state of one emulation Job object: done, failed, running or queued."""
    status = job.get("status") or {}
    if status.get("succeeded"):
        return "done"
    if any(
        condition.get("type") == "Failed" and condition.get("status") == "True"
        for condition in status.get("conditions") or []
    ):
        return "failed"
    return RUNNING if status.get("active") else QUEUED


def emulation_states(kubeconfig: Path, namespaces: Iterable[str]) -> tuple[dict[str, str], list[str]]:
    """The emulation Job state of every run in the namespaces, by run ID."""
    states: dict[str, str] = {}
    warnings: list[str] = []
    for namespace in namespaces:
        try:
            result = kubectl(
                kubeconfig,
                "get",
                "jobs",
                "-l",
                f"app.kubernetes.io/name={S3_EMULATION_APP_LABEL}",
                "-o",
                "json",
                "--request-timeout=10s",
                namespace=namespace,
            )
        except FileNotFoundError:
            return states, ["kubectl is missing; Kubernetes status is unavailable."]
        if result.returncode != 0:
            warnings.append(f"Kubernetes status is unavailable in {namespace}.")
            continue
        try:
            items = json.loads(result.stdout).get("items") or []
        except (json.JSONDecodeError, AttributeError):
            warnings.append(f"Kubernetes returned unreadable job status in {namespace}.")
            continue
        for item in items:
            run_id = ((item.get("metadata") or {}).get("labels") or {}).get(RUN_ID_LABEL)
            if run_id:
                states[run_id] = emulation_job_state(item)
    return states, warnings


def marker_state(access: S3Access, done_uri: str, failed_uri: str) -> str | None:
    """``failed`` wins over ``done``, as in the marker wait; None when neither exists."""
    if s3_object_exists(access, failed_uri):
        return "failed"
    if s3_object_exists(access, done_uri):
        return "done"
    return None


def run_markers(access: S3Access, artifact_uri: str, run_id: str, stages: Iterable[str]) -> dict[str, object]:
    """The emulation upload marker and the terminal marker of each named PBS stage."""
    prefix = run_prefix_uri(artifact_uri, run_id)
    return {
        "upload": marker_state(access, upload_marker_uri(prefix, "done"), upload_marker_uri(prefix, "failed")),
        "stages": {
            stage: marker_state(
                access, stage_marker_uri(prefix, stage, "done"), stage_marker_uri(prefix, stage, "failed")
            )
            for stage in stages
        },
    }
