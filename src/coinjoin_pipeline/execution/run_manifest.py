"""The copy of a run's launch record (``research_manifest.json``) in its S3 prefix.

The record is written in the run directory of the command that launches the run. Its
copy keeps the command, the resolved configuration and the pipeline commit beside the
artifacts, so a run can still be traced once that directory is gone.

An S3 full-run outlives its launching command: that command hands the run to a
conductor job and ends, or only watches. From then on the copy in S3 belongs to the
job, which writes the run's outcome into the launch that submitted it.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

from exporters.artifact_paths import RUN_MANIFEST

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.manifest import LAUNCH_ID_ENVIRONMENT, atomic_write, mark_finished
from coinjoin_pipeline.runs import adopt_recorded_launches
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    run_manifest_uri,
    run_prefix_uri,
    s3_json,
    s3_prefix_has_objects,
    upload_s3_file,
)

#: The run has already ended, so its last upload must not hold the command for long.
FINAL_UPLOAD_TIMEOUT_SECONDS = 120

#: Records this process uploaded, by local path: the ones it uploads again when it ends.
_PUBLISHED: dict[Path, tuple[S3Access, str]] = {}
#: Whether this process gave its run to a conductor job.
_HANDED_OVER = [False]


def publish_run_manifest(args: PipelineConfiguration, *, continued: bool = False) -> None:
    """Upload the run's launch record once its prefix is known to belong to this run.

    A new run calls this after its prefix was found empty and the exporters were staged.
    A continued run publishes only into a prefix that holds something, so a mistyped run
    ID leaves no prefix behind, and first takes over the launches the S3 copy records:
    a resume from another frontend would otherwise replace the original launch with its
    own. A caller that recorded no launch has nothing to publish.
    """
    target = S3Target.from_args(args)
    record = args.runs_path / target.run_id / RUN_MANIFEST
    if not record.is_file():
        return
    run_prefix = run_prefix_uri(target.artifact_uri, target.run_id)
    uri = run_manifest_uri(run_prefix)
    if continued:
        if not s3_prefix_has_objects(target.access, run_prefix):
            return
        try:
            recorded = s3_json(target.access, uri)
        except json.JSONDecodeError as error:
            print(f"[stage] warning: {uri} is unreadable and is replaced: {error}", file=sys.stderr)
            recorded = None
        if recorded:
            adopt_recorded_launches(record, recorded)
    upload_s3_file(target.access, record, uri)
    _PUBLISHED[record] = (target.access, uri)
    print(f"[stage] Launch record uploaded to {uri}")


def republish_run_manifests() -> None:
    """Upload the records this process published again, now that they hold its outcome.

    The outcome is decided by then, so a failed upload only warns: the copy in S3 keeps
    the state of the launch, and the local record stays complete.
    """
    while _PUBLISHED:
        record, (access, uri) = _PUBLISHED.popitem()
        try:
            upload_s3_file(access, record, uri, timeout=FINAL_UPLOAD_TIMEOUT_SECONDS)
        except ArtifactTransportError as error:
            print(f"[stage] warning: {uri} still records a running launch: {error}", file=sys.stderr)


def hand_over_run_manifests() -> None:
    """Leave the copies in S3 to the conductor job this command submitted.

    The command's own end no longer says how the run ended, and uploading its record
    again would replace the outcome the job writes. The local record says so
    (``handed-over``), and a later ``--resume-run`` takes the launch from S3 instead.
    """
    _PUBLISHED.clear()
    _HANDED_OVER[0] = True


def run_handed_over() -> bool:
    return _HANDED_OVER[0]


def record_run_outcome(args: PipelineConfiguration, exit_code: int) -> None:
    """Write how the run ended into the launch whose conductor job this process is.

    Only the latest launch is updated, and only when it is the one that submitted this
    job: after a later ``--resume-run`` the record belongs to that launch's conductor.
    Like the last upload of a launching command, a failure here only warns.
    """
    launch_id = os.environ.get(LAUNCH_ID_ENVIRONMENT)
    target = S3Target.from_args(args)
    uri = run_manifest_uri(run_prefix_uri(target.artifact_uri, target.run_id))
    try:
        recorded = s3_json(target.access, uri)
        launch = recorded.get("host_launcher") if recorded else None
        if not launch_id or not isinstance(launch, dict) or launch.get("launch_id") != launch_id:
            print(f"[stage] warning: {uri} does not record this job's launch; the outcome is not written", file=sys.stderr)
            return
        mark_finished(launch, exit_code)
        with tempfile.TemporaryDirectory(prefix="coinjoin-manifest-") as directory:
            record = Path(directory) / RUN_MANIFEST
            atomic_write(record, recorded or {})
            upload_s3_file(target.access, record, uri, timeout=FINAL_UPLOAD_TIMEOUT_SECONDS)
    except (ArtifactTransportError, json.JSONDecodeError) as error:
        print(f"[stage] warning: {uri} still records a running launch: {error}", file=sys.stderr)
