"""The PBS job that drives an S3 full-run, and the command that submits it.

An S3 full-run takes hours: the emulation, then every PBS stage. ``cjp run`` does not
wait through them in its own process. It prepares the run prefix, uploads a bundle
(this pipeline's source, the resolved experiment and the scenario) below
``.pipeline/conductor/`` and submits one PBS job, the conductor. That job downloads
the bundle and runs ``cjp run experiment.yaml --drive``, which brings the run from
whatever its records in S3 say to its report (``resume``). The launching command
then only follows the job, or returns at once with ``--detach``; the host it ran on
may go away.

Everything the conductor needs to decide comes from the bundle: the launcher resolves
the images, pins the run's digests and records its own source tree, because the
node the job runs on has neither the launcher's environment nor its ``.git``. A killed
conductor writes no terminal marker, so the run stays resumable: ``--resume-run``
submits a new job over the same bundle. When S3, Kubernetes or PBS rather than the run
failed it, the job itself drives the run again, as many times as ``emulation_retries``.
"""

from __future__ import annotations

import io
import json
import re
import sys
import tarfile
import tempfile
from dataclasses import replace
from pathlib import Path

from exporters.artifact_paths import CONDUCTOR_DIR, CONDUCTOR_STAGE, RUN_MANIFEST

from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration, config_value, required, set_mapping_path
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution.kubernetes import EMULATION_JOB_START_TIMEOUT_SECONDS
from coinjoin_pipeline.execution.pbs.scripts import template
from coinjoin_pipeline.execution.pbs.status import job_ended
from coinjoin_pipeline.execution.pbs.submission import (
    pbs_job_id_path,
    pbs_job_probe,
    persist_pbs_job_id,
    qstat_job_state,
    submit_pbs,
)
from coinjoin_pipeline.execution.pbs.validation import (
    PBSError,
    SAFE_PBS_SIZE_RE,
    require_qsub,
    require_safe_pbs_token,
    walltime_to_seconds,
)
from coinjoin_pipeline.execution.pbs_settings import pbs_wait_timeout
from coinjoin_pipeline.execution.markers import wait_for_s3_marker
from coinjoin_pipeline.execution.staging import (
    STAGED_EXPORTERS_COMPLETE,
    stage_kubernetes_run,
    staged_exporters_state,
)
from coinjoin_pipeline.execution.plan import full_run_plan_from_args
from coinjoin_pipeline.execution.quota_admission import MAX_QUOTA_WAIT_SECONDS
from coinjoin_pipeline.execution.stages import ExecutionPlan
from coinjoin_pipeline.execution.workflow import print_full_run_completed, print_full_run_plan
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.manifest import LAUNCH_ID_ENVIRONMENT, PIPELINE_SOURCE_ENVIRONMENT, pipeline_source
from coinjoin_pipeline.paths import PACKAGE_ROOT, PIPELINE_ROOT, scenarios_dir
from coinjoin_pipeline.runs import read_host_manifest
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    clear_s3_stage_markers,
    conductor_uri,
    read_s3_text,
    run_s5cmd,
    s3_access_preflight,
    s3_object_exists,
    s3_text,
    shell_assignment,
    stage_marker_uri,
    upload_s3_file,
    upload_s3_job_id,
)

BUNDLE_NAME = "bundle.tar.gz"
LOG_NAME = "log"
EXPERIMENT_FILE = "experiment.yaml"
SCENARIO_FILE = "scenario.json"
IMAGE_LOCK_FILE = "image-lock.json"
#: PBS refuses nothing longer on MetaCentrum's oven queue, and a run that needs more has other problems.
MAX_WALLTIME_SECONDS = 720 * 3600
#: Bundle download, module loading and the last uploads, on top of what the run itself may take.
WALLTIME_OVERHEAD_SECONDS = 30 * 60
#: An environment module as `module add` takes it: a name, as kubectl (the newest installed), or name/version.
MODULE_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]*(?:/[A-Za-z0-9._+-]+)*")
#: Image references the launcher resolved; the conductor must not resolve them again from its own environment.
RESOLVED_IMAGE_PATHS = (
    "images.emulator",
    "images.uploader",
    "images.coinjoin_analysis",
    "images.blocksci",
    "images.mappings",
    "images.sake",
    "images.unified_report",
    "kubernetes.pod_images",
    "dumplings.core_image",
    "dumplings.image",
)


def conductor_configuration(args: Experiment) -> dict[str, object]:
    """The experiment as the conductor reads it: what the file set, plus what the launcher resolved.

    Only provided paths are written, so the conductor derives the same defaults the launcher
    did (the stages a full-run adds on its own, for one). The scenario is the bundle's copy.
    """
    paths = (args.provided | set(RESOLVED_IMAGE_PATHS) | {"action", "run_id"}) - {"scenario"}
    mapping: dict[str, object] = {}
    for path in sorted(paths):
        value = config_value(args, path)
        if value is not None or path in args.provided:
            set_mapping_path(mapping, path, list(value) if isinstance(value, tuple) else value)
    mapping["scenario"] = SCENARIO_FILE
    return mapping


def _bundled(member: tarfile.TarInfo) -> tarfile.TarInfo | None:
    """Leave out bytecode and install metadata; the node compiles for its own Python."""
    name = Path(member.name).name
    if name == "__pycache__" or name.endswith((".pyc", ".egg-info")):
        return None
    member.uid = member.gid = 0
    member.uname = member.gname = ""
    return member


def _add_text(archive: tarfile.TarFile, name: str, text: str) -> None:
    data = text.encode("utf-8")
    member = tarfile.TarInfo(name)
    member.size = len(data)
    member.mode = 0o644
    archive.addfile(member, io.BytesIO(data))


def bundled_scenario(args: Experiment) -> Path:
    """The scenario file the bundle carries, the only file of the launcher's disk an S3 full-run reads.

    Checked before the run's prefix is touched, so a refused launch leaves nothing behind.
    """
    scenario = scenario_source_path(required(args.scenario, "scenario"), scenarios_dir())
    if not scenario.is_file():
        raise RuntimeError(f"Scenario file not found: {scenario}")
    return scenario


def write_bundle(
    args: Experiment, source: dict[str, object], directory: Path, *, walltime: str,
    scenario_text: str | None = None, image_lock: dict[str, dict[str, str]] | None = None,
) -> Path:
    """Pack what the conductor runs: ``src/`` and ``pipeline/`` laid out as in a checkout, the experiment and the scenario."""
    if scenario_text is None:
        scenario_text = bundled_scenario(args).read_text(encoding="utf-8")
    experiment = conductor_configuration(args)
    # The next launcher may have different defaults. Keep the actual job budget.
    set_mapping_path(experiment, "pbs.conductor.walltime", walltime)
    set_mapping_path(experiment, "pbs.conductor.mem", args.pbs.conductor.mem)
    experiment["emulation_retries"] = args.emulation_retries
    bundle = directory / BUNDLE_NAME
    with tarfile.open(bundle, "w:gz") as archive:
        archive.add(PACKAGE_ROOT.parent, arcname="src", filter=_bundled)
        archive.add(PIPELINE_ROOT, arcname="pipeline", filter=_bundled)
        _add_text(archive, EXPERIMENT_FILE, json.dumps(experiment, indent=2, sort_keys=True) + "\n")
        _add_text(archive, SCENARIO_FILE, scenario_text)
        if image_lock:
            _add_text(archive, IMAGE_LOCK_FILE, json.dumps(image_lock, indent=2, sort_keys=True) + "\n")
        _add_text(archive, "source.json", json.dumps(source, sort_keys=True) + "\n")
    return bundle


def conductor_walltime(args: Experiment, plan: ExecutionPlan) -> str:
    """Long enough for every emulation attempt and every stage in turn, each with its queue margin."""
    attempts = args.emulation_retries + 1
    # All attempts in a drive share one quota budget. Keep the overhead for startup and cleanup.
    seconds = attempts * (args.emulation_timeout + EMULATION_JOB_START_TIMEOUT_SECONDS)
    seconds += MAX_QUOTA_WAIT_SECONDS + WALLTIME_OVERHEAD_SECONDS
    for job in plan.scheduled():
        seconds += pbs_wait_timeout(job.resources.walltime)
    seconds = min(seconds, MAX_WALLTIME_SECONDS)
    return f"{seconds // 3600:02d}:{seconds % 3600 // 60:02d}:{seconds % 60:02d}"


def render_conductor_script(
    *,
    target: S3Target,
    queue: str | None,
    mem: str,
    walltime: str,
    retries: int,
    modules: tuple[str, ...] = (),
    source: dict[str, object],
    launch_id: str,
) -> str:
    """The conductor's PBS script: the header, the run's S3 coordinates and the fixed body.

    ``retries`` is how many times the job drives the run again after S3, Kubernetes or PBS
    failed it: the run's ``emulation_retries``. ``modules`` are environment modules the job
    loads on its node before the pipeline runs (``pbs.conductor.modules``).
    """
    require_safe_pbs_token(launch_id, "launch ID")
    if retries < 0:
        raise PBSError(f"Unsupported number of retries: {retries}")
    if queue is not None:
        require_safe_pbs_token(queue, "pbs.conductor.queue")
    for module in modules:
        if not MODULE_NAME_RE.fullmatch(module):
            raise PBSError(f"Unsupported pbs.conductor.modules entry: {module}")
    if not SAFE_PBS_SIZE_RE.fullmatch(mem):
        raise PBSError(f"Unsupported pbs.conductor.mem: {mem}")
    walltime_seconds = walltime_to_seconds(walltime)
    access = target.access
    header = [
        "#!/bin/bash",
        "#PBS -N cjp_conductor",
        *([f"#PBS -q {queue}"] if queue else []),
        f"#PBS -l select=1:ncpus=1:mem={mem}",
        f"#PBS -l walltime={walltime}",
        "#PBS -j oe",
        # As for every S3 job: the log goes to S3, and a bare /dev/null would be copied to the submit host.
        "#PBS -o localhost:/dev/null",
    ]
    settings = [
        # Set once on the PBS node so a restarted --drive sees the same deadline.
        f"export COINJOIN_CONDUCTOR_DEADLINE=$(( $(date +%s) + {walltime_seconds} ))",
        shell_assignment("RUN_ID", target.run_id),
        shell_assignment("CONDUCTOR_PREFIX", f"{target.run_prefix}/{CONDUCTOR_DIR}"),
        shell_assignment("S3_ENDPOINT_URL", access.endpoint_url),
        shell_assignment("S3_CREDENTIALS_FILE", access.credentials_file),
        shell_assignment("S3_PROFILE", access.profile),
        shell_assignment("CONDUCTOR_MODULES", " ".join(modules)),
        shell_assignment("DRIVE_RETRIES", str(retries)),
        "export " + shell_assignment(PIPELINE_SOURCE_ENVIRONMENT, json.dumps(source, sort_keys=True)),
        "export " + shell_assignment(LAUNCH_ID_ENVIRONMENT, launch_id),
    ]
    return "\n".join((*header, *settings, template("conductor.sh")))


def live_conductor(access: S3Access, run_prefix: str) -> str | None:
    """The job ID of the conductor PBS still lists for the run, None when there is none.

    Raises when the scheduler cannot tell: a second conductor over a live one would run the stages twice.
    """
    job_id = (s3_text(access, stage_marker_uri(run_prefix, CONDUCTOR_STAGE, "jobid")) or "").strip()
    if not job_id:
        return None
    require_safe_pbs_token(job_id, "PBS job ID")
    state = qstat_job_state(job_id)
    if state is None:
        raise RuntimeError(f"PBS cannot confirm the state of the run's conductor job {job_id}; retry later")
    return None if job_ended(state) else job_id


def _print_conductor_log(access: S3Access, run_prefix: str) -> None:
    uri = conductor_uri(run_prefix, LOG_NAME)
    try:
        log = read_s3_text(access, uri)
    except ArtifactTransportError:
        log = ""
    if log:
        print(f"[full-run] Conductor log ({uri}):")
        print(log.rstrip("\n"))
    else:
        print(f"[full-run] The conductor uploaded no log to {uri}", file=sys.stderr)


def follow_conductor(access: S3Access, run_prefix: str, job_id: str, walltime: str) -> None:
    """Wait for the conductor's terminal marker and print its log; the run does not depend on this wait."""
    print(
        f"[full-run] Following conductor job {job_id}. Interrupting this command does not stop the run; "
        f"its log is uploaded to {conductor_uri(run_prefix, LOG_NAME)}"
    )
    try:
        wait_for_s3_marker(
            CONDUCTOR_STAGE,
            stage_marker_uri(run_prefix, CONDUCTOR_STAGE, "done"),
            stage_marker_uri(run_prefix, CONDUCTOR_STAGE, "failed"),
            access,
            timeout_seconds=walltime_to_seconds(walltime),
            probe=pbs_job_probe(job_id),
        )
    except ArtifactTransportError as error:
        _print_conductor_log(access, run_prefix)
        raise ArtifactTransportError(
            f"{error}; a conductor that ended without a marker leaves the run resumable with --resume-run"
        ) from error
    _print_conductor_log(access, run_prefix)
    print_full_run_completed(run_prefix)


def _bundle_text(bundle: tarfile.TarFile, name: str) -> str:
    member = bundle.getmember(name)
    if not member.isfile():
        raise ValueError(f"{name} must be a regular file")
    stream = bundle.extractfile(member)
    if stream is None:
        raise ValueError(f"cannot read {name}")
    with stream:
        return stream.read().decode("utf-8")


def _bundle_json(bundle: tarfile.TarFile, name: str) -> dict[str, object]:
    value = json.loads(_bundle_text(bundle, name))
    if not isinstance(value, dict):
        raise ValueError(f"{name} must contain an object")
    return value


def prepare_resume(context: RunContext) -> RunContext:
    """Read the original experiment and its provenance under the command lock, before any write."""
    request = context.config
    target = S3Target.from_args(request.experiment)
    access, prefix = target.access, target.run_prefix
    uri = conductor_uri(prefix, BUNDLE_NAME)
    s3_access_preflight(access, target.artifact_uri)
    if staged_exporters_state(access, prefix)[0] != STAGED_EXPORTERS_COMPLETE or not s3_object_exists(access, uri):
        raise RuntimeError(f"run {target.run_id} has no conductor bundle in {prefix}/; there is nothing to continue")
    with tempfile.TemporaryDirectory(prefix="coinjoin-resume-") as directory:
        path = Path(directory) / BUNDLE_NAME
        result = run_s5cmd(access, "cp", uri, str(path))
        if result.returncode:
            raise ArtifactTransportError(f"Cannot download {uri}: {result.stderr.strip()}")
        try:
            with tarfile.open(path, "r:gz") as bundle:
                experiment = Experiment.from_mapping(_bundle_json(bundle, EXPERIMENT_FILE))
                source = _bundle_json(bundle, "source.json")
                locked = IMAGE_LOCK_FILE in bundle.getnames()
                images = _bundle_json(bundle, IMAGE_LOCK_FILE) if locked else {}
                scenario = _bundle_text(bundle, SCENARIO_FILE) if locked else None
        except (tarfile.TarError, OSError, EOFError, KeyError, ValueError) as error:
            raise RuntimeError(f"Invalid conductor bundle {uri}: {error}") from error
    saved = experiment.artifacts
    if (
        "action" not in experiment.provided
        or experiment.action != "full-run"
        or experiment.run_id != target.run_id
        or saved.uri != target.artifact_uri
        or saved.endpoint_url != access.endpoint_url
    ):
        raise RuntimeError(f"Conductor bundle {uri} does not describe this run and storage")
    # The frontend authenticates locally. The node still gets its own settings from the original bundle.
    artifacts = replace(saved, credentials_file=access.credentials_file, profile=access.profile)
    resumed = RunContext.prepare(PipelineConfiguration(replace(experiment, artifacts=artifacts), request.launch))
    return replace(
        resumed, publication=context.publication, experiment_source=source,
        scenario_text=scenario, image_lock={key: item for key, item in images.items() if isinstance(item, dict)},
    )


def launch_full_run(context: RunContext) -> None:
    """Prepare a fresh run or submit the preserved experiment, then optionally follow its conductor."""
    args, launch = context.config.experiment, context.config.launch
    publication = context.publication
    target = S3Target.from_args(args)
    access, run_prefix = target.access, target.run_prefix
    bundle_uri = conductor_uri(run_prefix, BUNDLE_NAME)
    if launch.resume_run and launch.dry_run:
        print(f"[dry-run] Would submit a new conductor using the settings saved in {bundle_uri}")
        return
    plan = full_run_plan_from_args(args)
    if launch.resume_run:
        source = required(context.experiment_source, "the saved conductor source")
    else:
        if context.scenario_text is None:
            bundled_scenario(args)
        source = pipeline_source()
    conductor = args.pbs.conductor
    walltime = conductor.walltime or conductor_walltime(args, plan)
    run_dir = launch.runs_path / target.run_id
    record = read_host_manifest(run_dir / RUN_MANIFEST).get("host_launcher")
    script = render_conductor_script(
        target=target,
        queue=conductor.queue,
        mem=conductor.mem,
        walltime=walltime,
        retries=args.emulation_retries,
        modules=conductor.modules,
        source=source,
        launch_id=str(record["launch_id"]) if isinstance(record, dict) else "dry-run",
    )
    settings = PipelineConfiguration(args, launch)
    if launch.dry_run:
        print_full_run_plan(settings, plan)
        print(f"[dry-run] Would upload the conductor bundle to {bundle_uri}")
        print(f"[dry-run] PBS script for {CONDUCTOR_STAGE}:\n{script}")
        return

    require_qsub()
    if launch.resume_run:
        # Keep rejected attempts in local launch history, but never replace a live job's S3 record.
        driving = live_conductor(access, run_prefix)
        if driving:
            raise RuntimeError(f"run {target.run_id} is still driven by PBS job {driving}; stop it or let it finish")
        publication.publish(settings, continued=True)
    else:
        if s3_object_exists(access, bundle_uri):
            raise RuntimeError(
                f"run {target.run_id} was already handed to a conductor job ({bundle_uri} exists); "
                "continue it with --resume-run or launch under a new run_id"
            )
        stage_kubernetes_run(settings, publication)
        with tempfile.TemporaryDirectory(prefix="coinjoin-conductor-") as directory:
            bundle = write_bundle(
                args, source, Path(directory), walltime=walltime,
                scenario_text=context.scenario_text, image_lock=context.image_lock,
            )
            upload_s3_file(access, bundle, bundle_uri)
    clear_s3_stage_markers(access, run_prefix, CONDUCTOR_STAGE)
    job_id = submit_pbs(script)
    # The job can already finish even if persisting its ID fails.
    publication.hand_over()
    print(f"[pbs] Submitted {CONDUCTOR_STAGE} PBS job: {job_id}")
    persist_pbs_job_id(run_dir, CONDUCTOR_STAGE, job_id)
    upload_s3_job_id(access, run_prefix, CONDUCTOR_STAGE, pbs_job_id_path(run_dir, CONDUCTOR_STAGE))
    if launch.detach:
        print(
            f"[full-run] Detached; PBS job {job_id} drives run {target.run_id}. "
            f"Follow it with `cjp status` and `cjp watch`; its log is {conductor_uri(run_prefix, LOG_NAME)}"
        )
        return
    follow_conductor(access, run_prefix, job_id, walltime)
