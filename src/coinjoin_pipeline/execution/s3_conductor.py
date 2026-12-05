"""The PBS job that drives an S3 full-run, and the command that submits it.

An S3 full-run takes hours: the emulation, then every PBS stage. ``cjp run`` does not
wait through them in its own process. It prepares the run prefix, uploads a bundle
(this pipeline's source, the resolved experiment and the scenario) below
``.pipeline/conductor/`` and submits one PBS job, the conductor. That job downloads
the bundle and runs ``cjp run experiment.yaml --drive``, which brings the run from
whatever its records in S3 say to its report (``s3_resume``). The launching command
then only follows the job, or returns at once with ``--detach``; the host it ran on
may go away.

Everything the conductor needs to decide comes from the bundle: the launcher resolves
the images, pins the emulation's digests and records its own source tree, because the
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
from pathlib import Path

from exporters.artifact_paths import CONDUCTOR_DIR, CONDUCTOR_STAGE, RUN_MANIFEST

from coinjoin_pipeline.configuration import PipelineConfiguration, required, set_mapping_path
from coinjoin_pipeline.execution.kubernetes import S3_JOB_START_TIMEOUT_SECONDS
from coinjoin_pipeline.execution.pbs.scripts import template
from coinjoin_pipeline.execution.pbs.status import LEFT_SCHEDULER, job_phase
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
from coinjoin_pipeline.execution.pbs_settings import pbs_wait_timeout, stage_pbs_resources
from coinjoin_pipeline.execution.probes import PROBE_TERMINAL
from coinjoin_pipeline.execution.s3_emulation import pin_emulation_images
from coinjoin_pipeline.execution.s3_markers import wait_for_s3_marker
from coinjoin_pipeline.execution.s3_run_manifest import hand_over_run_manifests, publish_run_manifest
from coinjoin_pipeline.execution.s3_staging import (
    STAGED_EXPORTERS_COMPLETE,
    stage_kubernetes_s3_run,
    staged_exporters_state,
)
from coinjoin_pipeline.execution.s3_submission import s3_full_run_plan_from_args
from coinjoin_pipeline.execution.s3_workflow import print_full_run_completed, print_s3_full_run_plan
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.execution.stages import RESOURCE_GROUPS, StageGraph
from coinjoin_pipeline.manifest import LAUNCH_ID_ENVIRONMENT, PIPELINE_SOURCE_ENVIRONMENT, pipeline_source
from coinjoin_pipeline.paths import PACKAGE_ROOT, PIPELINE_ROOT, scenarios_dir
from coinjoin_pipeline.runs import read_host_manifest
from coinjoin_pipeline.storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    clear_s3_stage_markers,
    conductor_uri,
    run_s5cmd,
    s3_access_preflight,
    s3_object_exists,
    shell_assignment,
    stage_marker_uri,
    upload_s3_file,
    upload_s3_job_id,
)

BUNDLE_NAME = "bundle.tar.gz"
LOG_NAME = "log"
EXPERIMENT_FILE = "experiment.yaml"
SCENARIO_FILE = "scenario.json"
#: PBS refuses nothing longer on MetaCentrum's oven queue, and a run that needs more has other problems.
MAX_WALLTIME_SECONDS = 720 * 3600
#: Bundle download, module loading and the last uploads, on top of what the run itself may take.
WALLTIME_OVERHEAD_SECONDS = 30 * 60
#: An environment module as `module add` takes it: name/version, as kubectl/1.22.2.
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
    "pbs.blocksci_image",
    "pbs.coinjoin_analysis_image",
    "pbs.mappings_enumerator_image",
    "pbs.sake_image",
)
#: Settings of one command on one host, not of the run: the conductor gets its own.
LAUNCH_PATHS = frozenset({"dry_run", "resume_run", "detach", "drive", "runs_root", "run_dir", "scenario"})


def _value(config: object, path: str) -> object:
    for part in path.split("."):
        config = getattr(config, part)
    return config


def conductor_configuration(args: PipelineConfiguration) -> dict[str, object]:
    """The experiment as the conductor reads it: what the file set, plus what the launcher resolved.

    Only provided paths are written, so the conductor derives the same defaults the launcher
    did (the stages a full-run adds on its own, for one). The scenario is the bundle's copy.
    """
    paths = (
        set(args.provided) | {path for path in RESOLVED_IMAGE_PATHS if _value(args, path)} | {"run_id"}
    ) - LAUNCH_PATHS
    mapping: dict[str, object] = {}
    for path in sorted(paths):
        value = _value(args, path)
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


def bundled_scenario(args: PipelineConfiguration) -> Path:
    """The scenario file the bundle carries, the only file of the launcher's disk an S3 full-run reads.

    Checked before the run's prefix is touched, so a refused launch leaves nothing behind.
    """
    scenario = scenario_source_path(required(args.scenario, "scenario"), scenarios_dir())
    if not scenario.is_file():
        raise RuntimeError(f"Scenario file not found: {scenario}")
    return scenario


def write_bundle(args: PipelineConfiguration, source: dict[str, object], directory: Path) -> Path:
    """Pack what the conductor runs: ``src/`` and ``pipeline/`` laid out as in a checkout, the experiment and the scenario."""
    scenario = bundled_scenario(args)
    bundle = directory / BUNDLE_NAME
    with tarfile.open(bundle, "w:gz") as archive:
        archive.add(PACKAGE_ROOT.parent, arcname="src", filter=_bundled)
        archive.add(PIPELINE_ROOT, arcname="pipeline", filter=_bundled)
        _add_text(archive, EXPERIMENT_FILE, json.dumps(conductor_configuration(args), indent=2, sort_keys=True) + "\n")
        _add_text(archive, SCENARIO_FILE, scenario.read_text(encoding="utf-8"))
        _add_text(archive, "source.json", json.dumps(source, sort_keys=True) + "\n")
    return bundle


def conductor_walltime(args: PipelineConfiguration, plan: StageGraph) -> str:
    """Long enough for every emulation attempt and every stage in turn, each with its queue margin."""
    attempts = args.emulation_retries + 1
    seconds = attempts * (args.emulation_timeout + S3_JOB_START_TIMEOUT_SECONDS) + WALLTIME_OVERHEAD_SECONDS
    for stage in plan.scheduled():
        seconds += pbs_wait_timeout(stage_pbs_resources(args, RESOURCE_GROUPS[stage.kind]).walltime)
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
    walltime_to_seconds(walltime)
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
    uri = stage_marker_uri(run_prefix, CONDUCTOR_STAGE, "jobid")
    if not s3_object_exists(access, uri):
        return None
    job_id = (run_s5cmd(access, "cat", uri).stdout or "").strip()
    if not job_id:
        return None
    require_safe_pbs_token(job_id, "PBS job ID")
    state = qstat_job_state(job_id)
    if state is None:
        raise RuntimeError(f"PBS cannot confirm the state of the run's conductor job {job_id}; retry later")
    return None if state == LEFT_SCHEDULER or job_phase(state) == PROBE_TERMINAL else job_id


def _print_conductor_log(access: S3Access, run_prefix: str) -> None:
    uri = conductor_uri(run_prefix, LOG_NAME)
    result = run_s5cmd(access, "cat", uri)
    if result.returncode == 0 and result.stdout:
        print(f"[full-run] Conductor log ({uri}):")
        print(result.stdout.rstrip("\n"))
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


def launch_s3_full_run(args: PipelineConfiguration) -> None:
    """Prepare the run, hand it to a conductor job, then follow that job unless detached.

    ``--resume-run`` submits a new conductor over the bundle the run already has, so a
    continued run keeps the code, the images and the settings it started with.
    """
    if not args.resume_run:
        bundled_scenario(args)
        args = pin_emulation_images(args)
    target = S3Target.from_args(args)
    access, run_prefix = target.access, target.run_prefix
    plan = s3_full_run_plan_from_args(args)
    conductor = args.pbs.conductor
    walltime = conductor.walltime or conductor_walltime(args, plan)
    run_dir = args.runs_path / target.run_id
    launch = read_host_manifest(run_dir / RUN_MANIFEST).get("host_launcher")
    script = render_conductor_script(
        target=target,
        queue=conductor.queue,
        mem=conductor.mem,
        walltime=walltime,
        retries=args.emulation_retries,
        modules=conductor.modules,
        source=pipeline_source(),
        # A dry run records no launch.
        launch_id=str(launch["launch_id"]) if isinstance(launch, dict) else "dry-run",
    )
    bundle_uri = conductor_uri(run_prefix, BUNDLE_NAME)
    if args.dry_run:
        if args.resume_run:
            print(f"[dry-run] Would submit a new conductor job over {bundle_uri}")
        else:
            print_s3_full_run_plan(args)
            print(f"[dry-run] Would upload the conductor bundle to {bundle_uri}")
        print(f"[dry-run] PBS script for {CONDUCTOR_STAGE}:\n{script}")
        return

    require_qsub()
    if args.resume_run:
        s3_access_preflight(access, target.artifact_uri)
        if staged_exporters_state(access, run_prefix)[0] != STAGED_EXPORTERS_COMPLETE or not s3_object_exists(
            access, bundle_uri
        ):
            raise RuntimeError(
                f"run {target.run_id} has no conductor bundle in {run_prefix}/; there is nothing to continue"
            )
        driving = live_conductor(access, run_prefix)
        if driving:
            raise RuntimeError(f"run {target.run_id} is still driven by PBS job {driving}; stop it or let it finish")
        publish_run_manifest(args, continued=True)
    else:
        # The run's emulation may not exist yet, so only the bundle tells that the run ID is taken.
        if s3_object_exists(access, bundle_uri):
            raise RuntimeError(
                f"run {target.run_id} was already handed to a conductor job ({bundle_uri} exists); "
                "continue it with --resume-run or launch under a new run_id"
            )
        stage_kubernetes_s3_run(args)
        with tempfile.TemporaryDirectory(prefix="coinjoin-conductor-") as directory:
            upload_s3_file(access, write_bundle(args, pipeline_source(), Path(directory)), bundle_uri)
    clear_s3_stage_markers(access, run_prefix, CONDUCTOR_STAGE)
    job_id = submit_pbs(script)
    print(f"[pbs] Submitted {CONDUCTOR_STAGE} PBS job: {job_id}")
    persist_pbs_job_id(run_dir, CONDUCTOR_STAGE, job_id)
    upload_s3_job_id(access, run_prefix, CONDUCTOR_STAGE, pbs_job_id_path(run_dir, CONDUCTOR_STAGE))
    # From here the job writes the run's outcome into the launch record in S3.
    hand_over_run_manifests()
    if args.detach:
        print(
            f"[full-run] Detached; PBS job {job_id} drives run {target.run_id}. "
            f"Follow it with `cjp status` and `cjp watch`; its log is {conductor_uri(run_prefix, LOG_NAME)}"
        )
        return
    follow_conductor(access, run_prefix, job_id, walltime)
