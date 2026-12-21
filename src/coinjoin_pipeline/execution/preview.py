"""Offline view of the same job plans used by the submitters. Never render scripts or resolve remote refs."""

from __future__ import annotations

import json
from dataclasses import asdict

from coinjoin_pipeline.configuration import ConfigurationError, Experiment, PipelineConfiguration
from coinjoin_pipeline.images import resolve_uploader_image
from coinjoin_pipeline.storage.s3 import S3Target

from .conductor import conductor_walltime
from .emulation_quota import annotation, experiment_peak
from .mainnet_sync import sync_plan
from .plan import full_run_plan_from_args
from .stage_submission import print_job
from .stages import ExecutionPlan, StageKind, StagePlan
from .version_comparison import VersionScripts, version_runs


def execution_plan(config: Experiment) -> ExecutionPlan:
    """No run records are read. A resumed run needs the conductor's saved bundle."""
    if config.action in ("full-run", "emulate") and not config.scenario:
        raise ConfigurationError(f"{config.action} requires scenario")
    if config.action == "mainnet-sync":
        return sync_plan(config)
    if config.action == "compare-versions":
        runs = version_runs(config, pin=False)
        return VersionScripts(config, S3Target.from_args(config), runs).plan()
    return full_run_plan_from_args(config)


def _job(config: Experiment, job: StagePlan) -> dict[str, object]:
    explorer = config.action == "mainnet-sync" and job.kind is StageKind.BASELINE
    return {
        "name": job.name,
        "kind": job.kind.value,
        "run_id": config.mainnet.explorer_run_id if explorer else config.run_id,
        "cache_source_run_id": job.cache_source_run_id,
        "dependencies": job.dependencies,
        "resources": asdict(job.resources),
        "images": job.images,
        "multijob": job.multijob,
        "inputs": job.artifacts.inputs,
        "required_files": job.artifacts.required_files,
        "downloads": job.artifacts.downloads,
        "outputs": job.artifacts.outputs,
    }


def _details(config: Experiment, plan: ExecutionPlan) -> dict[str, object]:
    document: dict[str, object] = {}
    if config.action in ("full-run", "emulate"):
        cluster = config.kubernetes
        document["emulation"] = {
            "engine": config.engine,
            "namespace": cluster.namespace,
            "quota": json.loads(annotation(experiment_peak(config, preview=True))),
            **({"resources": cluster.resources} if cluster.resources else {}),
            "timeout_seconds": config.emulation_timeout,
            "retries": config.emulation_retries,
            "images": [
                image
                for image in (config.images.emulator, resolve_uploader_image(config), cluster.btc_node_image)
                if image
            ],
        }
    if config.action == "full-run":
        conductor = config.pbs.conductor
        document["conductor"] = {
            "queue": conductor.queue,
            "ncpus": 1,
            "mem": conductor.mem,
            "walltime": conductor.walltime or conductor_walltime(config, plan),
        }
    if config.action == "compare-versions":
        document["versions"] = {
            "source_run_id": config.versions.source_run_id,
            "coinjoin_analysis": config.versions.coinjoin_analysis,
            "blocksci": config.versions.blocksci,
            "dumplings": config.versions.dumplings,
        }
    if config.action == "mainnet-sync":
        document["mainnet"] = {
            "target_height": config.mainnet.target_height,
            "rebuild": config.mainnet.rebuild,
            "clear_after_sync": config.mainnet.clear_after_sync,
            "multijob": config.pbs.restore.multijob,
        }
    return document


def plan_document(config: Experiment, plan: ExecutionPlan) -> dict[str, object]:
    """Allowlist the preview fields. No launcher environment, credentials, scripts or scenario contents."""
    return {
        "schema_version": 1,
        "action": config.action,
        "run_id": config.run_id,
        "stored_inputs": sorted(plan.stored_inputs()),
        **_details(config, plan),
        "jobs": [_job(config, job) for job in plan.pending()],
    }


def print_plan(settings: PipelineConfiguration, *, as_json: bool) -> None:
    if settings.launch.resume_run or settings.launch.drive:
        raise ConfigurationError("plan describes a new invocation and cannot inspect a conductor bundle")
    config = settings.experiment
    plan = execution_plan(config)
    if as_json:
        print(json.dumps(plan_document(config, plan), indent=2))
        return
    jobs = plan.pending()
    details = _details(config, plan)
    print(f"{config.action} {config.run_id} (offline preview)")
    for key, value in details.items():
        print(f"{key} {json.dumps(value)}")
    for job in jobs:
        print_job(job, label="plan")
