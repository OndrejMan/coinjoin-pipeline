"""Kubernetes S3-emulation job submission."""

from __future__ import annotations

from dataclasses import replace

from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration, required
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.execution.kubernetes import (
    apply_emulation_resources,
    create_temporary_s3_secret,
    render_emulation_resources,
    resolve_kubeconfig,
    emulation_job_name,
)
from coinjoin_pipeline.execution.markers import RunSetupError
from coinjoin_pipeline.images import resolve_uploader_image
from coinjoin_pipeline.paths import scenarios_dir
from coinjoin_pipeline.registry import pinned_reference
from coinjoin_pipeline.storage.s3 import s3_key_pair


def pin_emulation_images(args: Experiment) -> Experiment:
    """Pin the emulator and uploader the Job runs, so the PBS analysis records their digests.

    Only the process that launches the emulation knows what it ran; a later
    pbs-from-s3 keeps the configured tags and the report flags their digests as missing.
    """
    images = replace(
        args.images,
        emulator=pinned_reference(required(args.images.emulator, "images.emulator")),
        uploader=pinned_reference(resolve_uploader_image(args)),
    )
    return replace(args, images=images)


def run_kubernetes_emulation(settings: PipelineConfiguration) -> None:
    """Render and submit a Kubernetes job that uploads its artifacts to S3."""
    args = settings.experiment
    if not args.scenario:
        raise RunSetupError("Kubernetes S3 emulation requires scenario")
    scenario_path = scenario_source_path(args.scenario, scenarios_dir())
    if not scenario_path.is_file():
        raise RunSetupError(f"Scenario file not found: {scenario_path}")
    kubernetes = args.kubernetes
    kubeconfig_path = resolve_kubeconfig(kubernetes.kubeconfig)
    if not settings.launch.dry_run and not kubeconfig_path.is_file():
        raise RunSetupError(f"Kubeconfig not found: {kubeconfig_path}")
    run_id = required(args.run_id, "run_id")
    # Without a named Secret the run gets its own, made from the frontend's credentials file.
    temporary_secret = args.artifacts.secret_name is None
    manifest = render_emulation_resources(args, scenario_path.read_text(encoding="utf-8"))
    credentials_file = required(args.artifacts.credentials_file, "artifacts.credentials_file")
    profile = required(args.artifacts.profile, "artifacts.profile")
    if settings.launch.dry_run:
        if temporary_secret:
            print(
                f"[dry-run] Would create the temporary Secret {emulation_job_name(run_id)} from "
                f"{credentials_file} (profile {profile}) and delete it after the upload"
            )
        print(f"[dry-run] Kubernetes S3-compatible resources:\n{manifest}")
        return
    namespace = args.kubernetes.namespace
    if temporary_secret:
        create_temporary_s3_secret(
            kubeconfig_path, namespace, run_id, *s3_key_pair(credentials_file, profile), owner=kubernetes.owner
        )
    # A failed apply rolls the temporary Secret back with the Job's other resources.
    apply_emulation_resources(manifest, kubeconfig_path, temporary_secret=temporary_secret)
    print(f"[kubernetes] Submitted S3-compatible emulation job for run {args.run_id}")
