"""Kubernetes S3-emulation job submission."""

from __future__ import annotations

from dataclasses import replace

from coinjoin_pipeline.configuration import PipelineConfiguration, required
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.execution.kubernetes import (
    apply_s3_emulation_resources,
    create_temporary_s3_secret,
    render_s3_emulation_resources,
    resolve_kubeconfig,
    s3_emulation_job_name,
)
from coinjoin_pipeline.execution.s3_markers import RunSetupError
from coinjoin_pipeline.images import resolve_uploader_image
from coinjoin_pipeline.paths import scenarios_dir
from coinjoin_pipeline.registry import pinned_reference
from coinjoin_pipeline.storage.s3 import s3_key_pair


def pin_emulation_images(args: PipelineConfiguration) -> PipelineConfiguration:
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


def _text(value: int | None) -> str | None:
    return None if value is None else str(value)


def run_s3_kubernetes_emulation(args: PipelineConfiguration) -> None:
    """Render and submit a Kubernetes job that uploads its artifacts to S3."""
    if not args.scenario:
        raise RunSetupError("Kubernetes S3 emulation requires scenario")
    scenario_path = scenario_source_path(args.scenario, scenarios_dir())
    if not scenario_path.is_file():
        raise RunSetupError(f"Scenario file not found: {scenario_path}")
    kubernetes = args.kubernetes
    kubeconfig_path = resolve_kubeconfig(kubernetes.kubeconfig)
    if not args.dry_run and not kubeconfig_path.is_file():
        raise RunSetupError(f"Kubeconfig not found: {kubeconfig_path}")
    run_id = required(args.run_id, "run_id")
    # Without a named Secret the run gets its own, made from the frontend's credentials file.
    temporary_secret = args.artifacts.secret_name is None
    manifest = render_s3_emulation_resources(
        namespace=args.kubernetes.namespace,
        run_id=run_id,
        scenario_json=scenario_path.read_text(encoding="utf-8"),
        engine=args.engine,
        image_prefix=args.kubernetes.image_prefix,
        emulator_image=required(args.images.emulator, "images.emulator"),
        uploader_image=resolve_uploader_image(args),
        artifact_uri=required(args.artifacts.uri, "artifacts.uri"),
        endpoint_url=required(args.artifacts.endpoint_url, "artifacts.endpoint_url"),
        secret_name=args.artifacts.secret_name or s3_emulation_job_name(run_id),
        emulation_timeout_seconds=args.emulation_timeout,
        distributor_startup_timeout=_text(kubernetes.distributor_startup_timeout),
        btc_node_image=kubernetes.btc_node_image,
        kubernetes_image_pull_policy=kubernetes.image_pull_policy,
        btc_node_initial_block_count=_text(kubernetes.btc_node_initial_block_count),
        owner=kubernetes.owner,
        planned_quota=kubernetes.planned_quota,
    )
    credentials_file = required(args.artifacts.credentials_file, "artifacts.credentials_file")
    profile = required(args.artifacts.profile, "artifacts.profile")
    if args.dry_run:
        if temporary_secret:
            print(
                f"[dry-run] Would create the temporary Secret {s3_emulation_job_name(run_id)} from "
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
    apply_s3_emulation_resources(manifest, kubeconfig_path, temporary_secret=temporary_secret)
    print(f"[kubernetes] Submitted S3-compatible emulation job for run {args.run_id}")
