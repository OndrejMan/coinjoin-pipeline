"""Freeze a launch before writing either the manifest or the conductor bundle."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field, replace

from coinjoin_pipeline.configuration import Experiment, config_value, replace_path, required
from coinjoin_pipeline.context import RunContext, resolve_run_images
from coinjoin_pipeline.execution.emulation_quota import wasabi_images
from coinjoin_pipeline.execution.plan import full_run_stages, stage_image_paths
from coinjoin_pipeline.images import IMAGE_RE, IMAGE_ENVIRONMENT, REGISTRY_ENVIRONMENT, validate_image
from coinjoin_pipeline.registry import DOCKER_SCHEME, ImagePins
from coinjoin_pipeline.runs import scenario_file
from coinjoin_pipeline.storage.s3 import S3Target, run_manifest_uri, s3_json


def _ghcr(reference: str) -> bool:
    return reference.removeprefix(DOCKER_SCHEME).lower().startswith("ghcr.io/")


@dataclass
class LaunchImages:
    """One lookup per tag, even when several stages share the same image."""

    pins: ImagePins = field(default_factory=lambda: ImagePins(strict=True))
    records: dict[str, dict[str, str]] = field(default_factory=dict)

    def lock(self, path: str, requested: str, saved: str | None = None) -> str:
        # Local test images, archives and private registries must not be looked
        # up on Docker Hub. The stock report image is the public Hub exception.
        name = requested.removeprefix(DOCKER_SCHEME)
        if saved is not None:
            validate_image(saved)
            if "@sha256:" not in saved:
                raise ValueError(f"{path} requires a digest reference")
            # A replay may change hosts, but it may not silently change a selected image.
            if "@sha256:" in requested and requested != saved:
                raise ValueError(f"{path} conflicts with the configured digest")
            resolved = saved
        elif _ghcr(requested) or name.startswith("python:"):
            validate_image(name)
            resolved = self.pins.resolve(requested)
        else:
            resolved = requested
        self.records[path] = {"requested": requested, "resolved": resolved}
        return resolved

    def pods(self, args: Experiment, scenario_text: str) -> Experiment:
        kube = args.kubernetes
        if args.engine == "joinmarket":
            names = {"irc-server", "joinmarket-client-server"}
        else:
            try:
                names = wasabi_images(json.loads(scenario_text))
            except (KeyError, AttributeError, TypeError) as error:
                raise ValueError(f"invalid Wasabi scenario for image selection: {error}") from error
        names.add("btc-node")
        saved = kube.pod_images
        if saved and saved.keys() - names:
            raise ValueError(f"kubernetes.pod_images has unused entries: {sorted(saved.keys() - names)}")
        locked = {}
        for name in sorted(names):
            requested = kube.btc_node_image if name == "btc-node" and kube.btc_node_image else kube.image_prefix + name
            validate_image(requested)
            if saved is not None and _ghcr(requested) and name not in saved:
                raise ValueError(f"kubernetes.pod_images is missing {name}")
            reference = self.lock(f"kubernetes.pod_images.{name}", requested, saved.get(name) if saved else None)
            if "@sha256:" in reference:
                locked[name] = reference
        return replace(args, kubernetes=replace(kube, pod_images=locked or None))


def _original_emulation(args: Experiment) -> Experiment:
    """Only the original launch can identify the producers of stored data."""
    if not args.stages.blocksci or args.blocksci.operation != "analyze" or args.blocksci.index_dir:
        return args
    target = S3Target.from_args(args)
    try:
        document = s3_json(target.access, run_manifest_uri(target.run_prefix))
    except json.JSONDecodeError:
        # Some historical runs have no readable producer record.
        return args
    if not document or document.get("run_id") != target.run_id:
        return args
    earlier = document.get("earlier_host_launchers")
    history = earlier if isinstance(earlier, list) else []
    for launch in [*history, document.get("host_launcher")]:
        if not isinstance(launch, dict) or launch.get("action") not in {"emulate", "full-run"}:
            continue
        config = launch.get("configuration")
        if not isinstance(config, dict) or config.get("resume_run") or config.get("drive"):
            continue
        images = config.get("images")
        if isinstance(images, dict):
            keys = ["emulator", "uploader"]
            if (
                args.blocksci.workflow == "cached"
                and not ({"images.blocksci", "images.version", "images.registry", "images.local_build"} & args.provided)
                and not os.getenv(IMAGE_ENVIRONMENT["blocksci"])
                and not os.getenv(REGISTRY_ENVIRONMENT)
            ):
                # The cache belongs to the original parser. Keep its exact image
                # even if latest has moved since then.
                keys.append("blocksci")
            for key in keys:
                ref = images.get(key)
                if isinstance(ref, str) and "@sha256:" in ref and IMAGE_RE.fullmatch(ref.removeprefix(DOCKER_SCHEME)):
                    args = replace_path(args, f"images.{key}", ref)
        break
    return args


def lock_launch(context: RunContext) -> RunContext:
    """Resolve the selected images on the frontend. A resume keeps the saved experiment."""
    args = context.config.experiment
    if args.action not in {"emulate", "full-run", "pbs-from-s3"}:
        return context
    images = LaunchImages()
    scenario_text = None
    paths: set[str] = set()
    if args.action == "pbs-from-s3":
        args = _original_emulation(args)
    else:
        scenario = scenario_file(args.scenario)
        if scenario is None:
            raise ValueError(f"Scenario file not found: {args.scenario}")
        scenario_text = scenario.read_bytes().decode("utf-8")
        args = images.pods(args, scenario_text)
        paths.update(("images.emulator", "images.uploader"))
    if args.action != "emulate":
        for stage in full_run_stages(args):
            if stage.runner == "pbs":
                paths.update(stage_image_paths(args, stage))
    for path in sorted(paths):
        ref = required(config_value(args, path), path)
        args = replace_path(args, path, images.lock(path, ref))
    config, effective = resolve_run_images(replace(context.config, experiment=args))
    return replace(context, config=config, images=effective, image_lock=images.records, scenario_text=scenario_text)
