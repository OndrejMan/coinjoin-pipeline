"""Load one experiment configuration and execute it in this process."""

from __future__ import annotations

import importlib
import os
import shlex
import shutil
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path

from exporters.artifact_paths import RUN_MANIFEST

from . import MANIFEST_SCHEMA_VERSION, __version__
from .arguments import (
    DELEGATING_UTILITIES,
    HOST_OVERRIDES,
    UTILITIES,
    UTILITY_SUMMARIES,
    action_word,
    build_parser,
    load_configuration,
)
from .configuration import PipelineConfiguration
from .console import EXIT_FAILURE, EXIT_INTERRUPTED, EXIT_OK, EXIT_USAGE, fail
from .context import RunContext, runs_root
from .doctor import check as doctor_check
from .doctor import required_capabilities, required_image_components, validate_arguments
from .images import DEFAULT_VERSION, Images, image_names
from .manifest import environment_snapshot, initial_manifest, mark_finished
from .paths import PIPELINE_ROOT, PROJECT_ROOT
from .process import run
from .runs import read_host_manifest, store_host_manifest


# Host settings that run-all.sh passes to its Compose workflow.
REPLAY_ENVIRONMENT = (
    "BLOCKSCI_PULL_POLICY",
    "COINJOIN_EMULATOR_PULL_POLICY",
    "COINJOIN_ANALYSIS_PULL_POLICY",
    "COINJOIN_EMULATOR_IMAGE_PREFIX",
    "COINJOIN_EMULATOR_INFRASTRUCTURE_LOCAL_BUILD",
    "BLOCKSCI_LAUNCH_JUPYTER",
    "RUN_TIMEOUT_SECONDS",
)


def reproduction_command(argv: list[str]) -> str:
    """A runnable experiment command with the launcher's Compose settings."""
    launcher = "coinjoin-pipeline"
    wrapper = PROJECT_ROOT / "runIt.sh"
    if shutil.which(launcher) is None and wrapper.is_file():
        launcher = str(wrapper)
    environment = [f"{key}={os.environ[key]}" for key in REPLAY_ENVIRONMENT if key in os.environ]
    command = [launcher, *argv]
    return shlex.join(["env", *environment, *command] if environment else command)


def print_version() -> None:
    print(f"coinjoin-pipeline {__version__}")
    print(f"manifest schema: {MANIFEST_SCHEMA_VERSION}")
    print(f"default image version: {DEFAULT_VERSION}")
    for component, image in image_names().items():
        print(f"{component}: {image}")


def pull(runtime: str, images: Images) -> int:
    for image in images.as_dict().values():
        if run([runtime, "pull", image]):
            return EXIT_FAILURE
    return EXIT_OK


def runtime_root() -> Path:
    if not (PIPELINE_ROOT / "compose.yaml").is_file():
        raise RuntimeError("Install coinjoin-pipeline with pip install -e . from its source checkout")
    return PIPELINE_ROOT


def use_line_buffered_output() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(line_buffering=True)


def utility_usage(action: str) -> str:
    return (
        f"usage: cjp {action} [--runtime {{docker,podman}}] [--runs-root DIR] "
        "[--version TAG] [--local-build] [--<component>-image IMAGE]\n\n"
        f"{UTILITY_SUMMARIES[action].capitalize()}."
    )


def _utility(argv: list[str]) -> int | None:
    values, remaining = build_parser(HOST_OVERRIDES, add_help=False).parse_known_args(argv)
    supplied = vars(values)
    action = supplied.pop("command", None)
    if action not in UTILITIES:
        return None
    if action not in DELEGATING_UTILITIES and remaining[:1] in (["-h"], ["--help"]):
        print(utility_usage(action))
        return EXIT_OK
    if action == "version":
        print_version()
        return EXIT_OK
    config = PipelineConfiguration.from_paths(supplied)
    reproduction = shlex.join(["cjp", *argv])
    # Only pull, doctor and runs validate need images; the others read the runs root alone.
    root = runs_root(config)
    if action in {"watch", "status", "stop", "download-report", "clean-s3"}:
        module = importlib.import_module(f"coinjoin_pipeline.{action.replace('-', '_')}")
        return module.main(remaining, runs_root=root)
    if action in {"runs", "scenarios"}:
        from .execution.research import main as research_main

        if action == "runs" and remaining[:1] == ["validate"]:
            # An explicit image overrides the report's; otherwise it only replaces a missing one.
            flag = "--blocksci-image" if "images.blocksci" in supplied else "--default-blocksci-image"
            remaining.extend([flag, RunContext.prepare(config, reproduction).images.blocksci])
        return research_main(["--runs-root", str(root), "--runtime", config.runtime, action, *remaining])
    context = RunContext.prepare(config, reproduction)
    if remaining:
        return fail(f"unexpected arguments for {action}: {' '.join(remaining)}; see cjp {action} --help")
    if action == "pull":
        return pull(context.config.runtime, context.images)
    errors = doctor_check(context.config.runtime, root, context.images)
    if errors:
        return fail(*errors)
    print(f"doctor OK: runtime={context.config.runtime} output={root}")
    return EXIT_OK


def print_dry_run_context(context: RunContext) -> None:
    """What a dry run resolved before execution: where the run lives and which images it uses."""
    print(f"[dry-run] run directory: {context.run_dir or '-'}")
    if context.config.action not in {"clean", "mainnet-sync"}:
        for component, image in context.images.as_dict().items():
            print(f"[dry-run] image {component}: {image}")


def execute(context: RunContext) -> None:
    from .execution import containers, orchestrator

    containers.install_termination_handlers()
    if context.config.action == "external-analyze":
        from .execution.research import run_external_configuration

        run_external_configuration(context.config)
    else:
        orchestrator.run_configuration(context.config)


def preflight_errors(context: RunContext) -> list[str]:
    """Option errors, then, for a real run, missing images and host capabilities."""
    config = context.config
    root = config.runs_path
    runtime_root()
    errors = validate_arguments(config, root)
    if not config.dry_run:
        errors.extend(
            doctor_check(
                config.runtime,
                root,
                context.images,
                image_components=required_image_components(config),
                capabilities=required_capabilities(config),
            )
        )
    return errors


def start_host_manifest(
    context: RunContext, original: list[str], reproduction: str
) -> tuple[Path | None, dict[str, object]]:
    """Create the runs root and record the launch in the run's manifest when the run has a directory.

    The command lock comes first, so a second command on a running run fails before it
    touches the run's record. A new run refuses a run ID that already records a launch.
    """
    config = context.config
    root = config.runs_path
    root.mkdir(parents=True, exist_ok=True)
    if config.action != "external-analyze":
        from .execution.locks import acquire_lock, command_lock_path

        # The orchestrator takes the same lock again; this process already holds it.
        acquire_lock(command_lock_path(config, root))
    target = None
    if context.run_dir is not None and (config.run_dir or config.action in {"emulate", "full-run"}):
        target = context.run_dir / RUN_MANIFEST
    if target and not config.run_dir and not config.resume_run and "host_launcher" in read_host_manifest(target):
        raise ValueError(
            f"run {config.run_id} already records a launch in {target}; start the new run "
            "under a fresh run_id, or continue an S3 full-run with --resume-run"
        )
    effective = asdict(config)
    effective.pop("_provided", None)
    manifest = initial_manifest(
        action=config.action,
        requested_version=config.images.version or DEFAULT_VERSION,
        effective_images=context.images.as_dict(),
        runtime=config.runtime,
        user_arguments=original,
        configuration=effective,
        environment=environment_snapshot({**os.environ, **context.environment}),
        user_command=reproduction,
        working_directory=str(Path.cwd()),
    )
    if target:
        store_host_manifest(target, manifest)
    return target, manifest


def main(argv: list[str] | None = None) -> int:
    use_line_buffered_output()
    original = list(sys.argv[1:] if argv is None else argv)
    if not original or original[0] in {"-h", "--help"}:
        build_parser().print_help()
        return EXIT_OK
    target = None
    manifest = None
    code = EXIT_FAILURE
    try:
        if action_word(original) != "run":
            result = _utility(original)
            if result is not None:
                return result
        reproduction = reproduction_command(original)
        context = RunContext.prepare(load_configuration(original), reproduction)
        config = context.config
        errors = preflight_errors(context)
        if errors:
            return fail(*errors)
        print(f"Run configuration: {config.action} ({config.driver}, {config.artifacts.backend})")
        if config.dry_run:
            print_dry_run_context(context)
        else:
            target, manifest = start_host_manifest(context, original, reproduction)
        with context.activate():
            execute(context)
        code = EXIT_OK
    except (ValueError, OSError) as error:
        code = fail(str(error))
    except (RuntimeError, subprocess.CalledProcessError) as error:
        code = fail(str(error), code=EXIT_FAILURE)
    except KeyboardInterrupt:
        code = EXIT_INTERRUPTED
    except SystemExit as error:
        code = error.code if isinstance(error.code, int) else EXIT_USAGE
    finally:
        if target and manifest is not None:
            from .execution.s3_run_manifest import record_run_outcome, republish_run_manifests, run_handed_over

            mark_finished(manifest, code, handed_over=run_handed_over())
            store_host_manifest(target, manifest)

            if config.drive:
                # The job that drives a full-run ends with the run; the launch record is its launcher's.
                record_run_outcome(config, code)
            else:
                # The copy in the run's S3 prefix, when this command published one and still owns it.
                republish_run_manifests()
        from .execution.locks import close_locks

        # A command refused before execution still holds the lock start_host_manifest took.
        close_locks()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
