"""Load one experiment configuration and execute it in this process."""

from __future__ import annotations

import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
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
    load_plan,
)
from .configuration import PipelineConfiguration
from .console import EXIT_FAILURE, EXIT_INTERRUPTED, EXIT_OK, EXIT_USAGE, fail
from .context import RunContext, runs_root
from .doctor import check as doctor_check
from .doctor import required_capabilities, validate_arguments
from .execution.run_manifest import record_run_outcome
from .images import DEFAULT_VERSION, image_names
from .manifest import environment_snapshot, initial_manifest, mark_finished, pipeline_source
from .paths import PROJECT_ROOT
from .runs import read_host_manifest, store_host_manifest


def reproduction_command(argv: list[str]) -> str:
    """A runnable experiment command."""
    launcher = "coinjoin-pipeline"
    wrapper = PROJECT_ROOT / "runIt.sh"
    if shutil.which(launcher) is None and wrapper.is_file():
        launcher = str(wrapper)
    return shlex.join([launcher, *argv])


def print_version(*, as_json: bool = False) -> None:
    if as_json:
        version = {
            "cli_version": __version__,
            "manifest_schema": MANIFEST_SCHEMA_VERSION,
            "default_image_version": DEFAULT_VERSION,
            "images": image_names(),
            "pipeline_source": pipeline_source(),
        }
        print(json.dumps(version, sort_keys=True))
        return
    print(f"coinjoin-pipeline {__version__}")
    print(f"manifest schema: {MANIFEST_SCHEMA_VERSION}")
    print(f"default image version: {DEFAULT_VERSION}")
    for component, image in image_names().items():
        print(f"{component}: {image}")


def use_line_buffered_output() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(line_buffering=True)


def utility_usage(action: str) -> str:
    if action in ("layout", "resources"):
        return f"usage: cjp {action} --json\n\n{UTILITY_SUMMARIES[action]}. No experiment or network access required."
    if action == "version":
        return (
            f"usage: cjp version [--json]\n\n{UTILITY_SUMMARIES[action].capitalize()}.\n"
            "  --json  include the manifest's pipeline_source in machine-readable output"
        )
    return f"usage: cjp {action} [--runs-root DIR]\n\n{UTILITY_SUMMARIES[action].capitalize()}."


def _utility(argv: list[str]) -> int | None:
    values, remaining = build_parser(HOST_OVERRIDES, add_help=False).parse_known_args(argv)
    supplied = vars(values)
    action = supplied.pop("command", None)
    if action not in UTILITIES:
        return None
    if action not in DELEGATING_UTILITIES and remaining[:1] in (["-h"], ["--help"]):
        print(utility_usage(action))
        return EXIT_OK
    if action in ("layout", "resources"):
        if argv != [action, "--json"]:
            return fail(f"expected cjp {action} --json; see cjp {action} --help")
        if action == "layout":
            from .run_layout import run_layout

            document = run_layout()
        else:
            from .execution.emulation_quota import lab_profiles

            document = lab_profiles()
        print(json.dumps(document, indent=2))
        return EXIT_OK
    if action == "version":
        if remaining and remaining != ["--json"]:
            return fail(f"unexpected arguments for version: {' '.join(remaining)}; see cjp version --help")
        print_version(as_json=bool(remaining))
        return EXIT_OK
    config = PipelineConfiguration.from_paths(supplied)
    root = runs_root(config.launch)
    if action == "verify":
        from . import verify

        return verify.main(remaining, runs_root=root, explicit_runs_root="runs_root" in supplied)
    if action == "watch":
        from . import watch

        return watch.main(remaining, runs_root=root)
    if action == "status":
        from . import status

        return status.main(remaining, runs_root=root)
    if action == "stop":
        from . import stop

        return stop.main(remaining, runs_root=root)
    if action == "download-report":
        from . import download_report

        return download_report.main(remaining, runs_root=root)
    if action == "clean-s3":
        from . import clean_s3

        return clean_s3.main(remaining, runs_root=root)
    if remaining:
        return fail(f"unexpected arguments for {action}: {' '.join(remaining)}; see cjp {action} --help")
    errors = doctor_check(root)
    if errors:
        return fail(*errors)
    print(f"doctor OK: output={root}")
    return EXIT_OK


def print_dry_run_context(context: RunContext) -> None:
    """What a dry run resolved before execution: where the run lives and which images it uses."""
    print(f"[dry-run] run directory: {context.run_dir or '-'}")
    if context.config.experiment.action != "mainnet-sync" and not context.config.launch.resume_run:
        for component, image in context.images.as_dict().items():
            print(f"[dry-run] image {component}: {image}")


def execute(context: RunContext) -> None:
    from .execution import orchestrator

    orchestrator.run_configuration(context)


def preflight_errors(context: RunContext) -> list[str]:
    """Option errors, then, for a real run, missing images and host capabilities."""
    config = context.config
    errors = validate_arguments(config)
    if not config.launch.dry_run:
        errors.extend(doctor_check(config.launch.runs_path, capabilities=required_capabilities(config)))
    return errors


def start_host_manifest(
    context: RunContext, original: list[str], reproduction: str
) -> tuple[Path, dict[str, object]] | None:
    """Record the launch under the command lock held by RunContext.

    The command lock comes first, so a second command on a running run fails before it
    touches the run's record. A new run refuses a run ID that already records a launch.
    """
    config = context.config.experiment
    if context.run_dir is None or config.action not in {"emulate", "full-run"}:
        return None
    target = context.run_dir / RUN_MANIFEST
    if not context.config.launch.resume_run and "host_launcher" in read_host_manifest(target):
        raise ValueError(
            f"run {config.run_id} already records a launch in {target}; start the new run "
            "under a fresh run_id, or continue an S3 full-run with --resume-run"
        )
    effective = context.config.as_mapping()
    manifest = initial_manifest(
        action=config.action,
        requested_version=config.images.version or DEFAULT_VERSION,
        effective_images=context.images.as_dict(),
        image_lock=context.image_lock,
        user_arguments=original,
        configuration=effective,
        environment=environment_snapshot(os.environ),
        user_command=reproduction,
        working_directory=str(Path.cwd()),
    )
    if context.scenario_text is not None:
        manifest["scenario_sha256"] = hashlib.sha256(context.scenario_text.encode("utf-8")).hexdigest()
    if context.experiment_source is not None:
        manifest["experiment_source"] = context.experiment_source
    store_host_manifest(target, manifest)
    return target, manifest


def _execute_experiment(context: RunContext, original: list[str]) -> int:
    """The command lock covers the first and final writes, including the final S3 copy."""
    with context.activate():
        if context.config.launch.resume_run and not context.config.launch.dry_run:
            from .execution.conductor import prepare_resume

            context = prepare_resume(context)
        elif not context.config.launch.dry_run and not context.config.launch.drive:
            from .execution.image_lock import lock_launch

            context = lock_launch(context)
        record = None
        if context.config.launch.dry_run:
            print_dry_run_context(context)
        else:
            record = start_host_manifest(context, original, reproduction_command(original))
        code = EXIT_FAILURE
        try:
            execute(context)
            code = EXIT_OK
        except (ValueError, OSError):
            code = EXIT_USAGE
            raise
        except KeyboardInterrupt:
            code = EXIT_INTERRUPTED
        except SystemExit as error:
            code = error.code if isinstance(error.code, int) else EXIT_USAGE
        finally:
            if record is not None:
                target, manifest = record
                mark_finished(manifest, code, handed_over=context.publication.handed_over)
                store_host_manifest(target, manifest)
                if context.config.launch.drive:
                    record_run_outcome(context.config.experiment, code)
                else:
                    context.publication.republish()
        return code


def main(argv: list[str] | None = None) -> int:
    if os.environ.get("LAB_TRAFFIC_ACTION"):
        from .lab_traffic import observe_lab_commands

        observe_lab_commands()
    use_line_buffered_output()
    original = list(sys.argv[1:] if argv is None else argv)
    if not original or original[0] in {"-h", "--help"}:
        build_parser().print_help()
        return EXIT_OK
    try:
        if original[0] == "plan":
            from .execution.preview import print_plan

            experiment, as_json = load_plan(original[1:])
            print_plan(RunContext.prepare(experiment).config, as_json=as_json)
            return EXIT_OK
        if action_word(original) != "run":
            result = _utility(original)
            if result is not None:
                return result
        context = RunContext.prepare(load_configuration(original))
        errors = preflight_errors(context)
        if errors:
            return fail(*errors)
        print(f"Run configuration: {context.config.experiment.action}")
        return _execute_experiment(context, original)
    except (ValueError, OSError) as error:
        return fail(str(error))
    except (RuntimeError, subprocess.CalledProcessError) as error:
        return fail(str(error), code=EXIT_FAILURE)
    except KeyboardInterrupt:
        return EXIT_INTERRUPTED
    except SystemExit as error:
        return error.code if isinstance(error.code, int) else EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
