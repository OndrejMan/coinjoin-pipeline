"""Resolve one experiment and own its local execution lifetime."""

from __future__ import annotations

import signal
import sys
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field, fields, replace
from pathlib import Path
from zoneinfo import ZoneInfo

from .configuration import (
    ConfigurationError,
    LaunchOptions,
    PipelineConfiguration,
    config_value,
    replace_path,
)
from .execution.emulation_quota import experiment_peak
from .execution.run_manifest import ManifestPublication
from .execution.stages import default_blocksci_workflow
from .images import Images, resolve_images
from .paths import default_runs_root
from .runs import run_id_for
from .storage.s3 import (
    validate_artifact_uri,
    validate_credentials_file,
    validate_s3_endpoint_url,
    validate_s3_profile,
)


def runs_root(launch: LaunchOptions) -> Path:
    """The configured runs root, else the default one, as an absolute path."""
    return Path(launch.runs_root).expanduser().resolve() if launch.runs_root else default_runs_root()


def resolve_configuration(settings: PipelineConfiguration) -> PipelineConfiguration:
    launch = replace(settings.launch, runs_root=str(runs_root(settings.launch)))
    config = settings.experiment
    try:
        ZoneInfo(config.run_timezone)
    except (KeyError, ValueError) as error:
        raise ConfigurationError(f"invalid run timezone: {config.run_timezone}") from error
    provided = set(config.provided)
    for stage in ("analysis", "blocksci", "mappings", "dumplings"):
        path = f"stages.{stage}"
        if config.action not in ("mainnet-sync", "compare-versions") and getattr(config.pbs, stage).configured and path not in provided:
            config = replace_path(config, path, True)
            provided.add(path)
    # Dumplings reads only the emulation upload and takes seconds, so a new S3 full-run with an
    # analyzer scans with it unless the file turns it off. It is not marked as provided: the
    # option rules apply to stages a file asks for.
    if (
        config.action == "full-run"
        and (config.stages.analysis or config.stages.blocksci)
        and "stages.dumplings" not in provided
    ):
        config = replace_path(config, "stages.dumplings", True)
    if config.engine == "joinmarket" and "coinjoin_type" not in provided:
        config = replace(config, coinjoin_type="joinmarket")
    # A resume continues an existing run, so it never invents one.
    if config.action in {"full-run", "emulate"} and not launch.resume_run:
        config = replace(config, run_id=run_id_for(config))
        provided.add("run_id")
    config = replace(config, _provided=frozenset(provided))
    for path, validator in (
        ("artifacts.uri", validate_artifact_uri),
        ("artifacts.endpoint_url", validate_s3_endpoint_url),
        ("artifacts.credentials_file", validate_credentials_file),
        ("artifacts.profile", validate_s3_profile),
        ("blocksci.index_backup_uri", validate_artifact_uri),
        ("blocksci.index_state_uri", validate_artifact_uri),
    ):
        value = config_value(config, path)
        if value is not None:
            config = replace_path(config, path, validator(value))
    blocksci = config.blocksci
    if config.stages.blocksci and "blocksci.workflow" not in provided:
        blocksci = replace(blocksci, workflow=default_blocksci_workflow(config.action, blocksci.operation))
    if blocksci.script:
        blocksci = replace(blocksci, script=str(Path(blocksci.script).expanduser().resolve()))
    if blocksci.notebook:
        blocksci = replace(blocksci, notebook=str(Path(blocksci.notebook).expanduser().resolve()))
    config = replace(config, blocksci=blocksci)
    if not launch.resume_run and config.scenario and Path(config.scenario).expanduser().is_file():
        config = replace(config, scenario=str(Path(config.scenario).expanduser().resolve()))
    resolved = PipelineConfiguration(config, launch)
    resolved.validate()
    if config.kubernetes.resources and config.scenario and not launch.resume_run:
        # Check the resolved tier before staging anything. A Lab preview can
        # precede the scenario upload, so the conductor checks the file again.
        try:
            experiment_peak(config, preview=True)
        except ValueError as error:
            raise ConfigurationError(f"kubernetes.resources: {error}") from error
    return resolved


def resolve_run_images(settings: PipelineConfiguration) -> tuple[PipelineConfiguration, Images]:
    """Resolve every image reference: the component images, the uploader and the report image."""
    config = settings.experiment
    images = resolve_images(
        config.images.version,
        {item.name: getattr(config.images, item.name) for item in fields(Images)},
        local=config.images.local_build,
        registry=config.images.registry,
    )
    config = replace(
        config,
        images=replace(
            config.images,
            emulator=images.emulator,
            coinjoin_analysis=images.coinjoin_analysis,
            blocksci=images.blocksci,
            mappings=images.mappings,
            sake=images.sake,
        ),
    )
    from .images import resolve_unified_report_image, resolve_uploader_image

    config = replace(
        config,
        images=replace(
            config.images,
            uploader=resolve_uploader_image(config),
            unified_report=resolve_unified_report_image(config),
        ),
    )
    return PipelineConfiguration(config, settings.launch), images


def selected_run_dir(config: PipelineConfiguration) -> Path | None:
    """The directory of the run ID in the runs root."""
    run_id = config.experiment.run_id
    return config.launch.runs_path / run_id if run_id else None


@dataclass(frozen=True)
class RunContext:
    config: PipelineConfiguration
    images: Images
    run_dir: Path | None
    publication: ManifestPublication = field(default_factory=ManifestPublication)
    experiment_source: dict[str, object] | None = None
    image_lock: dict[str, dict[str, str]] = field(default_factory=dict)
    scenario_text: str | None = None

    @classmethod
    def prepare(cls, config: PipelineConfiguration) -> RunContext:
        config, images = resolve_run_images(resolve_configuration(config))
        return cls(config, images, selected_run_dir(config))

    @contextmanager
    def activate(self):
        """Run without writing bytecode into the exporters this checkout stages; restore the
        signal handlers and release the locks afterwards."""
        from .execution.locks import acquire_lock, command_lock_path, pbs_submit_lock_path
        from .execution.termination import install_termination_handlers

        previous_bytecode = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            install_termination_handlers()
            with ExitStack() as locks:
                config, launch = self.config.experiment, self.config.launch
                if not launch.dry_run:
                    locks.enter_context(acquire_lock(command_lock_path(config, launch.runs_path)))
                    if config.action == "full-run" and launch.drive and config.run_id:
                        locks.enter_context(acquire_lock(pbs_submit_lock_path(launch.runs_path, config.run_id)))
                yield
        finally:
            sys.dont_write_bytecode = previous_bytecode
            for sig, handler in handlers.items():
                signal.signal(sig, handler)
