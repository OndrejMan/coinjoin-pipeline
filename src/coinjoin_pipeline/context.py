"""Resolve one experiment and own its local execution lifetime."""

from __future__ import annotations

import signal
import sys
from contextlib import contextmanager
from dataclasses import dataclass, fields, replace
from pathlib import Path
from zoneinfo import ZoneInfo

from .configuration import (
    ConfigurationError,
    PipelineConfiguration,
    config_value,
    replace_path,
)
from .images import Images, resolve_images
from .paths import default_runs_root
from .runs import run_id_for
from .storage.s3 import (
    validate_artifact_uri,
    validate_credentials_file,
    validate_s3_endpoint_url,
    validate_s3_profile,
)


def runs_root(config: PipelineConfiguration) -> Path:
    """The configured runs root, else the default one, as an absolute path."""
    return Path(config.runs_root).expanduser().resolve() if config.runs_root else default_runs_root()


def resolve_configuration(config: PipelineConfiguration) -> PipelineConfiguration:
    try:
        ZoneInfo(config.run_timezone)
    except (KeyError, ValueError) as error:
        raise ConfigurationError(f"invalid run timezone: {config.run_timezone}") from error
    config = replace(config, runs_root=str(runs_root(config)))
    provided = set(config.provided)
    for stage in ("analysis", "blocksci", "mappings", "dumplings"):
        path = f"stages.{stage}"
        if config.action != "mainnet-sync" and getattr(config.pbs, stage).configured and path not in provided:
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
    if config.action in {"full-run", "emulate"} and not config.resume_run:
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
    if config.blocksci.script:
        config = replace_path(
            config,
            "blocksci.script",
            str(Path(config.blocksci.script).expanduser().resolve()),
        )
    if config.scenario and Path(config.scenario).expanduser().is_file():
        config = replace(config, scenario=str(Path(config.scenario).expanduser().resolve()))
    config.validate()
    return config


def resolve_run_images(config: PipelineConfiguration) -> tuple[PipelineConfiguration, Images]:
    """Pin every image reference: component images, their PBS overrides and the S3 job images."""
    images = resolve_images(
        config.images.version,
        {item.name: getattr(config.images, item.name) for item in fields(Images)},
        local=config.images.local_build,
        registry=config.images.registry,
    )
    pbs = config.pbs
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
        pbs=replace(
            pbs,
            blocksci_image=pbs.blocksci_image or pbs.image or images.blocksci,
            coinjoin_analysis_image=pbs.coinjoin_analysis_image or pbs.image or images.coinjoin_analysis,
            mappings_enumerator_image=pbs.mappings_enumerator_image or pbs.image or images.mappings,
            sake_image=pbs.sake_image or pbs.image or images.sake,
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
    return config, images


def selected_run_dir(config: PipelineConfiguration) -> Path | None:
    """The directory of the run ID in the runs root."""
    return config.runs_path / config.run_id if config.run_id else None


@dataclass(frozen=True)
class RunContext:
    config: PipelineConfiguration
    images: Images
    run_dir: Path | None

    @classmethod
    def prepare(cls, config: PipelineConfiguration) -> RunContext:
        config, images = resolve_run_images(resolve_configuration(config))
        return cls(config, images, selected_run_dir(config))

    @contextmanager
    def activate(self):
        """Run without writing bytecode into the exporters this checkout stages; restore the
        signal handlers and release the locks afterwards."""
        from .execution.locks import close_locks

        previous_bytecode = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            yield
        finally:
            close_locks()
            sys.dont_write_bytecode = previous_bytecode
            for sig, handler in handlers.items():
                signal.signal(sig, handler)
