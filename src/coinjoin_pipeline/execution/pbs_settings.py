"""Pure PBS resource and Singularity image-reference resolution helpers."""

from __future__ import annotations

from dataclasses import fields
from typing import TYPE_CHECKING

from coinjoin_pipeline.configuration import required
from coinjoin_pipeline.execution.pbs.defaults import (
    DEFAULT_RESOURCES,
    PBS_QUEUE_MARGIN_SECONDS,
    PBSResources,
)
from coinjoin_pipeline.execution.pbs.validation import walltime_to_seconds
from coinjoin_pipeline.images import with_singularity_scheme

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import PipelineConfiguration


def pbs_image(args: PipelineConfiguration, component: str) -> str:
    """The Singularity reference of one analyzer image (``images.<component>``), which RunContext resolves."""
    return with_singularity_scheme(required(getattr(args.images, component), f"images.{component}"))


def stage_pbs_resources(
    args: PipelineConfiguration, group: str, *, default: PBSResources | None = None
) -> PBSResources:
    """Resolve one resource group: stage override, then the shared ``pbs.*`` value, then the default.

    ``default`` replaces the group's ``DEFAULT_RESOURCES`` entry for jobs with their own budget.
    """
    sources = (getattr(args.pbs, group), args.pbs, default or DEFAULT_RESOURCES[group])

    def pick(name: str) -> object:
        return next(value for source in sources if (value := getattr(source, name)) is not None)

    return PBSResources(**{item.name: pick(item.name) for item in fields(PBSResources)})  # type: ignore[arg-type]


def pbs_wait_timeout(walltime: str) -> int:
    """Return the stage walltime plus the established one-hour queue margin."""
    return walltime_to_seconds(walltime) + PBS_QUEUE_MARGIN_SECONDS
