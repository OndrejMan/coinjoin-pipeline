"""Which settings a compare-versions run accepts, and what a configured version names.

``version_comparison.py`` renders and submits its jobs.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING

from exporters.verify_chain import is_block_hash
from exporters.version_comparison import CATEGORIES

from coinjoin_pipeline.execution.pbs.validation import kept_between_jobs
from coinjoin_pipeline.images import DEFAULT_REGISTRY, REPOSITORIES, TAG_RE, image_names, is_singularity_reference, validate_image

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import PipelineConfiguration

#: The analyzers with comparable versions, in the order their jobs are submitted.
COMPONENTS = ("coinjoin_analysis", "blocksci", "dumplings")
#: Dumplings is configured by its own section, so images.REPOSITORIES does not name its image.
COMPONENT_REPOSITORIES = {**REPOSITORIES, "dumplings": "dumplings"}
#: A Dumplings version over mainnet: the copy at dumplings_uri, which no job has to scan again.
PUBLISHED = "published"
GITHUB_SCHEME = "github:"
GITHUB_SOURCE_RE = re.compile(r"github:([A-Za-z0-9-]+/[A-Za-z0-9._-]+)@([A-Za-z0-9][A-Za-z0-9._/-]*)")

# Settings compare-versions reads; a trailing dot admits the whole section.
SETTINGS = frozenset(
    {
        "action",
        "run_id",
        "runs_root",
        "dry_run",
        "detach",
        "run_timezone",
        "engine",
        "coinjoin_type",
        "min_input_count",
        "dumplings_uri",
        "dumplings.core_image",
    }
)
# What only a mainnet comparison reads.
MAINNET_SETTINGS = frozenset(
    {
        "blocksci.index_dir",
        "blocksci.index_in_scratch",
        "blocksci.index_backup_uri",
        "blocksci.bitcoin_blocks_uri",
        "blocksci.network",
        "blocksci.max_block",
        "blocksci.expected_block_hash",
        "blocksci.storage_report_uri",
        "versions.index_root",
        "versions.core_backup_uri",
    }
)
SECTIONS = ("versions.", "artifacts.", "images.", "joinmarket.", "pbs.")
PBS_GROUPS = ("analysis", "blocksci", "dumplings", "unified_report", "blocksci_parse", "chain_scan")


@dataclass(frozen=True)
class Version:
    """One configured version: its image, and the GitHub source that replaces the one inside."""

    name: str
    image: str | None
    repository: str | None = None
    ref: str | None = None


def parse_version(component: str, name: str, registry: str | None = None) -> Version:
    """``main`` (a tag), an image reference, or ``github:OWNER/REPOSITORY@REF`` for coinjoin-analysis."""
    if component == "dumplings" and name == PUBLISHED:
        return Version(name, None)
    if name.startswith(GITHUB_SCHEME):
        match = GITHUB_SOURCE_RE.fullmatch(name)
        if match is None:
            raise ValueError(f"invalid source {name!r}; expected github:OWNER/REPOSITORY@REF")
        if component != "coinjoin_analysis":
            # BlockSci and Dumplings are compiled, so their source alone changes nothing.
            raise ValueError(f"{name!r}: only coinjoin_analysis runs from a source; build an image for {component}")
        return Version(name, None, *match.groups())
    if is_singularity_reference(name):
        return Version(name, name)
    if TAG_RE.fullmatch(name):
        prefix = image_names(registry)["blocksci"].rsplit("/", 1)[0]
        return Version(name, f"{prefix}/{COMPONENT_REPOSITORIES[component]}:{name}")
    validate_image(name)
    return Version(name, name)


def configuration_errors(config: PipelineConfiguration) -> list[str]:
    """Every rule a compare-versions configuration breaks."""
    errors = _unused_settings(config)
    for key, value in (
        ("run_id", config.run_id),
        ("artifacts.uri", config.artifacts.uri),
        ("artifacts.endpoint_url", config.artifacts.endpoint_url),
        ("artifacts.credentials_file", config.artifacts.credentials_file),
        ("artifacts.profile", config.artifacts.profile),
    ):
        if not value:
            errors.append(f"compare-versions requires {key}")
    return errors + _source_errors(config) + _version_errors(config)


def _unused_settings(config: PipelineConfiguration) -> list[str]:
    errors = []
    for path in sorted(config.provided):
        parts = path.split(".")
        used = path in SETTINGS or path.startswith(SECTIONS) or path in MAINNET_SETTINGS
        if parts[0] == "pbs" and len(parts) == 3:
            # Every job takes the multijob its index is on.
            used = parts[1] in PBS_GROUPS and parts[2] != "multijob"
        if path in MAINNET_SETTINGS and config.versions.source_run_id:
            errors.append(f"{path} is read only over mainnet (dumplings_uri)")
            continue
        if not used:
            errors.append(f"{path} is not used by compare-versions")
    return errors


def _source_errors(config: PipelineConfiguration) -> list[str]:
    """One stored emulation, or mainnet, where each analyzer reads its own form of the chain."""
    versions = config.versions
    if bool(versions.source_run_id) == bool(config.dumplings_uri):
        return ["compare-versions requires one source: versions.source_run_id or dumplings_uri"]
    errors = []
    if versions.source_run_id and versions.source_run_id == config.run_id:
        errors.append("versions.source_run_id must differ from run_id, which holds the comparison")
    if config.dumplings_uri:
        errors += _mainnet_errors(config)
    elif PUBLISHED in versions.dumplings:
        errors.append(f"versions.dumplings: {PUBLISHED} is the mainnet copy at dumplings_uri; an emulation has none")
    if config.engine == "joinmarket" and config.coinjoin_type != "joinmarket":
        errors.append("engine joinmarket requires coinjoin_type joinmarket")
    return errors


def _mainnet_errors(config: PipelineConfiguration) -> list[str]:
    """The chain each compared analyzer reads: the persistent index, or Core's checkpoint and the archived blocks."""
    versions, blocksci = config.versions, config.blocksci
    errors: list[str] = []

    def require(reason: str, *keys: tuple[str, object]) -> None:
        errors.extend(f"{reason} requires {key}" for key, value in keys if value is None)

    if versions.blocksci:
        require("versions.blocksci over mainnet", ("blocksci.index_dir", blocksci.index_dir))
    if blocksci.expected_block_hash is not None:
        if not versions.blocksci:
            errors.append("blocksci.expected_block_hash requires versions.blocksci")
        if blocksci.max_block is None:
            errors.append("blocksci.expected_block_hash requires blocksci.max_block")
        if not is_block_hash(blocksci.expected_block_hash):
            errors.append("blocksci.expected_block_hash must be 64 lowercase hexadecimal characters")
    if versions.dumplings:
        require(
            "versions.dumplings over mainnet",
            ("versions.core_backup_uri", versions.core_backup_uri),
            ("blocksci.bitcoin_blocks_uri", blocksci.bitcoin_blocks_uri),
        )
    if versions.index_root:
        require(
            "versions.index_root",
            ("blocksci.bitcoin_blocks_uri", blocksci.bitcoin_blocks_uri),
            ("blocksci.network", blocksci.network),
            ("blocksci.max_block", blocksci.max_block),
        )
        if blocksci.network == "bitcoin":
            require("versions.index_root", ("blocksci.expected_block_hash", blocksci.expected_block_hash))
        if not versions.blocksci:
            errors.append("versions.index_root requires versions.blocksci")
    elif blocksci.storage_report_uri:
        errors.append("blocksci.storage_report_uri requires versions.index_root")
    for key, path in (("blocksci.index_dir", blocksci.index_dir), ("versions.index_root", versions.index_root)):
        if path is not None and not kept_between_jobs(path):
            errors.append(f"{key} must be under /scratch/multijob-<location>/ or /storage/, without '..'")
    if blocksci.index_in_scratch and not blocksci.index_backup_uri:
        errors.append("blocksci.index_in_scratch requires blocksci.index_backup_uri")
    return errors


def _version_errors(config: PipelineConfiguration) -> list[str]:
    errors = []
    for component in COMPONENTS:
        names = getattr(config.versions, component)
        if len(names) == 1:
            errors.append(f"versions.{component} requires at least two versions")
        if len(set(names)) != len(names):
            errors.append(f"versions.{component} names one version twice")
        for name in names:
            try:
                version = parse_version(component, name, config.images.registry)
            except ValueError as error:
                errors.append(f"versions.{component}: {error}")
                continue
            if component == "dumplings" and config.dumplings_uri and config.blocksci.network != "bitcoin_regtest":
                image = (version.image or "").removeprefix("docker://")
                repository, _, tag = image.partition(":")
                if repository == f"{DEFAULT_REGISTRY}/dumplings" and re.fullmatch(r"upstream(?:-[0-9a-f]{7,40})?", tag):
                    errors.append("Dumplings upstream requires txindex on mainnet; use it only over an emulation")
    if not any(getattr(config.versions, component) for component in COMPONENTS):
        errors.append(f"compare-versions requires versions of {', '.join(COMPONENTS[:-1])} or {COMPONENTS[-1]}")
    unknown = sorted(set(config.versions.expected) - set(CATEGORIES))
    if unknown:
        errors.append(f"versions.expected takes {', '.join(CATEGORIES)}, not {', '.join(unknown)}")
    return errors
