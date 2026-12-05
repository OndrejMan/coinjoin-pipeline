"""Run naming and host-manifest placement."""

from __future__ import annotations

import json
import re
import unicodedata
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from .configuration import PipelineConfiguration
from .manifest import HANDED_OVER, atomic_write
from .run_ids import RUN_ID_MAX_LENGTH


def slugify_run_component(value: str, *, max_length: int) -> str:
    """Return a lowercase ASCII run-ID component with alphanumeric edges."""
    ascii_value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii").lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_value).strip("-")
    slug = slug[:max_length].rstrip("-")
    return slug or "scenario"


def scenario_file(value: str | None) -> Path | None:
    """The scenario file execution will read (a path or a name in the catalogue), else None."""
    from .execution.scenarios import scenario_source_path
    from .paths import scenarios_dir

    if not value:
        return None
    named = scenario_source_path(value, scenarios_dir())
    return named if named.is_file() else None


def run_id_for(config: PipelineConfiguration) -> str:
    if config.run_id:
        return config.run_id
    candidate = scenario_file(config.scenario)
    if candidate is None:
        candidate = Path(config.scenario or "scenario").expanduser()
    try:
        data = json.loads(candidate.read_text(encoding="utf-8"))
        scenario_name = str(data.get("name") or candidate.stem)
    except (OSError, json.JSONDecodeError):
        scenario_name = candidate.stem
    # Seconds, so two launches of one scenario within a minute get different IDs.
    timestamp = datetime.now(ZoneInfo(config.run_timezone)).strftime("%Y-%m-%d_%H-%M-%S")
    slug = slugify_run_component(
        scenario_name,
        max_length=RUN_ID_MAX_LENGTH - len(timestamp) - 1,
    )
    return f"{timestamp}_{slug}"


def read_host_manifest(target: Path) -> dict[str, object]:
    """The run's manifest, empty when it is missing or unreadable."""
    try:
        existing = json.loads(target.read_text(encoding="utf-8")) if target.is_file() else {}
    except (OSError, json.JSONDecodeError):
        existing = {}
    return existing if isinstance(existing, dict) else {}


def store_host_manifest(target: Path, manifest: dict[str, object]) -> None:
    """Record one invocation in the run's manifest without losing the earlier ones.

    ``host_launcher`` is the latest invocation over the run. A new invocation moves the
    previous record to ``earlier_host_launchers`` (oldest first); an invocation updates
    its own record, found by ``launch_id``, wherever it is by then.
    """
    existing = read_host_manifest(target)
    existing.setdefault("schema_version", 1)
    existing.setdefault(
        "mode",
        "external" if manifest.get("action") == "external-analyze" else "emulator",
    )
    existing.setdefault("run_id", target.parent.name)
    launch_id = manifest.get("launch_id")
    recorded = existing.get("earlier_host_launchers")
    earlier = list(recorded) if isinstance(recorded, list) else []
    position = next(
        (index for index, item in enumerate(earlier) if isinstance(item, dict) and item.get("launch_id") == launch_id),
        None,
    )
    if position is not None:
        # A later invocation took the run over in between; it stays the latest.
        earlier[position] = manifest
    else:
        current = existing.get("host_launcher")
        if isinstance(current, dict) and current.get("launch_id") != launch_id:
            earlier.append(current)
        existing["host_launcher"] = manifest
    if earlier:
        existing["earlier_host_launchers"] = earlier
    atomic_write(target, existing)


def adopt_recorded_launches(target: Path, recorded: dict[str, object]) -> None:
    """Put the launches another copy of the manifest records before the ones this copy holds.

    A run continued from another frontend starts from an empty run directory, so its
    manifest knows only the continuing launch. The launches of the copy in S3 that it
    lacks, told apart by ``launch_id``, become its earliest ones. A launch this copy
    handed to a conductor job is taken from the other copy too, because only that one
    holds what the job recorded.
    """
    existing = read_host_manifest(target)
    held = existing.get("earlier_host_launchers")
    earlier = list(held) if isinstance(held, list) else []
    known = {item.get("launch_id") for item in (*earlier, existing.get("host_launcher")) if isinstance(item, dict)}
    listed = recorded.get("earlier_host_launchers")
    theirs = [
        item
        for item in (*(listed if isinstance(listed, list) else []), recorded.get("host_launcher"))
        if isinstance(item, dict)
    ]
    by_id = {item.get("launch_id"): item for item in theirs}
    merged = [
        by_id.get(item.get("launch_id"), item) if isinstance(item, dict) and item.get("status") == HANDED_OVER else item
        for item in earlier
    ]
    adopted = [item for item in theirs if item.get("launch_id") not in known]
    if adopted or merged != earlier:
        existing["earlier_host_launchers"] = [*adopted, *merged]
        atomic_write(target, existing)
