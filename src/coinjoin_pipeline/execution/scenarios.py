"""Where a scenario named in an experiment lives on this host."""

from __future__ import annotations

from pathlib import Path



def scenario_source_path(value: str, scenarios_dir: Path) -> Path:
    """Resolve an explicit host file or a name inside the catalogue."""
    candidate = Path(value).expanduser()
    if candidate.is_file():
        return candidate.resolve()
    if candidate.is_absolute():
        return candidate
    parts = candidate.parts
    named = scenarios_dir.joinpath(*(parts[1:] if parts and parts[0] == "scenarios" else parts))
    if named.suffix != ".json":
        named = named.with_suffix(".json")
    return named.resolve()
