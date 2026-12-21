"""Sparse, numeric resource overrides for emulator roles in one experiment."""

import json
from collections import Counter
from decimal import Decimal
from pathlib import Path

MODEL = json.loads(Path(__file__).with_name("emulator_resources.json").read_text(encoding="utf-8"))
if MODEL["schema_version"] != 3:
    raise ValueError("Unsupported emulator resource model version")

PodOverrides = dict[str, dict[str, int | float]]
_FIELDS = {
    "cpu_request": "requests.cpu",
    "cpu_limit": "limits.cpu",
    "memory_request_mib": "requests.memory",
    "memory_limit_mib": "limits.memory",
}
# The Lab represents quota in integer millicores and bytes using JS numbers.
_MAX_SAFE = 2**53 - 1


def parse_overrides(data: object) -> PodOverrides:
    if not isinstance(data, dict):
        raise ValueError("expected a mapping of emulator pod roles")
    for role, settings in data.items():
        if role not in MODEL["containers"]:
            raise ValueError(f"unknown pod role {role!r}")
        if not isinstance(settings, dict) or not settings:
            raise ValueError(f"{role} requires at least one resource setting")
        for field, value in settings.items():
            if field not in _FIELDS:
                raise ValueError(f"unknown resource {role}.{field}")
            if field.startswith("cpu_"):
                if (
                    isinstance(value, bool) or not isinstance(value, (int, float))
                    or not 0 < value <= _MAX_SAFE // 1000 or Decimal(str(value)) * 1000 % 1
                ):
                    raise ValueError(f"{role}.{field} requires positive CPU cores in steps of 0.001")
            elif isinstance(value, bool) or not isinstance(value, int) or not 0 < value <= _MAX_SAFE // 2**20:
                raise ValueError(f"{role}.{field} requires positive integer MiB")
        for request, limit in (("cpu_request", "cpu_limit"), ("memory_request_mib", "memory_limit_mib")):
            if request in settings and limit in settings and settings[request] > settings[limit]:
                raise ValueError(f"{role}.{request} exceeds {limit}")
    return data


def apply_overrides(role: str, cost: Counter[str], overrides: PodOverrides) -> None:
    """Work on one resolved pod, before multiplying by the number of wallets."""
    for key, value in overrides.get(role, {}).items():
        unit = 1000 if key.startswith("cpu_") else 2**20
        cost[_FIELDS[key]] = int(Decimal(str(value)) * unit)
    for name in ("cpu", "memory"):
        if cost[f"requests.{name}"] > cost[f"limits.{name}"]:
            raise ValueError(f"kubernetes.resources.{role}: {name} request exceeds limit")
