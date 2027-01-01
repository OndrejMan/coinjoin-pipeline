"""Peak and available emulation resources, in millicores, bytes and object counts.

The emulator owns the engine profiles. This module adds the pipeline Job, computes
the whole scenario and exports the same per-pod costs for the Lab's offline UI.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING
from typing import TypedDict

from coinjoin_pipeline.configuration import Experiment, required
from coinjoin_pipeline.execution.kubernetes import (
    CONTROLLER_RESOURCE_LIMITS,
    CONTROLLER_RESOURCE_REQUESTS,
    OWNER_LABEL,
    RUN_ID_LABEL,
    UPLOADER_RESOURCE_LIMITS,
    UPLOADER_RESOURCE_REQUESTS,
)
from coinjoin_pipeline.execution.markers import RunSetupError
from coinjoin_pipeline.execution.planned_quota import PLANNED_QUOTA_ANNOTATION, PLANNED_QUOTA_RESOURCES, SERVICE_RESOURCES
from coinjoin_pipeline.execution.pod_overrides import MODEL, PodOverrides, apply_overrides, parse_overrides
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.paths import scenarios_dir

Usage = Counter[str]
MIB = 1024**2
_PERSONAL_MARGIN = Usage({"requests.cpu": 250, "limits.cpu": 250, "requests.memory": 512 * MIB, "limits.memory": 512 * MIB})
_SHARED_MARGIN = Usage({**_PERSONAL_MARGIN, "requests.cpu": 2000, "limits.cpu": 3000})
_ALIASES = {"cpu": "requests.cpu", "memory": "requests.memory", "count/services": "services"}
_FACTORS = {unit: Decimal(1000) ** i for i, unit in enumerate(("", "k", "M", "G", "T", "P", "E"))}
_FACTORS.update({unit: Decimal(1024) ** i for i, unit in enumerate(("Ki", "Mi", "Gi", "Ti", "Pi", "Ei"), 1)})
_FACTORS.update({"m": Decimal("1e-3"), "u": Decimal("1e-6"), "n": Decimal("1e-9")})


def quantity(key: str, value: str) -> int:
    """Round up each individual request as the Kubernetes quota evaluator does."""
    match = re.fullmatch(r"(\d+(?:\.\d*)?|\.\d+)([eE][+-]?\d+|[a-zA-Z]*)", str(value))
    if not match:
        raise ValueError(f"invalid {key} quantity {value!r}")
    number, suffix = match.groups()
    if suffix in _FACTORS:
        amount = Decimal(number) * _FACTORS[suffix]
    elif suffix.startswith(("e", "E")) and suffix[1:].lstrip("+-").isdigit():
        amount = Decimal(number + suffix)
    else:
        raise ValueError(f"unknown unit for {key}: {suffix}")
    if key.endswith(".cpu"):
        amount *= 1000
    return int(amount.to_integral_value(rounding=ROUND_CEILING))


def _include_services(peak: Usage) -> Usage:
    # The Lab counts the controller Job pod. Only engine pods get a Service,
    # each with one NodePort except Bitcoin Core, which exposes two.
    engine_pods = peak["pods"] - 1
    if engine_pods > 0:
        peak["services"] = max(peak["services"], engine_pods)
        peak["services.nodeports"] = max(peak["services.nodeports"], engine_pods + 1)
    return peak


def plan_usage(plan: dict) -> Usage:
    peak = Usage({key: quantity(key, plan[key]) for key in PLANNED_QUOTA_RESOURCES if key in plan})
    return _include_services(peak)


def annotation(usage: Usage) -> str:
    values = {k: str(Decimal(v) / 1000) if k.endswith(".cpu") else str(v) for k, v in usage.items()}
    return json.dumps(values, sort_keys=True, separators=(",", ":"))


def _container(resources: dict) -> Usage:
    return Usage(
        {
            f"{kind}.{key}": quantity(f"{kind}.{key}", value)
            for kind in ("requests", "limits")
            for key, value in (resources.get(kind) or {}).items()
            if key in ("cpu", "memory")
        }
    )


def _pod(spec: dict) -> Usage:
    # Restartable init containers keep running alongside subsequent containers.
    peak, running = Usage(), Usage()
    for init in spec.get("initContainers", []):
        need = _container(init.get("resources", {}))
        peak |= running + need
        if init.get("restartPolicy") == "Always":
            running += need
    for container in spec["containers"]:
        running += _container(container.get("resources", {}))
    peak |= running
    peak += _container({"requests": spec.get("overhead")})
    peak["pods"] = 1
    return peak


def _engine_pod(
    role: str, *, client_count: int | None = None, tier: str = "small_run", small_memory: bool = False
) -> Usage:
    """Round the quantities exported by the emulator just like a live Kubernetes pod."""
    profile = MODEL["containers"][role]
    small = profile.get(tier)
    use_small = small and client_count is not None and client_count <= small["max_clients"]
    cost = _container(small if use_small else profile)
    if small and small_memory and not use_small:
        for kind in ("requests", "limits"):
            cost[f"{kind}.memory"] = quantity(f"{kind}.memory", small[kind]["memory"])
    cost.update({"pods": 1, "services": 1, "services.nodeports": profile["node_ports"]})
    return cost


def _job_pod() -> Usage:
    peak = _container({"requests": CONTROLLER_RESOURCE_REQUESTS, "limits": CONTROLLER_RESOURCE_LIMITS})
    peak += _container({"requests": UPLOADER_RESOURCE_REQUESTS, "limits": UPLOADER_RESOURCE_LIMITS})
    peak["pods"] = 1
    return peak


class _Layout(TypedDict):
    base: list[str]
    client: str


class _WasabiLayout(_Layout):
    since: str


def _wasabi_layout(rule: dict) -> _WasabiLayout:
    base = ["Job", "btc-node"]
    if rule["backend"]:
        base.append("wasabi-backend")
    if rule["coordinator"]:
        base.append("wasabi-coordinator")
    return {"since": rule["since"], "base": [*base, "wasabi-client-distributor"], "client": rule["client"]}


_WASABI = [_wasabi_layout(rule) for rule in MODEL["wasabi_versions"]]
_JOINMARKET: _Layout = {
    "base": ["Job", "btc-node", "irc-server", "joinmarket-obwatch", "joinmarket-distributor"],
    "client": "joinmarket-client",
}


def _layout(version: str) -> _WasabiLayout:
    """The named latest release comes first, then descending numeric version floors."""
    if version == _WASABI[0]["since"]:
        return _WASABI[0]
    number = tuple(map(int, version.split(".")))
    for layout in _WASABI[1:]:
        if number >= tuple(map(int, layout["since"].split("."))):
            return layout
    raise ValueError(f"Unknown Wasabi version {version!r}")


def wasabi_images(scenario: dict) -> set[str]:
    """The manager uses one service layout for all clients, including the distributor."""
    default = scenario["default_version"]
    versions = {default, scenario.get("distributor_version") or default}
    versions.update(wallet.get("version") or default for wallet in scenario["wallets"])
    layouts = [_layout(v) for v in versions]
    images = {f"wasabi-client:{v}" for v in versions}
    if any("wasabi-backend" not in layout["base"] for layout in layouts):
        if len(versions) != 1:
            raise ValueError("Wasabi latest cannot share a scenario with older clients")
        images.add("wasabi-coordinator:latest")
    elif any("wasabi-coordinator" in layout["base"] for layout in layouts):
        images.update(("wasabi-backend:2.6.0", "wasabi-coordinator:2.6.0"))
    else:
        images.add("wasabi-backend:2.0.4")
    return images


def _lab_usage(cost: Usage) -> dict[str, float]:
    return {key: cost[key] / 1000 if key.endswith(".cpu") else cost[key] for key in PLANNED_QUOTA_RESOURCES}


def _small_profiles(tier: str) -> dict[str, dict]:
    return {
        role: {
            "max_clients": small["max_clients"],
            "usage": _lab_usage(_engine_pod(role, client_count=small["max_clients"], tier=tier)),
        }
        for role, profile in MODEL["containers"].items()
        if (small := profile.get(tier))
    }


def lab_profiles() -> dict[str, object]:
    """The offline Lab consumes pod costs, scenario layouts and admission margins together."""
    return {
        "schema_version": 3,
        "wasabi_26_memory_max_clients": MODEL["wasabi_26_memory_max_clients"],
        "layouts": {"wasabi": _WASABI, "joinmarket": _JOINMARKET},
        "margins": {"personal": _lab_usage(_PERSONAL_MARGIN), "shared": _lab_usage(_SHARED_MARGIN)},
        "small_runs": _small_profiles("small_run"),
        "integrated_small_runs": _small_profiles("integrated_small_run"),
        "pods": {
            "Job": _lab_usage(_job_pod()),
            **{role: _lab_usage(_engine_pod(role)) for role in MODEL["containers"]},
        },
    }


def scenario_peak(engine: str, scenario: dict, resources: PodOverrides | None = None) -> Usage:
    """Count every wallet, including delayed starts, and each required service only once."""
    wallets = scenario["wallets"]
    if engine == "joinmarket":
        base = _JOINMARKET["base"]
        clients = [_JOINMARKET["client"]] * len(wallets)
    else:
        default = scenario["default_version"]
        versions = [wallet.get("version") or default for wallet in wallets]
        layouts = {v: _layout(v) for v in {default, scenario.get("distributor_version") or default, *versions}}
        base = sorted({role for layout in layouts.values() for role in layout["base"]})
        clients = [layouts[v]["client"] for v in versions]
    tier = "small_run" if "wasabi-coordinator" in base else "integrated_small_run"
    small_memory = (
        "wasabi-coordinator" in base
        and "wasabi-backend" in base
        and len(wallets) <= MODEL["wasabi_26_memory_max_clients"]
    )
    overrides = parse_overrides(resources) if resources else {}
    roles = Counter([*base, *clients])
    inactive = overrides.keys() - roles.keys()
    if inactive:
        raise ValueError(f"kubernetes.resources: inactive pod roles: {', '.join(sorted(inactive))}")
    peak = Usage()
    for role, count in roles.items():
        cost = _job_pod() if role == "Job" else _engine_pod(
            role, client_count=len(wallets), tier=tier, small_memory=small_memory
        )
        if role in overrides:
            apply_overrides(role, cost, overrides)
        peak.update({key: amount * count for key, amount in cost.items()})
    return peak


def experiment_peak(experiment: Experiment, *, preview: bool = False) -> Usage:
    """The launcher may reserve more, never less than the bundled scenario needs."""
    plan = plan_usage(json.loads(experiment.kubernetes.planned_quota or "{}"))
    # The Lab previews drafts before their scenario file exists on the frontend.
    if preview and not experiment.kubernetes.resources and all(plan[key] for key in PLANNED_QUOTA_RESOURCES):
        return plan
    source = scenario_source_path(required(experiment.scenario, "scenario"), scenarios_dir())
    if preview and not source.is_file():
        return plan
    try:
        return plan | scenario_peak(
            experiment.engine, json.loads(source.read_text(encoding="utf-8")), experiment.kubernetes.resources
        )
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
        raise ValueError(f"Cannot determine the emulation peak from {source}: {error}") from error


def _finished(job: dict) -> bool:
    return any(
        condition.get("type") in ("Complete", "Failed") and condition.get("status") == "True"
        for condition in job.get("status", {}).get("conditions", [])
    )


def has_service_quota(quotas: list[dict]) -> bool:
    """Only request a Service listing in namespaces that limit Services or their ports."""
    for quota in quotas:
        hard = quota.get("spec", {}).get("hard") or (quota.get("status") or {}).get("hard", {})
        if any(_ALIASES.get(key, key) in SERVICE_RESOURCES for key in hard):
            return True
    return False


def _service(spec: dict) -> Usage:
    ports = spec.get("ports") or []
    if spec.get("type") == "NodePort" or (
        spec.get("type") == "LoadBalancer" and spec.get("allocateLoadBalancerNodePorts", True)
    ):
        count = len(ports)
    else:
        count = sum(1 for port in ports if port.get("nodePort"))
    return Usage({"services": 1, "services.nodeports": count})


def _committed(pods: list[dict], jobs: list[dict], services: list[dict]) -> tuple[Usage, Usage]:
    """Match the live part of each Job's reservation by run and owner."""
    observed, pending = Usage(), Usage()
    actual: dict[tuple[str, str], Usage] = {}
    plans: dict[tuple[str, str], Usage] = {}

    def account(item: dict, usage: Usage) -> None:
        labels = item["metadata"].get("labels") or {}
        observed.update(usage)
        if RUN_ID_LABEL in labels:
            key = (labels[RUN_ID_LABEL], labels.get(OWNER_LABEL, ""))
            actual.setdefault(key, Usage()).update(usage)

    for pod in pods:
        if pod.get("status", {}).get("phase") not in ("Failed", "Succeeded"):
            account(pod, _pod(pod["spec"]))
    for service in services:
        account(service, _service(service["spec"]))
    for job in jobs:
        meta = job["metadata"]
        labels = meta.get("labels") or {}
        plan = (meta.get("annotations") or {}).get(PLANNED_QUOTA_ANNOTATION)
        if not plan or RUN_ID_LABEL not in labels or _finished(job):
            continue
        key = (labels[RUN_ID_LABEL], labels.get(OWNER_LABEL, ""))
        plans[key] = plans.get(key, Usage()) | plan_usage(json.loads(plan))
    for key, plan in plans.items():
        pending += plan - actual.get(key, Usage())
    return observed, pending


@dataclass(frozen=True)
class Decision:
    fits: bool
    detail: str


def decide(
    quotas: list[dict], pods: list[dict], jobs: list[dict], need: Usage, owner: str | None,
    *, services: list[dict] | None = None, shares: dict[str, int] | None = None,
) -> Decision:
    observed, pending = _committed(pods, jobs, services or [])
    committed = Usage()
    if shares:
        if not owner:
            raise RunSetupError("Personal quota limits require an owner")

        def mine(items: list[dict]) -> list[dict]:
            return [item for item in items if (item["metadata"].get("labels") or {}).get(OWNER_LABEL) == owner]

        active, reserved = _committed(mine(pods), mine(jobs), mine(services or []))
        committed = active + reserved
    shared = not owner or any((item["metadata"].get("labels") or {}).get(OWNER_LABEL) != owner for item in pods + jobs)
    margin = _SHARED_MARGIN if shared else _PERSONAL_MARGIN
    fits = True
    details = []
    for quota in quotas:
        status = quota.get("status") or {}
        hard = quota.get("spec", {}).get("hard") or status["hard"]
        for raw, value in hard.items():
            key = _ALIASES.get(raw, raw)
            if key not in PLANNED_QUOTA_RESOURCES:
                continue
            limit = quantity(key, value)
            if limit != quantity(key, status["hard"][raw]):
                raise ValueError(f"ResourceQuota has not reconciled {raw}")
            if need[key] > limit:
                raise RunSetupError(f"Even an empty namespace cannot fit {key}: need {need[key]}, hard {limit}")
            used = max(observed[key], quantity(key, status["used"][raw]))
            buffer = min(margin.get(key, 0), limit - need[key])
            free = limit - used - pending[key] - buffer
            if shares and key in shares:
                cap = limit * shares[key] // 100
                if need[key] > cap:
                    raise RunSetupError(f"Personal limit for {key} is {shares[key]}% ({cap}), need {need[key]}")
                free = min(free, cap - committed[key])
                details.append(f"{owner} {key} personal={cap} committed={committed[key]}")
            fits = fits and free >= need[key]
            details.append(
                f"{key} need={need[key]} free={free} hard={limit} used={used} pending={pending[key]} margin={buffer}"
            )
    return Decision(fits, "; ".join(details))


if __name__ == "__main__":
    print(json.dumps(lab_profiles(), indent=2))
