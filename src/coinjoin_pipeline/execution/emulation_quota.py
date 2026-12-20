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
from pathlib import Path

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
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.paths import scenarios_dir

Usage = Counter[str]
MIB = 1024**2
MODEL = json.loads(Path(__file__).with_name("emulator_resources.json").read_text(encoding="utf-8"))
if MODEL["schema_version"] != 2:
    raise ValueError("Unsupported emulator resource model version")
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


def _engine_pod(role: str, *, client_count: int | None = None) -> Usage:
    """Without a wallet count, export the default profile alongside its small-run override."""
    profile = MODEL["containers"][role]
    cpu, memory = profile["cpu"], profile["memory_mib"]
    multiplier = MODEL["kubernetes_limit_multiplier"]
    cpu_limit = profile.get("cpu_limit", cpu * multiplier)
    small = profile.get("small_run")
    if small and client_count is not None and client_count <= small["max_clients"]:
        cpu_limit = small["cpu_limit"]
    return Usage(
        {
            "requests.cpu": quantity("requests.cpu", str(cpu)),
            "limits.cpu": quantity("limits.cpu", str(cpu_limit)),
            "requests.memory": memory * MIB,
            "limits.memory": quantity("limits.memory", f"{memory * multiplier}Mi"),
            "pods": 1,
            "services": 1,
            "services.nodeports": profile["node_ports"],
        }
    )


def _job_pod() -> Usage:
    peak = _container({"requests": CONTROLLER_RESOURCE_REQUESTS, "limits": CONTROLLER_RESOURCE_LIMITS})
    peak += _container({"requests": UPLOADER_RESOURCE_REQUESTS, "limits": UPLOADER_RESOURCE_LIMITS})
    peak["pods"] = 1
    return peak


def lab_profiles() -> dict[str, object]:
    """CPU in cores, memory in bytes and object counts, including the Job with no Service."""
    profiles = {"Job": _job_pod(), **{role: _engine_pod(role) for role in MODEL["containers"]}}
    return {
        "schema_version": 2,
        "small_runs": {
            role: {
                "max_clients": small["max_clients"],
                "limits.cpu": _engine_pod(role, client_count=small["max_clients"])["limits.cpu"] / 1000,
            }
            for role, profile in MODEL["containers"].items()
            if (small := profile.get("small_run"))
        },
        "pods": {
            role: {key: cost[key] / 1000 if key.endswith(".cpu") else cost[key] for key in PLANNED_QUOTA_RESOURCES}
            for role, cost in profiles.items()
        },
    }


def scenario_peak(engine: str, scenario: dict) -> Usage:
    """All wallets can hold resources at once, even those scheduled to start later."""
    peak = _job_pod() + _engine_pod("btc-node")
    wallets = scenario["wallets"]
    if engine == "joinmarket":
        peak += _engine_pod("irc-server") + _engine_pod("joinmarket-obwatch") + _engine_pod("joinmarket-distributor")
        for _ in wallets:
            peak += _engine_pod("joinmarket-client")
        return peak
    default = scenario["default_version"]
    clients = [wallet.get("version") or default for wallet in wallets]
    versions = {default, scenario.get("distributor_version") or default, *clients}
    if versions != {"latest"}:
        peak += _engine_pod("wasabi-backend")
    if any(v == "latest" or tuple(map(int, v.split("."))) >= (2, 6, 0) for v in versions):
        peak += _engine_pod("wasabi-coordinator", client_count=len(wallets))
    peak += _engine_pod("wasabi-client-distributor")
    for version in clients:
        legacy = version != "latest" and tuple(map(int, version.split("."))) < (2, 0, 4)
        peak += _engine_pod("wasabi-client-legacy" if legacy else "wasabi-client")
    return peak


def experiment_peak(experiment: Experiment, *, preview: bool = False) -> Usage:
    """The launcher may reserve more, never less than the bundled scenario needs."""
    plan = plan_usage(json.loads(experiment.kubernetes.planned_quota or "{}"))
    # The Lab previews drafts before their scenario file exists on the frontend.
    if preview and all(plan[key] for key in PLANNED_QUOTA_RESOURCES):
        return plan
    source = scenario_source_path(required(experiment.scenario, "scenario"), scenarios_dir())
    if preview and not source.is_file():
        return plan
    try:
        return plan | scenario_peak(experiment.engine, json.loads(source.read_text(encoding="utf-8")))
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
    *, services: list[dict] | None = None,
) -> Decision:
    observed, pending = _committed(pods, jobs, services or [])
    shared = not owner or any((item["metadata"].get("labels") or {}).get(OWNER_LABEL) != owner for item in pods + jobs)
    margin = {
        "requests.cpu": 2000 if shared else 250,
        "limits.cpu": 3000 if shared else 250,
        "requests.memory": 512 * MIB,
        "limits.memory": 512 * MIB,
    }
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
            fits = fits and free >= need[key]
            details.append(
                f"{key} need={need[key]} free={free} hard={limit} used={used} pending={pending[key]} margin={buffer}"
            )
    return Decision(fits, "; ".join(details))


if __name__ == "__main__":
    print(json.dumps(lab_profiles(), indent=2))
