"""Recheck Kubernetes capacity before submitting a full-run emulation Job."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration, required
from coinjoin_pipeline.execution import emulation_quota as quota
from coinjoin_pipeline.execution.kubernetes import (
    EMULATION_JOB_START_TIMEOUT_SECONDS,
    RUN_RESOURCES_GONE_TIMEOUT_SECONDS,
    kubectl,
    resolve_kubeconfig,
)
from coinjoin_pipeline.execution.markers import RunFailedError, RunSetupError, S3_POLL_INTERVAL_SECONDS, is_setup_error
from coinjoin_pipeline.execution.scenarios import scenario_source_path
from coinjoin_pipeline.paths import scenarios_dir

# A single, namespaced compare-and-swap point. It is not owned by an individual Job.
# The resourceVersion changes on both claim and release, invalidating stale snapshots.
GATE = "coinjoin-emulation-admission-v1"
GATE_LABEL = "coinjoin.io/emulation-admission"
CLAIM_SECONDS = 300
MAX_QUOTA_RECHECKS = 10


@dataclass
class QuotaBudget:
    """Share one limit across capacity probes, refused submissions and rejected engine pods."""

    rechecks: int = 0

    def check_time(self, experiment: Experiment, delay: int = 0) -> None:
        deadline = os.environ.get("COINJOIN_CONDUCTOR_DEADLINE")
        if not deadline:
            return
        remaining = int(deadline) - int(time.time())
        reserve = EMULATION_JOB_START_TIMEOUT_SECONDS + experiment.emulation_timeout + RUN_RESOURCES_GONE_TIMEOUT_SECONDS
        if remaining <= reserve + delay:
            raise RunFailedError(
                f"[quota] run={experiment.run_id} stopping quota rechecks with {remaining}s of PBS walltime left, "
                f"need {reserve}s for Job startup, emulation and cleanup plus {delay}s for the next wait"
            )

    def wait(self, experiment: Experiment, attempt: int, reason: str) -> None:
        label = f"[quota] namespace={experiment.kubernetes.namespace} run={experiment.run_id} attempt={attempt}"
        if self.rechecks >= MAX_QUOTA_RECHECKS:
            raise RunFailedError(f"{label} exhausted {self.rechecks} quota rechecks: {reason}")
        self.check_time(experiment, S3_POLL_INTERVAL_SECONDS)
        self.rechecks += 1
        print(
            f"{label} waiting {S3_POLL_INTERVAL_SECONDS}s for quota recheck {self.rechecks}/{MAX_QUOTA_RECHECKS}: {reason}",
            flush=True,
        )
        time.sleep(S3_POLL_INTERVAL_SECONDS)


class _Wait(RuntimeError):
    """A temporary shortage, a competing submitter or an incomplete observation."""


def _peak(experiment: Experiment) -> quota.Usage:
    plan = quota.plan_usage(json.loads(experiment.kubernetes.planned_quota or "{}"))
    if not all(plan[key] for key in quota.PLANNED_QUOTA_RESOURCES):
        source = scenario_source_path(required(experiment.scenario, "scenario"), scenarios_dir())
        try:
            plan |= quota.scenario_peak(experiment.engine, json.loads(source.read_text(encoding="utf-8")))
        except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
            raise RunSetupError(f"Cannot determine the emulation peak from {source}: {error}") from error
    return plan


class _Namespace:
    def __init__(self, path: Path, namespace: str):
        self.path = path
        self.name = namespace

    def request(self, *args: str, body: dict | None = None) -> dict:
        try:
            result = kubectl(
                self.path,
                *args,
                "-o",
                "json",
                "--request-timeout=20s",
                namespace=self.name,
                input_text=json.dumps(body) if body is not None else None,
            )
        except FileNotFoundError as error:
            raise RunSetupError("kubectl is required to check Kubernetes quota") from error
        if result.returncode:
            message = (result.stderr or "kubectl failed").strip()
            if is_setup_error(RuntimeError(message)) or (
                "forbidden" in message.lower() and "exceeded quota" not in message.lower()
            ):
                raise RunSetupError(f"Cannot check Kubernetes quota: {message}")
            raise _Wait(message)
        if not result.stdout.strip() and "--ignore-not-found" in args:
            return {}
        value = json.loads(result.stdout)
        if not isinstance(value, dict):
            raise _Wait(f"Invalid response for {args[1]}")
        return value

    def items(self, resource: str) -> list[dict]:
        data = self.request("get", resource)
        if not isinstance(data.get("items"), list) or data.get("metadata", {}).get("continue"):
            raise _Wait(f"Incomplete list of {resource}")
        return data["items"]

    def revision(self) -> str | None:
        gate = self.request("get", "configmap", GATE, "--ignore-not-found")
        if not gate:
            return None
        if (gate["metadata"].get("labels") or {}).get(GATE_LABEL) != "v1":
            raise RunSetupError(f"ConfigMap {GATE} belongs to another application")
        data = gate.get("data") or {}
        if int(data.get("until", "0")) > time.time():
            raise _Wait(f"another conductor is submitting a Job in {self.name}")
        return gate["metadata"]["resourceVersion"]

    def exchange(self, revision: str | None, until: int) -> str:
        data = {"until": str(until)}
        if revision is None:
            gate = self.request(
                "create",
                "-f",
                "-",
                body={
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {"name": GATE, "namespace": self.name, "labels": {GATE_LABEL: "v1"}},
                    "data": data,
                },
            )
        else:
            patch = {"metadata": {"resourceVersion": revision}, "data": data}
            gate = self.request("patch", "configmap", GATE, "--type=merge", "-p", json.dumps(patch))
        return gate["metadata"]["resourceVersion"]

    def release(self, revision: str) -> None:
        # A stale submitter cannot clear a newer claim. Once applied, the Job itself
        # advertises its full plan even while its controller is starting the wallets.
        try:
            self.exchange(revision, 0)
        except (RuntimeError, ValueError, KeyError, TypeError, OSError) as error:
            print(f"[quota] Could not release admission claim in {self.name}, it expires: {error}", flush=True)


@contextmanager
def admission(settings: PipelineConfiguration, attempt: int, budget: QuotaBudget) -> Iterator[PipelineConfiguration]:
    """Hold only the short submission window, never a pod or Secret while waiting.

    Every probe precedes the attempt counter and the Job's own timeouts. Read the
    revision before Jobs and pods. A competing claim (including one already released)
    makes the create or conditional patch fail, so the next pass reads fresh state.
    """
    experiment = settings.experiment
    cluster = experiment.kubernetes
    namespace = _Namespace(resolve_kubeconfig(cluster.kubeconfig), cluster.namespace)
    label = f"[quota] namespace={namespace.name} run={experiment.run_id} attempt={attempt}"
    need = None
    claim = None
    while True:
        try:
            quotas = namespace.items("resourcequotas")
            if not quotas:
                print(f"{label} no ResourceQuota, submitting", flush=True)
                break
            if need is None:
                need = _peak(experiment)
                plan = replace(cluster, planned_quota=quota.annotation(need))
                settings = replace(settings, experiment=replace(experiment, kubernetes=plan))
            revision = namespace.revision()
            jobs = namespace.items("jobs.batch")
            pods = namespace.items("pods")
            services = namespace.items("services") if quota.has_service_quota(quotas) else []
            decision = quota.decide(quotas, pods, jobs, need, cluster.owner, services=services)
            if not decision.fits:
                raise _Wait(decision.detail)
            claim = namespace.exchange(revision, int(time.time()) + CLAIM_SECONDS)
            print(f"{label} admitted (CPU in m, memory in bytes): {decision.detail}", flush=True)
            break
        except (_Wait, OSError, KeyError, ValueError, TypeError) as error:
            budget.wait(experiment, attempt, f"{error} (CPU in m, memory in bytes)")
    try:
        if budget.rechecks:
            budget.check_time(experiment)
        yield settings
    finally:
        if claim is not None:
            namespace.release(claim)
