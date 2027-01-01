"""Recheck Kubernetes capacity before submitting a full-run emulation Job."""

from __future__ import annotations

import json
import os
import random
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

from coinjoin_pipeline.execution.planned_quota import personal_limits
from coinjoin_pipeline.configuration import Experiment, PipelineConfiguration
from coinjoin_pipeline.execution import emulation_quota as quota
from coinjoin_pipeline.execution.kubernetes import (
    EMULATION_JOB_START_TIMEOUT_SECONDS,
    RUN_RESOURCES_GONE_TIMEOUT_SECONDS,
    kubectl,
    resolve_kubeconfig,
)
from coinjoin_pipeline.execution.markers import RunFailedError, RunSetupError, is_setup_error
from coinjoin_pipeline.node.polling import poll_delay, poll_spread

# A single, namespaced compare-and-swap point. It is not owned by an individual Job.
# The resourceVersion changes on both claim and release, invalidating stale snapshots.
GATE = "coinjoin-emulation-admission-v1"
GATE_LABEL = "coinjoin.io/emulation-admission"
CLAIM_SECONDS = 300
CONFLICT_DELAYS = (1, 2, 4, 8, 16)
MAX_QUOTA_RECHECKS = 10
QUOTA_RECHECK_SECONDS = 5 * 60
MAX_QUOTA_WAIT_SECONDS = MAX_QUOTA_RECHECKS * (QUOTA_RECHECK_SECONDS + poll_spread(QUOTA_RECHECK_SECONDS))


class _Contention(RuntimeError):
    """Another conductor holds the claim or changed its revision during our probe."""

    def __init__(self, reason: str, *, held_for: float = 0):
        super().__init__(reason)
        self.held_for = held_for


@dataclass
class QuotaBudget:
    """Bound quota waits and ConfigMap contention independently within one drive."""

    rechecks: int = 0
    conflicts: int = 0
    held_seconds: float = 0

    def check_time(self, experiment: Experiment, delay: float = 0) -> None:
        deadline = os.environ.get("COINJOIN_CONDUCTOR_DEADLINE")
        if not deadline:
            return
        remaining = int(deadline) - time.time()
        reserve = EMULATION_JOB_START_TIMEOUT_SECONDS + experiment.emulation_timeout + RUN_RESOURCES_GONE_TIMEOUT_SECONDS
        if remaining <= reserve + delay:
            raise RunFailedError(
                f"[quota] run={experiment.run_id} stopping quota rechecks with {remaining:.1f}s of PBS walltime left, "
                f"need {reserve}s for Job startup, emulation and cleanup plus {delay}s for the next wait"
            )

    def wait(self, experiment: Experiment, attempt: int, reason: str) -> None:
        label = f"[quota] namespace={experiment.kubernetes.namespace} run={experiment.run_id} attempt={attempt}"
        if self.rechecks >= MAX_QUOTA_RECHECKS:
            raise RunFailedError(f"{label} exhausted {self.rechecks} quota rechecks: {reason}")
        delay = poll_delay(QUOTA_RECHECK_SECONDS)
        self.check_time(experiment, delay)
        self.rechecks += 1
        print(
            f"{label} waiting {delay}s for quota recheck {self.rechecks}/{MAX_QUOTA_RECHECKS}: {reason}",
            flush=True,
        )
        time.sleep(delay)

    def wait_for_claim(self, experiment: Experiment, attempt: int, error: _Contention) -> None:
        label = f"[quota] namespace={experiment.kubernetes.namespace} run={experiment.run_id} attempt={attempt}"
        if error.held_for:
            # A crashed conductor can hold the claim for a full lease. Bound even successive holders.
            if self.held_seconds >= CLAIM_SECONDS:
                raise RunFailedError(f"{label} waited {CLAIM_SECONDS}s for the ConfigMap claim: {error}")
            delay = min(error.held_for, CLAIM_SECONDS - self.held_seconds, poll_delay(10))
            self.check_time(experiment, delay)
            self.held_seconds += delay
            reason = "claim release"
        else:
            if self.conflicts >= len(CONFLICT_DELAYS):
                raise RunFailedError(f"{label} exhausted {self.conflicts} ConfigMap conflict retries: {error}")
            delay = round(CONFLICT_DELAYS[self.conflicts] * random.uniform(0.9, 1.1), 3)
            self.check_time(experiment, delay)
            self.conflicts += 1
            reason = f"ConfigMap conflict retry {self.conflicts}/{len(CONFLICT_DELAYS)}"
        print(f"{label} waiting {delay:.3f}s for {reason}: {error}", flush=True)
        time.sleep(delay)


class _Wait(RuntimeError):
    """A temporary shortage or an incomplete observation."""


def _peak(experiment: Experiment) -> quota.Usage:
    try:
        return quota.experiment_peak(experiment)
    except ValueError as error:
        raise RunSetupError(str(error)) from error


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
            # Only writes to the admission ConfigMap use this short retry path.
            if args[0] in ("create", "patch") and re.search(r"\b(?:AlreadyExists|Conflict)\b", message):
                raise _Contention(message)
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
        held_for = int(data.get("until", "0")) - time.time()
        if held_for > 0:
            raise _Contention(f"another conductor is submitting a Job in {self.name}", held_for=held_for)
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
            decision = quota.decide(
                quotas, pods, jobs, need, cluster.owner, services=services, shares=personal_limits(cluster.personal_limits)
            )
            if not decision.fits:
                raise _Wait(decision.detail)
            claim = namespace.exchange(revision, int(time.time()) + CLAIM_SECONDS)
            print(f"{label} admitted (CPU in m, memory in bytes): {decision.detail}", flush=True)
            break
        except _Contention as error:
            budget.wait_for_claim(experiment, attempt, error)
        except (_Wait, OSError, KeyError, ValueError, TypeError) as error:
            budget.wait(experiment, attempt, f"{error} (CPU in m, memory in bytes)")
    try:
        if budget.rechecks or budget.conflicts or budget.held_seconds:
            budget.check_time(experiment)
        yield settings
    finally:
        if claim is not None:
            namespace.release(claim)
