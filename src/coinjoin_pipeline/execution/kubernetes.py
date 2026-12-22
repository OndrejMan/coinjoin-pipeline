"""Kubernetes for the emulation: kubectl access, the auth preflight and the S3 emulation Job.

The S3 emulation Job's resources, probe, diagnostics and cleanup live here, next to the
kubectl helpers.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shlex
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

from coinjoin_pipeline.configuration import required
from coinjoin_pipeline.execution.planned_quota import PLANNED_QUOTA_ANNOTATION, planned_quota_annotation
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_TERMINAL, PROBE_UNKNOWN
from coinjoin_pipeline.images import resolve_uploader_image
from coinjoin_pipeline.paths import EXECUTION_ROOT, REQUIRED_EXPORTERS

if TYPE_CHECKING:
    from coinjoin_pipeline.configuration import Experiment

CONTROLLER_RESOURCE_REQUESTS = {"cpu": "250m", "memory": "512Mi"}
CONTROLLER_RESOURCE_LIMITS = {"cpu": "1", "memory": "1Gi"}
UPLOADER_RESOURCE_REQUESTS = {"cpu": "100m", "memory": "128Mi"}
UPLOADER_RESOURCE_LIMITS = {"cpu": "500m", "memory": "512Mi"}
EMULATION_JOB_TTL_SECONDS_AFTER_FINISHED = 3600
EMULATION_JOB_START_TIMEOUT_SECONDS = 1800
EMULATION_JOB_DEADLINE_GRACE_SECONDS = 60
# How long a retried emulation waits for the failed attempt's objects to be collected.
RUN_RESOURCES_GONE_TIMEOUT_SECONDS = 900
RUN_RESOURCES_POLL_SECONDS = 5
# Every S3 emulation Job carries both labels; the emulator labels its own pods with the run ID.
EMULATION_APP_LABEL = "coinjoin-s3"
RUN_ID_LABEL = "coinjoin.run-id"
# Who launched the run (kubernetes.owner); in a shared namespace it tells two people's runs apart.
OWNER_LABEL = "coinjoin.owner"
EMULATION_JOB_OWNED_RESOURCE_TYPES = (
    "serviceaccount",
    "configmap",
    "role.rbac.authorization.k8s.io",
    "rolebinding.rbac.authorization.k8s.io",
)
CONTROLLER_FATAL_SUMMARY_MARKERS = (
    "Kubernetes CPU quota exhausted",
    "Terminating exception:",
    "is unreachable at",
)


class SubmissionQuotaError(RuntimeError):
    """Kubernetes explicitly refused creation before the emulation Job existed."""


def resolve_kubeconfig(value: str | None) -> Path:
    """The kubeconfig option, else the first file of $KUBECONFIG, else ~/.kube/config, as kubectl reads them."""
    if not value:
        value = next((path for path in os.environ.get("KUBECONFIG", "").split(os.pathsep) if path), None)
    return Path(value).expanduser().resolve() if value else Path.home() / ".kube" / "config"


def kubectl_command(kubeconfig: Path, *arguments: str, namespace: str | None = None) -> list[str]:
    """The kubectl command line against one kubeconfig, for callers that stream its output."""
    command = ["kubectl", "--kubeconfig", str(kubeconfig)]
    if namespace is not None:
        command += ["--namespace", namespace]
    return [*command, *arguments]


def kubectl(
    kubeconfig: Path, *arguments: str, namespace: str | None = None, input_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    """Run kubectl against one kubeconfig; FileNotFoundError when kubectl is missing."""
    return subprocess.run(
        kubectl_command(kubeconfig, *arguments, namespace=namespace),
        input=input_text,
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _output(result: subprocess.CompletedProcess[str]) -> str:
    return (result.stderr or result.stdout or "").strip()


def _preflight(kubeconfig: Path, *arguments: str, namespace: str | None = None) -> str:
    """Run one preflight command; a failure is a usage error, like a refused option."""
    try:
        completed = kubectl(kubeconfig, *arguments, namespace=namespace)
    except FileNotFoundError as error:
        raise ValueError("kubectl is required for the Kubernetes auth preflight") from error
    stdout, stderr = (completed.stdout or "").strip(), (completed.stderr or "").strip()
    if completed.returncode != 0:
        details = "".join(f"\n{text}" for text in (stdout, stderr) if text)
        raise ValueError(f"Kubernetes preflight command failed: {shlex.join(completed.args)}{details}")
    if stderr:
        print(f"[kubectl] {stderr}", file=sys.stderr)
    return stdout


def _require_permissions(kubeconfig: Path, checks: tuple[tuple[str, str], ...], namespace: str | None) -> None:
    for verb, resource in checks:
        output = _preflight(kubeconfig, "auth", "can-i", verb, resource, namespace=namespace)
        answer = next((line for line in reversed(output.splitlines()) if line.strip()), "")
        if answer.strip().lower() != "yes":
            raise ValueError(f"Kubernetes permission denied: can-i {verb} {resource} returned {output!r}")


def kubernetes_auth_preflight(
    kubeconfig_path: Path,
    namespace: str,
    secret_name: str | None,
    *,
    full_run: bool = False,
) -> None:
    """Validate permissions and prerequisites for the S3-compatible emulation Job.

    With ``secret_name`` the Secret must already exist; without it the frontend creates a
    temporary one per run, so it needs the right to create, own and delete Secrets.
    The namespace must exist: the pipeline never creates or deletes one.
    """
    print(f"[kubernetes] S3-compatible auth preflight using kubeconfig: {kubeconfig_path}")
    _preflight(kubeconfig_path, "get", "--raw=/version")
    owned = (
        "serviceaccounts",
        "configmaps",
        "roles.rbac.authorization.k8s.io",
        "rolebindings.rbac.authorization.k8s.io",
    )
    _require_permissions(
        kubeconfig_path,
        (
            ("create", "jobs.batch"),
            *(("create", resource) for resource in owned),
            *(("patch", resource) for resource in owned),
            *(("delete", resource) for resource in owned),
            ("get", "jobs.batch"),
            ("delete", "jobs.batch"),
            ("list", "jobs.batch"),
            ("list", "pods"),
            *((("list", "resourcequotas"), ("get", "configmaps"), ("patch", "pods")) if full_run else ()),
            *(
                (("create", "secrets"), ("list", "secrets"), ("patch", "secrets"), ("delete", "secrets"))
                if secret_name is None
                else ()
            ),
        ),
        namespace,
    )
    _preflight(kubeconfig_path, "get", "namespace", namespace)
    if secret_name is not None:
        # A missing Secret would leave the Job pod in CreateContainerConfigError
        # until the emulation timeout, so check it up front.
        _preflight(kubeconfig_path, "get", "secret", secret_name, namespace=namespace)
    print(f"[kubernetes] S3-compatible auth preflight OK for namespace={namespace}")


def require_unused_run_id(kubeconfig_path: Path, namespace: str, run_id: str, *, secrets: bool) -> None:
    """Refuse a run ID that already labels a Job, pod or (temporary) Secret in the namespace.

    The Kubernetes counterpart of the empty-run-prefix check in S3: a second run under the
    same ID would share its Job, Secret and emulator pods with the first one, and both the
    cleanup and the Lab's overview select by this label. It runs before anything is created.
    """
    found = _preflight(kubeconfig_path, *_run_id_objects_query(run_id, secrets=secrets), namespace=namespace)
    taken = [line.strip() for line in found.splitlines() if line.strip()]
    if taken:
        raise ValueError(
            f"run ID {run_id} is already in use in namespace {namespace} ({', '.join(taken)}); choose another run ID"
        )


def _run_id_objects_query(run_id: str, *, secrets: bool, services: bool = False) -> tuple[str, ...]:
    """``kubectl get`` arguments naming the objects of these kinds that carry the run ID."""
    kinds = "jobs.batch,pods" + (",services" if services else "") + (",secrets" if secrets else "")
    return ("get", kinds, "--selector", f"{RUN_ID_LABEL}={run_id}", "-o", "name")


def wait_until_run_id_unused(
    kubeconfig_path: Path,
    namespace: str,
    run_id: str,
    *,
    secrets: bool,
    timeout_seconds: float = RUN_RESOURCES_GONE_TIMEOUT_SECONDS,
    poll_seconds: float = RUN_RESOURCES_POLL_SECONDS,
) -> None:
    """Wait until no object in the namespace carries the run ID, as ``require_unused_run_id`` demands.

    A deleted Job takes its pods and the emulator's pods and services with it only as the
    garbage collector gets to them. Services count here too: the next attempt creates the
    emulator's services under the same names. A refused listing ends the wait at once; any
    other kubectl error is inconclusive and the wait goes on until the deadline.
    """
    query = _run_id_objects_query(run_id, secrets=secrets, services=True)
    deadline = time.monotonic() + timeout_seconds
    delay = poll_seconds
    while True:
        try:
            result = kubectl(kubeconfig_path, *query, namespace=namespace)
        except FileNotFoundError as error:
            raise RuntimeError("kubectl is required to wait for the failed emulation's objects") from error
        left = [line.strip() for line in (result.stdout or "").splitlines() if line.strip()]
        if result.returncode == 0 and not left:
            return
        if result.returncode and "forbidden" in _output(result).lower():
            raise RuntimeError(f"cannot list the objects of run {run_id} in namespace {namespace}: {_output(result)}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            details = ", ".join(left) if result.returncode == 0 else _output(result)
            raise RuntimeError(
                f"objects of run {run_id} are still in namespace {namespace} after {timeout_seconds:g} s: {details}"
            )
        time.sleep(min(delay, remaining))
        delay = min(delay * 2, 60)


def run_labels(run_id: str, owner: str | None = None) -> dict[str, str]:
    """The labels of every object of one S3 emulation run, its owner's included when known."""
    labels = {"app.kubernetes.io/name": EMULATION_APP_LABEL, RUN_ID_LABEL: run_id}
    if owner:
        labels[OWNER_LABEL] = owner
    return labels


def run_selector(run_id: str, owner: str | None = None) -> str:
    """A selector for exactly the objects ``run_labels`` marks: another owner's never match.

    Without an owner it requires the label to be absent, so a run launched without
    ``kubernetes.owner`` never selects an owner's objects that carry the same run ID.
    """
    terms = [f"{key}={value}" for key, value in run_labels(run_id, owner).items()]
    return ",".join(terms if owner else [*terms, f"!{OWNER_LABEL}"])


def emulation_job_name(run_id: str) -> str:
    """Derive a DNS-safe Job name that stays unique per run id.

    Lowercasing, separator folding, and truncation are all lossy, so distinct run
    ids (``test_1``/``test.1``/``Test-1``) would otherwise share a Job object and
    watch each other's status. The suffix restores uniqueness.
    """
    digest = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:8]
    slug = f"coinjoin-s3-{run_id}".lower().replace("_", "-").replace(".", "-")
    slug = slug[: 63 - len(digest) - 1].rstrip("-")
    return f"{slug}-{digest}"


# A pod that cannot start its containers keeps the Job "active" forever, so the
# Job conditions alone never end the wait. The in-pod watchdog covers the
# controller, but it cannot cover the image it runs in itself: an unpullable
# uploader image would otherwise block the frontend until emulation_timeout.
UNSTARTABLE_WAITING_REASONS = frozenset(
    {
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "CreateContainerConfigError",
    }
)


def unstartable_pod_reason(pod: dict) -> str | None:
    """Return the fatal waiting reason of any container in ``pod``, if present."""
    status = pod.get("status") or {}
    for key in ("initContainerStatuses", "containerStatuses"):
        for container in status.get(key) or []:
            reason = ((container.get("state") or {}).get("waiting") or {}).get("reason")
            if reason in UNSTARTABLE_WAITING_REASONS:
                return f"{container.get('name')}: {reason}"
    return None


def _get_json(kubeconfig: Path, namespace: str, *arguments: str) -> tuple[dict | None, str]:
    """``kubectl get ... -o json`` parsed, or None and kubectl's error when it is inconclusive."""
    try:
        result = kubectl(kubeconfig, "get", *arguments, "-o", "json", namespace=namespace)
    except FileNotFoundError:
        return None, ""
    if result.returncode != 0:
        return None, result.stderr or ""
    try:
        return json.loads(result.stdout), ""
    except json.JSONDecodeError:
        return None, ""


def _pod_state(pods: list[dict], job_name: str) -> str:
    if not pods:
        return PROBE_QUEUED
    for pod in pods:
        reason = unstartable_pod_reason(pod)
        if reason:
            print(f"[kubernetes] Job {job_name} cannot start its containers ({reason})", file=sys.stderr)
            return PROBE_TERMINAL
    for pod in pods:
        status = pod.get("status") or {}
        if status.get("phase") == "Running":
            return PROBE_RUNNING
        for key in ("initContainerStatuses", "containerStatuses"):
            for container in status.get(key) or []:
                if (container.get("state") or {}).get("running") is not None:
                    return PROBE_RUNNING
    return PROBE_QUEUED


def kubernetes_job_probe(kubeconfig_path: Path, namespace: str, job_name: str) -> Callable[[], str]:
    """Build a kubectl-backed liveness probe for ``wait_for_s3_marker``.

    kubectl errors are inconclusive so polling continues on ``PROBE_UNKNOWN``.
    """
    job_seen = False

    def probe() -> str:
        nonlocal job_seen
        job, error = _get_json(kubeconfig_path, namespace, "job", job_name)
        if job is None:
            # Deleted after we saw it running means it terminated without markers.
            gone = "notfound" in error.lower().replace(" ", "")
            return PROBE_TERMINAL if gone and job_seen else PROBE_UNKNOWN
        job_seen = True
        for condition in (job.get("status") or {}).get("conditions") or []:
            if condition.get("type") in {"Complete", "Failed"} and condition.get("status") == "True":
                return PROBE_TERMINAL
        pods, _ = _get_json(kubeconfig_path, namespace, "pods", "--selector", f"job-name={job_name}")
        return PROBE_UNKNOWN if pods is None else _pod_state(pods.get("items") or [], job_name)

    return probe


def collect_emulation_diagnostics(kubeconfig_path: Path, namespace: str, job_name: str) -> str:
    """Best-effort kubectl evidence for a failed or vanished emulation Job."""
    sections: list[str] = []
    for description, command in (
        ("job description", ("describe", "job", job_name)),
        ("controller logs", ("logs", f"job/{job_name}", "-c", "controller", "--tail=-1")),
        ("uploader logs", ("logs", f"job/{job_name}", "-c", "uploader", "--tail=100")),
    ):
        try:
            result = kubectl(kubeconfig_path, *command, namespace=namespace)
        except FileNotFoundError:
            return "kubectl unavailable; no Kubernetes diagnostics collected"
        output = (result.stdout or "").strip() or (result.stderr or "").strip() or "(no output)"
        if description == "controller logs":
            fatal_lines = [
                line
                for line in output.splitlines()
                if any(marker in line for marker in CONTROLLER_FATAL_SUMMARY_MARKERS)
            ]
            if fatal_lines:
                sections.append(f"--- controller failure summary ---\n{fatal_lines[-1]}")
        sections.append(f"--- {description} ---\n{output}")
    return "\n".join(sections)


def _delete(kubeconfig_path: Path, namespace: str, resource_type: str, name: str) -> bool:
    """Best-effort deletion; returns False only when kubectl itself is missing."""
    try:
        result = kubectl(
            kubeconfig_path, "delete", resource_type, name, "--ignore-not-found", "--wait=false", namespace=namespace
        )
    except FileNotFoundError:
        print(f"[WARN] kubectl unavailable; could not delete {resource_type}/{name}", file=sys.stderr)
        return False
    if result.returncode != 0:
        print(f"[WARN] failed to delete {resource_type}/{name}: {_output(result)}", file=sys.stderr)
    return True


def delete_emulation_job(kubeconfig_path: Path, namespace: str, job_name: str) -> None:
    """Best-effort frontend cleanup after a failed or timed-out marker wait."""
    _delete(kubeconfig_path, namespace, "job", job_name)


def delete_emulation_run_resources(
    kubeconfig_path: Path, namespace: str, selector: str, *, temporary_secret: bool = False
) -> None:
    """Best-effort rollback of a run's Job and support objects, selected by the run's labels.

    A selector rather than names: an object of the same name that another owner's run made
    does not carry this run's labels and is left alone.
    """
    kinds = ",".join(("job", *EMULATION_JOB_OWNED_RESOURCE_TYPES, *(("secret",) if temporary_secret else ())))
    try:
        result = kubectl(
            kubeconfig_path,
            "delete",
            kinds,
            "--selector",
            selector,
            "--ignore-not-found",
            "--wait=false",
            namespace=namespace,
        )
    except FileNotFoundError:
        print(f"[WARN] kubectl unavailable; could not delete the run's resources ({selector})", file=sys.stderr)
        return
    if result.returncode:
        print(f"[WARN] failed to delete the run's resources ({selector}): {_output(result)}", file=sys.stderr)


def _owned_resource_types(temporary_secret: bool) -> tuple[str, ...]:
    return (*EMULATION_JOB_OWNED_RESOURCE_TYPES, "secret") if temporary_secret else EMULATION_JOB_OWNED_RESOURCE_TYPES


def create_temporary_s3_secret(
    kubeconfig_path: Path,
    namespace: str,
    run_id: str,
    access_key_id: str,
    secret_access_key: str,
    owner: str | None = None,
) -> str:
    """Create the run's own S3 credentials Secret, named like its Job, and return the name.

    The values go to kubectl on stdin, never on its command line, and ``create`` (unlike
    ``apply``) keeps no copy of them in an annotation. An existing Secret of that name is
    never replaced: it may belong to another run or user. The Job owns the Secret once it
    exists; ``delete_temporary_s3_secret`` removes it as soon as the upload is over.
    """
    name = emulation_job_name(run_id)
    encoded = {
        key: base64.b64encode(value.encode("utf-8")).decode("ascii")
        for key, value in (("S3_ACCESS_KEY_ID", access_key_id), ("S3_SECRET_ACCESS_KEY", secret_access_key))
    }
    manifest = json.dumps(
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "type": "Opaque",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "labels": run_labels(run_id, owner),
            },
            "data": encoded,
        }
    )
    try:
        created = kubectl(kubeconfig_path, "create", "-f", "-", namespace=namespace, input_text=manifest)
    except FileNotFoundError as error:
        raise RuntimeError("kubectl is required to create the temporary S3 Secret") from error
    if created.returncode and "AlreadyExists" in _output(created):
        raise RuntimeError(
            f"Secret {name} already exists in namespace {namespace}; it is not this run's, "
            "so it is left alone. Choose another run ID"
        )
    if created.returncode and "exceeded quota:" in _output(created).lower():
        raise SubmissionQuotaError(f"quota rejected temporary Secret {name}")
    if created.returncode:
        raise RuntimeError(f"could not create the temporary S3 Secret {name}: {_output(created)}")
    print(f"[kubernetes] Created temporary S3 Secret {name}; it is deleted after the upload")
    return name


def delete_temporary_s3_secret(kubeconfig_path: Path, namespace: str, run_id: str, owner: str | None = None) -> None:
    """Best-effort removal of the run's temporary Secret; the Job's deletion removes it too.

    It selects by the run's labels, not by name alone, so a Secret of the same name that
    another run or user made is never removed.
    """
    selector = run_selector(run_id, owner)
    try:
        result = kubectl(
            kubeconfig_path,
            "delete",
            "secret",
            "--selector",
            selector,
            "--ignore-not-found",
            "--wait=false",
            namespace=namespace,
        )
    except FileNotFoundError:
        print(f"[WARN] kubectl unavailable; could not delete the temporary S3 Secret ({selector})", file=sys.stderr)
        return
    if result.returncode:
        print(f"[WARN] failed to delete the temporary S3 Secret ({selector}): {_output(result)}", file=sys.stderr)
    else:
        print(f"[kubernetes] Deleted temporary S3 Secret of run {run_id}")


# What the controller needs to create, watch and exec into the emulation pods.
EMULATION_ROLE_RULES = (
    {"apiGroups": [""], "resources": ["pods", "services"], "verbs": ["create", "get", "list", "watch", "delete"]},
    {"apiGroups": [""], "resources": ["pods/log", "pods/status"], "verbs": ["get"]},
    {"apiGroups": [""], "resources": ["pods/exec"], "verbs": ["create", "get"]},
    {"apiGroups": [""], "resources": ["events"], "verbs": ["get", "list", "watch"]},
)
EMULATION_POD_SECURITY = {
    "runAsNonRoot": True,
    "runAsUser": 1000,
    "runAsGroup": 1000,
    "fsGroup": 1000,
    "seccompProfile": {"type": "RuntimeDefault"},
}


def _env(name: str, value: str) -> dict:
    return {"name": name, "value": value}


def _field_env(name: str, path: str) -> dict:
    return {"name": name, "valueFrom": {"fieldRef": {"fieldPath": path}}}


def _secret_env(secret_name: str, key: str, *, optional: bool = False) -> dict:
    return {"name": key, "valueFrom": {"secretKeyRef": {"name": secret_name, "key": key, "optional": optional}}}


def _container(name: str, image: str, script: str, environment: list[dict], limits: tuple, mounts: dict) -> dict:
    """A non-root shell container; only the scenario volume is mounted read-only."""
    requests, maximum = limits
    return {
        "name": name,
        "image": image,
        "command": ["sh", "-c", script],
        "env": environment,
        "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
        "resources": {"requests": requests, "limits": maximum},
        "volumeMounts": [
            {"name": volume, "mountPath": path, **({"readOnly": True} if volume == "scenario" else {})}
            for volume, path in mounts.items()
        ],
    }


def _execution_script(*names: str) -> str:
    return "".join((EXECUTION_ROOT / name).read_text(encoding="utf-8") for name in names)


def _text(value: int | None) -> str | None:
    return None if value is None else str(value)


def _gate_rule(run_id: str, engine: str, scenario_json: str) -> dict:
    """Limit patch permission to this run's pod names (KubernetesDriver.resource_name)."""
    suffix = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
    names = ["btc-node"]
    if engine == "joinmarket":
        names.extend(["irc-server", "joinmarket-obwatch", "joinmarket-distributor"])
        client = "jcs"
    else:
        names.extend(["wasabi-backend", "wasabi-coordinator", "wasabi-client-distributor"])
        client = "wasabi-client"
    names.extend(f"{client}-{i:03}" for i, _ in enumerate(json.loads(scenario_json).get("wallets", [])))
    return {
        "apiGroups": [""],
        "resources": ["pods"],
        "verbs": ["patch"],
        "resourceNames": [f"{name}-{suffix}" for name in names],
    }


def render_emulation_resources(config: Experiment, scenario_json: str) -> str:
    """Render a kubectl-compatible JSON resource list for the in-cluster emulation of one run.

    Without ``artifacts.secret_name`` the Job reads the run's own Secret, named like the Job.
    """
    kubernetes, artifacts = config.kubernetes, config.artifacts
    namespace = kubernetes.namespace
    run_id = required(config.run_id, "run_id")
    owner, planned_quota = kubernetes.owner, kubernetes.planned_quota
    btc_node_image = kubernetes.btc_node_image
    emulator_image = required(config.images.emulator, "images.emulator")
    uploader_image = resolve_uploader_image(config)
    name = emulation_job_name(run_id)
    secret_name = artifacts.secret_name or name
    labels = run_labels(run_id, owner)
    btc_node_image_arg = ' --btc-node-image "$BTC_NODE_IMAGE"' if btc_node_image else ""
    controller = (
        'python manager.py --driver kubernetes --in-cluster --engine "$ENGINE" run '
        '--scenario /config/scenario.json --namespace "$NAMESPACE" --reuse-namespace '
        '--image-prefix "$IMAGE_PREFIX" --run-id "$RUN_ID" '
        '--btc-node-arg=-blocksxor=0 --download-btc-data "/app/logs/$RUN_ID/bitcoin_data" '
        "--controller-done-marker /app/logs/.controller.done "
        "--controller-failed-marker /app/logs/.controller.failed"
        f"{btc_node_image_arg}"
    )
    prefix_preflight = _execution_script("k8s_s3_access.sh", "k8s_s3_prefix_preflight.sh").replace(
        "@REQUIRED_EXPORTERS@", " ".join(REQUIRED_EXPORTERS)
    )
    uploader = _execution_script("k8s_s3_access.sh", "k8s_s3_uploader.sh").rstrip("\n")

    # The emulator makes this pod the owner of every pod and service it
    # creates, so Kubernetes removes them even when the controller is
    # killed before its own cleanup finishes.
    env: list[dict] = [
        _env("NAMESPACE", namespace),
        _env("RUN_ID", run_id),
        _env("ENGINE", config.engine),
        _env("IMAGE_PREFIX", kubernetes.image_prefix),
        _field_env("COINJOIN_OWNER_POD_NAME", "metadata.name"),
        _field_env("COINJOIN_OWNER_POD_UID", "metadata.uid"),
        _field_env("COINJOIN_OWNER_POD_NAMESPACE", "metadata.namespace"),
    ]
    rules = list(EMULATION_ROLE_RULES)
    if kubernetes.pod_images:
        # A manager too old to honor the lock must reject the command.
        env.append(_env("COINJOIN_POD_IMAGES", json.dumps(kubernetes.pod_images, separators=(",", ":"))))
        controller += ' --pod-images "$COINJOIN_POD_IMAGES"'
    if kubernetes.resources:
        # A manager image predating this option must reject it rather than silently
        # launching a different profile from the one admitted by the queue.
        env.append(_env("COINJOIN_POD_RESOURCES", json.dumps(kubernetes.resources, separators=(",", ":"))))
        controller += ' --pod-resources "$COINJOIN_POD_RESOURCES"'
    if config.action == "full-run":
        env.append(_env("COINJOIN_K8S_PREALLOCATE", "1"))
        rules.append(_gate_rule(run_id, config.engine, scenario_json))
    # The controller runs in a separate container, so overrides set on the
    # frontend reach it only explicitly; the emulator validates each one.
    for variable, value in (
        ("COINJOIN_DISTRIBUTOR_STARTUP_TIMEOUT", _text(kubernetes.distributor_startup_timeout)),
        ("BTC_NODE_IMAGE", btc_node_image),
        ("KUBERNETES_IMAGE_PULL_POLICY", kubernetes.image_pull_policy),
        ("COINJOIN_BTC_NODE_INITIAL_BLOCK_COUNT", _text(kubernetes.btc_node_initial_block_count)),
        # The emulator labels its pods and services with it (coinjoin.owner).
        ("COINJOIN_RUN_OWNER", owner),
    ):
        if value:
            env.append(_env(variable, value))
    artifact_env: list[dict] = [
        _env("RUN_ID", run_id),
        _env("ARTIFACT_URI", required(artifacts.uri, "artifacts.uri")),
        _env("S3_ENDPOINT_URL", required(artifacts.endpoint_url, "artifacts.endpoint_url")),
        _secret_env(secret_name, "S3_ACCESS_KEY_ID"),
        _secret_env(secret_name, "S3_SECRET_ACCESS_KEY"),
        _secret_env(secret_name, "S3_DEFAULT_REGION", optional=True),
    ]
    uploader_env: list[dict] = [
        _env("NAMESPACE", namespace),
        _env("EMULATION_TIMEOUT_SECONDS", str(config.emulation_timeout)),
        _field_env("POD_NAME", "metadata.name"),
        *artifact_env,
    ]
    small = (UPLOADER_RESOURCE_REQUESTS, UPLOADER_RESOURCE_LIMITS)
    metadata = {"name": name, "namespace": namespace, "labels": labels}
    job_metadata = (
        {**metadata, "annotations": {PLANNED_QUOTA_ANNOTATION: planned_quota_annotation(planned_quota)}}
        if planned_quota
        else metadata
    )
    resources: list[dict] = [
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": metadata},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata, "data": {"scenario.json": scenario_json}},
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": metadata,
            "rules": rules,
        },
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": metadata,
            "subjects": [{"kind": "ServiceAccount", "name": name, "namespace": namespace}],
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name},
        },
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": job_metadata,
            "spec": {
                "backoffLimit": 0,
                "activeDeadlineSeconds": (
                    EMULATION_JOB_START_TIMEOUT_SECONDS + config.emulation_timeout + EMULATION_JOB_DEADLINE_GRACE_SECONDS
                ),
                "ttlSecondsAfterFinished": EMULATION_JOB_TTL_SECONDS_AFTER_FINISHED,
                "template": {
                    "metadata": {"labels": labels},
                    "spec": {
                        "serviceAccountName": name,
                        "restartPolicy": "Never",
                        "securityContext": EMULATION_POD_SECURITY,
                        "volumes": [
                            {"name": "artifacts", "emptyDir": {}},
                            {"name": "credentials", "emptyDir": {"medium": "Memory"}},
                            {"name": "scenario", "configMap": {"name": name}},
                        ],
                        "initContainers": [
                            _container(
                                "prefix-preflight",
                                uploader_image,
                                prefix_preflight,
                                artifact_env,
                                small,
                                {"credentials": "/credentials"},
                            )
                        ],
                        "containers": [
                            _container(
                                "controller",
                                emulator_image,
                                controller,
                                env,
                                (CONTROLLER_RESOURCE_REQUESTS, CONTROLLER_RESOURCE_LIMITS),
                                {"artifacts": "/app/logs", "scenario": "/config"},
                            ),
                            _container(
                                "uploader",
                                uploader_image,
                                uploader,
                                uploader_env,
                                small,
                                {"artifacts": "/artifacts", "credentials": "/credentials"},
                            ),
                        ],
                    },
                },
            },
        },
    ]
    # No Namespace: it must already exist; the pipeline never creates or deletes one.
    return json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}, indent=2)


def apply_emulation_resources(manifest: str, kubeconfig_path: Path, *, temporary_secret: bool = False) -> None:
    """Apply the resource list, then make the Job the owner of its support objects.

    Owner references let Kubernetes collect the ServiceAccount, ConfigMap, Role,
    RoleBinding and a temporary S3 Secret with the Job; until they are in place a
    failure removes them here.
    """
    payload = json.loads(manifest)
    jobs = [item for item in payload.get("items", []) if item.get("kind") == "Job"]
    if len(jobs) != 1:
        raise RuntimeError("S3 Kubernetes manifest must contain exactly one Job")
    metadata = jobs[0].get("metadata") or {}
    job_name = metadata.get("name")
    namespace = metadata.get("namespace")
    if not job_name or not namespace:
        raise RuntimeError("S3 Kubernetes Job must declare metadata.name and namespace")
    labels = metadata.get("labels") or {}
    run_id = labels.get(RUN_ID_LABEL)
    if not run_id:
        raise RuntimeError(f"S3 Kubernetes Job must carry the {RUN_ID_LABEL} label")
    selector = run_selector(run_id, labels.get(OWNER_LABEL))

    def roll_back(message: str) -> RuntimeError:
        delete_emulation_run_resources(kubeconfig_path, namespace, selector, temporary_secret=temporary_secret)
        return RuntimeError(message)

    # The manifest orders the support resources before the Job, so a partial
    # apply can leave them behind with no Job to own them.
    applied = subprocess.run(
        kubectl_command(kubeconfig_path, "apply", "-f", "-"),
        input=manifest,
        text=True,
        check=False,
        stderr=subprocess.PIPE,
    )
    if applied.stderr:
        print(applied.stderr, file=sys.stderr, end="")
    if applied.returncode:
        failure = roll_back(f"kubectl apply failed with exit {applied.returncode}")
        # A partial apply can have created the Job despite another object's error.
        # Repeat only when the server explicitly refused this Job itself.
        if f'jobs.batch "{job_name}" is forbidden: exceeded quota:' in (applied.stderr or ""):
            raise SubmissionQuotaError(f"quota rejected Job {job_name}") from failure
        raise failure
    uid_result = kubectl(kubeconfig_path, "get", "job", job_name, "-o", "jsonpath={.metadata.uid}", namespace=namespace)
    job_uid = (uid_result.stdout or "").strip()
    if uid_result.returncode or not job_uid:
        raise roll_back(f"could not read Kubernetes Job UID for lifecycle ownership: {_output(uid_result)}")
    owner = {"apiVersion": "batch/v1", "kind": "Job", "name": job_name, "uid": job_uid}
    owner_patch = json.dumps(
        {"metadata": {"ownerReferences": [{**owner, "controller": True, "blockOwnerDeletion": False}]}}
    )
    for resource_type in _owned_resource_types(temporary_secret):
        patched = kubectl(
            kubeconfig_path, "patch", resource_type, job_name, "--type=merge", "-p", owner_patch, namespace=namespace
        )
        if patched.returncode:
            raise roll_back(f"could not attach Job ownership to {resource_type}/{job_name}: {_output(patched)}")
