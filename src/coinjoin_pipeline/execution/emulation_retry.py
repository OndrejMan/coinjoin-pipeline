"""Make a failed S3 emulation's run ID and prefix ready for another attempt (``emulation_retries``).

A failed attempt leaves its Job, which the wait deletes after collecting diagnostics, the
pods and services Kubernetes collects after it, and in the run prefix whatever the uploader
synced together with ``.k8s/upload.failed``. The next attempt runs under the same run ID, so
it needs what a new run needs: no object in the namespace carrying the run ID, and a prefix
holding nothing but ``.pipeline/``, Lab metadata and the launch record. The failed attempt's artifacts are
evidence, so they move to ``.pipeline/attempts/<attempt>/`` instead of being deleted; the
in-cluster prefix preflight ignores everything below ``.pipeline``.
"""

from __future__ import annotations

from exporters.artifact_paths import EMULATION_ATTEMPTS_DIR, RUN_MANIFEST

from coinjoin_pipeline.configuration import Experiment, required
from coinjoin_pipeline.execution.kubernetes import (
    delete_emulation_run_resources,
    resolve_kubeconfig,
    run_selector,
    wait_until_run_id_unused,
)
from coinjoin_pipeline.storage.s3 import ArtifactTransportError, S3Access, run_s5cmd, s3_listing

#: The top-level entries of a run prefix that belong to the run and not to one attempt.
_KEPT_ENTRIES = frozenset({".pipeline", ".lab", RUN_MANIFEST})


def attempt_prefix(run_prefix: str, attempt: int | str) -> str:
    """``<run-prefix>/.pipeline/attempts/<attempt>``: where a failed attempt's artifacts go."""
    return f"{run_prefix}/{EMULATION_ATTEMPTS_DIR}/{attempt}"


def _attempt_entries(access: S3Access, run_prefix: str) -> dict[str, bool]:
    """The prefix's top-level entries an attempt wrote, each with whether it is a directory.

    ``ls <prefix>/*`` lists full keys or ``DIR`` rows depending on the s5cmd version, so only
    the first path component of each listed key counts.
    """
    entries: dict[str, bool] = {}
    for entry in s3_listing(access, f"{run_prefix}/*"):
        relative = str(entry.get("key", ""))[len(run_prefix) + 1 :]
        top, separator, _ = relative.partition("/")
        if top and top not in _KEPT_ENTRIES:
            entries[top] = entries.get(top, False) or bool(separator)
    return entries


def archive_failed_attempt(access: S3Access, run_prefix: str, attempt: int | str) -> None:
    """Move everything a failed attempt wrote below ``.pipeline/attempts/<attempt>/``."""
    destination = attempt_prefix(run_prefix, attempt)
    entries = _attempt_entries(access, run_prefix)
    for top, directory in sorted(entries.items()):
        source, target = (
            (f"{run_prefix}/{top}/*", f"{destination}/{top}/") if directory else (f"{run_prefix}/{top}", f"{destination}/{top}")
        )
        result = run_s5cmd(access, "mv", source, target)
        if result.returncode != 0:
            raise ArtifactTransportError(
                f"could not move {source} to {target} (exit {result.returncode}): {(result.stderr or '').strip()}"
            )
    left = _attempt_entries(access, run_prefix)
    if left:
        raise ArtifactTransportError(
            f"run prefix {run_prefix}/ still holds {', '.join(sorted(left))} after archiving attempt {attempt}"
        )
    print(f"[full-run] Moved the artifacts of emulation attempt {attempt} to {destination}/")


def prepare_emulation_retry(args: Experiment, run_prefix: str, access: S3Access, failed_attempt: int | str) -> None:
    """Clear the failed attempt's Kubernetes objects and archive its artifacts for the next one."""
    kubeconfig_path = resolve_kubeconfig(args.kubernetes.kubeconfig)
    run_id = required(args.run_id, "run_id")
    namespace = args.kubernetes.namespace
    temporary_secret = args.artifacts.secret_name is None
    delete_emulation_run_resources(
        kubeconfig_path, namespace, run_selector(run_id, args.kubernetes.owner), temporary_secret=temporary_secret
    )
    print(f"[full-run] Waiting until no object in namespace {namespace} carries run ID {run_id}")
    wait_until_run_id_unused(kubeconfig_path, namespace, run_id, secrets=temporary_secret)
    archive_failed_attempt(access, run_prefix, failed_attempt)
