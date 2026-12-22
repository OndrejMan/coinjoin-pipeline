"""Portable inputs for a report download, without exposing the private run prefix."""

from __future__ import annotations

import json
import shutil
import tarfile

from exporters.artifact_paths import CONDUCTOR_DIR, REPORT_EXPORTERS_DIR, REPRODUCTION_DIR, STAGED_EXPORTERS_DIR

from coinjoin_pipeline.node.stage import Stage, StageFailure


def _member(archive: tarfile.TarFile, name: str) -> bytes:
    """Read only fixed regular files. Never unpack the source tree or follow links."""
    entry = archive.getmember(name)
    if not entry.isfile():
        raise StageFailure(f"Not a regular conductor input: {name}")
    stream = archive.extractfile(entry)
    if stream is None:
        raise StageFailure(f"Missing conductor input: {name}")
    with stream:
        return stream.read()


def include_reproduction(stage: Stage) -> None:
    """Preserve the actual report code and, for full runs, the original emulation settings."""
    destination = stage.work / REPRODUCTION_DIR
    shutil.copytree(
        stage.work / STAGED_EXPORTERS_DIR,
        stage.work / REPORT_EXPORTERS_DIR,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    uri = stage.source(f"{CONDUCTOR_DIR}/bundle.tar.gz")
    if not stage.storage.exists(uri):
        return
    bundle = stage.scratch / "conductor.tar.gz"
    stage.storage.copy(uri, str(bundle))
    with tarfile.open(bundle, "r:gz") as archive:
        if "image-lock.json" not in archive.getnames():
            return
        experiment = json.loads(_member(archive, "experiment.yaml"))
        if experiment.get("run_id") != stage.run_id or experiment.get("action") != "full-run":
            raise StageFailure("Conductor bundle belongs to a different experiment")
        # A new experiment needs its own destination, access settings and ID.
        experiment.pop("run_id")
        experiment.pop("artifacts", None)
        experiment.get("kubernetes", {}).pop("kubeconfig", None)
        (destination / "experiment.yaml").write_text(json.dumps(experiment, indent=2) + "\n", encoding="utf-8")
        for name in ("scenario.json", "source.json", "image-lock.json"):
            (destination / name).write_bytes(_member(archive, name))
