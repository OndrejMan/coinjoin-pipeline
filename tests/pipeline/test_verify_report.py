"""Local report integrity and manifest comparisons, without S3 or analysis jobs."""

from copy import deepcopy
from pathlib import Path

import pytest

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    DUMPLINGS_FILE,
    EMULATOR_DATA_DIR,
    EXPORTED_BLOCKS_DIR,
    LABEL_MANIFEST_FILE,
    REPORT_FILE,
    STAGED_EXPORTERS_DIR,
)
from exporters.common import file_sha256, save_json, tree_sha256
from exporters.manifest import build_run_manifest, compare_run_manifests
from exporters.parameters import Detector


@pytest.fixture
def run(tmp_path: Path) -> Path:
    root = tmp_path / "example-run"
    for path in (ANALYSIS_ARTIFACT_FILE, BASELINE_FILE, f"{EXPORTED_BLOCKS_DIR}/block_2.json"):
        save_json(root / path, {})
    log = root / EMULATOR_DATA_DIR / "wasabi-coordinator/Logs.txt"
    log.parent.mkdir(parents=True)
    log.write_text("test")
    save_json(
        root / LABEL_MANIFEST_FILE,
        {
            "schema_version": "1.0",
            "complete": True,
            "engine": "wasabi",
            "sources": [{"path": "wasabi-coordinator/Logs.txt", "size_bytes": 4, "sha256": file_sha256(log)}],
        },
    )
    staged = root / STAGED_EXPORTERS_DIR
    staged.mkdir(parents=True)
    (staged / "worker.py").write_text("# original")
    manifest = build_run_manifest(root, None, Detector())
    manifest["mode"] = "emulator"
    manifest["source_trees"]["exporters_sha256"] = tree_sha256(staged)
    save_json(root / REPORT_FILE, {"run_manifest": manifest})
    return root


def test_manifest_comparison_includes_changed_added_and_removed_inputs_and_code(run):
    previous = build_run_manifest(run, None, Detector())
    current = deepcopy(previous)
    assert compare_run_manifests(previous, current)["matches"] is True
    current["inputs"][BASELINE_FILE] = "a" * 64
    current["inputs"][DUMPLINGS_FILE] = "b" * 64
    del current["inputs"][ANALYSIS_ARTIFACT_FILE]
    current["source_trees"]["exporters_sha256"] = "c" * 64
    current["exported_blocks"]["sha256"] = "d" * 64
    comparison = compare_run_manifests(previous, current)
    assert comparison["matches"] is False
    assert {diff["field"] for diff in comparison["differences"]} == {
        f"inputs.{BASELINE_FILE}",
        f"inputs.{ANALYSIS_ARTIFACT_FILE}",
        f"inputs.{DUMPLINGS_FILE}",
        "source_trees.exporters_sha256",
        "exported_blocks",
    }
