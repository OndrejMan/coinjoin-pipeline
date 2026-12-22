"""research_manifest.json names the pipeline commit that drove the run."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest import mock

from coinjoin_pipeline import manifest
from coinjoin_pipeline.cli import main


def git(root: Path, *arguments: str) -> str:
    return subprocess.run(["git", "-C", str(root), *arguments], check=True, capture_output=True, text=True).stdout


def checkout(tmp_path: Path) -> Path:
    git(tmp_path, "init", "-q")
    (tmp_path / "file").write_text("one\n")
    git(tmp_path, "add", "file")
    git(tmp_path, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "one")
    return tmp_path


def test_a_checkout_records_its_commit_and_state(tmp_path, monkeypatch):
    root = checkout(tmp_path)
    monkeypatch.setattr(manifest, "PROJECT_ROOT", root)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "f" * 40)
    head = git(root, "rev-parse", "HEAD").strip()
    assert manifest.pipeline_source() == {"origin": "checkout", "commit": head, "dirty": False}
    (root / "file").write_text("two\n")
    assert manifest.pipeline_source()["dirty"] is True


def test_a_checkout_git_cannot_read_never_takes_the_images_commit(tmp_path, monkeypatch):
    root = checkout(tmp_path)
    monkeypatch.setattr(manifest, "PROJECT_ROOT", root)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "f" * 40)
    with mock.patch.object(manifest.subprocess, "run", side_effect=FileNotFoundError("git")):
        assert manifest.pipeline_source() == {"origin": "checkout", "commit": None, "dirty": None}


def test_the_image_copy_records_the_commit_it_was_built_from(tmp_path, monkeypatch):
    monkeypatch.setattr(manifest, "PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "a" * 40)
    assert manifest.pipeline_source() == {"origin": "image", "commit": "a" * 40, "dirty": False}
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "")
    assert manifest.pipeline_source() == {"origin": "unknown", "commit": None, "dirty": None}


def test_the_initial_manifest_carries_the_source(tmp_path, monkeypatch):
    monkeypatch.setattr(manifest, "PROJECT_ROOT", tmp_path)
    monkeypatch.delenv("COINJOIN_PIPELINE_GIT_COMMIT", raising=False)
    assert manifest.initial_manifest()["pipeline_source"]["origin"] == "unknown"


def test_version_json_preserves_the_image_revision_through_a_queue_bundle(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(manifest, "PROJECT_ROOT", tmp_path)
    monkeypatch.delenv(manifest.PIPELINE_SOURCE_ENVIRONMENT, raising=False)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "a" * 40)
    assert main(["version", "--json"]) == 0
    version = json.loads(capsys.readouterr().out)
    source = version["pipeline_source"]
    assert source == {"origin": "image", "commit": "a" * 40, "dirty": False}
    monkeypatch.delenv("COINJOIN_PIPELINE_GIT_COMMIT")
    monkeypatch.setenv(manifest.PIPELINE_SOURCE_ENVIRONMENT, json.dumps(source))
    assert manifest.initial_manifest()["pipeline_source"] == source


def test_version_json_prefers_a_mounted_checkout_to_the_image(tmp_path, monkeypatch, capsys):
    root = checkout(tmp_path)
    monkeypatch.setattr(manifest, "PROJECT_ROOT", root)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "f" * 40)
    (root / "file").write_text("changed\n")
    assert main(["version", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["pipeline_source"] == {
        "origin": "checkout",
        "commit": git(root, "rev-parse", "HEAD").strip(),
        "dirty": True,
    }


def test_version_text_and_options(capsys):
    assert main(["version"]) == 0
    assert capsys.readouterr().out.startswith("coinjoin-pipeline ")
    assert main(["version", "--help"]) == 0
    assert "--json" in capsys.readouterr().out
    assert main(["version", "--typo"]) == 2


def test_deployment_pins_survive_queue_bundle_without_guessing_latest(tmp_path, monkeypatch):
    monkeypatch.setattr(manifest, "PROJECT_ROOT", tmp_path)
    monkeypatch.setenv("COINJOIN_PIPELINE_GIT_COMMIT", "a" * 40)
    frontend = "ghcr.io/ondrejman/cj-frontend:abc@sha256:" + "e" * 64
    lab = "ghcr.io/ondrejman/scenario-lab:latest"
    monkeypatch.setenv("COINJOIN_FRONTEND_IMAGE", frontend)
    monkeypatch.setenv("COINJOIN_LAB_IMAGE", lab)
    monkeypatch.setenv("COINJOIN_LAB_SOURCE", "local")
    assert manifest.pipeline_source()["deployment_images"] == {"frontend": frontend}
    monkeypatch.setenv("COINJOIN_LAB_SOURCE", "image")
    source = manifest.pipeline_source()
    assert source["deployment_images"] == {"lab": lab, "frontend": frontend}
    monkeypatch.setenv(manifest.PIPELINE_SOURCE_ENVIRONMENT, json.dumps(source))
    monkeypatch.delenv("COINJOIN_FRONTEND_IMAGE")
    assert manifest.initial_manifest()["pipeline_source"] == source
