"""Offline CLI plans, including the stdin contract used by Scenario Lab."""

import io
import json
import sys
from pathlib import Path

import pytest
import yaml

from coinjoin_pipeline import cli
from coinjoin_pipeline.execution import version_comparison

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


@pytest.mark.parametrize("example", ["metacentrum-regtest-s3", "compare-versions-emulation", "mainnet-sync"])
def test_one_graph_per_plan(example, monkeypatch, capsys):
    from coinjoin_pipeline.execution.stages import ExecutionPlan

    ordered = []
    original = ExecutionPlan._order

    def count_order(plan):
        ordered.append(plan)
        return original(plan)

    monkeypatch.setattr(ExecutionPlan, "_order", count_order)
    assert cli.main(["plan", str(EXAMPLES / f"{example}.yaml"), "--run-id", "one-plan", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["jobs"]
    assert len(ordered) == 1


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*_args, **_kwargs):
        pytest.fail("A preview must not launch jobs, write records or resolve remote references")

    for module, name in (
        (cli, "execute"),
        (cli, "start_host_manifest"),
        (cli, "doctor_check"),
        (version_comparison, "github_commit"),
        (version_comparison, "pinned_reference"),
    ):
        monkeypatch.setattr(module, name, forbidden)


def test_plan_from_stdin_matches_file_without_host_access(monkeypatch, tmp_path, capsys):
    path = EXAMPLES / "metacentrum-regtest-s3.yaml"
    root = tmp_path / "runs"
    options = ["--json", "--run-id", "lab-run", "--runs-root", str(root), "--set", "pbs.blocksci.ncpus=3"]
    assert cli.main(["plan", str(path), *options]) == 0
    text = capsys.readouterr().out
    assert "credentials" not in text and "kubeconfig" not in text and not root.exists()
    doc = json.loads(text)
    assert doc["schema_version"] == 1 and doc["run_id"] == "lab-run"
    assert doc["conductor"]["ncpus"] == 1 and doc["emulation"]["images"]
    jobs = {job["name"]: job for job in doc["jobs"]}
    assert jobs["blocksci-analyze"]["dependencies"] == ["blocksci-parse"]
    assert jobs["blocksci-parse"]["resources"]["ncpus"] == 3
    assert jobs["blocksci-parse"]["images"]
    assert "blocksci-parse_data" not in doc["stored_inputs"]
    monkeypatch.setattr(sys, "stdin", io.StringIO(path.read_text()))
    assert cli.main(["plan", "-", *options]) == 0
    assert capsys.readouterr().out == text


@pytest.mark.parametrize("action", ["emulate", "pbs-from-s3", "compare-versions"])
def test_other_plans_do_not_contact_services(action, monkeypatch, capsys):
    config = yaml.safe_load((EXAMPLES / "compare-versions-emulation.yaml").read_text())
    config = {"action": action, "run_id": "planned", "artifacts": config["artifacts"]}
    if action == "compare-versions":
        config["versions"] = {"source_run_id": "old", "coinjoin_analysis": ["main", "github:owner/repo@branch"]}
    elif action == "emulate":
        config["scenario"] = "scenarios/lab/planned.json"
    else:
        config["stages"] = {"dumplings": True}
    monkeypatch.setattr(sys, "stdin", io.StringIO(yaml.safe_dump(config)))
    assert cli.main(["plan", "-", "--json"]) == 0
    doc = json.loads(capsys.readouterr().out)
    assert "conductor" not in doc
    if action == "compare-versions":
        assert doc["jobs"][-1]["dependencies"] == ["coinjoin-analysis-v1", "coinjoin-analysis-v2"]
    elif action == "emulate":
        assert "emulation" in doc and not doc["jobs"]
    else:
        assert doc["jobs"][-1]["dependencies"] == ["dumplings"]
        assert "blocksci-analysis_data/blocksci_analysis.json" in doc["stored_inputs"]


def test_preview_computes_the_local_scenario_quota_including_services(tmp_path, capsys):
    scenario = tmp_path / "example.json"
    scenario.write_text(json.dumps({"default_version": "2.6.0", "wallets": [{}]}))
    args = ["plan", str(EXAMPLES / "metacentrum-regtest-s3.yaml"), "--json", "--set", f"scenario={scenario}"]
    assert cli.main(args) == 0
    # Small Wasabi 2.6.0 run: Job, Bitcoin Core, backend, coordinator, distributor, wallet.
    assert json.loads(capsys.readouterr().out)["emulation"]["quota"] == {
        "requests.cpu": "2.075", "limits.cpu": "13.151",
        "requests.memory": str((640 + 256 + 640 + 1024 + 512 + 448) * 2**20),
        "limits.memory": str((1536 + 384 + 960 + 1536 + 768 + 672) * 2**20),
        "pods": "6", "services": "5", "services.nodeports": "6",
    }


def test_mainnet_explorer_joins_only_checkpoint_and_has_its_own_run(capsys):
    assert (
        cli.main(
            [
                "plan",
                str(EXAMPLES / "mainnet-sync.yaml"),
                "--json",
                "--set",
                "mainnet.explorer_run_id=explorer",
                "--set",
                "artifacts.uri=s3://bucket/runs",
                "--set",
                "explorer_uri=s3://bucket/site",
                "--set",
                'mainnet.rebuild=["index"]',
                "--set",
                "mainnet.clear_after_sync=true",
            ]
        )
        == 0
    )
    doc = json.loads(capsys.readouterr().out)
    jobs = {job["name"]: job for job in doc["jobs"]}
    assert jobs["mainnet-producer"]["dependencies"] == ["mainnet-reindex"]
    assert jobs["mainnet-clear"]["dependencies"] == ["mainnet-pack"]
    assert jobs["coinjoin-analysis"]["dependencies"] == ["mainnet-checkpoint"]
    assert jobs["coinjoin-analysis"]["run_id"] == "explorer"
    assert doc["stored_inputs"] == []


def test_invalid_plan_does_not_mix_errors_into_json(monkeypatch, capsys):
    monkeypatch.setattr(sys, "stdin", io.StringIO("action: pbs-from-s3"))
    assert cli.main(["plan", "-", "--json"]) == 2
    output = capsys.readouterr()
    assert output.out == "" and "requires" in output.err


@pytest.mark.parametrize("source", ["source-a", "source-b", None])
def test_cached_notebook_identifies_its_input_index(source, monkeypatch, capsys):
    config = yaml.safe_load((EXAMPLES / "compare-versions-emulation.yaml").read_text())
    notebook = {"workflow": "cached", "jupyter": True}
    if source:
        notebook["cache_source_run_id"] = source
    config = {
        "action": "pbs-from-s3",
        "run_id": "notebook",
        "artifacts": config["artifacts"],
        "stages": {"blocksci": True},
        "blocksci": notebook,
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(yaml.safe_dump(config)))
    assert cli.main(["plan", "-", "--json"]) == 0
    (job,) = json.loads(capsys.readouterr().out)["jobs"]
    assert job["run_id"] == "notebook"
    expected = source or "notebook"
    assert job["cache_source_run_id"] == expected
    monkeypatch.setattr(sys, "stdin", io.StringIO(yaml.safe_dump(config)))
    assert cli.main(["plan", "-"]) == 0
    assert f"cache_source_run_id: {expected}" in capsys.readouterr().out
