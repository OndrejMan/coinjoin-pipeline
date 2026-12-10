"""compare-versions: which configurations it accepts and the jobs it renders."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution import version_comparison
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.version_rules import parse_version
from coinjoin_pipeline.node.stage import Stage

REPO = Path(__file__).resolve().parents[2]
COMMIT = "a" * 40
EMULATION = {
    "action": "compare-versions",
    "run_id": "compare-1",
    "artifacts.uri": "s3://bucket/runs",
    "artifacts.endpoint_url": "https://s3.example",
    "artifacts.credentials_file": "/storage/home/user/.aws/credentials",
    "artifacts.profile": "test",
    "versions.source_run_id": "stored-1",
    "versions.coinjoin_analysis": ["main", "github:crocs-muni/coinjoin-analysis@devel"],
}
MAINNET = {
    **{key: value for key, value in EMULATION.items() if key != "versions.source_run_id"},
    "dumplings_uri": "s3://bucket/mainnet/dumplings",
}


@pytest.fixture(autouse=True)
def offline_github(monkeypatch):
    monkeypatch.setattr(version_comparison, "github_commit", lambda repository, ref: COMMIT)


def resolved(values: dict, tmp_path: Path) -> PipelineConfiguration:
    values = {**values, "runs_root": str(tmp_path)}
    return RunContext.prepare(PipelineConfiguration.from_paths(values)).config


# ---------------------------------------------------------------- configuration


@pytest.mark.parametrize("values", [EMULATION, MAINNET], ids=["emulation", "mainnet"])
def test_a_valid_configuration(values, tmp_path):
    assert resolved(values, tmp_path).action == "compare-versions"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"versions.source_run_id": "compare-1"}, "must differ from run_id"),
        ({"dumplings_uri": "s3://bucket/dumplings"}, "requires one source"),
        ({"versions.coinjoin_analysis": ["main"]}, "at least two versions"),
        ({"versions.coinjoin_analysis": ["main", "main"]}, "names one version twice"),
        ({"versions.coinjoin_analysis": []}, "requires versions of"),
        ({"versions.blocksci": ["main", "github:a/b@c"]}, "only coinjoin_analysis runs from a source"),
        ({"versions.coinjoin_analysis": ["main", "github:nonsense"]}, "expected github:OWNER/REPOSITORY@REF"),
        ({"versions.expected": ["colours"]}, "versions.expected takes"),
        ({"stages.analysis": True}, "stages.analysis is not used by compare-versions"),
        ({"pbs.blocksci.multijob": "brno"}, "pbs.blocksci.multijob is not used"),
        ({"pbs.mappings.mem": "4gb"}, "pbs.mappings.mem is not used"),
        ({"versions.source_run_id": "not a run"}, "versions.source_run_id"),
    ],
)
def test_an_invalid_configuration(change, message, tmp_path):
    with pytest.raises(ConfigurationError, match=message):
        resolved({**EMULATION, **change}, tmp_path)


# Every analyzer over mainnet: BlockSci versions reading one index, Dumplings' against the published copy.
MAINNET_ALL = {
    **MAINNET,
    "versions.blocksci": ["old", "new"],
    "blocksci.index_dir": "/scratch/multijob-brno/user/blocksci-mainnet",
    "versions.dumplings": ["published", "new"],
    "versions.core_backup_uri": "s3://bucket/mainnet/core",
    "blocksci.bitcoin_blocks_uri": "s3://bucket/mainnet/blocks",
}
OWN_INDEX = {
    "versions.index_root": "/scratch/multijob-plzen/user/compare",
    "blocksci.network": "bitcoin",
    "blocksci.max_block": 978660,
    "blocksci.expected_block_hash": "b" * 64,
}


def test_mainnet_takes_every_analyzer(tmp_path):
    resolved(MAINNET_ALL, tmp_path)
    resolved({**MAINNET_ALL, **OWN_INDEX}, tmp_path)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"blocksci.index_dir": None}, "requires blocksci.index_dir"),
        ({"blocksci.index_dir": "/home/user/index"}, "blocksci.index_dir must be under"),
        ({"versions.core_backup_uri": None}, "requires versions.core_backup_uri"),
        ({"blocksci.bitcoin_blocks_uri": None}, "requires blocksci.bitcoin_blocks_uri"),
        ({"blocksci.index_in_scratch": True}, "requires blocksci.index_backup_uri"),
        ({**OWN_INDEX, "blocksci.max_block": None}, "versions.index_root requires blocksci.max_block"),
        ({**OWN_INDEX, "blocksci.expected_block_hash": None}, "requires blocksci.expected_block_hash"),
        ({**OWN_INDEX, "blocksci.expected_block_hash": "typo"}, "64 lowercase"),
        ({"blocksci.max_block": 9, "blocksci.expected_block_hash": "A" * 64}, "64 lowercase"),
        ({"blocksci.expected_block_hash": "a" * 64}, "requires blocksci.max_block"),
        ({**OWN_INDEX, "versions.index_root": "/tmp/index"}, "versions.index_root must be under"),
        ({"blocksci.storage_report_uri": "s3://bucket/report.json"}, "storage_report_uri requires versions.index_root"),
    ],
)
def test_mainnet_needs_the_chain_of_each_analyzer(change, message, tmp_path):
    with pytest.raises(ConfigurationError, match=message):
        resolved({**MAINNET_ALL, **change}, tmp_path)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"blocksci.index_dir": "/storage/index"}, "blocksci.index_dir is read only over mainnet"),
        ({"versions.dumplings": ["published", "new"]}, "an emulation has none"),
    ],
)
def test_an_emulation_takes_no_mainnet_settings(change, message, tmp_path):
    with pytest.raises(ConfigurationError, match=message):
        resolved({**EMULATION, **change}, tmp_path)


@pytest.mark.parametrize("image", [
    "upstream", "ghcr.io/ondrejman/dumplings:upstream", "docker://ghcr.io/ondrejman/dumplings:upstream",
    "upstream-9398716",
])
def test_project_dumplings_upstream_requires_emulation(tmp_path, image):
    values = {"versions.dumplings": [image, "latest"], "images.registry": "ghcr.io/ondrejman"}
    with pytest.raises(ConfigurationError, match="txindex"):
        resolved({**MAINNET_ALL, **values}, tmp_path)
    resolved({**EMULATION, **values}, tmp_path)


def test_custom_dumplings_upstream_tag_has_no_project_restriction(tmp_path):
    resolved({**MAINNET_ALL, "versions.dumplings": ["published", "upstream"], "images.registry": "ghcr.io/other"}, tmp_path)


def test_versions_need_their_action(tmp_path):
    values = {**EMULATION, "action": "pbs-from-s3", "stages.analysis": True}
    with pytest.raises(ConfigurationError, match="settings require action: compare-versions"):
        resolved(values, tmp_path)


def test_what_a_version_names():
    assert parse_version("dumplings", "v2").image == "ghcr.io/ondrejman/dumplings:v2"
    assert parse_version("blocksci", "v2", "ghcr.io/you").image == "ghcr.io/you/blocksci-complete:v2"
    assert parse_version("blocksci", "ghcr.io/a/b:c").image == "ghcr.io/a/b:c"
    assert parse_version("blocksci", "/storage/image.sif").image == "/storage/image.sif"
    version = parse_version("coinjoin_analysis", "github:crocs-muni/coinjoin-analysis@feature/x")
    assert (version.image, version.repository, version.ref) == (None, "crocs-muni/coinjoin-analysis", "feature/x")


@pytest.mark.parametrize(
    "case", ["ok", "missing-record", "missing-rows", "short-rows", "sync-error", "unlock-error", "body-error"]
)
def test_the_own_index_is_deleted_only_after_its_rows_are_published(tmp_path, monkeypatch, case):
    from coinjoin_pipeline.node import blocksci_analysis_jobs, version_jobs

    index = tmp_path / "index"
    index.mkdir()
    reported = []
    settings = {
        "persistent": {"index_dir": str(index), "storage_report_uri": "s3://b/report.json"},
        "stage": "blocksci-v2",
        "run_id": "compare-1",
        "run_prefix": "s3://b/compare-1",
        "output_prefix": "s3://b/compare-1/versions/blocksci-v2",
        "discard_index": str(index),
        "endpoint": "e",
        "credentials": "c",
        "profile": "p",
    }
    stage = Stage(settings, tmp_path / "scratch")  # type: ignore[arg-type]
    rows = stage.work / "version-rows_data"
    rows.mkdir(parents=True)
    (rows / "version.json").write_text("{}")
    (rows / "wasabi2.tsv.gz").write_bytes(b"data")
    uploaded = {"version.json": 2, "wasabi2.tsv.gz": 4}
    if case == "missing-record":
        del uploaded["version.json"]
    elif case == "missing-rows":
        del uploaded["wasabi2.tsv.gz"]
    elif case == "short-rows":
        uploaded["wasabi2.tsv.gz"] = 2

    def list_sizes(prefix):
        assert prefix == settings["output_prefix"] + "/version-rows_data/"
        return uploaded

    def sync(*args, **kwargs):
        if case == "sync-error":
            raise OSError("partially uploaded")

    def unlock():
        if case == "unlock-error":
            raise OSError("cannot release index lock")

    def analyze(job):
        job.finalizers.append(lambda: blocksci_analysis_jobs.publish_output(job, rows, {"relative": rows.name}))
        job.finalizers.append(unlock)

    monkeypatch.setattr(blocksci_analysis_jobs, "blocksci_analysis", analyze)
    monkeypatch.setattr(stage.storage, "run", sync)
    monkeypatch.setattr(stage.storage, "sizes", list_sizes)
    monkeypatch.setattr(stage.storage, "exists", lambda _uri: "version.json" in uploaded)
    version_jobs.blocksci_rows(stage)
    monkeypatch.setattr(stage.storage, "copy_text", lambda _text, uri: reported.append((uri, index.exists())))
    failed = case != "ok"
    assert stage.finalize(int(case == "body-error")) == int(failed)
    assert index.exists() is failed
    # The report follows the deletion and is sent also when the index stayed.
    assert reported == [("s3://b/report.json", failed)]


def test_a_failed_version_still_reports_the_index_it_leaves(tmp_path, monkeypatch):
    from coinjoin_pipeline.node import blocksci_analysis_jobs, version_jobs

    persistent = {"index_dir": str(tmp_path), "storage_report_uri": "s3://b/report.json"}
    common = {"stage": "blocksci-v2", "run_id": "c", "run_prefix": "s3://b/c", "endpoint": "e", "credentials": "c"}
    settings = {**common, "profile": "p", "persistent": persistent, "discard_index": str(tmp_path)}
    stage = Stage(settings, tmp_path / "scratch")  # type: ignore[arg-type]

    def fail(_stage):
        raise RuntimeError("the version failed")

    monkeypatch.setattr(blocksci_analysis_jobs, "blocksci_analysis", fail)
    with pytest.raises(RuntimeError):
        version_jobs.blocksci_rows(stage)
    reported = []
    monkeypatch.setattr(stage.storage, "copy_text", lambda text, uri: reported.append(json.loads(text)["stage"]))
    stage.finalize(1)
    assert reported == ["blocksci-v2"] and tmp_path.is_dir()


def test_the_comparison_waits_for_every_version(tmp_path, monkeypatch):
    config = resolved(EMULATION, tmp_path)
    runs = version_comparison.version_runs(config)
    plan = version_comparison.version_comparison_plan(version_comparison.version_stages(config, runs))
    last = plan.get("version-comparison")
    assert last is not None and last.dependencies == ("coinjoin-analysis-v1", "coinjoin-analysis-v2")
    assert [stage.name for stage in plan.dependents_of("coinjoin-analysis-v2")] == ["version-comparison"]


def test_an_unreachable_github_stops_the_launch(monkeypatch):
    monkeypatch.undo()

    def refused(*_args, **_kwargs):
        raise OSError("refused")

    monkeypatch.setattr(version_comparison.urllib.request, "urlopen", refused)
    with pytest.raises(PBSError, match="does not name a commit"):
        version_comparison.github_commit("a/b", "main")


@pytest.mark.parametrize("name", ["compare-versions-emulation", "compare-versions-mainnet", "compare-versions-mainnet-all"])
def test_the_examples_are_valid(name, tmp_path, monkeypatch):
    path = tmp_path / "example.yaml"
    text = (REPO / "examples" / f"{name}.yaml").read_text(encoding="utf-8").replace("<login>", "login")
    assert yaml.safe_load(text)["action"] == "compare-versions"
    path.write_text(text, encoding="utf-8")
    config = load_configuration(["run", str(path), "--runs-root", str(tmp_path)])
    assert RunContext.prepare(config).config.versions


def test_only_the_emulation_comes_from_the_stored_run(tmp_path):
    settings = {
        "stage": "s",
        "run_id": "stored-1",
        "run_prefix": "s3://b/compare",
        "input_prefix": "s3://b/stored-1",
        "endpoint": "e",
        "credentials": "c",
        "profile": "p",
    }
    stage = Stage(settings, tmp_path)  # type: ignore[arg-type]
    assert stage.source("coinjoin_emulator_data/data/btc-node") == "s3://b/stored-1/coinjoin_emulator_data/data/btc-node"
    assert stage.source(".pipeline/exporters") == "s3://b/compare/.pipeline/exporters"
    assert stage.source("versions/blocksci-v1/blocksci-analysis_data").startswith("s3://b/compare/")


def test_dumplings_counts_missed_tx0_records_by_reason(tmp_path):
    from coinjoin_pipeline.node.version_scan import tx0_notes

    misses = tmp_path / "Tx0CandidateMisses.txt"
    assert tx0_notes(tmp_path) == []
    misses.write_text("")
    assert tx0_notes(tmp_path) == []
    misses.write_text(f"123 {'a' * 64} unresolved\n")
    assert tx0_notes(tmp_path) == ["Tx0 candidates (unresolved): 1"]
    misses.write_text(f"123 {'a' * 64} unresolved\n\n124 {'b' * 64} not-candidate\n124 {'c' * 64} unresolved\n")
    assert tx0_notes(tmp_path) == ["Tx0 candidates (not-candidate): 1", "Tx0 candidates (unresolved): 2"]
