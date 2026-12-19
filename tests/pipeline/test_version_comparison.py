"""compare-versions: which configurations it accepts and the jobs it renders."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
from pathlib import Path
from unittest.mock import create_autospec

import pytest
import yaml

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution import version_comparison
from coinjoin_pipeline.execution.markers import RunFailedError
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.execution.version_rules import parse_version
from coinjoin_pipeline.node.stage import Stage
from job_scripts import embedded_file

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
    assert resolved(values, tmp_path).experiment.action == "compare-versions"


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


# ---------------------------------------------------------------- jobs


def rendered(values: dict, tmp_path: Path, monkeypatch) -> dict[str, tuple[dict, tuple[str, ...]]]:
    """Stage name -> its settings.json and the jobs it waits for."""
    from coinjoin_pipeline.execution import stage_submission

    jobs = {}

    def record(job, _dry_run):
        jobs[job.stage] = json.loads(embedded_file(job.script, "settings.json"))

    monkeypatch.setattr(stage_submission, "submit_pbs_job", record)
    version_comparison.compare_versions(resolved({**values, "dry_run": True}, tmp_path))
    return jobs


def test_every_version_reads_the_stored_run_and_writes_below_its_own(tmp_path, monkeypatch):
    values = {**EMULATION, "versions.blocksci": ["old", "new"], "versions.dumplings": ["old", "new"]}
    jobs = rendered(values, tmp_path, monkeypatch)
    assert list(jobs) == [
        "coinjoin-analysis-v1",
        "coinjoin-analysis-v2",
        "blocksci-v1",
        "blocksci-v2",
        "dumplings-v1",
        "dumplings-v2",
        "version-comparison",
    ]
    for stage, settings in list(jobs.items())[:-1]:
        assert settings["run_prefix"] == "s3://bucket/runs/compare-1"
        assert settings["run_id"] == "stored-1"
        assert settings["input_prefix"] == "s3://bucket/runs/stored-1"
        assert settings["output_prefix"] == f"s3://bucket/runs/compare-1/versions/{stage}"
        # The markers of every job lie in the comparison's prefix under its own name.
        assert settings["stage"] == stage
    assert jobs["coinjoin-analysis-v2"]["image_source"] == ["crocs-muni/coinjoin-analysis", COMMIT]
    assert "image_source" not in jobs["coinjoin-analysis-v1"]
    assert jobs["blocksci-v2"]["image"] == "docker://ghcr.io/ondrejman/blocksci-complete:new"
    assert "blocksci-complete:new" in jobs["blocksci-v2"]["command"]
    assert jobs["dumplings-v2"]["dumplings_image"] == "docker://ghcr.io/ondrejman/dumplings:new"
    last = jobs["version-comparison"]
    assert last["run_id"] == "compare-1"
    assert last["downloads"][0] == "versions/coinjoin-analysis-v1/coinjoin-analysis_data"
    assert set(last["plan"]["components"]) == {"coinjoin-analysis", "blocksci", "dumplings"}


def test_mainnet_runs_a_later_version_also_with_the_references_data(tmp_path, monkeypatch):
    jobs = rendered(MAINNET, tmp_path, monkeypatch)
    assert list(jobs) == [
        "coinjoin-analysis-v1",
        "coinjoin-analysis-v2",
        "coinjoin-analysis-v2-data-v1",
        "version-comparison",
    ]
    crossed = jobs["coinjoin-analysis-v2-data-v1"]
    assert crossed["job"] == "version-rows"
    assert crossed["data_image"] == jobs["coinjoin-analysis-v1"]["image"]
    assert crossed["image_source"] == ["crocs-muni/coinjoin-analysis", COMMIT]
    assert jobs["coinjoin-analysis-v2"]["data_image"] is None
    single = rendered({**MAINNET, "versions.separate_data": False}, tmp_path, monkeypatch)
    assert "coinjoin-analysis-v2-data-v1" not in single


def test_mainnet_blocksci_versions_read_the_kept_index(tmp_path, monkeypatch):
    jobs = rendered(MAINNET_ALL, tmp_path, monkeypatch)
    assert "blocksci-v2-parse" not in jobs
    for stage in ("blocksci-v1", "blocksci-v2"):
        settings = jobs[stage]
        assert settings["job"] == "version-blocksci-rows"
        assert settings["persistent"]["index_dir"] == "/scratch/multijob-brno/user/blocksci-mainnet"
        # The index was written by the image of the synchronization, not of the version.
        assert settings["any_index_image"] is True
        assert "discard_index" not in settings
    assert jobs["blocksci-v2"]["image"].endswith("blocksci-complete:new")


def test_shared_index_receives_the_requested_hash_for_every_version(tmp_path, monkeypatch):
    pin = {"blocksci.max_block": 7, "blocksci.expected_block_hash": "a" * 64}
    jobs = rendered({**MAINNET_ALL, **pin}, tmp_path, monkeypatch)
    for name in ("blocksci-v1", "blocksci-v2"):
        assert "--max-block 7 --expected-block-hash " + "a" * 64 in jobs[name]["command"]


def test_a_mainnet_version_with_its_own_index_parses_reads_and_deletes_it(tmp_path, monkeypatch):
    report = {"blocksci.storage_report_uri": "s3://bucket/mainnet/sync/multijob-storage.json"}
    jobs = rendered({**MAINNET_ALL, **OWN_INDEX, **report}, tmp_path, monkeypatch)
    # Only the jobs that fill the multijob or free it report what it holds.
    assert {name: job["persistent"]["storage_report_uri"] for name, job in jobs.items() if job.get("persistent")} == {
        "blocksci-v1": None,
        "blocksci-v2-parse": report["blocksci.storage_report_uri"],
        "blocksci-v2": report["blocksci.storage_report_uri"],
    }
    own = "/scratch/multijob-plzen/user/compare/compare-1/blocksci-v2"
    parse = jobs["blocksci-v2-parse"]
    assert (parse["job"], parse["persistent"]["index_dir"]) == ("blocksci-parse", own)
    assert (parse["source"]["max_block"], parse["source"]["expected_hash"]) == (978660, "b" * 64)
    assert "--max-block 978661" in parse["command"]
    assert jobs["blocksci-v2"]["discard_index"] == own
    # The reference keeps reading the production index, at the same height, and never deletes it.
    assert "blocksci-v1-parse" not in jobs
    assert "discard_index" not in jobs["blocksci-v1"]
    for stage in ("blocksci-v1", "blocksci-v2"):
        assert "--max-block 978660" in jobs[stage]["command"]
        assert "--expected-block-hash " + "b" * 64 in jobs[stage]["command"]
    config = resolved({**MAINNET_ALL, **OWN_INDEX}, tmp_path)
    planned = version_comparison.version_stages(config.experiment, version_comparison.version_runs(config.experiment))
    stages = {stage.name: stage.dependencies for stage in planned}
    assert stages["blocksci-v2"] == ("blocksci-v2-parse",)
    assert stages["blocksci-v1"] == ()


@pytest.mark.parametrize("marker", ["done", "failed", "missing"])
def test_custom_local_comparison_needs_success_even_when_the_report_exists(tmp_path, marker):
    uv = tmp_path / "uv"
    uv.write_text("""#!/bin/bash
set -eu
run="$FAKE_S3/bucket/runs/custom-1"
mkdir -p "$run/.pbs" "$run/versionComparison_data"
echo report > "$run/versionComparison_data/version_comparison.md"
if [ "$MARKER" != missing ]; then touch "$run/.pbs/version-comparison.$MARKER"; fi
""")
    uv.chmod(0o755)
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", TMPDIR=str(tmp_path), MARKER=marker,
               COMPARE_RUN=str(tmp_path / "stored"), COMPARE_VERSIONS="  blocksci: [old, new]")
    run = subprocess.run(["bash", REPO / "tests/test-compare-versions-local.sh"], env=env, capture_output=True, text=True)
    assert "report" in run.stdout.splitlines()
    assert (run.returncode == 0) == (marker == "done"), run.stdout + run.stderr


def test_one_job_scans_mainnet_with_every_dumplings_version(tmp_path, monkeypatch):
    jobs = rendered(MAINNET_ALL, tmp_path, monkeypatch)
    assert not {"dumplings-v1", "dumplings-v2"} & set(jobs)
    scan = jobs["dumplings-scan"]
    assert scan["versions"] == [
        {"stage": "dumplings-v1", "image": None},
        {"stage": "dumplings-v2", "image": "docker://ghcr.io/ondrejman/dumplings:new"},
    ]
    assert scan["output_prefix"] == "s3://bucket/runs/compare-1/versions"
    assert scan["core_backup_uri"] == "s3://bucket/mainnet/core"
    downloads = jobs["version-comparison"]["downloads"]
    assert "versions/dumplings-v1/version-rows_data" in downloads
    assert all(name.endswith("version-rows_data") for name in downloads)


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
    runs = version_comparison.version_runs(config.experiment)
    from coinjoin_pipeline.storage.s3 import S3Target

    plan = version_comparison.VersionScripts(config.experiment, S3Target.from_args(config.experiment), runs).plan()
    last = plan.get("version-comparison")
    assert last is not None and last.dependencies == ("coinjoin-analysis-v1", "coinjoin-analysis-v2")
    assert [stage.name for stage in plan.dependents_of("coinjoin-analysis-v2")] == ["version-comparison"]


def test_comparison_uses_the_same_storage_and_scheduler_order_as_analysis(tmp_path, monkeypatch):
    from coinjoin_pipeline.execution import stage_submission

    events = []
    jobs = []

    def submit(job, dry_run):
        assert not dry_run
        jobs.append(job)
        events.append(job.stage)
        return f"{len(jobs)}.server"

    monkeypatch.setattr(version_comparison, "ensure_no_active_pbs_submission", lambda _: events.append("overlap"))
    monkeypatch.setattr(version_comparison, "_check_storage", lambda *_: events.append("check"))
    monkeypatch.setattr(version_comparison, "ensure_staged_exporters", lambda _: events.append("stage"))
    monkeypatch.setattr(stage_submission, "clear_s3_stage_markers", lambda *_: events.append("clear"))
    monkeypatch.setattr(stage_submission, "submit_pbs_job", submit)
    monkeypatch.setattr(stage_submission, "upload_s3_job_id", lambda *args: events.append(args[-1].read_text().strip()))
    version_comparison.compare_versions(resolved({**EMULATION, "detach": True}, tmp_path))

    assert events == [
        "overlap", "check", "stage",
        "clear", "coinjoin-analysis-v1", "1.server",
        "clear", "coinjoin-analysis-v2", "2.server",
        "clear", "version-comparison", "3.server",
    ]
    assert [job.dependencies for job in jobs] == [(), (), ("1.server", "2.server")]


def test_detached_comparison_points_at_its_pbs_jobs(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(version_comparison, "submit_comparison", lambda *_: {})
    config = resolved({**EMULATION, "detach": True}, tmp_path / "my runs")
    version_comparison.compare_versions(config)
    command = capsys.readouterr().out.split("Follow the jobs with `")[1].split("`")[0]
    from coinjoin_pipeline import cli, watch

    marker = config.launch.runs_path / "compare-1/.pbs/version-comparison.jobid"
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text("123.server")
    monkeypatch.setattr(watch, "_kubernetes_sources", lambda *_: pytest.fail("unexpected Kubernetes watch"))
    details = create_autospec(watch.job_details, return_value={"Output_Path": "node:/logs/job"})
    monkeypatch.setattr(watch, "job_details", details)
    jobs = {}
    monkeypatch.setattr(watch, "stream_sources", lambda *_, **kw: jobs.update(kw["pbs_jobs"]) or 0)
    assert cli.main(shlex.split(command)[1:]) == 0
    details.assert_called_once()
    assert details.call_args.args == ("123.server",)
    assert jobs["pbs:version-comparison"].observed.job_id == "123.server"


def test_a_difference_fails_the_command_after_its_result_is_printed(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(version_comparison, "submit_comparison", lambda *_: {})

    def wait(*_):
        raise RunFailedError("version-comparison")

    monkeypatch.setattr(version_comparison, "wait_for_pbs_graph", wait)
    monkeypatch.setattr(version_comparison, "s3_json", lambda *_: {"summary": ["result: different"]})
    with pytest.raises(RunFailedError):
        version_comparison.compare_versions(resolved(EMULATION, tmp_path))
    assert "[compare-versions] result: different" in capsys.readouterr().out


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
    assert RunContext.prepare(config).config.experiment.versions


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
