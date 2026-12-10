"""compare-versions: which configurations it accepts and the jobs it renders."""

from __future__ import annotations

import json

import pytest

from coinjoin_pipeline.node.stage import Stage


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
