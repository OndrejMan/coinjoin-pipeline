"""Mainnet synchronization and standalone parser progress and memory samples."""
# ruff: noqa: F811  (tests take the imported fixtures as arguments)

import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from coinjoin_pipeline.node import blocksci_jobs, mainnet_jobs, mainnet_memory
from coinjoin_pipeline.node.mainnet_memory import ResourceSampler
from coinjoin_pipeline.node.parser_progress import ParserProgress

# The fixtures come from the synchronization tests; pytest finds them by these names.
from test_mainnet_sync import config, worker  # noqa: F401


def test_cgroup_memory_reads_v1_and_v2(tmp_path):
    v2 = tmp_path / "v2"
    (v2 / "sys/job").mkdir(parents=True)
    (v2 / "cgroup").write_text("0::/job\n")
    (v2 / "sys/job/memory.stat").write_text("anon 100\nfile 200\n")
    (v2 / "sys/job/memory.max").write_text("4096\n")
    assert mainnet_memory.cgroup_memory(v2 / "cgroup", v2 / "sys") == {"anon": 100, "file": 200, "limit": 4096}
    (v2 / "sys/job/memory.swap.current").write_text("0")
    (v2 / "sys/job/memory.events").write_text("max 9\noom 2\noom_kill 1\n")
    assert mainnet_memory.cgroup_memory(v2 / "cgroup", v2 / "sys") == {
        "anon": 100, "file": 200, "limit": 4096, "swap": 0, "oom": 2, "oom_kill": 1,
    }
    v1 = tmp_path / "v1"
    (v1 / "sys/memory/job").mkdir(parents=True)
    (v1 / "cgroup").write_text("4:memory:/job\n")
    (v1 / "sys/memory/job/memory.stat").write_text("total_rss 7\ntotal_cache 9\ntotal_swap 4\n")
    (v1 / "sys/memory/job/memory.limit_in_bytes").write_text("99\n")
    assert mainnet_memory.cgroup_memory(v1 / "cgroup", v1 / "sys") == {"anon": 7, "file": 9, "limit": 99, "swap": 4}


def test_process_memory_sums_only_this_jobs_processes(tmp_path):
    # Worker 5 -> apptainer starter 10 -> bitcoind 11, and two Dumplings processes under it;
    # another job's bitcoind (21 under 20) and an unrelated process do not count.
    for pid, parent, name, anon in (
        (5, 1, "python3", 90),
        (10, 5, "starter", 1),
        (11, 10, "bitcoind", 2),
        (12, 10, "dotnet", 3),
        (13, 12, "dotnet", 4),
        (14, 10, "blocksci_parser", 6),
        (20, 1, "starter", 1),
        (22, 20, "blocksci_parser", 30),
        (21, 20, "bitcoind", 70),
        (30, 5, "bash", 50),
    ):
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_text(
            f"Name:\t{name}\nPPid:\t{parent}\nRssAnon:\t{anon} kB\nRssFile:\t1 kB\n"
        )
    memory = mainnet_memory.process_memory(proc=tmp_path, root=5)
    assert memory["bitcoind"] == {"rss_anon": 2048, "rss_file": 1024, "processes": 1}
    assert memory["dotnet"] == {"rss_anon": 7168, "rss_file": 2048, "processes": 2}
    assert memory["blocksci_parser"]["rss_anon"] == 6144
    assert set(memory) == {"bitcoind", "dotnet", "blocksci_parser"}


def test_process_memory_of_the_running_worker_finds_its_own_child():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(5)"])
    try:
        names = {Path(sys.executable).name, Path(sys.executable).resolve().name, "python3"}
        memory = mainnet_memory.process_memory(names=tuple(names))
    finally:
        child.kill()
        child.wait()
    assert sum(entry["processes"] for entry in memory.values()) >= 1


def test_resource_peaks_follow_the_phase_and_reach_the_progress(worker, monkeypatch):
    values = iter([{"anon": 5}, {"anon": 9}, {"anon": 3}])
    monkeypatch.setattr(mainnet_memory, "cgroup_memory", lambda: next(values))
    monkeypatch.setattr(mainnet_memory, "process_memory", lambda: {})
    worker.stage = "producer"
    worker.sampler = ResourceSampler(worker.logs / "resources.jsonl", worker.resource_context)
    # Each report samples once itself.
    worker.progress("core-sync", height=7)
    worker.sampler.sample()
    worker.progress("dumplings-scan")
    assert worker.sampler.snapshot() == {"core-sync": {"cgroup_anon": 9}, "dumplings-scan": {"cgroup_anon": 3}}
    progress = json.loads((worker.run / "producer.json").read_text())
    assert progress["memory_peaks"] == {"core-sync": {"cgroup_anon": 9}, "dumplings-scan": {"cgroup_anon": 3}}
    assert len((worker.logs / "resources.jsonl").read_text().splitlines()) == 2
    assert worker.last_height == 7


def test_parser_tracks_batches_partial_headings_and_long_progress_bars(tmp_path):
    log = tmp_path / "blocksci.log"
    cursor = ParserProgress()
    assert cursor.read(log)["percent"] is None

    def append(chunk):
        with log.open("ab") as output:
            output.write(chunk)
        return cursor.read(log)

    assert append(b"\r81.20% done, Block 800000/978001")["phase"] == "blocksci-blocks"
    assert append(b"\nUpdating spent outputs\n\r1.00% done")["phase"] == "blocksci-spent"
    assert append(b"\r81.21% done, Block 800010/978001\nUpdating ha")["phase"] == "blocksci-blocks"
    heading = append(b"sh index\n")
    assert heading["phase"] == "blocksci-hash" and heading["percent"] is None
    progress = append(b"\r2.00% done" * 10000 + b"\r3.25% done")
    assert progress == {"phase": "blocksci-hash", "height": 800010, "percent": 3.25, "detail": "done"}
    assert cursor.read(log) == progress
    assert append(b"\nUpdating address index\n\r0.00% done")["phase"] == "blocksci-address"
    log.write_bytes(b"Starting again\n")
    assert cursor.read(log) == {"phase": "blocksci-parse", "percent": None, "detail": None}


def test_sync_reports_the_phase_of_the_sample(worker, monkeypatch):
    worker.stage = "blocksci"
    worker.logs.mkdir(parents=True)
    (worker.logs / "blocksci.log").write_bytes(b"Updating hash index\n\r14.00% done")
    worker.sampler = ResourceSampler(worker.logs / "resources.jsonl", worker.resource_context)
    monkeypatch.setattr(worker, "publish_json", Mock())
    monkeypatch.setattr(mainnet_memory, "cgroup_memory", lambda: {"anon": 10, "file": 20})
    mainnet_jobs.parse_progress(worker)
    report = json.loads((worker.run / "blocksci.json").read_text())
    assert (report["phase"], report["percent"]) == ("blocksci-hash", 14)
    assert report["memory_peaks"]["blocksci-hash"] == {"cgroup_anon": 10, "cgroup_file": 20}


@pytest.mark.parametrize("fail", [False, True])
def test_standalone_parser_publishes_samples_and_peaks_even_on_failure(tmp_path, monkeypatch, fail):
    stage = Mock(work=tmp_path, runs_root=tmp_path, run_id="run")
    stage.name = "blocksci-parse"
    stage.settings = {"job_log": "parser.log", "log_prefix": "s3://bucket/logs"}
    output = tmp_path / "logs"
    output.mkdir()
    monkeypatch.setattr(mainnet_memory, "cgroup_memory", lambda: {"anon": 7, "file": 20, "limit": 100})
    monkeypatch.setattr(mainnet_memory, "process_memory", lambda: {"blocksci_parser": {"rss_anon": 5, "rss_file": 9}})

    def parse(*args, **kwargs):
        (output / "parser.log").write_bytes(b"Updating address index\n\r0.50% done")
        if fail:
            raise subprocess.CalledProcessError(19, "parser")

    stage.singularity.side_effect = parse
    if fail:
        with pytest.raises(subprocess.CalledProcessError) as error:
            blocksci_jobs.run_parser(stage, "parse", tmp_path, 20, "parsing", monitor=True)
        assert error.value.returncode == 19
    else:
        blocksci_jobs.run_parser(stage, "parse", tmp_path, 20, "parsing", monitor=True)
    assert [call.args[1] for call in stage.storage.copy.call_args_list] == [
        "s3://bucket/logs/blocksci-parse.progress.json", "s3://bucket/logs/blocksci-parse.resources.jsonl"
    ]
    summary = json.loads((output / "blocksci-parse.progress.json").read_text())
    samples = (output / "blocksci-parse.resources.jsonl").read_text().splitlines()
    assert len(samples) >= 2
    assert json.loads(samples[-1])["phase"] == "blocksci-address"
    assert summary["percent"] == 0.5
    assert summary["memory_peaks"]["blocksci-address"] == {
        "cgroup_anon": 7, "cgroup_file": 20, "blocksci_parser_rss_anon": 5, "blocksci_parser_rss_file": 9,
    }


def test_diagnostic_upload_failure_does_not_change_parser_result(tmp_path):
    stage = Mock(work=tmp_path)
    stage.name = "blocksci-update"
    stage.settings = {"job_log": "update.log", "log_prefix": "s3://bucket/logs"}
    stage.storage.copy.side_effect = subprocess.TimeoutExpired("s5cmd", 5)
    with blocksci_jobs.parser_monitor(stage, True):
        pass
    assert stage.storage.copy.call_count == 2
