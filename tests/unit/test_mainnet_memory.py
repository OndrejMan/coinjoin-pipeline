"""The memory every mainnet job records: the cgroup's and Bitcoin Core's and Dumplings' own."""
# ruff: noqa: F811  (tests take the imported fixtures as arguments)

import json
import subprocess
import sys
from pathlib import Path

from coinjoin_pipeline.execution import mainnet_worker
from coinjoin_pipeline.execution.mainnet_worker import ResourceSampler

# The fixtures come from the synchronization tests; pytest finds them by these names.
from test_mainnet_sync import config, worker  # noqa: F401


def test_cgroup_memory_reads_v1_and_v2(tmp_path):
    v2 = tmp_path / "v2"
    (v2 / "sys/job").mkdir(parents=True)
    (v2 / "cgroup").write_text("0::/job\n")
    (v2 / "sys/job/memory.stat").write_text("anon 100\nfile 200\n")
    (v2 / "sys/job/memory.max").write_text("4096\n")
    assert mainnet_worker.cgroup_memory(v2 / "cgroup", v2 / "sys") == {"anon": 100, "file": 200, "limit": 4096}
    v1 = tmp_path / "v1"
    (v1 / "sys/memory/job").mkdir(parents=True)
    (v1 / "cgroup").write_text("4:memory:/job\n")
    (v1 / "sys/memory/job/memory.stat").write_text("total_rss 7\ntotal_cache 9\n")
    (v1 / "sys/memory/job/memory.limit_in_bytes").write_text("99\n")
    assert mainnet_worker.cgroup_memory(v1 / "cgroup", v1 / "sys") == {"anon": 7, "file": 9, "limit": 99}


def test_process_memory_sums_only_this_jobs_core_and_dumplings(tmp_path):
    # Worker 5 -> apptainer starter 10 -> bitcoind 11, and two Dumplings processes under it;
    # another job's bitcoind (21 under 20) and an unrelated process do not count.
    for pid, parent, name, anon in (
        (5, 1, "python3", 90),
        (10, 5, "starter", 1),
        (11, 10, "bitcoind", 2),
        (12, 10, "dotnet", 3),
        (13, 12, "dotnet", 4),
        (20, 1, "starter", 1),
        (21, 20, "bitcoind", 70),
        (30, 5, "bash", 50),
    ):
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_text(
            f"Name:\t{name}\nPPid:\t{parent}\nRssAnon:\t{anon} kB\nRssFile:\t1 kB\n"
        )
    memory = mainnet_worker.process_memory(proc=tmp_path, root=5)
    assert memory["bitcoind"] == {"rss_anon": 2048, "rss_file": 1024, "processes": 1}
    assert memory["dotnet"] == {"rss_anon": 7168, "rss_file": 2048, "processes": 2}
    assert set(memory) == {"bitcoind", "dotnet"}


def test_process_memory_of_the_running_worker_finds_its_own_child():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(5)"])
    try:
        names = {Path(sys.executable).name, Path(sys.executable).resolve().name, "python3"}
        memory = mainnet_worker.process_memory(names=tuple(names))
    finally:
        child.kill()
        child.wait()
    assert sum(entry["processes"] for entry in memory.values()) >= 1


def test_resource_peaks_follow_the_phase_and_reach_the_progress(worker, monkeypatch):
    values = iter([{"anon": 5}, {"anon": 9}, {"anon": 3}])
    monkeypatch.setattr(mainnet_worker, "cgroup_memory", lambda: next(values))
    monkeypatch.setattr(mainnet_worker, "process_memory", lambda: {})
    worker.stage = "producer"
    worker.sampler = ResourceSampler(worker)
    # Each report samples once itself.
    worker.progress("core-sync", height=7)
    worker.sampler.sample()
    worker.progress("dumplings-scan")
    assert worker.sampler.snapshot() == {"core-sync": {"cgroup_anon": 9}, "dumplings-scan": {"cgroup_anon": 3}}
    progress = json.loads((worker.run / "producer.json").read_text())
    assert progress["memory_peaks"] == {"core-sync": {"cgroup_anon": 9}, "dumplings-scan": {"cgroup_anon": 3}}
    assert len((worker.logs / "resources.jsonl").read_text().splitlines()) == 2
    assert worker.last_height == 7
