from dataclasses import asdict, replace
import hashlib
import json
from pathlib import Path
import subprocess
import os
import re
import shutil
import sys
from unittest import mock

import pytest

from coinjoin_pipeline.context import resolve_run_images
from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import resolve_configuration
from coinjoin_pipeline.execution import stage_submission, mainnet_sync, mainnet_sync_rules
from coinjoin_pipeline.execution import markers
from coinjoin_pipeline.node import mainnet_jobs, mainnet_restore
from coinjoin_pipeline.node import mainnet_runtime
from coinjoin_pipeline.node import mainnet_worker
from coinjoin_pipeline.node.index_store import IndexStore
from job_scripts import embedded_file
from coinjoin_pipeline.node.blocksci_index import check_manifest
from coinjoin_pipeline.node.blocksci_jobs import check_source
from coinjoin_pipeline.execution.pbs.validation import PBSError
from coinjoin_pipeline.node.s5client import S5Error
from coinjoin_pipeline.node.mainnet_dumplings import publish_dumplings, restore_dumplings, scanner_complete
from coinjoin_pipeline.node.mainnet_jobs import require_ready
from coinjoin_pipeline.node.mainnet_worker import (
    Worker,
    resume_file,
    atomic_json,
    resume_signature,
)


@pytest.fixture(autouse=True)
def no_core_settle_wait(monkeypatch):
    monkeypatch.setattr(mainnet_worker, "CORE_SETTLE_SECONDS", 0)


@pytest.fixture
def config(tmp_path):
    return resolve_run_images(resolve_configuration(
        PipelineConfiguration.from_mapping(
            {
                "action": "mainnet-sync",
                "run_id": "mainnet-sync-local-1",
                "runs_root": str(tmp_path / "runs"),
                "artifacts": {
                    "endpoint_url": "http://127.0.0.1:9000",
                    "credentials_file": str(tmp_path / "credentials"),
                    "profile": "local",
                },
                "mainnet": {
                    "root": str(tmp_path / "core"),
                    "state_uri": "s3://local/sync",
                    "backup_uri": "s3://local/core",
                    "blocks_uri": "s3://local/blocks",
                    "dumplings_uri": "s3://local/dumps",
                },
                "blocksci": {"index_dir": str(tmp_path / "index"), "index_backup_uri": "s3://local/index"},
            }
        )
    ))[0]


def test_restore_check_never_touches_the_working_dataset_or_sync_state(config):
    script = mainnet_sync.render_restore_check(config)
    settings = json.loads(embedded_file(script, "settings.json"))

    assert settings["root"].startswith("@WORK@/") and settings["index_dir"].startswith("@WORK@/")
    assert settings["state_uri"].startswith(config.experiment.mainnet.state_uri.rstrip("/") + "-restore-check/")
    assert settings["index_lock"] is None and settings["measure_download"] is True
    assert "select=1:ncpus=2:mem=4gb:scratch_ssd=200gb" in script
    assert 'run.py" "$WORK/settings.json" restore' in script


def test_every_script_is_self_contained_and_syntactically_valid(config):
    locks = {
        "restore": "exclusive",
        "reindex": None,
        "blocksci": "exclusive",
        "checkpoint": "shared",
        "producer": None,
        "pack": None,
        "clear": "exclusive",
    }
    for stage in mainnet_sync.SYNC_STAGES:
        script = mainnet_sync.render_sync(config, stage)
        subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        assert "def scanner_complete" in script
        settings = json.loads(embedded_file(script, "settings.json"))
        assert settings["index_lock"] == locks[stage]
        assert settings["poll_seconds"] == 300
        assert "rm -rf" not in script
        assert script.rstrip().endswith(f'"$WORK/settings.json" {stage}')
        assert "clean_scratch" not in script
        assert '"log_root": ' + json.dumps(str(config.launch.runs_path / config.experiment.run_id / "logs")) in script
    assert not config.experiment.stages.blocksci


def test_shipped_worker_imports_only_the_shipped_package(config, tmp_path):
    script = mainnet_sync.render_sync(config, "producer")
    for name in re.findall(r'^cat >"\$WORK/([^"]+)" <<', script, flags=re.MULTILINE):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(embedded_file(script, name))
    # -S leaves out site-packages, where the development install of coinjoin_pipeline lives.
    probe = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from coinjoin_pipeline.node import mainnet_runtime, mainnet_worker; "
        "print(mainnet_runtime.__file__); print(mainnet_worker.S5Client.__module__)"
    )
    result = subprocess.run(
        [sys.executable, "-S", "-c", probe, str(tmp_path)], capture_output=True, text=True, check=True
    )
    shipped, client = result.stdout.split()
    assert Path(shipped).is_relative_to(tmp_path)
    assert client == "coinjoin_pipeline.node.s5client"


def test_checkpoint_job_defaults_to_little_memory(config):
    resources = {stage: mainnet_sync_rules.resources(config.experiment, stage) for stage in mainnet_sync.SYNC_STAGES}
    assert resources["blocksci"].mem == "96gb"
    assert resources["checkpoint"].mem == "4gb"
    assert resources["restore"].mem == "2gb"
    assert resources["checkpoint"].ncpus == 4


@pytest.mark.parametrize(
    ("cgroup", "stat", "content", "expected"),
    [
        ("0::/pbs/job.1\n", "pbs/job.1/memory.stat", "file 900\nanon 123\n", 123),
        ("4:memory:/pbs/job.1\n3:cpu,cpuacct:/pbs/job.1\n", "memory/pbs/job.1/memory.stat", "rss 5\ntotal_rss 456\n", 456),
        ("3:cpu:/pbs/job.1\n", "memory/pbs/job.1/memory.stat", "total_rss 1\n", None),
        ("0::/pbs/job.1\n", "elsewhere/memory.stat", "anon 1\n", None),
    ],
)
def test_blocksci_job_reads_anonymous_memory_without_page_cache(tmp_path, cgroup, stat, content, expected):
    proc = tmp_path / "cgroup"
    proc.write_text(cgroup)
    (tmp_path / "sys" / stat).parent.mkdir(parents=True)
    (tmp_path / "sys" / stat).write_text(content)
    assert mainnet_jobs.cgroup_anon_bytes(proc, tmp_path / "sys") == expected


def test_every_job_must_use_the_same_multijob(config):
    changed = replace(config.experiment, pbs=replace(config.experiment.pbs, checkpoint=replace(config.experiment.pbs.checkpoint, multijob="brno")))
    assert "All jobs must request the same multijob location" in mainnet_sync_rules.configuration_errors(changed)


def test_dependencies_are_persisted_and_rolled_back(config, monkeypatch):
    calls, cancelled = [], []

    def submit(job, _dry):
        calls.append(job)
        if len(calls) == 2:
            raise RuntimeError("scheduler refused second job")
        return "101.local"

    monkeypatch.setattr(stage_submission, "submit_pbs_job", submit)
    monkeypatch.setattr(markers, "qdel_pbs_job", lambda job: cancelled.append(job) or True)
    with pytest.raises(RuntimeError, match="scheduler refused"):
        mainnet_sync.submit_sync(config)
    assert [job.stage for job in calls] == ["mainnet-restore", "mainnet-producer"]
    assert calls[1].dependencies == ("101.local",)
    assert cancelled == ["101.local"]
    assert (config.launch.runs_path / config.experiment.run_id / ".pbs/mainnet-restore.jobid").read_text().strip() == "101.local"


def test_jobs_are_chained_in_order(config, monkeypatch):
    calls = []
    monkeypatch.setattr(
        stage_submission, "submit_pbs_job", lambda job, _dry: calls.append(job) or f"{100 + len(calls)}.local"
    )
    enabled = replace(config.experiment.mainnet, clear_after_sync=True)
    mainnet_sync.submit_sync(replace(config, experiment=replace(config.experiment, mainnet=enabled)))
    # An ordinary synchronization has no reindex job; a reanalysis puts it right after the restore.
    assert [job.stage for job in calls] == [f"mainnet-{stage}" for stage in mainnet_sync.SYNC_STAGES if stage != "reindex"]
    assert [job.dependencies for job in calls] == [
        (),
        ("101.local",),
        ("102.local",),
        ("103.local",),
        ("104.local",),
        ("105.local",),
    ]


def test_ready_marker_must_match_exact_generation():
    ready = {
        "state": "ready",
        "run_id": "old",
        "height": 500,
        "hash": "a" * 64,
        "dumplings_height": 500,
    }
    with pytest.raises(ValueError, match="exact generation"):
        require_ready(ready, "new")
    assert require_ready(ready, "old") == 500


def test_missing_and_unresolved_dumplings_state_refuses_publication(tmp_path):
    for name in ("Checkpoint.txt", "Tx0Candidates.txt", "Tx0CandidateMisses.txt"):
        (tmp_path / name).write_text("")
    (tmp_path / "LastProcessedBlockHeight.txt").write_text("500")
    atomic_json(tmp_path / "ChainCheckpoint.json", {"height": 500, "hash": "a" * 64})
    (tmp_path / "Checkpoint.txt").write_text("500\nTx0Candidates.txt 0\nTx0CandidateMisses.txt 0\n")
    scanner_complete(tmp_path, 500)
    (tmp_path / "Tx0CandidateMisses.txt").write_text("400 deadbeef unresolved\n")
    with pytest.raises(ValueError, match="unresolved"):
        scanner_complete(tmp_path, 500)
    (tmp_path / "Tx0CandidateMisses.txt").unlink()
    with pytest.raises(ValueError, match="missing"):
        scanner_complete(tmp_path, 500)


def test_resume_requires_real_file_and_offset(tmp_path):
    index, blocks = tmp_path / "index", tmp_path / "blocks"
    blocks.mkdir()
    atomic_json(
        index / "parsed/parser/blockList.dat.resume.json",
        {"schema_version": 1, "file_number": 7, "data_offset": 8, "block_size": 80},
    )
    with pytest.raises(ValueError, match="missing or truncated"):
        resume_file(index, blocks)
    (blocks / "blk00007.dat").write_bytes(bytes(88))
    assert resume_file(index, blocks) == 7
    original = resume_signature(index, blocks)
    with (blocks / "blk00007.dat").open("ab") as handle:
        handle.write(b"a later block")
    assert resume_signature(index, blocks) == original
    (blocks / "blk00007.dat").write_bytes(b"changed!" + bytes(100))
    assert resume_signature(index, blocks) != original


def test_nested_working_directories_are_rejected(config):
    changed = replace(config.experiment, blocksci=replace(config.experiment.blocksci, index_dir=config.experiment.mainnet.root + "/index"))
    assert any("nesting" in message for message in mainnet_sync_rules.configuration_errors(changed))


def test_scan_start_override_is_restricted_to_regtest(config):
    changed = replace(config.experiment, mainnet=replace(config.experiment.mainnet, scan_start_height=1))
    assert any("isolated regtest" in message for message in mainnet_sync_rules.configuration_errors(changed))
    regtest = replace(changed, mainnet=replace(changed.mainnet, network="bitcoin_regtest"))
    assert mainnet_sync_rules.configuration_errors(regtest) == []


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "200000"])
def test_invalid_sync_target_is_rejected(value):
    with pytest.raises(ConfigurationError):
        PipelineConfiguration.from_mapping({"mainnet": {"target_height": value}})


def test_sync_target_is_embedded_in_every_job(config):
    bounded = replace(config.experiment, mainnet=replace(config.experiment.mainnet, target_height=200000))
    assert mainnet_sync_rules.configuration_errors(bounded) == []
    for stage in mainnet_sync.SYNC_STAGES:
        assert '"target_height": 200000' in mainnet_sync.render_sync(replace(config, experiment=bounded), stage)


@pytest.mark.parametrize("target", [100, 90])
def test_bounded_sync_freezes_actual_tip_during_initial_download(worker, monkeypatch, target):
    worker.c["target_height"] = target
    snapshots = iter(
        [
            {"blocks": 50, "headers": 900000, "initialblockdownload": True},
            {"blocks": 100, "headers": 900000, "initialblockdownload": True},
            {"blocks": 102, "bestblockhash": "b" * 64},
            {"blocks": 102, "bestblockhash": "b" * 64},
        ]
    )
    calls, progress, sleeps = [], [], []

    def rpc(method, *args):
        calls.append((method, args))
        return next(snapshots) if method == "getblockchaininfo" else None

    worker.core = type("Core", (), {"poll": lambda _: None})()
    monkeypatch.setattr(worker, "rpc", rpc)
    monkeypatch.setattr(worker, "stop_core", lambda: None)
    monkeypatch.setattr(worker, "start_core", lambda offline: None)
    monkeypatch.setattr(worker, "progress", lambda *args, **kw: progress.append((args, kw)))
    monkeypatch.setattr("coinjoin_pipeline.node.mainnet_worker.time.sleep", sleeps.append)
    assert worker.synchronize_core() == {"blocks": 102, "bestblockhash": "b" * 64}
    assert ("setnetworkactive", ("false",)) in calls
    assert not any(method == "getnetworkinfo" for method, _ in calls)
    assert progress[0][0] == ("core-sync", 50, target)
    assert progress[0][1]["target_height"] == target
    assert sleeps == [1, mainnet_worker.CORE_SETTLE_SECONDS]


def test_unbounded_sync_still_waits_for_initial_download_and_headers(worker, monkeypatch):
    snapshots = iter(
        [
            {"blocks": 100, "headers": 100, "initialblockdownload": True},
            {"blocks": 100, "headers": 101, "initialblockdownload": False},
            {"blocks": 101, "headers": 101, "initialblockdownload": False},
            {"blocks": 101, "bestblockhash": "b" * 64},
            {"blocks": 101, "bestblockhash": "b" * 64},
        ]
    )
    worker.core = type("Core", (), {"poll": lambda _: None})()
    monkeypatch.setattr(
        worker, "rpc", lambda method, *args: next(snapshots) if method == "getblockchaininfo" else {"connections": 1}
    )
    monkeypatch.setattr(worker, "progress", lambda *args, **kw: None)
    monkeypatch.setattr(worker, "stop_core", lambda: None)
    monkeypatch.setattr(worker, "start_core", lambda offline: None)
    sleeps = []
    monkeypatch.setattr("coinjoin_pipeline.node.mainnet_worker.time.sleep", sleeps.append)
    assert worker.synchronize_core()["blocks"] == 101
    assert len(sleeps) == 3


def test_existing_higher_chain_is_frozen_without_rollback(worker, monkeypatch):
    worker.c["target_height"] = 100
    calls = []

    def rpc(method, *args):
        calls.append(method)
        return {"blocks": 150, "bestblockhash": "b" * 64}

    monkeypatch.setattr(worker, "rpc", rpc)
    monkeypatch.setattr(worker, "progress", lambda *args, **kw: None)
    monkeypatch.setattr(worker, "stop_core", lambda: calls.append("stop"))
    monkeypatch.setattr(worker, "start_core", lambda offline: calls.append(("start", offline)))
    monkeypatch.setattr("coinjoin_pipeline.node.mainnet_worker.time.sleep", lambda _: None)
    assert worker.synchronize_core()["blocks"] == 150
    assert calls == [
        "getblockchaininfo",
        "setnetworkactive",
        "stop",
        ("start", True),
        "getblockchaininfo",
        "getblockchaininfo",
    ]


def test_frozen_height_includes_blocks_validated_after_networking_was_disabled(worker, monkeypatch):
    worker.c["target_height"] = 400000
    state = {"height": 400013, "network": True, "stopped": False}

    def rpc(method, *args):
        if method == "setnetworkactive":
            assert args == ("false",)
            state.update(network=False, height=400019)
        elif method == "getblockchaininfo":
            return {"blocks": state["height"], "bestblockhash": str(state["height"])}
        else:
            raise AssertionError(method)

    def stop():
        assert not state["network"]
        state.update(stopped=True, height=400022)

    def start(offline):
        assert offline and state["stopped"]
        state["stopped"] = False

    monkeypatch.setattr(worker, "rpc", rpc)
    monkeypatch.setattr(worker, "stop_core", stop)
    monkeypatch.setattr(worker, "start_core", start)
    monkeypatch.setattr(worker, "progress", lambda *args, **kw: None)
    monkeypatch.setattr("coinjoin_pipeline.node.mainnet_worker.time.sleep", lambda _: None)
    assert worker.synchronize_core() == {"blocks": 400022, "bestblockhash": "400022"}
    assert not state["stopped"] and not state["network"]


def test_frozen_height_waits_for_blocks_connected_from_disk_after_the_offline_restart(worker, monkeypatch):
    worker.c["target_height"] = 400000
    heights = iter([400013, 400013, 400590, 400595, 400595])
    sleeps = []

    def rpc(method, *args):
        if method == "getblockchaininfo":
            height = next(heights)
            return {"blocks": height, "bestblockhash": str(height)}
        return None

    monkeypatch.setattr(worker, "rpc", rpc)
    monkeypatch.setattr(worker, "stop_core", lambda: None)
    monkeypatch.setattr(worker, "start_core", lambda offline: None)
    monkeypatch.setattr(worker, "progress", lambda *args, **kw: None)
    monkeypatch.setattr("coinjoin_pipeline.node.mainnet_worker.time.sleep", sleeps.append)
    assert worker.synchronize_core() == {"blocks": 400595, "bestblockhash": "400595"}
    assert sleeps == [mainnet_worker.CORE_SETTLE_SECONDS] * 3


@pytest.mark.parametrize("height", [100000, 500000])
def test_producer_reports_core_height_separately_from_scanner_progress(worker, monkeypatch, height):
    worker.c["target_height"] = height
    block_hash = "a" * 64
    reports = []
    monkeypatch.setattr(worker, "start_core", lambda _: None)
    monkeypatch.setattr(worker, "stop_core", lambda: None)
    monkeypatch.setattr(worker, "synchronize_core", lambda: {"blocks": height, "bestblockhash": block_hash})
    monkeypatch.setattr(worker, "rpc", lambda method, *args: block_hash if method == "getblockhash" else height)
    monkeypatch.setattr(worker, "container_command", lambda *args, **kwargs: list(args))
    monkeypatch.setattr(worker, "archive", lambda: None)
    monkeypatch.setattr(worker, "publish_json", lambda *args: None)

    def scan(command, name, poll):
        assert name == "dumplings"
        assert "--include-tip" in command and f"--frozen-height={height}" in command
        scanner = worker.dumps / "Scanner"
        progress = scanner / "LastProcessedBlockHeight.txt"
        for checkpoint in (None, "invalid", str(worker.scan_start - 1), str(height)):
            if checkpoint is not None:
                progress.write_text(checkpoint)
            poll()
            reports.append(json.loads((worker.run / "producer.json").read_text()))
        (scanner / "Tx0Candidates.txt").touch()
        (scanner / "Tx0CandidateMisses.txt").touch()
        (scanner / "Checkpoint.txt").write_text(f"{height}\nTx0Candidates.txt 0\nTx0CandidateMisses.txt 0\n")

    monkeypatch.setattr(worker, "run_command", scan)
    first_synchronization(worker)
    mainnet_jobs.producer(worker)
    assert [report["height"] for report in reports] == [height] * 4
    assert [report["scanner_height"] for report in reports] == [worker.scan_start - 1] * 3 + [height]
    assert [report["current"] for report in reports] == [0] * 3 + [max(0, height - worker.scan_start + 1)]
    assert all(report["total"] == max(0, height - worker.scan_start + 1) for report in reports)
    ready = json.loads((worker.run / "ready.json").read_text())
    assert ready["height"] == ready["dumplings_height"] == height


def test_producer_stops_at_the_first_unresolved_tx0_candidate(worker, monkeypatch):
    worker.c["target_height"] = 700000
    block_hash = "a" * 64
    polls = []
    monkeypatch.setattr(worker, "start_core", lambda _: None)
    monkeypatch.setattr(worker, "stop_core", lambda: None)
    monkeypatch.setattr(worker, "synchronize_core", lambda: {"blocks": 700000, "bestblockhash": block_hash})
    monkeypatch.setattr(worker, "rpc", lambda method, *args: block_hash if method == "getblockhash" else 700000)
    monkeypatch.setattr(worker, "container_command", lambda *args, **kwargs: list(args))
    monkeypatch.setattr(worker, "archive", lambda: pytest.fail("the scan must stop before the archive"))

    def scan(command, name, poll):
        misses = worker.dumps / "Scanner/Tx0CandidateMisses.txt"
        poll()
        polls.append("clean")
        misses.write_text("703965 c7589e2835 unresolved\n")
        poll()
        polls.append("unreachable")

    monkeypatch.setattr(worker, "run_command", scan)
    first_synchronization(worker)
    with pytest.raises(ValueError, match="first: 703965 c7589e2835 unresolved"):
        mainnet_jobs.producer(worker)
    assert polls == ["clean"]


@pytest.mark.parametrize("chain,height", [("main", 99999), ("regtest", 99)])
def test_short_historical_chain_keeps_all_blocks(worker, monkeypatch, chain, height):
    worker.chain = chain
    monkeypatch.setattr(worker, "run_command", lambda *args: pytest.fail("Core cannot prune this short chain"))
    worker.archive(prune=True, height=height, number=0)


def first_synchronization(worker):
    """What the restore job leaves for a producer that builds from scratch."""
    atomic_json(worker.run / "restore.json", {"run_id": worker.run_id, "action": "skipped-no-backup"})


@pytest.fixture
def worker(config, tmp_path, monkeypatch):
    fake = Path(__file__).resolve().parents[1] / "support/persistent-index"
    monkeypatch.setenv("PATH", str(fake) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("FAKE_S3", str(tmp_path / "s3"))
    settings = {
        **asdict(config.experiment.mainnet),
        **dict(
            root=config.experiment.mainnet.root,
            index_dir=config.experiment.blocksci.index_dir,
            run_id=config.experiment.run_id,
            sync_stages=mainnet_sync.SYNC_STAGES,
            log_root=str(config.launch.runs_path / config.experiment.run_id / "logs"),
            endpoint=config.experiment.artifacts.endpoint_url,
            credentials=config.experiment.artifacts.credentials_file,
            profile=config.experiment.artifacts.profile,
            pbs_resources={"ncpus": 1, "mem": "1gb"},
        ),
        "blocksci_image": "local.sif",
        "backup_uri": config.experiment.mainnet.backup_uri,
        "index_backup_uri": config.experiment.blocksci.index_backup_uri,
        "poll_seconds": 1,
    }
    work = tmp_path / "work"
    work.mkdir()
    return Worker(settings, work)


def test_default_process_checks_publish_progress_every_five_minutes(config, worker, monkeypatch):
    worker.stage = "producer"
    worker.c["poll_seconds"] = config.experiment.mainnet.poll_seconds
    uploads = []
    monkeypatch.setattr(mainnet_worker, "poll_delay", lambda interval: interval + 30)
    monkeypatch.setattr(mainnet_worker.time, "monotonic", lambda: now)
    monkeypatch.setattr(worker, "publish_json", lambda uri, value: uploads.append(now))

    for now in (0, 299, 300, 600):
        worker.progress("core-sync")
    assert uploads == [0, 300, 600]


@pytest.mark.parametrize("terminal", ["done", "failed"])
def test_progress_limits_only_repeated_s3_updates(worker, monkeypatch, terminal):
    worker.stage = "producer"
    uploads = []
    now = 0
    offsets = iter([30, -30, 0, 0, 0])
    monkeypatch.setattr(mainnet_worker.time, "monotonic", lambda: now)
    monkeypatch.setattr(mainnet_worker, "poll_delay", lambda interval: interval + next(offsets))
    monkeypatch.setattr(worker, "publish_json", lambda uri, value: uploads.append(value))

    worker.progress("core-sync", 0, 100)
    now = 329
    worker.progress("core-sync", 10, 100)
    assert json.loads((worker.run / "producer.json").read_text())["current"] == 10
    assert [item["current"] for item in uploads] == [0]
    now = 330
    worker.progress("core-sync", 20, 100)
    now = 599
    worker.progress("core-sync", 30, 100)
    now = 600
    worker.progress("core-sync", 40, 100)
    assert [item["current"] for item in uploads] == [0, 20, 40]

    worker.progress("block-archive")
    worker.progress("block-archive", state=terminal)
    assert [(item["phase"], item["state"]) for item in uploads[-2:]] == [
        ("block-archive", "running"), ("block-archive", terminal)
    ]


@pytest.mark.parametrize("reindex", [False, True])
@pytest.mark.parametrize("exit_code", [0, 3])
def test_process_wait_resumes_progress_on_timeout_and_notices_exit(worker, monkeypatch, reindex, exit_code):
    worker.c["poll_seconds"] = 300
    child = mock.Mock(returncode=exit_code)
    child.poll.side_effect = [None, None, exit_code]
    child.wait.side_effect = [subprocess.TimeoutExpired("child", 300), exit_code]
    progress = mock.Mock()
    monkeypatch.setattr(mainnet_worker.time, "sleep", lambda _: pytest.fail("unconditional sleep"))
    monkeypatch.setattr(mainnet_worker.subprocess, "Popen", mock.Mock(return_value=child))
    monkeypatch.setattr(worker, "core_command", lambda *a, **kw: ["child"])
    monkeypatch.setattr(worker, "rpc_info", lambda _: {})
    monkeypatch.setattr(worker, "progress", progress)

    def run():
        if reindex:
            worker.reindex_core()
        else:
            worker.run_command(["child"], "component", progress)

    if exit_code:
        with pytest.raises(RuntimeError, match="Core reindex failed" if reindex else "component exited with 3"):
            run()
    else:
        run()
    assert progress.call_count == 2
    assert child.wait.call_args_list == [mock.call(timeout=300)] * 2
    assert worker.core is None


def test_component_output_is_visible_to_frontend_before_command_exits(worker):
    worker.stage = "producer"
    worker.c["poll_seconds"] = 0.01
    release = worker.work / "release"
    seen = []
    command = [
        sys.executable,
        "-c",
        """
import pathlib, sys, time
print('core stdout', flush=True)
print('core stderr', file=sys.stderr, flush=True)
release = pathlib.Path(sys.argv[1])
deadline = time.monotonic() + 2
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
sys.exit(0 if release.exists() else 1)
""",
        str(release),
    ]

    def observe():
        log = worker.logs / "core-producer.log"
        text = log.read_text()
        if "core stderr" in text:
            seen.append(text)
            release.touch()

    worker.run_command(command, "core-producer", observe)
    assert seen and "core stdout" in seen[0]
    assert worker.logs == Path(worker.c["log_root"]) / "mainnet-producer"
    assert not (worker.run / "core-producer.log").exists()


def test_parser_progress_and_s3_upload_use_the_shared_component_logs(worker, monkeypatch):
    worker.stage = "blocksci"
    worker.logs.mkdir(parents=True)
    (worker.logs / "blocksci.log").write_text("50% parsing blocks\n")
    producer = Path(worker.c["log_root"]) / "mainnet-producer"
    producer.mkdir()
    (producer / "core-producer.log").write_text("other stage\n")
    progress, uploaded = [], []
    monkeypatch.setattr(worker, "progress", lambda *args, **kwargs: progress.append((args, kwargs)))
    monkeypatch.setattr(worker.storage, "copy", lambda *args: uploaded.append(args))
    mainnet_jobs.parse_progress(worker)
    worker.publish_logs()
    assert progress == [(("blocksci-parse", 50.0, 100), {"detail": "parsing blocks"})]
    assert uploaded == [(worker.logs / "blocksci.log", f"{worker.remote}/logs/{worker.run_id}/blocksci.log")]


@pytest.mark.parametrize("readonly,index_writable", [(False, False), (True, True)])
def test_container_binds_only_symlink_targets_without_changing_workload_paths(
    worker, tmp_path, readonly, index_writable
):
    storage = tmp_path / "beegfs"
    storage.mkdir()
    alias = tmp_path / "multijob-brno"
    alias.symlink_to(storage, target_is_directory=True)
    worker.root, worker.work, worker.index = (alias / name for name in ("dataset", "work", "index"))
    for path in (worker.root, worker.work, worker.index):
        path.mkdir()
    worker.container = "apptainer"
    datadir = str(worker.root / "bitcoin")
    command = worker.container_command(
        worker.c["blocksci_image"], "reader", datadir, readonly=readonly, index_writable=index_writable
    )
    binds = [command[index + 1] for index, argument in enumerate(command) if argument == "--bind"]
    for path, ro in ((worker.root, readonly), (worker.work, False), (worker.index, not index_writable)):
        source = path.resolve()
        suffix = ":ro" if ro else ":rw"
        assert f"{source}:{source}{suffix}" in binds
        # The alias resolves through the node's symlink; a bind there fails on SingularityCE 4.5.
        assert not any(bind.split(":")[1] == str(path) for bind in binds)
    assert command[-3:] == [worker.c["blocksci_image"], "reader", datadir]


@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_failed_worker_uploads_logs_even_when_cleanup_fails(worker, monkeypatch, cleanup_fails):
    settings = worker.work / "settings.json"
    settings.write_text("{}")
    uploaded = []

    def producer():
        raise RuntimeError("Core failed to start")

    def cleanup():
        if cleanup_fails:
            raise RuntimeError("Core did not shut down cleanly")

    monkeypatch.setattr(mainnet_runtime, "Worker", lambda *_: worker)
    monkeypatch.setattr(mainnet_runtime, "producer", lambda _worker: producer())
    monkeypatch.setattr(worker, "cleanup", cleanup)
    monkeypatch.setattr(worker, "publish_logs", lambda: uploaded.append(True))
    message = "Core did not shut down cleanly" if cleanup_fails else "Core failed to start"
    with pytest.raises(RuntimeError, match=message):
        mainnet_runtime.main([str(settings), "producer"])
    assert uploaded == [True]
    assert (worker.run / "producer.quiescent").exists() is not cleanup_fails


def killed_lock(worker, job="25654655.pbs-m1"):
    # What an OOM-killed producer leaves: its lock, which afterok then never lets anyone release.
    worker.active.mkdir(parents=True)
    atomic_json(worker.active / "owner.json", {"run_id": "mainnet-sync-old", "job_id": job})


def test_lock_of_a_job_pbs_reports_ended_is_kept_aside_and_taken(worker, monkeypatch):
    killed_lock(worker)
    asked = []
    monkeypatch.setattr(mainnet_worker, "pbs_job_ended", lambda job: asked.append(job) or True)
    monkeypatch.setenv("PBS_JOBID", "30000000.pbs-m1")
    worker.core_dir.mkdir(parents=True, exist_ok=True)
    (worker.core_dir / ".cookie").write_text("left by the killed Core")
    worker.acquire_dataset()
    assert asked == ["25654655.pbs-m1"]
    assert worker.owns_dataset()
    assert not (worker.core_dir / ".cookie").exists()
    (kept,) = worker.root.glob(".sync-active.ended-25654655-*")
    assert json.loads((kept / "owner.json").read_text())["run_id"] == "mainnet-sync-old"


@pytest.mark.parametrize(("ended", "reason"), [(False, "still queued or running"), (None, "not answered for")])
def test_lock_of_a_live_or_unanswered_job_stays(worker, monkeypatch, ended, reason):
    killed_lock(worker)
    monkeypatch.setattr(mainnet_worker, "pbs_job_ended", lambda job: ended)
    with pytest.raises(RuntimeError, match=f"PBS job 25654655.pbs-m1, which is {reason}"):
        worker.acquire_dataset()
    assert not worker.owns_dataset()
    assert not list(worker.root.glob(".sync-active.ended-*"))


def test_rerun_takes_its_own_lock_without_asking_pbs(worker, monkeypatch):
    killed_lock(worker, "30000000.pbs-m1")
    monkeypatch.setattr(mainnet_worker, "pbs_job_ended", lambda job: pytest.fail("asked PBS"))
    monkeypatch.setenv("PBS_JOBID", "30000000.pbs-m1")
    worker.acquire_dataset()
    assert worker.owns_dataset()


def test_lock_without_a_pbs_job_is_never_released(worker, monkeypatch):
    worker.active.mkdir(parents=True)
    monkeypatch.setattr(mainnet_worker, "pbs_job_ended", lambda job: True)
    with pytest.raises(RuntimeError, match="a lock without a PBS job"):
        worker.acquire_dataset()
    assert worker.active.exists()


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        ("echo '    job_state = F'", True),
        ("echo '    job_state = R'", False),
        ("echo '    job_state = Q'", False),
        ("echo 'qstat: Unknown Job Id 1.pbs' >&2; exit 153", True),
        ("echo 'qstat: cannot connect to server' >&2; exit 1", None),
    ],
)
def test_pbs_answer_decides_whether_a_lock_owner_ended(tmp_path, monkeypatch, script, expected):
    qstat = tmp_path / "qstat"
    qstat.write_text(f"#!/bin/sh\n{script}\n")
    qstat.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    assert mainnet_worker.pbs_job_ended("1.pbs") is expected


def test_missing_qstat_cannot_tell(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    assert mainnet_worker.pbs_job_ended("1.pbs") is None


@pytest.mark.parametrize("foreign_owner", [False, True])
def test_failed_core_allows_failure_hook_to_release_only_its_dataset(worker, monkeypatch, foreign_owner):
    settings = worker.work / "settings.json"
    settings.write_text("{}")
    worker.core = subprocess.Popen([sys.executable, "-c", "raise SystemExit(1)"])
    assert worker.core.wait(timeout=3) == 1
    uploaded = []

    def producer():
        worker.acquire_dataset()
        raise RuntimeError("Core failed to start")

    monkeypatch.setattr(mainnet_runtime, "Worker", lambda *_: worker)
    monkeypatch.setattr(mainnet_runtime, "producer", lambda _worker: producer())
    monkeypatch.setattr(worker, "publish_logs", lambda: uploaded.append(True))
    monkeypatch.setattr(worker, "progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(worker, "publish_json", lambda *args: None)
    with pytest.raises(RuntimeError, match="Core failed to start"):
        mainnet_runtime.main([str(settings), "producer"])
    assert worker.core is None
    assert (worker.run / "producer.quiescent").is_file()
    assert not (worker.run / "done.json").exists()
    assert uploaded == [True]
    assert worker.active.exists()
    if foreign_owner:
        atomic_json(worker.active / "owner.json", {"run_id": "another-run"})
    mainnet_runtime.main([str(settings), "failed", "mainnet-producer", "1"])
    assert worker.active.exists() is foreign_owner


def test_failure_hook_reports_the_cause_and_keeps_the_traceback(worker, monkeypatch):
    # The PBS output file never reaches a frontend in a container: the cause must be in S3.
    settings = worker.work / "settings.json"
    settings.write_text("{}")
    worker.stage = "producer"
    worker.logs.mkdir(parents=True)
    fatal = "FATAL:   container creation failed: mount a->b error: path escapes from parent"
    (worker.logs / "core-producer.log").write_text(f"INFO:    Creating SIF file...\n{fatal}\n\n")
    worker.core = subprocess.Popen([sys.executable, "-c", "raise SystemExit(255)"])
    assert worker.core.wait(timeout=3) == 255
    progress = []

    def producer():
        raise RuntimeError(f"Core failed to start: {mainnet_worker.last_line(worker.logs / 'core-producer.log')}")

    monkeypatch.setattr(mainnet_runtime, "Worker", lambda *_: worker)
    monkeypatch.setattr(mainnet_runtime, "producer", lambda _worker: producer())
    monkeypatch.setattr(worker, "publish_logs", lambda: None)
    monkeypatch.setattr(worker, "progress", lambda *args, **kwargs: progress.append(kwargs))
    monkeypatch.setattr(worker, "publish_json", lambda *args: None)
    with pytest.raises(RuntimeError, match="path escapes from parent"):
        mainnet_runtime.main([str(settings), "producer"])
    assert "Traceback" in (worker.logs / "worker-producer.log").read_text()

    mainnet_runtime.main([str(settings), "failed", "mainnet-producer", "1"])
    assert progress[-1]["error"] == f"RuntimeError: Core failed to start: {fatal}"


def test_failure_hook_ignores_the_cause_of_another_run(worker, monkeypatch):
    settings = worker.work / "settings.json"
    settings.write_text("{}")
    atomic_json(worker.run / "producer.error", {"run_id": "an-earlier-run", "error": "old cause"})
    progress = []
    monkeypatch.setattr(mainnet_runtime, "Worker", lambda *_: worker)
    monkeypatch.setattr(worker, "progress", lambda *args, **kwargs: progress.append(kwargs))
    monkeypatch.setattr(worker, "publish_json", lambda *args: None)
    mainnet_runtime.main([str(settings), "failed", "mainnet-producer", "0"])
    assert progress[-1]["error"] == mainnet_runtime.GENERIC_ERROR


def test_checkpoint_shutdown_still_rejects_failed_core(worker):
    worker.core = subprocess.Popen([sys.executable, "-c", "raise SystemExit(1)"])
    assert worker.core.wait(timeout=3) == 1
    with pytest.raises(RuntimeError, match="Core did not shut down cleanly"):
        worker.stop_core()
    assert worker.core is None


def test_core_shutdown_timeout_keeps_dataset_locked(worker, monkeypatch):
    class RunningCore:
        def poll(self):
            return None

        def wait(self, timeout):
            raise subprocess.TimeoutExpired("bitcoind", timeout)

    settings = worker.work / "settings.json"
    settings.write_text("{}")
    worker.core = RunningCore()
    worker.acquire_dataset()
    uploaded = []

    def producer():
        raise RuntimeError("producer failed")

    monkeypatch.setattr(mainnet_runtime, "Worker", lambda *_: worker)
    monkeypatch.setattr(mainnet_runtime, "producer", lambda _worker: producer())
    monkeypatch.setattr(worker, "rpc", lambda *args: None)
    monkeypatch.setattr(worker, "publish_logs", lambda: uploaded.append(True))
    monkeypatch.setattr(worker, "progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(worker, "publish_json", lambda *args: None)
    with pytest.raises(subprocess.TimeoutExpired):
        mainnet_runtime.main([str(settings), "producer"])
    assert worker.core.poll() is None
    assert not (worker.run / "producer.quiescent").exists()
    assert uploaded == [True]
    mainnet_runtime.main([str(settings), "failed", "mainnet-producer", "1"])
    assert worker.active.exists()


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_checkpoint_restore_preserves_archive_marker_nanoseconds(worker, tmp_path):
    source = tmp_path / "source"
    block = source / "bitcoin/blocks/blk00000.dat"
    block.parent.mkdir(parents=True)
    block.write_bytes(b"already archived block")
    mtime_ns = 1_700_000_000_123_456_789
    os.utime(block, ns=(mtime_ns, mtime_ns))
    marker = source / "archive-state/blk00000.dat.json"
    atomic_json(marker, {"size": block.stat().st_size, "mtime_ns": block.stat().st_mtime_ns})

    uri = worker.backup(source, ["bitcoin/blocks", "archive-state"], "s3://local/core", {}, "checkpoint.tar.zst")
    restored = tmp_path / "restored"
    worker.storage.restore_backup(uri, restored)

    restored_block = restored / block.relative_to(source)
    restored_marker = json.loads((restored / marker.relative_to(source)).read_text())
    assert restored_block.read_bytes() == block.read_bytes()
    assert restored_block.stat().st_mtime_ns == restored_marker["mtime_ns"] == mtime_ns
    assert restored_block.stat().st_size == restored_marker["size"]


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_backup_replaces_the_previous_one_without_readback(worker, tmp_path, monkeypatch):
    source = tmp_path / "source"
    (source / "chainstate").mkdir(parents=True)
    (source / "chainstate/state.dat").write_bytes(b"a consistent Core snapshot")
    worker.storage.environment["FAKE_S5CMD_FORBID_ARCHIVE_CAT"] = "1"
    uri = worker.backup(source, ["chainstate"], "s3://local/core", {"height": 500}, "checkpoint.tar.zst")
    assert uri == "s3://local/core/manifest.json"
    manifest = json.loads((tmp_path / "s3" / uri.removeprefix("s3://")).read_text())
    archive = tmp_path / "s3" / manifest["archive_uri"].removeprefix("s3://")
    assert manifest["archive_size"] == archive.stat().st_size
    assert manifest["member_bytes"] == {"chainstate": len(b"a consistent Core snapshot")}
    assert manifest["upload_validation"] == "size-only"
    assert "uploaded_at" in manifest and "verified_at" not in manifest
    del worker.storage.environment["FAKE_S5CMD_FORBID_ARCHIVE_CAT"]
    destination = tmp_path / "restored"
    worker.storage.restore_backup(uri, destination)
    assert (destination / "chainstate/state.dat").read_bytes() == b"a consistent Core snapshot"
    worker.run_id = "next-run"
    worker.backup(source, ["chainstate"], "s3://local/core", {"height": 550}, "checkpoint.tar.zst")
    assert sorted(path.name for path in (tmp_path / "s3/local/core").iterdir()) == [
        "checkpoint.tar.zst",
        "checkpoint.tar.zst.sha256",
        "manifest.json",
    ]
    assert json.loads((tmp_path / "s3/local/core/manifest.json").read_text())["height"] == 550
    # A failed upload leaves no valid backup until the next run.
    worker.storage.environment["FAKE_S5CMD_LS_SIZE_DELTA"] = "1"
    with pytest.raises(S5Error, match="size/key mismatch"):
        worker.backup(source, ["chainstate"], "s3://local/core", {"height": 600}, "checkpoint.tar.zst")
    assert not (tmp_path / "s3/local/core/manifest.json").exists()


def scanner_fixture(worker, height):
    scanner = worker.dumps / "Scanner"
    scanner.mkdir(parents=True, exist_ok=True)
    (scanner / "LastProcessedBlockHeight.txt").write_text(str(height))
    (scanner / "Tx0Candidates.txt").write_text("")
    (scanner / "Tx0CandidateMisses.txt").write_text("")
    (scanner / "Checkpoint.txt").write_text(f"{height}\nTx0Candidates.txt 0\nTx0CandidateMisses.txt 0\n")
    atomic_json(scanner / "ChainCheckpoint.json", {"height": height, "hash": "a" * 64})
    return scanner


def test_dumplings_copy_is_incremental_and_mirrors_deletions(worker, tmp_path):
    scanner = scanner_fixture(worker, 500)
    (scanner / "Obsolete.txt").write_text("gone next run")
    uri = publish_dumplings(worker, 500)
    remote = tmp_path / "s3/local/dumps"
    assert uri == "s3://local/dumps/manifest.json"
    assert (remote / "Scanner/Obsolete.txt").exists()
    (scanner / "Obsolete.txt").unlink()
    scanner_fixture(worker, 600)
    publish_dumplings(worker, 600)
    assert sorted(path.name for path in remote.iterdir()) == ["Scanner", "manifest.json"]
    assert not (remote / "Scanner/Obsolete.txt").exists()
    manifest = json.loads((remote / "manifest.json").read_text())
    assert manifest["last_processed_height"] == 600
    assert manifest["files"]["LastProcessedBlockHeight.txt"] == 3
    restored = tmp_path / "restored/Scanner"
    restore_dumplings(worker, uri, restored)
    assert (restored / "LastProcessedBlockHeight.txt").read_text() == "600"
    (remote / "Scanner/Checkpoint.txt").write_text("truncated")
    with pytest.raises(ValueError, match="does not match its manifest"):
        restore_dumplings(worker, uri, tmp_path / "restored-again/Scanner")
    assert not (tmp_path / "restored-again/Scanner").exists()


def test_a_dumplings_size_mismatch_publishes_no_manifest(worker, tmp_path, monkeypatch):
    scanner_fixture(worker, 500)
    publish_dumplings(worker, 500)
    monkeypatch.setattr(worker.storage, "sizes", lambda prefix: {})
    with pytest.raises(ValueError, match="does not match Scanner"):
        publish_dumplings(worker, 500)
    assert not (tmp_path / "s3/local/dumps/manifest.json").exists()


@pytest.mark.parametrize(
    "case, message",
    [
        ("valid", None),
        ("size-only", None),
        ("truncated", "Wasabi2CoinJoins.txt does not match"),
        ("replaced", "checksums"),
        ("missing-size", "valid size"),
        ("new-publication", "changed during download"),
        ("other-run", "different synchronizations"),
        ("other-chain", "chain anchor"),
        ("other-height", "ends at 500"),
    ],
)
def test_published_comparison_checks_the_scanner_against_core(worker, tmp_path, monkeypatch, case, message):
    from coinjoin_pipeline.node.stage import Stage, StageFailure
    from coinjoin_pipeline.node.version_scan import published_copy
    from exporters.version_rows import SCANNER_FILES

    scanner = scanner_fixture(worker, 500)
    for name, _ in SCANNER_FILES:
        (scanner / name).write_bytes(b"")
    (scanner / "Wasabi2CoinJoins.txt").write_bytes(b"a:::block:::1\nb:::block:::2\n")
    publish_dumplings(worker, 500)
    remote = tmp_path / "s3/local/dumps"
    manifest_path = remote / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    target = remote / "Scanner/Wasabi2CoinJoins.txt"
    chain = {"height": 500, "hash": "a" * 64, "run_id": worker.run_id}
    stage = Stage({**worker.c, "stage": "dumplings-scan", "run_prefix": "s3://local/comparison"}, tmp_path)
    if case == "size-only":
        del manifest["list_sha256"]
        atomic_json(manifest_path, manifest)
    elif case == "truncated":
        target.write_bytes(b"a:::block:::1\n")
    elif case == "replaced":
        target.write_bytes(target.read_bytes().replace(b"b:::", b"c:::"))
    elif case == "missing-size":
        del manifest["files"][target.name]
        atomic_json(manifest_path, manifest)
    elif case == "new-publication":
        copy = stage.storage.copy

        def copy_during_sync(source, destination):
            copy(source, destination)
            atomic_json(manifest_path, {**manifest, "uploaded_at": "later"})

        monkeypatch.setattr(stage.storage, "copy", copy_during_sync)
    elif case == "other-run":
        chain["run_id"] = "another-sync"
    elif case == "other-chain":
        chain["hash"] = "b" * 64
    elif case == "other-height":
        chain["height"] = 501
    if message:
        with pytest.raises(StageFailure, match=message):
            published_copy(stage, worker.c, chain)
    else:
        downloaded = published_copy(stage, worker.c, chain)
        assert all((downloaded / name).read_bytes() == (scanner / name).read_bytes() for name, _ in SCANNER_FILES)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_restore_still_checks_stream_checksum(worker, tmp_path):
    source = tmp_path / "source"
    (source / "chainstate").mkdir(parents=True)
    (source / "chainstate/state.dat").write_text("snapshot")
    uri = worker.backup(source, ["chainstate"], "s3://local/core", {}, "checkpoint.tar.zst")
    manifest_path = tmp_path / "s3" / uri.removeprefix("s3://")
    manifest = json.loads(manifest_path.read_text())
    manifest["archive_sha256"] = "0" * 64
    atomic_json(manifest_path, manifest)
    destination = tmp_path / "restored"
    with pytest.raises(S5Error, match="does not match its SHA-256"):
        worker.storage.restore_backup(uri, destination)
    assert not destination.exists()


@pytest.mark.parametrize(
    "metadata",
    [
        {"key": "s3://local/wrong", "size": 1},
        {"key": "s3://local/archive", "size": True},
        {"key": "s3://local/archive", "size": "1"},
        {"key": "s3://local/archive", "size": 2},
    ],
)
def test_backup_metadata_must_match_key_and_integer_size(worker, monkeypatch, metadata):
    monkeypatch.setattr(
        worker.storage, "run", lambda *args, **kwargs: subprocess.CompletedProcess(args, 0, json.dumps(metadata))
    )
    with pytest.raises(S5Error, match="size/key mismatch"):
        worker.storage.require_size("s3://local/archive", 1)


HEIGHT, BLOCK_HASH = 500000, "a" * 64


def fake_components(worker, monkeypatch, events):
    """Core, Dumplings, archiver and parser stand-ins; S3 transport and backups stay real."""
    monkeypatch.setattr(worker, "container_command", lambda *args, **kwargs: list(args))

    def start_core(offline, dbcache_mb=None):
        events.append(("offline-core", dbcache_mb) if offline else "online-core")
        (worker.core_dir / "blocks").mkdir(parents=True, exist_ok=True)
        (worker.core_dir / "chainstate").mkdir(exist_ok=True)
        (worker.core_dir / "chainstate/state.dat").write_text("verified chainstate")
        (worker.core_dir / ".lock").touch()
        (worker.core_dir / ".cookie").write_text("local fixture")
        if not offline:
            for number in (0, 1):
                (worker.core_dir / f"blocks/blk{number:05d}.dat").write_bytes(bytes(88))
        return {"blocks": HEIGHT, "bestblockhash": BLOCK_HASH}

    def stop_core():
        events.append("clean-stop")
        (worker.core_dir / ".cookie").unlink()

    def rpc(method, *args):
        return {
            "getblockchaininfo": {
                "blocks": HEIGHT,
                "headers": HEIGHT,
                "bestblockhash": BLOCK_HASH,
                "verificationprogress": 1,
                "initialblockdownload": False,
            },
            "getnetworkinfo": {"connections": 1},
            "setnetworkactive": False,
            "getblockhash": BLOCK_HASH,
            "getblockcount": HEIGHT,
        }[method]

    def archive(prune=False, **kwargs):
        worker.archive_state.mkdir(exist_ok=True)
        (worker.archive_state / "verified.json").write_text("verified archive fixture")
        if prune:
            assert kwargs["number"] == 1
            (worker.core_dir / "blocks/blk00000.dat").unlink()
            events.append("prune")
        else:
            events.append("verified-block-archive")

    def run(command, name, poll=None):
        events.append(name)
        if name == "dumplings":
            scanner_fixture(worker, HEIGHT)
        elif name == "blocksci-config":
            atomic_json(worker.index / "config.json", {"parser": {"maxBlockNum": HEIGHT + 1}})
        elif name == "blocksci":
            atomic_json(
                worker.index / "parsed/parser/blockList.dat.resume.json",
                {"schema_version": 1, "file_number": 1, "data_offset": 8, "block_size": 80},
            )
            (worker.index / "parsed/chain").mkdir(exist_ok=True)
            (worker.index / "parsed/chain/block.dat").write_text("indexed fixture")
        elif name == "blocksci-verify":
            atomic_json(
                worker.work / "verified.json", {"exported_max_block": HEIGHT, "exported_block_hash": BLOCK_HASH}
            )

    for name, value in {
        "start_core": start_core,
        "stop_core": stop_core,
        "rpc": rpc,
        "archive": archive,
        "run_command": run,
    }.items():
        monkeypatch.setattr(worker, name, value)


def archived_block(worker, tmp_path, name, payload):
    """A raw block object and its sidecar in the fake S3."""
    directory = tmp_path / "s3" / worker.c["blocks_uri"].removeprefix("s3://")
    directory.mkdir(parents=True, exist_ok=True)
    (directory / name).write_bytes(payload)
    sidecar = {"size": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}
    (directory / f"{name}.json").write_text(json.dumps(sidecar))
    return directory


def ready_to_pack(worker, tmp_path):
    """blk00000 was pruned and blk00001 stays on disk, after a finished checkpoint."""
    payload = b"block data " * 500
    directory = archived_block(worker, tmp_path, "blk00000.dat", payload)
    archived_block(worker, tmp_path, "blk00001.dat", b"newest block")
    (worker.core_dir / "blocks").mkdir(parents=True)
    (worker.core_dir / "blocks/blk00001.dat").write_bytes(b"newest block")
    worker.run.mkdir(parents=True)
    atomic_json(worker.run / "done.json", {"run_id": worker.run_id})
    worker.c["walltime_seconds"] = 3600
    return directory, payload


def unpacked(path):
    return subprocess.run(["zstd", "-q", "-d", "-c", str(path)], check=True, stdout=subprocess.PIPE).stdout


def test_pack_replaces_only_pruned_block_files(worker, tmp_path):
    directory, payload = ready_to_pack(worker, tmp_path)
    mainnet_jobs.pack(worker)
    assert unpacked(directory / "blk00000.dat.zst") == payload
    assert not (directory / "blk00000.dat").exists()
    assert (directory / "blk00000.dat.json").exists()
    assert (directory / "blk00001.dat").exists() and not (directory / "blk00001.dat.zst").exists()
    summary = json.loads((worker.run / "pack.json").read_text())
    assert (summary["state"], summary["packed"], summary["remaining"]) == ("done", 1, 0)
    assert summary["packed_bytes"] < summary["raw_bytes"]


def test_pack_keeps_a_raw_file_that_does_not_match_its_sidecar(worker, tmp_path):
    directory, _ = ready_to_pack(worker, tmp_path)
    (directory / "blk00000.dat").write_bytes(b"damaged")
    with pytest.raises(ValueError, match="could not be packed"):
        mainnet_jobs.pack(worker)
    assert (directory / "blk00000.dat").read_bytes() == b"damaged"
    assert not (directory / "blk00000.dat.zst").exists()


def test_pack_keeps_the_raw_file_when_the_upload_does_not_read_back(worker, tmp_path, monkeypatch):
    directory, payload = ready_to_pack(worker, tmp_path)
    copy = worker.storage.copy

    def damaging(source, destination, **kwargs):
        copy(source, destination, **kwargs)
        if destination.endswith(".zst"):
            path = directory / "blk00000.dat.zst"
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 0xFF
            path.write_bytes(data)

    monkeypatch.setattr(worker.storage, "copy", damaging)
    with pytest.raises(ValueError, match="could not be packed"):
        mainnet_jobs.pack(worker)
    assert (directory / "blk00000.dat").read_bytes() == payload


def test_pack_finishes_a_file_interrupted_before_the_raw_object_was_removed(worker, tmp_path, monkeypatch):
    directory, payload = ready_to_pack(worker, tmp_path)
    remove = worker.storage.remove
    monkeypatch.setattr(worker.storage, "remove", lambda *uris, **kwargs: False)
    with pytest.raises(ValueError, match="could not be packed"):
        mainnet_jobs.pack(worker)
    assert (directory / "blk00000.dat").exists() and (directory / "blk00000.dat.zst").exists()
    monkeypatch.setattr(worker.storage, "remove", remove)
    mainnet_jobs.pack(worker)
    assert not (directory / "blk00000.dat").exists()
    assert unpacked(directory / "blk00000.dat.zst") == payload


def test_pack_stops_at_its_time_budget_and_leaves_the_rest_raw(worker, tmp_path):
    directory, _ = ready_to_pack(worker, tmp_path)
    worker.c["walltime_seconds"] = 0
    mainnet_jobs.pack(worker)
    assert (directory / "blk00000.dat").exists()
    assert json.loads((worker.run / "pack.json").read_text())["remaining"] == 1


def test_pack_refuses_without_this_runs_checkpoint_or_block_files(worker, tmp_path):
    directory, _ = ready_to_pack(worker, tmp_path)
    atomic_json(worker.run / "done.json", {"run_id": "another-run"})
    with pytest.raises(ValueError, match="checkpoint did not finish"):
        mainnet_jobs.pack(worker)
    atomic_json(worker.run / "done.json", {"run_id": worker.run_id})
    (worker.core_dir / "blocks/blk00001.dat").unlink()
    with pytest.raises(ValueError, match="no block files on disk"):
        mainnet_jobs.pack(worker)
    assert (directory / "blk00000.dat").exists()


def filled_dataset(worker):
    """Every working path of a finished synchronization of this run."""
    (worker.core_dir / "blocks").mkdir(parents=True)
    (worker.core_dir / "blocks/blk00000.dat").write_bytes(b"block")
    (worker.dumps / "Scanner").mkdir(parents=True)
    worker.archive_state.mkdir()
    worker.index.mkdir(parents=True)
    for name in ("config.json", "files.txt", "manifest.json"):
        (worker.index / name).write_text("{}")
    (worker.index / "parsed").mkdir()
    worker.run.mkdir()
    atomic_json(worker.run / "done.json", {"run_id": worker.run_id})
    atomic_json(worker.root / "current-ready.json", {"run_id": worker.run_id})


def test_clear_empties_the_working_dataset_and_keeps_the_state(worker):
    filled_dataset(worker)
    mainnet_jobs.clear(worker)
    assert worker.dataset_members() == []
    assert not (worker.root / "current-ready.json").exists()
    assert not list(worker.root.glob(".clear-*")) and not list(worker.index.glob(".clear-*"))
    assert json.loads((worker.run / "clear.json").read_text())["state"] == "done"
    assert not worker.active.exists()


def test_clear_also_removes_what_the_dataset_does_not_list(worker):
    filled_dataset(worker)
    (worker.root / "runs/mainnet-old").mkdir(parents=True)
    (worker.root / "runs/mainnet-old/core-producer.log").write_text("old log")
    mainnet_jobs.clear(worker)
    assert sorted(path.name for path in worker.root.iterdir()) == ["sync"]


def test_clear_refuses_a_dataset_of_another_synchronization(worker):
    filled_dataset(worker)
    atomic_json(worker.run / "done.json", {"run_id": "another-run"})
    with pytest.raises(ValueError, match="checkpoint did not finish"):
        mainnet_jobs.clear(worker)
    assert (worker.index / "parsed").exists()


def test_each_job_reports_the_multijob_sizes(worker, tmp_path):
    filled_dataset(worker)
    notebook = tmp_path / "mainnet-notebook"
    (notebook / "index").mkdir(parents=True)
    (notebook / "index/file").write_bytes(b"12345")
    worker.c["notebook_root"] = str(notebook)
    worker.stage = "pack"
    worker.report_storage()
    uri = worker.remote.removeprefix("s3://")
    report = json.loads((tmp_path / "s3" / uri / "multijob-storage.json").read_text())
    assert report["stage"] == "pack"
    assert report["directories"][str(notebook)] == {"bytes": 5, "files": 1}
    assert report["directories"][str(worker.index)]["files"] == 3


def test_a_failed_storage_report_is_not_a_job_failure(worker, monkeypatch):
    filled_dataset(worker)
    worker.stage = "clear"

    def refuse(*_args):
        raise subprocess.CalledProcessError(1, "s5cmd")

    monkeypatch.setattr(worker, "publish_json", refuse)
    worker.report_storage()


def explorer_config(tmp_path, **overrides):
    """The synchronization of the config fixture with the Lab's CoinJoin Explorer baseline."""
    mapping = {
        "action": "mainnet-sync",
        "run_id": "mainnet-sync-local-1",
        "runs_root": str(tmp_path / "runs"),
        "explorer_uri": "s3://local/explorer",
        "artifacts": {
            "uri": "s3://local/runs",
            "endpoint_url": "http://127.0.0.1:9000",
            "credentials_file": str(tmp_path / "credentials"),
            "profile": "local",
        },
        "mainnet": {
            "root": str(tmp_path / "core"),
            "state_uri": "s3://local/sync",
            "backup_uri": "s3://local/core",
            "blocks_uri": "s3://local/blocks",
            "dumplings_uri": "s3://local/dumps",
            "explorer_run_id": "mainnet-baseline-explorer-202611210100",
        },
        "blocksci": {"index_dir": str(tmp_path / "index"), "index_backup_uri": "s3://local/index"},
        "pbs": {"analysis": {"ncpus": 2, "mem": "96gb", "scratch": "200gb", "walltime": "08:00:00"}},
    }
    for path, value in overrides.items():
        *parents, name = path.split(".")
        group = mapping
        for parent in parents:
            group = group[parent]
        if value is None:
            group.pop(name)
        else:
            group[name] = value
    return resolve_run_images(resolve_configuration(PipelineConfiguration.from_mapping(mapping)))[0]


def test_the_explorer_baseline_waits_only_for_the_checkpoint(tmp_path, monkeypatch):
    calls, cleared, uploaded = [], [], []
    monkeypatch.setattr(
        stage_submission, "submit_pbs_job", lambda job, _dry: calls.append(job) or f"{100 + len(calls)}.local"
    )
    monkeypatch.setattr(stage_submission, "clear_s3_stage_markers", lambda _a, prefix, stage: cleared.append((prefix, stage)))
    monkeypatch.setattr(stage_submission, "upload_s3_job_id", lambda _a, prefix, stage, _p: uploaded.append((prefix, stage)))
    config = explorer_config(tmp_path)
    assert mainnet_sync_rules.configuration_errors(config.experiment) == []
    mainnet_sync.submit_sync(config)
    stages = [job.stage for job in calls]
    # The chain stays as it was; the Explorer job comes last and depends on the checkpoint alone.
    assert stages == ["mainnet-restore", "mainnet-producer", "mainnet-blocksci", "mainnet-checkpoint", "mainnet-pack",
                      "coinjoin-analysis"]
    assert calls[4].dependencies == ("104.local",) and calls[5].dependencies == ("104.local",)
    prefix = "s3://local/runs/mainnet-baseline-explorer-202611210100"
    assert cleared == uploaded == [(prefix, "coinjoin-analysis")]
    script = calls[5].script
    assert "s3://local/dumps" in script and "s3://local/explorer" in script
    assert "select=1:ncpus=2:mem=96gb" in script
    run_dir = config.launch.runs_path / "mainnet-baseline-explorer-202611210100"
    assert (run_dir / ".pbs/coinjoin-analysis.jobid").read_text().strip() == "106.local"


def test_without_an_explorer_run_id_the_explorer_settings_are_refused(tmp_path):
    config = explorer_config(tmp_path)
    errors = mainnet_sync_rules.configuration_errors(replace(config.experiment, mainnet=replace(config.experiment.mainnet, explorer_run_id=None)))
    assert "explorer_uri is not used by mainnet-sync" in errors
    assert "artifacts.uri is not used by mainnet-sync" in errors
    assert any(message.startswith("pbs.analysis.") for message in errors)


def test_the_explorer_baseline_needs_its_data_and_marker_prefixes(tmp_path):
    config = explorer_config(tmp_path)
    missing = replace(config.experiment, explorer_uri=None, artifacts=replace(config.experiment.artifacts, uri=None))
    errors = mainnet_sync_rules.configuration_errors(missing)
    assert "mainnet.explorer_run_id requires explorer_uri" in errors
    assert any(message.startswith("artifacts.uri:") for message in errors)
    same = replace(config.experiment, mainnet=replace(config.experiment.mainnet, explorer_run_id="mainnet-sync-local-1"))
    assert "mainnet.explorer_run_id must differ from the synchronization's run_id" in mainnet_sync_rules.configuration_errors(same)


def test_a_bad_explorer_setting_refuses_the_synchronization_before_any_job(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(stage_submission, "submit_pbs_job", lambda job, _dry: calls.append(job) or "1.local")
    inside = explorer_config(tmp_path, explorer_uri="s3://local/dumps/explorer")
    with pytest.raises(PBSError, match="inside the Dumplings copy"):
        mainnet_sync.submit_sync(inside)
    assert calls == []


def test_the_clear_job_runs_only_when_turned_on(config, monkeypatch):
    calls = []
    monkeypatch.setattr(stage_submission, "submit_pbs_job", lambda job, _dry: calls.append(job) or "1.local")
    mainnet_sync.submit_sync(config)
    assert "mainnet-clear" not in [job.stage for job in calls]
    calls.clear()
    enabled = replace(config.experiment.mainnet, clear_after_sync=True)
    mainnet_sync.submit_sync(replace(config, experiment=replace(config.experiment, mainnet=enabled)))
    assert [job.stage for job in calls][-1] == "mainnet-clear"


def synchronize(worker, *stages):
    for stage in stages:
        worker.stage = stage
        mainnet_runtime.run_job(worker)
        assert not worker.active.exists(), f"{stage} must release the dataset"


def wipe_working_dataset(worker):
    shutil.rmtree(worker.root)
    shutil.rmtree(worker.index)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_blocksci_job_completes_the_index_without_backing_it_up(worker, tmp_path, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci")
    assert not (worker.index / ".writing").exists()
    assert (worker.index / "files.txt").read_text() == mainnet_worker.index_inventory(worker.index)
    # The index jobs (update, script, notebook) accept the manifest this job records.
    manifest = json.loads((worker.index / "manifest.json").read_text())
    check_manifest(manifest, "Persistent BlockSci index", worker.c["blocksci_image"], worker.run_id)
    check_source(manifest, "external-bitcoin", worker.network)
    assert (manifest["storage"], manifest["index_dir"]) == ("persistent", str(worker.index))
    assert manifest["exported_max_block"] == HEIGHT and manifest["source_dir"] == str(worker.core_dir)
    assert set(mainnet_worker.SIGNATURE_KEYS) <= set(manifest)
    progress = json.loads((worker.run / "blocksci.json").read_text())
    assert (progress["phase"], progress["state"]) == ("indexed", "done")
    assert not (tmp_path / "s3/local/index/manifest.json").exists()
    assert not (worker.run / "done.json").exists()
    # Core never starts in the BlockSci job.
    assert events[events.index("blocksci-config") :] == ["blocksci-config", "blocksci", "blocksci-verify"]


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_local_four_job_chain_backs_up_the_post_prune_core(worker, tmp_path, monkeypatch):
    """Real local backup transport; only Core, Dumplings and parser processes are mocked."""
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore")
    assert json.loads((worker.run / "restore.json").read_text())["action"] == "skipped-no-backup"
    synchronize(worker, "producer", "blocksci", "checkpoint")
    assert events.index("verified-block-archive") < events.index("blocksci") < events.index("prune")
    # The checkpoint job's offline Core gets a small cache; it only loads the chain to prune.
    assert ("offline-core", min(1024, worker.c["dbcache_mb"])) in events
    assert events[-1] == "clean-stop"
    done = json.loads((worker.run / "done.json").read_text())
    assert done["state"] == "done"
    storage = done["storage"]
    assert storage["multijob"]["core"]["bitcoin/chainstate"] == len("verified chainstate")
    assert storage["multijob"]["core"]["bitcoin/blocks"] == 88
    assert storage["multijob"]["index"]["parsed"] > 0
    for key, uri in (("core_checkpoint", done["core_checkpoint"]), ("index_backup", done["index_backup"])):
        manifest = json.loads((tmp_path / "s3" / uri.removeprefix("s3://")).read_text())
        assert storage["s3"][key] == manifest["archive_size"] > 0
    restored = tmp_path / "recovered-core"
    worker.storage.restore_backup(done["core_checkpoint"], restored)
    assert not (restored / "bitcoin/blocks/blk00000.dat").exists()
    assert (restored / "bitcoin/blocks/blk00001.dat").exists()
    assert (restored / "bitcoin/chainstate/state.dat").read_text() == "verified chainstate"
    # Scanner/ is not in the Core checkpoint; it comes back from its incremental copy.
    assert not (restored / "dumplings").exists()


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_restore_job_refills_an_emptied_dataset_for_the_next_synchronization(worker, tmp_path, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    index_files = (worker.index / "files.txt").read_text()
    wipe_working_dataset(worker)
    worker.run_id = "mainnet-sync-local-2"
    synchronize(worker, "restore")
    restore = json.loads((worker.run / "restore.json").read_text())
    assert (restore["action"], restore["height"]) == ("restored", HEIGHT)
    assert set(restore["parts"]) == {"core", "dumplings", "index"}
    assert restore["parts"]["index"]["unpacked_bytes"] > 0 and restore["total_seconds"] >= 0
    assert (worker.core_dir / "chainstate/state.dat").read_text() == "verified chainstate"
    assert not (worker.core_dir / "blocks/blk00000.dat").exists()
    assert (worker.archive_state / "verified.json").is_file()
    assert (worker.dumps / "Scanner/LastProcessedBlockHeight.txt").read_text() == str(HEIGHT)
    assert (worker.index / "files.txt").read_text() == index_files
    assert not [*worker.root.glob(".restore-*"), *worker.index.glob(".restore-*")]
    # The restored copy is complete, so the producer continues incrementally.
    worker.stage = "producer"
    mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_an_index_job_restores_the_checkpoint_jobs_index_backup(worker, monkeypatch):
    fake_components(worker, monkeypatch, [])
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    index_files = (worker.index / "files.txt").read_text()
    # An update died midway: its marker makes the working copy incomplete.
    (worker.index / ".writing").touch()

    index = IndexStore(str(worker.index), worker.c["index_backup_uri"], storage=worker.storage, job_id="update")
    index.lock_exclusive()
    index.reconcile()
    index.unlock()

    assert index.complete() and (worker.index / "files.txt").read_text() == index_files


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
@pytest.mark.parametrize("deleted", [("index",), ("dumplings",), ("dumplings", "index")])
def test_restore_job_refills_what_was_deleted_beside_core(worker, monkeypatch, deleted):
    fake_components(worker, monkeypatch, [])
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    index_files = (worker.index / "files.txt").read_text()
    chainstate = (worker.core_dir / "chainstate/state.dat").stat().st_mtime_ns
    for part in deleted:
        shutil.rmtree(worker.index if part == "index" else worker.dumps)
    worker.run_id = "mainnet-sync-local-2"
    synchronize(worker, "restore")
    restore = json.loads((worker.run / "restore.json").read_text())
    assert (restore["action"], set(restore["parts"]), set(restore["backups"])) == (
        "restored-missing",
        set(deleted),
        set(deleted),
    )
    assert (worker.index / "files.txt").read_text() == index_files
    assert (worker.dumps / "Scanner/LastProcessedBlockHeight.txt").read_text() == str(HEIGHT)
    # Core is not downloaded again.
    assert (worker.core_dir / "chainstate/state.dat").stat().st_mtime_ns == chainstate
    assert not [*worker.root.glob(".restore-*"), *worker.index.glob(".restore-*")]
    worker.stage = "producer"
    mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_restore_job_never_refills_core_alone(worker, monkeypatch):
    fake_components(worker, monkeypatch, [])
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    shutil.rmtree(worker.datadir)
    monkeypatch.setattr(worker.storage, "restore_backup", lambda *args: pytest.fail("Core is never restored alone"))
    synchronize(worker, "restore")
    assert json.loads((worker.run / "restore.json").read_text())["action"] == "skipped-not-empty"
    worker.stage = "producer"
    with pytest.raises(ValueError, match=r"incomplete \(missing: Core chainstate, Core blocks\)"):
        mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_restore_job_refuses_an_index_backup_of_other_block_files(worker, monkeypatch):
    fake_components(worker, monkeypatch, [])
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    shutil.rmtree(worker.index)
    shutil.rmtree(worker.dumps)
    # Blocks downloaded again: the parser's resume bytes differ from the backup's.
    resume = worker.core_dir / "blocks/blk00001.dat"
    resume.write_bytes(bytes([1]) * resume.stat().st_size)
    worker.stage = "restore"
    with pytest.raises(ValueError, match="does not continue from the Core blocks here"):
        mainnet_restore.restore(worker)
    # Nothing took its place, not even the Scanner that did check out.
    assert not worker.dumps.exists() and not (worker.index / "config.json").exists()
    assert not [*worker.root.glob(".restore-*"), *worker.index.glob(".restore-*")]


def test_restore_job_leaves_a_part_without_a_backup_missing(worker):
    (worker.core_dir / "blocks").mkdir(parents=True)
    (worker.core_dir / "blocks/blk00000.dat").write_bytes(bytes(88))
    synchronize(worker, "restore")
    assert json.loads((worker.run / "restore.json").read_text())["action"] == "skipped-not-empty"
    # An unfinished first synchronization: no index and no Scanner yet, and nothing to restore them from.
    worker.stage = "producer"
    mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
@pytest.mark.parametrize("damage", ["foreign-run", "missing-index-backup"])
def test_restore_job_refuses_backups_that_do_not_belong_together(worker, tmp_path, monkeypatch, damage):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    wipe_working_dataset(worker)
    if damage == "foreign-run":
        manifest = tmp_path / "s3/local/dumps/manifest.json"
        atomic_json(manifest, {**json.loads(manifest.read_text()), "run_id": "another-run"})
        message = "do not belong together: run IDs differ"
    else:
        (tmp_path / "s3/local/index/manifest.json").unlink()
        message = "lacks the backups index"
    worker.stage = "restore"
    with pytest.raises(ValueError, match=message):
        mainnet_restore.restore(worker)
    assert worker.dataset_members() == []


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_restore_job_replaces_a_dataset_with_an_unfinished_index(worker, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    (worker.index / ".writing").touch()
    (worker.dumps / "Scanner/LastProcessedBlockHeight.txt").write_text("a later failed run")
    worker.run_id = "mainnet-sync-local-2"
    synchronize(worker, "restore")
    assert json.loads((worker.run / "restore.json").read_text())["action"] == "restored"
    assert not (worker.index / ".writing").exists()
    assert (worker.dumps / "Scanner/LastProcessedBlockHeight.txt").read_text() == str(HEIGHT)
    assert not [*worker.root.glob(".clear-*"), *worker.index.glob(".clear-*")]
    worker.stage = "producer"
    mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
@pytest.mark.parametrize("backups", ["no-backups", "missing-index-backup", "foreign-run"])
def test_unfinished_index_stays_until_its_backups_check_out(worker, tmp_path, monkeypatch, backups):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci", "checkpoint")
    (worker.index / ".writing").touch()
    present = worker.dataset_members()
    if backups == "no-backups":
        shutil.rmtree(tmp_path / "s3/local")
        message = "unfinished and S3 holds no backups"
    elif backups == "missing-index-backup":
        (tmp_path / "s3/local/index/manifest.json").unlink()
        message = "lacks the backups index"
    else:
        manifest = tmp_path / "s3/local/dumps/manifest.json"
        atomic_json(manifest, {**json.loads(manifest.read_text()), "run_id": "another-run"})
        message = "do not belong together"
    worker.stage = "restore"
    with pytest.raises(ValueError, match=message):
        mainnet_restore.restore(worker)
    assert worker.dataset_members() == present and (worker.index / ".writing").exists()


def test_restore_job_refuses_archived_blocks_without_backups(worker, tmp_path):
    (tmp_path / "s3/local/blocks").mkdir(parents=True)
    (tmp_path / "s3/local/blocks/blk00000.dat").write_bytes(bytes(88))
    worker.stage = "restore"
    with pytest.raises(ValueError, match="archived blocks but no backups"):
        mainnet_restore.restore(worker)


def test_producer_refuses_an_empty_dataset_the_restore_job_did_not_check(worker):
    worker.stage = "producer"
    with pytest.raises(ValueError, match="restore job did not check S3"):
        mainnet_jobs.require_complete_dataset(worker)
    atomic_json(worker.run / "restore.json", {"run_id": "an-earlier-run", "action": "skipped-no-backup"})
    with pytest.raises(ValueError, match="restore job did not check S3"):
        mainnet_jobs.require_complete_dataset(worker)
    first_synchronization(worker)
    mainnet_jobs.require_complete_dataset(worker)


def test_producer_continues_an_unfinished_first_synchronization(worker):
    (worker.core_dir / "blocks").mkdir(parents=True)
    (worker.core_dir / "blocks/blk00000.dat").write_bytes(bytes(88))
    mainnet_jobs.require_complete_dataset(worker)
    # Without the full block history and without an index, nothing can be parsed any more.
    (worker.core_dir / "blocks/blk00000.dat").unlink()
    with pytest.raises(ValueError, match="incomplete"):
        mainnet_jobs.require_complete_dataset(worker)


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_checkpoint_job_refuses_an_index_another_job_changed(worker, tmp_path, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci")
    manifest = json.loads((worker.index / "manifest.json").read_text())
    atomic_json(worker.index / "manifest.json", {**manifest, "run_id": "a-manual-index-update"})
    worker.stage = "checkpoint"
    with pytest.raises(ValueError, match="not the one this synchronization"):
        mainnet_jobs.checkpoint(worker)
    assert not (tmp_path / "s3/local/index").exists()


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_only_the_checkpoint_replaces_the_dumplings_backup(worker, tmp_path, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    def publish(current, height):
        events.append("dumplings")
        return publish_dumplings(current, height)

    monkeypatch.setattr(mainnet_jobs, "publish_dumplings", publish)
    synchronize(worker, "restore")
    backup = tmp_path / "s3/local/dumps/manifest.json"
    backup.parent.mkdir(parents=True)
    backup.write_text("the previous synchronization")
    synchronize(worker, "producer", "blocksci")
    assert backup.read_text() == "the previous synchronization"
    synchronize(worker, "checkpoint")
    assert json.loads(backup.read_text())["last_processed_height"] == HEIGHT
    assert events.index("dumplings") < events.index("prune")


@pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")
def test_failed_core_checkpoint_cannot_publish_done(worker, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    synchronize(worker, "restore", "producer", "blocksci")
    published = []
    real_backup, real_publish = worker.backup, worker.publish_json

    def backup(root, members, prefix, metadata, name):
        if prefix == worker.c["backup_uri"]:
            events.append("core-backup-failed")
            raise RuntimeError("final checkpoint upload failed")
        events.append("index-backup")
        return real_backup(root, members, prefix, metadata, name)

    monkeypatch.setattr(worker, "backup", backup)
    monkeypatch.setattr(worker, "publish_json", lambda uri, value: published.append(uri) or real_publish(uri, value))
    worker.stage = "checkpoint"
    with pytest.raises(RuntimeError, match="final checkpoint"):
        mainnet_jobs.checkpoint(worker)
    offline = ("offline-core", min(1024, worker.c["dbcache_mb"]))
    assert events[-5:] == ["index-backup", offline, "prune", "clean-stop", "core-backup-failed"]
    assert not (worker.run / "done.json").exists()
    assert not any(uri.endswith(("/done.json", "mainnet-checkpoint.done")) for uri in published)
    # The index stays complete: the next synchronization updates it and backs it up again.
    assert not (worker.index / ".writing").exists()
