"""A reanalysis (mainnet.rebuild) and the reindex job that only a reanalysis submits."""
# ruff: noqa: F811  (tests take the imported fixtures as arguments)

import json
import shutil
from dataclasses import replace

import pytest

from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import resolve_configuration, resolve_run_images
from coinjoin_pipeline.execution import stage_submission, mainnet_sync
from coinjoin_pipeline.node import mainnet_jobs
from coinjoin_pipeline.node.mainnet_worker import atomic_json
from job_scripts import embedded_file

# The fixtures come from the synchronization tests; pytest finds them by these names.
from test_mainnet_sync import config, no_core_settle_wait, worker  # noqa: F401
from test_mainnet_sync import fake_components, synchronize, wipe_working_dataset
from test_mainnet_archive_rebuild import synchronized_and_pruned

pytestmark = pytest.mark.skipif(shutil.which("zstd") is None, reason="requires zstd")


def test_a_requested_rebuild_builds_both_parts_again_and_keeps_the_old_backups(worker, tmp_path, monkeypatch):
    events = []
    synchronized_and_pruned(worker, tmp_path, monkeypatch, events)
    dumps_before = json.loads((tmp_path / "s3/local/dumps/manifest.json").read_text())
    index_before = json.loads((tmp_path / "s3/local/index/manifest.json").read_text())
    worker.run_id = "mainnet-sync-local-2"
    worker.c["rebuild"] = ["dumplings", "index"]
    synchronize(worker, "restore")
    restore = json.loads((worker.run / "restore.json").read_text())
    assert (restore["action"], restore["rebuilt"]) == ("rebuilt-from-archive", ["dumplings", "index"])
    assert restore["blocks"]["files"] == 1 and worker.reindex_marker.is_file()
    assert not worker.dumps.exists() and not (worker.index / "config.json").exists()
    # The old backups stay until this run's checkpoint replaces them.
    assert json.loads((tmp_path / "s3/local/dumps/manifest.json").read_text()) == dumps_before
    assert json.loads((tmp_path / "s3/local/index/manifest.json").read_text()) == index_before
    events.clear()
    synchronize(worker, "reindex", "producer", "blocksci", "checkpoint")
    assert events[0] == ("reindex", 768) and "online-core" in events
    assert "dumplings" in events and "blocksci-config" in events and "prune" in events
    for prefix in ("dumps", "index"):
        manifest = json.loads((tmp_path / f"s3/local/{prefix}/manifest.json").read_text())
        assert manifest["run_id"] == "mainnet-sync-local-2"


def test_a_rebuild_of_one_part_leaves_the_other(worker, tmp_path, monkeypatch):
    synchronized_and_pruned(worker, tmp_path, monkeypatch, [])
    index_files = (worker.index / "files.txt").read_text()
    worker.run_id = "mainnet-sync-local-2"
    worker.c["rebuild"] = ["dumplings"]
    synchronize(worker, "restore")
    restore = json.loads((worker.run / "restore.json").read_text())
    assert (restore["action"], restore["rebuilt"]) == ("rebuilt-from-archive", ["dumplings"])
    assert not worker.dumps.exists() and (worker.index / "files.txt").read_text() == index_files


def test_a_rebuild_on_an_empty_multijob_restores_core_and_the_other_part(worker, tmp_path, monkeypatch):
    synchronized_and_pruned(worker, tmp_path, monkeypatch, [])
    index_files = (worker.index / "files.txt").read_text()
    wipe_working_dataset(worker)
    worker.run_id = "mainnet-sync-local-2"
    worker.c["rebuild"] = ["dumplings"]
    synchronize(worker, "restore")
    restore = json.loads((worker.run / "restore.json").read_text())
    assert (restore["action"], restore["rebuilt"]) == ("rebuilt-from-archive", ["dumplings"])
    assert set(restore["parts"]) == {"core", "index"}
    assert (worker.core_dir / "blocks/blk00000.dat").is_file() and not worker.dumps.exists()
    assert (worker.index / "files.txt").read_text() == index_files
    assert worker.reindex_marker.is_file()


def test_the_reindex_job_ends_at_once_without_restored_blocks(worker, monkeypatch):
    events = []
    fake_components(worker, monkeypatch, events)
    monkeypatch.setattr(worker, "reindex_core", lambda dbcache_mb=None: pytest.fail("no reindex"))
    synchronize(worker, "restore", "reindex")
    reindexed = json.loads((worker.run / "reindex.json").read_text())
    assert (reindexed["state"], reindexed["action"]) == ("done", "skipped")
    assert not events


def test_the_reindex_job_refuses_a_chain_without_the_last_generation(worker, tmp_path, monkeypatch):
    events = []
    synchronized_and_pruned(worker, tmp_path, monkeypatch, events)
    worker.run_id = "mainnet-sync-local-2"
    worker.c["rebuild"] = ["dumplings"]
    synchronize(worker, "restore")
    atomic_json(worker.root / "current-ready.json", {"height": 500001, "hash": "b" * 64})
    worker.stage = "reindex"
    with pytest.raises(ValueError, match="without the last generation's block"):
        mainnet_jobs.reindex(worker)
    # The marker stays, so the producer still refuses Core and a new run reindexes again.
    assert worker.reindex_marker.is_file()


def test_rebuild_names_only_known_parts(config):
    mapping = {
        "action": "mainnet-sync",
        "run_id": config.experiment.run_id,
        "artifacts": {"endpoint_url": "http://127.0.0.1:9000", "credentials_file": "/c", "profile": "local"},
        "mainnet": {
            "root": config.experiment.mainnet.root,
            "state_uri": "s3://local/sync",
            "backup_uri": "s3://local/core",
            "blocks_uri": "s3://local/blocks",
            "dumplings_uri": "s3://local/dumps",
            "rebuild": ["core"],
        },
        "blocksci": {"index_dir": config.experiment.blocksci.index_dir, "index_backup_uri": "s3://local/index"},
    }
    with pytest.raises(ConfigurationError, match="mainnet.rebuild takes"):
        resolve_configuration(PipelineConfiguration.from_mapping(mapping))
    mapping["mainnet"]["rebuild"] = ["dumplings", "index"]
    resolved = resolve_run_images(resolve_configuration(PipelineConfiguration.from_mapping(mapping)))[0]
    assert resolved.experiment.mainnet.rebuild == ("dumplings", "index")
    # The restore check proves every backup restores, so it never rebuilds.
    settings = json.loads(embedded_file(mainnet_sync.render_restore_check(resolved), "settings.json"))
    assert settings["rebuild"] == []


def test_only_a_reanalysis_submits_the_reindex_job(config, monkeypatch):
    calls = []
    monkeypatch.setattr(
        stage_submission, "submit_pbs_job", lambda job, _dry: calls.append(job) or f"{100 + len(calls)}.local"
    )
    rebuild = replace(config.experiment.mainnet, rebuild=("dumplings",))
    mainnet_sync.submit_sync(replace(config, experiment=replace(config.experiment, mainnet=rebuild)))
    assert [job.stage for job in calls][:3] == ["mainnet-restore", "mainnet-reindex", "mainnet-producer"]
    assert calls[1].dependencies == ("101.local",) and calls[2].dependencies == ("102.local",)


def test_the_reindex_job_takes_its_own_budget(config):
    script = mainnet_sync.render_sync(config, "reindex")
    assert "select=1:ncpus=8:mem=48gb" in script and "walltime=48:00:00" in script


@pytest.mark.parametrize("parts", [(), ("dumplings",), ("index",), ("dumplings", "index")])
def test_only_a_full_index_parse_uses_the_larger_blocksci_budget(config, parts):
    mainnet = replace(config.experiment.mainnet, rebuild=parts)
    experiment = replace(config.experiment, mainnet=mainnet)
    script = mainnet_sync.render_sync(replace(config, experiment=experiment), "blocksci")
    cpus, memory, hours = (4, 128, 72) if "index" in parts else (2, 96, 24)
    assert f"select=1:ncpus={cpus}:mem={memory}gb:scratch_ssd=20gb" in script
    assert f"walltime={hours}:00:00" in script


def test_full_index_parse_keeps_an_explicit_memory_setting(config):
    mainnet = replace(config.experiment.mainnet, rebuild=("index",))
    pbs = config.experiment.pbs
    pbs = replace(pbs, blocksci=replace(pbs.blocksci, mem="192gb"))
    experiment = replace(config.experiment, mainnet=mainnet, pbs=pbs)
    script = mainnet_sync.render_sync(replace(config, experiment=experiment), "blocksci")
    assert "select=1:ncpus=4:mem=192gb" in script
