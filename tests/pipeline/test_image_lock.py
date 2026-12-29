"""One launch must keep the same producer references throughout a queued run."""

import hashlib
import json
import tarfile
from unittest.mock import patch

import pytest
from job_scripts import embedded_file
from test_conductor import Launch
from test_emulation_options import S3_EMULATE

from coinjoin_pipeline import cli, registry
from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution import image_lock, run_manifest
from coinjoin_pipeline.execution.conductor import write_bundle
from coinjoin_pipeline.execution.emulation_quota import wasabi_images
from coinjoin_pipeline.execution.kubernetes import render_emulation_resources
from coinjoin_pipeline.execution.plan import full_run_plan_from_args
from coinjoin_pipeline.execution.stage_scripts import StageScripts
from coinjoin_pipeline.storage.s3 import S3Target


def configured(tmp_path, **options):
    return RunContext.prepare(PipelineConfiguration.from_paths({
        **S3_EMULATE, "runs_root": str(tmp_path), "scenario": "scenarios/overactive-local.json", **options
    }))


def test_launch_manifest_bundle_jobs_and_replay_agree(tmp_path, public_registry, monkeypatch):
    context = configured(tmp_path, **{
        "action": "full-run", "stages.analysis": True, "stages.blocksci": True, "stages.mappings": True,
        "blocksci.workflow": "reusable", "images.sake": "docker://ghcr.io/ondrejman/coinjoin-mappings-sake:v1",
    })
    with patch.object(cli, "execute") as execute:
        assert cli._execute_experiment(context, ["run", "experiment.yaml"]) == 0
    launch = execute.call_args.args[0]
    record = json.loads((launch.run_dir / "research_manifest.json").read_text())["host_launcher"]
    lock = record["image_lock"]
    assert len(lock) == len(public_registry) == len(set(public_registry)) == 13
    assert lock["images.emulator"]["requested"].endswith(":latest")
    assert all("@sha256:" in item["resolved"] for item in lock.values())
    assert record["effective_images"]["blocksci"] == lock["images.blocksci"]["resolved"]
    assert record["configuration"]["images"]["emulator"] == lock["images.emulator"]["resolved"]

    # Tags and the launcher's environment are no longer available on the node.
    monkeypatch.setattr(registry, "registry_digest", lambda *_: pytest.fail("second lookup"))
    monkeypatch.setenv("BLOCKSCI_IMAGE", "ghcr.io/other/bad:latest")
    bundle = write_bundle(
        launch.config.experiment, {}, tmp_path, walltime="01:00:00", scenario_text=launch.scenario_text, image_lock=lock
    )
    with tarfile.open(bundle) as archive:
        experiment = json.load(archive.extractfile("experiment.yaml"))
        scenario = archive.extractfile("scenario.json").read()
    assert hashlib.sha256(scenario).hexdigest() == record["scenario_sha256"]
    resumed = Launch(saved=bundle).run(configured(tmp_path, action="full-run", resume_run=True).config)
    assert resumed.context.image_lock == lock
    assert resumed.context.scenario_text == launch.scenario_text
    path = tmp_path / "replay.json"
    path.write_bytes(scenario)
    experiment.update(scenario=str(path), run_id="new-run")
    replay_path = tmp_path / "experiment.yaml"
    replay_path.write_text(json.dumps(experiment))
    replay = image_lock.lock_launch(RunContext.prepare(load_configuration(["run", str(replay_path)])))
    args = replay.config.experiment
    assert args.images == launch.config.experiment.images
    assert args.dumplings == launch.config.experiment.dumplings
    rendered = json.loads(render_emulation_resources(args, scenario.decode()))
    pod = next(i for i in rendered["items"] if i["kind"] == "Job")["spec"]["template"]["spec"]
    controller, uploader = pod["containers"]
    assert controller["image"] == args.images.emulator
    assert uploader["image"] == pod["initContainers"][0]["image"] == args.images.uploader
    assert '--pod-images "$COINJOIN_POD_IMAGES"' in controller["command"][-1]
    env = {i["name"]: i.get("value") for i in controller["env"]}
    assert json.loads(env["COINJOIN_POD_IMAGES"]) == record["configuration"]["kubernetes"]["pod_images"]
    scripts = StageScripts(args, S3Target.from_args(args))
    for job in full_run_plan_from_args(args).scheduled():
        settings = embedded_file(scripts.render(job), "settings.json")
        for image in job.images:
            assert image in settings and "@sha256:" in image


@pytest.mark.parametrize("version,services", [
    ("2.0.3", {"wasabi-backend:2.0.4"}),
    ("2.6.0", {"wasabi-backend:2.6.0", "wasabi-coordinator:2.6.0"}),
    ("latest", {"wasabi-coordinator:latest"}),
])
def test_version_specific_pods(version, services):
    assert wasabi_images({"default_version": version, "wallets": [{}]}) == services | {"wasabi-client:" + version}


def test_mixed_versions_include_delayed_wallets_and_distributor():
    assert wasabi_images({"default_version": "2.0.3", "distributor_version": "2.6.0",
                          "wallets": [{"version": "2.0.4", "delay_rounds": 2}]}) == {
        "wasabi-backend:2.6.0", "wasabi-coordinator:2.6.0", "wasabi-client:2.6.0",
        "wasabi-client:2.0.4", "wasabi-client:2.0.3",
    }


def test_emulate_joinmarket_omits_unused_images(tmp_path, public_registry):
    ctx = configured(tmp_path, engine="joinmarket", scenario="scenarios/defaultJoinMarket.json")
    args = image_lock.lock_launch(ctx).config.experiment
    assert set(args.kubernetes.pod_images) == {"btc-node", "irc-server", "joinmarket-client-server"}
    assert len(public_registry) == 5
    assert "@sha256:" in args.images.emulator
    assert "@sha256:" in args.images.uploader


def test_registry_failure_precedes_launch_and_dry_run_is_offline(tmp_path, monkeypatch):
    ctx = configured(tmp_path)
    with patch.object(cli, "execute") as execute:
        with pytest.raises(registry.RegistryError, match="cannot pin"):
            cli._execute_experiment(ctx, [])
        execute.assert_not_called()
    assert not (ctx.run_dir / "research_manifest.json").exists()
    monkeypatch.setattr(registry, "registry_digest", lambda *_: pytest.fail("dry run registry access"))
    assert cli._execute_experiment(configured(tmp_path, action="full-run", dry_run=True), []) == 0


def test_missing_or_unpinned_pod_image_refuses_replay(tmp_path, public_registry):
    ctx = configured(tmp_path, **{"kubernetes.pod_images": {"btc-node": "ghcr.io/test/btc:latest"}})
    with pytest.raises(ValueError, match="digest reference"):
        image_lock.lock_launch(ctx)
    ctx = configured(tmp_path, **{"kubernetes.pod_images": {"btc-node": "ghcr.io/test/btc@sha256:" + "f" * 64}})
    with pytest.raises(ValueError, match="missing wasabi"):
        image_lock.lock_launch(ctx)


def test_pod_digest_must_use_lowercase_hex_before_launch(tmp_path, public_registry):
    digest = "ghcr.io/test/btc@sha256:" + "aF" * 32
    ctx = configured(tmp_path, **{"kubernetes.pod_images": {"btc-node": digest}})
    with pytest.raises(ValueError, match="invalid container image reference"):
        image_lock.lock_launch(ctx)
    assert not public_registry


def test_pbs_recovers_the_original_launch_without_rewriting_it(tmp_path, public_registry, monkeypatch):
    prior = image_lock.lock_launch(configured(tmp_path))
    original = {"action": "emulate", "configuration": prior.config.as_mapping()}
    remote = {"run_id": "run-1", "earlier_host_launchers": [original], "host_launcher": {"action": "full-run"}}
    monkeypatch.setattr(image_lock, "s3_json", lambda *_: remote)
    public_registry.clear()
    ctx = configured(tmp_path, **{"action": "pbs-from-s3", "scenario": None, "stages.blocksci": True})
    current = image_lock.lock_launch(ctx)
    args = current.config.experiment
    assert args.images.emulator == prior.config.experiment.images.emulator
    assert args.images.uploader == prior.config.experiment.images.uploader
    assert len(public_registry) == 2  # BlockSci and the report, no new emulation or baseline.
    with patch.object(run_manifest, "upload_s3_file") as send:
        run_manifest.record_analysis_submission(current.config, S3Target.from_args(args), current.image_lock)
    _, path, uri = send.call_args.args
    assert "/run-1/.pipeline/analyses/" in uri
    assert json.loads(path.read_text())["image_lock"] == current.image_lock
    assert not (current.run_dir / "research_manifest.json").exists()


def test_new_tags_cannot_replace_the_producers_of_stored_data(tmp_path, public_registry, monkeypatch):
    prior = image_lock.lock_launch(configured(tmp_path, **{
        "action": "full-run", "stages.analysis": True, "stages.blocksci": True,
    }))
    original = {"action": "full-run", "configuration": prior.config.as_mapping()}
    remote = {"run_id": "run-1", "host_launcher": original}
    monkeypatch.setattr(image_lock, "s3_json", lambda *_: remote)
    public_registry.clear()
    ctx = configured(tmp_path, **{"action": "pbs-from-s3", "scenario": None, "stages.blocksci": True})
    current = image_lock.lock_launch(ctx)
    assert current.config.experiment.images.blocksci == prior.config.experiment.images.blocksci
    assert public_registry == ["python:3.12-slim-bookworm"]
    explicit = configured(tmp_path, **{
        "action": "pbs-from-s3", "scenario": None, "stages.blocksci": True, "images.version": "chosen"
    })
    current = image_lock.lock_launch(explicit)
    assert current.image_lock["images.blocksci"]["requested"].endswith(":chosen")
    remote["run_id"] = "another-run"
    current = image_lock.lock_launch(ctx)
    assert "@sha256:" not in current.config.experiment.images.emulator
    assert "@sha256:" not in current.config.experiment.images.uploader


def test_update_compares_the_cache_with_the_configured_image_name(tmp_path, public_registry):
    context = image_lock.lock_launch(configured(tmp_path, **{
        "action": "pbs-from-s3", "scenario": None, "stages.blocksci": True,
        "blocksci.workflow": "cached", "blocksci.task": "update",
        "blocksci.cache_source_run_id": "source-run", "blocksci.max_block": 3,
        "blocksci.bitcoin_blocks_uri": "s3://bucket/blocks", "blocksci.network": "bitcoin",
        "blocksci.expected_block_hash": "a" * 64,
    }))
    args = context.config.experiment
    scripts = StageScripts(args, S3Target.from_args(args))
    scripts.pins.index_name = "docker://ghcr.io/ondrejman/blocksci-complete:latest"
    job, = [j for j in full_run_plan_from_args(args).scheduled() if j.name == "blocksci-update"]
    settings = json.loads(embedded_file(scripts.render(job), "settings.json"))
    assert settings["image_name"] == scripts.pins.index_name
