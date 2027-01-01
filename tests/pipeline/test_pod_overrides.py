"""Exercise the same experiment through decoding, quota planning and the Job."""

import json

import pytest
from test_emulation_options import S3_EMULATE

from coinjoin_pipeline.arguments import load_configuration
from coinjoin_pipeline.configuration import ConfigurationError, PipelineConfiguration
from coinjoin_pipeline.context import RunContext
from coinjoin_pipeline.execution.conductor import conductor_configuration
from coinjoin_pipeline.execution.emulation_quota import MIB, experiment_peak, scenario_peak
from coinjoin_pipeline.execution.kubernetes import render_emulation_resources


def scenario(count=17):
    return {"default_version": "2.6.0", "wallets": [{"funds": [10000], "delay_rounds": 1}] * count}


@pytest.mark.parametrize("count", [17, 27, 28, 32, 33])
def test_sparse_yaml_changes_only_the_selected_resources(tmp_path, count):
    data = scenario(count)
    path = tmp_path / "input.json"
    path.write_text(json.dumps(data))
    yaml = tmp_path / "run.yaml"
    yaml.write_text(
        f"action: full-run\nscenario: {path}\nrun_id: test-overrides\n"
        "artifacts:\n  uri: s3://test-bucket/runs\n  endpoint_url: https://s3.example\n"
        "  credentials_file: /tmp/example\n  profile: test\n"
        "kubernetes:\n  resources:\n    wasabi-client:\n      cpu_request: 0.051\n"
        "      memory_limit_mib: 1234\n    btc-node:\n      memory_request_mib: 222\n"
    )
    args = RunContext.prepare(load_configuration(["run", str(yaml)])).config.experiment
    plain = scenario_peak("wasabi", data)
    peak = experiment_peak(args)
    assert peak["requests.cpu"] == (2000 if count <= 27 else 5850) + 51 * count
    assert peak["limits.cpu"] == plain["limits.cpu"]
    assert peak["requests.memory"] == plain["requests.memory"] + (222 - (256 if count <= 32 else 512)) * MIB
    assert peak["limits.memory"] == plain["limits.memory"] + count * (1234 - (672 if count <= 32 else 960)) * MIB
    assert peak["services.nodeports"] == plain["services.nodeports"]
    assert peak == experiment_peak(args, preview=True)
    bundle = conductor_configuration(args)
    assert PipelineConfiguration.from_mapping(bundle).experiment.kubernetes.resources == args.kubernetes.resources
    rendered = json.loads(render_emulation_resources(args, path.read_text()))
    job = next(item for item in rendered["items"] if item["kind"] == "Job")
    controller, uploader = job["spec"]["template"]["spec"]["containers"]
    assert '--pod-resources "$COINJOIN_POD_RESOURCES"' in controller["command"][-1]
    env = {item["name"]: item.get("value") for item in controller["env"]}
    assert json.loads(env["COINJOIN_POD_RESOURCES"]) == args.kubernetes.resources
    assert "COINJOIN_POD_RESOURCES" not in str(uploader)


def test_normal_job_has_no_override_and_stale_quota_cannot_reduce_the_peak(tmp_path):
    path = tmp_path / "input.json"
    path.write_text(json.dumps(scenario()))
    options = {**S3_EMULATE, "scenario": str(path)}
    original = RunContext.prepare(PipelineConfiguration.from_paths(options)).config.experiment
    assert "--pod-resources" not in render_emulation_resources(original, path.read_text())
    options["kubernetes.resources"] = {"wasabi-client": {"cpu_limit": 1}}
    options["kubernetes.planned_quota"] = json.dumps({"requests.cpu": "50", "limits.cpu": "1"})
    changed = RunContext.prepare(PipelineConfiguration.from_paths(options)).config.experiment
    peak = experiment_peak(changed)
    assert peak["requests.cpu"] == 50_000
    assert peak["limits.cpu"] == 30_000


@pytest.mark.parametrize("patch", [
    [], {"unknown": {"cpu_request": 1}}, {"Job": {"cpu_limit": 2}}, {"btc-node": {}},
    {"btc-node": {"cpu_limit": 0}}, {"btc-node": {"cpu_limit": True}},
    {"btc-node": {"memory_limit_mib": 1.5}}, {"btc-node": {"cpu_request": 0.0001}},
    {"btc-node": {"cpu_limit": float("inf")}}, {"btc-node": {"limits": {}}},
    {"btc-node": {"memory_limit_mib": 1}}, {"wasabi-client": {"cpu_request": 1}},
    {"joinmarket-client": {"cpu_limit": 1}},
])
def test_invalid_override_rejected_before_launch(tmp_path, patch):
    path = tmp_path / "input.json"
    path.write_text(json.dumps(scenario()))
    with pytest.raises(ConfigurationError, match="resources"):
        RunContext.prepare(PipelineConfiguration.from_paths({
            **S3_EMULATE, "scenario": str(path), "kubernetes.resources": patch,
        }))
