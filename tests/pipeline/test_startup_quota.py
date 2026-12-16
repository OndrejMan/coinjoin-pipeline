"""Quota races after submission must not consume even the last emulation attempt."""

import json
import subprocess
from hashlib import sha256
from pathlib import Path
from unittest import mock

import pytest
from test_emulation_retry import ACCESS, ACTIVE, PREFIX, Run, full_run
from test_quota_admission import Cluster, config, limit
from test_s3_temporary_secret import emulation_args

from coinjoin_pipeline.execution import emulation_drive as drive
from coinjoin_pipeline.execution import kubernetes, quota_admission as gate
from coinjoin_pipeline.execution.markers import RunFailedError
from coinjoin_pipeline.storage.s3 import ArtifactTransportError

TOKEN = "a" * 32
DENIED = "startup-quota-v1:" + TOKEN + "\n"


def test_denied_twice_without_a_retry_budget(tmp_path):
    cluster = Cluster()
    run = Run(
        failures=[DENIED, DENIED.replace(TOKEN, "b" * 32)],
        waits=[ArtifactTransportError("refused"), ArtifactTransportError("refused"), None],
    )
    args = full_run(tmp_path, 0)
    (tmp_path / "scenario.json").write_text('{"default_version":"2.6.0","wallets":[]}')
    with mock.patch.object(gate.time, "sleep") as pause:
        run.drive(args, cluster=cluster)
    assert run.started == [1, 1, 1]
    assert run.prepared == ["quota-" + TOKEN, "quota-" + "b" * 32]
    assert pause.call_count == 2
    assert cluster.calls.count(("get", "resourcequotas")) == 3


def test_permanent_shortage_stops_after_ten_rechecks(tmp_path):
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run()
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunFailedError, match="exhausted 10 quota rechecks"):
        run.drive(config(tmp_path), cluster=cluster)
    assert pause.call_count == 10
    assert all(270 <= call.args[0] <= 330 for call in pause.call_args_list)
    assert cluster.calls.count(("get", "resourcequotas")) == 11
    assert not run.started and cluster.gate is None


def test_probe_submission_and_controller_share_the_limit_and_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr(gate, "MAX_QUOTA_RECHECKS", 2)
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run(failures=[DENIED], waits=[ArtifactTransportError("quota")])
    run.launch = mock.Mock(wraps=run.launch, side_effect=[kubernetes.SubmissionQuotaError("quota"), mock.DEFAULT])

    def clear(_seconds):
        cluster.quotas = [limit()]

    with (
        mock.patch.object(gate.time, "sleep", side_effect=clear) as pause,
        mock.patch.object(drive, "wait_until_run_id_unused"),
        pytest.raises(RunFailedError, match="exhausted 2 quota rechecks"),
    ):
        run.drive(config(tmp_path), cluster=cluster)
    assert pause.call_count == 2 and run.started == [1]
    assert run.prepared == ["quota-" + TOKEN]
    assert cluster.gate["data"]["until"] == "0"


def test_short_walltime_stops_before_sleep_even_after_a_rejected_start(tmp_path, monkeypatch):
    run = Run(upload="failed", submitted=1, failures=[DENIED])
    monkeypatch.setenv("COINJOIN_CONDUCTOR_DEADLINE", str(int(gate.time.time()) + 25))
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunFailedError, match="PBS walltime"):
        run.drive(full_run(tmp_path, 0))
    pause.assert_not_called()
    assert run.prepared == ["quota-" + TOKEN] and not run.started


def test_slow_recheck_cannot_launch_when_the_time_reserve_is_gone(tmp_path, monkeypatch):
    settings = config(tmp_path)
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run()
    reserve = (
        gate.EMULATION_JOB_START_TIMEOUT_SECONDS + settings.experiment.emulation_timeout + gate.RUN_RESOURCES_GONE_TIMEOUT_SECONDS
    )
    monkeypatch.setattr(gate, "poll_delay", lambda _: 330)
    monkeypatch.setenv("COINJOIN_CONDUCTOR_DEADLINE", str(1000 + reserve + 331))
    clock = mock.Mock(return_value=1000)
    monkeypatch.setattr(gate.time, "time", clock)

    def clear(seconds):
        assert seconds == 330
        clock.return_value += seconds + 2
        cluster.quotas = [limit()]

    with mock.patch.object(gate.time, "sleep", side_effect=clear), pytest.raises(RunFailedError, match="PBS walltime"):
        run.drive(settings, cluster=cluster)
    assert not run.started and cluster.gate["data"]["until"] == "0"


def test_restored_quota_wait_after_archiving_survives_interruption(tmp_path):
    run = Run(upload="failed", submitted=2, failures=[DENIED])
    args = full_run(tmp_path, 1)
    with mock.patch.object(gate.time, "sleep", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        run.drive(args)
    assert not run.started
    assert run.prepared == ["quota-" + TOKEN]
    with mock.patch.object(drive, "s3_text", return_value=run.receipts[drive.emulation_attempt_uri(PREFIX)]):
        receipt = drive.submitted_emulation_attempt(ACCESS, PREFIX)
    assert receipt == drive.QuotaWait(2, TOKEN)
    with mock.patch.object(gate.time, "sleep"):
        resumed = Run(submitted=receipt, waits=[None]).drive(args)
    assert resumed.started == [2]
    # A conductor that died just after apply must not delete its active replacement.
    adopted = Run(submitted=receipt, job=ACTIVE, waits=[None])
    with mock.patch.object(adopted, "launch", wraps=adopted.launch) as launch:
        adopted.drive(args)
    launch.assert_not_called()
    assert adopted.prepared == [] and adopted.submitted == 2


@pytest.mark.parametrize("body", ["failed\n", "exceeded quota: requests.cpu", DENIED + "other", None])
def test_no_exemption_without_a_structured_startup_marker(tmp_path, body):
    run = Run(upload="failed", submitted=1, failures=[body])
    with pytest.raises(RunFailedError):
        run.drive(full_run(tmp_path, 0))
    assert run.started == run.prepared == []


def test_only_quota_is_free_in_a_mix_of_failures(tmp_path):
    run = Run(
        upload="failed", submitted=1, failures=["failed", DENIED, "failed"],
        waits=[ArtifactTransportError("quota"), ArtifactTransportError("DNS")],
    )
    with mock.patch.object(gate.time, "sleep"), pytest.raises(RunFailedError, match="DNS"):
        run.drive(full_run(tmp_path, 1))
    assert run.started == [2, 2]
    assert run.prepared == [1, "quota-" + TOKEN]


@pytest.mark.parametrize("action", ["full-run", "emulate"])
def test_controller_contract(tmp_path, action):
    args = emulation_args(tmp_path, {"action": action})
    manifest = json.loads(kubernetes.render_emulation_resources(args.experiment, "{}"))
    items = {obj["kind"]: obj for obj in manifest["items"]}
    controller = items["Job"]["spec"]["template"]["spec"]["containers"][0]
    env = {r["name"]: r.get("value") for r in controller["env"]}
    assert env.get("COINJOIN_K8S_PREALLOCATE") == ("1" if action == "full-run" else None)
    patch = [r for r in items["Role"]["rules"] if "patch" in r["verbs"]]
    assert bool(patch) == (action == "full-run")
    assert all(r["resources"] == ["pods"] for r in patch)


@pytest.mark.parametrize("engine,client", [("joinmarket", "jcs"), ("wasabi", "wasabi-client")])
def test_gate_patch_only_applies_to_this_runs_pods(tmp_path, engine, client):
    args = emulation_args(tmp_path, {"action": "full-run", "engine": engine})
    manifest = json.loads(kubernetes.render_emulation_resources(args.experiment, '{"wallets":[{},{}]}'))
    role = next(obj for obj in manifest["items"] if obj["kind"] == "Role")
    rule, = [r for r in role["rules"] if "patch" in r["verbs"]]
    suffix = sha256(b"run-1").hexdigest()[:16]
    assert all(name.endswith("-" + suffix) for name in rule["resourceNames"])
    assert f"{client}-001-{suffix}" in rule["resourceNames"]
    assert f"{client}-002-{suffix}" not in rule["resourceNames"]


def test_uploader_keeps_the_quota_receipt_and_sends_it_last(tmp_path):
    script = Path(drive.__file__).with_name("k8s_s3_uploader.sh").read_text()
    (tmp_path / ".controller.failed").write_text(DENIED)
    harness = """
set -eu
write_s3_credentials() { :; }
s5() {
    echo "$1"
    if [ "$1" = cp ]; then
        cat "$2"
        echo "$3"
    fi
}
"""
    proc = subprocess.run(
        ["sh", "-c", harness + script.replace("/artifacts", str(tmp_path))],
        capture_output=True, text=True, env={"ARTIFACT_URI": "s3://bucket/runs", "RUN_ID": "run-1",
                                            "EMULATION_TIMEOUT_SECONDS": "120"}, check=False,
    )
    assert proc.returncode == 1
    assert proc.stdout.splitlines() == ["sync", "cp", DENIED.strip(), PREFIX + "/.k8s/upload.failed"]


@pytest.mark.parametrize("outcome", ["quota", "success", "crash", "unmarked", "timeout", "image"])
def test_uploader_rechecks_markers_after_polling_the_controller(tmp_path, outcome):
    script = Path(drive.__file__).with_name("k8s_s3_uploader.sh").read_text()
    harness = """
set -eu
write_s3_credentials() { :; }
s5() { if [ "$1" = cp ]; then echo "$3"; cat "$2"; fi; }
kubectl() {
    case "$*" in
        *exitCode*waiting.reason*)
            case "$OUTCOME" in
                quota) echo "$TOKEN" > /artifacts/.controller.failed; echo 1 ;;
                success) echo done > /artifacts/.controller.done; echo 0 ;;
                crash) echo 1 ;;
                unmarked) echo 0 ;;
                image) echo ImagePullBackOff ;;
            esac ;;
        *) echo "split request" >&2; return 1 ;;
    esac
}
"""
    proc = subprocess.run(
        ["sh", "-c", (harness + script).replace("/artifacts", str(tmp_path))],
        capture_output=True, text=True, timeout=5, check=False,
        env={
            "OUTCOME": outcome, "TOKEN": DENIED.strip(), "NAMESPACE": "test", "POD_NAME": "controller",
            "ARTIFACT_URI": "s3://bucket/runs", "RUN_ID": "run-1",
            "EMULATION_TIMEOUT_SECONDS": "0" if outcome == "timeout" else "120",
        },
    )
    success = outcome == "success"
    expected = DENIED.strip() if outcome == "quota" else "done" if success else "failed"
    assert proc.returncode == (0 if success else 1)
    assert proc.stdout.splitlines() == [PREFIX + "/.k8s/upload." + ("done" if success else "failed"), expected]
    assert (tmp_path / ".controller.failed").exists() == (outcome == "quota")


@pytest.mark.parametrize(("finish", "probes"), [(2, [0]), (602, [0, 300, 600])])
def test_uploader_polls_the_volume_while_the_api_is_unavailable(tmp_path, finish, probes):
    script = Path(drive.__file__).with_name("k8s_s3_uploader.sh").read_text()
    harness = """
set -eu
clock=0
date() { echo "$clock"; }
sleep() {
    clock=$((clock + $1))
    if [ "$clock" -ge "$FINISH" ]; then echo done > /artifacts/.controller.done; fi
}
write_s3_credentials() { :; }
kubectl() {
    echo "$clock" >> /artifacts/probes
    echo 1
    return 1
}
s5() { echo "$clock $1"; }
"""
    proc = subprocess.run(
        ["sh", "-c", (harness + script).replace("/artifacts", str(tmp_path))],
        capture_output=True, text=True, timeout=5, check=True,
        env={
            "FINISH": str(finish), "NAMESPACE": "test", "POD_NAME": "controller",
            "ARTIFACT_URI": "s3://bucket/runs", "RUN_ID": "run-1", "EMULATION_TIMEOUT_SECONDS": "900",
        },
    )
    assert proc.stdout.splitlines() == [f"{finish} sync", f"{finish} cp"]
    assert [int(t) for t in (tmp_path / "probes").read_text().splitlines()] == probes
