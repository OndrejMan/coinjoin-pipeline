"""Quota races after submission must not consume even the last emulation attempt."""

import subprocess
from pathlib import Path
from unittest import mock

import pytest
from test_emulation_retry import PREFIX, Run
from test_quota_admission import Cluster, config, limit

from coinjoin_pipeline.execution import emulation_drive as drive
from coinjoin_pipeline.execution import quota_admission as gate
from coinjoin_pipeline.execution.markers import RunFailedError

TOKEN = "a" * 32
DENIED = "startup-quota-v1:" + TOKEN + "\n"


def test_permanent_shortage_stops_after_ten_rechecks(tmp_path):
    cluster = Cluster()
    cluster.quotas = [limit(used="70")]
    run = Run()
    with mock.patch.object(gate.time, "sleep") as pause, pytest.raises(RunFailedError, match="exhausted 10 quota rechecks"):
        run.drive(config(tmp_path), cluster=cluster)
    assert pause.call_args_list == [mock.call(30)] * 10
    assert cluster.calls.count(("get", "resourcequotas")) == 11
    assert not run.started and cluster.gate is None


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


@pytest.mark.parametrize("outcome", ["quota", "success", "crash", "timeout", "image"])
def test_uploader_rechecks_markers_after_polling_the_controller(tmp_path, outcome):
    script = Path(drive.__file__).with_name("k8s_s3_uploader.sh").read_text()
    harness = """
set -eu
write_s3_credentials() { :; }
s5() { if [ "$1" = cp ]; then echo "$3"; cat "$2"; fi; }
kubectl() {
    case "$*" in
        *exitCode*)
            case "$OUTCOME" in
                quota) echo "$TOKEN" > /artifacts/.controller.failed; echo 1 ;;
                success) echo done > /artifacts/.controller.done; echo 0 ;;
                crash) echo 1 ;;
            esac ;;
        *) if [ "$OUTCOME" = image ]; then echo ImagePullBackOff; fi ;;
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
