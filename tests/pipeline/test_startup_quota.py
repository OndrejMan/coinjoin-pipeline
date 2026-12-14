"""Quota races after submission must not consume even the last emulation attempt."""

import subprocess
from pathlib import Path

import pytest
from test_emulation_retry import PREFIX

from coinjoin_pipeline.execution import emulation_drive as drive

@pytest.mark.parametrize("outcome", ["success", "crash", "timeout", "image"])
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
            "OUTCOME": outcome, "NAMESPACE": "test", "POD_NAME": "controller",
            "ARTIFACT_URI": "s3://bucket/runs", "RUN_ID": "run-1",
            "EMULATION_TIMEOUT_SECONDS": "0" if outcome == "timeout" else "120",
        },
    )
    success = outcome == "success"
    expected = "done" if success else "failed"
    assert proc.returncode == (0 if success else 1)
    assert proc.stdout.splitlines() == [PREFIX + "/.k8s/upload." + ("done" if success else "failed"), expected]
    assert not (tmp_path / ".controller.failed").exists()
