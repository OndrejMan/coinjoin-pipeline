"""Verify the rig's shutdown checks with local shell doubles for PBS and Kubernetes."""

import subprocess
from pathlib import Path

import pytest

CASES = Path(__file__).resolve().parents[1] / "support" / "s3-conductor-cases.sh"


@pytest.mark.parametrize(
    ("check", "output", "status", "gone"),
    [
        ("job_gone", "    job_state = F", 0, True),
        ("job_gone", "    job_state = R", 0, False),
        ("job_gone", "    job_state = Q", 0, False),
        ("job_gone", "qstat: Unknown Job Id 1.pbs", 153, True),
        ("job_gone", "qstat: cannot connect to server", 1, False),
        ("job_gone", "", 0, False),
        ("run_objects_gone", "", 0, True),
        ("run_objects_gone", "pod/controller", 0, False),
        ("run_objects_gone", "", 1, False),
    ],
)
def test_only_confirmed_absence_counts_as_cleanup(check, output, status, gone):
    script = """
        set -euo pipefail
        source "$1"
        mock_reply() { printf '%s' "$mock_output"; return "$mock_status"; }
        qstat() { mock_reply; }
        kube() { mock_reply; }
        mock_output="$3" mock_status="$4"
        "$2" 1.pbs
    """
    result = subprocess.run(
        ["bash", "-c", script, "test", str(CASES), check, output, str(status)], capture_output=True, text=True
    )
    assert result.returncode == (0 if gone else 1), result.stderr
