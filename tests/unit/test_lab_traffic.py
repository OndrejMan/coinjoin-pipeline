"""Local-only command accounting. There is no live scheduler or cluster here."""
import json
import os
import subprocess
import sys

from coinjoin_pipeline.lab_traffic import _label


def test_allowlisted_labels_do_not_include_operands():
    assert _label("kubectl", ["--kubeconfig", "private", "-n", "sensitive", "get", "pods"]) == (
        "Kubernetes", "kubectl get pods"
    )
    assert _label("s5cmd", ["--profile", "private", "cat", "s3://private"]) == ("S3", "s5cmd cat")
    assert _label("qstat", ["-x", "-f", "111.private"]) == ("PBS", "qstat -x -f")
    assert _label("qsub", ["-W", "depend=afterok:111.private"]) == ("PBS", "qsub -W")
    assert _label("kubectl", ["version", "--client"]) is None
    assert _label("s5cmd", ["version"]) is None
    assert _label("klist", ["-s"]) is None


def test_only_local_lab_processes_record_their_own_children(tmp_path):
    executable = tmp_path / "kubectl"
    executable.write_text("#!/bin/sh\nexit 0\n")
    executable.chmod(0o700)
    script = """from coinjoin_pipeline.lab_traffic import observe_lab_commands
import subprocess
observe_lab_commands()
subprocess.run(["kubectl", "get", "pods", "-n", "private"], check=True)
"""
    env = {"PATH": str(tmp_path), "CJ_FRONTEND_SOCKET": str(tmp_path / "frontend.sock"),
           "PYTHONPATH": os.pathsep.join(sys.path)}
    for extra in ({}, {"LAB_TRAFFIC_ACTION": "jobs", "PBS_JOBID": "1"}, {"LAB_TRAFFIC_ACTION": "jobs"}):
        subprocess.run([sys.executable, "-c", script], env={**env, **extra}, check=True)
    lines = [line for path in (tmp_path / ".traffic").glob("*.jsonl") for line in path.read_text().splitlines()]
    assert len(lines) == 1
    assert "private" not in lines[0]
    assert json.loads(lines[0])["command"] == "kubectl get pods"
