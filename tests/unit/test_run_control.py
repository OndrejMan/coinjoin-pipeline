"""cjp status and cjp stop read and act on the records the pipeline itself keeps."""

import json
import subprocess
from pathlib import Path

import pytest

from coinjoin_pipeline import status, stop

# qstat -w -u on OpenPBS 23.06: a header, then one row per listed job.
QSTAT = """
pbs-m1.metacentrum.cz:
                                                                                                   Req'd  Req'd   Elap
Job ID                         Username        Queue           Jobname         SessID   NDS  TSK   Memory Time  S Time
------------------------------ --------------- --------------- --------------- -------- ---- ----- ------ ----- - -----
11.pbs-m1.metacentrum.cz       alice           q_2h            blocksci           20795    1     1    2gb 02:00 R 00:18
12.pbs-m1.metacentrum.cz       alice           q_2h            report               --     1     1    2gb 02:00 H   --
"""
JOBS = {
    "items": [
        {"metadata": {"labels": {"coinjoin.run-id": "run-1"}}, "status": {"active": 1}},
        {
            "metadata": {"labels": {"coinjoin.run-id": "run-2"}},
            "status": {"conditions": [{"type": "Failed", "status": "True"}]},
        },
    ]
}


def _record(root: Path, run_id: str, stage: str, job_id: str) -> None:
    path = root / run_id / ".pbs" / f"{stage}.jobid"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(job_id + "\n")


@pytest.fixture
def commands(monkeypatch):
    """Answer qstat, kubectl and qdel like a frontend with two runs."""
    seen: list[list[str]] = []

    def run(command, **kwargs):
        seen.append(command)
        stdout = ""
        if command[0] == "qstat":
            stdout = QSTAT
        elif "get" in command and "name" in command:
            stdout = "pod/btc-node-1\n"
        elif "get" in command:
            stdout = json.dumps(JOBS)
        elif "logs" in command:
            stdout = "pod log\n"
        return subprocess.CompletedProcess(command, 0, stdout, "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
    return seen


def test_status_joins_recorded_jobs_with_one_scheduler_and_one_kubernetes_query(tmp_path, commands, capsys) -> None:
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-1", "unified-report", "12.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-2", "coinjoin-analysis", "9.pbs-m1.metacentrum.cz")

    code = status.main(["--run-id", "run-1", "--run-id", "run-2", "--json"], runs_root=tmp_path)

    assert code == 0
    report = json.loads(capsys.readouterr().out)
    assert report["warnings"] == []
    assert report["runs"]["run-1"] == {
        "jobIds": {"blocksci": "11.pbs-m1.metacentrum.cz", "unified-report": "12.pbs-m1.metacentrum.cz"},
        "pbs": {"blocksci": "running", "unified-report": "queued"},
        "emulation": "running",
    }
    # A job missing from the listing has left the queue.
    assert report["runs"]["run-2"]["pbs"] == {"coinjoin-analysis": "finished"}
    assert report["runs"]["run-2"]["emulation"] == "failed"
    assert [command[0] for command in commands] == ["qstat", "kubectl"]


def test_status_searches_roots_in_order_and_skips_invalid_records(tmp_path, commands, capsys) -> None:
    first, second = tmp_path / "lab", tmp_path / "checkout"
    _record(first, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    _record(second, "run-1", "blocksci", "99.pbs-m1.metacentrum.cz")
    _record(second, "run-1", "coinjoin-analysis", "bad id;")

    status.main(
        ["--run-id", "run-1", "--search-root", str(first), "--search-root", str(second), "--json", "--no-kubernetes"]
    )

    report = json.loads(capsys.readouterr().out)
    assert report["runs"]["run-1"]["jobIds"] == {"blocksci": "11.pbs-m1.metacentrum.cz"}
    assert "Invalid PBS job ID" in report["warnings"][0]


def test_status_reports_an_unavailable_scheduler_instead_of_guessing(tmp_path, monkeypatch, capsys) -> None:
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    monkeypatch.setattr(status, "scheduler_states", lambda: None)

    status.main(["--run-id", "run-1", "--json", "--no-kubernetes"], runs_root=tmp_path)

    report = json.loads(capsys.readouterr().out)
    assert "pbs" not in report["runs"]["run-1"]
    assert report["warnings"] == ["PBS status is unavailable."]


def test_status_takes_s3_job_ids_only_for_runs_without_a_local_record(tmp_path, commands, monkeypatch, capsys) -> None:
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    credentials = tmp_path / "credentials"
    credentials.write_text("")
    read = []

    def s3_job_ids(access, prefix):
        read.append(prefix)
        return {"blocksci": "12.pbs-m1.metacentrum.cz", "report": "bad id;"}

    monkeypatch.setattr("coinjoin_pipeline.run_records.s3_job_ids", s3_job_ids)
    s3 = ["--artifact-uri", "s3://bucket/runs", "--s3-endpoint-url", "https://s3.example"]
    s3 += ["--s3-credentials-file", str(credentials), "--s3-profile", "coinjoin"]

    status.main(
        ["--run-id", "run-1", "--run-id", "run-2", "--s3-job-ids", *s3, "--json", "--no-kubernetes"],
        runs_root=tmp_path,
    )

    report = json.loads(capsys.readouterr().out)
    # run-1 keeps its local record; only run-2, which has none, is read from S3.
    assert read == ["s3://bucket/runs/run-2"]
    assert report["runs"]["run-1"]["jobIds"] == {"blocksci": "11.pbs-m1.metacentrum.cz"}
    assert report["runs"]["run-2"] == {
        "jobIds": {"blocksci": "12.pbs-m1.metacentrum.cz"},
        "pbs": {"blocksci": "queued"},
    }
    assert report["warnings"] == [
        "Invalid PBS job ID in s3://bucket/runs/run-2/.pbs/report.jobid; check that job manually."
    ]


def test_status_refresh_records_merges_s3_job_ids_and_writes_the_missing_ones(
    tmp_path, commands, monkeypatch, capsys
) -> None:
    """The frontend that launched a run records only its driving job; the stages are in S3."""
    _record(tmp_path, "run-1", "conductor", "10.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-1", "blocksci", "8.pbs-m1.metacentrum.cz")
    credentials = tmp_path / "credentials"
    credentials.write_text("")
    monkeypatch.setattr(
        "coinjoin_pipeline.run_records.s3_job_ids",
        lambda access, prefix: {
            "conductor": "10.pbs-m1.metacentrum.cz",
            # Resubmitted by a resume: the local copy is the stale one.
            "blocksci": "11.pbs-m1.metacentrum.cz",
            "unified-report": "12.pbs-m1.metacentrum.cz",
        },
    )
    s3 = ["--artifact-uri", "s3://bucket/runs", "--s3-endpoint-url", "https://s3.example"]
    s3 += ["--s3-credentials-file", str(credentials), "--s3-profile", "coinjoin"]

    status.main(["--run-id", "run-1", "--refresh-records", *s3, "--json", "--no-kubernetes"], runs_root=tmp_path)

    report = json.loads(capsys.readouterr().out)
    assert report["runs"]["run-1"]["jobIds"] == {
        "blocksci": "11.pbs-m1.metacentrum.cz",
        "conductor": "10.pbs-m1.metacentrum.cz",
        "unified-report": "12.pbs-m1.metacentrum.cz",
    }
    records = tmp_path / "run-1" / ".pbs"
    assert (records / "blocksci.jobid").read_text() == "11.pbs-m1.metacentrum.cz\n"
    assert (records / "unified-report.jobid").read_text() == "12.pbs-m1.metacentrum.cz\n"


def test_status_reports_unreadable_s3_job_ids_as_a_warning(tmp_path, commands, monkeypatch, capsys) -> None:
    from coinjoin_pipeline.storage.s3 import ArtifactTransportError

    credentials = tmp_path / "credentials"
    credentials.write_text("")

    def unreadable(access, prefix):
        raise ArtifactTransportError("listing failed")

    monkeypatch.setattr("coinjoin_pipeline.run_records.s3_job_ids", unreadable)
    s3 = ["--artifact-uri", "s3://bucket/runs", "--s3-endpoint-url", "https://s3.example"]
    s3 += ["--s3-credentials-file", str(credentials), "--s3-profile", "coinjoin"]

    status.main(["--run-id", "run-1", "--s3-job-ids", *s3, "--json", "--no-kubernetes"], runs_root=tmp_path)

    report = json.loads(capsys.readouterr().out)
    assert report["runs"]["run-1"]["jobIds"] == {}
    assert report["warnings"] == ["run-1: S3 job IDs are unavailable: listing failed"]


def test_status_rejects_an_invalid_run_id(tmp_path, capsys) -> None:
    assert status.main(["--run-id", "../escape"], runs_root=tmp_path) != 0
    assert "run ID" in capsys.readouterr().err


def test_stop_saves_pod_logs_deletes_labelled_resources_and_cancels_every_job(tmp_path, commands, capsys) -> None:
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-1", "unified-report", "12.pbs-m1.metacentrum.cz")
    log = tmp_path / "stop-pods.log"

    code = stop.main(
        ["--run-id", "run-1", "--namespace", "ns", "--save-pod-logs", str(log), "--json"], runs_root=tmp_path
    )

    assert code == 0
    result = json.loads(capsys.readouterr().out)
    assert result == {
        "runId": "run-1",
        "complete": True,
        "cancelled": {"blocksci": "11.pbs-m1.metacentrum.cz", "unified-report": "12.pbs-m1.metacentrum.cz"},
        "warnings": [],
    }
    assert log.read_text() == "pod log\n"
    delete = next(command for command in commands if "delete" in command)
    assert delete[3:5] == ["--namespace", "ns"]
    assert delete[5:] == [
        "delete",
        "jobs,pods,services,configmaps,serviceaccounts",
        "-l",
        "coinjoin.run-id=run-1",
        "--ignore-not-found",
        "--wait=false",
    ]
    assert [command for command in commands if command[0] == "qdel"] == [
        ["qdel", "11.pbs-m1.metacentrum.cz"],
        ["qdel", "12.pbs-m1.metacentrum.cz"],
    ]


def test_stop_keeps_the_pod_logs_of_running_pods_when_another_pod_has_not_started(
    tmp_path, monkeypatch, capsys
) -> None:
    """A stop during the emulation's start-up saved nothing once one container was still being created."""
    logged: list[str] = []

    def run(command, **_kwargs):
        if "get" in command:
            return subprocess.CompletedProcess(command, 0, "pod/btc-node-1\npod/wasabi-coordinator-1\npod/wasabi-backend-1\n", "")
        if "logs" in command:
            pod = command[command.index("logs") + 1]
            logged.append(pod)
            if pod == "pod/wasabi-coordinator-1":
                return subprocess.CompletedProcess(command, 1, "", "is waiting to start: ContainerCreating")
            return subprocess.CompletedProcess(command, 0, f"[{pod}] started\n", "")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")
    log = tmp_path / "stop-pods.log"

    code = stop.main(
        ["--run-id", "run-1", "--namespace", "ns", "--save-pod-logs", str(log), "--json"], runs_root=tmp_path
    )

    assert code == 0
    assert sorted(logged) == ["pod/btc-node-1", "pod/wasabi-backend-1", "pod/wasabi-coordinator-1"]
    assert log.read_text() == "[pod/btc-node-1] started\n[pod/wasabi-backend-1] started\n"
    result = json.loads(capsys.readouterr().out)
    assert result["complete"] is True
    assert result["warnings"] == ["The logs of 1 of 3 pods could not be saved: pod/wasabi-coordinator-1."]


def _s3_arguments(tmp_path: Path) -> list[str]:
    credentials = tmp_path / "credentials"
    credentials.write_text("")
    return [
        "--artifact-uri", "s3://bucket/runs", "--s3-endpoint-url", "https://s3.example",
        "--s3-credentials-file", str(credentials), "--s3-profile", "coinjoin",
    ]  # fmt: skip


def test_stop_cancels_the_driving_job_first_and_reads_the_stages_again_once_it_is_gone(
    tmp_path, monkeypatch, capsys
) -> None:
    """The frontend records only the driving job; a stage it submits while stop runs must not escape."""
    _record(tmp_path, "run-1", "conductor", "10.pbs-m1.metacentrum.cz")
    events: list[str] = []
    listed = iter(
        [
            {"conductor": "10.pbs-m1.metacentrum.cz", "blocksci": "11.pbs-m1.metacentrum.cz"},
            # Submitted between the first read and the conductor's end.
            {
                "conductor": "10.pbs-m1.metacentrum.cz",
                "blocksci": "11.pbs-m1.metacentrum.cz",
                "unified-report": "12.pbs-m1.metacentrum.cz",
            },
        ]
    )

    def s3_job_ids(access, prefix):
        events.append("read")
        return next(listed)

    states = iter(["R", "E", None])

    def qstat_job_state(job_id):
        events.append("qstat")
        return next(states) or "MISSING"

    def run(command, **_kwargs):
        if command[0] == "qdel":
            events.append(f"qdel {command[1].split('.')[0]}")
        elif "delete" in command:
            events.append("kubectl delete")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr("coinjoin_pipeline.run_records.s3_job_ids", s3_job_ids)
    monkeypatch.setattr(stop, "qstat_job_state", qstat_job_state)
    monkeypatch.setattr(stop.time, "sleep", lambda _seconds: None)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")

    code = stop.main(["--run-id", "run-1", "--namespace", "ns", "--json", *_s3_arguments(tmp_path)], runs_root=tmp_path)

    assert code == 0
    assert events == [
        "read", "qdel 10", "qstat", "qstat", "qstat", "read", "kubectl delete", "qdel 11", "qdel 12",
    ]  # fmt: skip
    assert json.loads(capsys.readouterr().out)["cancelled"] == {
        "conductor": "10.pbs-m1.metacentrum.cz",
        "blocksci": "11.pbs-m1.metacentrum.cz",
        "unified-report": "12.pbs-m1.metacentrum.cz",
    }


def test_stop_copies_the_saved_pod_logs_to_the_runs_prefix(tmp_path, commands, monkeypatch, capsys) -> None:
    """The frontend's disk is not where a stopped run's evidence should live alone."""
    copied: list[tuple[str, str]] = []
    monkeypatch.setattr("coinjoin_pipeline.run_records.s3_job_ids", lambda access, prefix: {})
    monkeypatch.setattr(
        stop, "upload_s3_file", lambda access, source, uri, **_options: copied.append((source.read_text(), uri))
    )
    log = tmp_path / "stop-pods.log"

    arguments = ["--run-id", "run-1", "--namespace", "ns", "--save-pod-logs", str(log), "--json"]
    code = stop.main([*arguments, *_s3_arguments(tmp_path)], runs_root=tmp_path)

    assert code == 0
    assert copied == [("pod log\n", "s3://bucket/runs/run-1/.pipeline/conductor/stop-pods.log")]
    assert json.loads(capsys.readouterr().out)["warnings"] == []


def test_stop_stays_complete_when_the_pod_logs_cannot_be_copied(tmp_path, commands, monkeypatch, capsys) -> None:
    def refuse(*_arguments, **_options):
        raise stop.ArtifactTransportError("endpoint down")

    monkeypatch.setattr("coinjoin_pipeline.run_records.s3_job_ids", lambda access, prefix: {})
    monkeypatch.setattr(stop, "upload_s3_file", refuse)

    arguments = ["--run-id", "run-1", "--namespace", "ns", "--save-pod-logs", str(tmp_path / "pods.log"), "--json"]
    code = stop.main([*arguments, *_s3_arguments(tmp_path)], runs_root=tmp_path)

    assert code == 0
    result = json.loads(capsys.readouterr().out)
    assert result["complete"] is True
    assert "were not copied to s3://bucket/runs/run-1/.pipeline/conductor/stop-pods.log" in result["warnings"][0]


def test_stop_is_incomplete_while_the_cancelled_driving_job_is_still_listed(tmp_path, monkeypatch, capsys) -> None:
    _record(tmp_path, "run-1", "conductor", "10.pbs-m1.metacentrum.cz")
    monkeypatch.setattr(stop, "qstat_job_state", lambda job_id: "R")
    monkeypatch.setattr(stop.time, "sleep", lambda _seconds: None)
    clock = iter(range(0, 10_000, 100))
    monkeypatch.setattr(stop.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(subprocess, "run", lambda command, **_kwargs: subprocess.CompletedProcess(command, 0, "", ""))
    monkeypatch.setattr("shutil.which", lambda name: f"/usr/bin/{name}")

    code = stop.main(["--run-id", "run-1", "--pbs-only", "--json"], runs_root=tmp_path)

    assert code != 0
    result = json.loads(capsys.readouterr().out)
    assert result["complete"] is False
    assert "PBS still lists job 10.pbs-m1.metacentrum.cz after qdel" in result["warnings"][0]


def test_a_driving_job_slow_to_leave_still_leaves_the_run_cleaned_up_within_the_frontends_limit(
    tmp_path, commands, monkeypatch, capsys
) -> None:
    """The Lab's frontend ends a stop after 110 s: the wait ends well before and the cleanup still runs."""
    _record(tmp_path, "run-1", "conductor", "10.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    clock = [0.0]
    monkeypatch.setattr(stop, "qstat_job_state", lambda job_id: "E")
    monkeypatch.setattr(stop.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(stop.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))

    code = stop.main(["--run-id", "run-1", "--namespace", "ns", "--json"], runs_root=tmp_path)

    assert code != 0
    result = json.loads(capsys.readouterr().out)
    assert "PBS still lists job 10.pbs-m1.metacentrum.cz after qdel" in result["warnings"][0]
    # A minute at most, so that the cleanup below fits in the frontend's 110 s.
    assert clock[0] <= 60
    assert any("delete" in command for command in commands)
    assert ["qdel", "11.pbs-m1.metacentrum.cz"] in commands
    assert result["cancelled"]["blocksci"] == "11.pbs-m1.metacentrum.cz"


def test_stop_counts_finished_jobs_as_cancelled_and_reports_real_failures(tmp_path, monkeypatch, capsys) -> None:
    _record(tmp_path, "run-1", "blocksci", "11.pbs-m1.metacentrum.cz")
    _record(tmp_path, "run-1", "unified-report", "12.pbs-m1.metacentrum.cz")

    def run(command, **_kwargs):
        if command[:2] == ["qdel", "11.pbs-m1.metacentrum.cz"]:
            return subprocess.CompletedProcess(command, 35, "", "qdel: Job has finished 11.pbs-m1")
        if command[0] == "qdel":
            return subprocess.CompletedProcess(command, 1, "", "qdel: Unauthorized Request")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr("shutil.which", lambda _name: "/usr/bin/qdel")

    code = stop.main(["--run-id", "run-1", "--pbs-only", "--json"], runs_root=tmp_path)

    assert code != 0
    result = json.loads(capsys.readouterr().out)
    assert result["complete"] is False
    assert result["cancelled"] == {"blocksci": "11.pbs-m1.metacentrum.cz"}
    assert result["warnings"] == [
        "unified-report: qdel 12.pbs-m1.metacentrum.cz failed (exit 1): qdel: Unauthorized Request"
    ]


def test_stop_without_kubectl_is_incomplete(tmp_path, monkeypatch, capsys) -> None:
    def run(command, **_kwargs):
        if command[0] == "kubectl":
            raise FileNotFoundError("kubectl")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(subprocess, "run", run)

    code = stop.main(["--run-id", "run-1", "--json"], runs_root=tmp_path)

    assert code != 0
    assert "kubectl is missing" in json.loads(capsys.readouterr().out)["warnings"][0]


def test_observations_keep_unavailable_pbs_and_failed_or_absent_markers_distinct():
    from coinjoin_pipeline.run_records import StageState, observe_run
    from coinjoin_pipeline.execution.probes import PROBE_TERMINAL, PROBE_UNKNOWN

    jobs = {"analysis": "42.server"}
    assert observe_run(jobs, None, None, None).stages["analysis"].phase is None
    assert observe_run(jobs, {}, None, None).stages["analysis"].phase == PROBE_TERMINAL
    unknown = StageState.from_qstat("42.server", "?")
    assert unknown.phase == PROBE_UNKNOWN and not unknown.live and unknown.marker is None
    failed = StageState.from_qstat("42.server", "R", marker="failed")
    assert failed.live and failed.marker == "failed"
