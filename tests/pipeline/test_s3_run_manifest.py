"""The copy of a run's launch record in its S3 prefix: when it is uploaded and what a resume keeps."""

import json
from unittest import mock

import pytest
from config_support import configuration

from coinjoin_pipeline.execution import s3_run_manifest
from coinjoin_pipeline.runs import store_host_manifest
from coinjoin_pipeline.storage.s3 import ArtifactTransportError

URI = "s3://bucket/runs/run-1/research_manifest.json"


def _args(tmp_path):
    return configuration(
        {
            "action": "full-run",
            "artifacts.backend": "s3",
            "driver": "kubernetes",
            "artifacts.uri": "s3://bucket/runs",
            "run_id": "run-1",
            "runs_root": tmp_path,
            "artifacts.endpoint_url": "https://s3.example",
            "artifacts.credentials_file": "/credentials",
            "artifacts.profile": "coinjoin",
            "artifacts.secret_name": "coinjoin-s3",
            "kubernetes.namespace": "coinjoin-ns",
            "kubernetes.reuse_namespace": True,
        }
    )


@pytest.fixture
def uploads(tmp_path):
    """What each upload carried: the object and the launches the record held at that moment."""
    sent = []

    def upload(_access, source, uri, **_options):
        record = json.loads(source.read_text())
        earlier = [item["launch_id"] for item in record.get("earlier_host_launchers", [])]
        sent.append((uri, earlier, record["host_launcher"]["launch_id"], record["host_launcher"]["status"]))

    s3_run_manifest._PUBLISHED.clear()
    with mock.patch.object(s3_run_manifest, "upload_s3_file", side_effect=upload):
        yield sent
    s3_run_manifest._PUBLISHED.clear()
    s3_run_manifest._HANDED_OVER[0] = False


def _record(tmp_path, launch_id="local", status="prepared"):
    target = tmp_path / "run-1/research_manifest.json"
    store_host_manifest(target, {"launch_id": launch_id, "status": status})
    return target


def test_a_new_run_uploads_its_record_and_again_with_its_outcome(tmp_path, uploads) -> None:
    target = _record(tmp_path)
    with mock.patch.object(s3_run_manifest, "s3_json") as remote:
        s3_run_manifest.publish_run_manifest(_args(tmp_path))
    # A new run's prefix was just found empty, so there is nothing to read back.
    remote.assert_not_called()

    store_host_manifest(target, {"launch_id": "local", "status": "completed"})
    s3_run_manifest.republish_run_manifests()
    s3_run_manifest.republish_run_manifests()

    assert uploads == [(URI, [], "local", "prepared"), (URI, [], "local", "completed")]


def test_a_run_without_a_launch_record_publishes_nothing(tmp_path, uploads) -> None:
    s3_run_manifest.publish_run_manifest(_args(tmp_path))
    s3_run_manifest.republish_run_manifests()
    assert uploads == []


def test_a_continued_run_keeps_the_launches_only_s3_records(tmp_path, uploads) -> None:
    target = _record(tmp_path, "resume")
    recorded = {
        "host_launcher": {"launch_id": "second", "status": "failed"},
        "earlier_host_launchers": [{"launch_id": "first", "status": "failed"}],
    }
    with (
        mock.patch.object(s3_run_manifest, "s3_prefix_has_objects", return_value=True),
        mock.patch.object(s3_run_manifest, "s3_json", return_value=recorded),
    ):
        s3_run_manifest.publish_run_manifest(_args(tmp_path), continued=True)
        # A second resume from this directory already holds them.
        s3_run_manifest.publish_run_manifest(_args(tmp_path), continued=True)

    assert uploads == [(URI, ["first", "second"], "resume", "prepared")] * 2
    assert json.loads(target.read_text())["host_launcher"]["launch_id"] == "resume"


def test_a_continued_run_leaves_an_empty_prefix_empty(tmp_path, uploads) -> None:
    _record(tmp_path)
    with mock.patch.object(s3_run_manifest, "s3_prefix_has_objects", return_value=False):
        s3_run_manifest.publish_run_manifest(_args(tmp_path), continued=True)
    s3_run_manifest.republish_run_manifests()
    assert uploads == []


def test_an_unreadable_copy_is_replaced(tmp_path, uploads, capsys) -> None:
    _record(tmp_path)
    with (
        mock.patch.object(s3_run_manifest, "s3_prefix_has_objects", return_value=True),
        mock.patch.object(s3_run_manifest, "s3_json", side_effect=json.JSONDecodeError("bad", "{", 0)),
    ):
        s3_run_manifest.publish_run_manifest(_args(tmp_path), continued=True)
    assert uploads == [(URI, [], "local", "prepared")]
    assert "is unreadable and is replaced" in capsys.readouterr().err


def test_a_failed_last_upload_only_warns(tmp_path, uploads, capsys) -> None:
    _record(tmp_path)
    s3_run_manifest.publish_run_manifest(_args(tmp_path))
    with mock.patch.object(s3_run_manifest, "upload_s3_file", side_effect=ArtifactTransportError("s5cmd cp failed")):
        s3_run_manifest.republish_run_manifests()
    assert "still records a running launch: s5cmd cp failed" in capsys.readouterr().err
    assert not s3_run_manifest._PUBLISHED


def test_a_record_handed_to_the_conductor_is_not_uploaded_again(tmp_path, uploads) -> None:
    """The launching command ends first (or detaches); its exit code is not the run's outcome."""
    _record(tmp_path)
    s3_run_manifest.publish_run_manifest(_args(tmp_path))
    s3_run_manifest.hand_over_run_manifests()
    s3_run_manifest.republish_run_manifests()
    assert uploads == [(URI, [], "local", "prepared")]
    assert s3_run_manifest.run_handed_over()


def test_a_resume_takes_the_launch_it_handed_over_from_the_copy_the_job_wrote(tmp_path, uploads) -> None:
    """The run directory only knows that the command ended; the job recorded how the run did."""
    target = _record(tmp_path, launch_id="first", status="handed-over")
    store_host_manifest(target, {"launch_id": "refused", "status": "failed"})
    store_host_manifest(target, {"launch_id": "resume", "status": "prepared"})
    recorded = {"host_launcher": {"launch_id": "first", "status": "failed", "exit_code": 1}}
    with mock.patch.object(s3_run_manifest, "s3_json", return_value=recorded):
        with mock.patch.object(s3_run_manifest, "s3_prefix_has_objects", return_value=True):
            s3_run_manifest.publish_run_manifest(_args(tmp_path), continued=True)
    assert uploads == [(URI, ["first", "refused"], "resume", "prepared")]
    earlier = json.loads(target.read_text())["earlier_host_launchers"]
    assert earlier[0] == {"launch_id": "first", "status": "failed", "exit_code": 1}
    assert earlier[1]["status"] == "failed"


def test_the_conductor_writes_the_runs_outcome_into_its_launch(tmp_path, uploads, monkeypatch) -> None:
    recorded = {
        "host_launcher": {"launch_id": "resume", "status": "prepared"},
        "earlier_host_launchers": [{"launch_id": "first", "status": "prepared"}],
    }
    monkeypatch.setenv("COINJOIN_LAUNCH_ID", "resume")
    with mock.patch.object(s3_run_manifest, "s3_json", return_value=recorded):
        s3_run_manifest.record_run_outcome(_args(tmp_path), 1)
    assert uploads == [(URI, ["first"], "resume", "failed")]
    assert recorded["host_launcher"]["exit_code"] == 1 and "finished_at" in recorded["host_launcher"]


@pytest.mark.parametrize(
    ("launch_id", "recorded"),
    [
        ("first", {"host_launcher": {"launch_id": "resume", "status": "prepared"}}),
        (None, {"host_launcher": {"launch_id": "resume", "status": "prepared"}}),
        ("first", None),
    ],
    ids=["a-later-launch-owns-the-record", "not-a-conductor-job", "no-record"],
)
def test_an_outcome_is_written_only_into_the_launch_of_this_job(
    tmp_path, uploads, monkeypatch, capsys, launch_id, recorded
) -> None:
    monkeypatch.delenv("COINJOIN_LAUNCH_ID", raising=False)
    if launch_id:
        monkeypatch.setenv("COINJOIN_LAUNCH_ID", launch_id)
    with mock.patch.object(s3_run_manifest, "s3_json", return_value=recorded):
        s3_run_manifest.record_run_outcome(_args(tmp_path), 0)
    assert uploads == []
    assert "does not record this job's launch" in capsys.readouterr().err


def test_an_outcome_that_cannot_be_written_only_warns(tmp_path, uploads, monkeypatch, capsys) -> None:
    monkeypatch.setenv("COINJOIN_LAUNCH_ID", "local")
    with mock.patch.object(s3_run_manifest, "s3_json", side_effect=ArtifactTransportError("endpoint down")):
        s3_run_manifest.record_run_outcome(_args(tmp_path), 0)
    assert uploads == []
    assert "still records a running launch: endpoint down" in capsys.readouterr().err
