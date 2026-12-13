"""Which S3 PBS submissions require a coinjoin-analysis baseline already in the bucket."""

from unittest import mock

import pytest
from config_support import configuration as Namespace

from coinjoin_pipeline.execution import stage_submission
from coinjoin_pipeline.storage.s3 import ArtifactTransportError


def _args(tmp_path, overrides=None):
    values = {
        "runs_root": tmp_path,
        "artifacts.uri": "s3://bucket/runs",
        "run_id": "run-1",
        "artifacts.endpoint_url": "https://s3.example",
        "artifacts.credentials_file": "/credentials",
        "artifacts.profile": "coinjoin",
        "artifacts.secret_name": "coinjoin-s3",
        "kubernetes.namespace": "coinjoin-ns",
        "dry_run": False,
        "stages.analysis": False,
        "stages.blocksci": True,
        "stages.mappings": False,
    }
    values.update(overrides or {})
    return Namespace(values)


@pytest.fixture
def submission():
    with (
        mock.patch.object(stage_submission, "s3_access_preflight"),
        mock.patch.object(stage_submission, "s3_object_exists", return_value=False) as exists,
        mock.patch.object(stage_submission, "ensure_staged_exporters"),
        mock.patch.object(stage_submission, "clear_s3_stage_markers"),
        mock.patch.object(stage_submission, "upload_s3_job_id"),
        mock.patch.object(stage_submission, "submit_pbs_job", return_value="1.server") as runner,
    ):
        yield exists, runner


def test_resumed_detect_still_requires_the_stored_baseline(submission, tmp_path) -> None:
    exists, runner = submission
    with pytest.raises(ArtifactTransportError, match="requires an existing"):
        stage_submission.submit_pbs_graph(_args(tmp_path, {"action": "pbs-from-s3"}))
    exists.assert_called_once()
    runner.assert_not_called()


def test_full_run_blocksci_without_analysis_reads_no_baseline(submission, tmp_path) -> None:
    exists, runner = submission
    stage_submission.submit_pbs_graph(_args(tmp_path))
    exists.assert_not_called()
    runner.assert_called_once()
