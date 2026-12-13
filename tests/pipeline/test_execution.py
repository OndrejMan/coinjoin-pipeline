"""The execution layer: command locks and the S3 full-run orchestration."""

import itertools
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pytest
from config_support import configuration as Namespace

PROJECT_ROOT = Path(__file__).resolve().parents[2] / "pipeline"
sys.path.insert(0, str(PROJECT_ROOT))


from coinjoin_pipeline.execution.locks import (
    acquire_lock,
    command_lock_path,
    ensure_no_active_pbs_submission,
)
# What the conductor job runs for a new run as for a continued one.
from coinjoin_pipeline.execution.resume import resume_full_run as run_full_run_s3
from coinjoin_pipeline.storage.s3 import ArtifactTransportError


def _full_run_s3_args(overrides=None) -> Namespace:
    values = {
        "artifacts.uri": "s3://bucket/runs",
        "run_id": "run-1",
        # The conductor reads the run's job records here; a new run has none.
        "runs_root": tempfile.mkdtemp(prefix="coinjoin-conductor-"),
        "artifacts.endpoint_url": "https://s3.cl4.du.cesnet.cz",
        "artifacts.credentials_file": "/storage/user/.aws/credentials",
        "artifacts.profile": "coinjoin",
        "artifacts.secret_name": "coinjoin-s3",
        "kubernetes.kubeconfig": None,
        "kubernetes.namespace": "coinjoin-ns",
        "dry_run": False,
        "emulation_timeout": 3600,
        "stages.analysis": True,
        "stages.blocksci": True,
        "stages.mappings": False,
        "pbs.walltime": None,
    }
    values.update(overrides or {})
    return Namespace(values)


def test_pbs_from_s3_uses_a_run_specific_submission_lock(tmp_path: Path) -> None:
    args = Namespace({"action": "pbs-from-s3", "run_id": "run-1"})

    assert command_lock_path(args.experiment, tmp_path) == (tmp_path / "run-1" / ".pbs-submit.lock")


@pytest.mark.parametrize("action", ["full-run", "emulate"])
def test_s3_runs_lock_only_their_own_run(tmp_path: Path, action: str) -> None:
    def s3_args(run_id: str) -> Namespace:
        return Namespace({"action": action, "run_id": run_id})

    assert command_lock_path(s3_args("run-1").experiment, tmp_path) == tmp_path / "run-1" / ".pipeline.lock"
    with acquire_lock(command_lock_path(s3_args("run-1").experiment, tmp_path)):
        with acquire_lock(command_lock_path(s3_args("run-2").experiment, tmp_path)):
            assert (tmp_path / "run-2/.pipeline.lock").is_file()


def test_pbs_from_s3_refuses_a_recorded_active_graph(tmp_path: Path) -> None:
    marker_dir = tmp_path / ".pbs"
    marker_dir.mkdir()
    (marker_dir / "blocksci.jobid").write_text("blocksci.server\n", encoding="utf-8")

    with (
        mock.patch(
            "coinjoin_pipeline.execution.locks.pbs_job_probe",
            return_value=lambda: "running",
        ),
        pytest.raises(RuntimeError, match="still active"),
    ):
        ensure_no_active_pbs_submission(tmp_path)


class FullRunS3OrchestrationTest(unittest.TestCase):
    def _patches(self):
        workflow = "coinjoin_pipeline.execution.emulation_drive"
        resume = "coinjoin_pipeline.execution.resume"
        markers = "coinjoin_pipeline.execution.markers"
        wait_for_marker = mock.MagicMock()
        targets = {
            "require_qsub": f"{resume}.require_qsub",
            "s3_access_preflight": f"{resume}.s3_access_preflight",
            "run_kubernetes_s3_emulation": f"{workflow}.run_kubernetes_emulation",
            "run_pbs_from_s3": f"{resume}.submit_pbs_graph",
            "kubernetes_job_probe": f"{workflow}.kubernetes_job_probe",
            "collect_emulation_diagnostics": f"{workflow}.collect_emulation_diagnostics",
            "delete_emulation_job": f"{workflow}.delete_emulation_job",
            "pbs_job_probe": f"{markers}.pbs_job_probe",
            "qdel_pbs_job": f"{markers}.qdel_pbs_job",
        }
        patches = {name: mock.patch(target) for name, target in targets.items()}
        # These tests model the conductor with no live cluster, including its pre-submit check.
        patches["quota"] = mock.patch("coinjoin_pipeline.execution.quota_admission._Namespace.items", return_value=[])
        # The records of a new run: nothing uploaded, no attempt applied, no job, and a Job only once one is.
        patches["marker_state"] = mock.patch(f"{workflow}.marker_state", return_value=None)
        patches["stage_marker_state"] = mock.patch(f"{resume}.stage_marker", return_value=None)
        patches["s3_job_ids"] = mock.patch(f"{resume}.s3_job_ids", return_value={})
        patches["submitted_emulation_attempt"] = mock.patch(f"{workflow}.submitted_emulation_attempt", return_value=0)
        patches["record_emulation_attempt"] = mock.patch(f"{workflow}.record_emulation_attempt")
        patches["staged_exporters_state"] = mock.patch(
            f"{workflow}.staged_exporters_state", return_value=("complete", [])
        )
        patches["emulation_job"] = mock.patch(
            f"{workflow}.emulation_job",
            side_effect=itertools.chain([None], itertools.repeat({"status": {"active": 1}})),
        )
        # Emulation and PBS stage waits share one marker transport.
        patches["wait_for_s3_marker"] = mock.patch(f"{workflow}.wait_for_s3_marker", wait_for_marker)
        patches["wait_for_s3_marker_in_markers"] = mock.patch(f"{markers}.wait_for_s3_marker", wait_for_marker)
        return patches

    def test_full_run_s3_waits_between_stages_in_order(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }
        calls: list[str] = []
        mocks["run_kubernetes_s3_emulation"].side_effect = lambda *a, **k: calls.append("emulate")
        mocks["run_pbs_from_s3"].side_effect = lambda *a, **k: (
            calls.append("submit-pbs"),
            {"coinjoin-analysis": "analysis.job", "blocksci": "blocksci.job", "unified-report": "report.job"},
        )[1]
        mocks["wait_for_s3_marker"].side_effect = lambda stage, *a, **k: calls.append(f"wait:{stage}")

        run_full_run_s3(_full_run_s3_args())

        self.assertEqual(
            calls,
            [
                "emulate",
                "wait:kubernetes-emulation",
                "submit-pbs",
                "wait:coinjoin-analysis",
                "wait:blocksci",
                "wait:unified-report",
            ],
        )
        mocks["qdel_pbs_job"].assert_not_called()

    def test_full_run_s3_emulation_only_never_touches_pbs(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        calls: list[str] = []
        mocks["wait_for_s3_marker"].side_effect = lambda stage, *a, **k: calls.append(f"wait:{stage}")

        run_full_run_s3(_full_run_s3_args({"stages.analysis": False, "stages.blocksci": False}))

        self.assertEqual(calls, ["wait:kubernetes-emulation"])
        mocks["require_qsub"].assert_not_called()
        mocks["run_pbs_from_s3"].assert_not_called()

    def test_full_run_s3_blocksci_only_skips_the_unified_report(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {"blocksci": "blocksci.job"}
        calls: list[str] = []
        mocks["wait_for_s3_marker"].side_effect = lambda stage, *a, **k: calls.append(f"wait:{stage}")

        run_full_run_s3(_full_run_s3_args({"stages.analysis": False}))

        self.assertEqual(calls, ["wait:kubernetes-emulation", "wait:blocksci"])

    def test_full_run_s3_analysis_only_waits_for_the_baseline(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {"coinjoin-analysis": "analysis.job"}
        calls: list[str] = []
        mocks["wait_for_s3_marker"].side_effect = lambda stage, *a, **k: calls.append(f"wait:{stage}")

        run_full_run_s3(_full_run_s3_args({"stages.blocksci": False}))

        self.assertEqual(calls, ["wait:kubernetes-emulation", "wait:coinjoin-analysis"])

    def test_full_run_s3_emulation_failure_skips_pbs_and_collects_diagnostics(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["wait_for_s3_marker"].side_effect = ArtifactTransportError("emulation failed")
        mocks["collect_emulation_diagnostics"].return_value = "diagnostics"

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args())

        mocks["run_pbs_from_s3"].assert_not_called()
        mocks["collect_emulation_diagnostics"].assert_called_once()
        mocks["delete_emulation_job"].assert_called_once()

    def test_full_run_s3_waits_for_mappings_before_report(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "coinjoin-mappings": "mappings.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }
        calls: list[str] = []
        mocks["wait_for_s3_marker"].side_effect = lambda stage, *a, **k: calls.append(stage)

        run_full_run_s3(_full_run_s3_args({"stages.mappings": True}))

        self.assertEqual(
            calls,
            [
                "kubernetes-emulation",
                "coinjoin-analysis",
                "blocksci",
                "coinjoin-mappings",
                "unified-report",
            ],
        )

    def test_full_run_s3_analysis_failure_cancels_dependent_report_job(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }

        def wait(stage, *arguments, **keywords):
            if stage == "coinjoin-analysis":
                raise ArtifactTransportError("analysis failed")

        mocks["wait_for_s3_marker"].side_effect = wait

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args())

        mocks["qdel_pbs_job"].assert_called_once_with("report.job")

    def test_full_run_s3_analysis_failure_cancels_mappings_and_report(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "coinjoin-mappings": "mappings.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }

        def wait(stage, *arguments, **keywords):
            if stage == "coinjoin-analysis":
                raise ArtifactTransportError("analysis failed")

        mocks["wait_for_s3_marker"].side_effect = wait

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args({"stages.mappings": True}))

        self.assertEqual(
            mocks["qdel_pbs_job"].call_args_list,
            [mock.call("mappings.job"), mock.call("report.job")],
        )

    def test_full_run_s3_blocksci_failure_cancels_dependent_report_job(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }

        def wait(stage, *arguments, **keywords):
            if stage == "blocksci":
                raise ArtifactTransportError("blocksci failed")

        mocks["wait_for_s3_marker"].side_effect = wait

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args())

        mocks["qdel_pbs_job"].assert_called_once_with("report.job")

    def test_full_run_s3_parse_failure_cancels_the_whole_blocksci_branch(self):
        # A reusable workflow inserts blocksci-parse before the analyzer, so a
        # failed cache invalidates both the analyzer and the report that joins
        # it, while the independent baseline keeps running.
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "blocksci-parse": "parse.job",
            "blocksci-analyze": "analyze.job",
            "unified-report": "report.job",
        }

        def wait(stage, *arguments, **keywords):
            if stage == "blocksci-parse":
                raise ArtifactTransportError("parse failed")

        mocks["wait_for_s3_marker"].side_effect = wait

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args({"blocksci.workflow": "reusable"}))

        self.assertEqual(
            mocks["qdel_pbs_job"].call_args_list,
            [mock.call("analyze.job"), mock.call("report.job")],
        )

    def test_full_run_s3_mappings_failure_cancels_dependent_report_job(self):
        patches = self._patches()
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        self.addCleanup(mock.patch.stopall)
        mocks["run_pbs_from_s3"].return_value = {
            "coinjoin-analysis": "analysis.job",
            "coinjoin-mappings": "mappings.job",
            "blocksci": "blocksci.job",
            "unified-report": "report.job",
        }

        def wait(stage, *arguments, **keywords):
            if stage == "coinjoin-mappings":
                raise ArtifactTransportError("mappings failed")

        mocks["wait_for_s3_marker"].side_effect = wait

        with self.assertRaises(ArtifactTransportError):
            run_full_run_s3(_full_run_s3_args({"stages.mappings": True}))

        mocks["qdel_pbs_job"].assert_called_once_with("report.job")



