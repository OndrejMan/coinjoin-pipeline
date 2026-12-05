import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from coinjoin_pipeline.context import resolve_run_images
from coinjoin_pipeline.configuration import PipelineConfiguration
from unittest import mock

PROJECT_ROOT = Path(__file__).resolve().parents[2] / "pipeline"
sys.path.insert(0, str(PROJECT_ROOT))

from coinjoin_pipeline.execution.pbs.commands import (
    blocksci_export_pbs_command,
    blocksci_pbs_command,
    blocksci_script_pbs_command,
    coinjoin_analysis_pbs_command,
)
from coinjoin_pipeline.execution.pbs.defaults import (
    PBS_ACTIVE_STATES,
    PBS_QUEUED_STATES,
    PBS_TERMINAL_STATES,
)
from coinjoin_pipeline.execution.pbs.submission import (
    pbs_job_probe,
    persist_pbs_job_id,
    qdel_pbs_job,
    qstat_job_state,
    submit_pbs,
)
from coinjoin_pipeline.execution.pbs.validation import PBSError, require_qsub, require_storage_path
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_TERMINAL, PROBE_UNKNOWN


class PBSJobProbeTest(unittest.TestCase):
    def _probe_state(self, qstat_state):
        with mock.patch(
            "coinjoin_pipeline.execution.pbs.submission.qstat_job_state",
            return_value=qstat_state,
        ):
            return pbs_job_probe("7.server")()

    def test_terminal_states_map_to_terminal(self):
        # "X" is terminal for the watcher too; the two must not disagree.
        for state in ("C", "F", "X", "MISSING"):
            self.assertEqual(self._probe_state(state), PROBE_TERMINAL)

    def test_active_states_map_to_running(self):
        for state in ("B", "E", "M", "R", "S", "T", "U"):
            self.assertEqual(self._probe_state(state), PROBE_RUNNING)

    def test_queued_states_map_to_queued(self):
        for state in ("Q", "H", "W"):
            self.assertEqual(self._probe_state(state), PROBE_QUEUED)

    def test_every_recognized_state_has_a_probe_verdict(self):
        """No recognized qstat state may fall through to the raise."""
        for state in PBS_TERMINAL_STATES | PBS_ACTIVE_STATES:
            with self.subTest(state=state):
                self.assertIn(
                    self._probe_state(state),
                    (PROBE_TERMINAL, PROBE_RUNNING, PROBE_QUEUED),
                )

    def test_terminal_and_active_state_sets_are_disjoint(self):
        self.assertEqual(PBS_TERMINAL_STATES & PBS_ACTIVE_STATES, set())
        self.assertLessEqual(PBS_QUEUED_STATES, PBS_ACTIVE_STATES)

    def test_inconclusive_qstat_maps_to_unknown(self):
        self.assertEqual(self._probe_state(None), PROBE_UNKNOWN)

    def test_unexpected_state_raises(self):
        with self.assertRaises(PBSError):
            self._probe_state("Z")

    def test_qstat_falls_back_when_job_history_is_disabled(self):
        history_disabled = subprocess.CompletedProcess(
            ["qstat", "-x", "-f", "7.server"],
            1,
            stdout="",
            stderr="qstat: PBS is not configured to maintain job history",
        )
        missing = subprocess.CompletedProcess(
            ["qstat", "-f", "7.server"],
            153,
            stdout="",
            stderr="qstat: Unknown Job Id 7.server",
        )
        with (
            mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.shutil.which",
                return_value="/usr/bin/qstat",
            ),
            mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.subprocess.run",
                side_effect=[history_disabled, missing],
            ) as run,
        ):
            self.assertEqual(qstat_job_state("7.server"), "MISSING")
        self.assertEqual(run.call_args_list[1].args[0], ["qstat", "-f", "7.server"])


class PBSStateSetParityTest(unittest.TestCase):
    """Every client of the scheduler must classify PBS job states by one function."""

    def test_clients_classify_states_by_job_phase(self):
        from coinjoin_pipeline import run_records, watch
        from coinjoin_pipeline.execution.pbs import status, submission

        for client in (watch, run_records, submission):
            with self.subTest(client=client.__name__):
                self.assertIs(client.job_phase, status.job_phase)

    def test_status_keeps_an_undocumented_state_in_the_queue(self):
        from coinjoin_pipeline.run_records import FINISHED, QUEUED, RUNNING, job_state

        states = {"1": "R", "2": "Q", "3": "F", "5": "Z"}
        self.assertEqual(
            [job_state(f"{number}.server", states) for number in range(1, 6)],
            [RUNNING, QUEUED, FINISHED, FINISHED, QUEUED],
        )


class PBSQdelTest(unittest.TestCase):
    def test_qdel_reports_success(self):
        with (
            mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.shutil.which",
                return_value="/usr/bin/qdel",
            ),
            mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run,
        ):
            run.return_value = mock.Mock(returncode=0, stdout="", stderr="")
            self.assertTrue(qdel_pbs_job("7.server"))

    def test_qdel_reports_failure_when_unavailable(self):
        """Rollback must not claim success when qdel is not installed."""
        with mock.patch("coinjoin_pipeline.execution.pbs.validation.shutil.which", return_value=None):
            self.assertFalse(qdel_pbs_job("7.server"))

    def test_qdel_reports_failure_when_scheduler_rejects(self):
        with (
            mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.shutil.which",
                return_value="/usr/bin/qdel",
            ),
            mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run,
        ):
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="qdel: Permission denied")
            self.assertFalse(qdel_pbs_job("7.server"))

    def test_qdel_treats_already_finished_job_as_cancelled(self):
        with (
            mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.shutil.which",
                return_value="/usr/bin/qdel",
            ),
            mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run,
        ):
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="qdel: Unknown Job Id 7.server")
            self.assertTrue(qdel_pbs_job("7.server"))


class PBSJobIdPersistenceTest(unittest.TestCase):
    def test_persist_writes_job_id_atomically(self):
        with tempfile.TemporaryDirectory() as raw:
            run_dir = Path(raw)
            persist_pbs_job_id(run_dir, "blocksci", "7.server")
            jobid_path = run_dir / ".pbs" / "blocksci.jobid"
            self.assertEqual(jobid_path.read_text(encoding="utf-8"), "7.server\n")
            # No temp file may survive a successful write.
            self.assertEqual(
                sorted(p.name for p in (run_dir / ".pbs").iterdir()),
                ["blocksci.jobid"],
            )

    def test_persist_leaves_no_partial_file_when_write_fails(self):
        """An interrupted write must not leave an empty .jobid file.

        ensure_no_active_s3_pbs_submission() skips empty files, so a truncated
        record would let a duplicate graph be submitted for a live run.
        """
        with tempfile.TemporaryDirectory() as raw:
            run_dir = Path(raw)
            persist_pbs_job_id(run_dir, "blocksci", "7.server")
            with mock.patch(
                "coinjoin_pipeline.execution.pbs.submission.os.replace",
                side_effect=OSError("boom"),
            ):
                with self.assertRaises(OSError):
                    persist_pbs_job_id(run_dir, "blocksci", "8.server")
            marker_dir = run_dir / ".pbs"
            # Previous good value intact, no stray temp file left behind.
            self.assertEqual(
                (marker_dir / "blocksci.jobid").read_text(encoding="utf-8"),
                "7.server\n",
            )
            self.assertEqual(sorted(p.name for p in marker_dir.iterdir()), ["blocksci.jobid"])


class PBSStdinSubmissionTest(unittest.TestCase):
    def test_submit_pbs_stdin_pipes_script_and_dependency(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=0, stdout="9.server\n", stderr="")
            job_id = submit_pbs("#PBS -N stage\ntrue\n", ("8.server",))
        self.assertEqual(job_id, "9.server")
        self.assertEqual(run.call_args.args[0], ["qsub", "-W", "depend=afterok:8.server"])
        self.assertEqual(run.call_args.kwargs["input"], "#PBS -N stage\ntrue\n")

    def test_a_hung_qsub_fails_instead_of_blocking_the_frontend(self):
        hung = subprocess.TimeoutExpired(["qsub"], 120)
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run", side_effect=hung) as run:
            with self.assertRaisesRegex(PBSError, "did not answer within 120 s.*check qstat"):
                submit_pbs("#PBS -N stage\ntrue\n")
        self.assertEqual(run.call_args.kwargs["timeout"], 120)

    def test_submit_pbs_stdin_supports_multiple_dependencies(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=0, stdout="10.server\n", stderr="")
            job_id = submit_pbs(
                "#PBS -N report\ntrue\n",
                ("8.server", "9.server"),
            )
        self.assertEqual(job_id, "10.server")
        self.assertEqual(
            run.call_args.args[0],
            ["qsub", "-W", "depend=afterok:8.server:9.server"],
        )

    def test_submit_pbs_stdin_raises_on_qsub_failure(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=1, stdout="", stderr="bad queue")
            with self.assertRaises(PBSError):
                submit_pbs("#PBS -N stage\ntrue\n")

    def test_submit_pbs_stdin_rejects_empty_job_id_on_zero_exit(self):
        """A zero exit with no job ID may still have queued a job.

        Returning "" makes record_job() skip persistence, so the job would be
        untracked: no .jobid file, no dependency target, and rollback could not
        cancel it. Fail loudly instead.
        """
        for stdout in ("", "   \n"):
            with self.subTest(stdout=stdout):
                with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
                    run.return_value = mock.Mock(returncode=0, stdout=stdout, stderr="")
                    with self.assertRaisesRegex(PBSError, "invalid job ID"):
                        submit_pbs("#PBS -N stage\ntrue\n")

    def test_submit_pbs_stdin_rejects_multiline_job_id(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(
                returncode=0,
                stdout="warning: queue is full\n11.server\n",
                stderr="",
            )
            with self.assertRaisesRegex(PBSError, "invalid job ID"):
                submit_pbs("#PBS -N stage\ntrue\n")

    def test_submit_pbs_stdin_rejects_unsafe_job_id(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=0, stdout="11.server; rm -rf /\n", stderr="")
            with self.assertRaises(PBSError):
                submit_pbs("#PBS -N stage\ntrue\n")

    def test_submit_pbs_stdin_accepts_metacentrum_job_id(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(
                returncode=0,
                stdout="12345678.meta-pbs.metacentrum.cz\n",
                stderr="",
            )
            self.assertEqual(
                submit_pbs("#PBS -N stage\ntrue\n"),
                "12345678.meta-pbs.metacentrum.cz",
            )

    def test_submit_pbs_rejects_empty_job_id_on_zero_exit(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run:
            run.return_value = mock.Mock(returncode=0, stdout="\n", stderr="")
            with self.assertRaisesRegex(PBSError, "invalid job ID"):
                submit_pbs(Path("/storage/run-a/job.pbs"))


class PBSTemplateTest(unittest.TestCase):



    def test_blocksci_pbs_command_contains_parser_and_report(self):
        run_dir = Path("/storage/run-a")
        command = blocksci_pbs_command(
            run_dir.name,
            resolve_run_images(
                PipelineConfiguration.from_paths(
                    {
                        "coinjoin_type": "joinmarket",
                        "min_input_count": 1,
                        "joinmarket.detector": "definite",
                        "joinmarket.min_base_fee": 5000,
                        "joinmarket.percentage_fee": 4e-05,
                        "joinmarket.max_depth": 200000,
                    }
                )
            )[0],
        )
        self.assertIn("worker.py run", command)
        self.assertIn("--report" if "worker.py run" in command else "worker.py report", command)
        self.assertIn(
            "PYTHONPATH=/blocksci/.venv/lib/python3.8/site-packages:/mnt/blocksci/blockscipy /usr/bin/python3",
            command,
        )
        self.assertIn("--run-dir /runs/emulation/logs/run-a", command)
        self.assertIn("--coinjoin-type joinmarket", command)

    def test_blocksci_pbs_command_runs_custom_script_before_report(self):
        command = blocksci_pbs_command(
            "run-a",
            resolve_run_images(
                PipelineConfiguration.from_paths(
                    {
                        "coinjoin_type": "joinmarket",
                        "min_input_count": 1,
                        "joinmarket.detector": "definite",
                        "joinmarket.min_base_fee": 5000,
                        "joinmarket.percentage_fee": 4e-05,
                        "joinmarket.max_depth": 200000,
                    }
                )
            )[0],
            blocksci_script="/runs/emulation/logs/run-a/.pipeline/blocksci-script.py",
        )

        self.assertIn("--script /runs/emulation/logs/run-a/.pipeline/blocksci-script.py", command)
        self.assertIn("--report", command)

    def test_blocksci_pbs_command_can_defer_report(self):
        command = blocksci_pbs_command(
            "run-a",
            resolve_run_images(
                PipelineConfiguration.from_paths(
                    {
                        "coinjoin_type": "joinmarket",
                        "min_input_count": 1,
                        "joinmarket.detector": "definite",
                        "joinmarket.min_base_fee": 5000,
                        "joinmarket.percentage_fee": 4e-05,
                        "joinmarket.max_depth": 200000,
                    }
                )
            )[0],
            include_report=False,
        )

        self.assertIn("worker.py run", command)
        self.assertNotIn("--report", command)

    def test_blocksci_pbs_command_can_persist_analysis_for_lightweight_report(self):
        command = blocksci_pbs_command(
            "run-a",
            resolve_run_images(
                PipelineConfiguration.from_paths(
                    {
                        "coinjoin_type": "wasabi2",
                        "min_input_count": None,
                        "joinmarket.detector": "definite",
                        "joinmarket.min_base_fee": 5000,
                        "joinmarket.percentage_fee": 4e-05,
                        "joinmarket.max_depth": 200000,
                    }
                )
            )[0],
            include_report=False,
        )

        self.assertIn("worker.py run", command)
        self.assertIn(
            "/usr/bin/python3 /mnt/exporters/worker.py run",
            command,
        )
        self.assertIn("--min-input-count default", command)
        self.assertNotIn("--report", command)

    def test_blocksci_pbs_command_names_the_run_images(self):
        # --cleanenv drops the image variables, so provenance must travel as options.
        command = blocksci_pbs_command(
            "run-a",
            resolve_run_images(
                PipelineConfiguration.from_paths(
                    {
                        "pbs.blocksci_image": "ghcr.io/x/blocksci@sha256:" + "b" * 64,
                        "images.emulator": "ghcr.io/x/emulator:v1",
                        "images.uploader": "ghcr.io/x/uploader:v1",
                    }
                )
            )[0],
            include_report=False,
        )

        self.assertIn("--blocksci-image docker://ghcr.io/x/blocksci@sha256:" + "b" * 64, command)
        self.assertIn("--coinjoin-analysis-image docker://ghcr.io/ondrejman/coinjoin-analysis:", command)
        self.assertIn("--coinjoin-emulator-image ghcr.io/x/emulator:v1", command)
        self.assertIn("--uploader-image ghcr.io/x/uploader:v1", command)

    def test_blocksci_export_pbs_command_is_report_only(self):
        command = blocksci_export_pbs_command(
            "run-a",
            PipelineConfiguration.from_paths(
                {
                    "coinjoin_type": "joinmarket",
                    "min_input_count": 1,
                    "joinmarket.detector": "definite",
                    "joinmarket.min_base_fee": 5000,
                    "joinmarket.percentage_fee": 4e-05,
                    "joinmarket.max_depth": 200000,
                }
            ),
        )

        self.assertIn("--report" if "worker.py run" in command else "worker.py report", command)
        self.assertIn("--run-dir /runs/emulation/logs/run-a", command)
        self.assertNotIn("blocksci_parser", command)

    def test_blocksci_script_command_exports_typed_detector_settings(self):
        command = blocksci_script_pbs_command(
            "mainnet-850000",
            PipelineConfiguration.from_paths(
                {
                    "coinjoin_type": "joinmarket",
                    "min_input_count": None,
                    "joinmarket.detector": "possible",
                    "joinmarket.min_base_fee": 4000,
                    "joinmarket.percentage_fee": 5e-05,
                    "joinmarket.max_depth": 150000,
                }
            ),
        )

        self.assertIn("BLOCKSCI_CONFIG=", command)
        self.assertIn("BLOCKSCI_OUTPUT_DIR=", command)
        self.assertIn("COINJOIN_TYPE=joinmarket", command)
        self.assertIn("JOINMARKET_DETECTOR=possible", command)
        self.assertIn("JOINMARKET_MIN_BASE_FEE=4000", command)
        self.assertIn("JOINMARKET_PERCENTAGE_FEE=5e-05", command)
        self.assertIn("JOINMARKET_MAX_DEPTH=150000", command)
        self.assertNotIn("MIN_INPUT_COUNT=", command)
        self.assertTrue(command.endswith("/usr/bin/python3 /mnt/user-analysis.py"))

    def test_blocksci_script_command_exports_the_pin_and_scan_range(self):
        command = blocksci_script_pbs_command(
            "mainnet-scan",
            PipelineConfiguration.from_paths(
                {
                    "coinjoin_type": "wasabi2",
                    "min_input_count": 15,
                    "blocksci.pin_height": 850000,
                    "blocksci.scan_start_height": 741213,
                    "blocksci.scan_end_height": 850001,
                }
            ),
        )

        # The scan opens Blockchain(config, 850001): heights 0..850000.
        self.assertIn("BLOCKSCI_MAX_BLOCK=850001", command)
        self.assertIn("SCAN_START_HEIGHT=741213", command)
        self.assertIn("SCAN_END_HEIGHT=850001", command)
        self.assertIn("MIN_INPUT_COUNT=15", command)

    def test_blocksci_script_command_leaves_the_whole_index_by_default(self):
        command = blocksci_script_pbs_command("mainnet-scan", PipelineConfiguration.from_paths({}))

        for name in ("BLOCKSCI_MAX_BLOCK", "SCAN_START_HEIGHT", "SCAN_END_HEIGHT"):
            self.assertNotIn(f"{name}=", command)

    def test_coinjoin_analysis_pbs_command_supports_analyze_only(self):
        command = coinjoin_analysis_pbs_command("analyze_only")

        self.assertIn("--action analyze_only", command)


class PBSValidationTest(unittest.TestCase):



    def test_require_qsub_raises_when_missing(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.validation.shutil.which", return_value=None):
            with self.assertRaises(PBSError):
                require_qsub()

    def test_require_qsub_passes_when_available(self):
        with mock.patch(
            "coinjoin_pipeline.execution.pbs.validation.shutil.which",
            return_value="/usr/bin/qsub",
        ):
            require_qsub()

    def test_require_storage_path_rejects_non_storage_path(self):
        with self.assertRaises(PBSError):
            require_storage_path(Path("/tmp/run-a"))

    def test_require_storage_path_accepts_storage_path(self):
        require_storage_path(Path("/storage/brno2/home/user/run-a"))

    def test_require_storage_path_accepts_automounted_storage(self):
        # skirit resolves /storage/brno2/home/<login> to /auto/brno2/brno2/<login>.
        require_storage_path(Path("/auto/brno2/brno2/user/run-a"))


class PBSSubmissionTest(unittest.TestCase):
    def test_submit_pbs_supports_afterok_dependency(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run_mock:
            run_mock.return_value = subprocess.CompletedProcess([], 0, stdout="block-job.meta\n", stderr="")
            job_id = submit_pbs(Path("/tmp/blocksci.pbs"), ("analysis-job.meta",))
        self.assertEqual(job_id, "block-job.meta")
        self.assertEqual(
            run_mock.call_args.args[0],
            [
                "qsub",
                "-W",
                "depend=afterok:analysis-job.meta",
                "/tmp/blocksci.pbs",
            ],
        )

    def test_submit_pbs_supports_multiple_afterok_dependencies(self):
        with mock.patch("coinjoin_pipeline.execution.pbs.submission.subprocess.run") as run_mock:
            run_mock.return_value = subprocess.CompletedProcess([], 0, stdout="report-job.meta\n", stderr="")
            job_id = submit_pbs(
                Path("/tmp/report.pbs"),
                ("analysis-job.meta", "blocksci-job.meta"),
            )
        self.assertEqual(job_id, "report-job.meta")
        self.assertEqual(
            run_mock.call_args.args[0],
            [
                "qsub",
                "-W",
                "depend=afterok:analysis-job.meta:blocksci-job.meta",
                "/tmp/report.pbs",
            ],
        )












if __name__ == "__main__":
    unittest.main()
