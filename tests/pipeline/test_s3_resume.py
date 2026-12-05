"""full-run resume_run: which stages a resume keeps, adopts, cancels and resubmits."""

from unittest import mock

import pytest
from config_support import configuration

from coinjoin_pipeline.execution import s3_resume, s3_submission
from coinjoin_pipeline.execution.s3_submission import ResumedGraph, S3StageRunner, s3_full_run_plan_from_args
from coinjoin_pipeline.execution.stages import s3_full_run_plan
from coinjoin_pipeline.execution.probes import PROBE_QUEUED, PROBE_RUNNING, PROBE_TERMINAL, PROBE_UNKNOWN
from coinjoin_pipeline.storage.s3 import S3Target

ANALYSIS, BLOCKSCI, REPORT = "coinjoin-analysis", "blocksci", "unified-report"
PLAN = s3_full_run_plan(
    analysis_pbs=True,
    blocksci_pbs=True,
    mappings_pbs=False,
    blocksci_workflow="combined",
    blocksci_task="detect",
)


def _args(tmp_path, overrides=None):
    values = {
        "action": "full-run",
        "resume_run": True,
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
        "stages.analysis": True,
        "stages.blocksci": True,
    }
    values.update(overrides or {})
    return configuration(values)


def test_the_graph_under_test_is_baseline_and_detection_joined_by_the_report() -> None:
    assert [stage.name for stage in PLAN.scheduled()] == [ANALYSIS, BLOCKSCI, REPORT]
    assert set(PLAN.get(REPORT).dependencies) == {ANALYSIS, BLOCKSCI}


def test_a_finished_run_resubmits_nothing() -> None:
    decision = s3_resume.decide_resume(PLAN, dict.fromkeys((ANALYSIS, BLOCKSCI, REPORT), "done"), {}, {})

    assert decision.completed == {ANALYSIS, BLOCKSCI, REPORT}
    assert (decision.adopted, decision.cancel, decision.resubmit) == ({}, {}, ())


def test_live_jobs_whose_inputs_are_finished_or_live_are_adopted() -> None:
    decision = s3_resume.decide_resume(
        PLAN,
        {ANALYSIS: "done"},
        {ANALYSIS: "1.pbs", BLOCKSCI: "2.pbs", REPORT: "3.pbs"},
        {ANALYSIS: PROBE_TERMINAL, BLOCKSCI: PROBE_RUNNING, REPORT: PROBE_QUEUED},
    )

    assert decision.completed == {ANALYSIS}
    assert decision.adopted == {BLOCKSCI: "2.pbs", REPORT: "3.pbs"}
    assert (decision.cancel, decision.resubmit) == ({}, ())


def test_a_failed_stage_is_resubmitted_and_its_waiting_dependent_replaced() -> None:
    # The queued report still depends on the failed job ID, so PBS would never release it.
    decision = s3_resume.decide_resume(
        PLAN,
        {ANALYSIS: "done", BLOCKSCI: "failed"},
        {ANALYSIS: "1.pbs", BLOCKSCI: "2.pbs", REPORT: "3.pbs"},
        {ANALYSIS: PROBE_TERMINAL, BLOCKSCI: PROBE_TERMINAL, REPORT: PROBE_QUEUED},
    )

    assert decision.completed == {ANALYSIS}
    assert decision.adopted == {}
    assert decision.cancel == {REPORT: "3.pbs"}
    assert decision.resubmit == (BLOCKSCI, REPORT)


def test_a_job_that_ended_without_a_marker_is_resubmitted_and_unrelated_stages_kept() -> None:
    decision = s3_resume.decide_resume(
        PLAN,
        {},
        {ANALYSIS: "1.pbs", BLOCKSCI: "2.pbs"},
        {ANALYSIS: PROBE_RUNNING, BLOCKSCI: PROBE_TERMINAL},
    )

    assert decision.adopted == {ANALYSIS: "1.pbs"}
    assert decision.resubmit == (BLOCKSCI, REPORT)


def test_a_run_that_died_before_submitting_resubmits_the_whole_graph() -> None:
    decision = s3_resume.decide_resume(PLAN, {}, {}, {})

    assert decision.resubmit == (ANALYSIS, BLOCKSCI, REPORT)
    assert decision.earlier == {}


def test_a_new_run_reports_no_resume(capsys) -> None:
    # Every conductor reads the records first; for a new run there are none, nothing is "resubmitted".
    s3_resume._report(s3_resume.decide_resume(PLAN, {}, {}, {}))

    assert capsys.readouterr().out == ""


def test_a_continued_run_names_the_job_each_resubmitted_stage_replaces(capsys) -> None:
    decision = s3_resume.decide_resume(
        PLAN,
        {ANALYSIS: "done"},
        {ANALYSIS: "1.pbs", BLOCKSCI: "2.pbs"},
        {ANALYSIS: PROBE_TERMINAL, BLOCKSCI: PROBE_TERMINAL},
    )
    s3_resume._report(decision)

    assert decision.earlier == {BLOCKSCI: "2.pbs"}
    assert capsys.readouterr().out.splitlines() == [
        f"[resume] {ANALYSIS}: finished, kept",
        f"[resume] {BLOCKSCI}: resubmitting in place of PBS job 2.pbs",
        f"[resume] {REPORT}: not submitted yet, submitting",
    ]


def test_the_runner_skips_kept_stages_and_counts_finished_dependencies(tmp_path) -> None:
    args = _args(tmp_path)
    plan = s3_full_run_plan_from_args(args)
    runner = S3StageRunner(args, S3Target.from_args(args), plan, [], {BLOCKSCI: "2.pbs"}, frozenset({ANALYSIS}))
    submitted = []
    with (
        mock.patch.object(S3StageRunner, "_analysis") as analysis,
        mock.patch.object(S3StageRunner, "_blocksci_work") as blocksci,
        mock.patch.object(s3_submission, "render_unified_report_s3_pbs", return_value="#PBS report"),
        mock.patch.object(s3_submission, "blocksci_export_pbs_command", return_value="report"),
        mock.patch.object(s3_submission, "resolve_unified_report_image", return_value="report:tag"),
        mock.patch.object(s3_submission, "resolve_uploader_image", return_value="uploader:tag"),
        mock.patch.object(s3_submission, "pinned_reference", side_effect=lambda image: image),
        mock.patch.object(s3_submission, "clear_s3_stage_markers"),
        mock.patch.object(s3_submission, "upload_s3_job_id") as upload,
        mock.patch.object(
            s3_submission,
            "submit_pbs_job",
            side_effect=lambda job, _dry: submitted.append((job.stage, job.dependencies)) or "3.pbs",
        ),
    ):
        runner.submit_all()

    analysis.assert_not_called()
    blocksci.assert_not_called()
    # The finished baseline is no dependency; the adopted BlockSci job is.
    assert submitted == [(REPORT, ("2.pbs",))]
    assert runner.jobs == {BLOCKSCI: "2.pbs", REPORT: "3.pbs"}
    assert (tmp_path / "run-1" / ".pbs" / "unified-report.jobid").read_text() == "3.pbs\n"
    # Only the new job's ID is copied to S3; the adopted one was copied when it was submitted.
    assert [call.args[2] for call in upload.call_args_list] == [REPORT]


@pytest.fixture
def remote(tmp_path):
    """The run's records: upload marker, stage markers, job IDs and probe states."""
    state = {
        "upload": "done",
        "markers": {ANALYSIS: "done", BLOCKSCI: "failed"},
        "probes": {"1.pbs": PROBE_TERMINAL, "2.pbs": PROBE_TERMINAL, "3.pbs": PROBE_QUEUED},
        "job": {"status": {"active": 1}},
    }
    pbs = tmp_path / "run-1" / ".pbs"
    pbs.mkdir(parents=True)
    for stage, job_id in ((ANALYSIS, "1.pbs"), (BLOCKSCI, "2.pbs"), (REPORT, "3.pbs")):
        (pbs / f"{stage}.jobid").write_text(job_id + "\n")

    def marker(_access, done_uri, _failed_uri):
        if "/.k8s/" in done_uri:
            return state["upload"]
        return state["markers"].get(done_uri.rsplit("/", 1)[1].removesuffix(".done"))

    with (
        mock.patch.object(s3_resume, "s3_access_preflight"),
        mock.patch.object(s3_resume, "require_qsub"),
        mock.patch.object(s3_resume, "marker_state", side_effect=marker),
        mock.patch.object(s3_resume, "pbs_job_probe", side_effect=lambda job_id: lambda: state["probes"][job_id]),
        mock.patch.object(s3_resume, "qdel_error", return_value=None) as qdel,
        mock.patch.object(
            s3_resume, "submit_s3_pbs_graph", return_value={BLOCKSCI: "4.pbs", REPORT: "5.pbs"}
        ) as submit,
        mock.patch.object(s3_resume, "wait_for_pbs_graph") as wait,
        mock.patch.object(s3_resume, "drive_emulation") as emulation,
        mock.patch.object(s3_resume, "s3_job_ids", return_value={}),
    ):
        yield state, {"qdel": qdel, "submit": submit, "wait": wait, "emulation": emulation}


def test_resume_replaces_the_failed_branch_and_waits_for_it(tmp_path, remote) -> None:
    _, calls = remote

    s3_resume.resume_s3_full_run(_args(tmp_path))

    calls["emulation"].assert_called_once()
    calls["qdel"].assert_called_once_with("3.pbs")
    calls["submit"].assert_called_once()
    assert calls["submit"].call_args.args[1] == ResumedGraph(frozenset({ANALYSIS}), {})
    assert calls["wait"].call_args.args[2] == {BLOCKSCI: "4.pbs", REPORT: "5.pbs"}


def test_resume_brings_the_emulation_to_its_upload_before_it_reads_the_stages(tmp_path, remote) -> None:
    """Starting, waiting and retrying are drive_emulation's; the stages follow only once it returns."""
    _, calls = remote
    order = mock.Mock()
    order.attach_mock(calls["emulation"], "emulation")
    order.attach_mock(calls["submit"], "submit")

    s3_resume.resume_s3_full_run(_args(tmp_path))

    assert [call[0] for call in order.mock_calls] == ["emulation", "submit"]


def test_resume_submits_nothing_for_a_run_whose_emulation_cannot_be_brought_to_an_upload(tmp_path, remote) -> None:
    _, calls = remote
    calls["emulation"].side_effect = RuntimeError("the emulation of run run-1 failed")

    with pytest.raises(RuntimeError, match="emulation of run run-1 failed"):
        s3_resume.resume_s3_full_run(_args(tmp_path))

    calls["submit"].assert_not_called()


def test_resume_refuses_while_pbs_cannot_confirm_a_job(tmp_path, remote) -> None:
    state, calls = remote
    state["probes"]["2.pbs"] = PROBE_UNKNOWN

    with pytest.raises(RuntimeError, match="cannot confirm the state of blocksci"):
        s3_resume.resume_s3_full_run(_args(tmp_path))

    calls["qdel"].assert_not_called()
    calls["submit"].assert_not_called()


def test_resume_does_not_resubmit_over_a_job_it_could_not_cancel(tmp_path, remote) -> None:
    _, calls = remote
    calls["qdel"].return_value = "qdel 3.pbs failed (exit 1): permission denied"

    with pytest.raises(RuntimeError, match="cannot cancel the stale unified-report job"):
        s3_resume.resume_s3_full_run(_args(tmp_path))

    calls["submit"].assert_not_called()


def test_a_dry_run_resume_cancels_and_waits_for_nothing(tmp_path, remote) -> None:
    _, calls = remote

    s3_resume.resume_s3_full_run(_args(tmp_path, {"dry_run": True}))

    calls["qdel"].assert_not_called()
    calls["wait"].assert_not_called()
    calls["submit"].assert_called_once()
