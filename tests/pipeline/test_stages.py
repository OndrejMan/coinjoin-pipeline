import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2] / "pipeline"
sys.path.insert(0, str(PROJECT_ROOT))

from coinjoin_pipeline.execution.stages import (
    StageKind,
    runs_unified_report,
    full_run_plan,
)


def test_s3_reusable_plan_inserts_the_parser_stage() -> None:
    stages = full_run_plan(mappings_pbs=True, blocksci_workflow="reusable")
    by_name = {stage.name: stage for stage in stages}

    assert by_name["coinjoin-analysis"].dependencies == ("kubernetes-emulation",)
    assert by_name["coinjoin-mappings"].dependencies == ("coinjoin-analysis",)
    assert by_name["blocksci-parse"].dependencies == ("kubernetes-emulation",)
    assert by_name["blocksci-analyze"].dependencies == ("blocksci-parse",)
    assert by_name["unified-report"].dependencies == (
        "coinjoin-analysis",
        "blocksci-analyze",
        "coinjoin-mappings",
    )


def test_s3_combined_plan_waits_for_the_emulation_upload() -> None:
    stages = full_run_plan(mappings_pbs=False, blocksci_workflow="combined")
    by_name = {stage.name: stage for stage in stages}

    assert by_name["coinjoin-analysis"].dependencies == ("kubernetes-emulation",)
    assert by_name["blocksci"].dependencies == ("kubernetes-emulation",)
    assert by_name["unified-report"].dependencies == (
        "coinjoin-analysis",
        "blocksci",
    )


def test_s3_plan_skips_stages_this_invocation_does_not_submit() -> None:
    stages = full_run_plan(
        mappings_pbs=True,
        blocksci_workflow="combined",
        analysis_pbs=False,
        blocksci_pbs=True,
    )
    by_name = {stage.name: stage for stage in stages}

    assert "coinjoin-analysis" not in by_name
    # Without a baseline job to wait for, mappings only needs the emulation
    # bundle that a previous run published under the same prefix.
    assert by_name["coinjoin-mappings"].dependencies == ("kubernetes-emulation",)
    assert by_name["unified-report"].dependencies == ("blocksci", "coinjoin-mappings")


def test_s3_resumed_blocksci_joins_existing_baseline_in_report_stage() -> None:
    stages = full_run_plan(
        mappings_pbs=False,
        blocksci_workflow="combined",
        analysis_pbs=False,
        blocksci_pbs=True,
    )

    assert [stage.name for stage in stages] == [
        "kubernetes-emulation",
        "blocksci",
        "unified-report",
    ]
    assert stages.get("unified-report").dependencies == ("blocksci",)


def test_s3_full_run_without_baseline_publishes_blocksci_without_report() -> None:
    stages = full_run_plan(
        mappings_pbs=False,
        analysis_pbs=False,
        blocksci_pbs=True,
        action="full-run",
    )

    assert [stage.name for stage in stages] == ["kubernetes-emulation", "blocksci"]


def test_s3_full_run_without_analyzers_schedules_nothing() -> None:
    stages = full_run_plan(mappings_pbs=False, analysis_pbs=False, blocksci_pbs=False)

    assert [stage.name for stage in stages] == ["kubernetes-emulation"]
    assert stages.scheduled() == ()


def test_s3_plan_stops_after_the_parser_for_a_parse_task() -> None:
    stages = full_run_plan(
        mappings_pbs=False,
        blocksci_workflow="reusable",
        analysis_pbs=False,
        blocksci_operation="parse",
    )

    assert [stage.name for stage in stages] == [
        "kubernetes-emulation",
        "blocksci-parse",
    ]


def test_scheduled_stages_exclude_the_cluster_emulation() -> None:
    stages = full_run_plan(mappings_pbs=True, blocksci_workflow="reusable")

    assert [stage.name for stage in stages.scheduled()] == [
        "coinjoin-analysis",
        "blocksci-parse",
        "blocksci-analyze",
        "coinjoin-mappings",
        "unified-report",
    ]


def test_dependents_of_a_stage_are_transitive_and_ordered() -> None:
    stages = full_run_plan(mappings_pbs=True, blocksci_workflow="reusable")

    # The parser blocks the analyzer, which in turn blocks the report.
    assert [stage.name for stage in stages.dependents_of("blocksci-parse")] == [
        "blocksci-analyze",
        "unified-report",
    ]
    assert [stage.name for stage in stages.dependents_of("coinjoin-analysis")] == [
        "coinjoin-mappings",
        "unified-report",
    ]
    # A failed baseline never invalidates the independent BlockSci branch.
    assert "blocksci-analyze" not in {stage.name for stage in stages.dependents_of("coinjoin-analysis")}


def test_dependency_ids_follow_the_declared_edges() -> None:
    stages = full_run_plan(mappings_pbs=True, blocksci_workflow="reusable")
    jobs = {
        "coinjoin-analysis": "analysis.job",
        "blocksci-parse": "parse.job",
        "blocksci-analyze": "analyze.job",
        "coinjoin-mappings": "mappings.job",
    }

    assert stages.dependency_ids("blocksci-analyze", jobs) == ("parse.job",)
    assert stages.dependency_ids("coinjoin-mappings", jobs) == ("analysis.job",)
    assert stages.dependency_ids("unified-report", jobs) == (
        "analysis.job",
        "analyze.job",
        "mappings.job",
    )
    # Stages whose upstream was not submitted carry no scheduler dependency.
    assert stages.dependency_ids("coinjoin-analysis", jobs) == ()


def test_graph_orders_dependencies_and_rejects_cycles():
    from coinjoin_pipeline.execution.stages import StageGraph, StagePlan

    first = StagePlan("first", StageKind.BASELINE, "local")
    last = StagePlan("last", StageKind.REPORT, "local", ("first",))
    assert [stage.name for stage in StageGraph((last, first))] == ["first", "last"]
    with pytest.raises(ValueError, match="cycle"):
        StageGraph((StagePlan("first", StageKind.BASELINE, "local", ("last",)), last))


@pytest.mark.parametrize(
    ("action", "analysis", "blocksci", "task", "expected"),
    [
        ("full-run", True, True, "analyze", True),
        ("full-run", False, True, "analyze", False),
        ("pbs-from-s3", False, True, "analyze", True),
        ("pbs-from-s3", True, False, "analyze", False),
        ("pbs-from-s3", False, True, "parse", False),
        ("pbs-from-s3", False, True, "script", False),
        ("pbs-from-s3", False, True, "notebook", False),
        ("pbs-from-s3", False, True, "external", False),
    ],
)
def test_unified_report_needs_detection_and_a_baseline(action, analysis, blocksci, task, expected) -> None:
    assert (
        runs_unified_report(action=action, analysis_pbs=analysis, blocksci_pbs=blocksci, blocksci_operation=task) is expected
    )


@pytest.mark.parametrize("action, expected", [
    ("full-run", ["blocksci", "unified-report"]),
    ("pbs-from-s3", ["blocksci-analyze", "unified-report"]),
])
def test_analysis_default_workflow_depends_on_the_action(action, expected):
    graph = full_run_plan(action=action, mappings_pbs=False)
    assert [job.name for job in graph.scheduled()] == ["coinjoin-analysis", *expected]


@pytest.mark.parametrize("operation", ["script", "notebook", "external"])
def test_reusable_explicitly_parses_before_the_selected_analysis(operation):
    graph = full_run_plan(
        action="pbs-from-s3", analysis_pbs=False, mappings_pbs=False,
        blocksci_workflow="reusable", blocksci_operation=operation,
    )
    parse, analysis = graph.scheduled()
    assert parse.name == "blocksci-parse"
    assert analysis.name == f"blocksci-{operation}"
    assert analysis.dependencies == (parse.name,)
