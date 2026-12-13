import sys
from pathlib import Path

import pytest
from config_support import configuration

PROJECT_ROOT = Path(__file__).resolve().parents[2] / "pipeline"
sys.path.insert(0, str(PROJECT_ROOT))

from coinjoin_pipeline.configuration import BlockSciConfiguration, Experiment, StageConfiguration
from coinjoin_pipeline.execution.plan import full_run_plan_from_args, full_run_stages
from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    BLOCKSCI_PARSE_DIR,
    DUMPLINGS_FILE,
    MAPPINGS_FILE,
    REPORT_FILE,
)
from coinjoin_pipeline.execution.stages import (
    StageKind,
    default_blocksci_workflow,
    ExecutionPlan,
)


def test_s3_reusable_plan_inserts_the_parser_stage() -> None:
    stages = ExecutionPlan(
        full_run_stages(
            Experiment(
                action="pbs-from-s3",
                stages=StageConfiguration(analysis=True, blocksci=True, mappings=True),
                blocksci=BlockSciConfiguration(workflow="reusable"),
            )
        )
    )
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
    stages = ExecutionPlan(
        full_run_stages(Experiment(action="pbs-from-s3", stages=StageConfiguration(analysis=True, blocksci=True)))
    )
    by_name = {stage.name: stage for stage in stages}

    assert by_name["coinjoin-analysis"].dependencies == ("kubernetes-emulation",)
    assert by_name["blocksci"].dependencies == ("kubernetes-emulation",)
    assert by_name["unified-report"].dependencies == (
        "coinjoin-analysis",
        "blocksci",
    )


def test_s3_plan_skips_stages_this_invocation_does_not_submit() -> None:
    stages = ExecutionPlan(
        full_run_stages(Experiment(action="pbs-from-s3", stages=StageConfiguration(blocksci=True, mappings=True)))
    )
    by_name = {stage.name: stage for stage in stages}

    assert "coinjoin-analysis" not in by_name
    # Without a baseline job to wait for, mappings only needs the emulation
    # bundle that a previous run published under the same prefix.
    assert by_name["coinjoin-mappings"].dependencies == ("kubernetes-emulation",)
    assert by_name["unified-report"].dependencies == ("blocksci", "coinjoin-mappings")


def test_s3_resumed_blocksci_joins_existing_baseline_in_report_stage() -> None:
    stages = ExecutionPlan(full_run_stages(Experiment(action="pbs-from-s3", stages=StageConfiguration(blocksci=True))))

    assert [stage.name for stage in stages] == [
        "kubernetes-emulation",
        "blocksci",
        "unified-report",
    ]
    assert stages.get("unified-report").dependencies == ("blocksci",)


def test_s3_full_run_without_baseline_publishes_blocksci_without_report() -> None:
    stages = ExecutionPlan(full_run_stages(Experiment(stages=StageConfiguration(blocksci=True))))

    assert [stage.name for stage in stages] == ["kubernetes-emulation", "blocksci"]


def test_s3_full_run_without_analyzers_schedules_nothing() -> None:
    stages = ExecutionPlan(full_run_stages(Experiment(action="pbs-from-s3", stages=StageConfiguration())))

    assert [stage.name for stage in stages] == ["kubernetes-emulation"]
    assert stages.scheduled() == ()


def test_s3_plan_stops_after_the_parser_for_a_parse_task() -> None:
    stages = ExecutionPlan(
        full_run_stages(
            Experiment(
                action="pbs-from-s3",
                stages=StageConfiguration(blocksci=True),
                blocksci=BlockSciConfiguration(workflow="reusable", task="parse"),
            )
        )
    )

    assert [stage.name for stage in stages] == [
        "kubernetes-emulation",
        "blocksci-parse",
    ]


def test_scheduled_stages_exclude_the_cluster_emulation() -> None:
    stages = ExecutionPlan(
        full_run_stages(
            Experiment(
                action="pbs-from-s3",
                stages=StageConfiguration(analysis=True, blocksci=True, mappings=True),
                blocksci=BlockSciConfiguration(workflow="reusable"),
            )
        )
    )

    assert [stage.name for stage in stages.scheduled()] == [
        "coinjoin-analysis",
        "blocksci-parse",
        "blocksci-analyze",
        "coinjoin-mappings",
        "unified-report",
    ]


def test_dependents_of_a_stage_are_transitive_and_ordered() -> None:
    stages = ExecutionPlan(
        full_run_stages(
            Experiment(
                action="pbs-from-s3",
                stages=StageConfiguration(analysis=True, blocksci=True, mappings=True),
                blocksci=BlockSciConfiguration(workflow="reusable"),
            )
        )
    )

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


def test_execution_plan_resolves_only_pbs_edges_and_their_artifacts_and_budgets() -> None:
    config = configuration(
        {
            "stages.analysis": True,
            "stages.blocksci": True,
            "blocksci.workflow": "reusable",
            "stages.mappings": True,
            "stages.dumplings": True,
            "pbs.ncpus": 3,
            "pbs.blocksci.ncpus": 5,
        }
    )
    plan = full_run_plan_from_args(config.experiment)
    baseline, parser, analysis, mappings, dumplings, report = plan.pending()
    assert plan.get(baseline.name).dependencies == ("kubernetes-emulation",)
    assert baseline.dependencies == parser.dependencies == dumplings.dependencies == ()
    assert analysis.dependencies == (parser.name,)
    assert mappings.dependencies == (baseline.name,)
    assert report.dependencies == (baseline.name, analysis.name, mappings.name, dumplings.name)
    assert [job.resources.ncpus for job in plan.pending()] == [3, 5, 5, 3, 3, 3]
    assert parser.artifacts.outputs == (BLOCKSCI_PARSE_DIR,)
    assert BLOCKSCI_PARSE_DIR in analysis.artifacts.inputs
    results = {BASELINE_FILE, ANALYSIS_ARTIFACT_FILE, MAPPINGS_FILE, DUMPLINGS_FILE}
    assert results <= set(report.artifacts.inputs)
    assert report.artifacts.outputs == (REPORT_FILE,)
    assert plan.stored_inputs().isdisjoint(results | {BLOCKSCI_PARSE_DIR})

    pending = plan.pending({baseline.name, parser.name}, {analysis.name})
    assert [job.name for job in pending] == [mappings.name, dumplings.name, report.name]
    assert pending[0].dependencies == ()
    assert pending[-1].dependencies == (analysis.name, mappings.name, dumplings.name)
    assert baseline.name in report.dependencies


def test_graph_orders_dependencies_and_rejects_cycles():
    from coinjoin_pipeline.execution.stages import StagePlan

    first = StagePlan("first", StageKind.BASELINE, "pbs")
    last = StagePlan("last", StageKind.REPORT, "pbs", ("first",))
    logical = ExecutionPlan((last, first))
    assert [stage.name for stage in logical] == ["first", "last"]
    with pytest.raises(ValueError, match="first has no resolved PBS budget"):
        logical.pending()
    with pytest.raises(ValueError, match="unique"):
        ExecutionPlan((first, first))
    with pytest.raises(ValueError, match="absent"):
        ExecutionPlan((last,))
    with pytest.raises(ValueError, match="cycle"):
        ExecutionPlan((StagePlan("first", StageKind.BASELINE, "pbs", ("last",)), last))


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
    assert StageConfiguration(analysis=analysis, blocksci=blocksci).runs_unified_report(action, task) is expected


@pytest.mark.parametrize(
    "action, expected",
    [
        ("full-run", ["blocksci", "unified-report"]),
        ("pbs-from-s3", ["blocksci-analyze", "unified-report"]),
    ],
)
def test_analysis_default_workflow_depends_on_the_action(action, expected):
    experiment = Experiment(
        action=action,
        stages=StageConfiguration(analysis=True, blocksci=True),
        blocksci=BlockSciConfiguration(workflow=default_blocksci_workflow(action, "analyze")),
    )
    graph = ExecutionPlan(full_run_stages(experiment))
    assert [job.name for job in graph.scheduled()] == ["coinjoin-analysis", *expected]


@pytest.mark.parametrize(
    "operation, selector",
    [
        ("script", {"script": "scan.py"}),
        ("notebook", {"notebook": "analysis.ipynb"}),
        ("external", {"external_baseline_uri": "s3://bucket/txs.json"}),
    ],
)
def test_reusable_explicitly_parses_before_the_selected_analysis(operation, selector):
    graph = ExecutionPlan(
        full_run_stages(
            Experiment(
                action="pbs-from-s3",
                stages=StageConfiguration(blocksci=True),
                blocksci=BlockSciConfiguration(workflow="reusable", **selector),
            )
        )
    )
    parse, analysis = graph.scheduled()
    assert parse.name == "blocksci-parse"
    assert analysis.name == f"blocksci-{operation}"
    assert analysis.dependencies == (parse.name,)


def test_report_edges_follow_the_files_it_requires():
    from dataclasses import replace
    from coinjoin_pipeline.execution import plan

    experiment = Experiment(stages=StageConfiguration(analysis=True, blocksci=True, dumplings=True))
    files = plan.report_artifacts(dumplings=True)
    without_baseline = replace(files, required_files=tuple(f for f in files.required_files if f != BASELINE_FILE))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(plan, "report_artifacts", lambda **_options: without_baseline)
        assert full_run_stages(experiment)[-1].dependencies == ("blocksci", "dumplings")
    assert full_run_stages(experiment)[-1].dependencies == ("coinjoin-analysis", "blocksci", "dumplings")
