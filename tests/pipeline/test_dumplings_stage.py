"""The Dumplings stage: rebuilding exported blocks, reading Scanner/, its place in the graph and in the report."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from coinjoin_pipeline.configuration import Experiment, StageConfiguration
from coinjoin_pipeline.execution.plan import full_run_stages
from coinjoin_pipeline.node.dumplings_jobs import (
    compact_size,
    exported_blocks,
    raw_block,
    scanner_detections,
)
from coinjoin_pipeline.node.stage import StageFailure
from coinjoin_pipeline.execution.stages import ExecutionPlan
from exporters.report_builder import build_dumplings_comparison, dumplings_detected

# Blocks 0, 1 and 1148 of an emulation exported by the emulator (block 1148 holds a segwit spend).
BLOCKS = Path(__file__).with_name("exported_blocks")


def block(height: int) -> dict:
    return json.loads((BLOCKS / f"block_{height}.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize("value,encoded", [(1, "01"), (252, "fc"), (253, "fdfd00"), (70000, "fe70110100")])
def test_a_transaction_count_is_a_compact_size(value: int, encoded: str) -> None:
    assert compact_size(value).hex() == encoded


@pytest.mark.parametrize("height", [1, 1148])
def test_an_exported_block_rebuilds_to_its_header_and_transactions(height: int) -> None:
    exported = block(height)
    raw = raw_block(exported)
    assert raw.endswith("".join(tx["hex"] for tx in exported["tx"]))
    # Header, transaction count, transactions: the whole block is that long.
    assert len(raw) // 2 == 80 + 1 + sum(len(tx["hex"]) // 2 for tx in exported["tx"])


def test_a_changed_export_is_refused_before_core_sees_it() -> None:
    exported = block(1148)
    exported["nonce"] += 1
    with pytest.raises(StageFailure, match="does not rebuild to its hash"):
        raw_block(exported)


def test_the_exported_chain_must_start_at_genesis_without_a_gap(tmp_path: Path) -> None:
    for height in (0, 1):
        shutil.copy(BLOCKS / f"block_{height}.json", tmp_path)
    assert [path.name for path in exported_blocks(tmp_path)] == ["block_0.json", "block_1.json"]
    shutil.copy(BLOCKS / "block_1148.json", tmp_path)
    with pytest.raises(StageFailure, match="lacks block 2"):
        exported_blocks(tmp_path)


def scanner(tmp_path: Path, **files: list[str]) -> Path:
    for name in ("Wasabi2CoinJoins", "WasabiCoinJoins", "SamouraiCoinJoins", "OtherCoinJoins"):
        lines = files.get(name, [])
        (tmp_path / f"{name}.txt").write_text("".join(f"{txid}:::{'0' * 64}:::7:::1:::x\n" for txid in lines))
    return tmp_path


def test_scanner_files_give_each_coinjoin_its_protocol(tmp_path: Path) -> None:
    detections = scanner_detections(scanner(tmp_path, Wasabi2CoinJoins=["a", "b"], OtherCoinJoins=["c"]))
    assert detections == {"a": "wasabi2", "b": "wasabi2", "c": "other"}


def test_a_coinjoin_with_two_protocols_is_refused(tmp_path: Path) -> None:
    with pytest.raises(StageFailure, match="both wasabi2 and other"):
        scanner_detections(scanner(tmp_path, Wasabi2CoinJoins=["a"], OtherCoinJoins=["a"]))


def test_a_missing_scanner_file_fails_the_job(tmp_path: Path) -> None:
    (scanner(tmp_path) / "OtherCoinJoins.txt").unlink()
    with pytest.raises(StageFailure, match="OtherCoinJoins.txt"):
        scanner_detections(tmp_path)


def test_dumplings_waits_for_the_upload_and_the_report_for_dumplings() -> None:
    plan = ExecutionPlan(full_run_stages(Experiment(stages=StageConfiguration(analysis=True, blocksci=True, dumplings=True))))
    stages = {stage.name: stage for stage in plan}
    assert stages["dumplings"].dependencies == ("kubernetes-emulation",)
    assert "dumplings" in stages["unified-report"].dependencies


def test_adding_dumplings_to_a_finished_run_rebuilds_only_the_report() -> None:
    plan = ExecutionPlan(full_run_stages(Experiment(action='pbs-from-s3', stages=StageConfiguration(dumplings=True))))
    assert [(stage.name, stage.dependencies) for stage in plan.scheduled()] == [
        ("dumplings", ("kubernetes-emulation",)),
        ("unified-report", ("dumplings",)),
    ]


DETECTION = {
    "schema_version": "1.0",
    "parameters": {"min_ww2_inputs": 10, "regtest_rules": True},
    "chain": {"network": "regtest", "height": 300, "tip_hash": "f" * 64},
    "protocol_counts": {"wasabi2": 2, "wasabi1": 0, "whirlpool": 0, "other": 1},
    "coinjoins": {"both": "wasabi2", "dumplings-only": "wasabi2", "elsewhere": "other"},
}


def test_dumplings_is_compared_with_blocksci_on_the_runs_protocol() -> None:
    comparison = build_dumplings_comparison(DETECTION, "wasabi2", {"both": {}, "blocksci-only": {}})
    assert comparison is not None
    assert comparison["detected_transactions"] == 2
    assert comparison["matched_by_blocksci"] == 1
    assert comparison["dumplings_only_txids"] == ["dumplings-only"]
    assert comparison["blocksci_only_txids"] == ["blocksci-only"]
    assert comparison["other_protocol_txids"] == ["elsewhere"]


def test_joinmarket_rounds_are_dumplings_other_coinjoins() -> None:
    assert dumplings_detected(DETECTION, "joinmarket") == {"elsewhere"}


def test_a_run_without_the_stage_has_no_dumplings_comparison() -> None:
    assert dumplings_detected(None, "wasabi2") is None
    assert build_dumplings_comparison(None, "wasabi2", {}) is None
