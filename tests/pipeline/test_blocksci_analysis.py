import argparse
import json
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "pipeline"))

from exporters import cli as report_cli  # noqa: E402
from exporters.analysis_artifact import load_analysis
from exporters.blocksci_export.analysis import (  # noqa: E402
    SCHEMA_VERSION,
    exported_addresses,
    write_analysis,
)
from exporters.normalization import load_first_wasabi2_block  # noqa: E402
from exporters.parameters import Detector  # noqa: E402
from exporters.blocksci_export.detector import (
    assert_real_blocksci,  # noqa: E402
    import_blocksci_bindings,  # noqa: E402
    normalize_blocksci_tx,
)


def test_normalized_types_come_only_from_the_block_in_the_index():
    def item(name):
        return types.SimpleNamespace(value=10_000, address_type=types.SimpleNamespace(name=name))

    record = normalize_blocksci_tx(
        types.SimpleNamespace(
            inputs=[item("witness_taproot"), item("pubkeyhash")],
            outputs=[item("witness_unknown"), item("scripthash"), types.SimpleNamespace(value=5000)],
        )
    )
    assert [row["address_type"] for row in record["inputs"]] == ["WITNESS_TAPROOT", "PUBKEYHASH"]
    assert [row.get("address_type") for row in record["outputs"]] == ["WITNESS_UNKNOWN", "SCRIPTHASH", None]


def rejected_decision(protocol="joinmarket"):
    name = "repeated_change" if protocol == "joinmarket" else "unique_input_addresses"
    return {
        "heuristic": protocol,
        "is_coinjoin": False,
        "failed_rules": [name],
        "rules": [{"name": name, "passed": False, "observed": 4, "expected": "<= 1" if protocol == "joinmarket" else ">= 5"}],
    }


@pytest.mark.parametrize("protocol,minimum", [("joinmarket", None), ("wasabi2", None), ("wasabi2", 10)])
def test_external_analysis_explains_only_scanned_targets_and_round_trips(tmp_path, protocol, minimum):
    from exporters.blocksci_export import analysis

    run = tmp_path / "run"
    config = run / "config.json"
    baseline = run / "coinjoin-analysis_data" / "coinjoin_tx_info.json"
    baseline.parent.mkdir(parents=True)
    baseline.write_text(json.dumps({"coinjoins": {"a": {}, "b": {}, "c": {}}}))
    config.write_text(json.dumps({"chainConfig": {"coinJoinConfiguration": {"FirstWasabi2Block": 0}}}))
    args = ["--config", str(config), "--run-dir", str(run), "--mode", "external", "--skip-clustering",
            "--coinjoin-type", protocol, "--scan-start-height", "10", "--scan-end-height", "12"]
    if minimum is not None:
        args += ["--min-input-count", str(minimum)]
    explain = mock.Mock(return_value=rejected_decision(protocol))
    binding = types.SimpleNamespace(wasabi2_denominations=lambda: [5000, 10000], wasabi2_threshold_change_block=11)
    setattr(binding, f"explain_{protocol}", explain)
    chain = mock.MagicMock()
    chain.__len__.return_value = 15
    txes = {txid: types.SimpleNamespace(block_height=height) for txid, height in zip("abc", (9, 10, 12))}
    chain.tx_with_hash.side_effect = txes.__getitem__
    with (
        mock.patch.object(analysis, "blocksci", types.SimpleNamespace(heuristics=binding)),
        mock.patch.object(analysis, "open_chain", return_value=chain),
        mock.patch.object(analysis, "export_blocksci_records", return_value={}),
    ):
        artifact_path = write_analysis(analysis.parse_args(args))
    if protocol == "joinmarket":
        explain.assert_called_once_with(txes["b"])
    else:
        explain.assert_called_once_with(txes["b"], minimum)
    artifact = load_analysis(
        artifact_path, run_id=run.name, expected_parameters=Detector(protocol, minimum).artifact_parameters(), mode="external"
    )
    assert artifact["heuristic_explanations"] == {"b": rejected_decision(protocol)}
    assert artifact["wasabi2_denominations"] == [5000, 10000]
    assert artifact["wasabi2_threshold_change_block"] == 11
    assert artifact["records"] == {}


@pytest.mark.parametrize("corruption", [None, "missing", "order", "passed", "skipped", "index", "duplicate"])
def test_analysis_checks_every_failure_and_its_details(tmp_path, corruption):
    trace = rejected_decision()
    trace["rules"].extend([
        {"name": "change_values", "passed": False, "observed": 1000, "expected": ">= 5000"},
        {"name": "segwit_inputs", "passed": True, "observed": 1, "expected": ">= 0.3"},
    ])
    trace["failed_rules"].append("change_values")
    trace["violations"] = [
        {"rule": "change_values", "side": "output", "index": i, "value": amount}
        for i, amount in enumerate((4000, 1000), 5)
    ]
    if corruption == "missing":
        trace["failed_rules"].pop()
    elif corruption == "order":
        trace["failed_rules"].reverse()
    elif corruption == "passed":
        trace["violations"][0]["rule"] = "segwit_inputs"
    elif corruption == "skipped":
        trace["skipped_rules"] = ["change_values"]
    elif corruption == "index":
        trace["violations"][0]["index"] = -1
    elif corruption == "duplicate":
        trace["rules"].append(trace["rules"][0])
        trace["failed_rules"].append("repeated_change")
    detector = Detector("joinmarket")
    data = {
        "run_id": "test", "mode": "emulator", "parameters": detector.artifact_parameters(),
        "schema_version": SCHEMA_VERSION, "records": {}, "first_wasabi2_block": 0,
        "integration_diagnostics": {}, "heuristic_explanations": {"tx": trace},
    }
    path = tmp_path / "analysis.json"
    path.write_text(json.dumps(data))
    if corruption is None:
        result = load_analysis(path, run_id="test", expected_parameters=detector.artifact_parameters())
        assert result["heuristic_explanations"]["tx"] == trace
    else:
        with pytest.raises(ValueError, match="BlockSci"):
            load_analysis(path, run_id="test", expected_parameters=detector.artifact_parameters())


@pytest.mark.parametrize("corruption", ["decision", "failure", "protocol", "trailing", "shape", "denominations"])
def test_analysis_refuses_fabricated_or_inconsistent_diagnostics(tmp_path, corruption):
    detector = Detector("joinmarket")
    trace = rejected_decision()
    data = {
        "run_id": "test", "mode": "emulator", "parameters": detector.artifact_parameters(),
        "schema_version": SCHEMA_VERSION, "records": {}, "first_wasabi2_block": 0,
        "integration_diagnostics": {}, "heuristic_explanations": {"tx": trace},
    }
    if corruption == "decision":
        data["records"]["tx"] = {}
    elif corruption == "failure":
        trace["failed_rules"] = []
    elif corruption == "protocol":
        trace["heuristic"] = "wasabi2"
    elif corruption == "trailing":
        trace["rules"].append(trace["rules"][0])
    elif corruption == "shape":
        trace["rules"] = []
    else:
        data["wasabi2_denominations"] = [True]
    path = tmp_path / "invalid.json"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="BlockSci"):
        load_analysis(path, run_id="test", expected_parameters=detector.artifact_parameters())


@pytest.mark.parametrize("height", [True, -1, 1.5, "100"])
def test_analysis_rejects_invalid_wasabi_threshold_height(tmp_path, height):
    data = {
        "schema_version": SCHEMA_VERSION,
        "run_id": "test",
        "mode": "emulator",
        "parameters": parameters(),
        "records": {},
        "integration_diagnostics": {},
        "first_wasabi2_block": 0,
        "wasabi2_threshold_change_block": height,
    }
    path = tmp_path / "invalid.json"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="wasabi2_threshold_change_block"):
        load_analysis(path, run_id="test", expected_parameters=parameters())


def test_spend_links_use_positions_in_referenced_transactions() -> None:
    tx = types.SimpleNamespace(
        inputs=[
            types.SimpleNamespace(
                spent_tx=types.SimpleNamespace(hash="prev"),
                spent_tx_index=123,
                spent_output=types.SimpleNamespace(index=3),
            ),
            types.SimpleNamespace(spent_tx=types.SimpleNamespace(hash="unknown"), spent_tx_index=456),
        ],
        outputs=[
            types.SimpleNamespace(spending_tx=None, spending_input=None),
            types.SimpleNamespace(
                spending_tx=types.SimpleNamespace(hash="next"),
                spending_tx_index=789,
                spending_input=types.SimpleNamespace(index=0),
            ),
        ],
    )

    record = normalize_blocksci_tx(tx)
    assert record["inputs"][0]["spending_tx"] == "vout_prev_3"
    assert "spending_tx" not in record["inputs"][1]
    assert "spend_by_tx" not in record["outputs"][0]
    assert record["outputs"][1]["spend_by_tx"] == "vin_next_0"


def parameters() -> dict:
    return Detector.from_args(
        argparse.Namespace(
            coinjoin_type="wasabi2",
            min_input_count=None,
            joinmarket_detector="definite",
            joinmarket_min_base_fee=5000,
            joinmarket_percentage_fee=0.00004,
            joinmarket_max_depth=200000,
        )
    ).artifact_parameters()


def test_exported_addresses_reads_all_exported_block_outputs(tmp_path: Path) -> None:
    block_dir = tmp_path / "coinjoin_emulator_data" / "data" / "btc-node"
    block_dir.mkdir(parents=True)
    (block_dir / "block_1.json").write_text(
        json.dumps(
            {
                "tx": [
                    {
                        "vout": [
                            {"scriptPubKey": {"address": "bcrt1-one"}},
                            {"scriptPubKey": {"addresses": ["bcrt1-two"]}},
                        ]
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    assert exported_addresses(tmp_path) == {"bcrt1-one", "bcrt1-two"}


def test_load_analysis_rejects_parameter_mismatch(tmp_path: Path) -> None:
    artifact = tmp_path / "blocksci_analysis.json"
    artifact.write_text(
        json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "mode": "emulator",
                "run_id": "run-1",
                "parameters": parameters(),
                "first_wasabi2_block": 0,
                "records": {},
                "subset_matching": None,
                "integration_diagnostics": {"status": "ok"},
                "predicted_address_clusters": {},
            }
        ),
        encoding="utf-8",
    )

    loaded = load_analysis(artifact, run_id="run-1", expected_parameters=parameters())
    assert loaded["records"] == {}

    mismatched = {**parameters(), "min_input_count": 1}
    with pytest.raises(ValueError, match="parameters do not match"):
        load_analysis(
            artifact,
            run_id="run-1",
            expected_parameters=mismatched,
        )

    # The Wasabi detector never reads the JoinMarket options.
    joinmarket_only = {**parameters(), "joinmarket_max_depth": 100}
    assert load_analysis(artifact, run_id="run-1", expected_parameters=joinmarket_only)["records"] == {}


def test_load_analysis_compares_every_joinmarket_parameter(tmp_path: Path) -> None:
    recorded = {**parameters(), "coinjoin_type": "joinmarket"}
    artifact = tmp_path / "blocksci_analysis.json"
    artifact.write_text(
        json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "mode": "emulator",
                "run_id": "run-1",
                "parameters": recorded,
                "first_wasabi2_block": 0,
                "records": {},
                "subset_matching": None,
                "integration_diagnostics": {"status": "ok"},
                "predicted_address_clusters": {},
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="parameters do not match"):
        load_analysis(artifact, run_id="run-1", expected_parameters={**recorded, "joinmarket_max_depth": 100})


def test_write_analysis_persists_all_heavy_results(tmp_path: Path) -> None:
    run_dir = tmp_path / "run-1"
    config = run_dir / "blocksci_data" / "config.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    args = argparse.Namespace(
        run_dir=run_dir,
        config=config,
        coinjoin_type="wasabi2",
        min_input_count=10,
        joinmarket_detector="definite",
        joinmarket_min_base_fee=5000,
        joinmarket_percentage_fee=0.00004,
        joinmarket_max_depth=200000,
        blocksci_image="blocksci:test",
        coinjoin_analysis_image="analysis:test",
        coinjoin_emulator_image="emulator:test",
        uploader_image="uploader@sha256:" + "a" * 64,
        unified_report_image="python:3.12-slim-bookworm",
    )
    fake_blocksci = types.SimpleNamespace(heuristics=types.SimpleNamespace())
    with (
        mock.patch("exporters.blocksci_export.analysis.blocksci", fake_blocksci),
        mock.patch(
            "exporters.blocksci_export.analysis.export_blocksci_records",
            return_value={"tx": {"txid": "tx"}},
        ),
        mock.patch(
            "exporters.blocksci_export.analysis.build_integration_diagnostics",
            return_value={"status": "ok"},
        ),
        mock.patch(
            "exporters.blocksci_export.analysis.exported_addresses",
            return_value={"bcrt1-address"},
        ),
        mock.patch(
            "exporters.blocksci_export.analysis.export_blocksci_cluster_assignments_for_addresses",
            return_value=({"bcrt1-address": "7"}, None),
        ) as export_cluster_assignments,
        mock.patch(
            "exporters.blocksci_export.analysis.export_blocksci_mix_events",
            return_value=({"tx": {"inputs": ["MIX_ENTER"], "outputs": ["MIX_STAY"]}}, None),
        ) as export_mix_events,
        mock.patch(
            "exporters.blocksci_export.analysis.load_first_wasabi2_block",
            return_value=0,
        ),
    ):
        output = write_analysis(args)

    artifact = json.loads(output.read_text(encoding="utf-8"))
    assert artifact["records"] == {"tx": {"txid": "tx"}}
    assert artifact["wasabi2_threshold_change_block"] is None
    assert artifact["predicted_address_clusters"] == {"bcrt1-address": "7"}
    assert artifact["integration_diagnostics"] == {"status": "ok"}
    assert list(export_cluster_assignments.call_args.args[2]) == ["tx"]
    assert artifact["mix_events"] == {"tx": {"inputs": ["MIX_ENTER"], "outputs": ["MIX_STAY"]}}
    assert artifact["mix_events_error"] is None
    assert list(export_mix_events.call_args.args[1]) == ["tx"]
    assert artifact["subset_matching"] is None


def test_joinmarket_analysis_keeps_the_deprecated_subset_scan(tmp_path: Path) -> None:
    run_dir = tmp_path / "run-1"
    config = run_dir / "blocksci_data" / "config.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    args = argparse.Namespace(
        run_dir=run_dir,
        config=config,
        coinjoin_type="joinmarket",
        min_input_count=None,
        joinmarket_detector="definite",
        joinmarket_min_base_fee=5000,
        joinmarket_percentage_fee=0.00004,
        joinmarket_max_depth=200000,
        skip_clustering=True,
    )
    with (
        mock.patch("exporters.blocksci_export.analysis.blocksci", types.SimpleNamespace(heuristics=types.SimpleNamespace())),
        mock.patch(
            "exporters.blocksci_export.analysis.export_blocksci_records",
            return_value={"heuristic-tx": {"txid": "heuristic-tx"}},
        ),
        mock.patch(
            "exporters.blocksci_export.analysis.export_subset_matching_records",
            return_value={"records": {"subset-tx": {"txid": "subset-tx"}}, "skipped_txids": ["skipped-tx"]},
        ),
        mock.patch(
            "exporters.blocksci_export.analysis.build_integration_diagnostics",
            return_value={"status": "ok"},
        ),
        mock.patch("exporters.blocksci_export.analysis.export_blocksci_mix_events", return_value=({}, None)),
        mock.patch("exporters.blocksci_export.analysis.load_first_wasabi2_block", return_value=0),
    ):
        artifact = json.loads(write_analysis(args).read_text(encoding="utf-8"))

    assert artifact["records"] == {"heuristic-tx": {"txid": "heuristic-tx"}}
    assert artifact["subset_matching"] == {
        "records": {"subset-tx": {"txid": "subset-tx"}},
        "skipped_txids": ["skipped-tx"],
    }


@pytest.mark.parametrize(
    "metadata, should_warn",
    [({}, False), ({"wasabi2_threshold_change_block": 100}, False), ({"wasabi2_threshold_change_block": 101}, True)],
)
def test_report_cli_consumes_artifact_without_blocksci(tmp_path: Path, metadata, should_warn) -> None:
    run_dir = tmp_path / "run-1"
    baseline_dir = run_dir / "coinjoin-analysis_data"
    baseline_dir.mkdir(parents=True)
    (baseline_dir / "coinjoin_tx_info.json").write_text('{"coinjoins": {}}', encoding="utf-8")
    emulator_dir = run_dir / "coinjoin_emulator_data"
    emulator_dir.mkdir()
    (emulator_dir / "scenario.json").write_text('{"name": "fixture"}', encoding="utf-8")
    artifact = run_dir / "blocksci-analysis_data" / "blocksci_analysis.json"
    artifact.parent.mkdir()
    artifact.write_text(
        json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "mode": "emulator",
                "run_id": "run-1",
                "parameters": parameters(),
                "first_wasabi2_block": 0,
                **metadata,
                "records": {},
                "subset_matching": None,
                "integration_diagnostics": {"status": "ok"},
                "predicted_address_clusters": {},
                "cluster_export_error": None,
            }
        ),
        encoding="utf-8",
    )

    with (
        mock.patch(
            "exporters.blocksci_export.detector.export_blocksci_records",
            side_effect=AssertionError("BlockSci must not be queried"),
        ),
        mock.patch.object(
            report_cli, "build_emulator_data", return_value={"transactions": {"tx": {"block_height": 100}}}
        ),
    ):
        code = report_cli.main(
            [
                "--runs-root",
                str(tmp_path),
                "--run-dir",
                "run-1",
                "--blocksci-analysis",
                str(artifact),
                "--coinjoin-type",
                "wasabi2",
            ]
        )

    assert code == 0
    report = json.loads((run_dir / "coinjoinPipeline_data" / "unified_report.json").read_text(encoding="utf-8"))
    assert report["summary"]["txid_jaccard"] is None
    assert report["summary"]["blocksci_agreement_rate"] == 1.0
    codes = {warning["code"] for warning in report["warnings"]}
    assert ("wasabi_production_threshold_zero_detections" in codes) is should_warn


def test_assert_real_blocksci_accepts_the_real_bindings() -> None:
    module = types.SimpleNamespace(Blockchain=object, heuristics=object())
    assert assert_real_blocksci(module) is None


def test_import_blocksci_bindings_ignores_checkout_namespace(
    tmp_path: Path,
) -> None:
    source_package = tmp_path / "blocksci" / "blockscipy" / "blocksci"
    source_package.mkdir(parents=True)
    (source_package / "__init__.py").touch()
    original_path = sys.path[:]
    fake_blocksci = types.SimpleNamespace(Blockchain=object, heuristics=object())

    def import_module(name: str) -> object:
        assert name == "blocksci"
        assert str(tmp_path) not in sys.path
        return fake_blocksci

    try:
        sys.path.insert(0, str(tmp_path))
        with mock.patch(
            "exporters.blocksci_export.detector.importlib.import_module",
            side_effect=import_module,
        ):
            assert import_blocksci_bindings() is fake_blocksci
        assert sys.path[0] == str(tmp_path)
    finally:
        sys.path[:] = original_path


def test_assert_real_blocksci_ignores_a_missing_installation() -> None:
    assert assert_real_blocksci(None) is None


def test_assert_real_blocksci_rejects_a_shadowing_directory() -> None:
    shadow = types.ModuleType("blocksci")
    shadow.__file__ = None
    shadow.__path__ = ["/mnt/exporters/blocksci"]  # type: ignore[attr-defined]

    with pytest.raises(ImportError) as excinfo:
        assert_real_blocksci(shadow)

    message = str(excinfo.value)
    assert "/mnt/exporters/blocksci" in message
    assert "Blockchain" in message
    assert "heuristics" in message


class _PrettyPrintedAddress:
    """A BlockSci address whose str() wraps the bare address in its type name."""

    def __init__(self, address_string: str, type_name: str) -> None:
        self.address_string = address_string
        self._type_name = type_name

    def __str__(self) -> str:
        return f"{self._type_name}({self.address_string})"


class _AddressWithoutString:
    def __str__(self) -> str:
        return "OpReturn()"


def test_io_records_carry_the_bare_address_for_every_script_type() -> None:
    from exporters.blocksci_export.detector import _base_io_record

    taproot = types.SimpleNamespace(
        index=2,
        value=2097152,
        address=_PrettyPrintedAddress("bcrt1pguuun", "TaprootAddress"),
    )
    opreturn = types.SimpleNamespace(index=0, value=0, address=_AddressWithoutString())
    missing = types.SimpleNamespace(index=1, value=5, address=None)

    assert _base_io_record(taproot, 9)["address"] == "bcrt1pguuun"
    assert _base_io_record(opreturn, 9)["address"] == "OpReturn()"
    assert _base_io_record(missing, 9)["address"] is None


@pytest.mark.parametrize(("network", "height"), [("bitcoin_regtest", 0), ("bitcoin", 741213)])
def test_first_wasabi2_block_comes_from_the_blocksci_chain_configuration(tmp_path, network, height):
    """The layout ``blocksci_parser generate-config`` writes, with its per-network start height."""
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps(
            {
                "chainConfig": {
                    "coinName": network,
                    "coinJoinConfiguration": {"FirstWasabi2Block": height, "FirstWasabiBlock": 0},
                },
                "parser": {},
                "version": 6,
            }
        ),
        encoding="utf-8",
    )
    assert load_first_wasabi2_block(config) == height


def test_first_wasabi2_block_is_required(tmp_path):
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"chainConfig": {}, "FirstWasabi2Block": 5}), encoding="utf-8")
    with pytest.raises(ValueError, match="chainConfig.coinJoinConfiguration.FirstWasabi2Block"):
        load_first_wasabi2_block(config)


def test_mix_events_are_exported_by_event_name(tmp_path):
    """BlockSci returns MixEventType values; the report keeps coinjoin-analysis' names."""
    from exporters.blocksci_export import detector

    event = types.SimpleNamespace

    class FakeTx:
        hash = "aa" * 32

    tx = FakeTx()

    class FakeChain:
        def __init__(self, _config):
            pass

        def tx_with_hash(self, txid):
            return tx

        def classify_coinjoin_mix_events(self, coinjoin_txes):
            assert coinjoin_txes == [tx]
            return {
                tx: {
                    "inputs": [event(name="MIX_ENTER")],
                    "outputs": [event(name="MIX_REMIX"), event(name="MIX_STAY")],
                }
            }

    with mock.patch.object(detector, "blocksci", types.SimpleNamespace(Blockchain=FakeChain)):
        events, error = detector.export_blocksci_mix_events(tmp_path / "config.json", ["aa" * 32])

    assert error is None
    assert events == {"aa" * 32: {"inputs": ["MIX_ENTER"], "outputs": ["MIX_REMIX", "MIX_STAY"]}}
