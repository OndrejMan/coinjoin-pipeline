"""The CoinJoin Explorer data the mainnet Dumplings baseline builds and uploads incrementally."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest

from coinjoin_pipeline.node import explorer_output

MARCH = "2025-03-01 00-00-00--2025-04-01 00-00-00_unknown-static-100-1utxo"
APRIL = "2025-04-01 00-00-00--2025-05-01 00-00-00_unknown-static-100-1utxo"


def tx(time: str, enter: int = 0, leaves: tuple = (), relative_order: int = 0, outputs: tuple = ()) -> dict:
    coins = {str(i): {"value": v, "mix_event_type": "MIX_LEAVE", "burn_time": b} for i, (v, b) in enumerate(leaves)}
    for value in outputs:
        coins[str(len(coins))] = {"value": value, "mix_event_type": "MIX_REMIX"}
    return {
        "broadcast_time": time,
        "relative_order": relative_order,
        "block_index": 0,
        "inputs": {"0": {"value": enter, "mix_event_type": "MIX_ENTER"}} if enter else {},
        "outputs": coins,
    }


def write_month(coordinator: Path, month: str, coinjoins: dict) -> None:
    (coordinator / month).mkdir(parents=True, exist_ok=True)
    (coordinator / month / "coinjoin_tx_info.json").write_text(json.dumps({"coinjoins": coinjoins}))


@pytest.fixture
def scanner(tmp_path: Path) -> Path:
    root = tmp_path / "Scanner"
    pool = root / "wasabi2_opencoordinator"
    write_month(pool, MARCH, {
        "a": tx("2025-03-07 10:00:00.000", enter=500, leaves=((200, 7200.0),), relative_order=3),
        "b": tx("2025-03-07 11:00:00.000", outputs=(5, 5, 7)),
        "fp": tx("2025-03-07 11:30:00.000", enter=99),
    })
    write_month(pool, APRIL, {"c": tx("2025-04-01 00:00:00.000", enter=50)})
    (pool / "false_cjtxs.json").write_text(json.dumps({"manual": ["fp"]}))
    # relative_order is the remix depth: c entered fresh, so outside Wasabi 2 it must not sort first.
    whirlpool = root / "whirlpool_5M"
    write_month(whirlpool, MARCH, {
        "late": tx("2025-03-09 00:00:00.000", enter=1, relative_order=0),
        "early": tx("2025-03-08 00:00:00.000", enter=2, relative_order=4),
    })
    (root / "wasabi2").mkdir()
    (root / "wasabi2" / "coinjoin_tx_info.json").write_text(json.dumps({"coinjoins": {}}))
    (root / "Wasabi2CoinJoins.txt").write_text("raw\n")
    return root


def test_only_directories_with_monthly_intervals_are_coordinators(scanner: Path) -> None:
    assert explorer_output.coordinators(scanner) == ["wasabi2_opencoordinator", "whirlpool_5M"]


def test_curves_book_a_leaving_output_when_it_is_spent_and_skip_false_positives(scanner: Path) -> None:
    rows = explorer_output.coordinator_rows(scanner / "wasabi2_opencoordinator")
    assert [row["txid"] for row in rows] == ["a", "b", "c"]
    assert rows[1]["qt"] == 2 * 2 + 1
    curves = explorer_output.curves(rows)
    # Created: the output leaves at a, the coinjoin that made it.
    assert curves["created"] == [0, 300, 300, 350]
    # Spend: spent two hours after a, so it leaves at c, the first coinjoin after the spend.
    assert curves["spend"] == [0, 500, 500, 350]


def test_a_spend_after_the_last_coinjoin_stays_on_the_last_sample() -> None:
    rows = [explorer_output.compact("a", tx("2025-03-07 10:00:00.000", enter=10, leaves=((4, 1e9),)))]
    assert explorer_output.curves(rows)["spend"] == [0, 6]


def test_coordinator_remixes_change_pool_curves_and_explorer_but_keep_protocol_events(tmp_path: Path) -> None:
    scanner, staging, out = tmp_path / "Scanner", tmp_path / "staging", tmp_path / "out"
    zk, kruw = scanner / "wasabi2_zksnacks", scanner / "wasabi2_kruw"
    a = tx("2025-03-31 23:00:00.000", enter=100, outputs=(70, 30))
    a["outputs"]["0"].update(coordinator_event_type="MIX_REMIX_TO_OTHER_COORDINATOR",
                             to_coordinator="kruw", burn_time=7200)
    b = tx("2025-04-01 01:00:00.000")
    b["inputs"]["0"] = {"mix_event_type": "MIX_REMIX", "value": 70,
                        "coordinator_event_type": "MIX_REMIX_FROM_OTHER_COORDINATOR", "from_coordinator": "zksnacks"}
    write_month(zk, MARCH, {"a": a})
    write_month(zk, APRIL, {"before": tx("2025-04-01 00:00:00.000"), "after": tx("2025-04-01 02:00:00.000")})
    write_month(kruw, APRIL, {"b": b})
    summary = {"from_others": 0, "to_others": 70, "by_coordinator": {"kruw": {"from": 0, "to": 70}}}
    (zk / "coordinator_flows.json").write_text(json.dumps(summary))

    explorer_output.stage_for_explorer(scanner, staging)
    explorer_output.build_output(scanner, out, None)

    def exported(name: str) -> list[dict]:
        return json.loads(gzip.decompress((out / "flows" / f"{name}.json.gz").read_bytes()))["rows"]

    assert exported(zk.name)[0]["leaves"] == [[70, 7200]]
    assert exported(kruw.name)[0]["enter"] == exported(kruw.name)[0]["inflow"] == 70
    assert json.loads((out / "data" / zk.name / "coordinator_flows.json").read_text()) == summary
    for pool, month, txid, original, side, event in (
        (zk, MARCH, "a", a, "outputs", "MIX_LEAVE"),
        (kruw, APRIL, "b", b, "inputs", "MIX_ENTER"),
    ):
        staged = staging / pool.name
        projected = json.loads((staged / month / "coinjoin_tx_info.json").read_text())["coinjoins"][txid]
        assert projected[side]["0"] == {**original[side]["0"], "mix_event_type": event}
        raw = out / "data" / pool.name / month / "coinjoin_tx_info.json.gz"
        assert json.loads(gzip.decompress(raw.read_bytes()))["coinjoins"][txid] == original


def test_curve_and_explorer_agree_on_transfers_friends_and_internal_remixes(tmp_path: Path) -> None:
    scanner, staging = tmp_path / "Scanner", tmp_path / "staging"
    pool = scanner / "wasabi2_kruw"
    row = tx("2025-03-07 10:00:00.000", enter=10, leaves=((5, 0),), outputs=(7, 100))
    row["inputs"].update({
        "1": {"value": 20, "mix_event_type": "MIX_REMIX", "coordinator_event_type": "MIX_REMIX_FROM_OTHER_COORDINATOR"},
        "2": {"value": 3, "mix_event_type": "MIX_REMIX_FRIENDS"},
        "3": {"value": 4, "mix_event_type": "MIX_REMIX_FRIENDS_WW1"},
        "4": {"value": 100, "mix_event_type": "MIX_REMIX"},
    })
    row["outputs"]["1"].update(coordinator_event_type="MIX_REMIX_TO_OTHER_COORDINATOR", burn_time=0)
    write_month(pool, MARCH, {"mixed": row})
    explorer_output.stage_for_explorer(scanner, staging)

    # 10 fresh + 20 transferred + 7 from friends, minus 5 leaving and 7 transferred.
    for directory in (pool, staging / pool.name):
        rows = explorer_output.coordinator_rows(directory)
        assert rows[0]["inflow"] == 37
        assert explorer_output.curves(rows)["created"] == [0, 25]
        assert rows[0]["enter"] == 30
        assert rows[0]["leaves"] == [(5, 0), (7, 0)]


def test_staging_numbers_non_wasabi2_coinjoins_chronologically(scanner: Path, tmp_path: Path) -> None:
    staging = tmp_path / "staged"
    explorer_output.stage_for_explorer(scanner, staging)
    month = json.loads((staging / "whirlpool_5M" / MARCH / "coinjoin_tx_info.json").read_text())["coinjoins"]
    assert month["early"]["relative_order"] < month["late"]["relative_order"]
    linked = staging / "wasabi2_opencoordinator" / MARCH / "coinjoin_tx_info.json"
    assert linked.is_symlink() and (staging / "wasabi2_opencoordinator" / "false_cjtxs.json").is_file()


def test_gzip_is_deterministic(tmp_path: Path) -> None:
    source = tmp_path / "a.json"
    source.write_text('{"x": 1}')
    explorer_output.gzip_file(source, tmp_path / "one.gz")
    explorer_output.gzip_file(source, tmp_path / "two.gz")
    assert (tmp_path / "one.gz").read_bytes() == (tmp_path / "two.gz").read_bytes()
    assert gzip.decompress((tmp_path / "one.gz").read_bytes()) == b'{"x": 1}'


def test_output_holds_months_flows_and_baselines(scanner: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"
    explorer_output.build_output(scanner, out, None)
    names = set(explorer_output.files(out))
    assert f"data/wasabi2_opencoordinator/{MARCH}/coinjoin_tx_info.json.gz" in names
    assert "data/wasabi2_opencoordinator/false_cjtxs.json" in names
    assert "baseline/wasabi2/coinjoin_tx_info.json.gz" in names
    flows = json.loads(gzip.decompress((out / "flows/wasabi2_opencoordinator.json.gz").read_bytes()))
    assert flows["schema_version"] == "coinjoin-flows-1.0"
    assert flows["months"] == [MARCH, APRIL]
    assert [(r["txid"], r["month"], r["position"]) for r in flows["rows"]] == [("a", 0, 1), ("b", 0, 0), ("c", 1, 0)]
    assert flows["rows"][0]["leaves"] == [[200, 7200.0]]
    assert flows["rows"][1]["qt"] == 5
    assert not (out / "curves").exists()


def test_flow_export_keeps_missing_and_negative_ages_and_empty_months(scanner: Path) -> None:
    pool = scanner / "wasabi2_opencoordinator"
    write_month(pool, MARCH, {})
    write_month(pool, APRIL, {"a": tx("2025-04-04 10:00:00.000", leaves=((1, None), (2, "-3.0")))})
    document = explorer_output.flow_document(pool)
    assert document["months"] == [MARCH, APRIL]
    assert document["rows"][0]["month"] == 1
    assert document["rows"][0]["leaves"] == [(1, None), (2, -3.0)]


def test_output_holds_the_static_site_of_every_coordinator(scanner: Path, tmp_path: Path) -> None:
    html = tmp_path / "explorer-html"
    (html / "data/wasabi2_opencoordinator/images").mkdir(parents=True)
    (html / "data/catalog.json").write_text("{}")
    (html / f"data/wasabi2_opencoordinator/{MARCH}.json").write_text('{"v": 1}')
    (html / "data/wasabi2_opencoordinator/images/x.png").write_bytes(b"png")
    out = tmp_path / "out"
    explorer_output.build_output(scanner, out, html)
    names = set(explorer_output.files(out))
    assert f"all/data/wasabi2_opencoordinator/{MARCH}.json.gz" in names
    assert "all/catalog.json.gz" in names
    assert not any(name.startswith("all-fins/") or name.endswith(".png.gz") for name in names)


def test_changes_upload_only_new_content() -> None:
    previous = {
        "schema_version": explorer_output.MANIFEST_SCHEMA,
        "files": {"same": {"size": 1, "sha256": "a"}, "changed": {"size": 1, "sha256": "b"}, "gone": {"size": 1, "sha256": "c"}},
    }
    current = {"same": {"size": 1, "sha256": "a"}, "changed": {"size": 1, "sha256": "x"}, "new": {"size": 1, "sha256": "n"}}
    assert explorer_output.changes(previous, current) == (["changed", "new"], ["gone"])
    # Without a manifest of this schema everything is uploaded again.
    assert explorer_output.changes({}, current)[0] == ["same", "changed", "new"]


def test_upload_commands_quote_paths_with_spaces(tmp_path: Path) -> None:
    name = f"data/pool/{MARCH}/coinjoin_tx_info.json.gz"
    commands = list(explorer_output.iter_commands([name], ["data/old.gz"], tmp_path, "s3://b/explorer"))
    assert commands == [f'cp "{tmp_path / name}" "s3://b/explorer/{name}"', 'rm "s3://b/explorer/data/old.gz"']


def test_prepare_scanner_puts_curated_inputs_where_coinjoin_analysis_reads_them(scanner: Path, tmp_path: Path) -> None:
    curated = tmp_path / "curated"
    for protocol in ("wasabi1", "wasabi2", "whirlpool", "joinmarket"):
        (curated / protocol).mkdir(parents=True)
        (curated / protocol / "false_cjtxs.json").write_text("{}")
    (curated / "wasabi2" / "txid_coord.json").write_text("{}")
    (scanner / "Wasabi2CoinJoins.txt.json").write_text("stale")
    explorer_output.prepare_scanner(scanner, curated)
    assert (scanner / "joinmarket_all" / "false_cjtxs.json").is_file()
    assert (scanner / "wasabi2_others" / "txid_coord.json").is_file()
    assert (scanner / "wasabi2_others" / "false_cjtxs.json").is_file()
    assert not (scanner / "Wasabi2CoinJoins.txt.json").exists()


def test_wasabi_filters_reach_late_created_pools_curves_and_explorer(tmp_path: Path) -> None:
    scanner, curated = tmp_path / "Scanner", tmp_path / "curated"
    staging, out = tmp_path / "staging", tmp_path / "out"
    scanner.mkdir()
    (curated / "wasabi2").mkdir(parents=True)
    (curated / "wasabi2" / "txid_coord.json").write_text("{}")
    shared = {"manual": ["protocol"], "stdenom_rbf_notap_onechange": ["candidate"]}
    (curated / "wasabi2" / "false_cjtxs.json").write_text(json.dumps(shared))
    explorer_output.prepare_scanner(scanner, curated)
    (scanner / "wasabi2_others" / "false_cjtxs.json.extra").write_text('{"manual":["other"]}')
    zk, kruw = scanner / "wasabi2_zksnacks", scanner / "wasabi2_kruw"
    candidate = scanner / "wasabi2_unknown_stdenom_rbf_notap_onechange"
    assert not zk.exists()
    row = tx("2025-03-07 10:00:00.000", enter=100)
    write_month(zk, MARCH, dict.fromkeys(["protocol", "other", "kept"], row))
    write_month(kruw, MARCH, dict.fromkeys(["local", "supplement", "second"], row))
    (kruw / "false_cjtxs.json").write_text('{"manual":["local","protocol"]}')
    (kruw / "false_cjtxs.json.extra").write_text('{"manual":["supplement"]}')
    write_month(candidate, MARCH, {"candidate": row, "protocol": row})
    (candidate / "false_cjtxs.json").write_text('{"manual":["protocol"]}')

    explorer_output.stage_for_explorer(scanner, staging)
    explorer_output.build_output(scanner, out, None)

    for pool, kept, excluded in (
        (zk, "kept", {"protocol", "other", "candidate"}),
        (kruw, "second", {"protocol", "other", "candidate", "local", "supplement"}),
        (candidate, "candidate", {"protocol"}),
    ):
        assert [row["txid"] for row in explorer_output.coordinator_rows(pool)] == [kept]
        assert [row["txid"] for row in explorer_output.coordinator_rows(staging / pool.name)] == [kept]
        for folder in (staging / pool.name, out / "data" / pool.name):
            groups = json.loads((folder / "false_cjtxs.json").read_text())
            assert {txid for group in groups.values() for txid in group} == excluded
            assert len(groups["manual"]) == len(set(groups["manual"]))
        path = out / "flows" / f"{pool.name}.json.gz"
        rows = json.loads(gzip.decompress(path.read_bytes()))["rows"]
        assert [(row["txid"], row["inflow"]) for row in rows] == [(kept, 100)]
    assert not (zk / "false_cjtxs.json").exists()
    assert json.loads((kruw / "false_cjtxs.json").read_text()) == {"manual": ["local", "protocol"]}


def test_intervals_end_at_the_newest_coinjoin_of_the_dumplings_files(tmp_path: Path) -> None:
    (tmp_path / "WasabiCoinJoins.txt").write_text("a:::x:::y:::1500000000:::z\nb:::x:::y:::1600000000:::z\n")
    (tmp_path / "Wasabi2CoinJoins.txt").write_text("c:::x:::y:::1660867286:::z\n")
    (tmp_path / "SamouraiCoinJoins.txt").write_text("")
    assert explorer_output.stop_date(tmp_path) == "2022-08-19 00:01:26.000"
    assert explorer_output.parse_options(["5M"], "2022-08-19 00:01:26.000") == (
        " --env_vars \"MIX_IDS=['5M'];interval_stop_date=2022-08-19 00:01:26.000\""
    )
    assert explorer_output.parse_options(None, None) == ""
    assert explorer_output.stop_date(tmp_path / "missing") is None


def test_non_wasabi_explorer_order_follows_block_time(scanner: Path) -> None:
    rows = explorer_output.flow_document(scanner / "whirlpool_5M")["rows"]
    assert [(row["txid"], row["position"]) for row in rows] == [("early", 0), ("late", 1)]
