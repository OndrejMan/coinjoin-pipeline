"""The end-to-end liquidity checks accept a sound run and name what is wrong otherwise."""

import argparse
import csv
import json

import pytest

from exporters.liquidity import save_liquidity_dataset
from support import check_liquidity

AGREEING = {"inputs:MIX_ENTER->MIX_ENTER": 2, "outputs:MIX_LEAVE->MIX_LEAVE": 1, "outputs:MIX_STAY->MIX_STAY": 1}


def options(**flags):
    return argparse.Namespace(
        require_blocksci=flags.get("blocksci", False),
        require_postmix=flags.get("postmix", False),
        exact_baseline=flags.get("exact", False),
    )


def write_run(path, liquidity, coinjoins=1):
    path.mkdir(parents=True, exist_ok=True)
    report = {
        "run": {"id": path.name, "coinjoin_type": "wasabi2"},
        "transactions": {"cj": {"coinjoin_analysis": {}}},
        "detector_evaluations": {
            "coinjoin_analysis": {
                "false_positive_txids": [],
                "false_negative_txids": [],
                "out_of_scope_detected_txids": [],
            }
        },
        "liquidity_evaluation": liquidity,
    }
    (path / "unified_report.json").write_text(json.dumps(report))

    def item(index, event, value):
        return {
            "index": str(index),
            "wallet": "wallet-000",
            "value": value,
            "event": event,
            "observed_event": event,
            "blocksci_event": event,
        }

    tx = {
        "index": 0,
        "txid": "cj",
        "block_height": 123,
        "inputs": [item(0, "MIX_ENTER", 600), item(1, "MIX_ENTER", 400)],
        "outputs": [
            dict(item(0, "MIX_LEAVE", 400), spent_by="spent", spend_distance_coinjoins=0),
            dict(item(1, "MIX_STAY", 500), is_standard_denom=False),
        ],
    }
    save_liquidity_dataset(path, {"run_id": path.name, "coinjoin_type": "wasabi2", "coinjoins": [tx] * coinjoins})
    return path


def sound_liquidity():
    return {
        "available": True,
        "coinjoins": 1,
        "ground_truth": {"entered_sats": 1000, "left_sats": 400},
        "observed": {"entered_sats": 1000, "left_sats": 400},
        "interim_max_abs_difference_sats": 0,
        "classification_agreement": {
            "classified": 4,
            "agreeing": 4,
            "agreement_rate": 1.0,
            "confusion": dict(AGREEING),
        },
        "postmix_spends": {"scheduled": 2, "by_status": {"sent": 2}, "confirmed_postmix": 2},
        "blocksci": {
            "available": True,
            "left_sats": 400,
            "classification_agreement": {
                "classified": 4,
                "agreeing": 4,
                "agreement_rate": 1.0,
                "confusion": dict(AGREEING),
            },
        },
    }


def test_a_sound_postmix_run_passes_every_check(tmp_path):
    run = write_run(tmp_path, sound_liquidity())

    summary = check_liquidity.check(run, options(blocksci=True, postmix=True, exact=True))

    assert "1 coinjoins, 4 events" in summary
    assert "BlockSci agreement=1.0" in summary


@pytest.mark.parametrize(
    ("change", "flags", "message"),
    [
        (lambda liq: liq.update(available=False, reason="no labels"), {}, "evaluation unavailable: 'no labels'"),
        (lambda liq: liq["ground_truth"].update(entered_sats=0), {}, "no coinjoin inflow"),
        (lambda liq: liq["classification_agreement"].update(classified=5), {}, "4 rows, report classified 5"),
        (lambda liq: liq["classification_agreement"].update(agreeing=3), {}, "observed_event classification counts"),
        (
            lambda liq: liq["blocksci"]["classification_agreement"].update(agreement_rate=0.1),
            {},
            "blocksci_event agreement rate",
        ),
        (lambda liq: liq.pop("blocksci"), {"blocksci": True}, "exporter predates BlockSci liquidity"),
        (
            lambda liq: liq["blocksci"].update(available=False, reason="rebuild BlockSci"),
            {"blocksci": True},
            "BlockSci classification unavailable: 'rebuild BlockSci'",
        ),
        (
            lambda liq: liq["classification_agreement"].update(
                agreement_rate=0.75, confusion={**AGREEING, "outputs:MIX_REMIX->MIX_STAY": 1}
            ),
            {"exact": True},
            "{'outputs:MIX_REMIX->MIX_STAY': 1}",
        ),
        (lambda liq: liq.update(interim_max_abs_difference_sats=7), {"exact": True}, "differs by 7 sats"),
        (lambda liq: liq["postmix_spends"]["by_status"].update(sent=1, failed=1), {"postmix": True}, "was sent"),
        (lambda liq: liq["postmix_spends"].update(confirmed_postmix=1), {"postmix": True}, "only 1 of 2 spends"),
        (lambda liq: liq["observed"].update(left_sats=0), {"postmix": True}, "coinjoin-analysis classified no output"),
        (
            lambda liq: liq["blocksci"].update(left_sats=0),
            {"postmix": True, "blocksci": True},
            "BlockSci classified no output",
        ),
    ],
)
def test_each_broken_invariant_fails_with_its_reason(tmp_path, change, flags, message):
    liquidity = sound_liquidity()
    change(liquidity)
    run = write_run(tmp_path, liquidity)

    with pytest.raises(SystemExit, match="FAIL: liquidity") as failure:
        check_liquidity.check(run, options(**flags))

    assert message in str(failure.value)


def test_a_dataset_that_does_not_match_the_report_fails(tmp_path):
    run = write_run(tmp_path, sound_liquidity(), coinjoins=2)

    with pytest.raises(SystemExit, match="dataset has 2 coinjoins, report 1"):
        check_liquidity.check(run, options())


def test_a_missing_dataset_fails(tmp_path):
    run = write_run(tmp_path, sound_liquidity())
    (run / "liquidity_dataset.json").unlink()

    with pytest.raises(SystemExit, match="missing or empty"):
        check_liquidity.check(run, options())


def test_dataset_and_csv_must_also_match_the_exported_coins_when_present(tmp_path):
    run = write_run(tmp_path, sound_liquidity())
    tx = json.loads((run / "liquidity_dataset.json").read_bytes())["coinjoins"][0]
    for side in ("inputs", "outputs"):
        for item in tx[side]:
            item["wallet_name"] = item.pop("wallet")
    tx["is_coinjoin"] = True
    export = run / "emulator_data.json"
    emulator = {"run_id": run.name, "transactions": {"cj": tx}}
    export.write_text(json.dumps(emulator))
    assert check_liquidity.check(run, options())
    tx["inputs"][0]["value"] += 1
    export.write_text(json.dumps(emulator))
    with pytest.raises(SystemExit, match="dataset inputs differ from emulator"):
        check_liquidity.check(run, options())


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d.update(run_id="unrelated"),
        lambda d: d.update(coinjoin_type="joinmarket"),
        lambda d: d["coinjoins"][0].update(txid="unexpected"),
        lambda d: d["coinjoins"][0]["outputs"][0].update(wallet="different"),
    ],
)
def test_unrelated_dataset_with_identical_counts_fails(tmp_path, change):
    run = write_run(tmp_path, sound_liquidity())
    path = run / "liquidity_dataset.json"
    data = json.loads(path.read_bytes())
    change(data)
    path.write_text(json.dumps(data))
    with pytest.raises(SystemExit, match="FAIL: liquidity"):
        check_liquidity.check(run, options())


@pytest.mark.parametrize(
    "column", ["txid", "block_height", "value_sats", "event", "blocksci_event", "io_index", "wallet"]
)
def test_event_content_matters_even_at_the_right_row_count(tmp_path, column):
    run = write_run(tmp_path, sound_liquidity())
    path = run / "liquidity_events.csv"
    with path.open(newline="") as file:
        rows = list(csv.reader(file))
    rows[1][rows[0].index(column)] = "unexpected"
    with path.open("w", newline="") as file:
        csv.writer(file).writerows(rows)
    with pytest.raises(SystemExit, match="liquidity_events.csv row 2"):
        check_liquidity.check(run, options())


def test_unrelated_csv_with_the_right_row_count_fails(tmp_path):
    run = write_run(tmp_path, sound_liquidity())
    (run / "liquidity_events.csv").write_text("invalid\n" + "dummy\n" * 4)
    with pytest.raises(SystemExit, match="liquidity_events.csv row"):
        check_liquidity.check(run, options())
