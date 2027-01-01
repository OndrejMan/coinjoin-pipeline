#!/usr/bin/env python3
"""End-to-end checks of the liquidity evaluation a full run wrote next to its report.

    check_liquidity.py <report-dir> [--require-blocksci] [--require-postmix] [--exact-baseline]

<report-dir> holds unified_report.json, liquidity_dataset.json and
liquidity_events.csv (coinjoinPipeline_data/ of a run, or a download of it).
Every run must have an available evaluation with fresh inflow and a dataset
that matches the report. The options add what a scenario or image mode makes
certain:

  --require-blocksci  BlockSci classified its detected CoinJoins (needs a BlockSci
                      image with classify_coinjoin_mix_events).
  --require-postmix   the scenario scheduled postmix spends: each was sent and
                      confirmed, and value left the mix in the ground truth and
                      in every analyzer.
  --exact-baseline    coinjoin-analysis classified every input and output as
                      the ground truth did, so both liquidity curves coincide.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

EVENT_FIELDS = (
    "wallet",
    "event",
    "observed_event",
    "blocksci_event",
    "spent_by",
    "spend_distance_coinjoins",
    "is_standard_denom",
    "output_value_frequency",
    "is_repeated_output_value",
    "is_wasabi2_denomination",
)


def fail(message: str) -> None:
    raise SystemExit(f"FAIL: liquidity: {message}")


def load(path: Path) -> dict:
    if not path.is_file() or path.stat().st_size == 0:
        fail(f"missing or empty {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def check_dataset(report: dict, dataset: dict, report_dir: Path) -> None:
    run = report["run"]
    if dataset.get("run_id") != run["id"] or dataset.get("coinjoin_type") != run["coinjoin_type"]:
        fail("dataset run ID or CoinJoin type differs from the report")
    # A report-only download may lack emulator_data.json. Recover labelled IDs from
    # the baseline detections and both kinds of errors, including missed rounds.
    scores = report["detector_evaluations"]["coinjoin_analysis"]
    detected = {txid for txid, row in report["transactions"].items() if row["coinjoin_analysis"] is not None}
    expected = detected - set(scores["false_positive_txids"]) - set(scores["out_of_scope_detected_txids"])
    expected.update(scores["false_negative_txids"])
    rounds = dataset["coinjoins"]
    if len(rounds) != len(expected) or {tx["txid"] for tx in rounds} != expected:
        fail("dataset TXIDs differ from labelled CoinJoins")
    export = report_dir / "emulator_data.json"
    if not export.exists():
        return
    emulator = load(export)
    if emulator["run_id"] != run["id"]:
        fail("emulator and liquidity run IDs differ")
    labelled = {k: tx for k, tx in emulator["transactions"].items() if tx["is_coinjoin"] is True}
    if expected != labelled.keys():
        fail("dataset TXIDs differ from emulator labels")
    for tx in rounds:
        txid = tx["txid"]
        source = labelled[txid]
        if tx["block_height"] != source["block_height"]:
            fail(f"{txid}: wrong block height")
        for side in ("inputs", "outputs"):
            if len(tx[side]) != len(source[side]):
                fail(f"{txid}: wrong number of {side}")
            for item, original in zip(tx[side], source[side]):
                fields = ("prev_txid", "prev_vout") if side == "inputs" else ("address",)
                if item.get("wallet") != original.get("wallet_name") or any(
                    item.get(key) != original.get(key) for key in ("index", "value", *fields)
                ):
                    fail(f"{txid}: dataset {side} differ from emulator export")


def check_agreement(rounds: list[dict], field: str, agreement: dict) -> int:
    confusion: Counter[str] = Counter()
    agreeing = 0
    for tx in rounds:
        for side in ("inputs", "outputs"):
            for item in tx[side]:
                observed = item.get(field) or "missing"
                confusion[f"{side}:{item['event']}->{observed}"] += 1
                agreeing += item["event"] == observed
    total = sum(confusion.values())
    if total != agreement.get("classified"):
        fail(f"{field} has {total} rows, report classified {agreement.get('classified')!r}")
    if not total or confusion != agreement["confusion"] or agreeing != agreement["agreeing"]:
        fail(f"{field} classification counts differ from the report")
    if round(agreeing / total, 6) != agreement["agreement_rate"]:
        fail(f"{field} agreement rate differs from the report")
    return total


def check_events(path: Path, rounds: list[dict]) -> None:
    """Compare every CSV field with its JSON event, including zero, False and missing values."""
    rows = 0
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file, strict=True)
        for index, tx in enumerate(rounds):
            if tx["index"] != index:
                fail(f"wrong coinjoin index at {index}")
            for side in ("inputs", "outputs"):
                for position, item in enumerate(tx[side]):
                    if str(item["index"]) != str(position):
                        fail(f"{tx['txid']}: wrong {side} index at {position}")
                    fields = {
                        "coinjoin_index": index,
                        "txid": tx["txid"],
                        "block_height": tx["block_height"],
                        "side": side[:-1],
                        "io_index": position,
                        "value_sats": item["value"],
                        **{key: item.get(key) for key in EVENT_FIELDS},
                    }
                    expected = {key: "" if value is None else str(value) for key, value in fields.items()}
                    row = next(reader, None)
                    if row != expected or len(reader.fieldnames or []) != len(expected):
                        fail(f"liquidity_events.csv row {rows + 2} differs from {tx['txid']} {side}[{position}]")
                    rows += 1
        if next(reader, None) is not None:
            fail("extra rows in liquidity_events.csv")


def check(report_dir: Path, args: argparse.Namespace) -> str:
    report = load(report_dir / "unified_report.json")
    liquidity = report.get("liquidity_evaluation")
    if not isinstance(liquidity, dict):
        fail("unified_report.json has no liquidity_evaluation section")
    if liquidity.get("available") is not True:
        fail(f"evaluation unavailable: {liquidity.get('reason')!r}")
    ground_truth = liquidity.get("ground_truth") or {}
    if not liquidity.get("coinjoins") or not ground_truth.get("entered_sats"):
        fail(f"no coinjoin inflow in the ground truth: {liquidity.get('coinjoins')!r} coinjoins, {ground_truth!r}")

    dataset = load(report_dir / "liquidity_dataset.json")
    if len(dataset.get("coinjoins") or []) != liquidity["coinjoins"]:
        fail(f"dataset has {len(dataset.get('coinjoins') or [])} coinjoins, report {liquidity['coinjoins']}")
    check_dataset(report, dataset, report_dir)
    events_path = report_dir / "liquidity_events.csv"
    if not events_path.is_file():
        fail(f"missing {events_path}")
    agreement = liquidity.get("classification_agreement") or {}

    analyzers = {"coinjoin-analysis": liquidity.get("observed") or {}}
    blocksci = liquidity.get("blocksci")
    if args.require_blocksci:
        if not isinstance(blocksci, dict):
            fail("no BlockSci classification (exporter predates BlockSci liquidity)")
        if blocksci.get("available") is not True:
            fail(f"BlockSci classification unavailable: {blocksci.get('reason')!r}")
        analyzers["BlockSci"] = blocksci

    if args.exact_baseline:
        if agreement.get("agreement_rate") != 1.0:
            disagreements = {
                key: count
                for key, count in (agreement.get("confusion") or {}).items()
                if key.split(":", 1)[1].split("->")[0] != key.split("->")[1]
            }
            fail(f"coinjoin-analysis disagrees with the ground truth: {disagreements}")
        if liquidity.get("interim_max_abs_difference_sats") != 0:
            fail(f"coinjoin-analysis curve differs by {liquidity.get('interim_max_abs_difference_sats')} sats")

    if args.require_postmix:
        spends = liquidity.get("postmix_spends") or {}
        statuses = spends.get("by_status") or {}
        scheduled = spends.get("scheduled") or 0
        if not scheduled or statuses.get("sent") != scheduled:
            fail(f"not every scheduled postmix spend was sent: {spends!r}")
        if spends.get("confirmed_postmix") != scheduled:
            fail(
                f"only {spends.get('confirmed_postmix')!r} of {scheduled} spends confirmed as spends of coinjoin outputs"
            )
        if not ground_truth.get("left_sats"):
            fail("no value left the mix in the ground truth")
        for name, section in analyzers.items():
            if not section.get("left_sats"):
                fail(f"{name} classified no output as MIX_LEAVE")

    check_events(events_path, dataset["coinjoins"])
    rows = check_agreement(dataset["coinjoins"], "observed_event", agreement)
    summary = (
        f"{liquidity['coinjoins']} coinjoins, {rows} events, "
        f"entered={ground_truth.get('entered_sats')} left={ground_truth.get('left_sats')}, "
        f"coinjoin-analysis agreement={agreement.get('agreement_rate')}"
    )
    if isinstance(blocksci, dict) and blocksci.get("available"):
        check_agreement(dataset["coinjoins"], "blocksci_event", blocksci["classification_agreement"])
        summary += f", BlockSci agreement={(blocksci.get('classification_agreement') or {}).get('agreement_rate')}"
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("report_dir", type=Path)
    parser.add_argument("--require-blocksci", action="store_true")
    parser.add_argument("--require-postmix", action="store_true")
    parser.add_argument("--exact-baseline", action="store_true")
    args = parser.parse_args()
    try:
        summary = check(args.report_dir, args)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, csv.Error) as error:
        fail(f"missing or invalid artifact: {error}")
    print(f"PASS: liquidity: {summary}")


if __name__ == "__main__":
    sys.exit(main())
