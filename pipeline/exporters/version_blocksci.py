#!/usr/bin/env python3
"""One comparable line per CoinJoin a BlockSci version detects in a mainnet index.

A version's job of compare-versions runs this in that version's image. Every protocol BlockSci
detects is scanned, and each coin gets the liquidity event BlockSci gives it among the rounds
of its protocol. The detectors run over the whole chain; nothing here holds it in memory.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exporters.artifact_paths import BLOCKSCI_CONFIG_FILE, VERSION_ROWS_DIR
from exporters.blocksci_export.detector import (
    BLOCKSCI_IMPORT_ERROR,
    blocksci,
    coinjoins_by_property,
    filter_raw_coinjoin_txes,
)
from exporters.common import save_json
from exporters.parameters import Detector
from exporters.verify_chain import verify_tip
from exporters.version_rows import BLOCKSCI_PROTOCOLS, ROWS_SUFFIX, Row, coin_row, save_rows


def transaction_row(tx, events) -> Row:
    """A detected CoinJoin, its coins with the event BlockSci gave them."""

    def coins(side: str):
        values = getattr(tx, side)
        if len(values) != len(events[side]):
            raise ValueError(f"Incomplete liquidity events for {tx.hash} {side}")
        for position, (coin, event) in enumerate(zip(values, events[side])):
            yield str(position), int(coin.value), event.name, None

    return coin_row({side: coins(side) for side in ("inputs", "outputs")})


def classifies_coins(chain) -> bool:
    """Whether this BlockSci knows liquidity events; the upstream one does not."""
    return hasattr(chain, "classify_coinjoin_mix_events")


def protocol_rows(chain, protocol: str, min_input_count: int | None) -> dict[str, Row] | None:
    """None only when the detector explicitly rejects the protocol in this BlockSci build."""
    try:
        rounds = list(filter_raw_coinjoin_txes(chain, Detector(protocol, min_input_count), (0, len(chain))))
    except ValueError as error:
        if str(error) == "unknown protocol" or str(error).startswith(f"unknown coinjoin_type '{protocol}'"):
            return None
        raise
    return classified_rows(chain, protocol, rounds)


def classified_rows(chain, protocol: str, rounds: list) -> dict[str, Row]:
    if not rounds:
        return {}
    if not classifies_coins(chain):
        return {str(tx.hash): Row("") for tx in rounds}
    classified = chain.classify_coinjoin_mix_events(rounds)
    rows = {str(tx.hash): transaction_row(tx, events) for tx, events in classified.items()}
    if rows.keys() != {str(tx.hash) for tx in rounds}:
        raise ValueError(f"Incomplete liquidity classification for {protocol}")
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--max-block", type=int, help="the last block to look at; by default the index's")
    parser.add_argument("--expected-block-hash", help="required hash of the block at --max-block")
    parser.add_argument("--min-input-count", type=int, help="the smallest Wasabi 2 round")
    args = parser.parse_args(argv)
    if args.expected_block_hash is not None and args.max_block is None:
        parser.error("--expected-block-hash requires --max-block")
    if blocksci is None:
        raise RuntimeError("BlockSci Python module is required") from BLOCKSCI_IMPORT_ERROR
    config = str(args.run_dir / BLOCKSCI_CONFIG_FILE)
    chain = blocksci.Blockchain(config) if args.max_block is None else blocksci.Blockchain(config, args.max_block + 1)
    height = len(chain) - 1 if args.max_block is None else args.max_block
    tip_hash = verify_tip(chain, height, args.expected_block_hash)
    output = args.run_dir / VERSION_ROWS_DIR
    notes = []
    detectors = [Detector(name, args.min_input_count if name == "wasabi2" else None) for name in BLOCKSCI_PROTOCOLS]
    # Upstream has only per-transaction properties. Avoid five traversals of the mainnet index.
    by_protocol: dict[str, list] | None = None
    if not hasattr(chain, "filter_coinjoin_txes_raw"):
        by_protocol = {name: [] for name in BLOCKSCI_PROTOCOLS}
        for name, tx in coinjoins_by_property(chain, detectors, (0, len(chain))):
            by_protocol[name].append(tx)
    for detector in detectors:
        protocol = detector.coinjoin_type
        rows = (
            classified_rows(chain, protocol, by_protocol.pop(protocol))
            if by_protocol is not None
            else protocol_rows(chain, protocol, detector.min_input_count)
        )
        if rows is None:
            notes.append(f"{protocol}: unknown protocol")
            rows = {}
        save_rows(rows, output / f"{protocol}{ROWS_SUFFIX}")
        print(f"{protocol}: {len(rows)} CoinJoins", flush=True)
    record = {
        "input": {"height": height, "hash": tip_hash},
        "lacks": [] if classifies_coins(chain) else ["coins"],
        "notes": notes,
    }
    save_json(output / "version.json", record)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
