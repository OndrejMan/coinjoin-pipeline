#!/usr/bin/env python3
"""One comparable line per CoinJoin of an analyzer version: its txid and a digest of every coin.

``version_comparison`` reads these lines. Over mainnet the job of a coinjoin-analysis version
runs this file in that version's image, next to its output of several gigabytes, and publishes
only the lines. Standard library only, apart from the orjson coinjoin-analysis brings itself.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
from collections.abc import Collection, Iterable, Iterator, Mapping
from pathlib import Path
from typing import NamedTuple


ROWS_SUFFIX = ".tsv.gz"
BLOCKSCI_PROTOCOLS = ("wasabi1", "wasabi2", "whirlpool", "ashigaru", "joinmarket")
#: The Scanner files that list CoinJoins, and the protocol each stands for (as node.dumplings_jobs has it).
SCANNER_FILES = (
    ("Wasabi2CoinJoins.txt", "wasabi2"),
    ("WasabiCoinJoins.txt", "wasabi1"),
    ("SamouraiCoinJoins.txt", "whirlpool"),
    ("OtherCoinJoins.txt", "other"),
)


class Row(NamedTuple):
    """One CoinJoin as one version of an analyzer sees it."""

    # Over every coin and how the version classified it; equal digests mean an equal classification.
    digest: str
    # Satoshis per kind of coin, to show how two digests differ: "input:MIX_ENTER=5;output:…".
    summary: str = ""
    false_positive: bool = False
    coordinator: str = ""


def coin_row(sides: Mapping[str, Iterable[tuple[str, int, object, object]]]) -> Row:
    """The row of a CoinJoin whose coins are (index, satoshis, classification, wallet) below inputs and outputs."""
    digest = hashlib.sha256()
    totals: dict[str, int] = {}
    for side in ("inputs", "outputs"):
        for index, value, event, wallet in sides[side]:
            kind = f"{side[:-1]}:{event or 'unclassified'}"
            totals[kind] = totals.get(kind, 0) + value
            digest.update(f"{side} {index} {value} {event} {wallet}\n".encode())
    return Row(digest.hexdigest()[:24], ";".join(f"{kind}={value}" for kind, value in sorted(totals.items())))


def analysis_row(transaction: dict) -> Row:
    """The row of one CoinJoin in coinjoin-analysis' coinjoin_tx_info.json."""

    def coins(side: str) -> Iterator[tuple[str, int, object, object]]:
        for index in sorted(transaction[side], key=int):
            coin = transaction[side][index]
            yield index, coin["value"], coin.get("mix_event_type"), coin.get("wallet_name")

    return coin_row({side: coins(side) for side in ("inputs", "outputs")})


def load_coinjoins(path: Path) -> dict:
    """The CoinJoins of a coinjoin_tx_info.json; orjson holds a whole mainnet protocol in far less memory."""
    try:
        import orjson  # type: ignore[import-not-found]

        data = orjson.loads(path.read_bytes())
    except ImportError:
        data = json.loads(path.read_text(encoding="utf-8"))
    return data["coinjoins"]


def grouped_txids(path: Path | None) -> dict[str, str]:
    """txid -> group of a coinjoin-analysis ``{group: [txid]}`` file; empty when there is none."""
    if path is None or not path.is_file():
        return {}
    return {txid: group for group, txids in json.loads(path.read_text(encoding="utf-8")).items() for txid in txids}


def analysis_rows(path: Path, false_positives: Path | None = None, coordinators: Path | None = None) -> dict[str, Row]:
    false, coordinator = grouped_txids(false_positives), grouped_txids(coordinators)
    return {
        txid: analysis_row(transaction)._replace(
            false_positive=txid in false, coordinator=coordinator.get(txid, "")
        )
        for txid, transaction in load_coinjoins(path).items()
    }


def scanner_rows(path: Path, excluded_blocks: Collection[str]) -> dict[str, Row]:
    """The CoinJoins a Dumplings list names outside the excluded blocks.

    A line is txid:::block hash:::position in the block:::time:::…; it does not hold the height.
    """
    rows = {}
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            parts = line.split(":::", 2)
            if len(parts) == 3 and parts[1] not in excluded_blocks:
                rows[parts[0]] = Row("")
    return rows


def save_rows(rows: Mapping[str, Row], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", compresslevel=3, encoding="utf-8") as handle:
        for txid in sorted(rows):
            row = rows[txid]
            handle.write("\t".join((txid, row.digest, row.summary, str(int(row.false_positive)), row.coordinator)))
            handle.write("\n")


def load_rows(path: Path) -> dict[str, Row]:
    with gzip.open(path, "rt", encoding="utf-8") as handle:
        rows = {}
        for line in handle:
            txid, digest, summary, false_positive, coordinator = line.rstrip("\n").split("\t")
            rows[txid] = Row(digest, summary, false_positive == "1", coordinator)
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    kinds = parser.add_subparsers(dest="kind", required=True)
    analysis = kinds.add_parser("analysis", help="one protocol of coinjoin-analysis")
    analysis.add_argument("source", type=Path, help="coinjoin_tx_info.json")
    analysis.add_argument("target", type=Path, help="the .tsv.gz to write")
    analysis.add_argument("--false-positives", type=Path, help="the version's false_cjtxs.json")
    analysis.add_argument("--coordinators", type=Path, help="the version's coordinator -> txids JSON")
    dumplings = kinds.add_parser("dumplings", help="every protocol of a Dumplings Scanner/")
    dumplings.add_argument("source", type=Path, help="Scanner/")
    dumplings.add_argument("target", type=Path, help="the directory of the <protocol>.tsv.gz files")
    dumplings.add_argument(
        "--exclude-blocks", type=Path, help="a file of block hashes, one per line, whose CoinJoins are left out"
    )
    args = parser.parse_args(argv)
    if args.kind == "analysis":
        rows = analysis_rows(args.source, args.false_positives, args.coordinators)
        save_rows(rows, args.target)
        print(f"{args.target.name}: {len(rows)} CoinJoins")
        return 0
    excluded = frozenset(args.exclude_blocks.read_text().split()) if args.exclude_blocks else frozenset()
    for name, protocol in SCANNER_FILES:
        rows = scanner_rows(args.source / name, excluded)
        save_rows(rows, args.target / f"{protocol}{ROWS_SUFFIX}")
        print(f"{protocol}: {len(rows)} CoinJoins")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
