"""The explorer side of the mainnet Dumplings baseline: coinjoin-analysis output for CoinJoin
Explorer, compact per-transaction flows and the manifest of the incremental upload.

``analyzer_jobs.dumplings_baseline`` runs coinjoin-analysis in its image and calls these functions
on the PBS node. Standard library only and Python 3.8 syntax, like every module a stage job ships.
"""

from __future__ import annotations

import bisect
import gzip
import hashlib
import json
import os
import re
import shutil
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple

# coinjoin-analysis steps in order: the Wasabi 2 step corrects inputs that came from Wasabi 1,
# so Wasabi 1 comes first, and coordinators are detected and split only after Wasabi 2.
PARSE_STEPS = (
    ("ww1", "process_dumplings"),
    ("sw", "process_dumplings"),
    ("jm", "process_dumplings"),
    ("ww2", "process_dumplings"),
    ("ww2", "detect_coordinators"),
    ("ww2", "split_coordinators"),
)
# The Dumplings file each --cjtype reads; a protocol without coinjoins yet is skipped.
PROTOCOL_INPUTS = {"ww1": "WasabiCoinJoins.txt", "sw": "SamouraiCoinJoins.txt", "jm": "OtherCoinJoins.txt",
                   "ww2": "Wasabi2CoinJoins.txt"}
# Run in the coinjoin-analysis image: the Whirlpool pools whose funding coinjoins the Scanner holds.
# whirlpool_extract_pool indexes them unconditionally, so a pool that started later (Ashigaru,
# 2025) must be left out of MIX_IDS or the whole step fails.
WHIRLPOOL_POOLS = (
    "import json; "
    "from cj_process.cj_consts import WHIRLPOOL_FUNDING_TXS as F, WHIRLPOOL_POOL_SIZES as S; "
    "text = open('/work/dumplings/Scanner/SamouraiCoinJoins.txt').read(); "
    "print(json.dumps([n for n, size in S.items() if all(t in text for t in F[size]['funding_txs'])]))"
)
# Scanner/ directory -> the image's curated data/<protocol>/ directory it reads from.
CURATED = {"wasabi1": "wasabi1", "wasabi2": "wasabi2", "whirlpool": "whirlpool", "joinmarket_all": "joinmarket"}
CURATED_FILES = ("false_cjtxs.json", "fee_rates.json")
# Known Wasabi 2 coordinators that detect_coordinators expands; it reads them from wasabi2_others/.
COORDINATOR_SEED = ("wasabi2", "txid_coord.json", "wasabi2_others")
# The whole-protocol files the BlockSci comparison reads as its Dumplings baseline.
BASELINES = ("wasabi2", "joinmarket_all")
# coinjoin-analysis orders only Wasabi 2 by relative_order (SORT_COINJOINS_BY_RELATIVE_ORDER);
# it is the depth of the remix chain, not time, so the others are ordered by block time.
RELATIVE_ORDER_POOLS = re.compile(r"wasabi2(_.*)?")
MONTH = re.compile(r"\d{4}-\d{2}-01 00-00-00--\d{4}-\d{2}-01 00-00-00_unknown-static-100-1utxo")
FRIENDS = ("MIX_REMIX_FRIENDS", "MIX_REMIX_FRIENDS_WW1")
POOL_EVENTS = {
    "MIX_REMIX_FROM_OTHER_COORDINATOR": "MIX_ENTER",
    "MIX_REMIX_TO_OTHER_COORDINATOR": "MIX_LEAVE",
}
FLOW_SCHEMA = "coinjoin-flows-1.0"
CURVE_SCHEMA = "fin-liquidity-1.0"
PAGE_PREFIX = "coinjoin-explorer-offline__"
ALL_DIR = "all"
MANIFEST_SCHEMA = "mainnet-explorer-1.0"


def epoch(value: str) -> float:
    return datetime.strptime(value, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 24), b""):
            digest.update(block)
    return digest.hexdigest()


def gzip_file(source: Path, target: Path) -> None:
    """Without a name or time in the header, the same content always gives the same bytes."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as raw, target.open("wb") as handle:
        with gzip.GzipFile(filename="", mode="wb", compresslevel=6, fileobj=handle, mtime=0) as packed:
            shutil.copyfileobj(raw, packed, 1 << 24)


def gzip_json(value: object, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()
    with target.open("wb") as handle:
        with gzip.GzipFile(filename="", mode="wb", compresslevel=6, fileobj=handle, mtime=0) as packed:
            packed.write(data)


def prepare_scanner(scanner: Path, curated: Path) -> None:
    """Put the image's curated false positives, fee rates and coordinator seed where coinjoin-analysis looks."""
    for directory, protocol in CURATED.items():
        (scanner / directory).mkdir(exist_ok=True)
        for name in CURATED_FILES:
            if (curated / protocol / name).is_file():
                shutil.copyfile(curated / protocol / name, scanner / directory / name)
    protocol, name, directory = COORDINATOR_SEED
    (scanner / directory).mkdir(exist_ok=True)
    shutil.copyfile(curated / protocol / name, scanner / directory / name)
    # detect_coordinators filters wasabi2_others with its false_cjtxs.json and fails without one.
    if (curated / protocol / "false_cjtxs.json").is_file():
        shutil.copyfile(curated / protocol / "false_cjtxs.json", scanner / directory / "false_cjtxs.json")
    # coinjoin-analysis reads <file>.json instead of a Dumplings file and never checks its age.
    for cached in scanner.glob("*.txt.json"):
        cached.unlink()


def has_coinjoins(scanner: Path, cjtype: str) -> bool:
    path = scanner / PROTOCOL_INPUTS[cjtype]
    return path.is_file() and path.stat().st_size > 0


def last_line(path: Path) -> str:
    with path.open("rb") as handle:
        handle.seek(0, os.SEEK_END)
        handle.seek(max(0, handle.tell() - 65536))
        lines = [line for line in handle.read().decode("utf-8", "replace").splitlines() if line.strip()]
    return lines[-1] if lines else ""


def stop_date(scanner: Path) -> str | None:
    """Block time of the newest coinjoin in the Dumplings files, as parse_dumplings compares dates.

    Without it coinjoin-analysis ends its intervals at the time of the run, so a copy at an old
    height gets empty months up to today and the coordinators that started later.
    Dumplings appends in block order and a line's fourth field is its block time.
    """
    times = []
    for name in PROTOCOL_INPUTS.values():
        path = scanner / name
        if path.is_file() and path.stat().st_size > 0:
            parts = last_line(path).split(":::")
            if len(parts) > 3 and parts[3].strip().isdigit():
                times.append(int(parts[3]))
    if not times:
        return None
    return datetime.fromtimestamp(max(times), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def parse_options(pools: list[str] | None, stop: str | None) -> str:
    """The --env_vars option of one parse_dumplings call, or an empty string."""
    items = ([pools_option(pools)] if pools is not None else []) + ([f"interval_stop_date={stop}"] if stop else [])
    return f' --env_vars "{";".join(items)}"' if items else ""


def pools_option(pools: list[str]) -> str:
    """parse_dumplings --env_vars restricting the Whirlpool pools; its values are Python literals."""
    return "MIX_IDS=" + repr([str(pool) for pool in pools])


def months(coordinator: Path) -> list[Path]:
    return sorted(
        path
        for path in coordinator.iterdir()
        if path.is_dir() and MONTH.fullmatch(path.name) and (path / "coinjoin_tx_info.json").is_file()
    )


def coordinators(scanner: Path) -> list[str]:
    """Every directory coinjoin-analysis split into monthly intervals, as CoinJoin Explorer reads them."""
    return sorted(path.name for path in scanner.iterdir() if path.is_dir() and months(path))


def false_positive_files(coordinator: Path) -> list[Path]:
    """Resolve the filters used for rows, Explorer's private copy and the exported months."""
    # The candidate pool has its own filter with the investigated category removed.
    if not coordinator.name.startswith("wasabi2_") or coordinator.name == "wasabi2_unknown_stdenom_rbf_notap_onechange":
        path = coordinator / "false_cjtxs.json"
        return [path] if path.is_file() else []

    scanner = coordinator.parent
    paths = []
    for folder in dict.fromkeys((scanner / "wasabi2", scanner / "wasabi2_others", coordinator)):
        base = folder / "false_cjtxs.json"
        if base.is_file():
            paths.append(base)
            paths.extend(folder.glob("false_cjtxs.json.*"))
    return paths


def false_positive_groups(paths: list[Path]) -> dict[str, set[str]]:
    groups: dict[str, set[str]] = {}
    for path in paths:
        for reason, txids in json.loads(path.read_text()).items():
            groups.setdefault(reason, set()).update(txids)
    return groups


def false_positives(coordinator: Path) -> set[str]:
    groups = false_positive_groups(false_positive_files(coordinator))
    return {txid for group in groups.values() for txid in group}


def export_false_positives(source: Path, target: Path) -> None:
    """Explorer reads one canonical file per pool, including when run outside the Scanner tree."""
    paths = false_positive_files(source)
    if len(paths) == 1:
        shutil.copyfile(paths[0], target / "false_cjtxs.json")
    elif paths:
        merged = {reason: sorted(txids) for reason, txids in false_positive_groups(paths).items()}
        (target / "false_cjtxs.json").write_text(json.dumps(merged, sort_keys=True, separators=(",", ":")))


def order_key(row: dict) -> tuple:
    return (row["time"], row["relative_order"], row["block_index"])


def pool_event(coin: dict) -> str | None:
    """Only direct remixes between two identified coordinators cross the pool boundary."""
    event = coin.get("mix_event_type")
    if event == "MIX_REMIX" and "coordinator_event_type" in coin:
        return POOL_EVENTS.get(coin["coordinator_event_type"], event)
    return event


class PoolFlow(NamedTuple):
    enter: int
    inflow: int
    leaves: list[tuple[int, float | None]]


def pool_flow(tx: dict) -> PoolFlow:
    """Explorer counts friend remixes in liquidity but excludes them from mix_enter_sats."""
    enter = friends = 0
    for coin in tx.get("inputs", {}).values():
        event = pool_event(coin)
        if event == "MIX_ENTER":
            enter += coin["value"]
        elif event in FRIENDS:
            friends += coin["value"]
    leaves = [
        (coin["value"], coin.get("burn_time"))
        for coin in tx.get("outputs", {}).values()
        if pool_event(coin) == "MIX_LEAVE"
    ]
    return PoolFlow(enter, enter + friends, leaves)


def compact(txid: str, tx: dict) -> dict:
    flow = pool_flow(tx)
    values: dict[int, int] = {}
    for coin in tx.get("outputs", {}).values():
        values[coin["value"]] = values.get(coin["value"], 0) + 1
    return {
        "txid": txid,
        "time": epoch(tx["broadcast_time"]),
        "relative_order": tx.get("relative_order") or 0,
        "block_index": tx.get("block_index") or 0,
        "enter": flow.enter,
        "inflow": flow.inflow,
        "leaves": flow.leaves,
        "qt": sum(count * count for count in values.values()),
    }


def coordinator_rows(coordinator: Path) -> list[dict]:
    """Filtered rows in block-time order, with their positions in the Explorer page."""
    false = false_positives(coordinator)
    rows: list[dict] = []
    wasabi = RELATIVE_ORDER_POOLS.fullmatch(coordinator.name)
    for index, month in enumerate(months(coordinator)):
        data = json.loads((month / "coinjoin_tx_info.json").read_text())["coinjoins"]
        kept = [compact(txid, tx) for txid, tx in data.items() if txid not in false]
        del data
        # The stable order of ties in Scanner must survive both sorts.
        ordered = sorted(kept, key=lambda r: r["relative_order"]) if wasabi else sorted(kept, key=order_key)
        for position, row in enumerate(ordered):
            row["month"] = index
            row["position"] = position
        rows.extend(kept)
    rows.sort(key=order_key)
    return rows


def flow_document(coordinator: Path) -> dict:
    """Keep the original burn times, including missing ones, and empty months between intervals."""
    rows = coordinator_rows(coordinator)
    for row in rows:
        del row["relative_order"], row["block_index"]
        row["leaves"] = [(value, None if age is None else float(age)) for value, age in row["leaves"]]
    return {
        "schema_version": FLOW_SCHEMA,
        "coordinator": coordinator.name,
        "months": [month.name for month in months(coordinator)],
        "rows": rows,
    }


# Offline reference for experiment 39 (verify-production.py and verify-recompute.py).
# The PBS export ends at flow_document. Scenario Lab computes the published curves.
def curves(rows: list[dict]) -> dict:
    """Interim liquidity as CoinJoin Explorer counts it (created) and with each leaving output
    charged to the coordinator's first coinjoin after its spend (spend). Sample 0 is empty."""
    times = [row["time"] for row in rows]
    count = len(rows)
    spent_at = [0] * (count + 1)
    without_burn = 0
    for index, row in enumerate(rows, 1):
        for value, burn in row["leaves"]:
            if burn is None:
                spent_at[index] += value
                without_burn += 1
                continue
            later = bisect.bisect_right(times, row["time"] + float(burn)) + 1
            spent_at[index if index == count else max(index + 1, min(later, count))] += value
    created, spend = [0], [0]
    for index, row in enumerate(rows, 1):
        created.append(created[-1] + row["inflow"] - sum(value for value, _ in row["leaves"]))
        spend.append(spend[-1] + row["inflow"] - spent_at[index])
    return {"created": created, "spend": spend, "leaves_without_burn_time": without_burn}


def curve_documents(name: str, height: int, rows: list[dict]) -> dict[str, dict]:
    built = curves(rows)
    shared = {
        "schema_version": CURVE_SCHEMA,
        "provenance": {"coordinator": name, "height": height, "source": "coinjoin-analysis",
                       "leaves_without_burn_time": built["leaves_without_burn_time"]},
        "flows": {"inflowSats": [0] + [row["inflow"] for row in rows], "qt": [0] + [row["qt"] for row in rows]},
    }
    return {
        basis: {
            **shared,
            "runId": f"mainnet-{name}-{height}-{basis}",
            "publicCurve": {
                "source": "coinjoin-analysis",
                "basis": basis,
                "values": built[basis],
                "txids": [None] + [row["txid"] for row in rows],
                "times": [None] + [row["time"] for row in rows],
            },
        }
        for basis in ("created", "spend")
    }


def stage_wasabi_month(source: Path, target: Path) -> None:
    """Explorer reads mix_event_type. Project transfers only in its private copy."""
    raw = source.read_bytes()
    if b'"coordinator_event_type"' not in raw:
        # Relative, so the link holds wherever a container binds the job directory.
        os.symlink(os.path.relpath(source, target.parent), target)
        return
    data = json.loads(raw)
    del raw
    for tx in data["coinjoins"].values():
        for side in ("inputs", "outputs"):
            for coin in tx[side].values():
                if "coordinator_event_type" in coin:
                    coin["mix_event_type"] = pool_event(coin)
    target.write_text(json.dumps(data, separators=(",", ":")))


def stage_for_explorer(scanner: Path, staging: Path) -> None:
    """CoinJoin Explorer orders by relative_order; outside Wasabi 2 that scrambles time, so the
    staged copy numbers those coinjoins chronologically. Wasabi 2 keeps its remix order."""
    for name in coordinators(scanner):
        source, target = scanner / name, staging / name
        target.mkdir(parents=True)
        export_false_positives(source, target)
        if RELATIVE_ORDER_POOLS.fullmatch(name):
            for month in months(source):
                (target / month.name).mkdir()
                stage_wasabi_month(month / "coinjoin_tx_info.json", target / month.name / "coinjoin_tx_info.json")
            continue
        rank = {row["txid"]: index for index, row in enumerate(coordinator_rows(source))}
        for month in months(source):
            data = json.loads((month / "coinjoin_tx_info.json").read_text())
            for txid, tx in data["coinjoins"].items():
                # False positives are dropped by Explorer itself; they keep any order after the rest.
                tx["relative_order"] = rank.get(txid, len(rank))
            (target / month.name).mkdir()
            (target / month.name / "coinjoin_tx_info.json").write_text(json.dumps(data, separators=(",", ":")))


def build_output(scanner: Path, out: Path, html: Path | None) -> None:
    """Publish the raw months, compact flows, comparison baselines and optional plain Explorer."""
    for name in coordinators(scanner):
        source = scanner / name
        for month in months(source):
            gzip_file(month / "coinjoin_tx_info.json", out / "data" / name / month.name / "coinjoin_tx_info.json.gz")
        export_false_positives(source, out / "data" / name)
        if (source / "coordinator_flows.json").is_file():
            shutil.copyfile(source / "coordinator_flows.json", out / "data" / name / "coordinator_flows.json")
        gzip_json(flow_document(source), out / "flows" / f"{name}.json.gz")
    for name in BASELINES:
        if (scanner / name / "coinjoin_tx_info.json").is_file():
            gzip_file(scanner / name / "coinjoin_tx_info.json", out / "baseline" / name / "coinjoin_tx_info.json.gz")
            if (scanner / name / "false_cjtxs.json").is_file():
                shutil.copyfile(scanner / name / "false_cjtxs.json", out / "baseline" / name / "false_cjtxs.json")
    if html is not None:
        for page in sorted(html.glob(PAGE_PREFIX + "*.html")):
            gzip_file(page, out / "html" / (page.name + ".gz"))
        catalog = html / "data" / "catalog.json"
        if catalog.is_file():
            gzip_file(catalog, out / ALL_DIR / "catalog.json.gz")
        for month in sorted((html / "data").glob("*/*.json")):
            gzip_file(month, out / ALL_DIR / "data" / month.parent.name / (month.name + ".gz"))


def files(root: Path) -> dict[str, dict]:
    return {
        str(path.relative_to(root)): {"size": path.stat().st_size, "sha256": sha256_file(path)}
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def changes(previous: dict, current: dict) -> tuple[list[str], list[str]]:
    """What to upload (new or different content) and what to delete, against the previous manifest."""
    old = previous.get("files") if previous.get("schema_version") == MANIFEST_SCHEMA else None
    old = old if isinstance(old, dict) else {}
    upload = [name for name, item in current.items() if (old.get(name) or {}).get("sha256") != item["sha256"]]
    return upload, sorted(set(old) - set(current))


def scanner_inputs(scanner: Path) -> dict[str, int]:
    """The Dumplings files the job read, for the manifest and a later skip of unchanged protocols."""
    return {path.name: path.stat().st_size for path in sorted(scanner.glob("*.txt"))}


def iter_commands(uploads: list[str], deletions: list[str], out: Path, prefix: str) -> Iterator[str]:
    """One s5cmd run file: copies in parallel, then removals of what no longer exists."""
    for name in uploads:
        yield f'cp "{out / name}" "{prefix}/{name}"'
    for name in deletions:
        yield f'rm "{prefix}/{name}"'
