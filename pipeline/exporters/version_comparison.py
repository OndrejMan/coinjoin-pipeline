#!/usr/bin/env python3
"""Compare the results several versions of an analyzer gave over the same data.

The ``version-comparison`` PBS job runs this in the report image. It reads what each version's
job left below ``versions/<stage>/`` and the plan the launch wrote (``comparison_plan.json``),
compares every version with the first one of its component and writes the JSON and Markdown
report. Over an emulation every version is also scored against the emulator's producer labels,
which say which of two differing versions is right.

Exit status 0: the versions agree, or differ only in the kinds the plan expects. 3: they differ.
"""

from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exporters.artifact_paths import (
    ANALYSIS_ARTIFACT_FILE,
    BASELINE_FILE,
    DUMPLINGS_FILE,
    VERSION_COMPARISON_DIR,
    VERSION_COMPARISON_FILE,
    VERSION_ROWS_DIR,
    VERSIONS_DIR,
)
from exporters.common import NOT_EXPOSED, JsonObject, digest_from_reference, load_json, save_json, save_text, sha256_json
from exporters.comparison import score_detections
from exporters.emulator_data import build_emulator_data
from exporters.report_builder import DUMPLINGS_PROTOCOLS
from exporters.verify_chain import SHA256_HEX
from exporters.version_rows import BLOCKSCI_PROTOCOLS, ROWS_SUFFIX, SCANNER_FILES, Row, analysis_rows, coin_row, load_rows

SCHEMA_VERSION = "1.0"
EXIT_DIFFERENT = 3
PLAN_FILE = VERSION_COMPARISON_DIR + "/comparison_plan.json"
# A version's job description beside its mainnet rows (node.version_jobs).
VERSION_RECORD = "version.json"
#: The kinds of difference, in report order; versions.expected names those that do not fail the comparison.
CATEGORIES = {
    "rounds": "CoinJoins only one version found",
    "coins": "CoinJoins whose coins are classified differently",
    "clusters": "addresses BlockSci clustered differently",
    "false-positives": "CoinJoins only one version's curated list rejects",
    "coordinators": "CoinJoins assigned to another coordinator",
}
EXAMPLES = 20


class ComparisonError(ValueError):
    """The versions cannot be compared at all."""


@dataclass
class Result:
    """What one version left."""

    # By the protocol the CoinJoin was found as and its txid.
    rows: dict[tuple[str, str], Row]
    # address -> the first address of its cluster, which does not depend on cluster numbers.
    clusters: dict[str, str] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    # The kinds of difference (CATEGORIES) this version says nothing about.
    lacks: set[str] = field(default_factory=set)
    # The input a version read and any curated data it used.
    record: JsonObject = field(default_factory=dict)


def canonical_clusters(assignments: JsonObject | None) -> dict[str, str]:
    first: dict[str, str] = {}
    for address in sorted(assignments or {}):
        first.setdefault(str((assignments or {})[address]), address)
    return {address: first[str(cluster)] for address, cluster in (assignments or {}).items()}


def blocksci_row(record: JsonObject, events: JsonObject | None) -> Row:
    """A CoinJoin BlockSci detected, its coins with the liquidity event BlockSci gave them."""

    def coins(side: str) -> Iterable[tuple[str, int, object, object]]:
        kinds = (events or {}).get(side) or []
        for position, coin in enumerate(record.get(side) or []):
            event = kinds[position] if position < len(kinds) else None
            yield str(position), int(coin.get("value") or 0), event, coin.get("address")

    return coin_row({side: coins(side) for side in ("inputs", "outputs")})


def rows_result(rows_dir: Path, component: str) -> Result:
    """What any version left over mainnet: a file of lines per protocol and the record of what it read."""
    paths = sorted(rows_dir.glob(f"*{ROWS_SUFFIX}"))
    record = load_json(rows_dir / VERSION_RECORD)
    if component == "coinjoin-analysis":
        if not (record.get("input") or {}).get("scanner_sha256"):
            raise ComparisonError(f"{rows_dir}: missing Scanner input checksums")
        if not isinstance(record.get("protocols"), list):
            raise ComparisonError(f"{rows_dir}: missing Scanner protocols")
        data = record.get("data")
        if not isinstance(data, dict) or not data or not all(
            isinstance(digest, str) and SHA256_HEX.fullmatch(digest) for digest in data.values()
        ):
            raise ComparisonError(f"{rows_dir}: missing or invalid curated data checksums")
    # Even an empty scan produces a file. Only coinjoin-analysis skips protocols without input.
    required = {
        "coinjoin-analysis": record.get("protocols", ()),
        "blocksci": BLOCKSCI_PROTOCOLS,
        "dumplings": tuple(protocol for _, protocol in SCANNER_FILES),
    }
    missing = {name + ROWS_SUFFIX for name in required.get(component, ())} - {path.name for path in paths}
    if missing:
        raise ComparisonError(f"{rows_dir} is missing results for {', '.join(sorted(missing))}")
    rows = {
        (path.name[: -len(ROWS_SUFFIX)], txid): row
        for path in paths
        for txid, row in load_rows(path).items()
    }
    return Result(
        rows, notes=list(record.get("notes") or []), lacks=set(record.get("lacks") or []), record=record
    )


def version_result(component: str, directory: Path, plan: JsonObject) -> Result:
    source = plan["source"]
    if source["kind"] == "mainnet":
        return rows_result(directory / VERSION_ROWS_DIR, component)
    coinjoin_type = plan["coinjoin_type"]
    if component == "blocksci":
        return blocksci_result(directory, coinjoin_type, source["run_id"])
    if component == "coinjoin-analysis":
        return Result({(coinjoin_type, txid): row for txid, row in analysis_rows(directory / BASELINE_FILE).items()})
    if component == "dumplings":
        detection = load_json(directory / DUMPLINGS_FILE)
        return Result({(protocol, txid): Row("") for txid, protocol in detection["coinjoins"].items()})
    raise ComparisonError(f"Unknown comparison component: {component}")


def blocksci_input(path: Path, artifact: JsonObject, coinjoin_type: str, run_id: str) -> JsonObject:
    parameters = artifact.get("parameters") or {}
    if artifact.get("mode") != "emulator" or artifact.get("run_id") != run_id:
        raise ComparisonError(f"{path}: expected emulation {run_id}, got {artifact.get('run_id')!r}")
    if parameters.get("coinjoin_type") != coinjoin_type:
        raise ComparisonError(f"{path}: expected detector {coinjoin_type}")
    diagnostics = artifact.get("integration_diagnostics") or {}
    # The overall status includes image metadata, which older builds need not supply.
    for name, field_name in (("chain", "blocksci_chain_height"), ("target_txids", "total")):
        check = diagnostics.get(name) or {}
        if check.get("status") != "ok" or check.get(field_name) is None:
            detail = check.get("error") or check.get("problems") or {k: v for k, v in check.items() if k != "details"}
            raise ComparisonError(f"{path}: {name} check failed or missing: {detail}")
    return {
        "height": diagnostics["chain"]["blocksci_chain_height"],
        "targets": diagnostics["target_txids"]["total"],
        "parameters": parameters,
    }


def blocksci_result(directory: Path, coinjoin_type: str, run_id: str) -> Result:
    path = directory / ANALYSIS_ARTIFACT_FILE
    artifact = load_json(path)
    identity = blocksci_input(path, artifact, coinjoin_type, run_id)
    records = artifact["records"]
    events = artifact.get("mix_events") or {}
    clusters = artifact.get("predicted_address_clusters")
    errors = {"coins": artifact.get("mix_events_error"), "clusters": artifact.get("cluster_export_error")}
    lacks = set()
    for name, error in errors.items():
        if not error:
            continue
        if f"This BlockSci build {NOT_EXPOSED} " in error:
            lacks.add(name)
        elif records or error not in (
            "BlockSci detected no CoinJoins to classify.",
            "BlockSci detected no CoinJoins to cluster around.",
        ):
            raise ComparisonError(f"{path}: {name}: {error}")
    if "coins" not in lacks and (
        events.keys() != records.keys()
        or any(
            len(events[txid].get(side, [])) != len(tx[side])
            for txid, tx in records.items()
            for side in ("inputs", "outputs")
        )
    ):
        raise ComparisonError(f"{path}: incomplete BlockSci liquidity events")
    if records and "clusters" not in lacks and not clusters:
        raise ComparisonError(f"{path}: missing BlockSci cluster assignments")
    return Result(
        {(coinjoin_type, txid): blocksci_row(record, events.get(txid)) for txid, record in records.items()},
        clusters=canonical_clusters(clusters),
        notes=[str(error) for error in errors.values() if error],
        lacks=lacks,
        record={"input": identity},
    )


def differences(reference: Result, version: Result) -> dict[str, list[JsonObject]]:
    """Every difference of version from reference by kind (CATEGORIES); kinds without one are left out.

    So is a kind one of the two lacks: an older version cannot differ in what it does not do.
    """
    lacks = reference.lacks | version.lacks
    found: dict[str, list[JsonObject]] = {name: [] for name in CATEGORIES}
    for key in sorted(set(reference.rows) | set(version.rows)):
        before, after = reference.rows.get(key), version.rows.get(key)
        item: JsonObject = {"protocol": key[0], "txid": key[1]}
        if before is None or after is None:
            found["rounds"].append({**item, "only_in": "version" if before is None else "reference"})
            continue
        if "coins" not in lacks and before.digest != after.digest:
            found["coins"].append({**item, "reference": before.summary, "version": after.summary})
        if before.false_positive != after.false_positive:
            found["false-positives"].append(
                {**item, "reference": before.false_positive, "version": after.false_positive}
            )
        if before.coordinator != after.coordinator:
            found["coordinators"].append({**item, "reference": before.coordinator, "version": after.coordinator})
    for address in sorted(set(reference.clusters) | set(version.clusters)) if "clusters" not in lacks else ():
        pair = reference.clusters.get(address), version.clusters.get(address)
        if pair[0] != pair[1]:
            found["clusters"].append({"address": address, "reference": pair[0], "version": pair[1]})
    return {name: items for name, items in found.items() if items}


def tally(items: list[JsonObject]) -> dict[str, int]:
    """How many of the differences each protocol has, split by side or by the coordinators they moved between."""
    counts: dict[str, int] = {}
    for item in items:
        label = str(item.get("protocol", "addresses"))
        if "only_in" in item:
            label += f", only in {item['only_in']}"
        elif isinstance(item.get("version"), bool):
            label += ", rejected by " + ("version" if item["version"] else "reference")
        elif "txid" in item and ":" not in str(item["reference"]) + str(item["version"]):
            label += f", {item['reference'] or 'unassigned'} → {item['version'] or 'unassigned'}"
        counts[label] = counts.get(label, 0) + 1
    return dict(sorted(counts.items(), key=lambda entry: -entry[1]))


def cause(name: str, code: dict | None, data: dict | None, same_data: bool | None) -> str:
    """What makes a kind of difference: the version's code, the curated lists it ships, or both.

    code and data are the differences of the version run with the reference's lists from the
    reference, and of the version from that run; None when that run was not made.
    """
    if code is not None and data is not None:
        return " and ".join(label for label, part in (("code", code), ("data", data)) if name in part) or "code and data"
    return "code or data" if same_data is False else "code"


def confusion(rows: Iterable[tuple[str, str]], labels: Mapping[str, bool | None]) -> JsonObject:
    """One version's CoinJoins against the emulator's producer labels."""
    score = score_detections(labels, {txid for _, txid in rows})
    return {
        "true_positives": score["true_positives"],
        "false_positives": score["false_positives"],
        "false_negatives": score["false_negatives"],
        "out_of_scope_detected": score["out_of_scope_detected"],
        "out_of_scope_detected_txids": score["out_of_scope_detected_txids"],
    }


def producer_labels(run_dir: Path, coinjoin_type: str) -> tuple[dict[str, bool | None] | None, str | None]:
    """txid -> whether the emulator made it as a CoinJoin; None and the reason when labels are incomplete."""
    data = build_emulator_data(run_dir, {}, coinjoin_type)
    if data["label_provenance"]["independent"] is not True:
        return None, str(data["label_provenance"].get("unavailable_reason"))
    return {txid: record["is_coinjoin"] for txid, record in data["transactions"].items()}, None


def compare_component(
    run_dir: Path, component: str, versions: list[JsonObject], plan: JsonObject, labels: Mapping[str, bool | None] | None
) -> tuple[JsonObject, dict[str, dict[str, list[JsonObject]]]]:
    """The report section of one analyzer, and every difference by stage for the side files."""
    coinjoin_type = plan["coinjoin_type"]
    results = {
        version["stage"]: version_result(component, run_dir / VERSIONS_DIR / version["stage"], plan)
        for version in versions
    }
    reference_stage = versions[0]["stage"]
    reference = results[reference_stage]
    if not reference.rows:
        raise ComparisonError(f"{component} {versions[0]['version']} found no CoinJoin, so there is nothing to compare")
    inputs = {stage: result.record.get("input") for stage, result in results.items()}
    if len({sha256_json(value) for value in inputs.values()}) > 1:
        raise ComparisonError(
            f"the {component} versions read different data, so a difference could come from it: "
            + ", ".join(f"{stage}: {json.dumps(value)}" for stage, value in inputs.items())
        )
    # A version that also ran with the reference's curated data, by the stage of the version proper.
    crossed = {version["of"]: version["stage"] for version in versions if version.get("of")}
    section: JsonObject = {"versions": [], "comparisons": []}
    details = {}
    for version in versions:
        result = results[version["stage"]]
        image = version["image"]
        if image.startswith("docker://") and not digest_from_reference(image):
            result.notes.append(f"Unpinned image {image}. The registry tag can change between runs.")
        entry = {
            **version,
            "coinjoins": len(result.rows),
            "protocols": _count(protocol for protocol, _ in result.rows),
            "notes": result.notes,
        }
        if labels is not None:
            wanted = DUMPLINGS_PROTOCOLS[coinjoin_type] if component == "dumplings" else coinjoin_type
            entry["against_labels"] = confusion((key for key in result.rows if key[0] == wanted), labels)
        section["versions"].append(entry)
    for version in versions[1:]:
        stage = version["stage"]
        if version.get("of"):
            continue
        found = differences(reference, results[stage])
        code = data = None
        if stage in crossed:
            control = results[crossed[stage]]
            if control.record["data"] != reference.record["data"]:
                raise ComparisonError(f"{crossed[stage]} did not use the curated data of {reference_stage}")
            code = differences(reference, control)
            data = differences(control, results[stage])
        files = reference.record.get("data"), results[stage].record.get("data")
        same_data = None if files[0] is None else files[0] == files[1]
        kinds = {}
        for name, items in found.items():
            if labels is not None and name == "rounds":
                for item in items:
                    if (label := labels.get(item["txid"])) is not None:
                        item["is_coinjoin"] = label
            kinds[name] = {
                "count": len(items),
                "expected": name in plan["expected"],
                "cause": cause(name, code, data, same_data),
                "by": tally(items),
                "examples": items[:EXAMPLES],
            }
        failed = [name for name, kind in kinds.items() if not kind["expected"]]
        section["comparisons"].append(
            {
                "reference": reference_stage,
                "version": stage,
                "common": len(set(reference.rows) & set(results[stage].rows)),
                "result": "different" if failed else "expected-differences" if kinds else "identical",
                "differences": kinds,
                "not_compared": [name for name in CATEGORIES if name in reference.lacks | results[stage].lacks],
                "data_files_differ": None if same_data is None else not same_data,
            }
        )
        details[stage] = found
    return section, details


def _count(values: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in values:
        counts[value] = counts.get(value, 0) + 1
    return counts


def compare(run_dir: Path, plan: JsonObject) -> tuple[JsonObject, dict[str, dict[str, list[JsonObject]]]]:
    unknown = set(plan["expected"]) - set(CATEGORIES)
    if unknown:
        raise ComparisonError(f"unknown kinds of difference: {', '.join(sorted(unknown))}")
    labels, unavailable = None, None
    if plan["source"]["kind"] == "emulation":
        labels, unavailable = producer_labels(run_dir, plan["coinjoin_type"])
    components, details = {}, {}
    for component, versions in plan["components"].items():
        components[component], found = compare_component(run_dir, component, versions, plan, labels)
        details.update(found)
    results = {item["result"] for section in components.values() for item in section["comparisons"]}
    result = next(name for name in ("different", "expected-differences", "identical") if name in results)
    return {
        "schema_version": SCHEMA_VERSION,
        "run_id": plan["run_id"],
        "source": plan["source"],
        "coinjoin_type": plan["coinjoin_type"],
        "expected": plan["expected"],
        "labels": {"available": labels is not None, "reason": unavailable},
        "result": result,
        "components": components,
    }, details


def summary_lines(report: JsonObject) -> list[str]:
    """What the job log and the launching command print."""
    lines = []
    for component, section in report["components"].items():
        names = {version["stage"]: version["version"] for version in section["versions"]}
        for item in section["comparisons"]:
            pair = f"{component}: {names[item['reference']]} and {names[item['version']]}"
            if item["not_compared"]:
                lines.append(f"{pair}: one of them lacks {', '.join(item['not_compared'])}, so they are not compared")
            if not item["differences"]:
                lines.append(f"{pair} agree on all {item['common']} CoinJoins")
                continue
            lines.append(f"{pair} share {item['common']} CoinJoins and differ")
            for name, kind in item["differences"].items():
                expected = ", expected" if kind["expected"] else ""
                lines.append(f"  {kind['count']} {CATEGORIES[name]} (cause: {kind['cause']}{expected})")
    return [*lines, f"result: {report['result']}"]


def render_markdown(report: JsonObject) -> str:
    source = report["source"]
    lines = [
        f"# Version comparison {report['run_id']}",
        "",
        f"Result: **{report['result']}**. Source: {source['kind']} `{source.get('run_id') or source.get('uri')}`, "
        f"CoinJoin type {report['coinjoin_type']}.",
    ]
    if source["kind"] == "emulation" and not report["labels"]["available"]:
        lines += ["", f"The emulator's labels are unavailable: {report['labels']['reason']}"]
    for component, section in report["components"].items():
        lines += ["", f"## {component}", ""]
        labelled = report["labels"]["available"]
        extra = " correct | wrong | missed | out of scope |" if labelled else ""
        lines += [f"| version | image or source | CoinJoins |{extra}", "| --- | --- | ---: |" + " ---: |" * (4 * labelled)]
        for version in section["versions"]:
            name = version["version"] + (" with the reference's data" if version.get("of") else "")
            score = version.get("against_labels")
            cells = (
                f" {score['true_positives']} | {score['false_positives']} | {score['false_negatives']} |"
                f" {score.get('out_of_scope_detected', '–')} |" if score else ""
            )
            lines.append(f"| {name} | `{version.get('source') or version['image']}` | {version['coinjoins']} |{cells}")
        names = {version["stage"]: version["version"] for version in section["versions"]}
        for item in section["comparisons"]:
            lines += ["", f"### {names[item['reference']]} and {names[item['version']]}: {item['result']}", ""]
            lines.append(f"{item['common']} CoinJoins in both.")
            if item["not_compared"]:
                lines += ["", f"Not compared, because one version lacks it: {', '.join(item['not_compared'])}."]
            for name, kind in item["differences"].items():
                expected = " (expected)" if kind["expected"] else ""
                lines += ["", f"**{kind['count']} {CATEGORIES[name]}**{expected}, cause: {kind['cause']}", ""]
                lines += [f"- {label}: {count}" for label, count in list(kind["by"].items())[:EXAMPLES]]
        for version in section["versions"]:
            lines += [f"\n{version['version']}: {note}" for note in version["notes"]]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    run_dir = args.run_dir.resolve()
    report, details = compare(run_dir, load_json(run_dir / PLAN_FILE))
    report["summary"] = summary_lines(report)
    save_json(run_dir / VERSION_COMPARISON_FILE, report)
    save_text((run_dir / VERSION_COMPARISON_FILE).with_suffix(".md"), render_markdown(report))
    for stage, found in details.items():
        with gzip.open(run_dir / VERSION_COMPARISON_DIR / f"{stage}-differences.jsonl.gz", "wt", encoding="utf-8") as out:
            for name, items in found.items():
                for item in items:
                    out.write(json.dumps({"kind": name, **item}, sort_keys=True) + "\n")
    print("\n".join(report["summary"]))
    return EXIT_DIFFERENT if report["result"] == "different" else 0


if __name__ == "__main__":
    raise SystemExit(main())
