"""Compare analyzer versions on the same input and score detections against producer labels."""

from __future__ import annotations

import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from exporters.artifact_paths import (
    BASELINE_FILE,
    DUMPLINGS_FILE,
    VERSIONS_DIR,
)
from exporters.common import JsonObject, digest_from_reference, load_json
from exporters.comparison import score_detections
from exporters.emulator_data import build_emulator_data
from exporters.report_builder import DUMPLINGS_PROTOCOLS
from exporters.version_rows import Row, analysis_rows

SCHEMA_VERSION = "1.0"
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
    notes: list[str] = field(default_factory=list)
    # The kinds of difference (CATEGORIES) this version says nothing about.
    lacks: set[str] = field(default_factory=set)
    # The input a version read and any curated data it used.
    record: JsonObject = field(default_factory=dict)


def version_result(component: str, directory: Path, plan: JsonObject) -> Result:
    coinjoin_type = plan["coinjoin_type"]
    if component == "coinjoin-analysis":
        return Result({(coinjoin_type, txid): row for txid, row in analysis_rows(directory / BASELINE_FILE).items()})
    if component == "dumplings":
        detection = load_json(directory / DUMPLINGS_FILE)
        return Result({(protocol, txid): Row("") for txid, protocol in detection["coinjoins"].items()})
    raise ComparisonError(f"Unknown comparison component: {component}")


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
        kinds = {}
        for name, items in found.items():
            if labels is not None and name == "rounds":
                for item in items:
                    if (label := labels.get(item["txid"])) is not None:
                        item["is_coinjoin"] = label
            kinds[name] = {
                "count": len(items),
                "expected": name in plan["expected"],
                "cause": "code",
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
