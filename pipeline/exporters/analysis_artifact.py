"""Versioned BlockSci analysis artifact, readable without importing BlockSci."""

from __future__ import annotations

from pathlib import Path
from typing import cast

from exporters.common import load_json
from exporters.parameters import SUBSET_OPTIONS
from exporters.report_types import BlockSciAnalysisArtifact, DetectorParameters

SCHEMA_VERSION = "1.3"
# The detector parameters a Wasabi 2 analysis depends on; JoinMarket's depend on all of them.
WASABI_PARAMETER_KEYS = ("coinjoin_type", "min_input_count")


def _nonnegative_integer(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _valid_violation(item: object, failed: set[str]) -> bool:
    if not isinstance(item, dict):
        return False
    return (
        isinstance(item.get("rule"), str)
        and item["rule"] in failed
        and item.get("side") in ("input", "output")
        and all(_nonnegative_integer(item.get(key)) for key in ("index", "value"))
        and ("occurrences" not in item or (_nonnegative_integer(item["occurrences"]) and item["occurrences"] > 0))
    )


def validate_detector_metadata(artifact: BlockSciAnalysisArtifact) -> None:
    """Native diagnostics are optional, but must agree with the independent bulk scan."""
    defaults = artifact.get("subset_matching_defaults")
    if defaults is not None and not (
        isinstance(defaults, dict)
        and defaults.keys() == set(SUBSET_OPTIONS)
        and defaults["detector"] in ("definite", "possible")
        and isinstance(defaults["percentage_fee"], (int, float))
        and not isinstance(defaults["percentage_fee"], bool)
        and 0 <= defaults["percentage_fee"] <= 1
        and all(
            isinstance(defaults[key], int) and not isinstance(defaults[key], bool) and defaults[key] >= 0
            for key in ("min_base_fee", "max_depth")
        )
    ):
        raise ValueError("BlockSci analysis artifact has invalid subset_matching_defaults")
    change_block = artifact.get("wasabi2_threshold_change_block")
    if change_block is not None and (
        not isinstance(change_block, int) or isinstance(change_block, bool) or change_block < 0
    ):
        raise ValueError("BlockSci analysis artifact has invalid wasabi2_threshold_change_block")
    amounts = artifact.get("wasabi2_denominations")
    if amounts is not None and not (
        isinstance(amounts, list)
        and amounts
        and all(isinstance(amount, int) and not isinstance(amount, bool) and amount > 0 for amount in amounts)
        and amounts == sorted(set(amounts))
    ):
        raise ValueError("BlockSci analysis artifact has invalid wasabi2_denominations")
    traces = artifact.get("heuristic_explanations")
    if traces is None:
        return
    protocol = artifact["parameters"]["coinjoin_type"]
    if not isinstance(traces, dict) or protocol not in {"wasabi2", "joinmarket"}:
        raise ValueError("BlockSci analysis artifact has invalid heuristic_explanations")
    for txid, trace in traces.items():
        rules = trace.get("rules") if isinstance(trace, dict) else None
        if not (
            isinstance(rules, list)
            and rules
            and all(
                isinstance(rule, dict)
                and isinstance(rule.get("name"), str)
                and rule["name"]
                and isinstance(rule.get("passed"), bool)
                and "observed" in rule
                and "expected" in rule
                for rule in rules
            )
        ):
            raise ValueError(f"Invalid BlockSci rule trace for {txid}")
        accepted = txid in artifact["records"]
        names = {rule["name"] for rule in rules}
        failed = [rule["name"] for rule in rules if not rule["passed"]]
        if (
            trace.get("heuristic") != protocol
            or trace.get("is_coinjoin") is not accepted
            or len(names) != len(rules)
            or accepted != (not failed)
            or trace.get("failed_rules") != failed
        ):
            raise ValueError(f"Inconsistent BlockSci decision for {txid}")
        skipped = trace.get("skipped_rules", [])
        if not (
            isinstance(skipped, list)
            and all(isinstance(name, str) and name and name not in names for name in skipped)
            and len(skipped) == len(set(skipped))
        ):
            raise ValueError(f"Invalid skipped BlockSci rules for {txid}")
        violations = trace.get("violations", [])
        failed_names = set(failed)
        if not isinstance(violations, list) or not all(_valid_violation(item, failed_names) for item in violations):
            raise ValueError(f"Invalid BlockSci violations for {txid}")


def load_analysis(
    path: Path,
    *,
    run_id: str,
    expected_parameters: DetectorParameters,
    mode: str = "emulator",
) -> BlockSciAnalysisArtifact:
    """Load an artifact and check every field report assembly relies on."""
    artifact = load_json(path)
    if artifact.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Unsupported BlockSci analysis schema in {path}: {artifact.get('schema_version')!r}")
    if artifact.get("run_id") != run_id:
        raise ValueError(f"BlockSci analysis run mismatch: expected {run_id!r}, got {artifact.get('run_id')!r}")
    recorded = artifact.get("parameters")
    # Only the options the selected type's detector reads must agree: changing a
    # JoinMarket-only option leaves a Wasabi analysis valid.
    keys = expected_parameters if expected_parameters["coinjoin_type"] == "joinmarket" else WASABI_PARAMETER_KEYS
    if not isinstance(recorded, dict) or any(recorded.get(key) != expected_parameters.get(key) for key in keys):
        raise ValueError("BlockSci analysis detector parameters do not match the requested report parameters")
    for field, kind in (("records", dict), ("first_wasabi2_block", int)):
        if not isinstance(artifact.get(field), kind):
            raise ValueError(f"BlockSci analysis artifact has invalid {field}")
    subset_matching = artifact.get("subset_matching")
    if subset_matching is not None and not (
        isinstance(subset_matching, dict)
        and isinstance(subset_matching.get("records"), dict)
        and isinstance(subset_matching.get("skipped_txids"), list)
    ):
        raise ValueError("BlockSci analysis artifact has invalid subset_matching")
    if artifact.get("mode") != mode:
        raise ValueError("BlockSci analysis mode does not match the requested report mode")
    if mode == "emulator" and not isinstance(artifact.get("integration_diagnostics"), dict):
        raise ValueError("BlockSci analysis artifact has invalid integration_diagnostics")
    for field in ("predicted_address_clusters", "mix_events"):
        if artifact.get(field) is not None and not isinstance(artifact[field], dict):
            raise ValueError(f"BlockSci analysis artifact has invalid {field}")
    provenance = artifact.get("image_provenance")
    if provenance is not None:
        if not isinstance(provenance, dict):
            raise ValueError("BlockSci analysis artifact has invalid image_provenance")
        for recorded in provenance.values():
            if not isinstance(recorded, dict) or any(
                recorded.get(key) is not None and not isinstance(recorded[key], str)
                for key in ("reference", "image_id", "repo_digest")
            ):
                raise ValueError("BlockSci analysis artifact has invalid image_provenance entry")
    analysis = cast(BlockSciAnalysisArtifact, artifact)
    validate_detector_metadata(analysis)
    return analysis
