"""Typed shapes of the records the unified report compares and the provenance it keeps.

``JsonObject`` stays the type of free-form JSON (scenario files, emulator
evidence, the rendered report).  The shapes here are the ones the report
*computes on*: both analyzers are normalized into :class:`TransactionRecord`
before they are compared, and :class:`RunManifest` is the provenance two runs
are diffed by.  Declaring them lets the type checker catch a renamed field on
one side of the comparison, which a plain ``dict`` never could.

The exporters also run inside the BlockSci image (Python 3.8), so every
subscripted type below appears only in annotations, which
``from __future__ import annotations`` leaves unevaluated.
"""

from __future__ import annotations

from typing import TypedDict

from exporters.common import JsonObject


class _IORecordFields(TypedDict):
    index: str
    value: int | None
    address: str | None


class IORecord(_IORecordFields, total=False):
    """One normalized input or output, as either analyzer reports it."""

    wallet_name: str | None
    mix_event_type: str | None
    is_standard_denom: bool
    output_value_frequency: int | None
    is_repeated_output_value: bool | None
    is_wasabi2_denomination: bool | None
    prev_txid: str | None
    spending_tx: str | None
    spend_by_tx: str | None
    # Native BlockSci enum name, only on the BlockSci side.
    address_type: str
    # Added from the exported blocks by script_metadata.apply_script_metadata.
    script_type: str
    script_asm: str
    script_hex: str


class TransactionMetrics(TypedDict):
    """Aggregates derived from a record's inputs and outputs."""

    input_count: int
    output_count: int
    total_input_sats: int
    total_output_sats: int
    repeated_output_denominations: dict[str, int]


class _TransactionFields(TypedDict):
    txid: str | None
    block_height: int | None
    inputs: list[IORecord]
    outputs: list[IORecord]


class TransactionRecord(_TransactionFields, TransactionMetrics, total=False):
    """One CoinJoin transaction normalized from coinjoin-analysis or BlockSci."""

    # coinjoin-analysis records when the round broadcast it, BlockSci its block's time.
    broadcast_time: str | None
    block_time: str | None

    round_id: str | None
    block_height_inferred: bool
    blocksci_heuristic_explanation: JsonObject


class RecordSummary(TypedDict):
    """The comparable part of a record quoted in the report's divergences."""

    block_height: int | None
    block_height_inferred: bool | None
    input_count: int | None
    output_count: int | None
    total_input_sats: int | None
    total_output_sats: int | None
    repeated_output_denominations: dict[str, int]
    wallets: list[str]


class DetectionConfusionMatrix(TypedDict):
    """One analyzer scored against the emulator's producer labels (``detector_evaluations.*``).

    Rates are None when their denominator is empty; ``unknown`` labels are in no denominator.
    """

    evaluated_transactions: int
    detected_transactions: int
    detected_in_scope: int
    out_of_scope_detected: int
    true_positives: int
    false_positives: int
    true_negatives: int
    false_negatives: int
    unknown: int
    precision: float | None
    recall: float | None
    f1: float | None
    specificity: float | None
    false_positive_rate: float | None
    false_positive_txids: list[str]
    false_negative_txids: list[str]
    out_of_scope_detected_txids: list[str]


class _DetectorManifestFields(TypedDict):
    coinjoin_type: str
    blocksci_min_input_count: int | None


class DetectorManifest(_DetectorManifestFields, total=False):
    """Detector parameters; only the selected CoinJoin type's keys are present."""

    first_wasabi2_block: int
    joinmarket_detector: str | None
    joinmarket_min_base_fee: int | None
    joinmarket_percentage_fee: float | None
    joinmarket_max_depth: int | None


class ScenarioIdentity(TypedDict):
    name: str | None
    sha256: str | None


class ExecutionManifest(TypedDict):
    engine: str
    coinjoin_type: str


class _ImageFields(TypedDict):
    blocksci: str | None
    coinjoin_analysis: str | None
    coinjoin_emulator: str | None
    uploader: str | None
    unified_report: str | None


class ImageFields(_ImageFields, total=False):
    """Image references or digests; the mapping images exist only with mappings."""

    mappings_enumerator: str | None
    sake: str | None


class SourceTrees(TypedDict):
    exporters_sha256: str | None


class ExportedBlocks(TypedDict):
    count: int
    sha256: str


class _RunManifestFields(TypedDict):
    run_id: str
    scenario: ScenarioIdentity
    execution: ExecutionManifest
    detector: DetectorManifest
    images: ImageFields
    image_digests: ImageFields
    source_trees: SourceTrees


class RunManifest(_RunManifestFields, total=False):
    """Provenance of one report; ``manifest.MANIFEST_COMPARE_FIELDS`` diffs it."""

    mode: str
    network: str | None
    independent_emulator_labels: bool | None
    skip_clustering: bool
    mapping_parameters: JsonObject | None
    sake_seed: int | None
    # Individual report inputs by run-relative path and the aggregate block fingerprint.
    inputs: dict[str, str]
    exported_blocks: ExportedBlocks


class DetectorParameters(TypedDict):
    """Parameters a BlockSci analysis artifact was produced with."""

    coinjoin_type: str
    min_input_count: int | None
    joinmarket_detector: str | None
    joinmarket_min_base_fee: int | None
    joinmarket_percentage_fee: float | None
    joinmarket_max_depth: int | None


class SubsetMatchingAnalysis(TypedDict):
    """The deprecated input-subset-matching JoinMarket scan, kept for comparison."""

    records: dict[str, TransactionRecord]
    skipped_txids: list[str]


class BlockSciAnalysisArtifact(TypedDict):
    """``blocksci_analysis.json``: BlockSci output persisted for report assembly."""

    schema_version: str
    run_id: str
    parameters: DetectorParameters
    first_wasabi2_block: int
    records: dict[str, TransactionRecord]
    # Optional on builds without native detector diagnostics.
    heuristic_explanations: dict[str, JsonObject] | None
    wasabi2_denominations: list[int] | None
    wasabi2_threshold_change_block: int | None
    # JoinMarket emulator runs only; None otherwise.
    subset_matching: SubsetMatchingAnalysis | None
    subset_matching_defaults: JsonObject | None
    integration_diagnostics: JsonObject | None
    mode: str
    image_provenance: JsonObject
    predicted_address_clusters: dict[str, str] | None
    cluster_export_error: str | None
    mix_events: dict[str, dict[str, list[str]]] | None
    mix_events_error: str | None
    # External-chain analyses only: the heights scanned and where the baseline's
    # transactions sit in this index (None when the index does not hold one).
    scan_window: JsonObject | None
    baseline_heights: dict[str, int | None] | None
