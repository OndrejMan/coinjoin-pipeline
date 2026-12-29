# Analysis semantics and provenance

This document defines which artifacts produce labels and metrics in the
pipeline. It is the contract to use when interpreting a unified report.

## Emulator labels and detector metrics

Producer-manifest validation belongs to coinjoin-pipeline. The standalone
coinjoin-analysis parser reads source locations and protocol metadata, but does
not validate manifest hashes, capture completeness or producer-positive counts.
The pipeline validates those before using producer evidence as ground truth;
missing analyzer detections remain visible as false negatives in that analyzer's
evaluation rather than making its parser responsible for ground-truth integrity.

Emulator-mode labels are independent of `coinjoin-analysis` detector output:

- JoinMarket positives come from `joinmarket_round_events.json` records with
  `status: "confirmed"` and exactly one reconciled `destination_matches` entry.
  `multiple_matches` means several transactions match the destination;
  `duplicate_destination` means several rounds share that address. Both statuses
  make emulator labels unavailable, even if the manifest incorrectly declares
  the capture complete. `duplicate_destination` takes precedence when both
  problems occur; the matches remain recorded for diagnostics. The status is
  the sole classification; there is no separate duplicate-destination boolean.
- Wasabi 2 positives come from successful-broadcast records in the exported
  coordinator `Logs.txt` (or the legacy combined backend log).
- Every new emulator run includes `data/coinjoin_label_manifest.json`, which
  declares capture completeness plus the size and SHA-256 digest of each exact
  producer source and the producer-computed positive transaction count. Only
  sources verified against a complete, engine-matching schema-1.0 manifest are
  used, and the consumer's parsed positive count must match.
- When a verified producer label source is present, exported non-coinbase
  transactions absent from its positive records are negative labels. A
  verified empty source is therefore valid evidence with zero positives.
- When the manifest or a declared source is missing, incomplete, malformed,
  modified, or truncated, every `is_coinjoin` value is `null`,
  `evaluation_scope` is `emulator_labels_unavailable`, and no confusion matrix
  or precision/recall values are emitted.
- For older Wasabi manifests without a producer positive count, a manifest is
  also rejected when its logs contain no parseable broadcast record while
  exported blocks contain a transaction with at least five inputs. New
  manifests can authoritatively declare zero positives without this
  transaction-shape fallback.
- Producer-positive txids must all occur in the exported block set. Any
  unmatched positive makes the complete label set unavailable instead of
  silently removing that transaction from the confusion matrix.

`coinjoin_tx_info.json` remains the baseline-analyzer input to the agreement
comparison. The exporter derives ownership from the per-wallet snapshots
`wallets_info` and `wallets_coins` bundled in this file or their JSON sidecars.
It ignores the analyzer's `address_wallet_mapping` and the wallet names on
detected transactions. An address claimed by two wallets has no owner label.
The `coinjoins` keys never determine `is_coinjoin`. Every report
records `label_provenance`, including source paths and
`baseline_used_for_labels: false`.

When independent labels are available, schema-1.8 reports evaluate both
BlockSci and `coinjoin-analysis` against the same set of exported non-coinbase
transactions. The two confusion matrices are stored under
`detector_evaluations.blocksci` and
`detector_evaluations.coinjoin_analysis`; schema 2.0 dropped the old
`detection_confusion_matrix` alias. `coinjoin-analysis` metrics use its normalized effective
output after applying any `false_cjtxs.json*` sidecars recorded in
`baseline_filter`; they do not describe the unfiltered raw detector output.

Analyzer detections whose txids are absent from the exported emulator
transaction universe are reported as `out_of_scope_detected_txids`. They are
not silently discarded or classified as false positives because the producer
label set contains no observation for them. Unknown emulator labels are counted
in `unknown` and excluded from TP/FP/TN/FN rate denominators.

The unified report and `compare-versions` use the same scoring function.
Each version's `against_labels` includes `out_of_scope_detected` and the sorted
`out_of_scope_detected_txids`. A difference carries `is_coinjoin` only when
the producer supplied a known label. Detection and pairwise clustering both
compute F1 as `2 TP / (2 TP + FP + FN)` before rounding. F1 is zero if all
positives were missed or wrong, and null if TP, FP and FN are all zero.

The analyzer-agreement fields have a different meaning from the ground-truth
matrices: `matched_by_both`, `missed_by_blocksci`, and `blocksci_only` compare
the two detector outputs and do not by themselves establish a true positive,
false negative, or false positive.

In `summary`, let B be the BlockSci TXIDs, C the effective coinjoin-analysis
TXIDs and M their intersection. The union includes every TXID either reported.

| Field | Formula | Empty denominator |
| --- | --- | --- |
| `blocksci_coverage_by_coinjoin_analysis` (legacy alias `blocksci_agreement_rate`) | size of M / size of B | 1 if both empty, otherwise 0 |
| `coinjoin_analysis_coverage_by_blocksci` | size of M / size of C | 1 |
| `txid_jaccard` | size of M / size of the union | null |

A shared TXID counts in M even when the analyzers disagree on a field.
`divergences.shared_tx_mismatches` reports these differences separately.

The producer logs/events and manifest are run evidence and must be preserved.
Historical runs without the manifest intentionally produce unavailable metrics
when re-exported; regenerate them with a rebuilt emulator image rather than
inferring completeness from file presence.

External mode has no emulator labels and retains
`evaluation_scope = "baseline_agreement_only"`.

## Scenario funds check

`summary.scenario_checks.input_sats_within_scenario_funds` bounds a **single**
CoinJoin, not the sum of them: it holds when the largest detected CoinJoin's
`total_input_sats` fits inside the scenario's `total_initial_funds_sats`. A
multi-round scenario remixes the same coins, so every round after the first
counts the same satoshis again and the aggregate legitimately exceeds the
one-time funding — a 10-round `overactive-local` run sits around 1.5-2.3x, a
3-round `default-joinmarket` run below 1x. Up to schema 1.7 the check compared
that aggregate against the funding and therefore reported `false` on every
multi-round Wasabi run; since schema 1.8 the aggregate is reported as
`coinjoin_analysis_input_sats` with `coinjoin_input_sats_to_funds_ratio` (both
informational, the ratio being the remix factor) and `max_coinjoin_input_sats`
carries the value the check actually tests.

## Scenario wallet-count check

`summary.scenario_checks.wallet_count_matches` is protocol-dependent, and
`wallet_count_rule` records which rule was applied:

- **Wasabi (`exact`)** — every scenario wallet registers over the run, so the
  observed wallet count must equal `scenario_wallet_count`.
- **JoinMarket (`subset`)** — a taker picks a fixed number of counterparties per
  round (4 by default), so makers that are never chosen never appear in a
  CoinJoin. `default-joinmarket` runs 2 takers and 8 makers over 3 rounds and has
  legitimately produced 7 to 10 observed wallets. The check therefore only
  requires `0 < observed <= scenario_wallet_count`.

Before schema 1.8 the rule was equality for both protocols, so JoinMarket runs
reported `wallet_count_matches: false` on nearly every run; in an older report
that `false` is a false negative, not a finding.

## Wasabi threshold precedence

When the optional `inputCount` argument is absent, BlockSci requires 50 inputs
before `CoinjoinUtils::FirstPostZkSNACKsBlock` and 20 from that block onward.

The pipeline and exporter leave the option unset by default, so BlockSci uses
the height-aware production threshold. An explicit `min_input_count: N`
overrides that threshold, and the run manifest records that override as `N`;
no override is recorded as `null`. Overrides must be positive integers; zero,
negative, and non-numeric values are command-line errors.

When supplied, the override is passed to the raw BlockSci detector. Clustering
receives that detector's transaction set through
`CoinjoinClusterManager.create_clustering_from_txes`, so it uses the same Wasabi 2
input threshold without running detection again. JoinMarket clustering likewise
uses the protocol heuristic's set. This requires a BlockSci build with the new
binding; older builds report clustering as unavailable with a rebuild hint.

Small regtest Wasabi rounds generally need an explicit `min_input_count`.
The analysis stores `blocksci.heuristics.wasabi2_threshold_change_block`
from the build that scanned the chain. If all observed emulator heights are
below this boundary and the default thresholds yield no detections, the JSON
and Markdown reports include `wasabi_production_threshold_zero_detections`.
Reports omit this warning when the analysis lacks the boundary.

## Native defaults for the subset scan and clustering

The four `joinmarket.*` options configure only the deprecated subset comparison.
Omitted or null settings leave the corresponding keyword to BlockSci. An explicit
zero fee is an override. The analysis artifact keeps the requested options in
`parameters` and the scanning build's `Blockchain.subset_matching_defaults()` in
`subset_matching_defaults`. The report combines them for the manifest and the
subset comparison. An older build can still run the scan with its own defaults.
Without that metadata the report leaves unspecified values null.
Clustering uses the native `max_distance` default unless the caller overrides it.

## BlockSci bulk detector APIs

- `filter_coinjoin_txes_raw` returns every transaction-level heuristic match
  in the requested range. The report exporter and the mainnet scan use it for
  every CoinJoin type; for JoinMarket it runs `isJoinMarketCoinJoin`, which
  requires at least five outputs of the mix value and rejects any other
  repeated amount, including repeated change. It first excludes rounds
  recognized as Wasabi 1, Wasabi 2, Whirlpool or Ashigaru.
- `filter_coinjoin_txes` is a separate linked-transaction API. It returns both
  endpoints of connections between matched transactions and excludes isolated
  matches. It is useful for linked-chain analysis, not detector metrics.
- `scan_coinjoins_by_subset_matching` directly scans the range with the
  selected subset-matching detector (`possible` / `definite`) and returns
  `(detected, skipped)`. `skipped` records searches that reached the
  configured depth limit. This detector is not protocol-specific: it matches
  equal-value outputs fundable by distinct input subsets and does not exclude
  Wasabi, Whirlpool or Ashigaru. BlockSci deprecates it because its
  backtracking is exponential in the input count. The analysis still runs it
  on JoinMarket emulator runs, never on an external chain, and the report keeps
  its result only as the `blocksci_subset_matching` comparison; the
  `--joinmarket-*` options configure that comparison alone.

When the installed BlockSci module lacks the raw binding, the exporter uses
the per-transaction protocol detectors. Mainnet `compare-versions` checks all
protocols in a single traversal on these builds. Both paths include isolated
rounds.

On every path (Docker and PBS, serial and parallel), these detector results and
the associated integration diagnostics and clustering assignments are persisted
by `exporters/worker.py` as `blocksci-analysis_data/blocksci_analysis.json`
(schema 1.3, whose BlockSci records carry `block_time` and whose `subset_matching` holds the deprecated
JoinMarket scan; no other schema is read). Report assembly reads only this artifact
and never scans BlockSci itself. It requires the artifact's run ID and detector parameters to exactly match the
requested report; a mismatched or stale artifact fails rather than being
silently combined with a different baseline.

Every S3 parsing workflow, including `combined`, separates that analyzer artifact
from the archived index. `blocksci-parse_data/manifest.json` schema 1.1 identifies the
run, BlockSci image, exported maximum block, archive (a zstd-compressed
`blocksci_index.tar.zst`, the same backup format as the persistent index's), its
members and SHA-256.
Consumers check the manifest and stream the archive through decompression and
extraction while computing SHA-256, accepting only regular files below the members.
They may use the extracted index only after the entire transfer, extraction and
checksum verification succeed and the files match `files.txt`. A successful
S3 download alone does not prove that the parsed chain is valid. Standard detector output retains the same
`blocksci-analysis_data/blocksci_analysis.json` contract regardless of whether
it came from the combined or reusable workflow, so report semantics do not
change.

The same cache schema can represent emulator data, an external Bitcoin Core
coin directory, or an imported BlockSci index; `source_kind` and `network` in
the manifest preserve that provenance. Notebook and custom-script consumers
operate only on the verified index. The standard detector remains tied to
emulator label and exported-block inputs, so importing external chain data
does not by itself create a unified emulator-comparison report.

## Native detector evidence

The analysis job records each BlockSci input and output's `address_type` from
the binding's enum. The report adds Bitcoin Core's `script_type`, `script_hex`
and `script_asm` from the exported blocks, keeping both sources separate.
Missing BlockSci types stay absent. On the baseline side a missing height can
still be filled from the exported block and marked `block_height_inferred`.

After the independent bulk scan the same BlockSci build can explain a decision
with `heuristics.explain_wasabi2(tx, min_input_count)` or
`heuristics.explain_joinmarket(tx)`. Both use the scan's C++ predicates.
Emulator targets are verified producer rounds present in the index, including
misses. External targets are baseline transactions in the scan window.
The optional `heuristic_explanations` map in analysis schema 1.3 stores all
applicable checks. The bulk scan still stops at the first rejection.
A trace inconsistent with the scan fails validation. A build without these
methods still supplies detections.

Report schema 3.4 exposes the native decision as
`transactions[txid].coinjoin_analysis.blocksci_heuristic_explanation.is_coinjoin`
alongside `rules` and `failed_rules`. Each failed rule appears once in evaluation
order. The optional `violations` list identifies affected inputs and outputs by
zero-based index, value in satoshis and, for repeated amounts or addresses,
occurrence count. A single output can violate several rules. For example, a
repeated change amount below the minimum appears under both rules.
The optional `skipped_rules` list identifies checks whose prerequisites were
missing, such as change checks when several amounts tie for the mix.
Older traces may contain only the first failure. Without a trace the explanation is absent
and the Markdown flags the missing evidence on missed rounds. The Python
approximation in older reports could accept repeated JoinMarket change.
Detection counts and metrics always use the bulk results.

## PBS template inputs

Before rendering a PBS script, the pipeline validates shared-storage paths,
positive CPU counts, memory/scratch size grammar, walltime components, job and
stage tokens, and container-image characters. Invalid values raise `PBSError`
and are not interpolated into PBS directives or shell assignments.

Stage command bodies are generated internally by the pipeline
(`execution/pbs/commands.py`) and are the only shell a job runs in its container;
everything else reaches the PBS worker as `settings.json` values, never as shell.

## Unified report top-level keys

Every key is present in every report; one that does not apply is `null`.

| Key | Content |
|---|---|
| `schema_version` | Report schema (`exporters/common.py` `SCHEMA_VERSION`). Schema 3.4 uses native BlockSci diagnostics. Schema 3.3 dropped `run_manifest.execution.reproduction_command` and `run_manifest.source_commits`, which no PBS job could fill: the launch's command and pipeline commit are in `research_manifest.json`, the emulator is named by its image digest. |
| `run` | Run ID, start time, scenario, CoinJoin type, BlockSci minimum input count, mode and network; the other detector parameters are in `run_manifest.detector`. |
| `run_manifest`, `run_manifest_comparison` | The report compares scenario hash, mode, network, engine, detector, mapping options, images and digests, exporter tree, individual inputs (including the declared coordinator logs), exported blocks, label availability (`independent_emulator_labels`) and the report option `skip_clustering` with the previous report. `matches` is null without a previous manifest. |
| `run_manifest.exported_blocks` | Count and SHA-256 of the compact, sorted JSON map from each exported `block_*.json` filename to the SHA-256 of its bytes. An empty set hashes `{}`. Older reports without this field cannot establish block integrity. |
| `warnings` | `[{code, message}]` includes `wasabi_production_threshold_zero_detections` for zero Wasabi detections under the production threshold at regtest heights and `scenario_incomplete` for an unmet round target. |
| `integration_diagnostics` | Image provenance, chain height and exported-target checks of the BlockSci analysis. |
| `scenario`, `emulator_data` | The scenario and the producer-label summary and provenance. |
| `scenario_completion` | Round target and observed progress, independent of stage success. Null for external runs and scenarios without a positive round target. |
| `detector_evaluations`, `evaluation_scope` | Confusion matrices of both analyzers against producer labels, and which comparison the metrics stand for; `detector_evaluations.dumplings` when the run has the Dumplings stage. |
| `clustering_evaluation` | Pairwise precision and recall of BlockSci clusters against wallet ground truth. |
| `blocksci_subset_matching` | JoinMarket emulator runs only: the deprecated subset-matching scan against coinjoin-analysis and the protocol heuristic, with the transactions its search gave up on. Its confusion matrix is `detector_evaluations.blocksci_subset_matching`. |
| `coinjoin_mappings` | Wasabi mappings and Sake results, when the run computed them. |
| `dumplings` | Dumplings over the exported regtest chain next to BlockSci, when the run has the Dumplings stage: its parameters, protocol counts and the txids only one of the two found. Only CoinJoins Dumplings gave the run's protocol count as detected (`wasabi2`; JoinMarket rounds are Dumplings' `other`); rounds it gave another protocol are listed in `other_protocol_txids`. |
| `coverage` | External mode only: the BlockSci scan window and how much of the baseline falls in it. |
| `baseline_filter` | The false-positive lists applied to the baseline and the transactions they removed. |
| `liquidity_evaluation` | Pool liquidity from ground truth, coinjoin-analysis and BlockSci, and fin of large wallets and groups. |
| `summary`, `divergences`, `transactions` | Counts, the analyzer disagreements and every compared transaction; its `coinjoin_analysis` side has the round's `broadcast_time`, its `blocksci` side the block's `block_time`. |

For a round target, `requested_rounds` comes from the scenario. `completed_rounds` counts
independently labelled CoinJoins, falling back to the emulator's `data/early_end.json`
when labels are unavailable. With neither source, the count, `completion_ratio` and
`complete` are null. The flag means that the target was reached or exceeded.
`early_end` indicates an explicit emulator record and `reason` is null without a recorded reason.
A short run adds a `scenario_incomplete` warning even without the record. For the default
report, the exporter also writes the progress object to `coinjoinPipeline_data/scenario_incomplete.json`
on short runs so the Lab can flag them from an object listing. A repeat default export that
confirms completion clears that marker locally and after a successful S3 upload. An unknown
round count leaves a previous warning in place. The emulator's `early_end.json` stays intact.
A successful report can therefore cover a partial experiment. Detection recall still uses
actual labelled transactions. Exclude short runs from analyses requiring the full round horizon.

## Liquidity evaluation

`liquidity_evaluation` in `unified_report.json` (schema 3.0) follows the
transaction-centric pool liquidity of Svenda et al., PETS 2026, section 4.3.2.
`pipeline/exporters/liquidity.py` classifies every coinjoin input and output
three times:

- Ground truth: the producer coinjoin labels mark the mix boundary and the
  exported blocks give each output's spender. An input from a coinjoin is
  `MIX_REMIX`, any other input `MIX_ENTER`; an output spent by a coinjoin is
  `MIX_REMIX`, by another transaction `MIX_LEAVE`, and an unspent one
  `MIX_STAY`. Wallet ownership comes from the same address mapping as the
  clustering evaluation.
- Observed: the `mix_event_type` coinjoin-analysis wrote into
  `coinjoin_tx_info.json`.
- BlockSci (`liquidity_evaluation.blocksci`): the analysis stage passes the
  CoinJoins BlockSci detected to `Blockchain.classify_coinjoin_mix_events` and
  stores the result as `mix_events` in `blocksci_analysis.json`. The detected
  set is BlockSci's mix, so a missed CoinJoin leaves its inputs and outputs
  `missing` (`unclassified_coinjoins`) and its remixes look like leaves, while a
  false positive (`extra_coinjoins`) turns the inputs it funds into remixes. An
  older BlockSci image or analysis artifact makes the subsection
  `available: false` with a reason.

Each gives the interim pool liquidity (inflow minus outflow, an outflow charged
to the coinjoin that created the output), its variant charging only outputs that
leave within `WINDOW_COINJOINS`, the outstanding unmoved outputs and the actively
remixed liquidity. `unmoved_window` holds outputs classified as `MIX_STAY` or
`MIX_REMIX` whose next spend is at least the window away (or unknown). A remix
input retires its previous outpoint before new outputs are added. `MIX_LEAVE`
outputs are excluded: interim already subtracts their value at creation.
`active_remix` is interim minus this outstanding value; like interim it does not
subtract CoinJoin fees. These retrospective metrics use the recorded future
spender, not a forecast of which coins will remix. Mainnet analysis uses a
one-month window; an emulated run lasts hours, so the window counts later
coinjoins instead. Datasets exported before this correction accumulated all
slow outputs permanently; re-export into a separate evidence directory to
recompute those two series without overwriting the original artifacts.

The ground truth is also split by wallet. A wallet whose own interim liquidity
reaches at least half of the pool's at its peak is a large wallet. For each,
`fin` measures what the observed curve reveals: the wallet's share of the inflow
in the coinjoin with the largest observed inflow, and the wallet's share of the
value leaving the mix in the descending part of the observed curve (from its peak
to the lowest point after it), compared to its share of all leaving value
(`lift`). This is the attribution argument of section 5.3.

`postmix_spends` checks the emulator's spend schedule
(`coinjoin_emulator_data/data/postmix_spends.json`) against the exported blocks.
A JoinMarket spend lists one transaction per swept mixdepth under `txids`; it is
confirmed once all of them are mined.
The per-event dataset is written next to the report as `liquidity_dataset.json`
and `liquidity_events.csv`. Without emulator data or independent coinjoin labels
the section is `available: false` with a reason.

Both normalized analyzer records and the JSON and CSV liquidity exports
describe output values in satoshis. `output_value_frequency` counts outputs
of that value in the same transaction. `is_repeated_output_value` is true
for frequencies of at least two. `is_wasabi2_denomination` tests membership
in the analysis artifact's optional `wasabi2_denominations` set exported by
BlockSci, independent of repetition or the detected protocol. Without that
set the flag is null. All three are null for missing amounts and blank on CSV input rows.
The liquidity dataset keeps `is_standard_denom` as its legacy repetition
flag. The analyzer record preserves the source's flag when supplied.
