# Replaying the report exporter

Run the exporter on exactly the same recorded inputs before and after a change.
Use the checkout's editable install and fresh destination directories. The script
copies the input trees so that the label verifier sees the original relative paths.
It leaves the original reports alone and uses the detector settings from each
BlockSci analysis. No chain parsing, registry lookup or cluster access is needed.

```bash
uv run python scripts/report_regression.py --out coinjoin-runs/check-before RUN_DIR ...
# Apply the exporter change before the second command.
uv run python scripts/report_regression.py --reference coinjoin-runs/check-before \
    --out coinjoin-runs/check-after RUN_DIR ...
```

In `comparison.json`, `inputs` lists differences in the recorded input hashes or
exported block digest. `analytics` lists changed report fields, including transactions,
skipped transaction IDs, divergences, metrics and diagnostics. It also checks the
bytes of the emulator ground truth and liquidity JSON and CSV when present.
Either group makes the command fail. Differences in manifest metadata and the
scenario source path are reported separately under `provenance`.

The local check on 2026-12-13 used the exporters at `c26fe58` as its reference.
Both refactoring passes produced schema 3.3, including the final file-independent report builder. The analytical and input differences were empty
for all three runs. Only the exporter tree hash and the absolute scenario path changed.

| Stored run | Transactions in comparison | Original integration diagnostics |
|---|---:|---|
| `oven-queue-s4-20261205` | 3 | ok |
| `2026-12-05_06-53-00_default-joinmarket` | 4 | missing image digests |
| `2026-12-05_06-08-44_liquidity-postmix-smoke` | 6 | missing image digests |

The local copies and comparison are in `coinjoin-runs/report-regression-20261213/{reference,verified,pure}/`.
All three runs had verified producer labels, cluster assignments and liquidity data.
They had no standalone Dumplings or mappings input. The check covers report assembly,
not the correctness of the original detectors or the deployment.

## Local integration checks on 2026-12-13

The working tree was based on `c26fe58`. These were targeted checks on the host.
The evidence directory is `emulation_logs/_test-results/refactor-20261213-pGQy5k/`.
The large run outputs are kept locally and excluded from Git.

- **Wasabi.** `short.json` is `overactive-local.json` with a distinct name and
  three rounds. The run `e2e-20261213t192646CET-2403302` used k3d, MinIO, OpenPBS
  and Apptainer. The PBS history matched the four planned jobs, their CPU,
  memory, walltime and all three prerequisites of the report. See
  `wasabi-plan.json`, `wasabi-jobs.log` and `pbs-vs-plan.json`.
- **Results.** In `k3d/wasabi/unified_report.json`, 3 of 3 rounds completed.
  BlockSci, coinjoin-analysis and Dumplings each had 3 TP, 0 FP and 0 FN.
  The two liquidity classifications agreed with all 241 labelled events.
  The scenario had no post-mix spends. Clustering recovered none of
  1,014 same-wallet pairs, with no false merges and undefined precision.
  The chain counts agreed at 240 blocks. Overall diagnostics were `not_ok`
  because three local images lacked IDs and repository digests in the report.
  Local Docker IDs are recorded separately in `docker-ids.txt`. Comparing
  each analyzer with a second name for the same image returned `identical`.
- **Checkpoints.** `tests/test-mainnet-sync-local.sh regtest` exercised seven
  generations, including growth from 1,200 to 1,400 blocks, backup recovery,
  refusal of an incomplete dataset, clearing, and reindexing after a rebuild.
  See `checkpoints/mainnet-sync-regtest/result.json`.
- **Index reuse.** `tests/test-bitcoin-block-archive-s3-minio.sh` parsed heights
  0–1, then updated through height 3 into another run. The supplying run in
  `archive-plan.json` matched `block-archive/blocksci-update-manifest.json`.
  Block fields and transaction hashes matched a fresh parse.
- **Resuming.** `resume-check.sh` reconstructed a checkpoint from the stored
  `oven-queue-s4-20261205` inputs on a private MinIO instance. With both
  analyzer markers present and the baseline file missing, the conductor
  refused to submit the report. After supplying the file it submitted only
  the report. PBS used the bundled 20-minute limit despite a local 35-minute
  value, and the report used the original detection threshold of 5 instead
  of 15. A concurrent resume failed locally and left the successful S3
  outcome intact. See `resume/history.txt`, `resume/conductor.log` and
  `resume/overlap.log`. The input hashes and analytical fields matched the
  offline replay. The scenario path and image references differed.

The Wasabi test skipped the longer interruption and retry controls
(`E2E_CONDUCTOR_CASES=0`). The separate resume check used previously generated
outputs. It did not interrupt a running Kubernetes emulation. No test used MetaCentrum.
