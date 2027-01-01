# PBS stage contract

How the pipeline frontend and PBS compute jobs coordinate. The implementation
lives in `src/coinjoin_pipeline/execution/pbs/`, with the job scripts in its
`templates/`; this page documents the on-disk protocol so that changes on either
side stay compatible.

Every S3 job is `directives()` (`pbs/scripts.py`) and a few lines of shell that
`render_python_stage` (`pbs/renderers.py`) writes: they put the worker's modules
(`scripts.STAGE_RUNTIME_MODULES`, all in `src/coinjoin_pipeline/node/`:
`stage_runtime.py`, the job modules `analyzer_jobs.py`, `blocksci_jobs.py` and
`blocksci_analysis_jobs.py` with their shared `blocksci_index.py`, `stage.py`,
`stage_settings.py`, `apptainer.py`, `s5client.py`, `index_store.py`, and the run layout
`exporters/artifact_paths.py`), any helper the job needs
(`node/block_archive.py`, `node/blocksci_notebook.py`), a `settings.json`
and a three-line `run.py` into `$SCRATCHDIR/.stage-runtime`, and run `python3 -s
run.py settings.json` (Python 3.8 syntax, standard library only). Each module lands at
its path below `src/`, or below `pipeline/` for the run layout, with empty package
markers, so the node imports it exactly as the frontend does; `run.py`'s directory
comes first on `sys.path` and `-s` leaves out the user's site-packages, so an
installed `coinjoin_pipeline` never shadows the shipped one. The renderers validate
the options and assemble the settings; the worker does the work. `settings.json` names
the stage (its markers and logs) and the `job` function, since several jobs share a
stage name. All s5cmd calls go through `S5Client`, which drops every `AWS_*` variable
of the node. The mappings job runs the enumerator and Sake from `templates/mappings_run.sh`.

## Stages

| Stage name          | Submitted by                          | Template                          |
|---------------------|---------------------------------------|-----------------------------------|
| S3 analyzer variants | `pbs-from-s3`, `full-run` | `analyzer_jobs.py` (`coinjoin_analysis`), `blocksci_jobs.py` (`blocksci`) |
| S3 mainnet baseline | `pbs-from-s3`, `stages.analysis` and `dumplings_uri` | `analyzer_jobs.py` (`dumplings_baseline`) |
| S3 `coinjoin-mappings` | Wasabi `stages.mappings` | `analyzer_jobs.py` (`coinjoin_mappings`) running `mappings_run.sh` |
| S3 `dumplings` | `stages.dumplings` | `dumplings_jobs.py` (`dumplings`), shipped only with this job |
| S3 `blocksci-parse` | reusable BlockSci workflow | `blocksci_jobs.py` (`blocksci_parse`) |
| S3 `blocksci-update` | versioned incremental cache update from a coin directory or the block archive | `blocksci_jobs.py` (`blocksci_update`) |
| S3 cached work | `analyze` over a reusable parse | `blocksci_analysis_jobs.py` (`blocksci_analysis`) |
| S3 `blocksci-backup` | `blocksci.task backup` of a persistent index | `blocksci_jobs.py` (`blocksci_backup`) |
| S3 `unified-report` | BlockSci detect selected, after selected analyzers; a `full-run` also needs coinjoin-analysis | `analyzer_jobs.py` (`unified_report`) |

## Unified report inputs

`execution/plan.py:report_artifacts` declares the required files and the report
output once. `Artifacts.downloads` combines the input prefixes with the parent
directories of those files, preserving order and removing duplicates. The
renderer sends `downloads`, `required_files` and `outputs` in `settings.json`.
The worker downloads those directories, checks every required file before
starting the report container and verifies the outputs before publishing them.

Mappings and Dumplings add their JSON results to the required files only when
selected. The wallet metadata remains optional. A result supplied by an
upstream job is checked on the node after the job succeeds. Reused files
are checked in the bucket before submission. The exporter tree is staged
separately. The JSON report format and run paths stay unchanged.

## Marker files

All coordination state lives in the run directory under `.pbs/`:

- `.pbs/<stage>.jobid` — the `qsub` job id and a newline, written atomically
  right after submission. Watch, overlap detection, cancellation and
  scenario-lab read it; it is never pruned. S3 submissions also copy it to
  the run prefix, where `status --s3-job-ids` reads it for a run with no
  local record.
- `.pbs/<stage>.done` — written by the job's `on_exit` trap on exit status 0.
- `.pbs/<stage>.failed` — written by the trap on any non-zero exit status.

The frontend strictly removes each stage's two exact
remote marker keys immediately before `qsub`; a missing object is accepted,
but permission, endpoint, or failed-deletion errors abort submission. PBS
compute jobs never remove remote markers, avoiding a queued old attempt
deleting a newer attempt's marker. S3 jobs upload markers to
`<artifact-uri>/<run-id>/.pbs/` instead of writing them locally.

For `pbs-from-s3` with `stages.analysis` and `stages.blocksci`, the analyzer jobs have no
dependency on each other. The report-only job uses
`afterok:<coinjoin-analysis-job>:<blocksci-job>` and therefore runs only after
both analyzers have uploaded their S3 outputs successfully. The BlockSci job
persists `blocksci-analysis_data/blocksci_analysis.json` containing normalized
detector records, the deprecated JoinMarket subset-matching scan, integration diagnostics, and address-cluster
assignments. The report job consumes that artifact and does not load BlockSci,
its parsed index, or raw Bitcoin data. A blocksci-only S3 submission also submits
a report job after BlockSci, consuming the baseline already stored in that run.
The artifact reader accepts only schema 1.3, which records its mode. It also
checks optional native Wasabi 2 and JoinMarket explanations against the bulk
detections. The BlockSci job selects emulator targets from verified producer
records after scanning, so the baseline job can still run in parallel.
Parse and update jobs now stage and mount the shared `exporters/worker.py` payload.
The worker publishes outputs first (even after a failure), then the terminal marker:
a failed output or marker upload turns success into that upload's exit status, TERM
ends the job with 143, and any other failure keeps its own status. After the markers
it empties `$SCRATCHDIR` with MetaCentrum's `clean_scratch`, or by deleting its
contents where that tool is missing.

For Wasabi 2 with `stages.mappings`, the S3 mappings job downloads
`coinjoin-analysis_data/coinjoin_tx_info.json`, keeps the
enumerator/Sake partial-result semantics, and uploads
`coinjoin-mappings_data/`. When coinjoin-analysis is submitted in the same
command, mappings uses `afterok:<coinjoin-analysis-job>`. When BlockSci is also
selected, report assembly is decoupled and depends on coinjoin-analysis,
BlockSci, and mappings so `coinjoin_mappings.json` is included in the report.
A mappings-only `pbs-from-s3` submission consumes an existing baseline and does
not create a report.

`stages.dumplings` is on by default for a `full-run` over S3 that runs an analyzer
(`context.resolve_configuration`; a file can set it to `false`) and off for `pbs-from-s3`.
With it, the S3 Dumplings job downloads only
`coinjoin_emulator_data/data/btc-node/`, rebuilds each raw block from the exported
`getblock` JSON (the rebuilt header must hash to the exported hash), submits blocks
1..tip to a fresh regtest Core started with `-networkactive=0`, and runs
`Dumplings.Cli sync --network=regtest --startheight=1 --include-tip --frozen-height=<tip>`.
On regtest Dumplings applies every protocol rule from block 0, and the run's
`min_input_count` becomes `--min-ww2-inputs`, so it uses BlockSci's threshold (unset:
Dumplings' own 15). It uploads `dumplings_data/` (`dumplings_detection.json`, `Scanner/`,
`logs/`) even when the scan fails, and waits only for the emulation upload. The report job
then also downloads `dumplings_data/`. A `pbs-from-s3` with `stages.dumplings` alone adds
Dumplings to a finished run: it needs the baseline and the BlockSci analysis already in the
run prefix and resubmits only the report after Dumplings. The frontend checks
both `coinjoin-analysis_data/coinjoin_tx_info.json` and
`blocksci-analysis_data/blocksci_analysis.json` before submitting Dumplings.
It checks each file only when this invocation reuses it. The report also
requires the staged exporters even if no BlockSci job is scheduled.

Every S3 parser publishes
`blocksci-parse_data/{blocksci_index.tar.zst,blocksci_index.tar.zst.sha256,manifest.json}`;
there is no loose `blocksci_data/` upload. `combined` parses and analyzes in one
job, while `reusable` publishes the index from a separate `blocksci-parse` job
before dependent analysis. Both use the same schema-1.1 manifest and archive,
compressed with `zstd -3` using the job's requested `ncpus` threads.
The dependent `blocksci-analyze` job never invokes `blocksci_parser`.
The report job depends on `blocksci-analyze`, not on `blocksci-parse` directly.
With `cached`, parsing is omitted and the saved index is restored.

A run's index is a backup in the format of the persistent index's (below): the
parser's `blocksci_data/` gets `files.txt` and `manifest.json` like a persistent
index, and `S5Client.replace_backup` publishes it, so run caches, the persistent
index backup and the mainnet checkpoints share one writer and one reader. Upload
hashes the compressed stream on its way into `s5cmd pipe` (s5cmd 2.2 or later, checked by the job
before it packs anything; the frontend never streams and needs only 2.1 for `sync --exclude`). The checksum uploads after the archive and the manifest uploads last.
Before replacing an index, the old completion manifest is removed. Restore
fetches only the manifest first and checks its run and image, then
`IndexStore.restore` extracts the archive beside the index while hashing it. An
incomplete marker remains until the complete stream, its members and `files.txt`
are verified. No analysis or notebook starts on failure.
No emulation index is retained on multijob storage; persistent mainnet index
locations, locking, update and backup lifecycle remain unchanged.

`blocksci.workflow: cached` with `blocksci.task: update` is the only S3 parser
resume path. It requires a source cache run, a different fresh target run,
and the source cache's block source: an external Bitcoin coin directory under
`/storage` for an `external-bitcoin` cache, or the `bitcoin-block-archive` S3
prefix for a `bitcoin-blocks-s3` cache (BlockSci remembers each block by file
number and offset, which only that source resolves). Before submission,
the frontend verifies that the source manifest exists and that the entire
target run prefix is empty. The `blocksci-update` job then verifies the source
manifest and archive checksum, requires matching BlockSci image and network,
extracts the index, rewrites its run-local parsed-data path and inclusive
maximum height, and invokes only `blocksci_parser ... update`—never
`generate-config`. On success it publishes a new schema-1.1 cache whose
manifest records `cache_operation`, `source_run_id`, and
`source_exported_max_block`. From the block archive the job downloads every
sidecar, refuses the update unless the digest of the files the source cache
scanned (`block_archive_index_sha256`, through `block_archive_last_file`) still
matches, and downloads only that last file onwards plus older files holding a
height above the source maximum. The source run is never modified. A failed target
is not reusable as a target; choose another fresh `--run-id` after diagnosis.

Scripts, external comparisons and notebooks with `workflow: cached` may read
another run's cache read-only with the same `blocksci.cache_source_run_id`.
The frontend applies the same preflight (source manifest present, target
prefix empty); the job streams the source archive, requires its
manifest `run_id` to be the source run, and writes outputs, `.pbs` markers,
logs, and a copy of the source manifest (`blocksci-cache-manifest.json` in the
output directory) under the target run only. Plain `analyze` cannot use a source cache
because it reads the emulator data of its own run. For a custom script,
`blocksci.pin_height` and the half-open `blocksci.scan_start_height` /
`blocksci.scan_end_height` are exported as `BLOCKSCI_MAX_BLOCK`
(`pin_height + 1`, the block count `Blockchain(config, n)` opens),
`SCAN_START_HEIGHT`, and `SCAN_END_HEIGHT`.

A persistent index replaces the S3 cache for mainnet: `blocksci.index_dir`
(`blocksci.index_dir`) names a working copy under `/scratch/multijob-<location>/`
or `/storage/`, optionally with an S3 backup prefix `blocksci.index_backup_uri`
(`blocksci.index_backup_uri`). A working copy on multijob scratch requires
`pbs.blocksci.multijob: <location>`, which adds `:multijob=<location>` to the
job's `select`. `parse` (from a block archive or an external Bitcoin datadir)
parses straight into the directory and refuses one that already holds an index;
`update` needs no `blocksci.cache_source_run_id` and updates in place. A backup,
scripts, external comparisons and notebooks read it. Every job binds the directory at its own
path, links `parsed/` into the run and keeps `config.json` run-local
(`node/index_store.py`, which the mainnet synchronization jobs use too).

Writers (`parse`, `update`) take an exclusive lock and readers (`backup` and the
analyses) a shared one,
held as directories under `<index>/.lock` that are renamed into place (atomic on
NFS and BeeGFS without `flock`). Each entry holds the PBS job ID and an expiry
600 s past the walltime, after which another job clears it; an entry whose job
`qstat -x -f` reports ended (`F`, `X`, `C`, or no longer known) is cleared at once,
and a PBS rerun clears the entry of its own earlier attempt. A job waits up to
half its walltime for the lock, then fails. A copy is complete when it has no
`.writing` marker and its files match `files.txt`; writers set `.writing` until
they record `config.json`, `manifest.json` (the S3 cache fields an update reads,
with `"storage": "persistent"`, `index_dir` and `published_at`) and `files.txt`.
`index_store.index_manifest` builds the schema-1.1 fields for every writer (the
S3 cache, `parse`/`update` of a persistent index and the mainnet-sync BlockSci
job) and `IndexStore.publish` records them, so the index jobs accept an index
that mainnet-sync wrote and the reverse. `parse` refuses a directory
with a manifest and a prefix that already holds a backup. An `update` first
reconciles: a missing or incomplete working copy is replaced by the backup.
The old copy is deleted first, the archive is extracted into `.restore-<job>`
inside the index directory while its SHA-256 is checked, and only then moved
into place and checked against `files.txt`.
Readers never restore; they fail and name the update that does.

The prefix holds one backup: `<index_backup_uri>/blocksci_index.tar.zst`
(`config.json`, `files.txt`, `manifest.json`, `parsed/`), its `.sha256`, and
`<index_backup_uri>/manifest.json`. A `backup` job first deletes the manifest
and the old archive, so S3 never holds two copies and there is no valid backup
until it finishes. The archive is streamed `tar | zstd` into `s5cmd pipe`
in 256 MiB parts, since a stream cannot
grow its parts and S3 allows 10,000 of them; its S3 size must match the uploaded
stream before the manifest is written: the index manifest plus `archive_uri`,
`archive_sha256`, `archive_size`, `members`, `member_bytes`, `upload_validation`
and `uploaded_at`. The archive is not read back. A restore reads that manifest,
verifies the SHA-256 while extracting and accepts only regular files and
directories below `members`. `S5Client.replace_backup` and `restore_backup`
(`node/s5client.py`) are the only writer and reader of this format; the
mainnet checkpoint job writes its index and Core backups with the same calls, so
a backup of either job restores in the other. The job records the index manifest as `blocksci-index-backup.json`
in its run. Neither `parse` nor
`update` writes a backup. Analyses copy the index manifest next to their outputs as
`blocksci-index-manifest.json`. `tests/test-persistent-index-local.sh` runs the
rendered jobs on one host with Docker in place of Singularity.

`blocksci.index_state_uri` (only with `parse`,
`update` or `backup` of a persistent index) gives those jobs one fixed S3 prefix
in place of `<artifact_uri>/<run_id>/`. The stage header then sets `RUN_PREFIX`
to it and `LOG_PREFIX` to `<prefix>/logs/<run_id>`; every other job keeps
`RUN_PREFIX=<artifact_uri>/<run_id>` and `LOG_PREFIX=$RUN_PREFIX/logs`. Each
submission clears its stage's markers there, refreshes `.pipeline/exporters/`
instead of reusing a staged tree, and the job replaces
`blocksci-index-manifest.json` (the working copy) or `blocksci-index-backup.json`
(the last backup). Only the logs of every run stay. The run ID still names the
PBS job and the run directory under `runs_root`.

For mainnet, `dumplings_uri` (with `stages.analysis`) replaces
the emulator input of the `coinjoin-analysis` stage. The job reads
`<dumplings_uri>/manifest.json` (written last by mainnet-sync, so a copy being
replaced has none), downloads `<dumplings_uri>/Scanner/` into scratch, checks
the file sizes against the manifest and deletes stale `*.txt.json` caches, which
coinjoin-analysis would otherwise read in place of the Dumplings files. It then
runs `parse_dumplings --action process_dumplings` (`ww2` → `Scanner/wasabi2`,
`jm` → `Scanner/joinmarket_all`) and uploads `coinjoin_tx_info.json`, the
image's curated `false_cjtxs.json` and `dumplings-snapshot.json` to
`coinjoin-analysis_data/`. The external report consumes them through
`blocksci.external_baseline_uri` and `blocksci.external_false_cjtxs_uri`. With
`blocksci.pin_height` and the scan range, the external report scans only that
window, looks up every baseline transaction's height in BlockSci (Dumplings
records hold the position in the block, not the height) and compares only the
baseline inside the window; `coverage` in the report counts the rest.
`tests/test-dumplings-baseline-local.sh` runs the rendered baseline job locally.

With `explorer_uri` the same job also keeps the CoinJoin Explorer data of the
whole chain under that fixed prefix (`analyzer_jobs.explore`, data side in
`node/explorer_output.py`, shipped only with this job). It copies the image's
curated `false_cjtxs.json`, `fee_rates.json` and the Wasabi 2 coordinator seed
(`data/wasabi2/txid_coord.json` → `Scanner/wasabi2_others/`), then runs
`parse_dumplings` for `ww1`, `sw`, `jm` and `ww2` (`process_dumplings`), and
`detect_coordinators` and `split_coordinators` for `ww2`, in that order: the
Wasabi 2 step corrects inputs that came from Wasabi 1. A protocol whose Dumplings
file is missing or empty is skipped. Whirlpool gets `--env_vars
"MIX_IDS=[...]"` with only the pools whose funding coinjoins the Scanner holds,
because `whirlpool_extract_pool` fails on a pool that started later (Ashigaru,
2025). The upload holds, per coordinator, the monthly
`data/<coordinator>/<month>/coinjoin_tx_info.json.gz` and `false_cjtxs.json`,
the compact transactions in `flows/<coordinator>.json.gz` and the comparison
baseline in `baseline/<protocol>/`. The optional `explorer_source` points to
CoinJoin Explorer's `cj_browser` directory. The job ships that directory with a
`filelock` stand-in and renders the standard site once. It publishes
`html/coinjoin-explorer-offline__<coordinator>.html.gz`, `all/catalog.json.gz`
and `all/data/<coordinator>/<month>.json.gz` for loading one month at a time.

The `coinjoin-flows-1.0` document identifies the `coordinator` and lists the
`months` in order, including empty months. Each of its filtered `rows` contains
the `txid`, UTC epoch `time`, zero-based `month` and Explorer `position` within
that month, `enter` in satoshis, `inflow` including friend remixes, `qt` (sum of
squared output value frequencies), and all `leaves` as pairs of satoshis and
seconds to spend. A missing age is null. Keep negative ages. Rows are ordered
by block time, then remix depth and block index. Explorer order can differ.
The server of Scenario Lab derives both curves and fin selections after
download. The PBS job can run independently of the Lab. The Python functions
`curves` and `curve_documents` remain available to replay experiment 39.
Experiments 48, 49 and 54 use the frozen Python reference in `node/fin_windows.py`.
PBS jobs no longer package that detector.

Gzip headers carry no name or time, so equal content gives equal bytes; only files
whose SHA-256 differs from the previous `manifest.json` (schema
`mainnet-explorer-1.0`) are uploaded, removed ones are deleted. The manifest is
removed first and written last, with the Dumplings height, the run ID, the image
and every file's size and SHA-256. Measured on vm207 over the Dumplings copy of
2023-11 (height 816 576): Wasabi 1 13 min and 21 GB, Whirlpool 21 min and 19 GB,
JoinMarket 3 min and 10 GB, Wasabi 2 over 24 GB (killed at that limit).

For Wasabi 2 a direct remix between identified coordinators, including zkSNACKs,
leaves the source pool and enters the destination pool. The monthly files keep
`MIX_REMIX` and the original burn times. The compact flows and the
private copy for Explorer interpret `coordinator_event_type` as a pool entry
(`MIX_REMIX_FROM_OTHER_COORDINATOR`) or exit (`MIX_REMIX_TO_OTHER_COORDINATOR`).
The spend curve uses the original time to spend. Unmarked remixes stay internal.
The output names the destination in `to_coordinator` and the input names the
source in `from_coordinator`. When available, `data/<coordinator>/coordinator_flows.json`
gives totals in satoshis and a `by_coordinator` breakdown. Its `from` and `to`
amounts are relative to the exported pool. The whole-protocol baseline keeps its original events.

For an individual Wasabi 2 coordinator, compact flows, Explorer staging and the
exported `false_cjtxs.json` combine the exclusions in `wasabi2`, `wasabi2_others`
and the coordinator's own directory, including supplements beside each filter.
The investigation pool `wasabi2_unknown_stdenom_rbf_notap_onechange` keeps its
own filter so the candidate transactions remain available for inspection.

For parse-only `pbs-from-s3` submissions, the producer may replace emulator
inputs with exactly one source. An external Bitcoin source is either a coin
directory under `/storage` containing `blocks/`, or a
`bitcoin-block-archive` S3 prefix containing `blk*.dat` files, each with its
schema-1 `blkNNNNN.dat.json` sidecar. For the latter the job downloads every
sidecar, then only the file prefix holding heights up to the requested maximum
plus six (`node/block_archive.py`), and fails closed unless the files are
contiguous from `blk00000.dat`, every size and SHA-256 matches its sidecar, and
the sidecars' `height_ranges` cover every height from 0 through the requested
inclusive maximum. These ranges do not prove a connected or canonical chain.
After parsing and before creating/uploading the cache tarball,
`exporters/verify_chain.py` opens the actual index with no height limit and
requires exactly `max_block + 1` blocks. It compares the target block hash to
`blocksci.expected_block_hash`,
which is mandatory for mainnet archive sources and must come from a trusted
source such as `bitcoin-cli getblockhash HEIGHT`. The PBS job makes no network
request for the checkpoint. A short/overlong index or hash mismatch fails the
stage instead of publishing a cache. Its manifest records the observed
`exported_max_block` / `exported_block_hash` and adds `block_archive_last_file`
and `block_archive_index_sha256` for a later update. Updates require a source
cache with a recorded block hash and verify that the new index preserves that
hash at the source height. Older archive caches without this hash require a
fresh parse. An external BlockSci source is a
directory under `/storage` containing `config.json` and
`parsed/chain/block.dat`; it is copied into the run layout and its
`chainConfig.dataDirectory` is canonicalized before archiving. The cache
manifest records `source_kind` and `network`. Cached `script` and `notebook`
jobs download only this cache, while `blocksci-analyze` also downloads the
emulator and exporter inputs required by the standard detector contract.

`blocksci.task: parse` submits only the cache producer. For `blocksci.task: analyze`,
select at most one of `script`, `notebook`, `jupyter: true` and `external_baseline_uri`.
A selector defaults the workflow to `cached`. The launcher validates and embeds a batch notebook
before submitting any PBS job, including the parser in a reusable workflow. When Jupyter reads
another run's cache, the new run prefix may contain only the Lab's `.notebook/initial.json` seed.
With no selector, standard detection writes
the artifact for the unified report. An external comparison downloads the
Dumplings `coinjoin_tx_info.json` and reports agreement in `blocksci-external`.

Scripts and notebooks run as `blocksci-script` and `blocksci-notebook` without
a report. A script travels with the job or is copied from shared storage.
The worker binds the saved copy read-only and uploads its hash and results in
`blocksci-custom-analysis_data/`. A local `notebook` travels in the PBS job as
a validated version 4 notebook (up to 256 KiB). It runs at start and the job
exits with its status. `jupyter: true` starts a session that can instead receive
the Lab's initial file from S3.

For either notebook mode, an optional `blocksci.notebook_vnode` adds
`vnode=<name>` to the PBS resource selection. PBS can start the job only on
that vnode when it has the requested resources. By default PBS chooses the vnode.

Notebook connection details are also published privately under
`<run-prefix>/.notebook/connection.json` while the job runs. The worker checks
the run ID and PBS job ID before publication and removes the object on shutdown;
consumers must additionally verify the job state and compute host with `qstat`.
This lets a submitting container discover Jupyter without a shared `/storage`
mount or an SSH frontend. Optional `.notebook/initial.json` holds a validated
initial `.py`/`.ipynb` file; the worker creates it exclusively in the output
directory. Custom notebook output directories must exist on the compute node,
where they are checked before Jupyter starts. The container's notebook proxy
uses direct compute-node SSH; notebook HTTP/WebSocket traffic does not pass
through a MetaCentrum frontend.

PBS resources resolve independently for each stage. The
`--pbs-{blocksci,analysis,mappings}-{ncpus,mem,scratch,scratch-type,walltime}`
options take precedence for their stage, followed by the backward-compatible
shared `--pbs-{ncpus,mem,scratch,scratch-type,walltime}` fallback, followed by
the existing stage default. `scratch_type` picks the `#PBS -l` scratch resource:
`ssd` (`scratch_ssd`, the default) or `local` (`scratch_local`, a spinning disk
on most MetaCentrum nodes); `$SCRATCHDIR` points at whichever PBS granted. The S3 report-only job has independent defaults: 2 CPUs, 8 GB RAM,
10 GB scratch, and a 1-hour walltime. Report-specific
`pbs.unified_report.*` settings use the same precedence over the shared
fallback.

## How a wait reads PBS

The wait over a shared run directory (`wait_for_pbs_marker`) went with the shared-storage
path on 2026-12-05. The wait of the remaining path is `wait_for_s3_marker`, below; these
rules of its PBS probe (`qstat -x -f <jobid>`, or `qstat -f` where `-x` is refused) hold
for every client:

- A non-zero `qstat` exit only counts as job death when stderr explicitly says
  the job is unknown/finished; any other failure (PBS server restart, network
  hiccup) is inconclusive and polling continues.
- The pipeline allows `qstat` 20 s (`QSTAT_TIMEOUT_SECONDS`). In `cj-frontend`,
  up to 5 s are for the read lock, 10 s for communication and 5 s for process
  overhead. The `qdel` limit remains 30 s (`QDEL_TIMEOUT_SECONDS`). A timeout, connection
  failure or authentication error leaves the result unknown. Only an explicit
  rejection of job history or the `-x` option warrants another query without
  history. Every client (marker waits, `status`,
  `watch`, overlap checks) maps a qstat state to queued, running or terminal through
  `pbs/status.job_phase`; only what an undocumented state means is left to each.
- A job can be reported finished (`F`) a moment before its `done` marker is
  visible in the bucket; the frontend therefore waits one extra poll cycle after seeing a
  terminal state before declaring "ended without marker".

## S3 marker wait contract (`wait_for_s3_marker`)

The `full-run` conductor checks for completion immediately. It draws a new
delay of 270–330 seconds between checks and shortens it at the deadline. The launcher's
optional wait for the conductor uses the same interval. Both use `s5cmd --json ls`
with the configured credentials file, profile and endpoint after clearing AWS_*
environment variables. They require an exact key match because `ls` also returns
longer keys with the same prefix.

- `<artifact-uri>/<run-id>/.k8s/upload.done` | `.k8s/upload.failed`
  — written by the Kubernetes uploader container.
- `<artifact-uri>/<run-id>/.pbs/coinjoin-analysis.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/coinjoin-mappings.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-parse.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-update.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-analyze.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-script.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-external.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-notebook.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/blocksci-backup.done` | `.failed`
- `<artifact-uri>/<run-id>/.pbs/unified-report.done` | `.failed`
  — uploaded by the S3 PBS job traps. A full run returns successfully only
  after the report marker is present.

`mainnet-sync` jobs publish `.pbs/mainnet-{restore,reindex,producer,blocksci,checkpoint,pack,clear}.*`
from their own worker (`mainnet_runtime.py` calls `mainnet_restore.restore` or a job in `mainnet_jobs.py`
over the shared services of `mainnet_worker.Worker`); their bodies are JSON state records,
not the `done`/`failed` lines above. The jobs are chained with `afterok`:
restore (checks the working dataset and restores missing parts), optional reindex for a rebuild, producer,
blocksci (updates the index, no backups), checkpoint (index backup, pruning,
Core checkpoint, `done.json`), pack (compresses pruned block files in S3) and,
only with `mainnet.clear_after_sync: true`, clear (empties the working dataset).
`MAINNET_SYNC_RESOURCES` in `pbs/defaults.py` is the one list of these jobs. Nothing in
the frontend waits for them; scenario-lab reads them.

Semantics mirror `wait_for_pbs_marker`: `failed` raises (`RunFailedError`, which the job
driving a full-run does not retry) and `done` returns. Reads S3 cannot answer are tried
again for up to 15 minutes in a row before the wait gives up. A failed
read still schedules a check at the start or execution deadline if the
next regular poll would miss it. If S3 stays unavailable across the execution
deadline, the first successful listing must show that the exact `done` key
was written by that deadline (`last_modified`, using synchronized clocks).
An unreadable timestamp is a storage error. A `failed` marker still takes precedence.
The probe distinguishes queued from executing work. A queued job may extend
its start deadline, but after the job is observed running its execution
deadline is absolute and is never extended (emulation:
`emulation_timeout`, default 21600 s; PBS stages: walltime + one hour).
The Kubernetes uploader has the same independent emulation timeout, so a
deadlocked controller produces `upload.failed` instead of leaving the
sidecar alive forever. A liveness *probe* replaces the local qstat fallback —
`qstat -x -f` for PBS stages and the Job plus its pods for Kubernetes — and a
terminal probe report without a marker fails the stage after one extra grace
cycle (marker uploads race job termination). Probe errors are inconclusive
and polling continues until the applicable deadline.

Extra rules for the S3 chain:

- Before submitting anything, the orchestrator refuses run prefixes that
  contain any object. This prevents stale partial artifacts as well as stale
  markers from being merged into a reused `--run-id`.
- The emulation needs an existing namespace (the pipeline never creates one); a named
  S3 credentials Secret (`artifacts.secret_name`) must predate the Job.
- S3 job scripts are submitted to `qsub` via **stdin**
  (`submit_pbs_text`). Job IDs live in orchestrator memory and are also
  persisted under the frontend's shared
  `<runs-root>/<run-id>/.pbs/*.jobid` directory for watching and overlap
  detection. Each one is then copied to `<run-prefix>/.pbs/<stage>.jobid`, so
  any frontend finds the run's jobs; a failed copy rolls the submission back
  like a failed `qsub`.
- `pbs-from-s3` holds
  `<runs-root>/<run-id>/.pbs-submit.lock` while preparing and submitting the
  graph. A later invocation refuses to overlap recorded queued/running jobs
  or jobs whose state is inconclusive. If marker cleanup or a later `qsub`
  fails, every job ID already obtained in that invocation is `qdel`ed in
  reverse submission order.
- When either analyzer wait fails, the orchestrator `qdel`s the dependent
  unified-report job so it does not stay held forever.
- When the emulation wait fails, no stage is submitted; `kubectl describe`
  and container logs are printed before the conductor requests Job deletion.
  With `emulation_retries: N` (default 0) the S3 full-run then deletes the
  run's objects by its labels, waits until no Job, pod, service or temporary
  Secret carries the run ID, moves everything the failed attempt left outside
  `.pipeline/` and `research_manifest.json` to `.pipeline/attempts/<attempt>/`
  of the prefix, and waits for quota before creating the Job again under the
  same run ID, at most N times. Each attempt gets the whole `emulation_timeout`.
  The conductor checks CPU, memory and pod capacity before every submission.
  Insufficient room and transient read failures wait 270–330 seconds before
  a fresh check. The admission ConfigMap has separate waits for competing
  writes and active claims, even after the last capacity recheck. See
  [Emulation quota](architecture.md#emulation-quota). These waits only use conductor walltime.
  An explicit quota rejection of the temporary Secret or the Job at submission
  also goes back through this check. Other apply errors propagate. The number of the attempt whose Job was applied is
  kept in `.pipeline/conductor/emulation-attempt`, so a conductor that continues
  the run (`--resume-run`) waits for a live attempt, retries a failed one only
  while N allows, and never starts an emulation whose attempts are used up.
  The per-run ServiceAccount, ConfigMap, Role, and RoleBinding carry Job owner
  references, so explicit deletion or the Job TTL garbage-collects them too.
  The uploader does not self-delete the Job and therefore cannot race
  diagnostic collection; `activeDeadlineSeconds` remains the fallback for a
  run whose conductor is gone.

## Requirements checked before submission

- A full run checks the right to list ResourceQuotas and to read ConfigMaps
  in addition to the Job's existing permissions. See [emulation quota](architecture.md#emulation-quota).
- An external Bitcoin or BlockSci directory, a script and a notebook given by path
  must resolve under `/storage/` (MetaCentrum shared storage).
- A `pbs-from-s3` mappings or report job without the baseline in the same command
  requires `coinjoin-analysis_data/coinjoin_tx_info.json` in the run's prefix.
- `qsub` must be on `PATH` (a MetaCentrum frontend, or the local shims from
  `scripts/pbs-env.sh` in the meta-repo).
- When `kinit` is on `PATH`, an S3 `full-run` command that follows its conductor
  job (no `--detach`) first runs `kinit -R` and refuses to start if it fails, then
  renews hourly in the background so `qstat` keeps working past the ticket's
  10-hour lifetime. The conductor itself, a PBS job, uses the ticket PBS gave it
  and renews nothing. This needs a renewable ticket (`kinit -r 7d <login>@META`); the
  ticket the frontend login script obtains is not renewable. A later renewal
  failure only warns. Hosts without `kinit` skip this, and so does the local
  PBS container: `pbs-env.sh` exports `PBS_CONTAINER_NAME`, and its `qsub`
  shim never authenticates. `pbs-from-s3` and `mainnet-sync` only submit and
  return, so any valid ticket is enough for them.

## Cancellation

When one stage of a parallel run fails, the frontend calls `qdel` on the other
still-running stages using the persisted `.pbs/<stage>.jobid`
(`qdel_pbs_stage`).
