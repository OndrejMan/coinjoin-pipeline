# coinjoin-pipeline

Consolidated control layer for reproducible CoinJoin emulation, BlockSci
analysis, baseline `coinjoin-analysis`, and unified reports. The installed CLI
is thin; heavy work runs in explicitly versioned container images.

This is a local prototype and is not published to PyPI.

Manual mainnet Core/Dumplings → BlockSci synchronization is described in
[the synchronization runbook](docs/mainnet-synchronization.md). It chains restore, producer, BlockSci, checkpoint and pack, with optional
reindex after restore and clear after pack. It
carries the data from one run to the next in its S3 backups.

## Install and run

Run these from the repository checkout:

```bash
pipx install --editable .
# development install with tests
python3 -m pip install -e '.[test]'
# static checks: Ruff (with fixes), mypy and pylint (fail-under 10)
uv run lint

coinjoin-pipeline version
cjp doctor

# An experiment is a YAML file; the command line only adds launch values.
# Every run goes Kubernetes → S3 → PBS: fill in the namespace, kubeconfig and S3 keys first.
cjp plan examples/metacentrum-regtest-s3.yaml --json
cjp run examples/metacentrum-regtest-s3.yaml --dry-run
cjp run examples/metacentrum-regtest-s3.yaml
cjp run examples/metacentrum-regtest-s3.yaml --set min_input_count=15

# Live output for up to two minutes per invocation, including discovery.
# Repeat watch to continue viewing. The run continues when the viewer closes.
RUN_ID='<run-id>'
coinjoin-pipeline watch --run-id "$RUN_ID"
# Multiplex controller, uploader, selected engine service, and a frontend log.
coinjoin-pipeline watch --run-id "$RUN_ID" --all \
  --frontend-log "$HOME/$RUN_ID-full-run.log" \
  --save "$HOME/$RUN_ID-unified.log"
# Follow PBS stdout/stderr discovered from that conventional frontend log.
coinjoin-pipeline watch --run-id "$RUN_ID" --pbs-only
# Or identify jobs explicitly when no saved submission log is available.
coinjoin-pipeline watch --run-id "$RUN_ID" --pbs-only \
  --pbs-job coinjoin-analysis=12345.server \
  --pbs-job blocksci=12346.server
```

### Experiment scenarios

The private experiment catalogue is maintained in `OndrejMan/coinjoin-scenarios`.
Clone it beside this checkout and pass its JSON files by path, for example:

```yaml
action: full-run
engine: wasabi
scenario: ../coinjoin-scenarios/fin-cliff.json
min_input_count: 10
```

Relative `scenario` paths are resolved from
the directory where the CLI is invoked. The emulation Job gets the file's
contents in its ConfigMap. No copy into the emulator checkout is needed.
`emulate` and `full-run` always need a scenario; there is no default. The pipeline's
own `scenarios/` holds only the scenarios its tests pass explicitly.
Optional top-level `description` and `category` fields are catalogue metadata:
they are sent unchanged to the emulator but do not affect the pipeline,
coinjoin-analysis, or BlockSci.

### Update an existing checkout

The `pipx` installation above is editable, so the installed CLI uses the
current files from this checkout. To update the pipeline, fetch the new source
and confirm the installed command:

```bash
git pull --ff-only
cjp version
```

If `pyproject.toml` changes, recreate the `pipx` environment to install the
updated dependencies:

```bash
pipx reinstall coinjoin-pipeline
cjp doctor
```

If `git pull --ff-only` refuses to run because the checkout has local commits
or modifications, resolve those changes before updating; do not force the
pull.

By default the pipeline leaves `min_input_count` unset, so BlockSci applies
its height-aware production threshold. Set `min_input_count: N` for an
intentional positive override. Values below 1 are rejected. Small Wasabi
regtest scenarios normally need a scenario-appropriate explicit value;
otherwise a zero-detection report includes a prominent production-threshold
warning.
Independent emulator labels, raw detector metrics,
and provenance rules are defined in
[Analysis semantics](docs/analysis-semantics.md).
When verified emulator labels are available, the unified report (schema 3.0)
evaluates both BlockSci and the filtered, normalized `coinjoin-analysis`
baseline against the same exported transaction universe under
`detector_evaluations`. For JoinMarket, BlockSci detection uses the protocol
heuristic; the deprecated subset-matching scan appears only as the
`blocksci_subset_matching` comparison.

### BlockSci multi-chain caveat

BlockSci currently stores its CoinJoin activation-height configuration in
process-global state. Constructing a `blocksci.Blockchain` copies the
configuration from that chain into global values used by the CoinJoin
heuristics. Consequently, a custom Python program or notebook that opens two
chains with different configurations (for example mainnet and regtest) and
then reuses the first chain can evaluate it using the thresholds of the second
chain.

The normal pipeline workflow is unaffected: each analysis process works with
one run configuration, and the record export, diagnostics, and clustering
objects created during report assembly all receive that same `config.json`.
Separate containers, Kubernetes Jobs, and PBS Jobs are also separate processes.
For custom analysis, use one chain configuration per Python process; run
cross-network comparisons in separate processes. A future in-process
multi-chain workflow must first make these thresholds chain-specific in
BlockSci.

Outputs default to `./coinjoin-runs`; override this with `--runs-root`. Images
default to the explicit `latest` tag. Use `--version TAG` (YAML `images.version`)
to apply one coordinated tag to every default image, or `--local-build` for local
development tags. Individual images (`images.emulator`, `images.coinjoin_analysis`,
`images.blocksci`, `images.mappings` and `images.sake`, or `--<component>-image`
at launch) take precedence over the coordinated tag and over `--local-build`
defaults. The corresponding environment overrides also apply in local mode;
explicit images win over the environment. The in-cluster uploader and the Python
image for the PBS report step have separate defaults in `container/uploader.image` and
`container/unified-report.image`, overridable per run with `images.uploader`
and `images.unified_report`.

The uploader image is published by the manual `Publish Uploader Image`
workflow, not by the test pipeline, so **it has to exist in the registry before
the first S3 run**: the Kubernetes Job pulls it for both its preflight and its
uploader container. Run the workflow, put the digest it prints into
`container/uploader.image`, and only then start an S3 run — otherwise the Job
sits in `ImagePullBackOff` (the frontend now aborts on that instead of waiting
out `emulation_timeout`, but the run is still lost).

When publishing component images separately, publish and verify the BlockSci
and coinjoin-emulator images together. The pipeline requires BlockSci's raw
CoinJoin binding and the emulator's in-cluster networking plus producer-label
manifest contract. A coordinated `images.version` tag avoids mixing incompatible
generations.

Developer compatibility entrypoints use the same CLI:

```bash
./runIt.sh run examples/metacentrum-joinmarket-regtest-s3.yaml --local-build --dry-run
./run-all.sh local --build-only
```

The host CLI and orchestration run in one Python process from an editable
checkout (`pip install -e .` or `pipx install --editable .`). Container workloads
remain separate processes. The standalone exporters
and scenarios are resolved relative to the checkout; a relocated wheel alone
is not a complete execution installation.

The only entry point for an experiment is `cjp run experiment.yaml`. The file
loads into one typed configuration; the command line adds only what belongs to
one launch or one host: `--dry-run`, `--run-id`, `--resume-run`,
`--detach`, `--drive`, `--runs-root` and the image options. For a quick variation of an
existing file, `--set KEY=VALUE` (repeatable) replaces one YAML key, for example
`cjp run examples/metacentrum-regtest-s3.yaml --set pbs.ncpus=4 --dry-run`. A
string key takes the value as written, any other key reads it as JSON (`true`,
`4`, `["a", "b"]`); a key with its own option, such as `run_id`, is set only by
that option. The run manifest records the command and the resolved
configuration, so a launch with `--set` stays reproducible; for a variation you
keep, write it into a file. Defaults, image selection and
run identity are resolved before execution. A stored run is analyzed again with
`pbs-from-s3` (see below). The local Docker, Podman and shared-storage paths and their
actions were removed on 2026-12-05. See [Current architecture](docs/architecture.md).

## Commands and contracts

The report label provenance, BlockSci threshold precedence, and distinction
between raw and linked detector results are documented in
[Analysis semantics](docs/analysis-semantics.md). The PBS filesystem, marker,
and scheduler contract is documented in
[PBS stage contract](docs/pbs-stage-contract.md).

Two offline commands print a single JSON document without an experiment file or
access to Kubernetes, PBS, S3 or a registry. Both require `--json`.

- `cjp layout --json` exports the run ID rules, marker directories, file paths and artifact groups.
- `cjp resources --json` exports the Kubernetes costs of each emulation pod, including
  the controller and uploader together as `Job`. CPU is in cores, memory in bytes.
  Use `cjp plan CONFIG.yaml --json` for the total of one scenario.

Other host commands are `doctor`, `verify`, `version`, `watch`, `status`, `stop`, `clean-s3`, and
`download-report`. `watch` discovers the outer Kubernetes pod from `--run-id`
and streams prefixed controller output without starting a container. Pass
`--all` to multiplex the controller, S3 uploader, and the selected engine
service (Wasabi coordinator or the stable JoinMarket distributor);
the namespace defaults to the pipeline default `coinjoin` (pass
`--namespace <namespace>` for the remote examples below). The host-level
`--runs-root` is also used when discovering `.pbs/*.jobid` files.
`--frontend-log` adds an existing `tee` transcript, replayed from its start
rather than its last `--tail` lines, and `--save` preserves the
unified output. `--pbs` adds PBS stdout/stderr to the Kubernetes stream, while
`--pbs-only` needs no kubeconfig. PBS job IDs are discovered from
`.pbs/*.jobid`, from `$HOME/<run-id>-full-run.log`, or supplied explicitly with
repeatable `--pbs-job STAGE=JOB_ID`; job state changes are included in the
prefixed stream. Pipeline actions are `full-run`, `emulate`, `pbs-from-s3`,
`compare-versions` and `mainnet-sync`. BlockSci tasks belong under `blocksci.task`.

Use `cjp plan CONFIG.yaml --json` to inspect the effective plan without a launch.
Use `-` as the file name to read YAML on stdin, or omit `--json` for text.
The planner accepts the same setting and image overrides as `run`. It validates
the configuration locally. For emulations with an incomplete quota estimate it
calculates the peak from the scenario JSON if present. Drafts without a file
show the supplied estimate, or an empty quota when none is available. The
planner never contacts the registry, GitHub, S3, Kubernetes or PBS. Tags and
source refs are shown as requested.
A generated run ID belongs to this preview only. Pass `--run-id` for a stable ID.
Resuming depends on the saved conductor bundle and is outside this offline view.

`cjp --help` lists every YAML key grouped by configuration section, each with
its description and default, and the launch overrides; every utility answers
`--help` too. Overrides given after `cjp run CONFIG.yaml` replace the file's
value. A `--dry-run` prints the resolved
run directory and component images before the execution plan. For new
`full-run` experiments, `pbs-from-s3` and `compare-versions`, the preview
lists the PBS jobs with their dependencies, resource requests, run-relative
inputs and primary outputs before printing the scripts. Exit codes:
`0` success; `2` invalid configuration or arguments, a failed preflight check
(each problem on its own `ERROR:` line), or an execution failure reported as
`[ERROR] ...`; `3` `clean-s3` not confirmed; `5` an unexpected runtime error,
or a failed `pull`, S3 transfer or log source of a utility; `75` only under
`--drive`: S3, Kubernetes or PBS failed the run, which its conductor job drives again
(at most `emulation_retries` times; a setup the user must fix, such as a kubeconfig
missing on the node or credentials Kubernetes rejects, is `5` at once); `130` interrupted.
A failed local container may also pass its own exit code through.

Before a new full run, the CLI atomically creates `research_manifest.json` in
the expected run directory. Stage-only commands update the explicitly selected
run. Host data is namespaced as `host_launcher`, preserving established
report fields. It records the resolved configuration, original user command,
requested version, effective images, runtime, timestamps,
working directory, status, and exit code. Sensitive-looking keys are redacted.
`host_launcher.environment` records effective `BLOCKSCI_`, `COINJOIN_`,
`KUBERNETES_`, `MAPPINGS_`, `SAKE_`, and `PBS_` environment options, with resolved
launcher values taking precedence over inherited values. Secret-bearing keys
are omitted from this environment snapshot.
The analytical report separately records resolved image IDs and repository digests.

An S3 `full-run` or `emulate` also copies this record to
`<run-prefix>/research_manifest.json` once the exporters are staged, with status
`prepared`. The command, the configuration and the pipeline commit of a run therefore
stay with its artifacts after the frontend's run directory is gone. The outcome is
added by whoever sees the run end: the `emulate` command itself, and for a `full-run`
the PBS job that drives it (the launching command's own record says `handed-over`).
`--resume-run` first takes over the launches the S3 copy records and its run directory
lacks, so a resume from another frontend keeps the original launch. An independent
`pbs-from-s3` submission with images writes a separate prepared record under
`.pipeline/analyses/<launch_id>.json`.

### Repeat a full run with its original images

The CLI resolves the selected GHCR Docker tags and the default Python report tag
before submitting any work. A lookup failure stops the launch. The manager must
support `--pod-images`. See [image selection](docs/architecture.md#images-and-their-digests)
for local images and other registries.

From the original run prefix, obtain `.pipeline/conductor/bundle.tar.gz`.
Use a fresh directory, the same platform and the pipeline revision recorded in
`source.json`. To review the chosen images and start **another** experiment, run

```bash
tar -xzf bundle.tar.gz experiment.yaml scenario.json image-lock.json source.json
cat source.json image-lock.json
cjp plan experiment.yaml --json
cjp run experiment.yaml --run-id repeat-001
```

Choose an unused ID and update host-specific paths, storage and namespace if needed.
The bundle contains paths to credentials. Keep it private. The launch manifest redacts
sensitive settings. Its `user_command` may reference a changed YAML file or moving tags.
The bundle contains the actual scenario and pinned experiment. A new emulation can
produce different transactions. Use the saved data for analytical comparisons and
`--resume-run` only to continue the existing run.

A normal report download includes `coinjoinPipeline_data/reproduction/`.
It contains the staged exporter code and, for new full runs, the original
`scenario.json`, `source.json`, `image-lock.json` and a portable `experiment.yaml`.
Supply the new run's `artifacts` section and kubeconfig and choose a new ID.
The inputs describe the original full run even after a later reanalysis.
The private conductor bundle and the launch environment stay outside the report.
The analyzer outputs and emulation data are separate downloads needed for offline verification.

### Verify a local run

```bash
cjp verify /path/to/run
cjp verify --runs-root /path/to/runs RUN_ID --exporters-dir /path/to/original/exporters
```

With an explicit `--runs-root`, a bare ID always selects the run under that root.
Use `./RUN_ID` or an absolute path for a particular local copy. The command prints
the directory it checks.

This read-only check uses the saved `coinjoinPipeline_data/unified_report.json`.
It checks input files, exported blocks, emulator label sources and the exporter
code in `.pipeline/exporters/`, falling back to the report copy. An explicit directory takes precedence. The input hashes cover
`coinjoin-analysis_data/wallets_info.json` and `wallets_coins.json` whenever
present. These files supply wallet ownership when the baseline lacks it.
The report also records the hashes of the Wasabi coordinator logs declared
by the label manifest. Older reports without these hashes show `UNRECORDED`
for the corresponding files.
Verification makes no network requests. A copy containing only the downloaded
report lacks the inputs needed for this check. If the exporter used
`--blocksci-analysis FILE`, pass the same
option to verify its bytes under the canonical BlockSci input key. Relative
artifact paths start at the run directory.

Exit code 0 means every check passed. Exit code 5 means at least one check
failed or could not be completed. `MISSING` means a local file or directory
is absent. `UNRECORDED` means the report lacks a reference digest, as with
block files in older reports. `MODIFIED` means the bytes or file set differ.
Check the individual lines when multiple conditions apply. Verification relies
on a trusted report and does not rerun analyzers or validate image contents.

## S3 artifacts

Every run keeps its artifacts in CESNET/MetaCentrum S3-compatible object storage,
not Amazon AWS. Kubernetes uploads from inside its Job. PBS compute nodes
download into `$SCRATCHDIR`, analyze locally, and upload results. The frontend
only submits `kubectl` and `qsub`.

The bucket must already exist. MetaCentrum PBS jobs use `s5cmd` with a named
profile in a credentials file such as
`/storage/brno2/home/<login>/.aws/credentials`:

```ini
[coinjoin]
aws_access_key_id = <access_key_from_gatekeeper>
aws_secret_access_key = <secret_key_from_gatekeeper>
max_concurrent_requests = 200
max_queue_size = 20000
multipart_threshold = 128MB
multipart_chunksize = 32MB
```

Those two `aws_*` names are credentials-file fields consumed by `s5cmd`, not
supported environment-variable configuration. The pipeline never accepts
credential values through CLI arguments.

The emulation Job reads the same key from a Kubernetes Secret. By default the
frontend creates one per run: a Secret named like the run's Job, made from the
`artifacts.profile` of `artifacts.credentials_file` and owned by the Job. It is deleted as soon
as `full-run` sees the upload marker (or the upload fails), and with the Job in any
case, so a namespace shared with other users holds the key only while a run needs it.
The kubeconfig then needs `create`, `list`, `patch` and `delete` on `secrets`. A Secret
of that name that already exists is never replaced, and the deletion selects the run's
labels, not the name alone. Before anything is created the frontend also refuses a run
ID that already labels a Job, pod or temporary Secret in the namespace
(`coinjoin.run-id=<id>`), the Kubernetes counterpart of the empty-run-prefix check.
`kubernetes.owner: <login>` adds a `coinjoin.owner` label to the Job, its
support objects, the Secret and the emulator's pods, so a namespace shared by several
people shows whose run each object belongs to; a rollback then selects that owner too. A standalone
`emulate` does not wait for the upload, so its Secret lives until the finished Job
expires an hour later.

To use a Secret that is kept in the namespace instead, create it once and set
`artifacts.secret_name`:

```bash
kubectl create secret generic coinjoin-s3-credentials \
  --from-literal=S3_ACCESS_KEY_ID='<access-key>' \
  --from-literal=S3_SECRET_ACCESS_KEY='<secret-key>'
```

### Single-command full run

A `full-run` orchestrates the whole chain from a
MetaCentrum frontend and waits for every stage: it submits the Kubernetes
emulation Job, polls the bucket for `.k8s/upload.done`, submits both PBS
analyzers in parallel followed by a report job dependent on both, and polls
all three `.pbs/*.done` markers until the results land in the bucket.
The analyzers are selectable: drop `stages.analysis`, `stages.blocksci` or both to run
only part of the chain. Without coinjoin-analysis there is no baseline, so BlockSci
publishes its results without the unified report and `stages.mappings` is refused;
without either analyzer the run ends at the emulation upload.
Requirements: kubeconfig + `qsub` + `s5cmd` on
the frontend, and a namespace that already exists (the pipeline never creates one).

The command does not drive the run itself. It stages the run, uploads a bundle (this
checkout's source, the resolved experiment, the scenario) to the run prefix and submits one
PBS job, the **conductor**, which starts the emulation, waits for its upload and submits and
watches the analyzers. The command then follows that job and prints its log; interrupting it,
or closing the host, does not touch the run, and `--detach` returns right after the `qsub`.
`pbs.conductor.queue` names the queue for the job (MetaCentrum: `oven`). The job runs the
pipeline with the node's own Python 3.10+ with PyYAML, `s5cmd` and PBS client, which
MetaCentrum's `oven` node has, and `kubectl` from the environment modules in
`pbs.conductor.modules` (MetaCentrum: `kubectl`, without a version so that the newest one
loads), loaded before the pipeline; `.pipeline/conductor/tools-<PBS job>.json` records which. A
conductor that PBS killed leaves the run where it was: `cjp run <file> --resume-run
--run-id <id>` submits a new one, which keeps what is finished or still running.
The frontend reads the saved experiment and conductor budget from the bundle before
submission. The local invocation supplies the run ID, storage access, runs root and
whether to detach. Editing stage budgets locally does not change a resumed experiment.
Once the
job is submitted the run needs nothing from the launching host: its state is the job's in
PBS and the markers under `.pipeline/conductor/` of the run prefix, which `cjp status
--markers --s3-job-ids` and `cjp watch --conductor-log` read from any host with the same
access.

```yaml
action: full-run
engine: wasabi
coinjoin_type: wasabi2
min_input_count: 15
emulation_timeout: 21600
kubernetes:
  namespace: <namespace>
artifacts:
  uri: s3://coinjoin-thesis/runs
  endpoint_url: https://s3.cl4.du.cesnet.cz
  credentials_file: /storage/brno2/home/<login>/.aws/credentials
  profile: coinjoin
stages:
  analysis: true
  blocksci: true
  mappings: true
```

```bash
cjp run s3-full-run.yaml --run-id '<id>'
```

The orchestrator refuses a run ID whose bucket prefix contains any object,
cancels dependent mappings/report jobs if a prerequisite fails, and prints `kubectl`
diagnostics if the emulation fails. With `emulation_retries: N` (default 0) a
failed or timed-out emulation runs again under the same run ID, at most N times;
each failed attempt's artifacts move to `.pipeline/attempts/<attempt>/` of the
run prefix. Before the first Job and every retry, the conductor checks the
namespace quota for the whole scenario, including wallets that start later.
In namespaces with Service or NodePort quotas the conductor also lists
Services to check those limits. It needs `list services` in that namespace.
Each `--drive` allows up to 10 quota rechecks, 270–330 seconds apart, shared
across capacity checks, submission refusals and startup quota denials.
The default conductor walltime includes 55 minutes for these waits once per
run, even with no analyzers. The 720-hour cap and explicit walltimes still apply.
The conductor stops sooner if another wait or submission would leave too
little PBS walltime for Job startup, emulation and cleanup. Waiting does
not spend an emulation attempt or its execution timeout. Look for
`[quota]` in the conductor log. The [admission check](docs/architecture.md#emulation-quota)
also accounts for other launching runs. With a matching emulator-manager image,
the controller reserves the actual engine pods using Kubernetes scheduling gates
before starting Bitcoin Core. A quota denial during startup frees the partial
allocation and rechecks the same attempt. This needs `patch pods` and a cluster
supporting Pod Scheduling Readiness. A still-running sibling analyzer job is
deliberately left in place on failure — its results upload to the bucket
independently and remain usable; cancel it with `qdel` if they are not needed. `parallel`
and a full-run `blocksci.script` are not supported in S3 mode. Optional
`stages.mappings` is supported for Wasabi 2: it runs after coinjoin-analysis and
the unified-report job waits for and embeds its uploaded mapping results. The
`<run>/.pipeline.lock` in the runs root is held while a command works on that run, so
runs with different IDs proceed side by side. The end-to-end test for this path is
`tests/test-kubernetes-s3-minio.sh` (k3d + local PBS rig + MinIO): one plain run driven by
its conductor job in the PBS container, then the control cases of
`tests/support/s3-conductor-cases.sh` (a stop, a detached run that is cancelled and
continued, a retried emulation). The
separate archive contract is `tests/test-bitcoin-block-archive-s3-minio.sh`:
it downloads only public mainnet heights 0 and 1, builds and runs the
`bitcoin-block-archive` Docker image to archive them into MinIO using S3
environment secrets, and verifies the PBS BlockSci S3 restore and parse.

`tests/test-mainnet-sync-mainnet.sh` exercises real Bitcoin Core P2P synchronization
near height 340000, Dumplings scanning beyond its mainnet start height 336861,
completed-file archival, two PBS/BlockSci generations,
and recovery of both Core and the index against local MinIO. Histories that fit
in the two active block files recover those files from the Core checkpoint.
The automatic
`mainnet-sync-bounded` CI job builds its components and retains diagnostics on
failure. See [the bounded mainnet E2E runbook](docs/mainnet-synchronization.md#bounded-mainnet-e2e-in-ci)
for limits, retained evidence and the standalone command.

For an S3 `full-run`, a missing `run_id` is generated automatically;
`stages.analysis`, `stages.blocksci` and `stages.mappings` enable their
corresponding PBS stages.

```bash
./runIt.sh run examples/metacentrum-regtest-s3.yaml
```

`examples/metacentrum-regtest-s3.yaml` is the recommended regtest full-run
configuration. The examples hold placeholders, not a real account: copy the ones you use
to `examples/local/` (ignored by Git) and replace `<login>`, `your-bucket`,
`your-namespace` and `<namespace-kubeconfig>` with your MetaCentrum login, S3 bucket,
Kubernetes namespace and kubeconfig, then run that copy. Mainnet is deliberately split into two submissions:

For the default JoinMarket regtest scenario, use the measured MetaCentrum
profile. It requests 2 CPUs, 16 GB RAM, and 8 GB scratch for BlockSci, plus
2 CPUs and 8 GB RAM for coinjoin-analysis:

```bash
./runIt.sh run examples/metacentrum-joinmarket-regtest-s3.yaml
```

The profile uses `scenarios/defaultJoinMarket.json`, enables regtest detector
thresholds, and leaves the larger global/mainnet PBS defaults unchanged.

```bash
# Produces a checksummed reusable BlockSci cache from the external mainnet datadir.
./runIt.sh run examples/metacentrum-mainnet-parse.yaml

# Reads that index via cache_source_run_id and writes joinmarket-mainnet-summary.json under a new ID.
./runIt.sh run examples/metacentrum-mainnet-analyze.yaml
```

When the Bitcoin Core node is pruned after archival by
`bitcoin-block-archive`, use the S3 archive variant instead. The parser job
downloads every schema-1 `blkNNNNN.dat.json` sidecar, then only the prefix
`blk00000.dat…` of block files that holds heights up to the requested maximum
(plus a six-block selection margin).
It checks each downloaded file's size and SHA-256 against its sidecar and
refuses a requested height that the sidecars' `height_ranges` do not cover from
height 0. Height ranges are only a preflight: they can include different forks.
Before publishing the cache, the job opens the actual parsed BlockSci index,
requires exactly `max_block + 1` blocks, and verifies the target block hash.
Mainnet archive parses and updates require `blocksci.expected_block_hash`
pinned independently from a trusted Core
with `bitcoin-cli getblockhash HEIGHT`. Change this hash whenever `max_block`
changes. PBS does not fetch a checkpoint from an external service.
The manifest records the observed `exported_max_block` and `exported_block_hash`,
the last archive file scanned and a digest
of the scanned files, which an incremental update needs. The second job compares the cached BlockSci index with a
`coinjoin_tx_info.json` produced from Dumplings; it reports baseline agreement,
not ground-truth precision/recall.

```bash
./runIt.sh run examples/metacentrum-mainnet-s3-blocks-parse.yaml
./runIt.sh run examples/metacentrum-mainnet-dumplings-report.yaml
```

For the archive and external comparison pair, use the same `run_id` in both files.
The example follows `latest`. See [standalone parse sizing and image selection](docs/mainnet-synchronization.md#standalone-parse)
to pin the same BlockSci build in both files. Update the inclusive `blocksci.max_block`
and replace the example paths. The external comparison writes a unified report
under `coinjoinPipeline_data/`. A custom scan instead publishes its own results
under `blocksci-custom-analysis_data/`.

A YAML file must name its `action`; there is no default, so a file without one
never starts a full emulation by accident. A launch override after `cjp run FILE`
replaces the same value from YAML; `--set` values apply in order before the
named overrides. Programmatic consumers load the schema through
the immutable typed `PipelineConfiguration.from_mapping()`, or
`PipelineConfiguration.from_paths()` for YAML paths such as `artifacts.uri`.
The returned object separates the frozen experiment (`config.experiment`) from the
options of this invocation (`config.launch`). YAML and CLI names stay unchanged.

The typed schema also covers the advanced modes used by decomposed and mainnet
workflows:

- `blocksci`: `workflow`, `task`, custom script/notebook settings, cache source,
  external Bitcoin or BlockSci source, network, and inclusive maximum block;
- `joinmarket`: detector selection, base fee, percentage fee, and search depth;
- `mappings`: fee model, decomposition limit, mode, timeouts, and Sake seed;
- `images`: coordinated version/local-build selection and every component image
  override, including the separately versioned `uploader` and
  `unified_report` images;
- `pbs`: shared and per-stage resources, the conductor job
  and unified-report resources;
- top-level operational fields such as `action`, `runs_root`, `emulation_timeout`
  and `emulation_retries`.

Cross-field restrictions apply to every file. For example,
external Bitcoin and external BlockSci sources are mutually exclusive, and
external parsing is valid only for the appropriate `pbs-from-s3` reusable or
cached task.

### Decomposed two-command workflow

The same chain can run as two independent commands — emulation from any
machine with a kubeconfig, analysis later from the frontend.

Submit Kubernetes emulation and upload (`emulate.yaml`):

```yaml
action: emulate
engine: wasabi
kubernetes:
  namespace: <namespace>
artifacts:
  uri: s3://coinjoin-thesis/runs
  endpoint_url: https://s3.cl4.du.cesnet.cz
  credentials_file: /storage/brno2/home/<login>/.aws/credentials
  profile: coinjoin
```

Submit PBS analysis for the existing run (`analyze.yaml`):

```yaml
action: pbs-from-s3
engine: wasabi
min_input_count: 15
artifacts:
  uri: s3://coinjoin-thesis/runs
  endpoint_url: https://s3.cl4.du.cesnet.cz
  credentials_file: /storage/brno2/home/<login>/.aws/credentials
  profile: coinjoin
stages:
  analysis: true
  blocksci: true
blocksci:
  # The emulation just uploaded raw data. Build its first index in the detection job.
  task: analyze
  workflow: combined
```

```bash
cjp run emulate.yaml --run-id '<id>'
cjp run analyze.yaml --run-id '<id>'
```

The remaining `pbs-from-s3` examples show only what differs from `analyze.yaml`;
each keeps its `action`, `engine` and `artifacts` settings and runs with
`cjp run FILE.yaml --run-id '<id>'`.

`s5cmd` must be available on PBS compute nodes and is included in the pipeline
image used by the Kubernetes uploader; the single-command full run additionally
needs it on the frontend PATH for marker polling. In the two-command workflow
nothing waits — monitor the jobs with `qstat` and check markers in the bucket
yourself. Submission is serialized per run under
`<runs-root>/<run-id>/.pbs-submit.lock`; every obtained job ID is persisted
under `.pbs/`, and a later invocation refuses to overlap jobs that are still
queued/running or whose state cannot be verified.

When both PBS stages are selected, coinjoin-analysis and BlockSci analysis run
independently. The BlockSci job persists detector, diagnostics, and clustering
results in `blocksci-analysis_data/blocksci_analysis.json`. A lightweight
report-only PBS job is submitted with an `afterok` dependency on both analyzer
job IDs; it merges precomputed artifacts without loading BlockSci or raw
Bitcoin data and uploads `coinjoinPipeline_data`. The single-command
`full-run` waits for the emulation upload, both analyzer jobs, and that final
report job before returning. The decomposed `pbs-from-s3` command submits this
three-job analysis graph without waiting; adding mappings expands it to four
jobs.

For Wasabi 2, add `stages.mappings: true` to either S3 analysis file. The mappings
job uses `afterok` on coinjoin-analysis when both are submitted together,
uploads `coinjoin-mappings_data/{enumerator.json,sake.json,coinjoin_mappings.json}`
and becomes a third dependency of the report job. To run mappings later against
an existing baseline without rerunning either analyzer:

```yaml
coinjoin_type: wasabi2
stages:
  mappings: true
```

This mappings-only form expects
`coinjoin-analysis_data/coinjoin_tx_info.json` to already exist in the run
prefix and does not regenerate the unified report by itself.

A full-run over S3 that runs an analyzer also runs `stages.dumplings` unless the file sets it
to `false`. It adds a second detector that sees only the chain: the
Dumplings scanner over the emulation's exported regtest chain, scored like BlockSci
against the producer labels (`detector_evaluations.dumplings` and the report's
`dumplings` section). It uses the run's `min_input_count` as its minimum Wasabi 2
input count. A `pbs-from-s3` with only `stages.dumplings` (and the same
`min_input_count` as the run) adds it to a finished run and rebuilds the report.
Before submitting Dumplings, the launcher checks that the run already contains
`coinjoin-analysis_data/coinjoin_tx_info.json` and `blocksci-analysis_data/blocksci_analysis.json`.
`dumplings.image` and `dumplings.core_image` name the scanner and the Bitcoin Core image.

### Comparing versions of an analyzer

`action: compare-versions` runs several versions of coinjoin-analysis, BlockSci or Dumplings over
one stored run or over mainnet, reports every difference and
fails when there is an unexpected one; see [docs/version-comparison.md](docs/version-comparison.md).

### Saved BlockSci index

All S3 PBS parsing workflows publish the same
`blocksci-parse_data/{blocksci_index.tar.zst,blocksci_index.tar.zst.sha256,manifest.json}`,
a backup in the format of the persistent index's: the zstd archive holds the index's
`config.json`, `files.txt`, `manifest.json` and `parsed/`, and the schema 1.1
manifest records its run, image, source, exported maximum block, members and SHA-256.
`blocksci.workflow: combined` is the `full-run` default and parses and analyzes in one job.
`reusable` splits parsing and analysis into dependent jobs; `cached` skips
parsing and reads a saved index. The job arrangement does not change the S3 format.
S3 never receives the loose working index.

Archive transfer shares the persistent mainnet backup's implementation. Uploads
stream through tar, zstd and SHA-256 into S3 when `s5 pipe` is supported, otherwise
through a temporary archive on job scratch. Restores stream directly into job
scratch and verify the checksum before analysis or Jupyter can use the index.
The manifest is uploaded last; a failed publication is not a reusable index.
Emulation indexes do not use persistent or multijob storage. The persistent
mainnet index retains its existing location, direct reads, updates and backup lifecycle.

Use the split graph in a complete run:

```yaml
# added to the S3 full-run file
blocksci:
  workflow: reusable
```

Or publish only the parsed cache for an existing S3 run:

```yaml
stages:
  blocksci: true
blocksci:
  workflow: reusable
  task: parse
```

The cache producer can also start from data already available to MetaCentrum
under `/storage`. To parse an external Bitcoin Core coin directory (the
directory that directly contains `blocks/`), provide the network and an
inclusive maximum block height:

```yaml
stages:
  blocksci: true
blocksci:
  workflow: reusable
  task: parse
  external_bitcoin_datadir: /storage/brno2/home/<login>/bitcoin
  network: bitcoin
  max_block: 850000
```

To reuse an index parsed elsewhere, point at a BlockSci directory containing
`config.json` and `parsed/`. The import job copies it into the canonical run
layout, rewrites the parsed-data path, verifies the expected files, and
publishes the same checksummed cache:

```yaml
stages:
  blocksci: true
blocksci:
  workflow: reusable
  task: parse
  external_blocksci_dir: /storage/brno2/home/<login>/blocksci_data
```

To incrementally advance an external mainnet cache after Bitcoin Core has
received newer blocks, use the existing cache run as the source and a fresh
run ID as the target. Use the same block source as the source cache: a cache
parsed from a coin directory updates from that directory, and a cache parsed
from the block archive updates with `blocksci.bitcoin_blocks_uri` instead of
`blocksci.external_bitcoin_datadir`:

```yaml
engine: joinmarket
stages:
  blocksci: true
blocksci:
  workflow: cached
  task: update
  cache_source_run_id: mainnet-850000
  external_bitcoin_datadir: /storage/brno2/home/<login>/bitcoin
  network: bitcoin
  max_block: 850100
```

```bash
cjp run update.yaml --run-id mainnet-850100
```

The target maximum is inclusive and must be greater than the maximum recorded
by the source cache. The target prefix must be completely empty. The job
verifies and extracts the source cache, runs only the incremental
`blocksci_parser update`, and uploads a new checksummed cache under the target
run. It never overwrites the source cache, so a parser or upload failure leaves
the last successful generation intact. From the block archive it downloads only
the last file the source cache scanned, the newer files, and any older file that
holds a height above the source maximum, after checking that the files the
source cache indexed are unchanged. Archive updates also verify that the
result preserves the source cache's block hash at its recorded height. Older
archive caches without `exported_block_hash` must be parsed again; they are
rejected before block downloads. A mainnet archive update needs a new
`blocksci.expected_block_hash` for its target `blocksci.max_block`.
Use the new target run ID for later
`cached` script or notebook jobs.

The four BlockSci tasks are `parse`, `update`, `backup` and `analyze` (the default).
For `analyze`, choose at most one of the following selectors in the `blocksci` section.

| Setting | What runs | Result |
| --- | --- | --- |
| None | Standard detection using the run's emulator data | `blocksci_analysis.json` for the unified report |
| `script: ./scan.py` | Custom Python analysis | `blocksci-custom-analysis_data/` |
| `notebook: ./scan.ipynb` | Run the notebook once and exit | Executed copy in `blocksci-notebooks_data/` |
| `jupyter: true` | Open JupyterLab | Saved work in `blocksci-notebooks_data/` |
| `external_baseline_uri: s3://bucket/path/coinjoin_tx_info.json` | Compare to an external baseline | External unified report |

The four selectors require `action: pbs-from-s3` and `stages.blocksci: true` with
`stages.analysis` off. Scripts and notebooks run independently of the unified report.

`blocksci.workflow` is optional. A `full-run` defaults to `combined`, which parses
and analyzes in one job. Select `reusable` for two jobs. Both publish the index.
For `pbs-from-s3` the default is `reusable` for `parse` and `cached` for
`analyze`, `update` and `backup`. A missing cache stops submission. To parse a
stored emulation again, explicitly choose `combined` for standard analysis or
`reusable` to parse before any analysis, including a script or notebook.

To read another run's cache, choose a fresh run ID, `blocksci.workflow: cached`
and `blocksci.cache_source_run_id` of the cache run. The job checks the
source manifest, writes outputs and markers under its own run, and stores the
source manifest next to the outputs as `blocksci-cache-manifest.json`. For the
script task, `blocksci.pin_height` and the half-open
`blocksci.scan_start_height`/`blocksci.scan_end_height` reach the script as
`BLOCKSCI_MAX_BLOCK` (pin + 1), `SCAN_START_HEIGHT` and `SCAN_END_HEIGHT`;
`examples/metacentrum-mainnet-analyze.yaml` uses all of them.

For the mainnet index, keep the working copy out of S3:
`blocksci.index_dir` points the parse, update and analysis jobs at one
persistent directory, usually on MetaCentrum multijob scratch
(`pbs.blocksci.multijob: brno`). A manually started `blocksci.task: backup`
job archives it into one S3 backup (`blocksci.index_backup_uri`), deleting the
previous one first. Updates take a writer lock and analyses and the backup a shared
one; an update restores a missing or incomplete working copy from the backup
first. See `examples/metacentrum-mainnet-index-update.yaml`,
`examples/metacentrum-mainnet-index-backup.yaml` and the persistent-index
section of `docs/pbs-stage-contract.md`.

Run the default detector later without invoking `blocksci_parser`:

```yaml
min_input_count: 15
stages:
  blocksci: true
blocksci:
  workflow: cached
  task: analyze
```

Paths are relative to the directory where you run `cjp`. The job carries local
scripts and notebooks in its PBS script (also visible in `--dry-run`).
Scripts on shared storage are copied on the node. They receive `ACTIVE_RUN_ID`, `BLOCKSCI_CONFIG`,
`BLOCKSCI_RUN_DIR`, and `BLOCKSCI_OUTPUT_DIR`; outputs under the latter are
uploaded to `blocksci-custom-analysis_data/`:

```yaml
stages:
  blocksci: true
blocksci:
  workflow: cached
  task: analyze
  script: /storage/brno2/home/<login>/analysis.py
```

For a batch run, set `notebook: ./analysis.ipynb` instead of `jupyter: true`
below. Use a version 4 notebook of up to 256 KiB. It runs once and saves the
outputs in `analysis.autorun.ipynb`. For an interactive session, use the
JupyterLab installation in the BlockSci image.

```yaml
stages:
  blocksci: true
blocksci:
  workflow: cached
  task: analyze
  jupyter: true
  notebook_port: 8888
  notebooks_dir: /storage/brno2/home/<login>/notebooks
```

The PBS output prints the assigned node, port and tunnel command. Stream that
output with `./runIt.sh watch --run-id '<id>' --pbs-only --pbs` and create an
SSH tunnel to the assigned compute node through the normal MetaCentrum access
path. Stop the PBS job when finished. Without `blocksci.notebooks_dir` Jupyter
saves to `~/coinjoin-notebooks/<run-id>` in the submitter's home; when the job
ends it uploads that directory to `blocksci-notebooks_data/` and removes it from
the home once S3 lists every file with its size and none changed during the
upload. A supplied shared directory is uploaded too and always stays.

After `.pbs/unified-report.done` appears, download the canonical report
directly on the frontend:

```bash
./runIt.sh download-report \
  --run-id '<id>' \
  --artifact-uri s3://coinjoin-thesis/runs \
  --s3-endpoint-url https://s3.cl4.du.cesnet.cz \
  --s3-credentials-file /storage/brno2/home/<login>/.aws/credentials \
  --s3-profile coinjoin
```

The default destination is
`coinjoin-runs/<run-id>/coinjoinPipeline_data`; use the host
`--runs-root PATH` option or `--output-dir PATH` to change it. The command
refuses a failed or incomplete report stage and requires `s5cmd` on `PATH`.

### Cleaning S3

To remove artifacts from the bucket, `clean-s3` deletes every object under an
S3 run root (or a single run) directly on the frontend.
It is irreversible, so it first lists the matching objects and, unless `--yes`
is given, requires you to retype the target prefix at an interactive prompt
(non-interactive stdin is refused without `--yes`). Use `--dry-run` to preview.

```bash
# Preview what a full wipe of the runs root would remove.
./runIt.sh clean-s3 --dry-run \
  --artifact-uri s3://<bucket>/runs \
  --s3-endpoint-url https://s3.cl4.du.cesnet.cz \
  --s3-credentials-file /storage/brno2/home/<login>/.aws/credentials \
  --s3-profile coinjoin

# Delete a single run non-interactively.
./runIt.sh clean-s3 --yes \
  --run-id '<id>' \
  --artifact-uri s3://<bucket>/runs \
  --s3-endpoint-url https://s3.cl4.du.cesnet.cz \
  --s3-credentials-file /storage/brno2/home/<login>/.aws/credentials \
  --s3-profile coinjoin
```

Omit `--run-id` to clean everything under `--artifact-uri`; point `--artifact-uri`
at the bucket root (`s3://<bucket>`) to wipe the whole bucket. The
`--artifact-uri`, `--s3-*` options also read the `ARTIFACT_URI`, `S3_ENDPOINT_URL`,
`S3_CREDENTIALS_FILE`, and `S3_PROFILE` environment variables.

`stages.blocksci` by itself remains available only to `pbs-from-s3`; it retains
the combined BlockSci-plus-report behavior and requires the remote run to
already contain `coinjoin-analysis_data/coinjoin_tx_info.json`. Both S3 report
paths require and upload the canonical `coinjoinPipeline_data` output.

The general `pbs.{ncpus,mem,scratch,walltime}` values are fallbacks. Use
`pbs.blocksci.*`, `pbs.analysis.*` and `pbs.mappings.*` to size those
allocations independently. A stage-specific value takes
precedence over the general fallback and otherwise retains that stage's
existing default.

Every PBS job asks for `scratch_ssd` by default. `pbs.scratch_type: local`
(or per stage, such as `pbs.blocksci.scratch_type`) requests `scratch_local` instead, which is a
spinning disk on most MetaCentrum nodes but available on every node.

The report-only job defaults to 2 CPUs, 8 GB RAM, 10 GB scratch, and a one-hour
walltime. Use `pbs.unified_report.{ncpus,mem,scratch,walltime}` to override
only that job; the shared `pbs.*` resources remain the fallback.

## Security

The host process starts no containers itself: Kubernetes and PBS run the component
images, and the frontend uses `kubectl`, `qsub`, `qstat`, `qdel` and the shared S3
client. Run trusted component images.

## Layout

- `src/coinjoin_pipeline/`: CLI, typed configuration, run context and host commands.
- `src/coinjoin_pipeline/execution/`: stage graph, Kubernetes/PBS adapters, the conductor and job templates.
- `src/coinjoin_pipeline/storage/`: shared S3 transport.
- `pipeline/exporters/`: shared container worker, analytical artifact and JSON/Markdown report.
- `container/`: uploader image build plus the committed image references
  (`uploader.image`, `unified-report.image`).
- `scenarios/`: canonical scenarios.
- `tests/`: configuration, worker/report, scheduler and the Kubernetes → MinIO → PBS end-to-end tests.

Historical emulation logs were deliberately not copied. See `MIGRATION.md`.
