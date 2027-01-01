# Current execution architecture

Updated 2026-12-13. Every run takes the Kubernetes → S3 → PBS path. The
experimental local Docker, Podman, Kubernetes-without-S3 and shared-storage PBS
paths were removed on 2026-12-05 (see [removed paths](#removed-paths)).

Contents: [input and host layer](#input-and-host-layer) ·
[module ownership](#module-ownership) ·
[a Kubernetes → S3 → PBS run](#a-kubernetes--s3--pbs-run-step-by-step) ·
[what a run consists of](#what-a-run-consists-of) ·
[a PBS job on the compute node](#a-pbs-job-on-the-compute-node) ·
[analyzer/report flow](#one-analyzerreport-flow) ·
[images](#images-and-their-digests) ·
[mainnet synchronization](#mainnet-synchronization) ·
[operating a run](#operating-a-run) ·
[verification boundary](#verification-boundary) ·
[removed paths](#removed-paths) ·
[related documents](#related-documents)

```text
cjp run FILE.yaml [options]   |   cjp <utility> ...
  → PipelineConfiguration (experiment + launch)                    └─ version, layout, resources, doctor, verify,
  → RunContext.prepare (defaults, validation, identity, images)        watch, status, stop, download-report, clean-s3
  → host preflight (option errors, then host tools)               (no experiment; cli._utility)
  → command lock, research_manifest.json
  → execution.orchestrator (same process)
       ├─ Kubernetes → S3 → PBS stage graph            (orchestrator.py, s3_*.py)
       │    full-run, emulate, pbs-from-s3
       ├─ compare-versions: one PBS job per version    (version_comparison.py)
       └─ mainnet-sync: up to seven chained PBS jobs     (mainnet_sync.py)
```

The host CLI and the orchestration are one Python process. The heavy work runs
elsewhere: the emulation in a Kubernetes Job, the analyses in PBS jobs under
Apptainer, each from a versioned image. The process that started a run only
submits, waits and cancels, and everything it knows about the run is also
recorded outside it, which is what `status`, `stop` and `--resume-run` read.

## Input and host layer

`arguments.py` is the input adapter. An experiment comes only from its YAML file
(`cjp run CONFIG.yaml`); the command line adds the few launch values in
`OVERRIDES` (`--dry-run`, `--run-id`, `--resume-run`, `--detach`, `--drive`, `--runs-root`
and the images), merged into the file's mapping before decoding.
`--set KEY=VALUE` replaces any other YAML key for one launch: `parse_setting`
checks the key against `option_specs()`, keeps the text for string keys and
reads the rest as JSON, and the decoder then checks the type as for a file
value. The `--set` values apply first, so a named override always wins.
It also owns the `--help` text, which lists every YAML key by configuration
section. `configuration.py` owns field types, YAML keys and value bounds; `option_rules.py` owns every
cross-field rule. The YAML keys stay flat. `PipelineConfiguration.from_mapping` separates
the immutable `Experiment` from `LaunchOptions` (`runs_root`, `dry_run`, `resume_run`, `detach` and `drive`).
Only the experiment goes to the stage planner and into the bundle. The launch record keeps
the flat configuration format, including the options for that invocation.
`console.py` holds the exit codes and `ERROR:` output shared by `cli.py`, the
utilities (`verify`, `watch`, `status`, `stop`, `download-report`, `clean-s3`), and
`exit_with_error`, which ends a failed run. There is no
YAML-to-argv conversion, metadata snapshot or second host Python process.
An explicit `stages.<name>: false` is respected; assigning PBS resources to that
disabled stage is an error. Cross-field rules read typed configuration attributes
directly. The `provided` field set distinguishes explicit values from defaults,
and every validation message names a setting by its YAML path.

`context.py` resolves run ID, output root and image selection. Each invocation gets
its own `ManifestPublication`. `RunContext.activate` owns the command lock and the
conductor's PBS submission lock until the last local and remote manifest writes.
It closes the descriptors and restores the bytecode policy and signal handlers on
every exit, including an exception while saving the final record. It exports nothing
into the environment: every child of the command is `kubectl`, `s5cmd` or a PBS
client, and a job gets its values in its script. For
`full-run` and `emulate` the host computes the run ID (`runs.run_id_for`), which the
emulator receives as `--run-id`; `run_ids.py` holds the one rule a run ID must
satisfy, because every path, S3 prefix, Kubernetes name and PBS job is built
from it. `cli.preflight_errors` reports option errors first and then, for a real
run, what `doctor.py` finds missing: the host tools the action needs
(`required_capabilities`: kubectl, the PBS client and s5cmd).

`research_manifest.json` records top-level schema, mode and run ID, with the
redacted launcher record of the latest invocation under `host_launcher`. A later
invocation over the same run (`--resume-run`) moves the
previous record to `earlier_host_launchers`. The record is written only once the
command lock is held, and a new run refuses a run ID that already records a
launch. External import manifests keep their input provenance. The report's
manifest remains a distinct analytical artifact with image digests and exporter
hashes.

An S3 `full-run` or `emulate` copies the record to
`<run prefix>/research_manifest.json` (`execution/run_manifest.py`) after staging, with
status `prepared`. The command, the resolved configuration and the pipeline commit
(`pipeline_source`) thus stay beside the artifacts when the frontend's run directory is
gone. An `emulate` uploads it again when the command ends, with its outcome; a failed last
upload only warns, because the exit code is decided by then. A `full-run` hands the run to
its conductor job (below) and its own end says nothing about the run: its local record gets
the status `handed-over`, and the conductor writes the run's outcome into the copy in S3,
into the launch that submitted it (`COINJOIN_LAUNCH_ID`). The handover occurs
as soon as `qsub` returns the conductor ID, before persisting that ID.
A cancelled job records the interruption there (`failed`, exit code 130) when PBS leaves
it the time to. A job killed outright leaves its launch `prepared`. Standalone PBS submissions
with images keep their own prepared plans under `.pipeline/analyses/<launch_id>.json`.

The exit codes are part of the script interface: 0 success, 2 invalid
configuration or failed preflight, 3 `clean-s3` not confirmed,
5 a failed run, transfer or stop, 75 (only `--drive`) S3, Kubernetes or PBS failed the run,
which its conductor drives again (a setup the user must fix, such as a missing kubeconfig,
is 5), 130 interrupted. `console.EXIT_CODES` is the source
of the list in `--help`.

## Module ownership

Host and configuration:

| Responsibility | Owner |
|---|---|
| Configuration and loading | `configuration.py`, `arguments.py`, `option_rules.py` |
| Exit codes and error output of the host commands | `console.py` |
| Resolved run and host lifetime | `context.py`, `runs.py`, `manifest.py` |
| What a run ID may look like | `run_ids.py` |
| Host preflight: tools an action needs, runs root, images | `doctor.py` |
| Offline verification of report inputs and exporter code | `verify.py` |
| Image names, registry, release or local tag, the committed uploader and report references | `images.py`, `container/*.image` |
| Launch image selection and registry lookups | `execution/image_lock.py`, `registry.py` |
| Checkout locations, required exporter files, default runs root | `paths.py` |
| Subprocess boundary of the host | `process.py` |
| Scenario lookup and host/container scenario paths | `execution/scenarios.py` |

Orchestration of the Kubernetes → S3 → PBS path:

| Responsibility | Owner |
|---|---|
| Action dispatch and the S3 `emulate`/`full-run`/`pbs-from-s3`, `compare-versions` and `mainnet-sync` branches | `execution/orchestrator.py` |
| Graph definitions and dependency queries | `execution/stages.py` (`ExecutionPlan`, `StagePlan`) |
| Resolved PBS dependencies, input and output artifacts and resource budgets | `execution/plan.py` |
| Rendering each pending job before submission | `execution/stage_scripts.py` (`StageScripts`), `execution/version_comparison.py` (`VersionScripts`) |
| The conductor: the PBS job that drives an S3 full-run, its bundle and the command that submits it | `execution/conductor.py`, `execution/pbs/templates/conductor.sh` |
| S3 full-run: staging, emulation Job and its attempts, PBS graph, marker waits, rollback | `execution/emulation_drive.py` (`drive_emulation`), `workflow.py`, `staging.py`, `emulation.py`, `stage_submission.py`, `markers.py` |
| Driving a full-run from its records to its report, also one that another conductor left | `execution/resume.py` (`resume_full_run`, `decide_resume`) |
| The copy of the launch record in the run prefix, and the launches a resume takes over from it | `execution/run_manifest.py`, `runs.py` (`adopt_recorded_launches`) |
| Kubernetes resource generation and diagnosis | `execution/kubernetes.py` |
| In-cluster prefix preflight and artifact uploader | `execution/k8s_s3_prefix_preflight.sh`, `k8s_s3_uploader.sh`, their shared `k8s_s3_access.sh` header |
| Frontend marker wait and the remote-job probe states it decides by | `execution/markers.py` (`wait_for_s3_marker`), `execution/probes.py` |
| Command locks and S3 PBS overlap detection | `execution/locks.py` |
| Kerberos ticket check and renewal of a command that waits on PBS; skipped inside a PBS job, which has the ticket PBS gave it | `execution/pbs/kerberos.py` |
| Required exporter files and their staging into a run prefix | `paths.py` (`REQUIRED_EXPORTERS`), `execution/staging.py` |

PBS, on the frontend:

| Responsibility | Owner |
|---|---|
| PBS submit, qdel, state probes; the job scripts of the stages | `execution/pbs/submission.py`, `renderers.py`, `analysis_modes.py`, `scripts.py`, `templates/`, `commands.py` |
| qstat transport and what a qstat state means (queued, running, terminal) to every client | `execution/pbs/status.py` (`job_details`, `job_phase`) |
| Recorded PBS job IDs of a run (`.pbs/<stage>.jobid`) | `execution/pbs/submission.py` (`recorded_pbs_job_ids`) |
| PBS resources and image references | `execution/pbs/defaults.py` (`DEFAULT_RESOURCES`), `execution/pbs_settings.py` |
| Values interpolated into a job script or its `#PBS` directives | `execution/pbs/validation.py` |
| Standalone coinjoin-analysis commands: CLI arguments and input rules | `execution/coinjoin_tools.py` |
| Comparing versions of an analyzer: which settings it accepts, and rendering and submitting its jobs ([version-comparison.md](version-comparison.md)) | `execution/version_rules.py`, `execution/version_comparison.py` |
| Mainnet synchronization: which settings a run accepts | `execution/mainnet_sync_rules.py` |
| Mainnet synchronization: rendering and submission of the up to seven jobs | `execution/mainnet_sync.py` |

PBS, on the compute node: the package `coinjoin_pipeline.node` (`src/coinjoin_pipeline/node/`).
Every module a job ships lives there and nowhere else, keeps to the standard library and
Python 3.8, and imports only that package and `exporters.artifact_paths`; the frontend
imports them too, for what it shares with the jobs (the S3 client, the index lock):

| Responsibility | Owner |
|---|---|
| Every S3 PBS job (shell only writes and starts it): entry, job frame, settings types, jobs | `node/stage_runtime.py`, `stage.py`, `stage_settings.py`, `analyzer_jobs.py`, `blocksci_jobs.py` (index writers), `blocksci_analysis_jobs.py` (index reader), `blocksci_index.py` (what both share) |
| Mainnet dispatch, dataset lock, Bitcoin Core and job sequence | `node/mainnet_runtime.py`, `mainnet_worker.py`, `mainnet_jobs.py` |
| Working dataset restore, archived block recovery, Scanner mirror and memory measurements | `node/mainnet_restore.py`, `mainnet_dumplings.py`, `mainnet_memory.py` |
| Apptainer/Singularity on the node: runtime, `exec` command line, binds of multijob aliases | `node/apptainer.py` (S3 stages and mainnet jobs alike) |
| The jobs only a version comparison has | `node/version_jobs.py`, `node/version_scan.py` (Dumplings over mainnet) |
| Persistent index lock, completeness, backup and restore; the index manifest every parse and update records | `node/index_store.py` (`IndexStore`, `index_manifest`) |
| Selecting and verifying bitcoin-block-archive files for a parse or update | `node/block_archive.py` |
| JupyterLab over an existing index | `node/blocksci_notebook.py` |

Storage and layout:

| Responsibility | Owner |
|---|---|
| Run-directory layout (every run-relative path, marker sets, report inputs), imported by the host, the exporters and the PBS jobs | `pipeline/exporters/artifact_paths.py` (stdlib only; the jobs ship it) |
| Run IDs, markers and artifact paths for clients (`cjp layout --json`) | `run_layout.py` |
| Per-pod Kubernetes resource profiles for clients (`cjp resources --json`) | `execution/emulation_quota.py` |
| S3 targets, validation, listing and exact-key existence for run, watch/download/cleanup consumers | `storage/s3.py` |
| s5cmd calls shared by the frontend, the mainnet worker and the Python PBS stages | `node/s5client.py` |
| Format of a single backup (a run's index, the persistent index, Core checkpoint): archive, `.sha256`, manifest written last | `node/s5client.py` (`replace_backup`, `restore_backup`) |

Operating a run:

| Responsibility | Owner |
|---|---|
| What a run recorded outside any process: job IDs, labelled Kubernetes resources, S3 markers | `run_records.py` |
| Read-only state of runs; stopping a run; following its logs | `status.py`, `stop.py`, `watch.py` |
| Downloading a finished report; deleting S3 artifacts | `download_report.py`, `clean_s3.py` |

Exporters (`pipeline/exporters/`, a standalone tree that never imports the host package):

| Responsibility | Owner |
|---|---|
| Container workload shared by Docker and Apptainer | `worker.py` |
| Detector and image options shared by the analysis and report input boundaries | `parameters.py` |
| Heavy BlockSci results: detectors, clustering, diagnostics | `blocksci_export/analysis.py`, `blocksci_export/detector.py` |
| Artifact reader independent of BlockSci | `analysis_artifact.py` |
| Parsed block-archive cache height, checkpoint and update continuity verification | `verify_chain.py` |
| Emulator ground truth: verified label manifest, exported blocks, wallet addresses | `emulator_data.py`, `script_metadata.py` |
| Baseline and exported-block normalization, scenario consistency checks | `normalization.py`, `scenario.py`, `common.py` |
| Agreement, divergences, detection and clustering metrics | `comparison.py` |
| Pool liquidity of an emulated run | `liquidity.py` |
| Image provenance and BlockSci's view of the exported targets | `integration_diagnostics.py` |
| Comparison of several versions of an analyzer; one comparable line per CoinJoin of a version | `version_comparison.py`, `version_rows.py`, `version_blocksci.py` |
| Report manifest: input hashes, images, reproducibility diff | `manifest.py` |
| Report assembly and presentation | `cli.py`, `report_builder.py`, `markdown_report.py`, `report_types.py` |
| Output frequency and membership in the exported Wasabi denomination set | `heuristics.py` |

## A Kubernetes → S3 → PBS run, step by step

`cjp run examples/metacentrum-regtest-s3.yaml` is an S3 `full-run`. The command does not
wait through the run in its own process: it prepares the run and hands it to one PBS job,
the **conductor**, which drives it to its report. The host the command ran on may then go
away. The same pieces serve the two-command form: `emulate` runs steps
2 and 3 and returns, and `pbs-from-s3` runs step 5 for a run that is already in the bucket
and returns once the jobs are submitted.

The launching command (`conductor.launch_full_run`) runs steps 1 and 2 and then:

- uploads a **bundle** to `<run prefix>/.pipeline/conductor/bundle.tar.gz`: this pipeline's
  `src/` and `pipeline/`, the experiment as resolved here (only the settings the file gave,
  plus the image references this host resolved and the run ID) and the scenario. The job
  has neither this host's environment nor its `.git`, so nothing is decided there again;
- refuses a run ID whose prefix already holds a bundle;
- submits the conductor (`conductor.sh`, queue `pbs.conductor.queue`, memory and walltime
  `pbs.conductor.mem` and `.walltime`). It requests 600 MiB (`600mb`) by default.
  PBS killed conductors with a 500 MiB limit on 2026-12-31 and 2027-01-01.
  Job `26760911` reached 545.92 MiB before PBS terminated it. On MetaCentrum's
  `oven` the job typically uses 120–205 MB, but PBS killed three 250 MB conductors at
  351–400 MB while they created the emulation: two with `kubectl/1.22.2` (2026-12-06) and
  one with `kubectl/1.36.7` (2026-12-10, job `26445416`). Which process took the memory is
  not known: in a server-side dry run on `oven`, `kubectl apply -f` with an empty cache peaked at
  302–303 MiB RSS with the old module and 64–66 MiB with `kubectl/1.36.7` (2026-12-08,
  PBS job `26388145`). The default walltime covers every emulation attempt and every stage
  with its queue margin, plus 30 minutes of overhead and one allowance of 55 minutes
  for ten quota waits at 330 seconds each. The total is capped at 720 h.
  An explicit `pbs.conductor.walltime` replaces this calculation. The launcher records the job ID like a
  stage's, in `.pbs/conductor.jobid` and in `.pipeline/conductor/jobid`;
- follows the job to its terminal marker and prints its log, or returns at once with
  `--detach`. Interrupting the follower does not touch the run.

The conductor downloads the bundle and runs `cjp run experiment.yaml --drive`
(`resume.resume_full_run`) with the node's own tools: the first of `python3`,
`python3.13` … `python3.10` that has PyYAML, `s5cmd` and the PBS client, which MetaCentrum's
`oven` node has. Before the pipeline it loads the site's environment modules
(`pbs.conductor.modules`, `module add`; on MetaCentrum it loads `kubectl` without a version.
On 2026-12-08 this selected `kubectl/1.36.7`, matching the Kuba API server at
`v1.36.7+rke2r1`). The job logs which `kubectl` and modules it got and writes them
to `.pipeline/conductor/tools-<PBS job>.json`. Nothing is downloaded and no image is used: a
node without `kubectl` on `PATH` after its modules fails the run's preflight, which names
it. `--drive` brings the
run from whatever its records say to its report: steps 3 to 6 for a new run. The job
continues the log of previous conductors at `.pipeline/conductor/log`. It uploads
the log about every five minutes (±30 seconds), before a retry and on exit. It writes
`.pipeline/conductor/done` or `failed` only when the
pipeline itself ended. A conductor that PBS cancelled, that hit its walltime or lost its
node leaves no marker, so the run stays resumable. `--drive` exits with 75 when S3,
Kubernetes or PBS failed the run rather than the run itself (a stage's `failed` marker, or an
emulation that used up its attempts, is exit code 5, `RunFailedError`); the job then drives
the run again after five minutes, at most `emulation_retries` times, each attempt from the
records in S3 in a runs root of its own, as a conductor after `--resume-run` does. A setup
that only the user can fix is exit code 5 at once (`markers.is_setup_error`): a
kubeconfig or scenario missing on the node (`RunSetupError`), credentials Kubernetes
rejects, RBAC that denies the run, a namespace or PBS queue that does not exist, a resource
request the queue never grants. A quota that is full for now stays retryable.

1. **Pin.** Under the command lock, `lock_launch` freezes selected GHCR references
   before writing the launch manifest. When any analyzer runs, a missing `qsub` stops the run
   here, before anything is created.
2. **Stage** (`staging.stage_kubernetes_run`). In this order: the S3 access
   preflight, the Kubernetes permission and Secret preflight, the check that no
   Job, pod or temporary Secret in the namespace carries the run ID yet
   (`require_unused_run_id`), the check that the run prefix is empty, and only then the upload of `pipeline/exporters/` to
   `<run prefix>/.pipeline/exporters/`, followed by the launch record
   `research_manifest.json`. A failed preflight therefore leaves nothing behind
   under the run ID.
3. **Emulate** (`emulation.py`, `kubernetes.render_emulation_resources`).
   Before each new `full-run` Job, including the first and resumed retries, the
   conductor [waits for namespace capacity](#emulation-quota).
   One `kubectl apply` creates a ServiceAccount, a ConfigMap with the scenario, a
   Role, a RoleBinding and the Job; the Job is then made the owner of the other
   four, so deleting it removes them. The namespace must already exist; the pipeline
   never creates or deletes one. Without `artifacts.secret_name` the frontend first creates the
   run's own credentials Secret, named like the Job, from its credentials file
   (`kubectl create` on stdin, so no `last-applied` copy; an existing Secret of that
   name is an error, never replaced), makes the Job its owner too, and deletes it by
   its labels once `wait_for_emulation_upload` sees the upload marker, its failure or the
   timeout; a conductor that ended before that leaves it to the Job's deletion, or to the
   conductor that continues the run.
   With `artifacts.secret_name` that Secret must exist and stays. `kubernetes.owner` labels all of
   these objects and, through `COINJOIN_RUN_OWNER`, the emulator's pods with
   `coinjoin.owner`; a failed apply deletes by the run's labels, owner included. The Job's pod has three containers
   over one `emptyDir`:
   - `prefix-preflight` (init, uploader image) refuses a run prefix that holds
     anything besides `.pipeline/` and the launch record at its root, and one whose
     exporters are incomplete. The conductor's objects and an archived attempt therefore
     live below `.pipeline/`; whatever else is written before the Job has to be added to
     that filter;
   - `controller` (emulator image) runs `manager.py --driver kubernetes
     --in-cluster`, which creates the engine pods as children of this pod and
     ends by writing `.controller.done` or `.controller.failed`;
   - `uploader` (uploader image) checks the shared controller markers every two
     seconds. If neither exists, it reads the pod once at startup and then waits
     five minutes between API probes, even if a probe fails. Each probe checks
     both the exit code and the waiting reason in one request. The uploader
     rechecks the markers after the request and never writes to them. If the controller terminates
     without a marker, cannot start or times out, the uploader reports failure.
     On success it syncs the run directory and writes `.k8s/upload.done` last.
     On failure it writes `.k8s/upload.failed` first,
     except for a startup quota denial, where it syncs the startup log first.

   The Job has no retries, a deadline of scheduling timeout + emulation timeout +
   60 s, and is removed an hour after it ends.
4. **Wait for the upload** (`emulation_drive.drive_emulation`,
   `wait_for_emulation_upload`). The conductor checks the two markers immediately,
   then about every five minutes. Each wait varies randomly by up to 30 seconds
   to spread requests across runs. While both markers are absent, it probes the Job with
   `kubectl` (`kubernetes_job_probe`). On a failure it prints the
   collected Kubernetes diagnostics and deletes the Job. With `emulation_retries` it then
   clears the run's Kubernetes objects, moves the attempt's artifacts to
   `.pipeline/attempts/<n>/` and waits for capacity before starting the next
   attempt under the same run ID. The number
   of the attempt whose Job was applied is in `.pipeline/conductor/emulation-attempt`, so
   a conductor that continues the run neither repeats a live attempt nor exceeds the
   retries. Waiting in the initial capacity check creates no Job or receipt.
   A [startup quota denial](#emulation-quota) keeps the same attempt number.
5. **Submit the PBS graph** (`stage_submission.submit_pbs_graph`). Under the
   run's `.pbs-submit.lock`, a fresh submission refuses to overlap an active or
   unverifiable job. A resume keeps completed work and adopts live jobs whose
   dependencies still hold. The frontend checks stored inputs and renders every
   pending script before staging any missing exporters or submitting the first
   stage. A bad report setting therefore cannot leave a parser running.
   `stage_submission.submit_prepared` clears each stage's stale markers immediately
   before `qsub`, passes the script through stdin with `depend=afterok` on the
   remaining PBS dependencies, records the job ID in
   `<runs-root>/<run-id>/.pbs/<stage>.jobid` and copies it to the run prefix.
   A submission error rolls back only newly submitted jobs and names those it
   could not cancel.
6. **Wait for the stages** (`wait_for_pbs_graph`), in graph order, each for its
   `.pbs/<stage>.done` or `.failed` marker with a `qstat` probe. The same
   five-minute interval applies. A failed stage
   cancels exactly its transitive dependents; independent jobs keep running and
   still upload their results.

A command that follows its conductor holds `kerberos_ticket_renewal` while it does: it
refuses to start without a renewable ticket and renews it hourly, because `qstat` must
still work after the ten-hour ticket of a login. With `--detach` it only needs the ticket
for the `qsub`. The conductor itself runs with the ticket PBS gave the job and neither
checks nor renews one: the job cannot (`kinit -R` fails on that ticket), and a PBS with
Kerberos support replaces a running job's ticket by itself. On MetaCentrum that was measured
over 13.5 hours: a twelve-hour ticket, replaced about every six hours, `qstat` passing
throughout; how long that goes on, and a `qsub` from a job past its twelfth hour, are not
measured. Hosts without `kinit` and the local PBS container skip the check;
`pbs-from-s3` and `mainnet-sync` only submit and return, so they need no renewal.

### Emulation quota

The queue picks a namespace. In that namespace every `full-run` conductor
checks capacity immediately before a new submission, including the first
launch and every retry (`execution/quota_admission.py`). A dry run, an
already uploaded emulation and adoption of a live Job skip this check.
Standalone `emulate` has no conductor or retries.

An `emulate` or `full-run` YAML can override individual engine pod fields for
that experiment. For example, inside the existing Kubernetes section use

```yaml
kubernetes:
  resources:
    wasabi-client:
      cpu_request: 0.1
      memory_limit_mib: 768
    wasabi-coordinator:
      cpu_limit: 5
      memory_request_mib: 1200
```

Use the active engine role names from `cjp resources --json`. CPU uses cores in
steps of 0.001 and memory uses whole MiB. Each role inherits its scenario tier,
including the original limit when only its request changes. The controller and
uploader keep their own budgets. Check the peak with `cjp plan FILE.yaml --json`.
The conductor preserves this mapping on retries. Only a run with overrides uses
the manager's `--pod-resources` option, which requires an image supporting it.
The manager records the effective sizes in `coinjoin_emulator_data/pod_resources.json`.

- The emulator exports its resolved pod quantities and client version rules
  with `python3 -m manager.resources`. Its private multiplier stays in the
  emulator. The pipeline ships this schema 3 export in
  `execution/emulator_resources.json`, including in the wheel and conductor
  bundle. CI checks the snapshot against a fresh export.
- `execution/emulation_quota.py` applies Kubernetes rounding per pod and adds
  the controller and uploader from `execution/kubernetes.py`. The same
  layouts, pod costs, small-run variants and margins feed the conductor and
  `cjp resources --json`. The Lab uses this second export offline. The
  small-run threshold counts all wallets, including delayed starts, and
  excludes the distributor. The resolved layout selects `small_runs` when
  a separate Wasabi coordinator is present and `integrated_small_runs` for
  the older combined backend. With both a backend and a separate coordinator
  (Wasabi 2.6), `wasabi_26_memory_max_clients` extends the smaller memory
  requests and limits through 32 wallets. CPU still changes at 28.
  JoinMarket keeps its base sizes. The named release comes first in the Wasabi
  layouts, followed by numeric version floors in descending order.
- In a namespace with quotas, compute the peak from the bundled scenario
  even if the Lab supplied a complete `kubernetes.planned_quota`. Keep the
  larger value per resource so an older estimate cannot shrink a reservation.
- Each engine pod needs one Service. Bitcoin Core uses two NodePorts and
  every other engine pod uses one. The controller Job pod has no Service.
  The conductor includes both counts in the Job plan, deriving them from
  the pod count for partial plans that omit those values.
- If ResourceQuota limits `services`, `count/services` or `services.nodeports`,
  the conductor also needs `list services`. It compares reported usage with
  live Services and adds only the remaining share of each active plan.
  An impossible peak fails before submission. A temporary shortage waits
  under the same budget as a shortage of CPU.
- At every check, read the namespace ResourceQuotas, Jobs and pods. For CPU
  and memory requests and limits, and pod count, start with the higher of
  quota usage and live pods. Add only the unallocated part of each unfinished
  Job's plan, grouped by run ID and owner. Include unlabelled pods in usage.
  Leave 512 MiB and 250m CPU in reserve. With unknown or other owners,
  reserve 2 CPU for requests and 3 CPU for limits. Cap the reserve at the
  space left by this run in an empty namespace.
- In a quota-managed namespace, conductors coordinate through a single
  ConfigMap, `coinjoin-emulation-admission-v1`. Its conditional create or
  patch uses the revision read before listing Jobs and pods. A competing
  submission invalidates that revision. Only the winner submits a Job with
  its plan annotation. It clears the claim by revision after submission or
  failure. A crashed process leaves a claim that expires after five minutes.
  The empty coordination object remains for the next submission. It has no
  run labels or credentials. Other launchers can still consume capacity.
- A race to create or patch the admission ConfigMap (`AlreadyExists` or
  `Conflict`) allows five retries per `--drive` after 1, 2, 4, 8 and 16 seconds
  with ±10% jitter. If another conductor holds the claim, check again after
  9–11 seconds or at expiry, whichever comes first. These sleeps total at most
  300 seconds per drive for held claims. Neither case spends a quota recheck.
  After waiting, read the namespace again before trying to claim it. Both
  paths respect the PBS deadline and leave the emulation attempt unchanged.
- On a shortage or an inconclusive read, wait 270–330 seconds and take a new
  snapshot without holding the claim. The conductor log records the run,
  namespace, attempt, resource totals and decision. CPU is in millicores
  and memory in bytes. Invalid permissions and an impossible peak are setup
  errors. A temporary quota refusal of the Secret or Job at creation also
  waits and rechecks. Waiting uses PBS walltime but does not start the Job
  timeout or consume a retry.
- Each `--drive` shares 10 additional checks across all attempts, including
  rejected submissions and startup quota denials. Ten waits take 45–55 minutes
  in total. Kubernetes calls, startup and cleanup take extra time.
  The PBS script sets `COINJOIN_CONDUCTOR_DEADLINE` when it starts on the node.
  Before a quota wait and again before resubmission, the conductor reserves
  30 minutes for Job startup, `emulation_timeout` for the emulation and
  15 minutes for cleanup. If either limit is reached, the run fails with a
  `[quota]` diagnostic. An infrastructure restart of `--drive` gets a new
  counter and retains the same PBS deadline.

The estimate can race workloads outside the Lab. For `full-run` the pipeline
sets `COINJOIN_K8S_PREALLOCATE=1` on the controller and grants `patch pods`.
The matching emulator manager creates all engine pods with a
[scheduling gate](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-scheduling-readiness/).
Their CPU and memory requests count against the namespace ResourceQuota
while the scheduler holds them. Only after every Pod and Service is accepted
does the controller remove its own gate on each original Pod, in startup
order. This includes the JoinMarket order book watcher. The wallets can
continue if the watcher fails after its gate opens.
The scheduler assigns nodes later. Each Pod is admitted separately.
Standalone `emulate` and earlier manager images do not enable this protocol.

If Kubernetes explicitly rejects an engine Pod or Service for exceeding
quota during startup, the controller releases the partial allocation and
writes a typed failure marker even if saving the startup log failed.
The uploader syncs the available artifacts, then
publishes `startup-quota-v1:<32 hex digits>` as the body of `.k8s/upload.failed`.
The conductor persists `quota-wait:<n>:<token>` in the attempt receipt before
cleanup, waits for resources to disappear, and archives the rejected startup
under `.pipeline/attempts/quota-<token>/`. The top-level `.lab/` directory and
launch record stay in place. Within those limits it rechecks capacity after 270–330 seconds for
attempt n, even with no retries left. An interrupted wait resumes at n. The
applied replacement restores the numeric receipt. Ordinary failures, missing
markers, timeouts and DNS errors follow the regular attempt budget.

Roll out the emulator-manager image before the launcher and the queue bundle.
When the emulator's model changes, refresh the resolved snapshot from
`coinjoin-pipeline` with Python 3.11 or newer:

```sh
target=src/coinjoin_pipeline/execution/emulator_resources.json
(cd ../coinjoin-emulator && python3 -m manager.resources) > "$target.tmp" && mv "$target.tmp" "$target"
```

The Lab refreshes its two snapshots through `cjp layout --json` and
`cjp resources --json`. Its `npm run layout:sync` and `npm run resources:sync`
commands use `cjp` on PATH or the executable selected by `LAB_PIPELINE_CLI`.
Use an installation that includes the updated profiles.

Already staged conductors retain their code and pinned image. A log line
`[quota] Prepared all ... gated emulator pods` confirms manager support.

### The stage graph

`plan.full_run_stages` declares the logical stages and their artifacts. The mappings
and report stages depend on the stages producing the exact files they require in
this run. A file without a producer must already exist in storage or belong to the
separately staged exporter tree. The emulation upload, index readiness and mainnet
checkpoints remain explicit dependencies. The planner resolves budgets and images
and constructs a single `ExecutionPlan`, which checks PBS budgets before a conductor
can be submitted. Logical dependencies can still be tested without budgets.
`cache_source_run_id` identifies the supplying run when a stage reads an index archive.
Recovery and cancellation follow the complete graph. `pending()` excludes
Kubernetes and completed stages from the scheduler edges. It skips adopted
jobs but keeps their IDs as dependencies of newly submitted jobs.

Follow the analysis path through `submit_pbs_graph`, `StageScripts.render`
and `submit_prepared`. Version comparisons use `VersionScripts.plan` and
`VersionScripts.render`. Mainnet uses `sync_plan` and `render_sync`. All three
prepare their scripts before calling `submit_prepared`. Each `PreparedJob`
pairs a stage and script with its S3 target. Jobs sharing the fixed mainnet
state prefix have no per-run target. Their worker owns the markers under the
dataset lock. The Explorer job uses a separate run and waits only for checkpoint.

The CLI command `cjp plan CONFIG.yaml --json` uses these same planners.
`execution/preview.py` projects the result into schema version 1. Its ordered
`jobs` contain logical PBS dependencies, resources, images, inputs, required
files, download prefixes and primary outputs. `stored_inputs` lists inputs
that no upstream PBS job provides, including the emulation upload and the
exporter tree. For a full run, `emulation` and `conductor` describe the
Kubernetes step and the PBS job driving the run separately. The preview
contains neither the launcher credentials nor script contents.

The frontend checks reused mandatory files and the three objects of a cached
index before submission. The exporter tree has its own staging check.
Emulation directories, external datasets and persistent indexes retain
their worker checks. See [the report contract](pbs-stage-contract.md).

```text
kubernetes-emulation ─┬─ coinjoin-analysis ─┬─ coinjoin-mappings ─┐
  (Kubernetes Job)    │                     └─────────────────────┤
                      ├─ blocksci … ──────────────────────────────┤
                      └─ dumplings ───────────────────────────────┴─ unified-report
```

Only the emulation is not a PBS job: `full-run` waits for its upload before the
first `qsub`, and `pbs-from-s3` assumes it. The two analyzers are independent;
the report depends on both and on the mappings and Dumplings when they are enabled. The
BlockSci part depends on `blocksci.workflow` and `blocksci.task`:

| Selection | Stages |
|---|---|
| `combined` | `blocksci`: parse and detect in one job |
| `reusable` | `blocksci-parse`, then one work stage that depends on it |
| `cached` | the work stage alone, over an index published earlier |
| task `parse` | `blocksci-parse` alone |
| task `update` | `blocksci-update` alone |

The optional `blocksci.workflow` defaults to `combined` for `full-run`.
For `pbs-from-s3` it defaults to `reusable` for `parse` and `cached` otherwise.
A cached analysis over a run checks for the manifest, archive and checksum
before submitting any jobs. Re-parsing an emulation requires an explicit
`combined` (standard analysis) or `reusable` (any analysis).

The `analyze` task selects one worker. Plain analysis runs `blocksci-analyze`
and feeds `unified-report` when a baseline is available. `blocksci.script`
selects `blocksci-script`. `blocksci.notebook` (batch) and `blocksci.jupyter`
(interactive) select `blocksci-notebook`. `blocksci.external_baseline_uri`
selects `blocksci-external`, which builds the external report in the same job.
The index backup task runs `blocksci-backup`.
Stage names are part of the marker and log protocol, so
runners dispatch on `StageKind`, and several names share one PBS budget
(`RESOURCE_GROUPS`).

### Waiting

`wait_for_s3_marker` is the one wait of the path
([details](pbs-stage-contract.md#s3-marker-wait-contract-wait_for_s3_marker)).
`failed` wins over `done`. The probe answers queued, running, terminal or
unknown. The execution budget starts when the job is first seen running: the
stage walltime plus one hour for a PBS job, the emulation timeout for the Job.
Time in the PBS queue only extends the start deadline and never consumes that
budget; the emulation Job has a fixed 30-minute scheduling deadline instead. After a terminal answer one more poll runs, so a marker
uploaded while the probe ran still counts. A frontend that briefly cannot spawn
`s5cmd` or `kubectl` (`EAGAIN` at its task limit) retries, and so does a wait whose S3
reads fail, for up to 15 minutes in a row (`S3_OUTAGE_TOLERANCE_SECONDS`). A `failed`
marker raises `RunFailedError`: the run failed itself, and nothing drives it again.

### Resume

`full-run --resume-run` continues a run whose conductor is gone without a terminal marker.
Before recording the launch, the frontend reads only
`experiment.yaml` and `source.json` from the original bundle. It verifies the action,
run ID, endpoint and prefix. The bundle supplies the settings, images and code
identity, including the original conductor budget and retry count. A change to
the local YAML cannot shorten the job. The frontend keeps the current local
access settings, runs root and detach option. The node still loads the original
bundle. An offline resume dry run prints the bundle location and makes no claim
about its contents. A missing or unreadable bundle prevents submission.
The frontend checks the active job just before publishing. A live conductor or
an inconclusive scheduler response leaves the failed attempt in local history
without replacing the S3 record or submitting another job.

What the new conductor does is what every conductor does (`resume_full_run`): it reads
the run's records and goes on from there. An uploaded emulation is kept and an active Job
is waited for; a Job that failed or vanished without a marker is retried only while
`emulation_retries` allows, counted from the attempt record in S3. For the PBS part it first
restores the stage job IDs from the prefix, probes every recorded job before reading the
markers and refuses when PBS cannot confirm a state. A stage with a `done` marker is kept. A
live job is adopted when it has no `failed` marker and every PBS stage it depends on is kept
or adopted; any other live job is cancelled, because it still points at a job ID that will
be replaced, and the rest of the graph is submitted again.

The resume is a launch of its own in the launch record. Its command uploads the record
before it submits the conductor, after taking over the launches that the copy in the prefix
records and its run directory lacks (told apart by `launch_id`), and the launches it handed
over earlier, whose outcome only the copy in S3 holds.

## What a run consists of

A run is the directory `<runs-root>/<run-id>/` and, on the S3 path, the prefix
`<artifact-uri>/<run-id>/` with the same relative layout. Every name below comes
from `pipeline/exporters/artifact_paths.py`.

| Path | Written by | Content |
|---|---|---|
| `research_manifest.json` | host | the launcher record of each invocation; an S3 `full-run` or `emulate` copies it to the prefix |
| `coinjoin_emulator_data/` | emulation | `scenario.json`; `data/` with the wallet and coordinator logs, `coinjoin_label_manifest.json`, optional `early_end.json`, `joinmarket_round_events.json`, `postmix_spends.json` and the exported blocks `btc-node/block_<height>.json` |
| `bitcoin_data/` | emulation (S3 runs) | the emulator's Bitcoin datadir, which the BlockSci parse reads |
| `coinjoin-analysis_data/` | baseline | `coinjoin_tx_info.json`, the `false_cjtxs.json*` sidecars, `dumplings-snapshot.json` of an external baseline |
| `coinjoin-analysis-tools_data/` | standalone analyzer operations | one output directory per invocation |
| `blocksci_data/` | BlockSci parse | the working index (`config.json`, `parsed/`); on the S3 path it stays on job scratch |
| `blocksci-parse_data/` | BlockSci parse (S3 runs) | the published index: archive, `.sha256`, manifest |
| `blocksci-analysis_data/` | BlockSci analysis | `blocksci_analysis.json`, the only BlockSci input of the report |
| `blocksci-custom-analysis_data/`, `blocksci-notebooks_data/` | Script and notebook analyses | their outputs |
| `coinjoin-mappings_data/` | mappings | `coinjoin_mappings.json` |
| `dumplings_data/` | Dumplings (`stages.dumplings`) | `dumplings_detection.json`, the scanner's `Scanner/` and the Core and Dumplings logs |
| `coinjoinPipeline_data/` | report | `unified_report.json` and `.md`, `emulator_data.json`, `liquidity_dataset.json`, `liquidity_events.csv` |
| `logs/` | PBS stages | `<stage>.pbs.log`, the whole output of each job; under a fixed state prefix `logs/<run-id>/` |
| `.pbs/` | PBS stages | `<stage>.jobid`, `<stage>.done`, `<stage>.failed` |
| `.k8s/` | uploader | `upload.done`, `upload.failed` |
| `.pipeline/exporters/` | frontend (S3 prefix only) | the exporters the BlockSci and report jobs run |
| `.pipeline/conductor/` | launching command and conductor (S3 prefix only) | `bundle.tar.gz`, `jobid`, `log`, `done` or `failed`, `emulation-attempt`, and `stop-pods.log` of a `stop --save-pod-logs` |
| `.pipeline/attempts/<n>/` | conductor (S3 prefix only) | what a failed emulation attempt had uploaded before it was retried |

On the S3 path the frontend's run directory holds only the manifest, the conductor's job
ID and the locks; the conductor submits the stages from its node, so their job IDs are in
the prefix (`status --refresh-records` copies them here); the artifacts are in
the bucket, and `download-report` fetches the report. The persistent index jobs use a fixed prefix (`blocksci.index_state_uri`,
`S3Target.state_prefix`) in place of `<artifact-uri>/<run-id>/`: every run
replaces the state there, refreshes the staged exporters and keeps its own logs.

A run leaves three records outside any process, and `run_records.py` reads all
three: the PBS job IDs (local, with a copy in the S3 prefix so another frontend
finds them), the Kubernetes resources labelled `coinjoin.run-id=<run-id>`, and
the terminal markers in the prefix.

Locks are advisory `flock` files with the holder's PID, non-blocking and
re-entrant within one process (`locks.command_lock_path`):

| Lock | Held by |
|---|---|
| `<run>/.pipeline.lock` | `full-run` and `emulate`; runs with different IDs proceed side by side |
| `<run>/.pbs-submit.lock` | `pbs-from-s3`, `mainnet-sync`, and the submission step of a conductor, in its own run directory |

## A PBS job on the compute node

A PBS node sees neither the frontend's checkout nor a shared run directory, so a
job script carries its own code. `renderers.render_python_stage` renders the
`#PBS` directives and a few lines of shell that write three things to
`$SCRATCHDIR/.stage-runtime` and start them with `python3 -s run.py settings.json`:

- the worker modules (`scripts.STAGE_RUNTIME_MODULES`), each at its path below
  `src/` or `pipeline/` with empty `__init__.py` markers (`package_files`), so
  they import each other as on the frontend;
- `settings.json`: the fields every job has (`stage` names the markers, `job` the
  function, run prefix, endpoint, credentials path, image) and those of the job,
  typed in `stage_settings.py`. It holds the path of the credentials file, never
  the keys;
- `run.py`, which calls `stage_runtime.main`.

`stage_runtime` looks the job up in `JOBS` and runs it over a `Stage`, which owns
the run tree on scratch, the S3 prefix and the image command. The frame is the
same for every job: download the inputs from the run prefix, run the image under
Apptainer, upload the outputs, then the finalizers (the job log, the release of
an index lock) whatever the outcome, then the terminal marker, then an emptied
scratch. A failure of any kind, `SIGTERM` at the walltime included, still
publishes `failed`; a `done` marker that cannot be uploaded turns into a failure.
The whole output goes to `logs/<stage>.pbs.log` in the prefix, and the job
header sends PBS's own output file to `localhost:/dev/null`. qsub would prefix a
bare `/dev/null` with the submit host, and the MoM skips the copy only for a
local destination, so it would try to reach the cj-frontend container, which the
compute nodes do not see, and every failed copy mails "Post job file processing
error".

BlockSci and report jobs take the exporters from `.pipeline/exporters/` of their
own prefix, so every stage of a run uses the tree its first stage staged.
`ensure_staged_exporters` uploads only into a prefix that has none and refuses a
partial tree instead of mixing versions.

The modules a job ships (`scripts.STAGE_RUNTIME_MODULES`,
`mainnet_sync.MAINNET_RUNTIME_MODULES` and the extra helpers) all live in
`src/coinjoin_pipeline/node/`, which ruff lints as Python 3.8 with one
`per-file-target-version` rule. `tests/unit/test_shipped_modules.py` fails when a job
ships a module from elsewhere, and when a module of that package imports anything but the
standard library, the package itself and `exporters.artifact_paths`.

## One analyzer/report flow

For emulator comparisons, both analyzers produce artifacts; the report depends
on both. Mappings, when enabled, depends on baseline analysis and also gates the
report. Serial execution uses one worker; parallel execution allows several
ready stages. Report is an ordinary node executed by the same executor.

The S3 frontend submits `PBSJobSpec(stage, script, dependencies)` through one
scheduler boundary. The ordered graph supplies dependencies. Before submission,
each stage's stale terminal markers are cleared; job IDs are recorded immediately
for overlap detection and rollback. A wait failure cancels only the dependent jobs.
Stage adapters call their script renderers directly and pass a completed
`PBSJobSpec` to submission. PBS worker commands consume the typed configuration;
`pbs/commands.py` renders detector arguments for both analysis and report phases.
`pbs/analysis_modes.py` prepares each cached-index consumer's inputs, mounts and
output checks; `renderers.py` adds the shared cache/index access and job lifecycle.
The BlockSci job renderers take the validated `BlockSciConfiguration` itself and
write its values into `settings.json`, whose parts are typed in `stage_settings.py`.
They do not repeat the rules of `option_rules.py`; what they still check is what
only submission can know or what protects the job script: `/storage` paths
that must exist, S3 URIs no configuration validator covers, and values
interpolated into the script or its `#PBS` directives.

`worker.py` supports parse, update, analyze, report, or parse+analyze (`run`).
The PBS job chooses mounts and interpreter, then invokes this payload under Apptainer.
The report always consumes `blocksci-analysis_data/blocksci_analysis.json`.
It never performs an implicit detector scan. The reader accepts only artifact
schema 1.3, which records the mode and preserves detector parameters, the
deprecated JoinMarket subset-matching scan, diagnostics and clustering; older runs
need a new BlockSci analysis (`pbs-from-s3` with `stages.blocksci`).

`exporters/cli.assemble_report` joins three sources. The baseline
(`coinjoin_tx_info.json`, less the false-positive sidecars) is normalized. In
emulator mode `emulator_data.py` builds the ground truth from the exported blocks
and the verified producer-label manifest; a label source that fails verification
makes the labels unavailable for the whole run instead of partly trusted. The
BlockSci artifact supplies detector records with native address types, clustering,
mix events and, when supported, the detector's decision traces and Wasabi 2
denomination set. Missing traces stay unavailable. Wallet ownership uses only
the snapshots of wallet addresses and coins.
`load_report_inputs` reads the block script metadata, early completion evidence and
file fingerprints into `ReportInputs` and resolves `ReportOptions`. The function
`report_builder.build_report` computes agreement, diagnostics and the manifest from
these values. It reads no files and annotates only report-owned copies of the
transactions and outputs. The function `write_report` saves the document and its sidecars.
`markdown_report.py` renders the same document. The report records SHA-256
for each input and false-positive sidecar, plus a count and aggregate SHA-256
over the exported blocks. `cjp verify RUN_DIR` compares a local copy with
these records and checks the label sources and exporter tree.

For a repeat export the PBS job downloads the exact existing report JSON to
`.pipeline/previous-unified_report.json` on scratch, outside the new output
directory. A failed transfer fails the job. A first export or an unreadable
previous manifest has no comparison. The exporter prefers an existing local
output over the staged copy. Its comparison covers configuration, images,
inputs including coordinator log hashes, block fingerprint, label availability,
the report's `--skip-clustering` setting and exporter code. Runs that retain older staged
exporters keep their original report behavior.
[Analysis semantics](analysis-semantics.md) defines the labels,
thresholds and report keys.

All S3 parsers publish `blocksci-parse_data/` as a zstd archive, manifest and
SHA-256; `combined` and `reusable` differ only in job arrangement. The working
`blocksci_data/` stays on job scratch. `S5Client` shares the streaming
upload/restore with the persistent index backup and the mainnet checkpoints;
uploads need `s5cmd pipe` (2.2 or later), which the PBS job checks before it packs anything; the frontend
never streams an archive and needs 2.1 for `sync --exclude`. Consumers run only after verification.
Persistent mainnet indexes still stay in shared storage and are read/updated in
place; emulations do not introduce a persistent working copy. Their lock
(`<index>/.lock`, one writer or many readers, each entry with its job ID and an
expiry past the job's walltime, cleared early once PBS reports that job ended) is shared by the S3 index jobs, the mainnet
synchronization and scenario-lab's multijob cleanup.

A parse from a block archive in S3 (`blocksci.bitcoin_blocks_uri`) goes through
`node/block_archive.py`: it reads the `blkNNNNN.dat.json` sidecars, selects
only the block files the requested height needs, and verifies size, SHA-256 and
height coverage before BlockSci runs. Coverage is a preflight, not proof of a
connected chain; `exporters/verify_chain.py` checks the parsed index before the
job publishes it.

The host requires Python 3.10+. Exporter code retains Python 3.8 syntax for the
BlockSci image. Their input options share `exporters/parameters.py`; exporters
are staged as a standalone tree and do not import the host package.

Standalone [coinjoin-analysis operations](coinjoin-analysis-operations.md) select
the analyzer's existing public commands through `coinjoin_analysis.*`.
`execution/coinjoin_tools.py` owns their CLI arguments and input rules; the S3
runner uses the ordinary analysis job lifecycle. These jobs retain separate
invocation outputs in `coinjoin-analysis-tools_data/` and do not replace the
comparison baseline or run the report.

## Images and their digests

Each component image is its explicit option, else its environment variable, else
the `--local-build` tag, else the release tag `--version`, in the configured
registry (`images.resolve_images`). `images.*` is the only place that names them: the
analyzers run only under Apptainer on PBS, so `images.blocksci`, `.coinjoin_analysis`,
`.mappings` and `.sake` also take a Singularity reference or a `.sif` file, while
`images.emulator` stays a registry reference for Kubernetes. The uploader and the report image are not
versioned with the others: their references are committed in
`container/uploader.image` and `container/unified-report.image`. A reference with
a real transport (`docker-archive:`, `oras://`) is passed to Apptainer as it is;
a registry reference gets the `docker://` prefix (`images.with_singularity_scheme`).

For a fresh `full-run` or `emulate`, the CLI reads one snapshot of the scenario.
The launch record includes its SHA-256 and `host_launcher.image_lock`, with the requested
and resolved reference of every selected component. This includes the manager, uploader,
Bitcoin Core, the Wasabi or JoinMarket services and clients, and any selected PBS images
(including both Dumplings images, both mapping images and the report). Inactive defaults
in `configuration.images` do not imply those stages ran.

A GHCR Docker tag and the default Python report tag must resolve before submission.
The registry client uses anonymous pull access. Supply a digest directly for an image
that needs authentication at lookup. The executing node still needs pull access.
Local k3d tags, archives, other registries and non-Docker transports have no such guarantee.
A digest may identify a multi-platform index. Preserve the target architecture and keep
the referenced manifests and layers available in the registry.

The full-run bundle includes `image-lock.json`. Its `experiment.yaml` contains the exact
references, including `kubernetes.pod_images`. The manager consumes that map through
`--pod-images`, including for wallets started later. The same selection survives queue
delays, conductor retries and `--resume-run`. A manager that predates the option rejects it.
The report reads producer references from analysis artifacts. For standalone BlockSci
detection, `pbs-from-s3` reads the original emulator and uploader digests when recorded.
It never uses a fresh registry lookup to fill an unknown historical digest. A cached index
from a full run requires the original BlockSci digest, selected automatically when no
BlockSci image selection was supplied. Existing tag-based and persistent indexes continue
to compare the configured name. Each standalone analysis plan describes a submission
attempt. Check its job IDs and stage markers for actual completion.

The pipeline itself is published as
[the runtime image](runtime-image.md) after the tests pass on `main`.

## Mainnet synchronization

`mainnet-sync` is the second consumer of the PBS layer and shares no data with
the emulation runs. `mainnet_sync.submit_sync` submits up to seven jobs, each
`afterok` the previous one: `mainnet-restore`, `-reindex` (Bitcoin Core's reindex, only with
`mainnet.rebuild`, a reanalysis), `-producer` (Bitcoin Core and Dumplings), `-blocksci`,
`-checkpoint`, `-pack` and, only with `mainnet.clear_after_sync: true`, `-clear`. Every job
records its memory (`mainnet_memory.ResourceSampler`).
They ship `MAINNET_RUNTIME_MODULES` the same way as the S3 stages, work in place
on one multijob scratch, and keep single backups in S3 in the format of
`s5client.py`. Submission records each ID as soon as PBS returns it and rolls back a partial
chain. [Manual mainnet synchronization](mainnet-synchronization.md) describes the
jobs, the working data and the failure rules.

## Operating a run

`run_records.RunState` groups `StageState` observations by stage. Each keeps
the job ID, normalized phase and S3 marker separately. `watch` also keeps the
raw scheduler state for its log. An unavailable scheduler produces a warning in
`status` and prevents adoption or resubmission by the conductor. A missing job
in a successful listing has left PBS. Only a successful marker proves completion.

These utilities take no experiment configuration; each parses its own arguments
and reads the run's records.

- `status` changes nothing about a run: the recorded jobs with their scheduler state from
  one `qstat -w -u <user>` (the table OpenPBS prints for a user; a job missing from it has
  left the queue), the emulation Job by run label, and with `--markers` the upload and stage
  markers, the conductor's among them. `--s3-job-ids` reads the job IDs from the run prefix
  when the local record is missing; `--refresh-records` reads them there for every listed
  run and writes the ones the local record lacks, which is how the stages a conductor
  submitted become known on the launching host.
- `stop` cancels the conductor first and waits until PBS no longer lists it (up to 60 s, so
  that the whole stop fits in the 110 s the Lab's frontend gives it; a conductor still listed
  then leaves the stop incomplete, to be run again, but not the cleanup below),
  because a live conductor could submit a stage after the records were read. It then reads
  the job IDs again, with `--artifact-uri` also from the prefix, deletes the run's labelled
  Kubernetes resources and cancels every recorded stage. `--save-pod-logs` keeps the pod
  output first, read pod by pod so that a pod still starting does not lose the others, and,
  with `--artifact-uri`, copies it to `.pipeline/conductor/stop-pods.log`.
- `watch` follows the controller, uploader and engine pods, the PBS job output and the
  frontend transcript in one stream; `--conductor-log` adds the conductor's log from the run
  prefix and takes the stage job IDs from there. Discovery obtains each PBS job's
  initial state and output path. The reader checks local log files every two seconds
  and refreshes the state of each unfinished job once a minute. After a terminal
  state it drains the logs without asking PBS again.
- `download-report` fetches a finished report; `clean-s3` deletes the artifacts
  of one run or of a whole run root after a confirmation.
- `full-run --resume-run` is described under [Resume](#resume).

Against MetaCentrum each of them reaches Kubernetes, PBS or S3.

## Verification boundary

Focused tests use fake scheduler, process and storage boundaries. They verify
configuration errors, graph order, rollback/cancellation, job persistence,
rendered shell behavior, artifact validation and report calculations. They do
not prove a live emulator, image, parser or MetaCentrum run.

`tests/pipeline/test_rendered_jobs.py` renders every S3 example in `examples/`
and a few index-job configurations through the real renderers and compares each
job's `settings.json` and `#PBS` directives with `tests/pipeline/rendered_jobs/`.
A change in how an option reaches a job shows up there as a diff; after an
intended one, refresh the stored files with `UPDATE_RENDERED_JOBS=1` and review
them. `tests/unit/test_index_job_rules.py` names the configuration rule each
unsupported index job fails on. `tests/unit/test_run_layout_json.py` keeps the
exported layout in step with the modules that define it.

The path is covered by the local suite (`run-all.sh local`): the Kubernetes → MinIO → PBS
end-to-end test and the block-archive parser test. The first,
`tests/test-kubernetes-s3-minio.sh`, drives its run through a conductor job in the local PBS
container and then runs the control cases of `tests/support/s3-conductor-cases.sh`:

| Case | What it does to the run | What must hold |
|---|---|---|
| `stopped` | detached launch, `stop` during the emulation | conductor job and the run's Kubernetes objects gone, pod logs in `.pipeline/conductor/stop-pods.log` |
| `interrupted` | a second launch and a resume while the job is alive; `qrerun`; `qdel` during the emulation and again with the stages queued, each followed by `--resume-run` | both refused; one emulation attempt, every stage submitted exactly once, the report, the launch record with every command and the last one's outcome |
| `retried` | `qdel`, then a failed emulation with nobody driving, then `--resume-run` with `emulation_retries: 1` | the first attempt archived under `.pipeline/attempts/1/`, the conductor's objects kept, a second attempt that passes the prefix check |

`E2E_CONDUCTOR_CASES=0` skips the cases. `E2E_LAB_SCRIPT=<scenario-lab>/scripts/e2e-rig.sh`
adds the Scenario Lab's own test over the same rig (its frontend program and its queue job
drive runs through this pipeline), and `E2E_LAB_ONLY=1` runs only that after the rig is up.
The control runs use ten wallets with `MinInputCountByRoundMultiplier` lowered to 0.06: a
2.6.0 wallet registers one fresh coin per round, so ten wallets never reach the catalogue
scenario's minimum of twelve inputs. The
`Tests` workflow runs the same groups as separate jobs, among them
`kubernetes-s3-minio` (the thesis path against k3d, MinIO and a local OpenPBS
with Apptainer), `bitcoin-block-archive-s3-minio` and the bounded
`mainnet-sync-bounded`. A pass there is evidence for that rig, not for
MetaCentrum. Historic reports retain their original provenance; new exporter
source hashes differ.

## Removed paths

On 2026-12-05 the experimental paths were deleted with their tests and CI jobs, in one
commit of this repository (`refactor(pipeline): remove the local Docker, Podman and
shared-storage paths`) that can be reverted to bring them back: the local Docker and
Podman runs with Compose and `pipeline/*.sh`, the Kubernetes emulation without S3, the
shared-storage PBS stages, the local stage actions (`analyze`, `export`,
`coinjoin-analysis`, `mappings`, `initialize`, `clean`, `external-analyze`), the
`runs`, `scenarios` and `pull` utilities, and the keys that only chose between the paths
(`driver`, `runtime`, `artifacts.backend`, `kubernetes.reuse_namespace`, `run_dir`,
`parallel`, `all_runs`, `yes`, `analysis_action`, `external.*`, `kubernetes.copy_to_host`,
`kubernetes.btc_datadir`, `kubernetes.infrastructure_local_build`, `pbs.bitcoin_datadir`,
`coinjoin_analysis.input_dir`). An experiment file that still names one of these keys is
refused as an unsupported key.

## Related documents

- [PBS stage contract](pbs-stage-contract.md): marker files, both waits, the
  requirements checked before submission, cancellation.
- [Analysis semantics and provenance](analysis-semantics.md): labels, thresholds,
  detector APIs, report keys and statuses, liquidity evaluation.
- [Existing coinjoin-analysis operations](coinjoin-analysis-operations.md).
- [Manual mainnet synchronization](mainnet-synchronization.md).
- [Comparing versions of the analyzers](version-comparison.md).
- [Runtime image](runtime-image.md).
- `README.md`: installation, commands and the S3 workflows from the operator's
  side. `TODO.md` and [refactor follow-ups](refactor-followups.md): open work and
  the fixes a rewrite must keep.
