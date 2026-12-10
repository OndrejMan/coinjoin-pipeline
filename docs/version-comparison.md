# Comparing versions of the analyzers

`action: compare-versions` runs several versions of coinjoin-analysis, BlockSci or Dumplings
over the same stored data and reports every difference between them. It is the check a large
change passes before it is integrated: the command fails when the versions differ in a way the
file does not expect.

```bash
cjp run examples/compare-versions-emulation.yaml     # over a stored emulation
cjp run examples/compare-versions-mainnet.yaml       # coinjoin-analysis over the whole mainnet
cjp run examples/compare-versions-mainnet-all.yaml   # all three over the whole mainnet
```

## The two sources

| | `versions.source_run_id` | `dumplings_uri` |
| --- | --- | --- |
| Data | one stored emulation of the same bucket | mainnet, as `mainnet-sync` keeps it |
| Components | coinjoin-analysis, BlockSci, Dumplings | coinjoin-analysis, BlockSci, Dumplings |
| Says which version is right | yes, by the emulator's producer labels | no, only what differs |
| Time | minutes | hours to days, see [over mainnet](#over-mainnet) |

## Naming versions

`versions.coinjoin_analysis`, `versions.blocksci` and `versions.dumplings` are lists of at least
two versions; the first is the reference the others are compared with. One file may compare
several components at once. A version is

- a tag of the component's image in the configured registry (`latest`),
- a whole image reference (or a Singularity reference such as a `.sif` file), or
- for coinjoin-analysis, `github:OWNER/REPOSITORY@REF`: a branch, tag or commit whose source is
  bound over `/opt/coinjoin-analysis` of `images.coinjoin_analysis`. The image's dependencies
  stay, so a version with other dependencies needs an image of its own. BlockSci and Dumplings
  are compiled and always need an image, or
- for Dumplings over mainnet, `published`: the copy at `dumplings_uri`, not scanned again.

`dumplings:upstream` is crocs-muni/Dumplings with its own detection rules and only the options an
emulation's job needs. The CLI rejects the project's `upstream` and `upstream-<commit>` tags on
mainnet because they require Bitcoin Core's `txindex`, which the job does not build.
For other repositories, check the image's requirements before submitting.

### The upstream versions

The tag `upstream` is the version of crocs-muni before the changes of this thesis, so
`[upstream, latest]` compares the two. The tag `upstream-<commit>` names the same image for good.

| Image | Upstream source | Built from |
| --- | --- | --- |
| `coinjoin-analysis:upstream` | `devel` of crocs-muni/coinjoin-analysis, `0545b3b` | branch `upstream-devel` of OndrejMan/coinjoin-analysis |
| `blocksci-complete:upstream` | `master` of crocs-muni/blocksci, `cc7f793` | branch `upstream-master` of OndrejMan/blocksci |

Each branch is the upstream commit and one commit that only makes it build as an image.

A version must be able to read the source, and an older one reads less:

- The upstream coinjoin-analysis looks for the coordinator's log only below `wasabi-backend` and in
  its old format, so it reads emulations of Wasabi 2.0 but finds no CoinJoin in newer ones. It also
  fails on JoinMarket emulations. Its job then fails and leaves no comparison; over mainnet it works.
- The upstream BlockSci neither classifies coins nor clusters around given CoinJoins. A comparison
  with it leaves `coins` and `clusters` out and says so in the report. The transaction-level
  detector respects an explicit Wasabi 2 `min_input_count` on both emulations and mainnet.

At submission the pipeline resolves GitHub refs to commits and tries to resolve each registry
tag to a digest. A failed GitHub lookup stops submission. If a registry lookup fails, the job
runs with the tag and the launch prints a warning. The JSON and Markdown reports flag that
image as unpinned. A later run of the same tag can use a different image.

The detector settings (`engine`, `coinjoin_type`, `min_input_count`, `joinmarket.*`) are those of
the source run. `stages.*` is not used: the lists say what runs.

## What runs

Each version is a PBS job, `<component>-v<N>`, all submitted at once, followed by
`version-comparison`. The comparison has its own run ID and prefix, which must be empty; the
stored run is only read:

```text
runs/<run_id>/versions/<component>-v<N>/   what one version left, under the usual directory names
runs/<run_id>/versionComparison_data/      version_comparison.{json,md}, comparison_plan.json and
                                           <component>-v<N>-differences.jsonl.gz with every difference
```

Over an emulation a version's job is the ordinary `coinjoin-analysis`, `blocksci` or `dumplings`
job with that version's image. Over mainnet a coinjoin-analysis version parses every protocol and
publishes one line per CoinJoin (`exporters/version_rows.py`) instead of gigabytes of JSON, and so
do BlockSci and Dumplings there. All versions of one analyzer must have read the same data, the
same Dumplings copy or the chain up to the same block, or the comparison refuses them.

For emulations the BlockSci artifact must identify the source run and detector. Its chain
height and target transaction checks must both pass. Missing image digests alone do not
invalidate those checks. The report lists unsupported classification and clustering features
under `not_compared`. An error while computing a supported feature stops the comparison,
even when both versions fail or `versions.expected` includes the feature.

On mainnet an explicit unknown-protocol response from BlockSci produces an empty list with
a note. Other detector and classification errors stop that version's job. The comparison
requires every protocol file from BlockSci and Dumplings, including empty lists.

Each mainnet coinjoin-analysis job rereads the publication manifest after download and checks
the detection lists against `list_sha256` when present. Before parsing, it records SHA-256
for every Scanner text file, including premix and postmix, and the protocols with input.
The comparison requires the corresponding outputs and equal input hashes across jobs, even
for older publications without checksums. These hashes are separate from the analyzer's
curated `data/` files. Old version results without Scanner hashes need a fresh run.

The command follows the jobs to the end and prints the summary; `--detach` (or `detach: true`)
returns after submission and prints a `cjp watch --run-id ID --pbs-only --runs-root DIR`
command for the submitted jobs. A version whose job fails leaves no comparison.

## Over mainnet

Every analyzer reads its own form of the chain, and a comparison may name any of them:

| Component | What a version reads | Extra settings | Cost |
| --- | --- | --- | --- |
| coinjoin-analysis | the Dumplings copy at `dumplings_uri` | none | about 4 h per version |
| BlockSci | the synchronization's index at `blocksci.index_dir`, in place or, with `blocksci.index_in_scratch`, restored from `blocksci.index_backup_uri` | `blocksci.index_dir` | depends on raw filter availability |
| BlockSci with a changed parser | an index each later version parses itself | and `versions.index_root`, `blocksci.bitcoin_blocks_uri`, `.network`, `.max_block`, `.expected_block_hash` | more than a day and 805 GB of the multijob per version |
| Dumplings | the whole chain, which one job rebuilds | `versions.core_backup_uri`, `blocksci.bitcoin_blocks_uri` | days, see below |

**BlockSci.** The comparison includes every transaction that matches a protocol heuristic,
including isolated rounds. It uses `filter_coinjoin_txes_raw` when available. Upstream
builds check all protocols in one pass over individual transactions, which may take much
longer. Results from a scan restricted to linked rounds have a different scope.

To pin a checkpoint on a shared index, set both `blocksci.max_block` and
`blocksci.expected_block_hash` (64 lowercase hexadecimal characters). Each reader checks
the selected block before scanning. The comparison also checks agreement between readers.

Over the kept index the versions differ only by their detectors and classification.
The synchronization image parsed that index. A change of the parser shows only
with `versions.index_root`. Then the first version still reads the kept index, and each later one
first parses the archived blocks (`blocksci-v<N>-parse`, `pbs.blocksci_parse`) into
`<index_root>/<run_id>/blocksci-v<N>`. The `blocksci-v<N>` job removes this index only after
the analysis, upload and unlock succeed and S3 lists the expected files with their sizes.
All versions look at the chain up to `blocksci.max_block`. A failure in those steps leaves the
directory in place. With `blocksci.storage_report_uri` both jobs report at their end what the
multijob then holds, so the Lab shows it. While the versions read `blocksci.index_dir` in place they hold its reader lock,
and a synchronization started meanwhile refuses to write it.

**Dumplings.** Dumplings reads every block and its undo data from Bitcoin Core, and Core is kept
pruned. The job `dumplings-scan` (`pbs.chain_scan`) therefore rebuilds the whole chain on its own
scratch, from the Core checkpoint and the block archive: it downloads the blocks (790 GB unpacked,
about an hour), reindexes Core and then lets every version scan the chain from that one Core at
the same time, so a further version adds little. Neither the reindex nor a scan from block 0 was
measured on mainnet: the estimates are 8 to 24 hours and about 30 hours. `published` saves the
reference's scan, but that copy was scanned in pieces by the Dumplings of its time; name the old
image instead to compare exactly two versions.

Before running the scans, the job checks that `published` belongs to the same synchronization
as the Core checkpoint and that `Scanner/ChainCheckpoint.json` agrees on height and block hash.
It checks the downloaded sizes of the four lists and the checkpoint file and reads the manifest
again to detect a concurrent replacement. It also checks the lists against `list_sha256` when
present. Older manifests without these hashes cannot detect a same-size edit to a list.

The synchronization's data are only read: nothing writes its dataset, its index or its backups.

## What is compared

| Kind | Meaning | Components |
| --- | --- | --- |
| `rounds` | CoinJoins only one version found, or found as another protocol | all |
| `coins` | CoinJoins whose inputs or outputs have another classification (enter, remix, stay, leave) or wallet | coinjoin-analysis, BlockSci |
| `clusters` | addresses in other clusters; cluster numbers do not matter | BlockSci |
| `false-positives` | CoinJoins only one version's curated list rejects | coinjoin-analysis, mainnet |
| `coordinators` | CoinJoins assigned to another coordinator | coinjoin-analysis, mainnet |

Any difference fails the `version-comparison` job and the command, except the kinds listed in
`versions.expected`. The report is published either way. A reference that found no CoinJoin fails
too, as two empty results would agree.

## Code or data

coinjoin-analysis ships curated lists in `data/` (false positives, known coordinators), so two
versions may differ although their code does the same. Over mainnet each later version therefore
also runs with the reference's `data/` (the job `<component>-v<N>-data-v1`). The comparison
requires the same file names and SHA-256 digests in that job and the reference. What already differs
in that run is the code's doing, the rest the data's, and the report states it for every kind of
difference. `versions.separate_data: false` leaves the extra job out.

## Tests

`tests/pipeline/test_version_comparison.py` covers the rules and the jobs, `test_version_report.py` the report.
`COMPARE_RUN=<a stored run's directory> tests/test-compare-versions-local.sh` runs whole comparisons
on one host with Docker, without PBS, Kubernetes or S3; with `COMPARE_VERSIONS` it compares the
versions you name and exits nonzero unless the comparison published its success marker.
`tests/test-compare-versions-mainnet-local.sh` does the same for BlockSci and
Dumplings over mainnet: the chain of a stored emulation stands for it, with a pruned Core, an
archive, a reindex and an index a version parses itself.
