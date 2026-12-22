"""The run-directory layout: every relative path a run is made of, in one place.

The host package, the exporters, the S3 PBS jobs and the tests import these names.
The jobs ship this module to the compute node, so it stays standard library only.
Shell job templates keep the paths spelled out for readability; a test checks that
they use only the directory names defined here.
"""

from __future__ import annotations

import re
from pathlib import Path

BLOCKSCI_DIR = "blocksci_data"
BLOCKSCI_PARSE_DIR = "blocksci-parse_data"
BLOCKSCI_ANALYSIS_DIR = "blocksci-analysis_data"
BLOCKSCI_CUSTOM_ANALYSIS_DIR = "blocksci-custom-analysis_data"
BLOCKSCI_NOTEBOOKS_DIR = "blocksci-notebooks_data"
INITIAL_NOTEBOOK_FILE = ".notebook/initial.json"
REPORT_DIR = "coinjoinPipeline_data"
REPRODUCTION_DIR = REPORT_DIR + "/reproduction"
REPORT_EXPORTERS_DIR = REPRODUCTION_DIR + "/exporters"
COINJOIN_ANALYSIS_DIR = "coinjoin-analysis_data"
COINJOIN_ANALYSIS_TOOLS_DIR = "coinjoin-analysis-tools_data"
EMULATOR_DIR = "coinjoin_emulator_data"
MAPPINGS_DIR = "coinjoin-mappings_data"
#: The Dumplings scanner over the emulation's exported regtest chain, a second chain-only detector.
DUMPLINGS_DIR = "dumplings_data"
#: compare-versions only: <stage>/ holds what one version of an analyzer left, under the usual directory names.
VERSIONS_DIR = "versions"
#: compare-versions over mainnet: one line per CoinJoin of a version, in place of its gigabytes of JSON.
VERSION_ROWS_DIR = "version-rows_data"
VERSION_COMPARISON_DIR = "versionComparison_data"
VERSION_COMPARISON_FILE = VERSION_COMPARISON_DIR + "/version_comparison.json"
#: S3 runs only: the emulator's Bitcoin datadir, which the BlockSci parse reads.
BITCOIN_DATA_DIR = "bitcoin_data"
#: S3 runs only: the exporters staged into the run prefix for the BlockSci and report jobs.
STAGED_EXPORTERS_DIR = ".pipeline/exporters"
#: S3 runs only: what each failed attempt of a retried emulation left, below <attempt>/.
EMULATION_ATTEMPTS_DIR = ".pipeline/attempts"
#: S3 runs only: everything of the PBS job that drives a full-run (its bundle, job ID, log and
#: terminal marker). It lies below .pipeline because the emulation's prefix check and the
#: archive of a failed attempt tolerate nothing else in a run prefix before the upload.
CONDUCTOR_DIR = ".pipeline/conductor"
#: The name the driving job has among a run's recorded jobs: .pbs/conductor.jobid locally.
CONDUCTOR_STAGE = "conductor"
#: PBS job logs of a run, uploaded next to its artifacts.
LOGS_DIR = "logs"

RUN_MANIFEST = "research_manifest.json"
SCENARIO_FILE = EMULATOR_DIR + "/scenario.json"
#: The wallet and coordinator logs coinjoin-analysis reads, and the emulator's labels.
EMULATOR_DATA_DIR = EMULATOR_DIR + "/data"
LABEL_MANIFEST_FILE = EMULATOR_DATA_DIR + "/coinjoin_label_manifest.json"
EARLY_END_FILE = EMULATOR_DATA_DIR + "/early_end.json"
ROUND_EVENTS_FILE = EMULATOR_DATA_DIR + "/joinmarket_round_events.json"
POSTMIX_SPENDS_FILE = EMULATOR_DATA_DIR + "/postmix_spends.json"
BASELINE_FILE = COINJOIN_ANALYSIS_DIR + "/coinjoin_tx_info.json"
WALLETS_INFO_FILE = COINJOIN_ANALYSIS_DIR + "/wallets_info.json"
WALLETS_COINS_FILE = COINJOIN_ANALYSIS_DIR + "/wallets_coins.json"
FALSE_CJTXS_FILE = COINJOIN_ANALYSIS_DIR + "/false_cjtxs.json"
# Every false-positive sidecar, including the numbered copies of extra inputs.
FALSE_CJTXS_GLOB = "false_cjtxs.json*"
# External baselines only: the Dumplings state the baseline was parsed from.
DUMPLINGS_SNAPSHOT_FILE = COINJOIN_ANALYSIS_DIR + "/dumplings-snapshot.json"
BLOCKSCI_CONFIG_FILE = BLOCKSCI_DIR + "/config.json"
ANALYSIS_ARTIFACT_NAME = "blocksci_analysis.json"
ANALYSIS_ARTIFACT_FILE = BLOCKSCI_ANALYSIS_DIR + "/" + ANALYSIS_ARTIFACT_NAME
MAPPINGS_FILE = MAPPINGS_DIR + "/coinjoin_mappings.json"
DUMPLINGS_FILE = DUMPLINGS_DIR + "/dumplings_detection.json"
REPORT_JSON = "unified_report.json"
SCENARIO_INCOMPLETE = "scenario_incomplete.json"
REPORT_MARKDOWN = "unified_report.md"
LIQUIDITY_DATASET = "liquidity_dataset.json"
LIQUIDITY_EVENTS_CSV = "liquidity_events.csv"
REPORT_FILE = REPORT_DIR + "/" + REPORT_JSON
# PBS stages the last published report outside the directory it must produce afresh.
PREVIOUS_REPORT_FILE = ".pipeline/previous-" + REPORT_JSON
EXPORTED_BLOCKS_DIR = EMULATOR_DATA_DIR + "/btc-node"
#: One exported block below EXPORTED_BLOCKS_DIR: block_<height>.json.
EXPORTED_BLOCK_GLOB = "block_*.json"
_EXPORTED_BLOCK_NAME = re.compile(r"block_(\d+)\.json")
#: Directories of a run, and of its S3 prefix, holding job IDs and terminal markers:
#: <stage>.jobid|done|failed of the PBS stages, upload.done|failed of the Kubernetes uploader.
PBS_MARKER_DIR = ".pbs"
KUBERNETES_MARKER_DIR = ".k8s"
#: Copies of a persistent index's manifest in a run prefix (or a job's output), which
#: scenario-lab reads because it cannot see the multijob scratch: after a parse or update,
#: and after a backup.
INDEX_MANIFEST_COPY = "blocksci-index-manifest.json"
INDEX_BACKUP_MANIFEST_COPY = "blocksci-index-backup.json"

# Individual report inputs, supplemented by the false-positive sidecars.
# The manifest records a separate aggregate digest of the exported block files.
REPORT_INPUT_FILES = (
    SCENARIO_FILE,
    LABEL_MANIFEST_FILE,
    EARLY_END_FILE,
    ROUND_EVENTS_FILE,
    POSTMIX_SPENDS_FILE,
    BASELINE_FILE,
    WALLETS_INFO_FILE,
    WALLETS_COINS_FILE,
    DUMPLINGS_SNAPSHOT_FILE,
    ANALYSIS_ARTIFACT_FILE,
    MAPPINGS_FILE,
    DUMPLINGS_FILE,
)


def block_height_from_path(path: Path) -> int | None:
    """The height an exported block_<height>.json file is named after; None for any other name."""
    match = _EXPORTED_BLOCK_NAME.fullmatch(path.name)
    return None if match is None else int(match.group(1))


def pbs_marker(stage: str, suffix: str) -> str:
    """``.pbs/<stage>.<suffix>``, relative to the run directory or to the run's S3 prefix."""
    return f"{PBS_MARKER_DIR}/{stage}.{suffix}"


def report_input_files(run_dir: Path) -> list[str]:
    """Relative paths of the report inputs present in ``run_dir``."""
    present = [name for name in REPORT_INPUT_FILES if (run_dir / name).is_file()]
    sidecars = (run_dir / COINJOIN_ANALYSIS_DIR).glob(FALSE_CJTXS_GLOB)
    present.extend(sorted(COINJOIN_ANALYSIS_DIR + "/" + path.name for path in sidecars if path.is_file()))
    return present
