"""Each rule of a BlockSci index job is reported by the configuration, by its own message.

The job renderers repeat several of these checks. They run after the configuration was
validated, so these are the errors a user sees; every case names the rule it expects,
because a configuration that is merely invalid can fail for an unrelated reason.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from coinjoin_pipeline.configuration import PipelineConfiguration
from coinjoin_pipeline.context import resolve_configuration

SCRIPT = str(Path(__file__).resolve().parents[2] / "scripts" / "blocksci_script_smoke.py")
INDEX = "/scratch/multijob-brno/user/blocksci-mainnet"
BACKUP = "s3://bucket/mainnet/blocksci-index"
BLOCKS = "s3://bucket/mainnet/blocks"
HASH = "a" * 64
MULTIJOB = {"blocksci": {"multijob": "brno"}}


def job(pbs: dict | None = None, run_id: str = "run-2", **blocksci: object) -> dict:
    """A BlockSci-only pbs-from-s3 job; the cases below change one thing of a valid one."""
    return {
        "action": "pbs-from-s3",
        "run_id": run_id,
        "artifacts": {
            "uri": "s3://bucket/runs",
            "endpoint_url": "https://s3.example",
            "credentials_file": "/storage/home/user/.aws/credentials",
            "profile": "test",
        },
        "stages": {"blocksci": True},
        "blocksci": {"workflow": "cached", **blocksci},
        **({"pbs": pbs} if pbs else {}),
    }


def persistent(task: str, **blocksci: object) -> dict:
    return job(MULTIJOB, task=task, index_dir=INDEX, **blocksci)


ARCHIVE = {"bitcoin_blocks_uri": BLOCKS, "network": "bitcoin", "max_block": 900000, "expected_block_hash": HASH}
REGTEST_ARCHIVE = {"bitcoin_blocks_uri": BLOCKS, "network": "bitcoin_regtest", "max_block": 300}

VALID = {
    "persistent parse": persistent("parse", workflow="reusable", **ARCHIVE),
    "persistent update": persistent("update", index_backup_uri=BACKUP, **ARCHIVE),
    "persistent backup": persistent("backup", index_backup_uri=BACKUP),
    "notebook over the index in place": persistent(
        "analyze", jupyter=True, dumplings_dir="/scratch/multijob-brno/user/dumplings/Scanner"
    ),
    "notebook with the index in its scratch": persistent(
        "analyze", jupyter=True, index_backup_uri=BACKUP, index_in_scratch=True, dumplings_uri="s3://bucket/dumplings"
    ),
    "notebook restoring a kept index": persistent(
        "analyze", jupyter=True, index_backup_uri=BACKUP, restore_index=True, storage_report_uri="s3://bucket/report.json"
    ),
    "script over another run's cache": job(task="analyze", script=SCRIPT, cache_source_run_id="run-1"),
    "update of another run's cache": job(task="update", cache_source_run_id="run-1", **REGTEST_ARCHIVE),
    "external report": job(
        task="analyze",
        cache_source_run_id="run-1",
        external_baseline_uri="s3://bucket/dumplings/coinjoin_tx_info.json",
        external_false_cjtxs_uri="s3://bucket/dumplings/false_cjtxs.json",
    ),
}

INVALID = {
    # Where a persistent index may live, and which jobs may use one.
    "an index outside shared storage": (
        job(MULTIJOB, task="backup", index_dir="/home/user/index", index_backup_uri=BACKUP),
        "blocksci.index_dir must be under /scratch/multijob-<location>/ or /storage/",
    ),
    "an index path that climbs out": (
        job(MULTIJOB, task="backup", index_dir=INDEX + "/../other", index_backup_uri=BACKUP),
        "blocksci.index_dir must not contain '..'",
    ),
    "an index on a multijob the job does not request": (
        job(task="backup", index_dir=INDEX, index_backup_uri=BACKUP),
        "blocksci.index_dir on multijob-brno requires pbs.blocksci.multijob brno",
    ),
    "a multijob without an index on it": (
        job(MULTIJOB, task="backup", index_dir="/storage/home/user/index", index_backup_uri=BACKUP),
        "pbs.blocksci.multijob brno requires blocksci.index_dir under /scratch/multijob-brno/",
    ),
    "a multijob without any index": (
        job(MULTIJOB, task="analyze", script=SCRIPT, cache_source_run_id="run-1"),
        "pbs.blocksci.multijob requires blocksci.index_dir on that multijob scratch",
    ),
    "a backup prefix without an index": (
        job(task="analyze", script=SCRIPT, cache_source_run_id="run-1", index_backup_uri=BACKUP),
        "blocksci.index_backup_uri requires blocksci.index_dir",
    ),
    "a backup prefix that is not an S3 URI": (
        persistent("backup", index_backup_uri="/storage/home/user/copy"),
        "artifact URI must use s3:// and include a bucket",
    ),
    **{
        f"{option} without an index": (
            job(jupyter=True, cache_source_run_id="run-1", **{option: value}),
            f"blocksci.{option} requires blocksci.index_dir",
        )
        for option, value in (
            ("index_in_scratch", True),
            ("restore_index", True),
            ("dumplings_uri", "s3://bucket/dumplings"),
            ("dumplings_dir", "/storage/home/user/Scanner"),
            ("storage_report_uri", "s3://bucket/report.json"),
        )
    },
    "detection over a persistent index": (
        persistent("analyze"),
        "blocksci.index_dir requires parse, update, backup, a script, a notebook or an external comparison",
    ),
    "a persistent index and another run's cache": (
        persistent("analyze", script=SCRIPT, cache_source_run_id="run-1"),
        "choose one index source: blocksci.index_dir or blocksci.cache_source_run_id",
    ),
    "a persistent parse without a block source": (
        persistent("parse", workflow="reusable"),
        "a persistent index is parsed from blocksci.bitcoin_blocks_uri or blocksci.external_bitcoin_datadir",
    ),
    "a backup job without a backup prefix": (
        persistent("backup"),
        "blocksci.task backup requires blocksci.index_backup_uri",
    ),
    # How a reading job gets its copy of the index and of Dumplings.
    "an index in scratch without a backup": (
        persistent("analyze", jupyter=True, index_in_scratch=True),
        "blocksci.index_in_scratch requires blocksci.index_backup_uri and a script",
    ),
    "a restored index for a script": (
        persistent("analyze", script=SCRIPT, index_backup_uri=BACKUP, restore_index=True),
        "blocksci.restore_index requires blocksci.index_backup_uri and blocksci.notebook or blocksci.jupyter",
    ),
    "a storage report without a kept copy": (
        persistent("analyze", jupyter=True, storage_report_uri="s3://bucket/report.json"),
        "blocksci.storage_report_uri requires blocksci.restore_index",
    ),
    "a Dumplings copy for an index read in place": (
        persistent("analyze", jupyter=True, dumplings_uri="s3://bucket/dumplings"),
        "blocksci.dumplings_uri requires blocksci.index_in_scratch or blocksci.restore_index",
    ),
    "a Dumplings directory for an index in scratch": (
        persistent("analyze", jupyter=True, index_backup_uri=BACKUP, index_in_scratch=True, dumplings_dir="/storage/Scanner"),
        "blocksci.dumplings_dir requires blocksci.notebook or blocksci.jupyter and blocksci.index_dir",
    ),
    "a Dumplings directory outside shared storage": (
        persistent("analyze", jupyter=True, dumplings_dir="/tmp/Scanner"),
        "blocksci.dumplings_dir must be under /scratch/multijob-<location>/ or /storage/, without '..'",
    ),
    "a Dumplings directory that climbs out": (
        persistent("analyze", jupyter=True, dumplings_dir="/scratch/multijob-brno/user/../other/Scanner"),
        "blocksci.dumplings_dir must be under /scratch/multijob-<location>/ or /storage/, without '..'",
    ),
    "an index on an unknown multijob": (
        job(MULTIJOB, task="backup", index_dir="/scratch/multijob-ostrava/user/index", index_backup_uri=BACKUP),
        "blocksci.index_dir must be under /scratch/multijob-<location>/ or /storage/",
    ),
    # The block source of a parse or update.
    "a mainnet archive without its block hash": (
        persistent("parse", workflow="reusable", **{**ARCHIVE, "expected_block_hash": None}),
        "Mainnet block archives require blocksci.expected_block_hash at blocksci.max_block",
    ),
    "a malformed block hash": (
        persistent("parse", workflow="reusable", **{**ARCHIVE, "expected_block_hash": "not-a-hash"}),
        "blocksci.expected_block_hash must be 64 lowercase hexadecimal characters",
    ),
    "two block sources": (
        persistent("parse", workflow="reusable", external_bitcoin_datadir="/storage/bitcoin", **ARCHIVE),
        "choose only one BlockSci source",
    ),
    "a block source without its chain": (
        persistent("parse", workflow="reusable", bitcoin_blocks_uri=BLOCKS),
        "an external Bitcoin source requires blocksci.network and blocksci.max_block",
    ),
    "an update without a block source": (
        job(task="update", cache_source_run_id="run-1"),
        "blocksci.task update requires blocksci.external_bitcoin_datadir or blocksci.bitcoin_blocks_uri",
    ),
    "an update without an index": (
        job(task="update", **REGTEST_ARCHIVE),
        "blocksci.task update requires blocksci.cache_source_run_id or blocksci.index_dir",
    ),
    # Reading the cache of another run.
    "an update into its own source run": (
        job(task="update", cache_source_run_id="run-2", **REGTEST_ARCHIVE),
        "blocksci.cache_source_run_id must differ from target run_id",
    ),
    "a script reading its own run as a source": (
        job(task="analyze", script=SCRIPT, cache_source_run_id="run-2"),
        "blocksci.cache_source_run_id must differ from target run_id",
    ),
    "detection over another run's cache": (
        job(task="analyze", cache_source_run_id="run-1"),
        "blocksci.cache_source_run_id requires update, a script, a notebook or an external comparison",
    ),
    "a malformed source run ID": (
        job(task="analyze", script=SCRIPT, cache_source_run_id="bad/run"),
        "blocksci.cache_source_run_id must be at most 63 characters",
    ),
    # What each analysis task needs.
    "a script on a backup job": (
        persistent("backup", index_backup_uri=BACKUP, script=SCRIPT),
        "require blocksci.task analyze",
    ),
    "a script that does not exist": (
        job(task="analyze", script="/storage/home/user/missing.py", cache_source_run_id="run-1"),
        "BlockSci script not found: /storage/home/user/missing.py",
    ),
    "a script with an external baseline": (
        job(script=SCRIPT, external_baseline_uri="s3://bucket/external.json"),
        "choose only one BlockSci analysis",
    ),
    "a false-positive list for a script": (
        job(
            task="analyze",
            script=SCRIPT,
            cache_source_run_id="run-1",
            external_false_cjtxs_uri="s3://bucket/false_cjtxs.json",
        ),
        "blocksci.external_false_cjtxs_uri requires blocksci.external_baseline_uri",
    ),
    "a privileged notebook port": (
        persistent("analyze", jupyter=True, notebook_port=80),
        "blocksci.notebook_port must be between 1024 and 65535",
    ),
}


@pytest.mark.parametrize("name", VALID)
def test_a_supported_index_job_is_accepted(name):
    resolve_configuration(PipelineConfiguration.from_mapping(VALID[name]))


@pytest.mark.parametrize("name", INVALID)
def test_an_unsupported_index_job_names_its_rule(name):
    mapping, message = INVALID[name]

    with pytest.raises(ValueError, match=re.escape(message)):
        resolve_configuration(PipelineConfiguration.from_mapping(mapping))


@pytest.mark.parametrize("old", ["detect", "script", "notebook", "external"])
def test_removed_task_values_are_refused(old):
    with pytest.raises(ValueError, match=r"blocksci\.task"):
        PipelineConfiguration.from_mapping(job(task=old))


@pytest.mark.parametrize(
    "selectors",
    [
        {"script": SCRIPT, "jupyter": True},
        {"notebook": SCRIPT, "jupyter": True},
        {"script": SCRIPT, "notebook": SCRIPT},
        {"external_baseline_uri": BACKUP, "notebook": SCRIPT},
        {"external_baseline_uri": BACKUP, "jupyter": True},
        {"external_baseline_uri": BACKUP, "script": SCRIPT},
    ],
)
def test_analyze_rejects_multiple_selectors(selectors):
    with pytest.raises(ValueError, match="choose only one BlockSci analysis"):
        resolve_configuration(PipelineConfiguration.from_mapping(job(**selectors)))


@pytest.mark.parametrize("option", ["script", "notebook", "jupyter", "external_baseline_uri"])
def test_analysis_selectors_are_invalid_on_index_jobs(option):
    with pytest.raises(ValueError, match="require blocksci.task analyze"):
        resolve_configuration(PipelineConfiguration.from_mapping(
            persistent("backup", index_backup_uri=BACKUP, **{option: True if option == "jupyter" else SCRIPT})
        ))


def test_a_custom_analysis_never_silently_runs_combined_detection():
    with pytest.raises(ValueError, match="reusable or cached"):
        resolve_configuration(PipelineConfiguration.from_mapping(job(workflow="combined", jupyter=True)))


@pytest.mark.parametrize("name, expected", [
    ("persistent parse", "reusable"),
    ("persistent update", "cached"),
    ("persistent backup", "cached"),
    ("notebook over the index in place", "cached"),
    ("script over another run's cache", "cached"),
    ("external report", "cached"),
])
def test_implicit_index_workflow(name, expected):
    data = VALID[name]
    values = {key: value for key, value in data["blocksci"].items() if key != "workflow"}
    config = resolve_configuration(PipelineConfiguration.from_mapping({**data, "blocksci": values}))
    assert config.experiment.blocksci.workflow == expected
