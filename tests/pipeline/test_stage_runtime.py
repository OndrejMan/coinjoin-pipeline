"""The rendered Python stage jobs, run end to end against a directory-backed s5cmd."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import signal
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import pytest

from job_scripts import embedded_file
from coinjoin_pipeline.execution.plan import report_artifacts
from coinjoin_pipeline.node import explorer_output
from coinjoin_pipeline.execution.pbs.scripts import PBSError
from coinjoin_pipeline.execution.pbs.renderers import (
    EXPLORER_ASSETS,
    render_blocksci_pbs,
    render_coinjoin_analysis_dumplings_pbs,
    render_coinjoin_analysis_pbs,
    render_mappings_pbs,
    render_unified_report_pbs,
)
from coinjoin_pipeline.storage.s3 import S3Access, S3Target

FAKE_S5CMD_DIR = Path(__file__).resolve().parents[1] / "support/persistent-index"
RUN = "s3://bucket/runs/run-1"
REPORT_INPUTS = {
    ".pipeline/exporters/worker.py": "",
    "coinjoin_emulator_data/scenario.json": "{}",
    "coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}',
    "blocksci-analysis_data/blocksci_analysis.json": "{}",
}
ANALYSIS_INPUTS = {
    "coinjoin_emulator_data/data/wallet/coinjoins.json": "{}",
    # Never read by the analyzer; the job must not download it.
    "bitcoin_data/regtest/blocks/blk00000.dat": "blocks",
}
# Records its call and writes what the stage's container would: the report into the
# exporters' run root, or the baseline into the bound analysis output.
FAKE_SINGULARITY = """#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$SINGULARITY_CALLS"
[ -n "${SINGULARITY_SLEEP:-}" ] && exec sleep "$SINGULARITY_SLEEP"
for argument in "$@"; do
  case "$argument" in
    *:/runs/emulation/logs:rw) root="${argument%%:*}" ;;
    *:/runs/emulation/selected/*/data:ro) data="${argument%%:*}" ;;
    *:/runs/emulation/selected/*:rw) output="${argument%%:*}" ;;
    PBS_RUN_ID=*) run_id="${argument#PBS_RUN_ID=}" ;;
  esac
done
if [ -n "${root:-}" ]; then
  mkdir -p "$root/$run_id/coinjoinPipeline_data"
  printf '{}\\n' > "$root/$run_id/coinjoinPipeline_data/unified_report.json"
fi
for argument in "$@"; do
  case "$argument" in
    *:/work:rw) work="${argument%%:*}" ;;
  esac
done
case "$1" in
  pull) printf 'sif of %s\\n' "$4" > "$3"; exit 0 ;;
esac
for argument in "$@"; do
  case "$argument" in
    --output) take_output=1 ;;
    *) if [ -n "${take_output:-}" ]; then tool_output="$argument"; take_output=; fi ;;
  esac
done
if [ -n "${tool_output:-}" ]; then
  printf '{"summary": {"errors": %s}}\\n' "${TOOL_ERRORS:-0}" > "$tool_output"
  exit "${TOOL_EXIT:-0}"
fi
# exec --bind <work> <sif> python3 -c|- ...: the enumerator image's Python, here the host's.
if [ "${5:-}" = python3 ] && { [ "${6:-}" = -c ] || [ "${6:-}" = - ]; }; then
  shift 4
  exec "$@"
fi
if [ "${*: -1}" = "/opt/coinjoin-analysis/data/wasabi2/false_cjtxs.json" ]; then
  [ -n "${NO_FALSE_CJTXS:-}" ] && exit 1
  printf '{"curated": true}\\n'
  exit 0
fi
case "$*" in
  *WHIRLPOOL_FUNDING_TXS*)
    printf '["whirlpool_5M"]\n'
    exit 0 ;;
  *"cp -r /opt/coinjoin-analysis/data /work/curated"*)
    for protocol in wasabi1 wasabi2 whirlpool joinmarket; do
      mkdir -p "$work/curated/$protocol"
      printf '{"curated": []}\n' > "$work/curated/$protocol/false_cjtxs.json"
    done
    printf '{}\n' > "$work/curated/wasabi2/txid_coord.json"
    exit 0 ;;
  *"export_static"*)
    html="$work/explorer-html"
    mkdir -p "$html"
    ls "$work/explorer-staging" > "$SINGULARITY_CALLS.staging"
    cat "$work/explorer-staging"/*/cj_selection.json > "$SINGULARITY_CALLS.${html##*/}.selections" 2>/dev/null || true
    printf '<html>all</html>\n' > "$html/coinjoin-explorer-offline_all.html"
    printf '<html>pool</html>\n' > "$html/coinjoin-explorer-offline__wasabi2_opencoordinator.html"
    exit 0 ;;
  *"--action split_coordinators"*)
    month="$work/dumplings/Scanner/wasabi2_opencoordinator/2025-03-01 00-00-00--2025-04-01 00-00-00_unknown-static-100-1utxo"
    mkdir -p "$month"
    printf '%s\n' "${FAKE_EXPLORER_MONTH:?}" > "$month/coinjoin_tx_info.json" ;;
esac
if [ -n "${work:-}" ]; then
  ls "$work/dumplings/Scanner" > "$SINGULARITY_CALLS.scanner"
  mkdir -p "$work/dumplings/Scanner/wasabi2"
  printf '{"coinjoins": {"a": {}, "b": {}}}\\n' > "$work/dumplings/Scanner/wasabi2/coinjoin_tx_info.json"
fi
if [ -n "${output:-}" ]; then
  ls "$(dirname "$output")" > "$SINGULARITY_CALLS.tree"
  if [ -f "$data/wallet/coinjoins.json" ]; then
    printf '{"coinjoins": {}}\\n' > "$output/coinjoin_tx_info.json"
  fi
fi
"""


@pytest.fixture
def job(tmp_path: Path) -> dict[str, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    singularity = bin_dir / "singularity"
    singularity.write_text(FAKE_SINGULARITY)
    singularity.chmod(0o700)
    credentials = tmp_path / "credentials"
    credentials.write_text("[coinjoin]\n")
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    return {"bin": bin_dir, "credentials": credentials, "scratch": scratch, "s3": tmp_path / "s3"}


def remote(job: dict[str, Path], relative: str) -> Path:
    return job["s3"] / RUN.removeprefix("s3://") / relative


def report_script(job: dict[str, Path], **options: bool) -> str:
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    return render_unified_report_pbs(target, image="docker://report:1", command="report-command", artifacts=report_artifacts(**options))


def start(job: dict[str, Path], script: str, **environment: str) -> subprocess.Popen:
    path = job["scratch"].parent / "job.pbs"
    path.write_text(script)
    return subprocess.Popen(
        ["bash", str(path)],
        env={
            **os.environ,
            "PATH": os.pathsep.join(
                (str(job["bin"]), str(FAKE_S5CMD_DIR), str(Path(sys.executable).parent), os.environ["PATH"])
            ),
            "SCRATCHDIR": str(job["scratch"]),
            "FAKE_S3": str(job["s3"]),
            "SINGULARITY_CALLS": str(job["scratch"].parent / "singularity.calls"),
            **environment,
        },
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def upload_inputs(job: dict[str, Path], inputs: dict[str, str]) -> None:
    for relative, content in inputs.items():
        remote(job, relative).parent.mkdir(parents=True, exist_ok=True)
        remote(job, relative).write_text(content)


def test_report_keeps_only_portable_bundle_inputs_and_staged_exporters(job):
    from coinjoin_pipeline.execution.conductor import _add_text

    upload_inputs(job, REPORT_INPUTS)
    bundle = remote(job, ".pipeline/conductor/bundle.tar.gz")
    bundle.parent.mkdir(parents=True)
    experiment = {
        "action": "full-run", "run_id": "run-1", "scenario": "scenario.json",
        "kubernetes": {"kubeconfig": "/private/kubeconfig", "pod_images": {"btc-node": "pinned"}},
        "artifacts": {"credentials_file": "/private/credentials", "secret_name": "secret"},
    }
    with tarfile.open(bundle, "w:gz") as archive:
        _add_text(archive, "experiment.yaml", json.dumps(experiment))
        _add_text(archive, "scenario.json", '{"name":"original"}')
        _add_text(archive, "image-lock.json", '{"images.emulator":{}}')
        _add_text(archive, "source.json", '{"origin":"image"}')
        _add_text(archive, "internal.env", "private")
    process = start(job, report_script(job))
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 0, output
    saved = remote(job, "coinjoinPipeline_data/reproduction")
    assert {p.name for p in saved.iterdir()} == {
        "experiment.yaml", "image-lock.json", "scenario.json", "source.json", "exporters",
    }
    assert (saved / "exporters/worker.py").is_file()
    assert json.loads((saved / "scenario.json").read_text()) == {"name": "original"}
    replay = json.loads((saved / "experiment.yaml").read_text())
    assert replay["kubernetes"] == {"pod_images": {"btc-node": "pinned"}}
    assert "artifacts" not in replay and "run_id" not in replay


def test_report_job_publishes_the_report_and_its_done_marker(job: dict[str, Path]) -> None:
    upload_inputs(job, REPORT_INPUTS)
    process = start(job, report_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    assert remote(job, "coinjoinPipeline_data/unified_report.json").is_file()
    assert remote(job, ".pbs/unified-report.done").read_text() == "done\n"
    assert not remote(job, ".pbs/unified-report.failed").exists()
    call = (job["scratch"].parent / "singularity.calls").read_text()
    assert f"--bind {job['scratch']}/coinjoin-run:/runs/emulation/logs:rw" in call
    assert "--env PBS_RUN_ID=run-1 docker://report:1 bash -c" in call
    assert call.rstrip().endswith('cd "/runs/emulation/logs/$PBS_RUN_ID" && report-command')
    # The scratch is emptied once the markers are in S3; the directory itself stays.
    assert list(job["scratch"].iterdir()) == []


@pytest.mark.parametrize("complete", [True, False, None])
def test_repeat_report_upload_clears_only_a_resolved_scenario_warning(job: dict[str, Path], complete) -> None:
    from exporters.artifact_paths import EARLY_END_FILE, REPORT_DIR, REPORT_FILE, SCENARIO_INCOMPLETE

    marker = f"{REPORT_DIR}/{SCENARIO_INCOMPLETE}"
    other = f"{REPORT_DIR}/other.json"
    upload_inputs(job, {**REPORT_INPUTS, REPORT_FILE: "{}", marker: "short", EARLY_END_FILE: "source", other: "keep"})
    report = json.dumps({"scenario_completion": {"complete": complete}})
    output = job["scratch"] / "coinjoin-run/run-1" / REPORT_FILE
    (job["bin"] / "singularity").write_text(
        f'#!/bin/sh\nmkdir -p "{output.parent}"\necho \'{report}\' > "{output}"\n'
    )
    process = start(job, report_script(job))
    log, _ = process.communicate(timeout=60)
    assert process.returncode == 0, log
    assert remote(job, marker).exists() is (complete is not True)
    assert remote(job, EARLY_END_FILE).read_text() == "source"
    assert remote(job, other).read_text() == "keep"
    assert json.loads(remote(job, REPORT_FILE).read_text())["scenario_completion"]["complete"] is complete


def test_report_job_keeps_the_previous_json_separate_from_fresh_outputs(job: dict[str, Path]) -> None:
    from exporters.artifact_paths import PREVIOUS_REPORT_FILE, REPORT_FILE

    upload_inputs(job, {**REPORT_INPUTS, REPORT_FILE: '{"run_manifest": {"run_id": "run-1"}}'})
    # Simulate a container which exits successfully without producing a report.
    # The job must have downloaded the previous JSON and must still fail.
    staged = job["scratch"] / "coinjoin-run/run-1" / PREVIOUS_REPORT_FILE
    (job["bin"] / "singularity").write_text(f'#!/bin/sh\ntest -s "{staged}" || exit 6\n')
    process = start(job, report_script(job))
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 1, output
    assert "Unified S3 report did not produce" in output
    assert remote(job, ".pbs/unified-report.failed").is_file()
    assert json.loads(remote(job, REPORT_FILE).read_text())["run_manifest"]["run_id"] == "run-1"


def test_report_job_without_an_analyzer_output_publishes_a_failed_marker(job: dict[str, Path]) -> None:
    upload_inputs(job, {name: content for name, content in REPORT_INPUTS.items() if "blocksci" not in name})
    process = start(job, report_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "requires blocksci-analysis_data/blocksci_analysis.json" in output
    # The same output reaches S3, for a host PBS cannot copy the output file back to.
    uploaded = remote(job, "logs/unified-report.pbs.log").read_text()
    assert "requires blocksci-analysis_data/blocksci_analysis.json" in uploaded
    assert remote(job, ".pbs/unified-report.failed").read_text() == "failed\n"
    assert not remote(job, ".pbs/unified-report.done").exists()
    assert not (job["scratch"].parent / "singularity.calls").exists()


def test_terminated_report_job_still_publishes_a_failed_marker(job: dict[str, Path]) -> None:
    upload_inputs(job, REPORT_INPUTS)
    process = start(job, report_script(job), SINGULARITY_SLEEP="30")
    calls = job["scratch"].parent / "singularity.calls"
    deadline = time.monotonic() + 30
    while not calls.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    process.send_signal(signal.SIGTERM)
    process.communicate(timeout=60)

    assert process.returncode == 143
    assert remote(job, ".pbs/unified-report.failed").is_file()
    assert not remote(job, ".pbs/unified-report.done").exists()


@pytest.mark.parametrize("mappings,dumplings", [(False, False), (True, False), (False, True), (True, True)])
def test_report_contract_reaches_the_worker(job, mappings, dumplings):
    from exporters.artifact_paths import DUMPLINGS_FILE, MAPPINGS_FILE, WALLETS_INFO_FILE
    from coinjoin_pipeline.execution.plan import full_run_plan_from_args
    from coinjoin_pipeline.execution.stage_scripts import StageScripts
    from coinjoin_pipeline.execution.preview import plan_document
    from config_support import configuration

    config = configuration({
        "action": "full-run", "run_id": "run-1", "stages.analysis": True, "stages.blocksci": True,
        "scenario": Path(__file__).resolve().parents[2] / "scenarios/overactive-local.json",
        "stages.mappings": mappings, "stages.dumplings": dumplings,
        "artifacts.uri": "s3://bucket/runs", "artifacts.endpoint_url": "https://s3.example.org",
        "artifacts.credentials_file": str(job["credentials"]), "artifacts.profile": "coinjoin",
    })
    plan = full_run_plan_from_args(config.experiment)
    report = plan.pending()[-1]
    script = StageScripts(config.experiment, S3Target.from_args(config.experiment)).render(report)
    settings = json.loads(embedded_file(script, "settings.json"))
    preview = json.loads(json.dumps(plan_document(config.experiment, plan)))["jobs"][-1]
    for key in ("downloads", "required_files", "outputs"):
        assert settings[key] == preview[key] == list(getattr(report.artifacts, key))
    assert WALLETS_INFO_FILE not in settings["required_files"]
    inputs = dict(REPORT_INPUTS)
    for name, enabled in ((MAPPINGS_FILE, mappings), (DUMPLINGS_FILE, dumplings)):
        assert (name in settings["required_files"]) == enabled
        assert (name.split("/")[0] in settings["downloads"]) == enabled
        if enabled:
            inputs[name] = "{}"
    upload_inputs(job, inputs)
    process = start(job, script)
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 0, output
    assert remote(job, settings["outputs"][0]).is_file()


def test_worker_checks_the_enabled_detector_before_running_the_report(job):
    from exporters.artifact_paths import DUMPLINGS_FILE

    upload_inputs(job, REPORT_INPUTS)
    process = start(job, report_script(job, dumplings=True))
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 1
    assert f"requires {DUMPLINGS_FILE}" in output
    assert not (job["scratch"].parent / "singularity.calls").exists()


def analysis_script(job: dict[str, Path]) -> str:
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    return render_coinjoin_analysis_pbs(target, image="docker://coinjoin:1", command="collect")


def test_analysis_job_downloads_only_emulator_data_and_publishes_the_baseline(job: dict[str, Path]) -> None:
    upload_inputs(job, ANALYSIS_INPUTS)
    process = start(job, analysis_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    assert remote(job, "coinjoin-analysis_data/coinjoin_tx_info.json").is_file()
    assert remote(job, ".pbs/coinjoin-analysis.done").read_text() == "done\n"
    calls = job["scratch"].parent / "singularity.calls"
    work = f"{job['scratch']}/coinjoin-run/run-1"
    call = calls.read_text()
    assert f"--bind {job['scratch']}/coinjoin-analysis-selected:/runs/emulation/selected:rw" in call
    assert f"--bind {work}/coinjoin-analysis_data:/runs/emulation/selected/run-1:rw" in call
    assert f"--bind {work}/coinjoin_emulator_data/data:/runs/emulation/selected/run-1/data:ro" in call
    assert call.rstrip().endswith('cd "/runs/emulation/selected/$PBS_RUN_ID" && collect')
    assert "bitcoin_data" not in Path(f"{calls}.tree").read_text().split()
    assert list(job["scratch"].iterdir()) == []


def test_analysis_job_without_emulator_data_publishes_a_failed_marker(job: dict[str, Path]) -> None:
    upload_inputs(job, {"bitcoin_data/regtest/blocks/blk00000.dat": "blocks"})
    process = start(job, analysis_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "requires coinjoin_emulator_data/data" in output
    assert remote(job, ".pbs/coinjoin-analysis.failed").is_file()
    assert not remote(job, ".pbs/coinjoin-analysis.done").exists()


def test_analysis_job_that_writes_no_baseline_fails(job: dict[str, Path]) -> None:
    upload_inputs(job, {"coinjoin_emulator_data/data/other.txt": "x"})
    process = start(job, analysis_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "did not produce coinjoin-analysis_data/coinjoin_tx_info.json" in output
    assert remote(job, ".pbs/coinjoin-analysis.failed").is_file()
    assert not remote(job, "coinjoin-analysis_data/coinjoin_tx_info.json").exists()


DUMPLINGS = "s3://bucket/dumplings"


EXPLORER = "s3://bucket/explorer"
MONTH = "2025-03-01 00-00-00--2025-04-01 00-00-00_unknown-static-100-1utxo"


def dumplings_script(job: dict[str, Path], explorer_uri: str | None = None, explorer_source: Path | None = None) -> str:
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    return render_coinjoin_analysis_dumplings_pbs(
        target,
        "docker://coinjoin:1",
        dumplings_uri=DUMPLINGS,
        coinjoin_type="wasabi2",
        explorer_uri=explorer_uri,
        explorer_source=explorer_source,
    )


def explorer_month(*coinjoins: str) -> str:
    return json.dumps({"coinjoins": {
        txid: {
            "broadcast_time": f"2025-03-0{index + 1} 10:00:00.000",
            "inputs": {"0": {"value": 100, "mix_event_type": "MIX_ENTER"}},
            "outputs": {"0": {"value": 40, "mix_event_type": "MIX_LEAVE", "burn_time": 60.0}},
        }
        for index, txid in enumerate(coinjoins)
    }})


def explorer_remote(job: dict[str, Path], relative: str) -> Path:
    return job["s3"] / EXPLORER.removeprefix("s3://") / relative


ALL_PROTOCOLS = {name: "cj\n" for name in ("WasabiCoinJoins.txt", "SamouraiCoinJoins.txt", "OtherCoinJoins.txt")}


def publish_dumplings(
    job: dict[str, Path], *, manifest_sizes: dict[str, int] | None = None, extra: dict[str, str] | None = None
) -> None:
    files = {"Wasabi2CoinJoins.txt": "cj\n", "Wasabi2CoinJoins.txt.json": "stale cache", **(extra or {})}
    root = job["s3"] / DUMPLINGS.removeprefix("s3://")
    for name, content in files.items():
        (root / "Scanner").mkdir(parents=True, exist_ok=True)
        (root / "Scanner" / name).write_text(content)
    sizes = {name: len(content) for name, content in files.items()}
    (root / "manifest.json").write_text(
        json.dumps({"last_processed_height": 900, "files": sizes if manifest_sizes is None else manifest_sizes})
    )


def test_dumplings_baseline_publishes_the_baseline_curated_false_positives_and_snapshot(
    job: dict[str, Path],
) -> None:
    publish_dumplings(job)
    process = start(job, dumplings_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    assert "baseline of 2 coinjoins through height 900" in output
    published = remote(job, "coinjoin-analysis_data")
    assert json.loads((published / "coinjoin_tx_info.json").read_text())["coinjoins"].keys() == {"a", "b"}
    assert json.loads((published / "false_cjtxs.json").read_text()) == {"curated": True}
    assert json.loads((published / "dumplings-snapshot.json").read_text())["last_processed_height"] == 900
    # A stale coinjoin-analysis cache next to the Dumplings files would replace them.
    assert (job["scratch"].parent / "singularity.calls.scanner").read_text().split() == ["Wasabi2CoinJoins.txt"]
    assert "--cjtype ww2 --action process_dumplings" in (job["scratch"].parent / "singularity.calls").read_text()
    assert remote(job, ".pbs/coinjoin-analysis.done").is_file()


def test_dumplings_baseline_without_curated_false_positives_still_succeeds(job: dict[str, Path]) -> None:
    publish_dumplings(job)
    process = start(job, dumplings_script(job), NO_FALSE_CJTXS="1")
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    assert "the image has no curated false_cjtxs.json" in output
    assert not remote(job, "coinjoin-analysis_data/false_cjtxs.json").exists()
    assert remote(job, "coinjoin-analysis_data/coinjoin_tx_info.json").is_file()


def test_dumplings_baseline_refuses_a_copy_that_differs_from_its_manifest(job: dict[str, Path]) -> None:
    publish_dumplings(job, manifest_sizes={"Wasabi2CoinJoins.txt": 999})
    process = start(job, dumplings_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "does not match its manifest" in output
    assert remote(job, ".pbs/coinjoin-analysis.failed").is_file()
    assert not (job["scratch"].parent / "singularity.calls").exists()


def test_explorer_mode_parses_every_protocol_and_uploads_only_changed_files(job: dict[str, Path]) -> None:
    publish_dumplings(job, extra=ALL_PROTOCOLS)
    stale = explorer_remote(job, "data/gone/old.json.gz")
    stale.parent.mkdir(parents=True)
    stale.write_text("from an earlier coordinator split")
    process = start(job, dumplings_script(job, EXPLORER), FAKE_EXPLORER_MONTH=explorer_month("a", "b"))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    calls = (job["scratch"].parent / "singularity.calls").read_text()
    steps = [f"--cjtype {cjtype} --action {action}" for cjtype, action in explorer_output.PARSE_STEPS]
    assert [step for step in steps if step in calls] == steps
    # Only pools whose funding coinjoins exist are split, or parse_dumplings fails on the others.
    pools = "--env_vars \"MIX_IDS=['whirlpool_5M']\""
    assert f"--cjtype sw --action process_dumplings --target-path /work/dumplings {pools}" in calls
    manifest = json.loads(explorer_remote(job, "manifest.json").read_text())
    assert manifest["height"] == 900 and manifest["coordinators"] == ["wasabi2_opencoordinator"]
    assert manifest["deleted"] == 1 and not stale.exists()
    assert f"data/wasabi2_opencoordinator/{MONTH}/coinjoin_tx_info.json.gz" in manifest["files"]
    flows = json.loads(gzip.decompress(explorer_remote(job, "flows/wasabi2_opencoordinator.json.gz").read_bytes()))
    assert [row["leaves"] for row in flows["rows"]] == [[[40, 60.0]], [[40, 60.0]]]
    assert not any(path.startswith("curves/") for path in manifest["files"])
    # The baseline for the BlockSci comparison is still the run's own output.
    assert remote(job, "coinjoin-analysis_data/coinjoin_tx_info.json").is_file()
    assert remote(job, "coinjoin-analysis_data/explorer-manifest.json").is_file()

    process = start(job, dumplings_script(job, EXPLORER), FAKE_EXPLORER_MONTH=explorer_month("a", "b"))
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 0, output
    assert json.loads(explorer_remote(job, "manifest.json").read_text())["uploaded"] == 0

    process = start(job, dumplings_script(job, EXPLORER), FAKE_EXPLORER_MONTH=explorer_month("a", "b", "c"))
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 0, output
    # The month and its compact flows changed; the baseline file stays the same.
    assert json.loads(explorer_remote(job, "manifest.json").read_text())["uploaded"] == 2


def test_explorer_mode_skips_protocols_the_dumplings_copy_has_no_coinjoins_of(job: dict[str, Path]) -> None:
    publish_dumplings(job)
    process = start(job, dumplings_script(job, EXPLORER), FAKE_EXPLORER_MONTH=explorer_month("a"))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    calls = (job["scratch"].parent / "singularity.calls").read_text()
    assert "--cjtype ww1" not in calls and "--cjtype sw" not in calls and "--cjtype jm" not in calls
    assert "no sw coinjoins in this Dumplings copy" in output


def test_explorer_page_is_rendered_from_the_shipped_explorer(job: dict[str, Path], tmp_path: Path) -> None:
    source = tmp_path / "cj_browser"
    for name in EXPLORER_ASSETS:
        (source / name).parent.mkdir(parents=True, exist_ok=True)
        (source / name).write_text(f"# {name}\n")
    publish_dumplings(job)
    script = dumplings_script(job, EXPLORER, source)
    assert embedded_file(script, "explorer/coinjoin-analysis/src/cj_browser/static/app.js") == "# static/app.js"
    assert "class FileLock" in embedded_file(script, "explorer/stubs/filelock.py")
    process = start(job, script, FAKE_EXPLORER_MONTH=explorer_month("a"))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    assert (job["scratch"].parent / "singularity.calls.staging").read_text().split() == ["wasabi2_opencoordinator"]
    files = json.loads(explorer_remote(job, "manifest.json").read_text())["files"]
    page = "html/coinjoin-explorer-offline__wasabi2_opencoordinator.html.gz"
    assert page in files and "html/coinjoin-explorer-offline_all.html.gz" not in files
    assert "coinjoin_pipeline/node/fin_windows.py" not in script
    assert not any(name.startswith("html-fins/") for name in files)
    calls = job["scratch"].parent / "singularity.calls"
    assert calls.read_text().count("export_static(") == 1
    assert not Path(f"{calls}.explorer-html.selections").read_text().strip()
    assert "fin_windows" not in json.loads(explorer_remote(job, "manifest.json").read_text())
    assert gzip.decompress(explorer_remote(job, page).read_bytes()) == b"<html>pool</html>\n"


def test_explorer_page_needs_the_whole_explorer(job: dict[str, Path], tmp_path: Path) -> None:
    with pytest.raises(PBSError, match="lacks"):
        dumplings_script(job, EXPLORER, tmp_path)


def test_explorer_output_may_not_lie_inside_the_dumplings_copy(job: dict[str, Path]) -> None:
    with pytest.raises(PBSError, match="inside the Dumplings copy"):
        dumplings_script(job, DUMPLINGS + "/explorer")


def mappings_script(job: dict[str, Path]) -> str:
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    return render_mappings_pbs(target, "docker://enumerator:1", "docker://sake:1")


def test_mappings_job_publishes_the_combined_mappings(job: dict[str, Path]) -> None:
    upload_inputs(job, {"coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}'})
    process = start(job, mappings_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    combined = json.loads(remote(job, "coinjoin-mappings_data/coinjoin_mappings.json").read_text())
    assert combined["status"] == "complete"
    # The registry is offline in tests, so the tags stay unpinned and record no digest:
    # the hash of a SIF pulled from a tag differs between pulls of the same image.
    assert combined["provenance"]["enumerator_image"] == "docker://enumerator:1"
    assert combined["provenance"]["sake_image_digest"] is None
    assert remote(job, ".pbs/coinjoin-mappings.done").is_file()


def test_mappings_provenance_records_the_registry_digest_of_the_pinned_images(
    job: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    from coinjoin_pipeline import registry

    digest = "sha256:" + "ab" * 32
    monkeypatch.setattr(registry, "registry_digest", lambda reference, timeout=0: digest)
    upload_inputs(job, {"coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}'})
    process = start(job, mappings_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    provenance = json.loads(remote(job, "coinjoin-mappings_data/coinjoin_mappings.json").read_text())["provenance"]
    assert provenance["enumerator_image"] == f"docker://enumerator@{digest}"
    assert (provenance["enumerator_image_digest"], provenance["sake_image_digest"]) == (digest, digest)


def test_mappings_provenance_hashes_a_local_sif_file(job: dict[str, Path]) -> None:
    sif = job["scratch"].parent / "enumerator.sif"
    sif.write_text("local enumerator\n")
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    upload_inputs(job, {"coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}'})
    process = start(job, render_mappings_pbs(target, str(sif), "docker://sake:1"))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    provenance = json.loads(remote(job, "coinjoin-mappings_data/coinjoin_mappings.json").read_text())["provenance"]
    assert provenance["enumerator_image_digest"] == "sha256:" + hashlib.sha256(sif.read_bytes()).hexdigest()


def test_mappings_with_tool_errors_are_partial(job: dict[str, Path]) -> None:
    upload_inputs(job, {"coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}'})
    process = start(job, mappings_script(job), TOOL_EXIT="1", TOOL_ERRORS="1")
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 0, output
    combined = json.loads(remote(job, "coinjoin-mappings_data/coinjoin_mappings.json").read_text())
    assert combined["status"] == "partial"


def test_failed_mappings_still_publish_their_partial_output(job: dict[str, Path]) -> None:
    upload_inputs(job, {"coinjoin-analysis_data/coinjoin_tx_info.json": '{"coinjoins": {}}'})
    process = start(job, mappings_script(job), TOOL_EXIT="2")
    output, _ = process.communicate(timeout=60)

    assert process.returncode != 0, output
    assert remote(job, "coinjoin-mappings_data/enumerator.json").is_file()
    assert remote(job, ".pbs/coinjoin-mappings.failed").is_file()
    assert not remote(job, ".pbs/coinjoin-mappings.done").exists()


def test_mappings_job_without_a_baseline_fails(job: dict[str, Path]) -> None:
    process = start(job, mappings_script(job))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "CoinJoin mappings require coinjoin-analysis_data/coinjoin_tx_info.json" in output
    assert remote(job, ".pbs/coinjoin-mappings.failed").is_file()


def test_blocksci_job_without_a_bitcoin_datadir_fails_before_parsing(job: dict[str, Path]) -> None:
    upload_inputs(job, {"coinjoin_emulator_data/data/btc-node/block_3.json": "{}", ".pipeline/exporters/x.py": ""})
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="coinjoin"),
    )
    process = start(job, render_blocksci_pbs(target, "docker://blocksci:1", "parse"))
    output, _ = process.communicate(timeout=60)

    assert process.returncode == 1
    assert "BlockSci requires a Bitcoin datadir containing regtest/blocks" in output
    assert remote(job, ".pbs/blocksci.failed").is_file()
    assert not remote(job, "blocksci-parse_data/manifest.json").exists()
    assert not (job["scratch"].parent / "singularity.calls").exists()


def test_mainnet_parse_keeps_diagnostics_when_the_container_fails(job, monkeypatch):
    from coinjoin_pipeline.configuration import BlockSciConfiguration
    from coinjoin_pipeline.execution.pbs import renderers

    datadir = job["bin"].parent / "bitcoin"
    (datadir / "blocks").mkdir(parents=True)
    monkeypatch.setattr(renderers, "require_storage_path", lambda _path: None)
    upload_inputs(job, {".pipeline/exporters/worker.py": ""})
    (job["bin"] / "singularity").write_text(
        "#!/bin/sh\nprintf 'Updating hash index\\n\\r12.50%% done'\nexit 19\n"
    )
    target = S3Target(
        artifact_uri="s3://bucket/runs",
        run_id="run-1",
        access=S3Access(endpoint_url="https://s3.example.org", credentials_file=str(job["credentials"]), profile="test"),
    )
    script = renderers.render_blocksci_parse_pbs(
        target, "docker://blocksci:1", "parse",
        blocksci=BlockSciConfiguration(network="bitcoin", max_block=100, external_bitcoin_datadir=str(datadir)),
    )
    process = start(job, script)
    output, _ = process.communicate(timeout=60)
    assert process.returncode == 19, output
    assert remote(job, ".pbs/blocksci-parse.failed").is_file()
    assert remote(job, "logs/blocksci-parse.resources.jsonl").is_file()
    progress = json.loads(remote(job, "logs/blocksci-parse.progress.json").read_text())
    assert (progress["phase"], progress["percent"]) == ("blocksci-hash", 12.5)


def test_blocksci_parser_and_chain_check_run_without_the_host_environment(tmp_path: Path, monkeypatch) -> None:
    from unittest import mock

    from coinjoin_pipeline.node import blocksci_jobs

    stage = mock.Mock(run_id="run-1", runs_root=tmp_path, work=tmp_path)
    stage.image_command.return_value = ["true"]
    blocksci_jobs.run_parser(stage, "true", tmp_path, 5, "parsing")
    assert stage.singularity.call_args.kwargs["cleanenv"] is True

    verification = tmp_path / blocksci_jobs.CHAIN_VERIFICATION_FILE
    verification.write_text(json.dumps({"exported_max_block": 5, "exported_block_hash": "00"}), encoding="utf-8")
    monkeypatch.setattr(blocksci_jobs.subprocess, "run", mock.Mock())
    settings = {"source": {"network": "bitcoin_regtest"}, "python_command": "python3"}
    assert blocksci_jobs.verify_chain(stage, settings, 5, update=False, index_binds=()) == (5, "00")
    assert stage.image_command.call_args.kwargs["cleanenv"] is True


def test_blocksci_config_edits_keep_the_rest_of_the_file(tmp_path: Path) -> None:
    from unittest import mock

    from coinjoin_pipeline.node import blocksci_index
    from coinjoin_pipeline.node import blocksci_jobs
    from coinjoin_pipeline.node.stage import StageFailure

    stage = mock.Mock(run_id="run-1", work=tmp_path)
    config = tmp_path / blocksci_jobs.BLOCKSCI_CONFIG_FILE
    config.parent.mkdir(parents=True)
    # A path with a quote would end the old regex's match early.
    original = {"chainConfig": {"coinName": "bitcoin_regtest", "dataDirectory": '/old/"run"/parsed'},
                "parser": {"maxBlockNum": 10, "disk": {"coinDirectory": "/mnt/data"}}}
    config.write_text(json.dumps(original), encoding="utf-8")
    blocksci_index.canonicalize_index(stage)
    blocksci_jobs.set_max_block(stage, 41)
    edited = json.loads(config.read_text())
    assert edited["chainConfig"] == {"coinName": "bitcoin_regtest", "dataDirectory": "/runs/emulation/logs/run-1/blocksci_data/parsed"}
    assert edited["parser"] == {"maxBlockNum": 42, "disk": {"coinDirectory": "/mnt/data"}}
    assert blocksci_index.config_value(stage, "parser", "maxBlockNum") == 42
    config.write_text(json.dumps({"chainConfig": {}}), encoding="utf-8")
    with pytest.raises(StageFailure, match="chainConfig.dataDirectory"):
        blocksci_index.canonicalize_index(stage)
