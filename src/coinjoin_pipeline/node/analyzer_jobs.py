"""The S3 PBS jobs that run coinjoin-analysis, the mappings and the unified report.

None of them touches a BlockSci index; ``blocksci_jobs`` writes one, ``blocksci_analysis_jobs`` reads one.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple, cast

from exporters.artifact_paths import (
    BASELINE_FILE,
    COINJOIN_ANALYSIS_DIR,
    EMULATOR_DATA_DIR,
    EMULATOR_DIR,
    FALSE_CJTXS_FILE,
    MAPPINGS_DIR,
    PREVIOUS_REPORT_FILE,
    REPORT_DIR,
    REPORT_FILE,
    SCENARIO_INCOMPLETE,
    STAGED_EXPORTERS_DIR,
)

from coinjoin_pipeline.node.stage import CONTAINER_RUNS_ROOT, CONTAINER_SELECTED_ROOT, Stage, StageFailure
from coinjoin_pipeline.node.stage_settings import (
    CoinjoinToolsSettings,
    CommandSettings,
    DumplingsBaselineSettings,
    MappingsSettings,
    UnifiedReportSettings,
)


def unified_report(stage: Stage) -> None:
    """Join the precomputed analyzer outputs into the JSON and Markdown report."""
    from coinjoin_pipeline.node.reproduction import include_reproduction

    settings = cast(UnifiedReportSettings, stage.settings)
    stage.log("downloading lightweight report inputs")
    for name in settings["downloads"]:
        stage.download(name)
    for relative in settings["required_files"]:
        stage.require_file(relative, f"Unified S3 report requires {relative}")
    previous = stage.source(REPORT_FILE)
    if stage.storage.exists(previous):
        stage.log("downloading the previous report for manifest comparison")
        destination = stage.work / PREVIOUS_REPORT_FILE
        destination.parent.mkdir(parents=True, exist_ok=True)
        stage.storage.copy(previous, str(destination))
    stage.log("assembling JSON and Markdown from precomputed analyzer outputs")
    stage.container(
        CONTAINER_RUNS_ROOT,
        (
            f"{stage.runs_root}:{CONTAINER_RUNS_ROOT}:rw",
            f"{stage.work / STAGED_EXPORTERS_DIR}:/mnt/exporters:ro",
        ),
        settings["command"],
    )
    for relative in settings["outputs"]:
        stage.require_file(relative, f"Unified S3 report did not produce {relative}")
    include_reproduction(stage)
    stage.upload(stage.work / REPORT_DIR, REPORT_DIR)
    clear_completed_warning(stage)
    stage.log("report upload complete")


def clear_completed_warning(stage: Stage) -> None:
    """A repeat upload merges into S3. Retire only the derived marker of a now complete run."""
    relative = f"{REPORT_DIR}/{SCENARIO_INCOMPLETE}"
    uri = f"{stage.output_prefix}/{relative}"
    if (stage.work / relative).exists() or not stage.storage.exists(uri):
        return
    progress = json.loads((stage.work / REPORT_FILE).read_bytes()).get("scenario_completion")
    if progress and progress.get("complete") is True and not stage.storage.remove(uri):
        raise StageFailure(f"could not clear the stale scenario warning at {uri}")


def coinjoin_analysis(stage: Stage) -> None:
    """Run the coinjoin-analysis baseline over the emulator's wallet and coordinator logs.

    The collector scans every run below its root, so the container sees a root that
    holds this run alone: the output directory, with the emulator data read-only in it.
    """
    settings = cast(CommandSettings, stage.settings)
    stage.download(EMULATOR_DIR)
    data = stage.work / EMULATOR_DATA_DIR
    if not data.is_dir():
        raise StageFailure(f"Coinjoin analysis requires {EMULATOR_DATA_DIR}")
    output = stage.work / COINJOIN_ANALYSIS_DIR
    output.mkdir(parents=True, exist_ok=True)
    selected = stage.scratch / "coinjoin-analysis-selected"
    (selected / stage.run_id).mkdir(parents=True, exist_ok=True)
    run_root = f"{CONTAINER_SELECTED_ROOT}/{stage.run_id}"
    stage.container(
        CONTAINER_SELECTED_ROOT,
        (
            f"{selected}:{CONTAINER_SELECTED_ROOT}:rw",
            f"{output}:{run_root}:rw",
            f"{data}:{run_root}/data:ro",
        ),
        settings["command"],
    )
    stage.require_file(BASELINE_FILE, f"Coinjoin analysis did not produce {BASELINE_FILE}")
    stage.upload(output, COINJOIN_ANALYSIS_DIR)


def coinjoin_tools(stage: Stage) -> None:
    """One invocation of a shipped coinjoin-analysis CLI on a copy of its input.

    Every file it leaves, its log and invocation included, is published under its own
    result directory even when the analyzer fails; the comparison baseline is untouched.
    """
    settings = cast(CoinjoinToolsSettings, stage.settings)
    result_id = f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{os.environ.get('PBS_JOBID') or 'manual'}"
    relative = f"{settings['output_directory']}/{settings['program']}/{result_id}"
    output = stage.work / relative
    (output / "input").mkdir(parents=True)
    stage.finalizers.append(lambda: stage.upload(output, relative))
    if settings.get("input_uri"):
        source = str(settings["input_uri"]).rstrip("/")
        stage.storage.run("sync", f"{source}/*", f"{output / 'input'}/", check=True, timeout=None)
    else:
        experiment = output / "input" / stage.run_id
        experiment.mkdir(parents=True)
        stage.download_optional(COINJOIN_ANALYSIS_DIR, experiment)
        stage.download_optional(EMULATOR_DATA_DIR, experiment / "data")
        if not any(path.is_file() for path in experiment.rglob("*")):
            raise StageFailure("The run has no baseline or emulator data; provide coinjoin_analysis.input_uri")
    (output / "invocation.json").write_text(json.dumps(settings["invocation"], indent=2) + "\n")
    for name, content in settings["files"].items():
        (output / name).write_text(content)
    stage.singularity(
        settings["command"],
        binds=(f"{output}:/work:rw",),
        environment=("MPLBACKEND=Agg", "MPLCONFIGDIR=/tmp/matplotlib"),
        cleanenv=True,
        log=output / "analysis.log",
    )


class DumplingsCopy(NamedTuple):
    """The Dumplings copy mainnet-sync publishes, downloaded to the job's scratch."""

    # Parent of dumplings/Scanner/, bound at /work; coinjoin-analysis writes there.
    work: Path
    scanner: Path
    manifest_path: Path
    manifest: dict


def download_dumplings(stage: Stage, uri: str) -> DumplingsCopy:
    """Download and check the Dumplings copy.

    ``manifest.json``, written last, names the copy's height and file sizes; a copy
    without it is being replaced or its upload failed.
    """
    stage.log(f"reading the Dumplings copy from {uri}")
    manifest_path = stage.work / "dumplings-manifest.json"
    stage.storage.copy(f"{uri}/manifest.json", str(manifest_path))
    manifest = json.loads(manifest_path.read_text())
    height = manifest["last_processed_height"]
    stage.log(f"Dumplings Scanner/ at height {height}")
    # Parent of Scanner/: parse_dumplings also writes summary.log and operation.txt one level up.
    work = stage.scratch / "dumplings-work"
    scanner = work / "dumplings/Scanner"
    scanner.mkdir(parents=True)
    stage.storage.copy(f"{uri}/Scanner/*", f"{scanner}/", timeout=None)
    sizes = {
        os.path.relpath(os.path.join(directory, name), scanner): os.path.getsize(os.path.join(directory, name))
        for directory, _, names in os.walk(scanner)
        for name in names
    }
    if sizes != manifest["files"]:
        raise StageFailure("the downloaded Scanner/ does not match its manifest")
    # coinjoin-analysis reads <file>.json instead of a Dumplings file when one exists and
    # never checks its age, so the snapshot must arrive without them.
    for cached in scanner.glob("*.txt.json"):
        cached.unlink()
    return DumplingsCopy(work, scanner, manifest_path, manifest)


def dumplings_baseline(stage: Stage) -> None:
    """The mainnet baseline: coinjoin-analysis over the Dumplings copy mainnet-sync publishes."""
    settings = cast(DumplingsBaselineSettings, stage.settings)
    mix_id = settings["mix_id"]
    output = stage.work / COINJOIN_ANALYSIS_DIR
    output.mkdir(parents=True, exist_ok=True)
    copy = download_dumplings(stage, settings["dumplings_uri"])
    work, scanner, manifest_path, manifest = copy
    height = manifest["last_processed_height"]
    explorer_uri = settings.get("explorer_uri")
    if explorer_uri:
        explore(stage, copy, explorer_uri.rstrip("/"), settings.get("explorer_page", False))
    else:
        stage.singularity(
            f"cd /work && {settings['command']}",
            binds=(f"{work}:/work:rw",),
            environment=("MPLCONFIGDIR=/tmp",),
            cleanenv=True,
        )
    baseline = scanner / mix_id / "coinjoin_tx_info.json"
    if not baseline.is_file():
        raise StageFailure(f"coinjoin-analysis did not produce Scanner/{mix_id}/coinjoin_tx_info.json")
    shutil.copyfile(baseline, stage.work / BASELINE_FILE)
    # The curated false positives shipped with this coinjoin-analysis image, for the comparison.
    false_cjtxs = stage.work / FALSE_CJTXS_FILE
    curated = f"/opt/coinjoin-analysis/data/{settings['false_cjtxs']}/false_cjtxs.json"
    with false_cjtxs.open("wb") as handle:
        copied = subprocess.run(stage.image_command("cat", curated, cleanenv=True), stdout=handle)
    if copied.returncode:
        print(f"[{stage.name}] the image has no curated false_cjtxs.json", file=sys.stderr)
        false_cjtxs.unlink()
    shutil.copyfile(manifest_path, stage.work / settings["snapshot_file"])
    coinjoins = len(json.loads((stage.work / BASELINE_FILE).read_text())["coinjoins"])
    stage.log(f"baseline of {coinjoins} coinjoins through height {height}")
    stage.upload(output, COINJOIN_ANALYSIS_DIR)


# Run in the coinjoin-analysis image with the shipped Explorer; it writes the offline pages.
EXPORT_PAGE = (
    "import sys; sys.path[:0] = ['/explorer/stubs', '/explorer/coinjoin-analysis/src']; "
    "from cj_browser.export_browser_static import export_static; "
    "export_static('/work/explorer-staging', '/work/explorer-html', num_workers=int(sys.argv[1]))"
)


def parse_protocols(stage: Stage, copy: DumplingsCopy, logs: Path, steps: Sequence[tuple[str, str]]) -> str | None:
    """Run the (cjtype, action) steps of parse_dumplings over the copy; return the date its intervals end at."""
    from coinjoin_pipeline.node import explorer_output

    environment = ("MPLCONFIGDIR=/tmp", "HOME=/work/home")
    (copy.work / "home").mkdir(exist_ok=True)
    binds = (f"{copy.work}:/work:rw",)
    stop = explorer_output.stop_date(copy.scanner)
    stage.log(f"intervals end at the newest coinjoin's block time: {stop or 'unknown, the time of this run'}")
    for cjtype, action in steps:
        if not explorer_output.has_coinjoins(copy.scanner, cjtype):
            stage.log(f"no {cjtype} coinjoins in this Dumplings copy; {action} skipped")
            continue
        pools = None
        if cjtype == "sw":
            found = subprocess.run(
                stage.image_command("python3", "-c", explorer_output.WHIRLPOOL_POOLS, binds=binds, cleanenv=True),
                check=True,
                stdout=subprocess.PIPE,
                text=True,
            )
            pools = json.loads(found.stdout.strip().splitlines()[-1])
            stage.log(f"Whirlpool pools with their funding coinjoins: {', '.join(pools) or 'none'}")
        options = explorer_output.parse_options(pools, stop)
        started = time.monotonic()
        stage.log(f"parse_dumplings --cjtype {cjtype} --action {action}")
        stage.singularity(
            f"cd /work && python -m cj_process.parse_dumplings --cjtype {cjtype} --action {action} "
            f"--target-path /work/dumplings{options}",
            binds=binds,
            environment=environment,
            cleanenv=True,
            log=logs / f"{cjtype}-{action}.log",
        )
        stage.log(f"{cjtype} {action} took {time.monotonic() - started:.0f} s")
    return stop


def explore(stage: Stage, copy: DumplingsCopy, prefix: str, page: bool) -> None:
    """Parse every protocol and bring the CoinJoin Explorer data under prefix up to this snapshot.

    Only files whose content changed travel; manifest.json goes first and comes back last, so a
    reader never takes a half-updated tree for a complete one.
    """
    # Shipped only with this job (renderers.EXPLORER_OUTPUT).
    from coinjoin_pipeline.node import explorer_output

    work, scanner, snapshot = copy.work, copy.scanner, copy.manifest
    environment = ("MPLCONFIGDIR=/tmp", "HOME=/work/home")
    (work / "home").mkdir(exist_ok=True)
    binds = (f"{work}:/work:rw",)
    stage.singularity("cp -r /opt/coinjoin-analysis/data /work/curated", binds=binds, cleanenv=True)
    explorer_output.prepare_scanner(scanner, work / "curated")
    logs = stage.work / COINJOIN_ANALYSIS_DIR / "explorer-logs"
    logs.mkdir(parents=True, exist_ok=True)
    stop = parse_protocols(stage, copy, logs, explorer_output.PARSE_STEPS)
    height = snapshot["last_processed_height"]
    html = None
    if page:
        started = time.monotonic()
        explorer_output.stage_for_explorer(scanner, work / "explorer-staging")
        shipped = stage.scratch / ".stage-runtime" / "explorer"
        stage.singularity(
            f'python3 -c "{EXPORT_PAGE}" {int(stage.settings["ncpus"])}',
            binds=(*binds, f"{shipped}:/explorer:ro"),
            environment=environment,
            cleanenv=True,
            log=logs / "explorer-page.log",
        )
        html = work / "explorer-html"
        stage.log(f"Explorer page took {time.monotonic() - started:.0f} s")
    out = stage.scratch / "explorer-out"
    explorer_output.build_output(scanner, out, html)
    current = explorer_output.files(out)
    manifest_uri = prefix + "/manifest.json"
    previous = stage.storage.cat_json(manifest_uri) if stage.storage.exists(manifest_uri) else {}
    present = set(stage.storage.sizes(prefix + "/")) - {"manifest.json"}
    upload, _ = explorer_output.changes(previous, current)
    deletions = sorted(present - set(current))
    stage.storage.remove(manifest_uri)
    commands = stage.scratch / "explorer-upload.txt"
    commands.write_text("".join(line + "\n" for line in explorer_output.iter_commands(upload, deletions, out, prefix)))
    if upload or deletions:
        stage.log(f"uploading {len(upload)} changed files, deleting {len(deletions)}")
        stage.storage.run("run", str(commands), check=True, timeout=None)
    if stage.storage.sizes(prefix + "/") != {name: item["size"] for name, item in current.items()}:
        raise StageFailure("The explorer data in S3 do not match the files this job built")
    value = {
        "schema_version": explorer_output.MANIFEST_SCHEMA,
        "run_id": stage.run_id,
        "height": height,
        "dumplings": {key: snapshot.get(key) for key in ("run_id", "last_processed_height", "uploaded_at")},
        "image": stage.settings["image"],
        "inputs": explorer_output.scanner_inputs(scanner),
        "interval_stop_date": stop,
        "coordinators": explorer_output.coordinators(scanner),
        "uploaded": len(upload),
        "deleted": len(deletions),
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "files": current,
    }
    kept = stage.work / COINJOIN_ANALYSIS_DIR / "explorer-manifest.json"
    kept.write_text(json.dumps(value, indent=2) + "\n")
    stage.storage.copy(kept, manifest_uri)
    stage.log(f"explorer data at height {height}: {len(current)} files, {len(upload)} uploaded")


def coinjoin_mappings(stage: Stage) -> None:
    """Wasabi input-output mappings and Sake over the coinjoin-analysis baseline.

    The enumerator and Sake run from ``templates/mappings_run.sh``; their output is
    published even when they fail.
    """
    settings = cast(MappingsSettings, stage.settings)
    output = stage.work / MAPPINGS_DIR
    output.mkdir(parents=True, exist_ok=True)
    stage.finalizers.append(lambda: stage.upload(output, MAPPINGS_DIR))
    stage.log("downloading coinjoin-analysis input")
    stage.download(COINJOIN_ANALYSIS_DIR)
    stage.require_file(BASELINE_FILE, f"CoinJoin mappings require {BASELINE_FILE}")
    environment = {
        **os.environ,
        "WORK": str(stage.work),
        "OUT": str(output),
        "INPUT": str(stage.work / BASELINE_FILE),
        "ENUMERATOR_IMAGE": settings["enumerator_image"],
        "SAKE_IMAGE": settings["sake_image"],
    }
    subprocess.run(["bash", "-euo", "pipefail", "-c", settings["script"]], env=environment, check=True)
    stage.log("completed")
