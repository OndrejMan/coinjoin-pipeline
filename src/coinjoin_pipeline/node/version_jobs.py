"""The PBS jobs of a version comparison that no other run has.

A BlockSci or Dumplings version is the ordinary job with another image. A coinjoin-analysis
version may also be a GitHub source, which is bound over the one inside the image; over
mainnet it leaves one line per CoinJoin instead of gigabytes of JSON. The last job compares
what the versions left. Shipped only with these jobs (renderers.VERSION_JOBS).

Standard library only and Python 3.8 syntax, like every module a job ships.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import urllib.request
from pathlib import Path
from typing import cast

from exporters.artifact_paths import EMULATOR_DIR, STAGED_EXPORTERS_DIR, VERSION_COMPARISON_DIR, VERSION_ROWS_DIR

from coinjoin_pipeline.node import analyzer_jobs, blocksci_analysis_jobs
from coinjoin_pipeline.node.apptainer import MISSING_RUNTIME, exec_command, find_runtime
from coinjoin_pipeline.node.blocksci_index import report_storage_at_end
from coinjoin_pipeline.node.s5client import stream_sha256
from coinjoin_pipeline.node.stage import CONTAINER_RUNS_ROOT, Stage, StageFailure
from coinjoin_pipeline.node.stage_settings import BlocksciAnalysisSettings, VersionComparisonSettings, VersionRowsSettings

#: Where the coinjoin-analysis image holds its source and its curated data/.
IMAGE_SOURCE = "/opt/coinjoin-analysis"
DOWNLOAD_TIMEOUT_SECONDS = 300
#: The whole-protocol directory coinjoin-analysis writes for each --cjtype.
PROTOCOL_DIRS = {"ww1": "wasabi1", "sw": "whirlpool", "jm": "joinmarket_all", "ww2": "wasabi2"}
COORDINATORS_FILE = "wasabi2_others/txid_coord_discovered_renamed.json"


def github_source(stage: Stage, repository: str, commit: str) -> Path:
    """The files of one commit, unpacked to the job's scratch."""
    directory = stage.scratch / "sources" / commit
    if directory.is_dir():
        return directory
    url = f"https://codeload.github.com/{repository}/tar.gz/{commit}"
    stage.log(f"downloading {url}")
    directory.mkdir(parents=True)
    archive = directory.with_suffix(".tar.gz")
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response, archive.open("wb") as handle:
        shutil.copyfileobj(response, handle)
    subprocess.run(["tar", "xzf", str(archive), "--strip-components=1", "-C", str(directory)], check=True)
    return directory


def source_binds(stage: Stage, source: list[str] | None) -> list[str]:
    return [f"{github_source(stage, source[0], source[1])}:{IMAGE_SOURCE}:ro"] if source else []


def use_image_source(stage: Stage) -> None:
    """Run everything the job starts in its image from the version's source, when it is one."""
    stage.image_binds += source_binds(stage, stage.settings.get("image_source"))


def coinjoin_analysis(stage: Stage) -> None:
    """One coinjoin-analysis version over an emulation's wallet and coordinator logs."""
    use_image_source(stage)
    analyzer_jobs.coinjoin_analysis(stage)


def copy_curated(stage: Stage, work: Path, settings: VersionRowsSettings) -> Path:
    """The curated false positives and coordinators the job uses: its own version's, or another's."""
    runtime = find_runtime()
    if runtime is None:
        raise StageFailure(MISSING_RUNTIME)
    image, binds = settings["data_image"], source_binds(stage, settings["data_source"])
    if image is None:
        image, binds = stage.settings["image"], stage.image_binds
    command = ["cp", "-r", f"{IMAGE_SOURCE}/data", "/work/curated"]
    subprocess.run(exec_command(runtime, image, command, binds=[*binds, f"{work}:/work:rw"], cleanenv=True), check=True)
    return work / "curated"


def scanner_input(stage: Stage, uri: str, copy: analyzer_jobs.DumplingsCopy) -> dict:
    """Check the publication and fingerprint the actual lists before the parser writes to Scanner/."""
    from coinjoin_pipeline.node.explorer_output import PROTOCOL_INPUTS

    if stage.storage.cat_json(f"{uri}/manifest.json") != copy.manifest:
        raise StageFailure("the published Dumplings copy changed during download")
    hashes = {}
    for path in sorted(copy.scanner.glob("*.txt")):
        with path.open("rb") as stream:
            hashes[path.name] = stream_sha256(stream)
    # The publisher hashes only detection lists. The parser also reads premix and postmix lists.
    published = {name: hashes[name] for name in PROTOCOL_INPUTS.values() if name in hashes}
    if "list_sha256" in copy.manifest and published != copy.manifest["list_sha256"]:
        raise StageFailure("the published Dumplings list checksums do not match the manifest")
    return {
        **{name: copy.manifest.get(name) for name in ("run_id", "last_processed_height", "uploaded_at")},
        "scanner_sha256": hashes,
    }


def version_rows(stage: Stage) -> None:
    """One coinjoin-analysis version over the mainnet Dumplings copy: every protocol, one line per CoinJoin."""
    from coinjoin_pipeline.node import explorer_output

    settings = cast(VersionRowsSettings, stage.settings)
    use_image_source(stage)
    stage.download(STAGED_EXPORTERS_DIR)
    copy = analyzer_jobs.download_dumplings(stage, settings["dumplings_uri"])
    identity = scanner_input(stage, settings["dumplings_uri"], copy)
    protocols = [name for kind, name in PROTOCOL_DIRS.items() if explorer_output.has_coinjoins(copy.scanner, kind)]
    curated = copy_curated(stage, copy.work, settings)
    explorer_output.prepare_scanner(copy.scanner, curated)
    output = stage.work / VERSION_ROWS_DIR
    (output / "logs").mkdir(parents=True)
    # The logs explain a version that failed.
    stage.finalizers.append(lambda: stage.upload(output, VERSION_ROWS_DIR))
    steps = [step for step in explorer_output.PARSE_STEPS if step[1] != "split_coordinators"]
    analyzer_jobs.parse_protocols(stage, copy, output / "logs", steps)
    rows = copy.work / "rows"
    rows.mkdir()
    for directory in protocols:
        command = (
            f"python3 /mnt/exporters/version_rows.py analysis /work/dumplings/Scanner/{directory}/coinjoin_tx_info.json "
            f"/work/rows/{directory}.tsv.gz "
            f"--false-positives /work/curated/{explorer_output.CURATED[directory]}/false_cjtxs.json"
        )
        if directory == "wasabi2":
            command += f" --coordinators /work/dumplings/Scanner/{COORDINATORS_FILE}"
        stage.singularity(
            command,
            binds=(f"{copy.work}:/work:rw", f"{stage.work / STAGED_EXPORTERS_DIR}:/mnt/exporters:ro"),
            cleanenv=True,
        )
        shutil.move(str(rows / f"{directory}.tsv.gz"), str(output))
    record = {
        "input": identity,
        "protocols": protocols,
        "data": {
            str(path.relative_to(curated)): hashlib.sha256(path.read_bytes()).hexdigest()
            for path in sorted(curated.rglob("*"))
            if path.is_file()
        },
    }
    (output / "version.json").write_text(json.dumps(record, indent=2) + "\n")


def blocksci_rows(stage: Stage) -> None:
    """One BlockSci version over a mainnet index: one line per CoinJoin it detects there."""
    try:
        blocksci_analysis_jobs.blocksci_analysis(stage)
        discard_index(stage)
    finally:
        # After the deletion of the index, or after a failure, which leaves it there.
        report_storage_at_end(stage, cast(BlocksciAnalysisSettings, stage.settings)["persistent"])


def discard_index(stage: Stage) -> None:
    """Delete at the end of the job the index this version parsed for itself, if it did."""
    directory = stage.settings.get("discard_index")
    if directory is None:
        return
    prefix = f"{stage.output_prefix}/{VERSION_ROWS_DIR}/"

    def discard() -> None:
        # Upload and unlock run first. A failed sync can still leave version.json in S3.
        if stage.finalization_status != 0:
            stage.log(f"keeping the index in {directory} after a failure")
            return
        files = blocksci_analysis_jobs.directory_state(stage.work / VERSION_ROWS_DIR)
        expected = {name: size for name, (size, _) in files.items()}
        if "version.json" not in files or not any(name.endswith(".tsv.gz") for name in files):
            raise StageFailure(f"missing local version rows, so the index in {directory} stays")
        if stage.storage.sizes(prefix) != expected:
            raise StageFailure(f"incomplete upload to {prefix}, so the index in {directory} stays")
        shutil.rmtree(directory)
        stage.log(f"deleted the index of this comparison in {directory}")

    stage.finalizers.append(discard)


def version_comparison(stage: Stage) -> None:
    """Compare what the versions left; fails when they differ in a way the plan does not expect."""
    settings = cast(VersionComparisonSettings, stage.settings)
    for name in (STAGED_EXPORTERS_DIR, *([EMULATOR_DIR] if settings["emulation"] else []), *settings["downloads"]):
        stage.download(name)
    output = stage.work / VERSION_COMPARISON_DIR
    output.mkdir(parents=True, exist_ok=True)
    (output / "comparison_plan.json").write_text(json.dumps(settings["plan"], indent=2) + "\n")
    # A comparison that found differences fails the job, so its report travels either way.
    stage.finalizers.append(lambda: stage.upload(output, VERSION_COMPARISON_DIR))
    stage.container(
        CONTAINER_RUNS_ROOT,
        (
            f"{stage.runs_root}:{CONTAINER_RUNS_ROOT}:rw",
            f"{stage.work / STAGED_EXPORTERS_DIR}:/mnt/exporters:ro",
        ),
        settings["command"],
    )
