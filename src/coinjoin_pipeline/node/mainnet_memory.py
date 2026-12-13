"""PBS memory requests, cgroup/process measurements and per-phase resource peaks."""

from __future__ import annotations

import json
import os
import re
import sys
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from coinjoin_pipeline.node.index_store import utc_now

if TYPE_CHECKING:
    from coinjoin_pipeline.node.mainnet_worker import JsonObject, Worker


# How often ResourceSampler records the job's memory besides every progress report.
SAMPLE_SECONDS = 30
# The processes whose own memory the sampler records, by their /proc name.
SAMPLED_PROCESSES = ("bitcoind", "dotnet")


def memory_mb(value: str) -> int:
    """A PBS memory request such as 32gb or 512mb in MiB."""
    match = re.fullmatch(r"(\d+)([kmgt]?b)", value.strip().lower())
    if match is None:
        raise ValueError("Unreadable PBS memory request: " + value)
    scale = {"b": 1 / 1024**2, "kb": 1 / 1024, "mb": 1, "gb": 1024, "tb": 1024**2}[match.group(2)]
    return int(int(match.group(1)) * scale)


def cgroup_memory(proc: Path = Path("/proc/self/cgroup"), root: Path = Path("/sys/fs/cgroup")) -> dict[str, int]:
    """This job's cgroup memory: anon (without the page cache PBS's mem counts), file and limit.

    cgroup v1 names the memory controller on its own line; v2 has the single line ``0::``.
    Missing values are left out, so a job outside a memory cgroup reports nothing.
    """
    try:
        lines = proc.read_text(encoding="utf-8").splitlines()
    except OSError:
        return {}
    paths: dict[str, str] = {}
    for line in lines:
        parts = line.split(":", 2)
        if len(parts) == 3:
            for controller in parts[1].split(",") if parts[1] else [""]:
                paths[controller] = parts[2]
    if "memory" in paths:
        directory = root / "memory" / paths["memory"].lstrip("/")
        keys, limit = {"total_rss": "anon", "total_cache": "file"}, "memory.limit_in_bytes"
    elif "" in paths:
        directory = root / paths[""].lstrip("/")
        keys, limit = {"anon": "anon", "file": "file"}, "memory.max"
    else:
        return {}
    values: dict[str, int] = {}
    try:
        for row in (directory / "memory.stat").read_text(encoding="utf-8").splitlines():
            name, _, value = row.partition(" ")
            if name in keys:
                values[keys[name]] = int(value)
    except (OSError, ValueError):
        return {}
    try:
        text = (directory / limit).read_text(encoding="utf-8").strip()
        if text.isdigit():
            values["limit"] = int(text)
    except OSError:
        pass
    return values


def cgroup_anon_bytes(proc: Path = Path("/proc/self/cgroup"), root: Path = Path("/sys/fs/cgroup")) -> int | None:
    """Anonymous memory of this job's cgroup, without the page cache that PBS's mem counts."""
    return cgroup_memory(proc, root).get("anon")


def process_memory(
    names: Sequence[str] = SAMPLED_PROCESSES, proc: Path = Path("/proc"), root: int | None = None
) -> dict[str, dict[str, int]]:
    """RssAnon and RssFile in bytes, summed over this job's processes of each name.

    Only descendants of ``root`` (this worker by default) count: a PBS node runs other jobs,
    which may run a bitcoind or a Dumplings of their own.
    """
    root = os.getpid() if root is None else root
    parents: dict[int, int] = {}
    candidates: list[tuple[int, str, dict[str, str]]] = []
    for status in proc.glob("[0-9]*/status"):
        try:
            fields = dict(line.split(":", 1) for line in status.read_text(encoding="utf-8").splitlines() if ":" in line)
            pid, parent = int(status.parent.name), int(fields.get("PPid", "0").strip() or 0)
        except (OSError, ValueError):
            continue
        parents[pid] = parent
        name = fields.get("Name", "").strip()
        if name in names:
            candidates.append((pid, name, fields))

    def descends(pid: int) -> bool:
        seen = set()
        while pid not in seen and pid > 1:
            if pid == root:
                return True
            seen.add(pid)
            pid = parents.get(pid, 0)
        return False

    totals: dict[str, dict[str, int]] = {}
    for pid, name, fields in candidates:
        if not descends(pid):
            continue
        entry = totals.setdefault(name, {"rss_anon": 0, "rss_file": 0, "processes": 0})
        entry["processes"] += 1
        for key, field in (("rss_anon", "RssAnon"), ("rss_file", "RssFile")):
            value = fields.get(field, "").split()
            if value and value[0].isdigit():
                entry[key] += int(value[0]) * 1024
    return totals


class ResourceSampler:
    """Record the job's memory: the cgroup's and Core's and Dumplings' own.

    It samples every SAMPLE_SECONDS and at every progress report, so a short phase is measured
    too. One JSON line per sample goes to ``resources.jsonl`` beside the component logs, with
    the job's phase and the heights it last reported; the peaks per phase go into its progress
    (``memory_peaks``). PBS's mem counts the page cache as well and overstates the need.
    """

    def __init__(self, worker: Worker, interval: float = SAMPLE_SECONDS) -> None:
        self.worker = worker
        self.interval = interval
        self.peaks: dict[str, dict[str, int]] = {}
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, name="resource-sampler", daemon=True)
        self.lock = threading.Lock()

    def sample(self) -> JsonObject:
        worker = self.worker
        record: JsonObject = {
            "t": utc_now(),
            "phase": worker.phase,
            "height": worker.last_height,
            "cgroup": cgroup_memory(),
            "processes": process_memory(),
        }
        try:
            record["dumplings_height"] = int((worker.dumps / "Scanner/LastProcessedBlockHeight.txt").read_text())
        except (OSError, ValueError):
            pass
        values = {f"cgroup_{key}": value for key, value in record["cgroup"].items() if key != "limit"}
        for name, entry in record["processes"].items():
            values[f"{name}_rss_anon"] = entry["rss_anon"]
            values[f"{name}_rss_file"] = entry["rss_file"]
        with self.lock:
            peaks = self.peaks.setdefault(worker.phase or "start", {})
            for key, value in values.items():
                peaks[key] = max(peaks.get(key, 0), value)
        return record

    def record(self) -> None:
        """Take one sample and append it to resources.jsonl; a failure is only reported."""
        try:
            record = self.sample()
            with self.lock:
                self.worker.logs.mkdir(parents=True, exist_ok=True)
                with (self.worker.logs / "resources.jsonl").open("a", encoding="utf-8") as log:
                    log.write(json.dumps(record) + "\n")
        except OSError as error:
            print(f"Resource sample failed: {error}", file=sys.stderr, flush=True)

    def run(self) -> None:
        while True:
            self.record()
            if self.stop.wait(self.interval):
                return

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout=10)

    def snapshot(self) -> dict[str, dict[str, int]]:
        with self.lock:
            return {phase: dict(values) for phase, values in self.peaks.items()}
