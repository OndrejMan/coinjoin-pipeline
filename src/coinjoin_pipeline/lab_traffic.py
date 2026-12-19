"""Report child command starts only for a Scenario Lab frontend invocation."""

from __future__ import annotations

import json
import os
import re
import sys
import time
from functools import cache
from pathlib import Path


def _label(tool: str, words: list[str]) -> tuple[str, str] | None:
    """Keep verb names, never values, environment, paths, input or output."""
    if tool in {"qstat", "qsub", "qdel"} and not {"--help", "--version"}.intersection(words):
        flags = [w for w in words if w in {"-w", "-u", "-x", "-f", "-xf", "-B", "-W"}]
        return "PBS", " ".join([tool, *flags])
    if tool == "kubectl" and "--client" not in words:
        verbs = {"get", "top", "create", "apply", "delete", "logs", "wait", "describe", "auth", "patch", "exec"}
        resources = {"pods", "pod", "jobs", "job", "secret", "services", "events", "resourcequota", "can-i"}
        for index, verb in enumerate(words):
            if verb in verbs:
                resource = next((w for w in words[index + 1:] if w in resources), "")
                return "Kubernetes", f"kubectl {verb} {resource}".rstrip()
    if tool == "s5cmd":
        verbs = {"ls", "cat", "pipe", "cp", "rm", "du", "run", "sync", "mv"}
        for verb in words:
            if verb in verbs:
                return "S3", "s5cmd " + verb
    if tool == "kinit" and words == ["-R"]:
        return "Kerberos", "kinit -R"
    return None


@cache
def observe_lab_commands() -> None:
    """Install the process-wide hook once, even if a caller invokes main repeatedly."""
    def started(event: str, args: tuple[object, ...]) -> None:
        if event != "subprocess.Popen" or len(args) < 2 or not isinstance(args[1], (list, tuple)):
            return
        action = os.environ.get("LAB_TRAFFIC_ACTION", "")
        if (not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", action)
                or os.environ.get("PBS_JOBID") or os.environ.get("LAB_QUEUE_JOB")):
            return
        try:
            label = _label(Path(str(args[0])).name, [str(w) for w in args[1][1:]])
            if not label:
                return
            at = time.time_ns() // 1_000_000
            record = {"at": at, "action": action, "source": "pipeline", "service": label[0],
                      "command": label[1], "units": 1, "code": None, "ms": None}
            directory = Path(os.environ.get("CJ_FRONTEND_SOCKET", "/run/cj-frontend/frontend.sock")).parent / ".traffic"
            directory.mkdir(mode=0o700, exist_ok=True)
            with (directory / f"{at // 3_600_000}.jsonl").open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record) + "\n")
        except (OSError, ValueError, TypeError):
            pass  # The monitor must not interfere with a submission or its cancellation.

    sys.addaudithook(started)
