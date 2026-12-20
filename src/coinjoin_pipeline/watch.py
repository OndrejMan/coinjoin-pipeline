"""Follow a run's live logs: its Kubernetes pods, its PBS jobs, the frontend transcript and its driving job's log."""

from __future__ import annotations

import argparse
import json
import os
import queue
import re
import signal
import subprocess
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Callable, Iterator, TextIO

from exporters.artifact_paths import CONDUCTOR_STAGE

from .run_records import StageState, add_namespace_argument
from .console import EXIT_FAILURE, EXIT_INTERRUPTED, EXIT_OK, fail
from .execution.kubernetes import kubectl_command, resolve_kubeconfig
from .execution.pbs.defaults import MAINNET_SYNC_RESOURCES
from .execution.pbs.status import QSTAT_TIMEOUT_SECONDS, job_details
from .execution.pbs.submission import recorded_pbs_job_ids
from .execution.probes import PROBE_TERMINAL
from .node.s5client import S5Client
from .paths import default_runs_root
from .run_ids import is_valid_run_id, RUN_ID_RULE
from .run_records import marker_state
from .storage.s3 import (
    ArtifactTransportError,
    S3Access,
    S3Target,
    add_s3_arguments,
    conductor_uri,
    run_s5cmd,
    s3_arguments_root,
    s3_job_ids,
    stage_marker_uri,
)

DEFAULT_WAIT_SECONDS = 120
LIVE_WATCH_SECONDS = 120
S3_READ_SECONDS = 20
POD_DISCOVERY_POLL_SECONDS = 10
#: Discovery already obtained the job state. Local log reads need no scheduler call.
PBS_STATUS_POLL_SECONDS = 60
PBS_LOG_POLL_SECONDS = 2
#: Explicit live viewing also picks up the immediate uploads on retry and exit.
CONDUCTOR_LOG_POLL_SECONDS = 60
#: A source whose lines come from a thread of this process, not from a command.
Reader = Callable[[str, "queue.Queue[tuple[str, str | None]]", threading.Event], None]
ALL_COMPONENTS = {"controller", "uploader", "engine"}
ENGINE_SELECTORS = {
    "wasabi": "app=wasabi-coordinator",
    # coinjoin-emulator labels pods with their runtime resource name, not
    # their image/component name. The distributor is the one stable
    # JoinMarket pod across scenarios; clients are dynamically named jcs-*.
    "joinmarket": "app=joinmarket-distributor",
}
OUTER_POD_SELECTOR = "app.kubernetes.io/name=coinjoin-s3"
PBS_SUBMISSION_RE = re.compile(r"\[pbs\] Submitted (?P<stage>[a-z0-9-]+)(?: S3-compatible)? PBS job: (?P<job_id>\S+)")


class _WatchExpired(Exception):
    """The viewer's time is up, independently of the remote job's state."""


@dataclass
class _WatchReads:
    """Short-lived probes owned by this viewer, including ones started in reader threads."""

    deadline: float
    stop: threading.Event = field(default_factory=threading.Event)

    def run(
        self, command: list[str], *, timeout: float = QSTAT_TIMEOUT_SECONDS, env: dict[str, str] | None = None
    ) -> subprocess.CompletedProcess[str]:
        now = time.monotonic()
        if self.stop.is_set() or now >= self.deadline:
            raise _WatchExpired
        end = min(self.deadline, now + timeout)
        # A frontend wrapper may itself have a child. Only this read owns the new group.
        with subprocess.Popen(
            command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env, start_new_session=True
        ) as process:
            try:
                while not self.stop.is_set():
                    remaining = end - time.monotonic()
                    if remaining <= 0:
                        if end == self.deadline:
                            raise _WatchExpired
                        raise subprocess.TimeoutExpired(command, timeout)
                    try:
                        # SIGINT and SIGALRM reach the main thread only. Recheck cancellation
                        # without launching another command or blocking cleanup on a slow read.
                        out, err = process.communicate(timeout=min(remaining, 0.2))
                    except subprocess.TimeoutExpired:
                        continue
                    return subprocess.CompletedProcess(command, process.returncode, out, err)
                raise _WatchExpired
            finally:
                if process.returncode is None:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


class _WatchS5Client(S5Client):
    def __init__(self, endpoint: str, credentials: str, profile: str, *, reads: _WatchReads) -> None:
        super().__init__(endpoint, credentials, profile)
        self.reads = reads

    def run(
        self, *arguments: object, check: bool = False, timeout: float | None = None
    ) -> subprocess.CompletedProcess[str]:
        limit = S3_READ_SECONDS if timeout is None else min(S3_READ_SECONDS, timeout)
        try:
            result = self.reads.run(self.command(*arguments), timeout=limit, env=self.environment)
        except subprocess.TimeoutExpired as error:
            raise ArtifactTransportError(f"s5cmd read timed out after {limit:g} s") from error
        if check:
            result.check_returncode()
        return result


def _pbs_job_details(stage: str, job_id: str, reads: _WatchReads | None = None) -> PbsJob:
    fields = job_details(job_id) if reads is None else job_details(job_id, query=reads.run)
    if fields is None:
        raise RuntimeError(f"cannot inspect PBS job {job_id}: job not found")
    output = fields.get("Output_Path")
    if not output:
        raise RuntimeError(f"PBS job {job_id} has no Output_Path")
    observed = StageState.from_qstat(job_id, fields.get("job_state", "?"))
    return PbsJob(stage, observed, _pbs_output_path(output))


def _run_id(value: str) -> str:
    if not is_valid_run_id(value):
        raise argparse.ArgumentTypeError(f"run ID {RUN_ID_RULE}")
    return value


@dataclass(frozen=True)
class PbsJob:
    stage: str
    observed: StageState
    output_path: Path
    log_dir: Path | None = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="coinjoin-pipeline watch",
        description="Discover Kubernetes/PBS sources and stream logs for up to two minutes, including discovery.",
    )
    parser.add_argument(
        "--run-id",
        required=True,
        type=_run_id,
        help="Pipeline run ID used for Kubernetes and PBS source discovery.",
    )
    add_namespace_argument(parser)
    parser.add_argument(
        "--components",
        default="controller",
        help="Comma-separated Kubernetes log sources: controller,uploader,engine.",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Stream controller, uploader, and the selected run's engine service.",
    )
    parser.add_argument(
        "--engine",
        choices=tuple(ENGINE_SELECTORS),
        help="Run engine; inferred from the outer controller pod when omitted.",
    )
    parser.add_argument(
        "--frontend-log", type=Path, help="Also follow the local full-run tee log, replayed from its start."
    )
    parser.add_argument(
        "--conductor-log",
        action="store_true",
        help="Also follow the log of the PBS job that drives an S3 full-run, which it uploads to the "
        "run's prefix (needs --artifact-uri); its stage job IDs are read there too.",
    )
    add_s3_arguments(parser, "S3 run root of --conductor-log (default: $ARTIFACT_URI).")
    parser.add_argument(
        "--pbs",
        action="store_true",
        help="Also discover and stream PBS job output for this run.",
    )
    parser.add_argument(
        "--pbs-only",
        action="store_true",
        help="Stream PBS output without requiring Kubernetes access.",
    )
    parser.add_argument(
        "--pbs-job",
        action="append",
        default=[],
        metavar="STAGE=JOB_ID",
        help="Explicit PBS job (repeatable); overrides an automatically discovered stage.",
    )
    parser.add_argument(
        "--run-dir",
        type=Path,
        help="Run directory containing .pbs/*.jobid (auto-detected when omitted).",
    )
    parser.add_argument("--save", type=Path, help="Write the unified prefixed stream to this file.")
    parser.add_argument(
        "--tail", type=int, default=200, help="Initial lines per Kubernetes and PBS source (default: 200)."
    )
    parser.add_argument(
        "--wait-seconds",
        type=int,
        default=DEFAULT_WAIT_SECONDS,
        help=f"How long to wait for the run's pods to appear (default: {DEFAULT_WAIT_SECONDS}).",
    )
    parser.add_argument("--no-follow", action="store_true", help="Print current logs and exit.")
    return parser


def _newest_pod(payload: str) -> str | None:
    try:
        items = json.loads(payload).get("items", [])
    except (json.JSONDecodeError, AttributeError):
        return None
    if not items:
        return None
    newest = max(items, key=lambda item: item.get("metadata", {}).get("creationTimestamp", ""))
    return newest.get("metadata", {}).get("name")


def _discover_pod(kubectl: list[str], selector: str, *, wait_seconds: int, description: str) -> str:
    deadline = time.monotonic() + wait_seconds
    last_error = ""
    while True:
        result = subprocess.run(
            [*kubectl, "get", "pods", "-l", selector, "-o", "json"],
            check=False,
            capture_output=True,
            text=True,
        )
        pod = _newest_pod(result.stdout) if result.returncode == 0 else None
        if pod:
            return pod
        last_error = (result.stderr or result.stdout or "no matching pod").strip()
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out waiting for {description}: {last_error}")
        time.sleep(min(POD_DISCOVERY_POLL_SECONDS, max(0, deadline - time.monotonic())))


def _discover_engine(kubectl: list[str], outer_pod: str) -> str:
    result = subprocess.run(
        [*kubectl, "get", "pod", outer_pod, "-o", "json"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "kubectl failed").strip()
        raise RuntimeError(f"Could not inspect engine for pod {outer_pod}: {detail}")
    try:
        containers = json.loads(result.stdout).get("spec", {}).get("containers", [])
    except (json.JSONDecodeError, AttributeError) as error:
        raise RuntimeError(f"Could not parse engine metadata for pod {outer_pod}") from error
    for container in containers:
        if container.get("name") != "controller":
            continue
        for item in container.get("env") or []:
            if item.get("name") == "ENGINE" and item.get("value") in ENGINE_SELECTORS:
                return str(item["value"])
    raise RuntimeError(f"Controller pod {outer_pod} does not declare a supported ENGINE")


def _kubernetes_log_command(
    kubectl: list[str], pod: str, container: str | None, *, tail: int, follow: bool
) -> list[str]:
    command = [*kubectl, "logs", f"pod/{pod}"]
    if container:
        command.extend(["-c", container])
    command.extend([f"--tail={tail}", "--timestamps=true"])
    if follow:
        command.append("--follow=true")
    return command


def _pbs_output_path(value: str) -> Path:
    # OpenPBS reports Output_Path as "submission-host:/absolute/path".
    path = value.split(":", 1)[1] if ":" in value else value
    return Path(path).expanduser()


def _job_ids_from_frontend_log(path: Path) -> dict[str, str]:
    jobs: dict[str, str] = {}
    if not path.is_file():
        return jobs
    for match in PBS_SUBMISSION_RE.finditer(path.read_text(encoding="utf-8", errors="replace")):
        jobs[match.group("stage")] = match.group("job_id")
    return jobs


def _parse_pbs_job_specs(values: list[str]) -> dict[str, str]:
    jobs: dict[str, str] = {}
    for value in values:
        stage, separator, job_id = value.partition("=")
        if not separator or not stage.strip() or not job_id.strip():
            raise ValueError(f"invalid --pbs-job {value!r}; expected STAGE=JOB_ID")
        jobs[stage.strip()] = job_id.strip()
    return jobs


def _reader(
    name: str,
    process: subprocess.Popen[str],
    messages: queue.Queue[tuple[str, str | None]],
) -> None:
    assert process.stdout is not None
    for line in process.stdout:
        messages.put((name, line.rstrip("\n")))
    messages.put((name, None))


def _log_lines(path: Path, positions: dict[Path, int], tail: int) -> Iterator[str]:
    """Replay a source's tail once, then read only appended bytes on each poll."""
    with path.open("rb") as stream:
        # Binary offsets remain valid for parser progress written with bare CRs;
        # TextIOWrapper.tell() can return an opaque newline-decoder cookie.
        lines = (
            line
            for chunk in iter(stream.readline, b"")
            for line in chunk.decode("utf-8", errors="replace").splitlines()
        )
        if path not in positions or path.stat().st_size < positions[path]:
            yield from deque(lines, maxlen=tail)
        else:
            stream.seek(positions[path])
            yield from lines
        positions[path] = stream.tell()


def _pbs_reader(
    name: str,
    job: PbsJob,
    messages: queue.Queue[tuple[str, str | None]],
    stop: threading.Event,
    *,
    tail: int,
    follow: bool,
    reads: _WatchReads | None = None,
) -> None:
    observed = job.observed
    job_id = observed.job_id
    assert job_id is not None
    messages.put((name, f"job={job_id} state={observed.raw_state} output={job.output_path}"))
    positions: dict[Path, int] = {}
    announced_wait = False
    terminal_idle_polls = 0
    next_status = time.monotonic() + PBS_STATUS_POLL_SECONDS
    try:
        while not stop.is_set():
            emitted = False
            if job.output_path.is_file():
                for line in _log_lines(job.output_path, positions, tail):
                    emitted = True
                    messages.put((name, line))
            elif not announced_wait:
                messages.put((name, "PBS output file is not available yet; component logs are followed separately"))
                announced_wait = True

            # Mainnet workers write directly to shared storage. PBS may keep its
            # own stdout in node-local spool until the job finishes.
            if job.log_dir is not None:
                for path in sorted(job.log_dir.glob("*.log")):
                    for line in _log_lines(path, positions, tail):
                        emitted = True
                        messages.put((name, f"[{path.stem}] {line}"))
            if not follow:
                break
            if observed.phase != PROBE_TERMINAL and time.monotonic() >= next_status:
                try:
                    refreshed = _pbs_job_details(job.stage, job_id, reads).observed
                except _WatchExpired:
                    break
                except (FileNotFoundError, RuntimeError) as error:
                    messages.put((name, f"qstat unavailable: {error}"))
                    break
                if refreshed.raw_state != observed.raw_state:
                    messages.put((name, f"state={refreshed.raw_state}"))
                observed = refreshed
                next_status = time.monotonic() + PBS_STATUS_POLL_SECONDS
            terminal = observed.phase == PROBE_TERMINAL
            terminal_idle_polls = 0 if emitted or not terminal else terminal_idle_polls + 1
            if terminal and terminal_idle_polls >= 2:
                break
            stop.wait(PBS_LOG_POLL_SECONDS)
    finally:
        messages.put((name, None))


def _conductor_log_reader(
    name: str,
    messages: queue.Queue[tuple[str, str | None]],
    stop: threading.Event,
    *,
    access: S3Access,
    run_prefix: str,
    follow: bool,
) -> None:
    """Replay the log the driving job uploads to S3, then follow it until the job's terminal marker.

    The log only grows, also across the jobs that continue a run, so the lines already
    printed are counted. A job killed without a marker leaves the run resumable and this
    reader waiting, like ``tail -f`` on a quiet file.
    """
    uri = conductor_uri(run_prefix, "log")
    markers = [stage_marker_uri(run_prefix, CONDUCTOR_STAGE, outcome) for outcome in ("done", "failed")]
    printed = 0
    try:
        while not stop.is_set():
            try:
                # The marker first: the log read after it holds everything the job wrote.
                ended = marker_state(access, *markers) is not None
                result = run_s5cmd(access, "cat", uri)
            except _WatchExpired:
                break
            except ArtifactTransportError as error:
                messages.put((name, f"S3 unavailable: {error}"))
                break
            lines = (result.stdout or "").splitlines() if result.returncode == 0 else []
            for line in lines[printed:]:
                messages.put((name, line))
            printed = max(printed, len(lines))
            if not follow or ended:
                break
            stop.wait(CONDUCTOR_LOG_POLL_SECONDS)
    finally:
        messages.put((name, None))


def _write_line(line: str, save_file: TextIO | None) -> None:
    print(line, flush=True)
    if save_file is not None:
        save_file.write(line + "\n")
        save_file.flush()


def stream_sources(
    sources: dict[str, list[str]],
    save_path: Path | None = None,
    *,
    pbs_jobs: dict[str, PbsJob] | None = None,
    readers: dict[str, Reader] | None = None,
    tail: int = 200,
    follow: bool = True,
    reads: _WatchReads | None = None,
) -> int:
    messages: queue.Queue[tuple[str, str | None]] = queue.Queue()
    processes: dict[str, subprocess.Popen[str]] = {}
    threads: list[threading.Thread] = []
    stop = reads.stop if reads else threading.Event()
    save_file = None
    if save_path is not None:
        save_path = save_path.expanduser().resolve()
        save_path.parent.mkdir(parents=True, exist_ok=True)
        save_file = save_path.open("a", encoding="utf-8")
        print(f"[watch] saving unified output to {save_path}", flush=True)

    try:
        for name, command in sources.items():
            # Several sources stream at once; the finally block below reaps them.
            process = subprocess.Popen(  # pylint: disable=consider-using-with
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            processes[name] = process
            thread = threading.Thread(target=_reader, args=(name, process, messages), daemon=True)
            thread.start()
            threads.append(thread)

        for name, job in (pbs_jobs or {}).items():
            thread = threading.Thread(
                target=_pbs_reader,
                args=(name, job, messages, stop),
                kwargs={"tail": tail, "follow": follow, "reads": reads},
                daemon=True,
            )
            thread.start()
            threads.append(thread)

        for name, reader in (readers or {}).items():
            thread = threading.Thread(target=reader, args=(name, messages, stop), daemon=True)
            thread.start()
            threads.append(thread)

        active = set(processes) | set(pbs_jobs or {}) | set(readers or {})
        while active:
            name, line = messages.get()
            if line is None:
                active.discard(name)
                continue
            _write_line(f"[{name}] {line}", save_file)
    except KeyboardInterrupt:
        stop.set()
        _write_line("[watch] interrupted; the remote run is still running", save_file)
        return EXIT_INTERRUPTED
    finally:
        stop.set()
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        for process in processes.values():
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for thread in threads:
            thread.join(timeout=1)
        if save_file is not None:
            save_file.close()

    failures = [process.returncode for process in processes.values() if process.returncode not in {0, None}]
    return EXIT_FAILURE if failures else EXIT_OK


# Mainnet synchronization jobs write their logs next to the run, not to PBS Output_Path.
MAINNET_SYNC_JOBS = frozenset(f"mainnet-{stage}" for stage in MAINNET_SYNC_RESOURCES)


class _SourceError(Exception):
    """A log source cannot be discovered; main reports it as a usage error."""


def _kubernetes_sources(
    args: argparse.Namespace, components: set[str], follow: bool
) -> tuple[str, dict[str, list[str]]]:
    """Return the outer pod and one ``kubectl logs`` command per selected component."""
    kubeconfig = resolve_kubeconfig(args.kubeconfig)
    if not kubeconfig.is_file():
        raise _SourceError(f"kubeconfig not found: {kubeconfig}; pass --kubeconfig, or --pbs-only for PBS output alone")
    kubectl = kubectl_command(kubeconfig, namespace=args.namespace)
    try:
        outer_pod = _discover_pod(
            kubectl,
            f"{OUTER_POD_SELECTOR},coinjoin.run-id={args.run_id}",
            wait_seconds=args.wait_seconds,
            description=f"outer pod for run {args.run_id}",
        )
        engine = args.engine
        if "engine" in components and engine is None:
            engine = _discover_engine(kubectl, outer_pod)
        sources: dict[str, list[str]] = {}
        for component in sorted(components):
            if component in {"controller", "uploader"}:
                pod, container = outer_pod, component
            else:
                pod = _discover_pod(
                    kubectl,
                    f"{ENGINE_SELECTORS[engine]},coinjoin.run-id={args.run_id}",
                    wait_seconds=args.wait_seconds,
                    description=f"{engine} engine pod",
                )
                container = None
            sources[component] = _kubernetes_log_command(kubectl, pod, container, tail=args.tail, follow=follow)
    except (FileNotFoundError, RuntimeError) as error:
        raise _SourceError(str(error)) from error
    return outer_pod, sources


def _frontend_log(args: argparse.Namespace, watch_pbs: bool) -> Path | None:
    """The explicit --frontend-log, else the frontend transcript a PBS watch finds in the home directory."""
    if args.frontend_log:
        frontend_log = args.frontend_log.expanduser().resolve()
        if not frontend_log.is_file():
            raise _SourceError(f"frontend log not found: {frontend_log}")
        return frontend_log
    candidate = Path.home() / f"{args.run_id}-full-run.log"
    return candidate if watch_pbs and candidate.is_file() else None


def _pbs_sources(
    args: argparse.Namespace,
    runs_root: Path | None,
    frontend_log: Path | None,
    s3: S3Target | None = None,
    reads: _WatchReads | None = None,
) -> dict[str, PbsJob]:
    root = runs_root.expanduser().resolve() if runs_root else default_runs_root()
    run_dir = args.run_dir.expanduser().resolve() if args.run_dir else root / args.run_id
    job_ids = recorded_pbs_job_ids(run_dir)
    if s3 is not None:
        # The driving job submitted the stages from its node; only S3 holds their job IDs.
        try:
            job_ids.update(s3_job_ids(s3.access, s3.run_prefix))
        except ArtifactTransportError as error:
            raise _SourceError(f"cannot read the run's job IDs from S3: {error}") from error
        # The driving job's own output is the log --conductor-log follows.
        job_ids.pop(CONDUCTOR_STAGE, None)
    if frontend_log is not None:
        job_ids.update(_job_ids_from_frontend_log(frontend_log))
    try:
        job_ids.update(_parse_pbs_job_specs(args.pbs_job))
    except ValueError as error:
        raise _SourceError(str(error)) from error
    if not job_ids:
        raise _SourceError(
            f"no PBS job IDs found in {run_dir / '.pbs'}; pass --frontend-log LOG, --run-dir DIR, "
            "or --pbs-job STAGE=JOB_ID"
        )
    # Resolve each job on its own: .jobid files are never pruned, so one
    # stale job that qstat can no longer describe must not hide every live
    # stage. A missing qstat (FileNotFoundError) is still fatal.
    pbs_jobs: dict[str, PbsJob] = {}
    skipped: list[str] = []
    for stage, job_id in sorted(job_ids.items()):
        try:
            job = _pbs_job_details(stage, job_id, reads)
        except RuntimeError as error:
            skipped.append(f"{stage}={job_id}")
            print(f"[WARN] skipping {stage}={job_id}: {error}", file=sys.stderr)
            continue
        except FileNotFoundError as error:
            raise _SourceError(str(error)) from error
        if stage in MAINNET_SYNC_JOBS:
            job = replace(job, log_dir=run_dir / "logs" / stage)
        pbs_jobs[f"pbs:{stage}"] = job
    if not pbs_jobs:
        raise _SourceError(f"none of the discovered PBS jobs could be inspected: {', '.join(skipped)}")
    return pbs_jobs


def _expire_watch(_signum: int, _frame: object) -> None:
    raise _WatchExpired


def main(
    argv: list[str] | None = None,
    *,
    runs_root: Path | None = None,
) -> int:
    args = build_parser().parse_args(argv)
    if args.tail < 0 or args.wait_seconds < 0:
        return fail("--tail and --wait-seconds must be non-negative")

    if args.no_follow:
        return _watch(args, runs_root)
    # One deadline from discovery through the last line. It also interrupts a
    # blocking kubectl or a silent messages.get(), unwinding stream_sources' cleanup.
    previous = signal.signal(signal.SIGALRM, _expire_watch)
    # A frontend disconnect sends SIGTERM to the viewer's group. Unwind the
    # readers as on Ctrl+C so their separate probe groups are stopped as well.
    previous_term = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        reads = _WatchReads(time.monotonic() + LIVE_WATCH_SECONDS)
        signal.setitimer(signal.ITIMER_REAL, LIVE_WATCH_SECONDS)
        return _watch(args, runs_root, reads)
    except _WatchExpired:
        print("[watch] Two-minute limit reached. Run watch again to continue viewing.", flush=True)
        return EXIT_OK
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        signal.signal(signal.SIGTERM, previous_term)


def _watch(args: argparse.Namespace, runs_root: Path | None, reads: _WatchReads | None = None) -> int:
    watch_kubernetes = not args.pbs_only
    watch_pbs = args.pbs or args.pbs_only or bool(args.pbs_job)
    components = ALL_COMPONENTS if args.all else {item.strip() for item in args.components.split(",") if item.strip()}
    unknown = components - ALL_COMPONENTS
    if unknown or not components:
        return fail(f"invalid --components value; expected a subset of {','.join(sorted(ALL_COMPONENTS))}")

    follow = not args.no_follow
    outer_pod = None
    sources: dict[str, list[str]] = {}
    pbs_jobs: dict[str, PbsJob] = {}
    readers: dict[str, Reader] = {}
    s3: S3Target | None = None
    try:
        if args.conductor_log:
            try:
                s3 = s3_arguments_root(args).run(args.run_id)
                if reads:
                    access = replace(s3.access, client_factory=partial(_WatchS5Client, reads=reads))
                    s3 = replace(s3, access=access)
            except ValueError as error:
                raise _SourceError(f"--conductor-log: {error}") from error
            readers["conductor"] = partial(
                _conductor_log_reader, access=s3.access, run_prefix=s3.run_prefix, follow=follow
            )
        if watch_kubernetes:
            outer_pod, sources = _kubernetes_sources(args, components, follow)
        frontend_log = _frontend_log(args, watch_pbs)
        if frontend_log is not None:
            # The transcript is replayed whole: it is short, and its start (dry run, Kubernetes
            # setup) is what --tail would cut off first.
            sources["frontend"] = ["tail", "-n", "+1", *(["-f"] if follow else []), str(frontend_log)]
        if watch_pbs:
            pbs_jobs = _pbs_sources(args, runs_root, frontend_log, s3, reads)
    except _SourceError as error:
        return fail(str(error))

    print(
        f"[watch] run={args.run_id} namespace={args.namespace} outer_pod={outer_pod or '-'} "
        f"sources={','.join([*sources, *readers, *pbs_jobs])}",
        flush=True,
    )
    try:
        return stream_sources(
            sources,
            args.save,
            pbs_jobs=pbs_jobs,
            readers=readers,
            tail=args.tail,
            follow=follow,
            reads=reads,
        )
    except FileNotFoundError as error:
        return fail(f"required command not found: {error.filename}")


if __name__ == "__main__":
    raise SystemExit(main())
