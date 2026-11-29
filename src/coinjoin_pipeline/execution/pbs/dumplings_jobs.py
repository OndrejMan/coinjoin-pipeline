"""The S3 PBS job that runs the Dumplings scanner over an emulation's exported regtest chain.

Dumplings reads blocks from Bitcoin Core over RPC, and the emulator exports its chain only
as ``getblock`` JSON with every transaction's hex. The job rebuilds each raw block from that
JSON, submits the blocks in height order to a fresh regtest Core and lets Dumplings scan the
result. It is a second detector that sees only the chain, scored like BlockSci against the
emulator's producer labels.

Standard library only and Python 3.8 syntax, like every module a job ships.
"""

from __future__ import annotations

import base64
import hashlib
import json
import shutil
import socket
import struct
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import cast

from exporters.artifact_paths import DUMPLINGS_DIR, EXPORTED_BLOCK_GLOB, EXPORTED_BLOCKS_DIR, block_height_from_path

from coinjoin_pipeline.execution.pbs.apptainer import MISSING_RUNTIME, alias_binds, exec_command, find_runtime
from coinjoin_pipeline.execution.pbs.stage import Stage, StageFailure
from coinjoin_pipeline.execution.pbs.stage_settings import DumplingsSettings

DETECTION_SCHEMA_VERSION = "1.0"
#: The Scanner files that list detected CoinJoins, and the protocol each one stands for.
SCANNER_FILES = (
    ("Wasabi2CoinJoins.txt", "wasabi2"),
    ("WasabiCoinJoins.txt", "wasabi1"),
    ("SamouraiCoinJoins.txt", "whirlpool"),
    ("OtherCoinJoins.txt", "other"),
)
#: Dumplings' own minimum Wasabi 2 input count, used when the run sets none.
DEFAULT_MIN_WW2_INPUTS = 15
RPC_START_SECONDS = 300
RPC_TIMEOUT_SECONDS = 60
CORE_STOP_SECONDS = 120


def compact_size(value: int) -> bytes:
    """Bitcoin's variable-length integer, which counts the transactions of a block."""
    if value < 0xFD:
        return struct.pack("<B", value)
    if value <= 0xFFFF:
        return b"\xfd" + struct.pack("<H", value)
    if value <= 0xFFFFFFFF:
        return b"\xfe" + struct.pack("<I", value)
    return b"\xff" + struct.pack("<Q", value)


def block_header(block: dict) -> bytes:
    """The 80-byte header of a ``getblock`` JSON block."""
    previous = block.get("previousblockhash") or "00" * 32
    return b"".join(
        (
            struct.pack("<i", block["version"]),
            bytes.fromhex(previous)[::-1],
            bytes.fromhex(block["merkleroot"])[::-1],
            struct.pack("<III", block["time"], int(block["bits"], 16), block["nonce"]),
        )
    )


def block_hash(header: bytes) -> str:
    return hashlib.sha256(hashlib.sha256(header).digest()).digest()[::-1].hex()


def raw_block(block: dict) -> str:
    """The serialized block, as ``submitblock`` takes it, from ``getblock`` verbosity-2 JSON.

    The rebuilt header must hash to the exported hash, so a changed export format fails
    here rather than as a block Core rejects for some other reason.
    """
    header = block_header(block)
    if block_hash(header) != block["hash"]:
        raise StageFailure(f"Exported block {block.get('height')} does not rebuild to its hash {block['hash']}")
    transactions = block.get("tx") or []
    if any(not isinstance(tx, dict) or not tx.get("hex") for tx in transactions):
        raise StageFailure(f"Exported block {block['height']} lacks the hex of a transaction")
    return (header + compact_size(len(transactions))).hex() + "".join(tx["hex"] for tx in transactions)


def exported_blocks(directory: Path) -> list[Path]:
    """The exported block files in height order; the chain must run from 0 without a gap."""
    heights = {}
    for path in directory.glob(EXPORTED_BLOCK_GLOB):
        height = block_height_from_path(path)
        if height is not None:
            heights[height] = path
    if not heights:
        raise StageFailure(f"The emulation exported no blocks below {EXPORTED_BLOCKS_DIR}")
    missing = sorted(set(range(max(heights) + 1)) - set(heights))
    if missing:
        raise StageFailure(f"The exported chain lacks block {missing[0]} (of {len(missing)} missing)")
    return [heights[height] for height in range(max(heights) + 1)]


def scanner_detections(scanner: Path) -> dict[str, str]:
    """The txid of every CoinJoin a Scanner/ directory lists, and its protocol.

    Each line starts with ``<txid>:::``. A transaction in two files would be a Dumplings
    bug, since it assigns one protocol per transaction; the job refuses it.
    """
    detections: dict[str, str] = {}
    for name, protocol in SCANNER_FILES:
        path = scanner / name
        if not path.is_file():
            raise StageFailure(f"Dumplings did not write Scanner/{name}")
        for line in path.read_text(encoding="utf-8").splitlines():
            txid = line.split(":::", 1)[0].strip()
            if not txid:
                continue
            if txid in detections and detections[txid] != protocol:
                raise StageFailure(f"Dumplings lists {txid} as both {detections[txid]} and {protocol}")
            detections[txid] = protocol
    return detections


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class CoreRpc:
    """JSON-RPC to the job's own regtest Core, authenticated by its cookie file."""

    def __init__(self, port: int, cookie: Path) -> None:
        self.url = f"http://127.0.0.1:{port}/"
        self.cookie = cookie

    def call(self, method: str, *params: object) -> object:
        token = base64.b64encode(self.cookie.read_text(encoding="utf-8").strip().encode()).decode()
        request = urllib.request.Request(
            self.url,
            data=json.dumps({"jsonrpc": "1.0", "id": method, "method": method, "params": list(params)}).encode(),
            headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=RPC_TIMEOUT_SECONDS) as response:
                answer = json.loads(response.read())
        except urllib.error.HTTPError as error:
            # Core answers an RPC error with a status of 500 and the error in the body.
            answer = json.loads(error.read() or b"{}")
        if answer.get("error"):
            raise StageFailure(f"Core {method} failed: {answer['error']}")
        return answer.get("result")


def wait_for_core(rpc: CoreRpc, core: subprocess.Popen, log: Path) -> None:
    """Wait until Core answers RPC; fail when it exits or does not start in time."""
    deadline = time.monotonic() + RPC_START_SECONDS
    while time.monotonic() < deadline:
        if core.poll() is not None:
            raise StageFailure(f"Core exited with {core.returncode} while starting; see {log.name}")
        if rpc.cookie.is_file():
            try:
                rpc.call("getblockchaininfo")
                return
            except (OSError, ValueError, StageFailure):
                pass
        time.sleep(1)
    raise StageFailure(f"Core did not answer RPC within {RPC_START_SECONDS} s")


def stop_core(rpc: CoreRpc, core: subprocess.Popen) -> None:
    """Ask Core to stop, and kill it when it does not."""
    if core.poll() is not None:
        return
    try:
        rpc.call("stop")
        core.wait(timeout=CORE_STOP_SECONDS)
    except (OSError, ValueError, StageFailure, subprocess.TimeoutExpired):
        core.kill()
        core.wait()


def submit_chain(rpc: CoreRpc, blocks: list[Path]) -> tuple[int, str]:
    """Submit blocks 1..tip; block 0 must be the regtest genesis Core already has. Return the tip."""
    genesis = json.loads(blocks[0].read_text(encoding="utf-8"))
    if rpc.call("getblockhash", 0) != genesis["hash"]:
        raise StageFailure("The exported chain does not start at the regtest genesis block")
    tip = genesis["hash"]
    for height, path in enumerate(blocks[1:], start=1):
        block = json.loads(path.read_text(encoding="utf-8"))
        result = rpc.call("submitblock", raw_block(block))
        if result is not None:
            raise StageFailure(f"Core rejected exported block {height}: {result}")
        tip = block["hash"]
    if rpc.call("getbestblockhash") != tip:
        raise StageFailure("Core's best block is not the exported tip")
    return len(blocks) - 1, tip


def scan_chain(
    blocks_dir: Path,
    work: Path,
    run: Callable[[str, Sequence[object], Sequence[str], Path | None], list[str]],
    *,
    core_image: str,
    dumplings_image: str,
    min_ww2_inputs: int | None,
    log: Callable[[str], None] = print,
) -> dict:
    """Load the exported chain into a fresh regtest Core and scan it with Dumplings.

    run turns (image, command, binds, working directory) into the argv that runs the
    command in that image. Core's data and the Scanner/ directory are written below work,
    the component logs to work/logs. Returns the detection record the job publishes.
    """
    blocks = exported_blocks(blocks_dir)
    # Both containers see these paths bound at themselves, so they must be symlink-free.
    work = work.resolve()
    datadir, scanner_root, logs = work / "regtest-core", work / "dumplings", work / "logs"
    for directory in (datadir, scanner_root, logs):
        directory.mkdir(parents=True, exist_ok=True)
    port = free_port()
    core_log = logs / "core.log"
    core_argv = run(
        core_image,
        (
            "bitcoind",
            f"-datadir={datadir}",
            "-chain=regtest",
            "-server=1",
            "-listen=0",
            # Dumplings scans a frozen chain only from a Core without peers.
            "-networkactive=0",
            "-printtoconsole=1",
            f"-rpcport={port}",
            "-rpcbind=127.0.0.1",
            "-rpcallowip=127.0.0.1",
        ),
        alias_binds(datadir),
        None,
    )
    rpc = CoreRpc(port, datadir / "regtest" / ".cookie")
    threshold = min_ww2_inputs if min_ww2_inputs is not None else DEFAULT_MIN_WW2_INPUTS
    with core_log.open("ab") as kept, subprocess.Popen(
        core_argv, stdout=kept, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL
    ) as core:
        try:
            wait_for_core(rpc, core, core_log)
            log(f"submitting {len(blocks) - 1} exported blocks to regtest Core")
            height, tip = submit_chain(rpc, blocks)
            log(f"scanning heights 1..{height} with Dumplings, minimum {threshold} Wasabi 2 inputs")
            scan = run(
                dumplings_image,
                (
                    "dotnet",
                    "/app/Dumplings.Cli.dll",
                    "sync",
                    f"--rpccookiefile={rpc.cookie}",
                    f"--rpcurl={rpc.url}",
                    "--network=regtest",
                    "--startheight=1",
                    "--include-tip",
                    f"--frozen-height={height}",
                    *([f"--min-ww2-inputs={min_ww2_inputs}"] if min_ww2_inputs is not None else []),
                ),
                (*alias_binds(datadir, "ro"), *alias_binds(scanner_root)),
                scanner_root,
            )
            with (logs / "dumplings.log").open("ab") as scan_log:
                subprocess.run(scan, stdout=scan_log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, check=True)
        finally:
            stop_core(rpc, core)
    scanner = scanner_root / "Scanner"
    detections = scanner_detections(scanner)
    counts: dict[str, int] = {protocol: 0 for _, protocol in SCANNER_FILES}
    for protocol in detections.values():
        counts[protocol] += 1
    return {
        "schema_version": DETECTION_SCHEMA_VERSION,
        "chain": {"network": "regtest", "height": height, "tip_hash": tip},
        "parameters": {"min_ww2_inputs": threshold, "regtest_rules": True},
        "images": {"core": core_image, "dumplings": dumplings_image},
        "protocol_counts": counts,
        "coinjoins": dict(sorted(detections.items())),
    }


def dumplings(stage: Stage) -> None:
    """Dumplings over the emulation's exported chain; publishes Scanner/ and the detection record."""
    settings = cast(DumplingsSettings, stage.settings)
    runtime = find_runtime()
    if runtime is None:
        raise StageFailure(MISSING_RUNTIME)
    output = stage.work / DUMPLINGS_DIR
    output.mkdir(parents=True, exist_ok=True)
    stage.finalizers.append(lambda: stage.upload(output, DUMPLINGS_DIR))
    stage.log("downloading the exported chain")
    stage.download(EXPORTED_BLOCKS_DIR)
    work = stage.scratch / "dumplings-work"

    def run(image: str, command: Sequence[object], binds: Sequence[str], pwd: Path | None) -> list[str]:
        return exec_command(runtime, image, command, binds=binds, cleanenv=True, pwd=pwd)

    try:
        record = scan_chain(
            stage.work / EXPORTED_BLOCKS_DIR,
            work,
            run,
            core_image=settings["core_image"],
            dumplings_image=settings["dumplings_image"],
            min_ww2_inputs=settings["min_ww2_inputs"],
            log=stage.log,
        )
    finally:
        # The logs and whatever Dumplings wrote are published even when the scan fails.
        for name in ("logs", "dumplings/Scanner"):
            if (work / name).is_dir():
                shutil.copytree(work / name, output / Path(name).name, dirs_exist_ok=True)
    record["run_id"] = stage.run_id
    (output / "dumplings_detection.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    stage.log(f"Dumplings found {json.dumps(record['protocol_counts'])}")
