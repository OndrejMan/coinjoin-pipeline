"""Read BlockSci's carriage-return progress bars without losing their phase headings."""

from __future__ import annotations

import os
import re
import threading
from pathlib import Path

HEADINGS = {
    b"Updating spent outputs": "blocksci-spent",
    b"Updating hash index": "blocksci-hash",
    b"Updating address index": "blocksci-address",
}
PERCENT = re.compile(rb"(\d{1,3}(?:\.\d+)?)%[ \t]*(.*)")
BLOCK = re.compile(rb"\bBlock (\d+)/\d+")


class ParserProgress:
    """One log cursor shared by memory sampling and synchronization progress."""

    phases = frozenset(("blocksci-parse", "blocksci-blocks", *HEADINGS.values()))

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.identity: tuple[int, int] | None = None
        self.offset = 0
        self.partial = b""
        self.state: dict = {"phase": "blocksci-parse", "percent": None, "detail": None}

    def _line(self, line: bytes) -> None:
        heading = HEADINGS.get(line)
        if heading:
            # The first percentage may not arrive until the next sample.
            self.state.update(phase=heading, percent=None, detail=None)
            return
        match = PERCENT.fullmatch(line)
        if not match:
            return
        detail = match[2].strip()
        block = BLOCK.search(detail)
        if block:
            # Updating spent outputs also occurs between batches of blocks.
            self.state.update(phase="blocksci-blocks", height=int(block[1]))
        self.state.update(percent=float(match[1]), detail=detail.decode("utf-8", errors="replace"))

    def read(self, path: Path) -> dict:
        with self.lock:
            try:
                with path.open("rb") as log:
                    stat = os.fstat(log.fileno())
                    identity = (stat.st_dev, stat.st_ino)
                    if identity != self.identity or stat.st_size < self.offset:
                        self.identity = identity
                        self.offset = 0
                        self.partial = b""
                        self.state = {"phase": "blocksci-parse", "percent": None, "detail": None}
                    log.seek(self.offset)
                    while chunk := log.read(65536):
                        lines = (self.partial + chunk).replace(b"\r", b"\n").split(b"\n")
                        self.partial = lines.pop()[-1024:]
                        for line in lines:
                            self._line(line.strip())
                        self.offset = log.tell()
                    # A flushed progress bar has no trailing newline until the next update.
                    self._line(self.partial.strip())
            except OSError:
                pass  # Diagnostics must not interrupt a parse.
            return self.state.copy()
