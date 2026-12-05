"""Exit 130 on SIGINT and SIGTERM, after releasing the command's locks.

SIGTERM never unwinds through ``atexit``, so both signals route here. A PBS job that
``qdel`` cancels gets SIGTERM; the conductor then records exit 130 as its launch's outcome.
"""

from __future__ import annotations

import signal
import sys

from coinjoin_pipeline.console import EXIT_INTERRUPTED
from coinjoin_pipeline.execution.locks import close_locks


def handle_termination(signum: int, _frame: object) -> None:
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    print(f"Interrupted (signal {signum})", file=sys.stderr)
    close_locks()
    sys.exit(EXIT_INTERRUPTED)


def install_termination_handlers() -> None:
    signal.signal(signal.SIGINT, handle_termination)
    signal.signal(signal.SIGTERM, handle_termination)
