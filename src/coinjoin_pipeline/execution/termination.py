"""Exit 130 on SIGINT and SIGTERM, unwinding through RunContext.activate.

SIGTERM never unwinds through ``atexit``, so both signals route here. A PBS job that
``qdel`` cancels gets SIGTERM; the conductor then records exit 130 as its launch's outcome.
"""

from __future__ import annotations

import signal
import sys

from coinjoin_pipeline.console import EXIT_INTERRUPTED


def handle_termination(signum: int, _frame: object) -> None:
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    print(f"Interrupted (signal {signum})", file=sys.stderr)
    sys.exit(EXIT_INTERRUPTED)


def install_termination_handlers() -> None:
    signal.signal(signal.SIGINT, handle_termination)
    signal.signal(signal.SIGTERM, handle_termination)
