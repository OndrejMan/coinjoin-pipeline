"""How a failed command reports its error and exit code."""

from __future__ import annotations

import sys
from typing import NoReturn

from coinjoin_pipeline.console import EXIT_FAILURE


def exit_with_error(error: Exception, code: int = EXIT_FAILURE) -> NoReturn:
    """Report a failed run; options were already validated, so this is not a usage error."""
    print(f"[ERROR] {error}", file=sys.stderr)
    raise SystemExit(code)
