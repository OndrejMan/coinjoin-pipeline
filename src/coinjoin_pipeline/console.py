"""Exit codes and error output shared by the host commands."""

from __future__ import annotations

import sys
from typing import NoReturn

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_ABORTED = 3
EXIT_FAILURE = 5
EXIT_RETRYABLE = 75
EXIT_INTERRUPTED = 130

# Execution reports a failed run ("[ERROR] ...") with EXIT_FAILURE
# (exit_with_error). The job that drives an S3 full-run
# (--drive) exits with EXIT_RETRYABLE when S3, Kubernetes or PBS failed it
# rather than the run itself, and its script then drives the run again.
EXIT_CODES = (
    (EXIT_OK, "success"),
    (EXIT_USAGE, "invalid configuration or arguments, or a failed preflight check"),
    (EXIT_ABORTED, "clean-s3 was not confirmed"),
    (EXIT_FAILURE, "a failed run reported as [ERROR], a runtime error, or a failed S3 transfer, stop or log source"),
    (EXIT_RETRYABLE, "--drive only: S3, Kubernetes or PBS failed the run, which can be driven again"),
    (EXIT_INTERRUPTED, "interrupted"),
)


def fail(*messages: str, code: int = EXIT_USAGE) -> int:
    """Print each message as one ``ERROR:`` line on stderr and return the exit code."""
    for message in messages:
        print(f"ERROR: {message}", file=sys.stderr)
    return code


def exit_with_error(error: Exception, code: int = EXIT_FAILURE) -> NoReturn:
    """End a failed run with ``[ERROR] ...``; options were already validated, so this is not a usage error."""
    print(f"[ERROR] {error}", file=sys.stderr)
    raise SystemExit(code)
