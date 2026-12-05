"""Exit codes and error output shared by the host commands."""

from __future__ import annotations

import sys

EXIT_OK = 0
EXIT_USAGE = 2
EXIT_ABORTED = 3
EXIT_REPORT_INVALID = 4
EXIT_FAILURE = 5
EXIT_RETRYABLE = 75
EXIT_INTERRUPTED = 130

# Execution reports a failed run ("[ERROR] ...") with EXIT_FAILURE
# (execution/pipeline_logging.exit_with_error), and a failed local container
# may pass its own exit code through. The job that drives an S3 full-run
# (--drive) exits with EXIT_RETRYABLE when S3, Kubernetes or PBS failed it
# rather than the run itself, and its script then drives the run again.
EXIT_CODES = (
    (EXIT_OK, "success"),
    (EXIT_USAGE, "invalid configuration or arguments, or a failed preflight check"),
    (EXIT_ABORTED, "clean-s3 was not confirmed, or runs validate found a missing run or stage"),
    (EXIT_REPORT_INVALID, "runs validate found a report that is not complete"),
    (EXIT_FAILURE, "a failed run reported as [ERROR], a runtime error, or a failed pull, S3 transfer or log source"),
    (EXIT_RETRYABLE, "--drive only: S3, Kubernetes or PBS failed the run, which can be driven again"),
    (EXIT_INTERRUPTED, "interrupted"),
)


def fail(*messages: str, code: int = EXIT_USAGE) -> int:
    """Print each message as one ``ERROR:`` line on stderr and return the exit code."""
    for message in messages:
        print(f"ERROR: {message}", file=sys.stderr)
    return code
