"""Spread periodic requests from independently launched PBS jobs."""

import random


def poll_spread(interval: int) -> int:
    """Maximum deviation from the interval, also used to budget PBS walltime."""
    return min(30, interval // 10)


def poll_delay(interval: int) -> int:
    """Vary each wait by up to ten percent, capped at thirty seconds."""
    spread = poll_spread(interval)
    return interval + random.randint(-spread, spread)
