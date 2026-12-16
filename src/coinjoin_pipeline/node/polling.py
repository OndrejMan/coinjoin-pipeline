"""Spread periodic requests from independently launched PBS jobs."""

import random


def poll_delay(interval: int) -> int:
    """Vary each wait by up to ten percent, capped at thirty seconds."""
    spread = min(30, interval // 10)
    return interval + random.randint(-spread, spread)
