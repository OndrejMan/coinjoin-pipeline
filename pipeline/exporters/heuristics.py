"""Annotate output values with the denomination set exported by BlockSci."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence

from exporters.common import JsonObject
from exporters.report_types import IORecord


def add_output_denominations(
    outputs: Sequence[IORecord | JsonObject], denominations: frozenset[int] | None
) -> None:
    """Annotate one transaction's outputs without changing the analyzer's original flag."""
    counts = Counter(value for item in outputs if isinstance(value := item.get("value"), int))
    for item in outputs:
        value = item.get("value")
        frequency = counts[value] if isinstance(value, int) else None
        item["output_value_frequency"] = frequency
        item["is_repeated_output_value"] = frequency > 1 if frequency is not None else None
        item["is_wasabi2_denomination"] = (
            value in denominations if denominations is not None and isinstance(value, int) else None
        )
