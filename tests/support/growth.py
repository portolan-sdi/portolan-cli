"""Measure how the time of a text function grows with the length of its input."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


def growth(function: Callable[[str], object], text: str) -> float:
    """Return the time for four times ``text`` over the time for ``text``: 4 when linear."""

    def seconds(value: str) -> float:
        times = []
        for _ in range(5):
            start = time.perf_counter()
            function(value)
            times.append(time.perf_counter() - start)
        return min(times)

    # A millisecond of slack keeps a very fast function away from the clock's noise.
    return seconds(text * 4) / (seconds(text) + 0.001)
