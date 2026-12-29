"""Measure how the time of a text function grows with the length of its input."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


def growth(function: Callable[[str], object], text: str) -> float:
    """Return the time per character for 16 times ``text`` over that for ``text``.

    It is about 1 for linear time and 16 for quadratic time, so 4 separates them.
    """

    def seconds(value: str) -> float:
        times = []
        for _ in range(3):
            start = time.perf_counter()
            function(value)
            times.append(time.perf_counter() - start)
        return min(times)

    # A millisecond of slack keeps a very fast function away from the clock's noise.
    return seconds(text * 16) / 16 / (seconds(text) + 0.001)
