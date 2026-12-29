"""Measure how the time of a text function grows with the length of its input."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

#: Thirty times the length takes 30 times as long in linear time and 900 times in quadratic time.
LINEAR = 200


def growth(function: Callable[[str], object], text: str) -> float:
    """Return the CPU time for 30 times ``text`` over the CPU time for ``text``."""
    return _seconds(function, text * 30) / _seconds(function, text)


def _seconds(function: Callable[[str], object], text: str) -> float:
    """Return the CPU time of one call. The clock moves in steps of 16 ms on Windows."""
    calls = 0
    start = time.process_time()
    while (total := time.process_time() - start) < 0.2:
        function(text)
        calls += 1
    return total / calls
