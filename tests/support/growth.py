"""Measure how the time of a text function grows with the length of its input."""

from __future__ import annotations

from functools import partial
from timeit import repeat
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

#: Ten times the length takes 10 times as long in linear time and 100 times in quadratic time.
LINEAR = 30


def growth(function: Callable[[str], object], text: str) -> float:
    """Return the time for ten times ``text`` over the time for ``text``.

    ``repeat`` turns off the garbage collection, whose time depends on the other tests.
    """
    short, long = (
        min(repeat(partial(function, value), number=1, repeat=5)) for value in (text, text * 10)
    )
    # A millisecond of slack keeps a very fast function away from the noise of the clock.
    return long / (short + 0.001)
