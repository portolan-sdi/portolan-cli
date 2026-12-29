"""Tests for the one collision rule of extracted collection paths."""

from __future__ import annotations

from hashlib import sha256
from typing import TYPE_CHECKING

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.extract.common.source import assign_paths, slugify

if TYPE_CHECKING:
    from random import Random

pytestmark = pytest.mark.unit


def test_only_the_colliding_names_get_a_suffix() -> None:
    names = ["layer:a", "layer_a", "layer_b"]

    paths = assign_paths([(slugify(name), f"{name}:{i}") for i, name in enumerate(names)])

    # The digest is part of the layout of existing extractions, so a resumed run finds them.
    assert paths == [
        "layer_a_" + sha256(b"layer:a:0").hexdigest()[:6],
        "layer_a_" + sha256(b"layer_a:1").hexdigest()[:6],
        "layer_b",
    ]


_SUFFIXED = "a_" + sha256(b"A").hexdigest()[:6]


@given(st.lists(st.tuples(st.sampled_from(["a", "b", "a_1", _SUFFIXED]), st.text(max_size=3))))
@example([("a", "same"), ("a", "same")])
@example([("a", "A"), ("a", "B"), (_SUFFIXED, "C")])
def test_paths_are_unique_and_a_unique_path_does_not_change(items: list[tuple[str, str]]) -> None:
    paths = assign_paths(items)

    assert len(set(paths)) == len(items)
    originals = [path for path, _ in items]
    for (original, _), path in zip(items, paths, strict=True):
        if originals.count(original) == 1:
            assert path == original


@given(st.lists(st.text(max_size=12), unique=True, max_size=8), st.randoms())
def test_the_order_of_the_listing_does_not_change_a_path(names: list[str], random: Random) -> None:
    items = [(slugify(name), name) for name in names]
    shuffled = items.copy()
    random.shuffle(shuffled)

    assert dict(zip(items, assign_paths(items), strict=True)) == dict(
        zip(shuffled, assign_paths(shuffled), strict=True)
    )
