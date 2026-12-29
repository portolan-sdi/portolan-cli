"""Property tests: the converted style draws what the SLD draws, in the same order."""

from __future__ import annotations

from dataclasses import dataclass
from itertools import pairwise
from typing import Any

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.extract.common.converters.sld import SLDConverterError, convert_sld

from .sld_builders import between, both, compare, document, drawn, equal, line, rule

pytestmark = pytest.mark.unit

_ORDER = {
    "LessThan": lambda value, bound: value < bound,
    "LessThanOrEqualTo": lambda value, bound: value <= bound,
    "GreaterThan": lambda value, bound: value > bound,
    "GreaterThanOrEqualTo": lambda value, bound: value >= bound,
}
_SCALE_AT_ZOOM_12 = 68247.35


@dataclass(frozen=True)
class Case:
    """One SLD rule in Python: the comparisons, the scale range, and the symbolizer count."""

    tests: tuple[tuple[str, float], ...]
    otherwise: bool = False
    lines: int = 1
    scales: tuple[float | None, float | None] = (None, None)

    def selects(self, value: float | None) -> bool:
        return all(
            value is not None
            and (value == bound if name == "EqualTo" else _ORDER[name](value, bound))
            for name, bound in self.tests
        )

    def shows(self, zoom: float) -> bool:
        lowest, highest = self.scales
        return (lowest is None or zoom < 12) and (highest is None or zoom >= 12)

    def xml(self, color: str) -> str:
        body = "".join(line(color, width + 1) for width in range(self.lines))
        parts = [compare(name, "v", f"{bound:g}") for name, bound in self.tests]
        test = "else" if self.otherwise else both(*parts) if len(parts) > 1 else "".join(parts)
        return rule(body, test, scales=self.scales)


_BOUNDS = st.integers(-3, 3) | st.integers(-6, 6).map(lambda half: half / 2)
_RANGES = st.tuples(
    st.sampled_from(["GreaterThan", "GreaterThanOrEqualTo"]),
    _BOUNDS,
    st.sampled_from(["LessThan", "LessThanOrEqualTo"]),
    _BOUNDS,
).map(lambda parts: ((parts[0], parts[1]), (parts[2], parts[3])))
_TESTS = (
    st.just(())
    | _BOUNDS.map(lambda bound: (("EqualTo", bound),))
    | st.tuples(st.sampled_from(sorted(_ORDER)), _BOUNDS).map(lambda test: (test,))
    | _RANGES
)
_SCALES = st.sampled_from([(None, None), (_SCALE_AT_ZOOM_12, None), (None, _SCALE_AT_ZOOM_12)])
_CASES = st.lists(
    st.builds(Case, _TESTS, lines=st.integers(1, 2), scales=_SCALES)
    | st.builds(Case, st.just(()), st.just(True), lines=st.integers(1, 2), scales=_SCALES),
    min_size=1,
    max_size=6,
)


def _expected(cases: list[Case], value: float | None, zoom: float) -> list[int]:
    """Return the index of each rule that draws the feature, in drawing order."""
    shown = [(index, case) for index, case in enumerate(cases) if case.shows(zoom)]
    plain = [index for index, case in shown if not case.otherwise and case.selects(value)]
    return plain or [index for index, case in shown if case.otherwise]


@given(
    cases=_CASES,
    value=st.none() | _BOUNDS,
    zoom=st.sampled_from([5, 15]),
    columns=st.sampled_from([{"v": float}, {}]),
)
@example(  # A class that ends where the next one starts, drawn in the reverse order.
    cases=[
        Case((("GreaterThanOrEqualTo", 1), ("LessThanOrEqualTo", 2))),
        Case((("GreaterThanOrEqualTo", 0), ("LessThanOrEqualTo", 1))),
    ],
    value=1,
    zoom=5,
    columns={"v": float},
)
@example(  # A second else rule draws over the first one, at the zooms that both show.
    cases=[
        Case((), otherwise=True, scales=(_SCALE_AT_ZOOM_12, None)),
        Case((("EqualTo", 0),)),
        Case((), otherwise=True),
    ],
    value=None,
    zoom=5,
    columns={"v": float},
)
def test_a_feature_gets_the_symbolizers_of_its_rules(
    cases: list[Case], value: float | None, zoom: float, columns: dict[str, type]
) -> None:
    colors = [f"#0000{index:02x}" for index in range(len(cases))]
    sld = document("".join(case.xml(color) for case, color in zip(cases, colors, strict=True)))
    try:
        style: dict[str, Any] = convert_sld(sld, "x", columns=columns)
    except SLDConverterError:
        style = {"layers": []}

    expected = [
        {"line-color": colors[index], "line-width": width + 1}
        for index in _expected(cases, value, zoom)
        for width in range(cases[index].lines)
    ]
    got = drawn(style, {"v": value}, zoom)
    bounds = {bound for case in cases for _, bound in case.tests}
    if value in bounds:
        # Two classes can share a bound. The later one covers the earlier one, which is left out.
        assert got[-1:] == expected[-1:]
        assert [paint for paint in expected if paint in got] == got
    else:
        assert got == expected


@given(
    breaks=st.lists(st.integers(-1000, 1000), min_size=3, max_size=9, unique=True).map(sorted),
    kind=st.sampled_from([int, float]),
)
def test_adjacent_classes_always_make_one_step(breaks: list[int], kind: type) -> None:
    classes = [
        rule(line(f"#0000{index:02x}"), between("v", low, high))
        for index, (low, high) in enumerate(pairwise(breaks))
    ]
    style = convert_sld(document("".join(classes)), "x", columns={"v": kind})

    (layer,) = style["layers"]
    stops = layer["paint"]["line-color"][3::2]
    assert stops == breaks[1:-1]


@given(
    values=st.lists(
        st.text("abc 019.-ñ", min_size=1, max_size=6), min_size=2, max_size=6, unique=True
    ),
    kind=st.sampled_from([str, int, float, None]),
)
def test_match_labels_are_unique_and_of_one_type(values: list[str], kind: type | None) -> None:
    rules = [
        rule(line(f"#0000{index:02x}"), equal("v", value)) for index, value in enumerate(values)
    ]
    style = convert_sld(document("".join(rules)), "x", columns={"v": kind} if kind else None)

    for layer in style["layers"]:
        color = layer["paint"]["line-color"]
        labels = color[2:-1:2] if isinstance(color, list) else []
        assert len({type(label) for label in labels} | {type(None)}) <= 2
        assert len(set(labels)) == len(labels)
