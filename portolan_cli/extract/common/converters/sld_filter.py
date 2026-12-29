"""OGC filter to MapLibre expression converter for SLD rules."""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from xml.etree.ElementTree import Element  # type annotation only

    from portolan_cli.extract.common.converters.base import Expression

_MAX_SAFE_INTEGER = 2**53 - 1

_COMPARISONS = {
    "PropertyIsEqualTo": "==",
    "PropertyIsNotEqualTo": "!=",
    "PropertyIsLessThan": "<",
    "PropertyIsLessThanOrEqualTo": "<=",
    "PropertyIsGreaterThan": ">",
    "PropertyIsGreaterThanOrEqualTo": ">=",
}
_FLIPPED = {"<": ">", "<=": ">=", ">": "<", ">=": "<="}

# A cut splits the number line just before its value, or just after it when the flag is True.
Cut = tuple[float, bool]


class UnsupportedError(Exception):
    """An SLD expression that has no MapLibre expression."""


@dataclass(frozen=True)
class ValueTest:
    """A filter that lists the values of one column."""

    input: Expression
    labels: list[Any]


@dataclass(frozen=True)
class RangeTest:
    """A filter that keeps one numeric range of one column."""

    input: Expression
    lower: Cut = (-math.inf, False)
    upper: Cut = (math.inf, True)
    integer: bool = False

    def first_after(self, cut: Cut) -> float:
        """Return the lowest value of the column above a cut."""
        value, after = cut
        if self.integer and math.isfinite(value):
            return float(math.floor(value) + 1 if after else math.ceil(value))
        return math.nextafter(value, math.inf) if after else value


def parse_number(text: str | None) -> float | None:
    """Return a finite number, or None."""
    if text is None or "_" in text:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def json_number(number: float) -> int | float:
    """Write an integral number as an integer."""
    return int(number) if number.is_integer() and abs(number) <= _MAX_SAFE_INTEGER else number


@dataclass(frozen=True)
class FilterReader:
    """Turns OGC filters into expressions, typed by the columns of the data."""

    columns: Mapping[str, type]
    warn: Callable[[str], None]

    def expression(self, element: Element) -> Expression:
        """Return the MapLibre expression that is true for the same features."""
        children = list(element)
        if element.tag == "Or" and children:
            return ["any", *(self.expression(child) for child in children)]
        if element.tag == "Not" and len(children) == 1:
            return ["!", self.expression(children[0])]
        if element.tag == "PropertyIsNull":
            return ["==", ["get", self._column(element)], None]
        if element.tag == "And" and children:
            tests = [self.expression(child) for child in children]
        else:
            tests = [self._compare(*test) for test in self._comparisons(element)]
        if len(tests) == 1:
            return tests[0]
        merged: list[Any] = []
        for test in tests:
            for part in test[1:] if test[0] == "all" else [test]:
                if part not in merged:
                    merged.append(part)
        return ["all", *merged]

    def selects(self, element: Element) -> ValueTest | RangeTest | None:
        """Return the values or the range of the one column that the filter tests, or None."""
        if element.tag in ("Not", "PropertyIsNull"):
            return None
        if element.tag in ("And", "Or"):
            tests = [self.selects(child) for child in element]
        else:
            tests = [self._classify(*test) for test in self._comparisons(element)]
        first = tests[0]
        if first is None or any(test is None or test.input != first.input for test in tests):
            return None
        values = [test for test in tests if isinstance(test, ValueTest)]
        ranges = [test for test in tests if isinstance(test, RangeTest)]
        if len(values) == len(tests) and (element.tag == "Or" or len(tests) == 1):
            labels = dict.fromkeys(label for test in values for label in test.labels)
            return replace(values[0], labels=list(labels))
        if len(ranges) == len(tests) and element.tag != "Or":
            lower, upper = max(r.lower for r in ranges), min(r.upper for r in ranges)
            return replace(ranges[0], lower=lower, upper=upper)
        return None

    def _column(self, element: Element) -> str:
        """Return the column that a PropertyName names."""
        column = (element.findtext("PropertyName") or "").strip()
        if not column:
            raise UnsupportedError(f"{element.tag} without a PropertyName")
        if self.columns and column not in self.columns:
            self.warn(f"the filter tests column '{column}', which the data does not have")
        return column

    def _comparisons(self, element: Element) -> list[tuple[str, str, str]]:
        """Return the column, the operator, and the literal of each comparison in one test."""
        if element.tag == "PropertyIsBetween":
            bounds = [element.findtext(f"{side}Boundary/Literal") for side in ("Lower", "Upper")]
            lower, upper = bounds
            if lower is None or upper is None:
                raise UnsupportedError("PropertyIsBetween without two literal bounds")
            column = self._column(element)
            return [(column, ">=", lower), (column, "<=", upper)]
        if element.tag not in _COMPARISONS:
            raise UnsupportedError(element.tag)
        operator = _COMPARISONS[element.tag]
        operands = [child.tag for child in element]
        if sorted(operands) != ["Literal", "PropertyName"]:
            raise UnsupportedError(f"{element.tag} on {' and '.join(operands) or 'nothing'}")
        if element.get("matchCase", "true").lower() == "false":
            self.warn(f"{element.tag} ignores case in the SLD, and matches case here")
        if operands[0] == "Literal":
            operator = _FLIPPED.get(operator, operator)
        return [(self._column(element), operator, element.findtext("Literal") or "")]

    def _equality(self, column: str, literal: str) -> tuple[Expression, Any]:
        """Return the input and the label that compare a column with a literal."""
        source: Expression = ["get", column]
        kind = self.columns.get(column)
        # The text of a null is empty, so an empty literal is compared with the value itself.
        if kind is str or not literal:
            return source, literal
        number = parse_number(literal)
        if kind is bool:
            literal = literal.lower()
        elif kind in (int, float) and number is not None:
            integral = number.is_integer()
            if kind is int and integral and abs(number) <= _MAX_SAFE_INTEGER:
                return source, int(number)
            # A match label is an integer or a string, so a decimal is compared as text.
            literal = str(int(number)) if integral else repr(number)
        return ["to-string", source], literal

    def _order(self, column: str) -> Expression:
        """Return the numeric input that an order comparison reads."""
        source: Expression = ["get", column]
        return source if self.columns.get(column) in (int, float) else ["to-number", source]

    def _compare(self, column: str, operator: str, literal: str) -> Expression:
        if operator in ("==", "!="):
            source, label = self._equality(column, literal)
            compared: Expression = [operator, source, label]
            # ``<> ''`` asks for a value, and a null has none.
            has_value = operator == "!=" and not literal
            return ["all", ["!=", source, None], compared] if has_value else compared
        number = parse_number(literal)
        test: Expression = (
            [operator, ["to-string", ["get", column]], literal]
            if number is None
            else [operator, self._order(column), json_number(number)]
        )
        # A null is in no range. MapLibre reads it as 0, or stops with an error.
        return ["all", ["!=", ["get", column], None], test]

    def _classify(self, column: str, operator: str, literal: str) -> ValueTest | RangeTest | None:
        if operator == "==":
            source, label = self._equality(column, literal)
            return ValueTest(source, [label])
        number = parse_number(literal)
        if number is None or operator == "!=":
            return None
        test = RangeTest(self._order(column), integer=self.columns.get(column) is int)
        cut = (number, operator in (">", "<="))
        return replace(test, lower=cut) if operator in (">", ">=") else replace(test, upper=cut)
