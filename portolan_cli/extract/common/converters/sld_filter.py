"""OGC filter to MapLibre expression converter for SLD rules."""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from xml.etree.ElementTree import Element  # type annotation only

    from portolan_cli.extract.common.converters.base import Expression

_MAX_SAFE_INTEGER = 2**53 - 1
# JavaScript writes any other number with an exponent.
_PLAIN_NUMBERS = (1e-6, 1e21)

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


def _number_text(number: float) -> str:
    """Write a number as MapLibre does when it turns the number into text."""
    text = repr(number + 0.0)
    low, high = _PLAIN_NUMBERS
    if number and not low <= abs(number) < high:
        mantissa, _, exponent = text.partition("e")
        return f"{mantissa.removesuffix('.0')}e{int(exponent):+d}"
    return format(Decimal(text), "f").removesuffix(".0")


def is_number(source: Expression) -> list[Expression]:
    """Return the tests that an order comparison needs before it reads its input.

    A null is in no range, and text such as ``n/a`` stops ``to-number`` with an error.
    """
    if source[0] == "get":
        return [["!=", source, None]]
    value = source[1]
    # The second argument is the result for text that is no number. An empty text gives 0.
    readable: Expression = ["==", ["to-number", value, 0], ["to-number", value, 1]]
    return [["!=", ["to-string", value], ""], readable]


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

    def _equality(self, column: str, literal: str) -> tuple[Expression, list[Any]]:
        """Return the input and the labels that compare a column with a literal."""
        source: Expression = ["get", column]
        kind = self.columns.get(column)
        # The text of a null is empty, so an empty literal is compared with the value itself.
        if kind is str or not literal:
            return source, [literal]
        number = parse_number(literal)
        if kind is bool:
            literal = literal.lower()
        elif kind in (int, float) and number is not None:
            if kind is int and isinstance(json_number(number), int):
                return source, [int(number)]
            # A match label is an integer or a string, so a decimal is compared as text.
            literal = _number_text(number)
        labels = [literal]
        if kind is None and number is not None:
            # The column can hold the text of the SLD or the number.
            labels = list(dict.fromkeys([literal, _number_text(number)]))
        return ["to-string", source], labels

    def _order(self, column: str) -> Expression:
        """Return the numeric input that an order comparison reads."""
        source: Expression = ["get", column]
        return source if self.columns.get(column) in (int, float) else ["to-number", source]

    def _compare(self, column: str, operator: str, literal: str) -> Expression:
        kind = self.columns.get(column)
        if kind is datetime or (kind is date and "T" in literal):
            self.warn(f"the filter compares the time in column '{column}' as text, and can miss")
        number = parse_number(literal)
        if operator in ("==", "!="):
            if kind in (int, float) and number is not None:
                return [operator, ["get", column], json_number(number)]
            source, labels = self._equality(column, literal)
            compared: Expression = [operator, source, labels[0]]
            if len(labels) > 1:
                compared = ["in", source, ["literal", labels]]
                if operator == "!=":
                    compared = ["!", compared]
            # ``<> ''`` asks for a value, and a null has none.
            has_value = operator == "!=" and not literal
            return ["all", ["!=", source, None], compared] if has_value else compared
        if number is None:
            text: Expression = ["to-string", ["get", column]]
            return ["all", ["!=", ["get", column], None], [operator, text, literal]]
        source = self._order(column)
        return ["all", *is_number(source), [operator, source, json_number(number)]]

    def _classify(self, column: str, operator: str, literal: str) -> ValueTest | RangeTest | None:
        if operator == "==":
            return ValueTest(*self._equality(column, literal))
        number = parse_number(literal)
        if number is None or operator == "!=":
            return None
        test = RangeTest(self._order(column), integer=self.columns.get(column) is int)
        cut = (number, operator in (">", "<="))
        return replace(test, lower=cut) if operator in (">", ">=") else replace(test, upper=cut)
