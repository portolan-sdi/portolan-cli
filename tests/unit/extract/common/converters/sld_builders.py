"""Small SLD documents, and a reader of the MapLibre expressions made from them."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    from collections.abc import Callable

_HEAD = (
    '<StyledLayerDescriptor version="1.0.0" xmlns="http://www.opengis.net/sld" '
    'xmlns:ogc="http://www.opengis.net/ogc"><NamedLayer><Name>ws:x</Name><UserStyle>'
)
_TAIL = "</UserStyle></NamedLayer></StyledLayerDescriptor>"


class ExpressionError(Exception):
    """A MapLibre expression that has no value for a feature."""


def document(*styles: str) -> str:
    """Return an SLD with one FeatureTypeStyle for each argument."""
    return (
        _HEAD + "".join(f"<FeatureTypeStyle>{style}</FeatureTypeStyle>" for style in styles) + _TAIL
    )


def rule(
    body: str, test: str = "", *, scales: tuple[float | None, float | None] = (None, None)
) -> str:
    """Return a rule. ``test`` is a filter body, or ``else``."""
    lowest, highest = scales
    parts = ["<Rule>"]
    if test == "else":
        parts.append("<ElseFilter/>")
    elif test:
        parts.append(f"<ogc:Filter>{test}</ogc:Filter>")
    if lowest is not None:
        parts.append(f"<MinScaleDenominator>{lowest}</MinScaleDenominator>")
    if highest is not None:
        parts.append(f"<MaxScaleDenominator>{highest}</MaxScaleDenominator>")
    return "".join([*parts, body, "</Rule>"])


def compare(name: str, column: str, value: object) -> str:
    """Return one binary comparison, such as ``EqualTo``."""
    return (
        f"<ogc:PropertyIs{name}><ogc:PropertyName>{column}</ogc:PropertyName>"
        f"<ogc:Literal>{value}</ogc:Literal></ogc:PropertyIs{name}>"
    )


def equal(column: str, value: object) -> str:
    return compare("EqualTo", column, value)


def between(column: str, low: object, high: object) -> str:
    return (
        f"<ogc:PropertyIsBetween><ogc:PropertyName>{column}</ogc:PropertyName>"
        f"<ogc:LowerBoundary><ogc:Literal>{low}</ogc:Literal></ogc:LowerBoundary>"
        f"<ogc:UpperBoundary><ogc:Literal>{high}</ogc:Literal></ogc:UpperBoundary>"
        "</ogc:PropertyIsBetween>"
    )


def both(*tests: str) -> str:
    return f"<ogc:And>{''.join(tests)}</ogc:And>"


def css(**parameters: object) -> str:
    """Return CssParameter elements. An underscore in a name stands for a dash."""
    return "".join(
        f'<CssParameter name="{name.replace("_", "-")}">{value}</CssParameter>'
        for name, value in parameters.items()
    )


def line(color: str, width: object = 1, **stroke: object) -> str:
    parameters = css(stroke=color, stroke_width=width, **stroke)
    return f"<LineSymbolizer><Stroke>{parameters}</Stroke></LineSymbolizer>"


def polygon(fill: str | None, stroke: str = "", **parameters: object) -> str:
    """Return a PolygonSymbolizer. ``stroke`` holds the CssParameters of its Stroke."""
    fill_part = f"<Fill>{css(fill=fill, **parameters)}</Fill>" if fill else ""
    stroke_part = f"<Stroke>{stroke}</Stroke>" if stroke else ""
    return f"<PolygonSymbolizer>{fill_part}{stroke_part}</PolygonSymbolizer>"


def point(mark: str, graphic: str = "") -> str:
    return f"<PointSymbolizer><Graphic><Mark>{mark}</Mark>{graphic}</Graphic></PointSymbolizer>"


def text(label: str, extra: str = "") -> str:
    return f"<TextSymbolizer><Label>{label}</Label>{extra}</TextSymbolizer>"


def _step(arguments: list[Any], feature: dict[str, Any]) -> Any:
    value, output = evaluate(arguments[0], feature), evaluate(arguments[1], feature)
    for stop, result in zip(arguments[2::2], arguments[3::2], strict=True):
        if value >= stop:
            output = evaluate(result, feature)
    return output


def _match(arguments: list[Any], feature: dict[str, Any]) -> Any:
    value = evaluate(arguments[0], feature)
    for label, result in zip(arguments[1:-1:2], arguments[2:-1:2], strict=True):
        if type(value) is not bool and value == label:
            return evaluate(result, feature)
    return evaluate(arguments[-1], feature)


def _to_string(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, float):
        # JavaScript writes an exponent only below 1e-6 and from 1e21.
        size = abs(value)
        digits = np.format_float_positional(value, trim="-")
        exponent = np.format_float_scientific(value, trim="-", exp_digits=1)
        return digits if size == 0 or 1e-6 <= size < 1e21 else exponent
    return str(value)


def _to_number(*values: Any) -> float:
    """Return the first value that is a number, or fail as MapLibre does."""
    for value in values:
        try:
            return float(value or 0)
        except ValueError:
            continue
    raise ExpressionError(f"{values[0]!r} is not a number")


_FUNCTIONS: dict[str, Callable[..., Any]] = {
    "!": lambda value: not value,
    "==": lambda left, right: left == right,
    "!=": lambda left, right: left != right,
    "<": lambda left, right: left < right,
    "<=": lambda left, right: left <= right,
    ">": lambda left, right: left > right,
    ">=": lambda left, right: left >= right,
    "in": lambda value, values: value in values,
    "to-string": _to_string,
    "to-number": _to_number,
}
# These stop at the first result that decides them, so they evaluate their own arguments.
_LAZY: dict[str, Callable[[list[Any], dict[str, Any]], Any]] = {
    "literal": lambda arguments, _: arguments[0],
    "get": lambda arguments, feature: feature.get(arguments[0]),
    "all": lambda arguments, feature: all(evaluate(test, feature) for test in arguments),
    "any": lambda arguments, feature: any(evaluate(test, feature) for test in arguments),
    "step": _step,
    "match": _match,
}


def evaluate(expression: Any, feature: dict[str, Any]) -> Any:
    """Return the value of a MapLibre expression for one feature."""
    # A list of numbers, such as the dashes of a line, is a value.
    if not isinstance(expression, list) or not isinstance(expression[0], str):
        return expression
    operator, *arguments = expression
    if operator in _LAZY:
        return _LAZY[operator](arguments, feature)
    return _FUNCTIONS[operator](*(evaluate(argument, feature) for argument in arguments))


def _passes(test: Any, feature: dict[str, Any]) -> bool:
    """Return a filter result. MapLibre drops a feature when its filter fails."""
    try:
        return bool(evaluate(test, feature))
    except ExpressionError:
        return False


def drawn(style: dict[str, Any], feature: dict[str, Any], zoom: float = 10) -> list[dict[str, Any]]:
    """Return the paint of each layer that draws the feature, from the lowest layer up."""
    return [
        {name: evaluate(value, feature) for name, value in layer["paint"].items()}
        for layer in style["layers"]
        if layer.get("minzoom", 0) <= zoom < layer.get("maxzoom", 24)
        and _passes(layer.get("filter", True), feature)
    ]
