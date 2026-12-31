"""OGC SLD XML to MapLibre GL converter."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field, replace
from itertools import pairwise
from typing import TYPE_CHECKING, Any, Literal, overload

import defusedxml.ElementTree as ET

from portolan_cli.extract.common.converters.base import (
    LABEL_FONT,
    Expression,
    hex_to_rgba,
    make_mapbox_style,
    make_match_expression,
    make_step_expression,
)
from portolan_cli.extract.common.converters.sld_filter import (
    FilterReader,
    RangeTest,
    UnsupportedError,
    ValueTest,
    is_number,
    json_number,
    parse_number,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from collections.abc import Set as AbstractSet
    from xml.etree.ElementTree import Element  # type annotation only

    Warn = Callable[[str], None]

# The scale denominator of MapLibre zoom 0: one 512 px world tile at 0.28 mm per pixel.
_ZOOM_0_SCALE = 40075016.68557849 / 512 / 0.00028
_MAX_ZOOM = 24.0

# The SLD defaults for a paint that names no colour, and for a mark with no Size.
_DEFAULT_FILL = "#808080"
_DEFAULT_STROKE = "#000000"
_DEFAULT_MARK_SIZE = 6.0
_DEFAULT_FONT_SIZE = 12.0

_HEX_COLOR = re.compile(r"#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})")
_CONCAT_FUNCTIONS = frozenset({"strConcat", "Concatenate"})

_LAYOUT_PROPERTIES = frozenset(
    {
        "line-cap",
        "line-join",
        "symbol-placement",
        "text-anchor",
        "text-field",
        "text-font",
        "text-offset",
        "text-rotate",
        "text-size",
    }
)

# What MapLibre draws when a class leaves the property out.
_PAINT_DEFAULTS: dict[str, Any] = {
    "fill-opacity": 1,
    "line-opacity": 1,
    "circle-opacity": 1,
    "circle-stroke-color": "#000000",
    "circle-stroke-opacity": 1,
    "circle-stroke-width": 0,
    "text-halo-color": "rgba(0, 0, 0, 0)",
    "text-halo-width": 0,
    "text-opacity": 1,
}

_STROKE_PARAMETERS = frozenset(
    {
        "stroke",
        "stroke-width",
        "stroke-opacity",
        "stroke-linejoin",
        "stroke-linecap",
        "stroke-dasharray",
    }
)
_SHAPE_ELEMENTS = frozenset(
    {"Fill", "Stroke", "CssParameter", "SvgParameter", "Geometry", "Name", "Description"}
)
# The elements and CSS parameters that each symbolizer reads. The loss report lists any other.
_SUPPORTED: dict[str, frozenset[str]] = {
    "PolygonSymbolizer": _SHAPE_ELEMENTS | _STROKE_PARAMETERS | {"fill", "fill-opacity"},
    "LineSymbolizer": _SHAPE_ELEMENTS | _STROKE_PARAMETERS,
    "PointSymbolizer": _SHAPE_ELEMENTS
    | {"Graphic", "Mark", "WellKnownName", "Size", "Opacity", "Rotation"}
    | {"fill", "fill-opacity", "stroke", "stroke-width", "stroke-opacity", "stroke-linejoin"},
    "TextSymbolizer": _SHAPE_ELEMENTS
    | {"Label", "Font", "Halo", "Radius", "LabelPlacement", "PointPlacement", "LinePlacement"}
    | {"AnchorPoint", "AnchorPointX", "AnchorPointY", "Rotation"}
    | {"Displacement", "DisplacementX", "DisplacementY"}
    | {"fill", "fill-opacity", "font-family", "font-size", "font-style", "font-weight"},
}


class SLDConverterError(Exception):
    """Error during SLD conversion."""


@dataclass(frozen=True)
class _Part:
    """One MapLibre layer of one symbolizer. The ``fixed`` properties cannot vary by class."""

    type: str
    paint: dict[str, Any]
    fixed: dict[str, Any] = field(default_factory=dict)

    @property
    def kind(self) -> tuple[str, dict[str, Any]]:
        """What two parts have to share to be drawn by one layer."""
        return self.type, self.fixed

    def value(self, name: str) -> Any:
        """Return a property, or what MapLibre draws without it."""
        default = self.paint.get("fill-color") if name == "fill-outline-color" else None
        return self.paint.get(name, _PAINT_DEFAULTS.get(name, default))


@dataclass(frozen=True)
class _Rule:
    """One SLD rule: what it draws, for which features, and at which zooms."""

    parts: list[_Part]
    when: Expression | None
    selects: ValueTest | RangeTest | None
    zoom: tuple[float, float]


@dataclass
class _Group:
    """Rules that one set of data-driven layers can draw, because no feature matches two."""

    rules: list[_Rule]
    otherwise: _Rule | None = None

    @property
    def zoom(self) -> tuple[float, float]:
        return self.rules[0].zoom

    @property
    def longest(self) -> list[_Part]:
        """The parts of the rule that draws the most. Each other rule draws some of these layers."""
        members = [*self.rules, *([self.otherwise] if self.otherwise else [])]
        return max((rule.parts for rule in members), key=len)


# Reading values


def _constant(element: Element) -> str | None:
    """Return the text of a value, or None when the value depends on the feature."""
    pieces = [element.text or ""]
    for child in element:
        is_concat = child.tag == "Function" and child.get("name") in _CONCAT_FUNCTIONS
        value = _constant(child) if child.tag == "Literal" or is_concat else None
        if value is None:
            return None
        pieces += [value, child.tail or ""]
    return "".join(piece.strip() for piece in pieces)


def _read(element: Element | None, name: str, warn: Warn) -> str | None:
    """Return the constant text of an optional element. Report a value that is not constant."""
    if element is None:
        return None
    value = _constant(element)
    if value is None:
        warn(f"{name} is computed per feature; the default is used")
    return value or None


def _number(element: Element | None, name: str, default: float, warn: Warn) -> float:
    text = _read(element, name, warn)
    if text is None:
        return default
    number = parse_number(text)
    if number is None:
        warn(f"{name} '{text}' is not a number; the default is used")
        return default
    return number


def _css(element: Element | None, name: str) -> Element | None:
    """Return the CssParameter (SLD 1.0) or SvgParameter (SLD 1.1) with this name."""
    if element is None:
        return None
    parameters = element.findall("CssParameter") + element.findall("SvgParameter")
    return next((parameter for parameter in parameters if parameter.get("name") == name), None)


def _color(element: Element | None, name: str, default: str, warn: Warn) -> str:
    text = _read(_css(element, name), name, warn)
    if text is None:
        return default
    if not _HEX_COLOR.fullmatch(text):
        warn(f"{name} '{text}' is not a hex colour; the default is used")
        return default
    return text if len(text) == len("#rrggbb") else "#" + "".join(digit * 2 for digit in text[1:])


def _css_number(element: Element | None, name: str, default: float, warn: Warn) -> float:
    return max(0.0, _number(_css(element, name), name, default, warn))


def _opacity(element: Element | None, name: str, warn: Warn) -> float:
    return min(1.0, _css_number(element, name, 1.0, warn))


# Reading symbolizers


def _unsupported(element: Element) -> str:
    name = element.get("name")
    return f"{element.tag} '{name}' is not supported" if name else f"{element.tag} is not supported"


def _report_unsupported(element: Element, supported: frozenset[str], warn: Warn) -> None:
    """Report each element and CSS parameter below ``element`` that no layer carries."""
    for child in element:
        name = child.get("name") or ""
        if child.tag in ("CssParameter", "SvgParameter"):
            # A zero parameter, such as a dash offset of 0, changes nothing.
            if name not in supported and parse_number(child.text) != 0:
                warn(f"{name} is not supported")
        elif child.tag not in supported:
            warn(_unsupported(child))
        elif child.tag == "Geometry":
            if child.find(".//Function") is not None:
                warn("a geometry transformation is not supported")
        elif child.tag != "Label":
            _report_unsupported(child, supported, warn)


def _with_opacity(paint: dict[str, Any], name: str, opacity: float) -> dict[str, Any]:
    return paint if opacity == 1 else {**paint, name: json_number(opacity)}


def _stroke_line(stroke: Element, layer_type: str, warn: Warn) -> _Part:
    """Read a Stroke as a line layer."""
    width = _css_number(stroke, "stroke-width", 1.0, warn)
    paint: dict[str, Any] = {
        "line-color": _color(stroke, "stroke", _DEFAULT_STROKE, warn),
        "line-width": json_number(width),
    }
    fixed: dict[str, Any] = {}
    dashes = _read(_css(stroke, "stroke-dasharray"), "stroke-dasharray", warn)
    lengths = [parse_number(length) for length in re.split(r"[\s,]+", dashes or "") if length]
    if any(length is None or length < 0 for length in lengths):
        warn(f"stroke-dasharray '{dashes}' is not a list of lengths; the line is solid")
    elif any(lengths) and width:
        # MapLibre measures a dash in line widths, SLD in pixels.
        fixed["line-dasharray"] = [
            json_number(round(length / width, 4)) for length in lengths if length is not None
        ]
    cap = _read(_css(stroke, "stroke-linecap"), "stroke-linecap", warn)
    if cap in ("round", "square"):
        fixed["line-cap"] = cap
    join = _read(_css(stroke, "stroke-linejoin"), "stroke-linejoin", warn)
    if join in ("round", "bevel"):
        fixed["line-join"] = join
    return _Part(
        layer_type,
        _with_opacity(paint, "line-opacity", _opacity(stroke, "stroke-opacity", warn)),
        fixed,
    )


def _hatch_color(fill: Element, warn: Warn) -> str:
    """Return the colour of a GraphicFill mark, for a solid fill in its place."""
    for tag, name in (("Stroke", "stroke"), ("Fill", "fill")):
        paint = fill.find(f"GraphicFill/Graphic/Mark/{tag}")
        if _css(paint, name) is not None:
            return _color(paint, name, _DEFAULT_FILL, warn)
    return _DEFAULT_FILL


def _polygon_parts(symbolizer: Element, warn: Warn) -> list[_Part]:
    """Read a fill and its outline."""
    fill, stroke = symbolizer.find("Fill"), symbolizer.find("Stroke")
    outline = None if stroke is None else _stroke_line(stroke, "outline", warn)
    if outline is not None and not outline.paint["line-width"]:
        outline = None
    if fill is None:
        return [outline] if outline else []
    opacity = _opacity(fill, "fill-opacity", warn)
    paint = {"fill-color": _color(fill, "fill", _hatch_color(fill, warn), warn)}
    paint = _with_opacity(paint, "fill-opacity", opacity)
    if outline is None:
        return [_Part("fill", paint)]
    # A fill draws its own outline, one pixel wide and at the opacity of the fill.
    hairline = outline.paint["line-width"] == 1 and "line-dasharray" not in outline.fixed
    if hairline and outline.value("line-opacity") == opacity:
        return [_Part("fill", {**paint, "fill-outline-color": outline.paint["line-color"]})]
    return [_Part("fill", paint), outline]


def _line_parts(symbolizer: Element, warn: Warn) -> list[_Part]:
    stroke = symbolizer.find("Stroke")
    return [] if stroke is None else [_stroke_line(stroke, "line", warn)]


def _point_parts(symbolizer: Element, warn: Warn) -> list[_Part]:
    """Read a graphic as a circle. SLD ``Size`` is its diameter."""
    graphic = symbolizer.find("Graphic")
    mark = graphic.find("Mark") if graphic is not None else None
    if graphic is None or mark is None:
        warn("a graphic with no Mark is drawn as a circle")
    else:
        # SLD draws a square for a mark with no name.
        name = _read(mark.find("WellKnownName"), "WellKnownName", warn) or "square"
        if name.lower() != "circle":
            warn(f"mark '{name}' is drawn as a circle")
    fill = mark.find("Fill") if mark is not None else None
    stroke = mark.find("Stroke") if mark is not None else None
    size = _number(_find(graphic, "Size"), "Size", _DEFAULT_MARK_SIZE, warn)
    whole = min(1.0, max(0.0, _number(_find(graphic, "Opacity"), "Opacity", 1.0, warn)))
    # A mark with only a Stroke is hollow.
    filled = fill is not None or stroke is None
    paint: dict[str, Any] = {
        "circle-color": _color(fill, "fill", _DEFAULT_FILL, warn),
        "circle-radius": json_number(max(0.0, size) / 2),
    }
    opacity = whole * _opacity(fill, "fill-opacity", warn) if filled else 0.0
    paint = _with_opacity(paint, "circle-opacity", opacity)
    if stroke is not None:
        paint["circle-stroke-color"] = _color(stroke, "stroke", _DEFAULT_STROKE, warn)
        paint["circle-stroke-width"] = json_number(_css_number(stroke, "stroke-width", 1.0, warn))
        stroke_opacity = whole * _opacity(stroke, "stroke-opacity", warn)
        paint = _with_opacity(paint, "circle-stroke-opacity", stroke_opacity)
    return [_Part("circle", paint)]


def _find(element: Element | None, path: str) -> Element | None:
    return None if element is None else element.find(path)


def _label_pieces(element: Element) -> list[Any]:
    """Return the text and column pieces of a Label, or raise for a function."""

    def text(value: str | None) -> list[Any]:
        # A line break marks the indent of the XML, not a part of the label.
        value = value or ""
        value = value.strip() if "\n" in value else value
        return [value] if value else []

    pieces = text(element.text)
    for child in element:
        if child.tag == "PropertyName":
            pieces.append(["get", (child.text or "").strip()])
        elif child.tag == "Literal":
            pieces += [child.text] if child.text else []
        elif child.tag == "Function" and child.get("name") in _CONCAT_FUNCTIONS:
            pieces += _label_pieces(child)
        else:
            raise UnsupportedError(f"{child.tag} '{child.get('name', '')}'")
        pieces += text(child.tail)
    return pieces


def _anchor(point: Element | None, warn: Warn) -> str:
    """Return the MapLibre anchor nearest to an SLD AnchorPoint."""

    def side(axis: str, default: float, low: str, high: str) -> str:
        position = _number(_find(point, f"AnchorPoint{axis}"), f"AnchorPoint{axis}", default, warn)
        return low if position < 1 / 3 else high if position > 2 / 3 else ""

    # SLD counts the anchor up from the bottom of the text. The defaults are those of GeoServer:
    # https://github.com/geotools/geotools/blob/main/modules/library/main/src/main/java/org/geotools/styling/PointPlacementImpl.java
    sides = [side("Y", 0.5, "bottom", "top"), side("X", 0.0, "left", "right")]
    return "-".join(filter(None, sides)) or "center"


def _text_parts(symbolizer: Element, warn: Warn) -> list[_Part]:
    """Read a label as a symbol layer."""
    label = symbolizer.find("Label")
    try:
        pieces = _label_pieces(label) if label is not None else []
    except UnsupportedError as error:
        warn(f"the label is not drawn, because it uses {error}")
        return []
    if not pieces:
        warn("the label is not drawn, because it has no text")
        return []

    font = symbolizer.find("Font")
    size = _css_number(font, "font-size", _DEFAULT_FONT_SIZE, warn) or _DEFAULT_FONT_SIZE
    names = (
        _read(_css(font, name), name, warn) for name in ("font-family", "font-weight", "font-style")
    )
    source_font = " ".join(name for name in names if name and name != "normal")
    if source_font and source_font != "Noto Sans":
        warn(f"font '{source_font}' is drawn as {LABEL_FONT}")

    fixed: dict[str, Any] = {
        "text-field": pieces[0] if len(pieces) == 1 else ["concat", *pieces],
        "text-font": [LABEL_FONT],
    }
    placement = symbolizer.find("LabelPlacement/PointPlacement")
    if symbolizer.find("LabelPlacement/LinePlacement") is not None:
        fixed |= {"symbol-placement": "line", "text-anchor": "center"}
    else:
        fixed["text-anchor"] = _anchor(_find(placement, "AnchorPoint"), warn)
    # MapLibre offsets a label in ems with y down, SLD in pixels with y up.
    right, up = (
        _number(_find(placement, f"Displacement/{name}"), name, 0.0, warn)
        for name in ("DisplacementX", "DisplacementY")
    )
    if right or up:
        fixed["text-offset"] = [
            json_number(round(right / size, 4)),
            json_number(round(-up / size, 4)),
        ]
    rotation = _number(_find(placement, "Rotation"), "Rotation", 0.0, warn)
    if rotation:
        fixed["text-rotate"] = json_number(rotation)

    fill = symbolizer.find("Fill")
    paint: dict[str, Any] = {
        "text-size": json_number(size),
        "text-color": _color(fill, "fill", "#000000", warn),
    }
    paint = _with_opacity(paint, "text-opacity", _opacity(fill, "fill-opacity", warn))
    halo = symbolizer.find("Halo")
    if halo is not None:
        halo_fill = halo.find("Fill")
        halo_color = _color(halo_fill, "fill", "#ffffff", warn)
        opacity = _opacity(halo_fill, "fill-opacity", warn)
        paint["text-halo-color"] = halo_color if opacity == 1 else hex_to_rgba(halo_color, opacity)
        radius = max(0.0, _number(halo.find("Radius"), "Radius", 1.0, warn))
        paint["text-halo-width"] = json_number(radius)
    return [_Part("symbol", paint, fixed)]


_SYMBOLIZERS: dict[str, Callable[[Element, Warn], list[_Part]]] = {
    "PolygonSymbolizer": _polygon_parts,
    "LineSymbolizer": _line_parts,
    "PointSymbolizer": _point_parts,
    "TextSymbolizer": _text_parts,
}


def _rule_parts(rule: Element, warn: Warn) -> list[_Part]:
    """Read every symbolizer of a rule, in drawing order."""
    parts: list[_Part] = []
    for symbolizer in rule:
        if symbolizer.tag == "VendorOption":
            warn(_unsupported(symbolizer))
        if not symbolizer.tag.endswith("Symbolizer"):
            continue
        read = _SYMBOLIZERS.get(symbolizer.tag)
        if read is None:
            warn(_unsupported(symbolizer))
            continue

        def report(message: str, tag: str = symbolizer.tag) -> None:
            warn(f"{tag}: {message}")

        _report_unsupported(symbolizer, _SUPPORTED[symbolizer.tag], report)
        if not (symbolizer.get("uom") or "pixel").endswith("pixel"):
            report(f"sizes in {symbolizer.get('uom')} are read as pixels")
        parts += read(symbolizer, report)
    return parts


# Reading rules


def _zoom_range(rule: Element, warn: Warn) -> tuple[float, float] | None:
    """Return the zooms of a rule's scale range, or None when no zoom shows it."""

    def zoom(tag: str, open_end: float) -> float:
        scale = _number(rule.find(tag), tag, 0.0, warn)
        if scale <= 0:
            return open_end
        return min(_MAX_ZOOM, max(0.0, round(math.log2(_ZOOM_0_SCALE / scale), 2)))

    # The largest denominator is the smallest zoom.
    lowest, highest = zoom("MaxScaleDenominator", 0.0), zoom("MinScaleDenominator", _MAX_ZOOM)
    if lowest >= highest:
        warn("not drawn, because its scale range is outside zoom 0 to 24")
        return None
    return lowest, highest


def _read_rules(
    style: Element, columns: Mapping[str, type], warn: Warn
) -> tuple[list[_Rule], list[_Rule]]:
    """Read the rules and the else rules of a FeatureTypeStyle."""
    rules: list[_Rule] = []
    fallbacks: list[_Rule] = []
    lost: list[tuple[float, float]] = []
    for number, element in enumerate(style.findall("Rule"), start=1):
        name = element.findtext("Title") or element.findtext("Name") or str(number)

        def report(message: str, name: str = name) -> None:
            warn(f"rule '{name}': {message}")

        zoom = _zoom_range(element, report)
        if zoom is None:
            continue
        rule = _Rule(_rule_parts(element, report), None, None, zoom)
        if element.find("ElseFilter") is not None:
            fallbacks.append(rule)
            continue
        tests = element.find("Filter")
        if tests is not None:
            reader = FilterReader(columns, report)
            try:
                if len(tests) != 1:
                    raise UnsupportedError("a filter without exactly one test")
                when, selects = reader.expression(tests[0]), reader.selects(tests[0])
            except UnsupportedError as error:
                report(f"not drawn, because MapLibre has no expression for {error}")
                lost.append(zoom)
                continue
            rule = replace(rule, when=when, selects=selects)
        rules.append(rule)
    return rules, [part for rule in fallbacks for part in _split_else(rule, rules, lost, warn)]


def _split_else(
    fallback: _Rule, rules: list[_Rule], lost: list[tuple[float, float]], warn: Warn
) -> list[_Rule]:
    """Limit an else rule to the features that no other rule draws, zoom range by zoom range.

    ``lost`` holds the zooms of the rules whose filter has no expression.
    """
    low, high = fallback.zoom
    ends = [end for zoom in [*(rule.zoom for rule in rules), *lost] for end in zoom]
    split: list[_Rule] = []
    for zoom in pairwise(sorted({low, high, *(end for end in ends if low < end < high)})):
        if any(start <= zoom[0] and zoom[1] <= end for start, end in lost):
            warn("the else rule is not drawn where the filter of another rule is lost")
            continue
        tests = [rule.when for rule in _active(rules, zoom)]
        if None not in tests:
            when = ["!", ["any", *tests]] if tests else None
            split.append(replace(fallback, when=when, zoom=zoom))
    return split


def _active(rules: list[_Rule], zoom: tuple[float, float]) -> list[_Rule]:
    return [rule for rule in rules if rule.zoom[0] <= zoom[0] and zoom[1] <= rule.zoom[1]]


# Grouping rules into data-driven layers


def _hides(top: _Part, under: _Part) -> bool:
    """Say whether nothing of ``under`` shows below ``top``."""
    name = "line" if top.type == "outline" else top.type
    if name != ("line" if under.type == "outline" else under.type):
        return False
    if name == "symbol":
        # MapLibre and a WMS both drop a label that another label covers.
        return True
    if top.value(f"{name}-opacity") != 1 or "line-dasharray" in top.fixed:
        return False
    if name == "line":
        return bool(top.paint["line-width"] >= under.paint["line-width"])
    # A stroke that lets the colour below through hides nothing, and still shows itself.
    stroke = top.value("circle-stroke-width") if top.value("circle-stroke-opacity") == 1 else 0
    drawn = under.value("circle-stroke-width")
    return name == "fill" or bool(
        top.paint["circle-radius"] + stroke >= under.paint["circle-radius"] + drawn
    )


def _covers(later: _Rule, earlier: _Rule) -> bool:
    """Say whether a feature of both rules looks as if only the later rule drew it."""
    return _align(earlier.parts, later.parts) is not None and all(
        any(_hides(top, part) for top in later.parts) for part in earlier.parts
    )


def _exclusive(first: _Rule, second: _Rule) -> bool:
    """Say whether two rules classify one column, and one of them alone draws each feature."""
    one, two = first.selects, second.selects
    if isinstance(one, ValueTest) and isinstance(two, ValueTest):
        return one.input == two.input and not set(one.labels) & set(two.labels)
    if isinstance(one, RangeTest) and isinstance(two, RangeTest):
        low, high = sorted((one, two), key=lambda interval: interval.lower)
        apart = low.lower[0] < low.upper[0] <= high.lower[0] < high.upper[0]
        # Two classes can hold one shared bound. The rule that draws last wins it.
        shared = low.upper > high.lower
        return one.input == two.input and apart and (not shared or _covers(second, first))
    return False


def _align(parts: list[_Part], layers: list[_Part]) -> dict[int, _Part] | None:
    """Give each part a layer of its kind in drawing order, or return None when one has none."""
    slots: dict[int, _Part] = {}
    position = 0
    for part in parts:
        while position < len(layers) and layers[position].kind != part.kind:
            position += 1
        if position == len(layers):
            return None
        slots[position] = part
        position += 1
    return slots


def _fits(group: _Group, rule: _Rule) -> bool:
    """Say whether the rule draws at the zooms of the group, with layers that line up."""
    return group.zoom == rule.zoom and (
        _align(rule.parts, group.longest) is not None
        or _align(group.longest, rule.parts) is not None
    )


def _overlap(group: _Group, rule: _Rule) -> bool:
    return group.zoom[0] < rule.zoom[1] and rule.zoom[0] < group.zoom[1]


def _group_rules(rules: list[_Rule], fallbacks: list[_Rule]) -> list[_Group]:
    """Collect the rules that can share layers, and keep the drawing order of the rest."""
    groups: list[_Group] = []
    for rule in rules:
        if not rule.parts:
            continue
        for group in reversed(groups):
            if _fits(group, rule) and all(_exclusive(member, rule) for member in group.rules):
                group.rules.append(rule)
                break
            if _overlap(group, rule):
                groups.append(_Group([rule]))
                break
        else:
            groups.append(_Group([rule]))
    count = len(groups)
    for fallback in fallbacks:
        if not fallback.parts:
            continue
        # A second else rule draws over the first one.
        covers = any(_overlap(group, fallback) for group in groups[count:])
        for group in [] if covers else groups[:count]:
            # The default of a ``match`` draws every feature that no rule of the group selects.
            if (
                isinstance(group.rules[0].selects, ValueTest)
                and group.otherwise is None
                and group.rules == _active(rules, fallback.zoom)
                and _fits(group, fallback)
            ):
                group.otherwise = fallback
                break
        else:
            groups.append(_Group([fallback]))
    return groups


# Writing layers


def _write_values(
    rules: list[_Rule], members: list[tuple[ValueTest, _Part]], other: _Part | None
) -> tuple[Expression | None, Callable[[str], Any]]:
    """Return the filter and the ``match`` writer of a categorical layer."""
    every = [rule.selects for rule in rules if isinstance(rule.selects, ValueTest)]
    source = every[0].input
    drawn = [label for values, _ in members for label in values.labels]
    missing = [label for values in every for label in values.labels if label not in drawn]

    def listed(labels: list[Any]) -> Expression:
        return ["in", source, ["literal", labels]]

    def write(name: str) -> Expression:
        cases = [(label, part.value(name)) for values, part in members for label in values.labels]
        # Without an else rule the layer filter drops every other value, so any default is right.
        return make_match_expression(source, cases, (other or members[-1][1]).value(name))

    if other is None:
        return listed(drawn), write
    return ["!", listed(missing)] if missing else None, write


def _range_test(interval: RangeTest) -> Expression:
    """Return the filter of one range, with the operators of the SLD."""
    source = interval.input
    tests = is_number(source)
    (low, above), (high, through) = interval.lower, interval.upper
    if math.isfinite(low):
        tests.append([">" if above else ">=", source, json_number(low)])
    if math.isfinite(high):
        tests.append(["<=" if through else "<", source, json_number(high)])
    return ["all", *tests]


def _write_ranges(
    members: list[tuple[RangeTest, _Part]],
) -> tuple[Expression, Callable[[str], Any]]:
    """Return the filter and the ``step`` writer of a graduated layer."""
    classes: dict[float, _Part] = {}
    segments: list[RangeTest] = []
    last_order = -1
    for order, (interval, part) in sorted(enumerate(members), key=lambda item: item[1][0].lower):
        start = interval.first_after(interval.lower)
        if segments and segments[-1].upper > interval.lower and order < last_order:
            # Both classes hold the shared bound, and the later rule covers the earlier one.
            start = interval.first_after(segments[-1].upper)
        # A class with no value of its own shares its start with the next one, which replaces it.
        classes[start] = part
        last_order = order
        if segments and start <= interval.first_after(segments[-1].upper):
            segments[-1] = replace(segments[-1], upper=interval.upper)
        else:
            segments.append(interval)

    def write(name: str) -> Any:
        breaks = [(json_number(start), part.value(name)) for start, part in classes.items()]
        return make_step_expression(members[0][0].input, breaks)

    tests = [_range_test(segment) for segment in segments]
    return tests[0] if len(tests) == 1 else ["any", *tests], write


def _group_layers(group: _Group, source_layer: str) -> list[dict[str, Any]]:
    """Write one layer for each symbolizer position of a group."""
    template = group.longest
    slots = [(rule, _align(rule.parts, template) or {}) for rule in group.rules]
    fallback = (_align(group.otherwise.parts, template) or {}) if group.otherwise else {}
    layers: list[dict[str, Any]] = []
    for position, shape in enumerate(template):
        members = [(rule.selects, parts[position]) for rule, parts in slots if position in parts]
        other = fallback.get(position)
        parts = [part for _, part in members] + ([other] if other else [])
        when = group.rules[0].when
        write: Callable[[str], Any] | None = None
        if len(group.rules) > 1 or group.otherwise:
            values = [(test, part) for test, part in members if isinstance(test, ValueTest)]
            ranges = [(test, part) for test, part in members if isinstance(test, RangeTest)]
            when, write = (
                _write_ranges(ranges) if ranges else _write_values(group.rules, values, other)
            )

        layer: dict[str, Any] = {
            "id": "",
            "type": "line" if shape.type == "outline" else shape.type,
            "source": "data",
            "source-layer": source_layer,
        }
        if group.zoom[0] > 0:
            layer["minzoom"] = json_number(group.zoom[0])
        if group.zoom[1] < _MAX_ZOOM:
            layer["maxzoom"] = json_number(group.zoom[1])
        if when is not None:
            layer["filter"] = when
        properties = dict(shape.fixed)
        for name in dict.fromkeys(name for part in parts for name in part.paint):
            outputs = [part.value(name) for part in parts]
            varies = any(output != outputs[0] for output in outputs)
            properties[name] = write(name) if write and varies else outputs[0]
        for section, is_layout in (("layout", True), ("paint", False)):
            chosen = {
                name: value
                for name, value in properties.items()
                if (name in _LAYOUT_PROPERTIES) is is_layout
            }
            if chosen:
                layer[section] = chosen
        layers.append(layer)
    return layers


def _fit_geometry(
    layers: list[dict[str, Any]], geometries: AbstractSet[str], warn: Warn
) -> list[dict[str, Any]]:
    """Keep each layer to the features that it draws as the SLD does, and report the others.

    MapLibre draws a circle on each vertex of a line or polygon. An SLD draws one mark.
    """
    # The parts of a collection can be of any kind, so no layer is left out for one.
    mixed, geometries = "GeometryCollection" in geometries, geometries - {"GeometryCollection"}
    types = {layer["type"] for layer in layers}
    others = geometries - {"Point"} if geometries else types & {"line", "fill"}
    if "circle" in types and others:
        warn("PointSymbolizer draws on point features only, and not on lines or polygons")
        for layer in layers:
            if layer["type"] == "circle":
                test = ["in", ["geometry-type"], ["literal", ["Point", "MultiPoint"]]]
                layer["filter"] = ["all", test, layer["filter"]] if "filter" in layer else test
    if not geometries:
        return layers
    if "fill" in types and geometries != {"Polygon"}:
        warn("PolygonSymbolizer fills polygon features only, and not lines or points")
    if "LineString" in geometries and any("fill-outline-color" in la["paint"] for la in layers):
        warn("a thin polygon outline is not drawn on lines")
    along = any(layer.get("layout", {}).get("symbol-placement") == "line" for layer in layers)
    if along and "Point" in geometries:
        warn("a label along a line is not drawn on point features")
    if "line" in types and geometries == {"Point"}:
        warn("lines and outlines do not draw on point features")
    needs = {"circle": {"Point"}, "fill": {"Polygon"}, "line": {"LineString", "Polygon"}}

    def draws(layer: dict[str, Any]) -> bool:
        placement = layer.get("layout", {}).get("symbol-placement")
        return bool(needs.get(placement or layer["type"], geometries) & geometries)

    return [layer for layer in layers if mixed or draws(layer)]


def _pick_user_style(root: Element, warn: Warn) -> Element | None:
    """Return the default UserStyle, or the first. A layer can offer several to choose from."""
    styles = list(root.iter("UserStyle"))
    default = [s for s in styles if (s.findtext("IsDefault") or "").strip() in ("1", "true")]
    chosen = next(iter(default or styles), None)
    others = [style.findtext("Name") or "unnamed" for style in styles if style is not chosen]
    if others:
        warn(f"the SLD has other styles that are not converted: {', '.join(others)}")
    return chosen


def _style_name(root: Element, user_style: Element) -> str:
    layer_name = (root.findtext("NamedLayer/Name") or "").rsplit(":", maxsplit=1)[-1]
    return user_style.findtext("Name") or layer_name or "Converted Style"


@overload
def convert_sld(
    sld_xml: str | bytes,
    source_layer: str,
    *,
    columns: Mapping[str, type] | None = None,
    geometries: AbstractSet[str] = ...,
    return_warnings: Literal[False] = False,
) -> dict[str, Any]: ...


@overload
def convert_sld(
    sld_xml: str | bytes,
    source_layer: str,
    *,
    columns: Mapping[str, type] | None = None,
    geometries: AbstractSet[str] = ...,
    return_warnings: Literal[True],
) -> tuple[dict[str, Any], list[str]]: ...


def convert_sld(
    sld_xml: str | bytes,
    source_layer: str,
    *,
    columns: Mapping[str, type] | None = None,
    geometries: AbstractSet[str] = frozenset(),
    return_warnings: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], list[str]]:
    """Convert SLD XML to a MapLibre GL style, with one warning for each lost construct.

    ``columns`` types the data columns. ``geometries`` holds its kinds, such as ``Polygon``.
    """
    try:
        root = ET.fromstring(sld_xml)
    except (ET.ParseError, ValueError) as e:
        raise SLDConverterError(f"Invalid SLD XML: {e}") from e
    # SLD 1.0 and 1.1 use the same element names in different namespaces.
    for element in root.iter():
        element.tag = element.tag.rsplit("}", maxsplit=1)[-1]

    warnings: list[str] = []
    user_style = _pick_user_style(root, warnings.append)
    if user_style is None or user_style.find("FeatureTypeStyle/Rule") is None:
        raise SLDConverterError("No rules found in SLD document")

    layers: list[dict[str, Any]] = []
    for style in user_style.findall("FeatureTypeStyle"):
        options = [*style.findall("Transformation"), *style.findall("VendorOption")]
        warnings += [_unsupported(option) for option in options]
        rules, fallbacks = _read_rules(style, columns or {}, warnings.append)
        for group in _group_rules(rules, fallbacks):
            layers += _group_layers(group, source_layer)
    if root.find(".//LayerFeatureConstraints//Filter") is not None:
        warnings.append("the filter in LayerFeatureConstraints is not supported")
    layers = _fit_geometry(layers, geometries, warnings.append)
    warnings = list(dict.fromkeys(warnings))
    if not layers:
        raise SLDConverterError("; ".join(["No valid symbolizers found in SLD rules", *warnings]))

    # A WMS draws every label over every shape.
    layers.sort(key=lambda layer: layer["type"] == "symbol")
    for index, layer in enumerate(layers):
        layer["id"] = f"{layer['type']}-{index}"

    result = make_mapbox_style(_style_name(root, user_style), layers)
    return (result, warnings) if return_warnings else result
