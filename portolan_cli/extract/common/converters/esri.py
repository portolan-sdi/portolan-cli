"""ESRI REST API renderer to Mapbox GL converter."""

from __future__ import annotations

from typing import Any, Literal, overload

from portolan_cli.extract.common.converters.base import (
    esri_color_to_hex,
    esri_color_to_opacity,
    make_circle_layer,
    make_fill_layer,
    make_line_layer,
    make_mapbox_style,
    make_match_expression,
    make_step_expression,
)
from portolan_cli.extract.redacted_logging import redacting_logger

logger = redacting_logger(__name__)


class ESRIConverterError(Exception):
    """Error during ESRI renderer conversion."""


def _symbol_to_layer_type(symbol: dict[str, Any] | None) -> str:
    """Determine Mapbox GL layer type from ESRI symbol type."""
    if symbol is None:
        return "fill"
    symbol_type = symbol.get("type", "")
    if symbol_type == "esriSFS":
        return "fill"
    if symbol_type == "esriSLS":
        return "line"
    if symbol_type in ("esriSMS", "esriPMS"):
        return "circle"
    return "fill"  # Default fallback


def _parse_fill_symbol(
    symbol: dict[str, Any],
    layer_id: str,
    source_layer: str,
) -> dict[str, Any]:
    """Parse esriSFS (simple fill symbol) to Mapbox GL fill layer."""
    color = symbol.get("color", [128, 128, 128, 255])
    fill_color = esri_color_to_hex(color)
    fill_opacity = esri_color_to_opacity(color)

    outline = symbol.get("outline", {})
    outline_color = None
    if outline and outline.get("color"):
        outline_color = esri_color_to_hex(outline["color"])

    return make_fill_layer(
        layer_id=layer_id,
        source_layer=source_layer,
        fill_color=fill_color,
        fill_opacity=fill_opacity,
        outline_color=outline_color,
    )


def _parse_circle_symbol(
    symbol: dict[str, Any],
    layer_id: str,
    source_layer: str,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Parse esriSMS/esriPMS to Mapbox GL circle layer."""
    symbol_type = symbol.get("type", "")

    # Picture marker - warn and fall back to circle
    if symbol_type == "esriPMS":
        if warnings is not None:
            warnings.append(
                f"Picture marker symbol (esriPMS) not fully supported; "
                f"falling back to circle. URL: {symbol.get('url', 'unknown')}"
            )
        # Use a default color for picture markers
        return make_circle_layer(
            layer_id=layer_id,
            source_layer=source_layer,
            circle_color="#888888",
            circle_radius=8,
        )

    # Check for unsupported marker styles
    style = symbol.get("style", "esriSMSCircle")
    if style != "esriSMSCircle" and warnings is not None:
        warnings.append(f"Marker style '{style}' not directly supported; falling back to circle.")

    color = symbol.get("color", [128, 128, 128, 255])
    circle_color = esri_color_to_hex(color)
    circle_opacity = esri_color_to_opacity(color)

    # ESRI size is diameter, Mapbox radius is half
    size = symbol.get("size", 10)
    radius = size / 2

    outline = symbol.get("outline", {})
    stroke_color = None
    stroke_width = None
    if outline:
        if outline.get("color"):
            stroke_color = esri_color_to_hex(outline["color"])
        stroke_width = outline.get("width")

    return make_circle_layer(
        layer_id=layer_id,
        source_layer=source_layer,
        circle_color=circle_color,
        circle_radius=radius,
        circle_opacity=circle_opacity,
        stroke_color=stroke_color,
        stroke_width=stroke_width,
    )


def _parse_line_symbol(
    symbol: dict[str, Any],
    layer_id: str,
    source_layer: str,
) -> dict[str, Any]:
    """Parse esriSLS (simple line symbol) to Mapbox GL line layer."""
    color = symbol.get("color", [128, 128, 128, 255])
    line_color = esri_color_to_hex(color)
    line_opacity = esri_color_to_opacity(color)
    line_width = symbol.get("width", 1)

    return make_line_layer(
        layer_id=layer_id,
        source_layer=source_layer,
        line_color=line_color,
        line_width=line_width,
        line_opacity=line_opacity,
    )


def _parse_symbol(
    symbol: dict[str, Any],
    layer_id: str,
    source_layer: str,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Route symbol to appropriate parser based on type."""
    symbol_type = symbol.get("type", "")

    if symbol_type == "esriSFS":
        return _parse_fill_symbol(symbol, layer_id, source_layer)
    if symbol_type == "esriSLS":
        return _parse_line_symbol(symbol, layer_id, source_layer)
    if symbol_type in ("esriSMS", "esriPMS"):
        return _parse_circle_symbol(symbol, layer_id, source_layer, warnings)

    # Unknown symbol type - fall back to fill
    if warnings is not None:
        warnings.append(f"Unknown symbol type '{symbol_type}'; defaulting to fill.")
    return make_fill_layer(
        layer_id=layer_id,
        source_layer=source_layer,
        fill_color="#888888",
        fill_opacity=0.5,
    )


def parse_simple_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Convert simple renderer to Mapbox GL style."""
    symbol = renderer.get("symbol") or {}
    layer = _parse_symbol(symbol, "layer-0", source_layer, warnings)

    return make_mapbox_style(
        name="Simple Style",
        layers=[layer],
    )


def parse_uniquevalue_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Convert uniqueValue renderer to Mapbox GL style with match expression."""
    field = renderer.get("field1", renderer.get("field", "value"))
    infos = renderer.get("uniqueValueInfos", [])

    if not infos:
        if warnings is not None:
            warnings.append("UniqueValue renderer has no value infos; using default.")
        return make_mapbox_style(
            name="Empty UniqueValue Style",
            layers=[make_fill_layer("layer-0", source_layer, "#888888", 0.5)],
        )

    # Determine layer type from first symbol
    first_symbol = infos[0].get("symbol") or {}
    layer_type = _symbol_to_layer_type(first_symbol)

    # Build match expression cases
    cases: list[tuple[Any, str]] = []
    for info in infos:
        value = info.get("value")
        symbol = info.get("symbol") or {}
        color = symbol.get("color") or [128, 128, 128, 255]
        cases.append((value, esri_color_to_hex(color)))

    color_expr = make_match_expression(field, cases, default="#cccccc")

    # Get opacity from first symbol
    first_color = first_symbol.get("color") or [128, 128, 128, 255]
    opacity = esri_color_to_opacity(first_color)

    # Build appropriate layer type
    if layer_type == "fill":
        layer = make_fill_layer(
            layer_id="categorical-fill",
            source_layer=source_layer,
            fill_color=color_expr,
            fill_opacity=opacity,
        )
    elif layer_type == "circle":
        layer = make_circle_layer(
            layer_id="categorical-circle",
            source_layer=source_layer,
            circle_color=color_expr,
            circle_opacity=opacity,
        )
    else:
        layer = make_line_layer(
            layer_id="categorical-line",
            source_layer=source_layer,
            line_color=color_expr,
            line_opacity=opacity,
        )

    return make_mapbox_style(
        name="Categorical Style",
        layers=[layer],
    )


def _break_symbol(info: dict[str, Any]) -> dict[str, Any]:
    """Return the symbol dict of a break info, treating null as empty."""
    return info.get("symbol") or {}


def _graduated_circle_layer(
    break_infos: list[dict[str, Any]],
    first_symbol: dict[str, Any],
    field: str,
    min_value: Any,
    source_layer: str,
) -> dict[str, Any]:
    """Build a circle layer whose radius steps with the class breaks."""
    # step returns the initial value for inputs < first stop
    # We need: [(min, size1), (break1, size2), (break2, size3), ...]
    breaks: list[tuple[Any, Any]] = []
    for i, info in enumerate(break_infos):
        threshold = min_value if i == 0 else break_infos[i - 1].get("classMaxValue", 0)
        size = _break_symbol(info).get("size", 10)
        breaks.append((threshold, size / 2))

    radius_expr = make_step_expression(field, breaks)

    # Get color from first symbol (usually same for all in graduated size)
    circle_color = esri_color_to_hex(first_symbol.get("color") or [128, 128, 128, 255])

    # Get stroke if present
    outline = first_symbol.get("outline") or {}
    stroke_color = None
    stroke_width = None
    if outline and outline.get("color"):
        stroke_color = esri_color_to_hex(outline["color"])
        stroke_width = outline.get("width")

    return make_circle_layer(
        layer_id="graduated-circle",
        source_layer=source_layer,
        circle_color=circle_color,
        circle_radius=radius_expr,
        stroke_color=stroke_color,
        stroke_width=stroke_width,
    )


def _choropleth_layer(
    break_infos: list[dict[str, Any]],
    layer_type: str,
    field: str,
    min_value: Any,
    source_layer: str,
) -> dict[str, Any]:
    """Build a fill or line layer whose color steps with the class breaks."""
    color_breaks: list[tuple[Any, Any]] = []
    for i, info in enumerate(break_infos):
        color = esri_color_to_hex(_break_symbol(info).get("color") or [128, 128, 128, 255])
        threshold = min_value if i == 0 else break_infos[i - 1].get("classMaxValue", 0)
        color_breaks.append((threshold, color))

    color_expr = make_step_expression(field, color_breaks)

    if layer_type == "fill":
        return make_fill_layer(
            layer_id="choropleth-fill",
            source_layer=source_layer,
            fill_color=color_expr,
            fill_opacity=0.7,
        )
    return make_line_layer(
        layer_id="graduated-line",
        source_layer=source_layer,
        line_color=color_expr,
    )


def parse_classbreaks_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Convert classBreaks renderer to Mapbox GL style with step expression."""
    field = renderer.get("field", "value")
    min_value = renderer.get("minValue", 0)
    break_infos = renderer.get("classBreakInfos", [])

    if not break_infos:
        if warnings is not None:
            warnings.append("ClassBreaks renderer has no break infos; using default.")
        return make_mapbox_style(
            name="Empty ClassBreaks Style",
            layers=[make_fill_layer("layer-0", source_layer, "#888888", 0.5)],
        )

    # Determine layer type and property to graduate from first symbol
    first_symbol = _break_symbol(break_infos[0])
    layer_type = _symbol_to_layer_type(first_symbol)

    # For graduated symbols, we typically vary size (circles) or color
    # Check if sizes vary (graduated symbol) or colors vary (choropleth)
    sizes = [_break_symbol(info).get("size") for info in break_infos]
    sizes_vary = len({s for s in sizes if s is not None}) > 1

    if layer_type == "circle" and sizes_vary:
        layer = _graduated_circle_layer(break_infos, first_symbol, field, min_value, source_layer)
    else:
        layer = _choropleth_layer(break_infos, layer_type, field, min_value, source_layer)

    return make_mapbox_style(
        name="Graduated Style",
        layers=[layer],
    )


@overload
def convert_esri_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    *,
    return_warnings: Literal[False] = False,
) -> dict[str, Any]: ...


@overload
def convert_esri_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    *,
    return_warnings: Literal[True],
) -> tuple[dict[str, Any], list[str]]: ...


def convert_esri_renderer(
    renderer: dict[str, Any],
    source_layer: str,
    *,
    return_warnings: bool = False,
) -> dict[str, Any] | tuple[dict[str, Any], list[str]]:
    """Convert ESRI renderer to Mapbox GL style."""
    renderer_type = renderer.get("type", "")
    warnings: list[str] = []

    if renderer_type == "simple":
        style = parse_simple_renderer(renderer, source_layer, warnings)
    elif renderer_type == "uniqueValue":
        style = parse_uniquevalue_renderer(renderer, source_layer, warnings)
    elif renderer_type == "classBreaks":
        style = parse_classbreaks_renderer(renderer, source_layer, warnings)
    else:
        raise ESRIConverterError(
            f"Unsupported ESRI renderer type: '{renderer_type}'. "
            f"Supported types: simple, uniqueValue, classBreaks."
        )

    if return_warnings:
        return style, warnings
    return style
