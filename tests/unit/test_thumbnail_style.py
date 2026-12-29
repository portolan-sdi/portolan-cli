"""Unit tests for thumbnail_style module."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from portolan_cli.viz.thumbnail_style import (
    ThumbnailStyle,
    load_thumbnail_style,
    parse_match_expression,
    resolve_color_for_properties,
    resolve_colors_for_gdf,
)

# parse_match_expression tests


@pytest.mark.unit
def test_parse_match_expression_simple():
    """Parse a simple match expression with one category."""
    expr = ["match", ["get", "land_use"], "residential", "#ff6b6b", "#95afc0"]
    parsed = parse_match_expression(expr)
    assert parsed is not None
    field, color_map, default = parsed

    assert field == "land_use"
    assert color_map == {"residential": "#ff6b6b"}
    assert default == "#95afc0"


@pytest.mark.unit
def test_parse_match_expression_multiple_categories():
    """Parse a match expression with multiple categories."""
    expr = [
        "match",
        ["get", "land_use"],
        "residential",
        "#ff6b6b",
        "commercial",
        "#4ecdc4",
        "industrial",
        "#45b7d1",
        "#95afc0",
    ]
    parsed = parse_match_expression(expr)
    assert parsed is not None
    field, color_map, default = parsed

    assert field == "land_use"
    assert color_map == {
        "residential": "#ff6b6b",
        "commercial": "#4ecdc4",
        "industrial": "#45b7d1",
    }
    assert default == "#95afc0"


@pytest.mark.unit
def test_parse_match_expression_numeric_values():
    """Parse a match expression with numeric category values."""
    expr = ["match", ["get", "zone_code"], 1, "#ff0000", 2, "#00ff00", "#0000ff"]
    parsed = parse_match_expression(expr)
    assert parsed is not None
    field, color_map, default = parsed

    assert field == "zone_code"
    assert color_map == {1: "#ff0000", 2: "#00ff00"}
    assert default == "#0000ff"


@pytest.mark.unit
def test_parse_match_expression_on_text_of_a_column() -> None:
    """The SLD converter compares a column of unknown type as text."""
    expr = ["match", ["to-string", ["get", "zone"]], "1", "#ff0000", "#cccccc"]

    assert parse_match_expression(expr) == ("zone", {"1": "#ff0000"}, "#cccccc")


@pytest.mark.unit
def test_parse_match_expression_invalid_format():
    """Return None for invalid match expression format."""
    # Not a list
    assert parse_match_expression("invalid") is None

    # Too short
    assert parse_match_expression(["match"]) is None

    # Not a match expression
    assert parse_match_expression(["interpolate", ["linear"], ["get", "x"]]) is None

    # Invalid get expression
    assert parse_match_expression(["match", "not_a_get", "val", "#000", "#fff"]) is None


# load_thumbnail_style tests


@pytest.mark.unit
def test_load_thumbnail_style_simple_color(tmp_path: Path):
    """Load a style with simple fill color."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [{
            "type": "fill",
            "paint": {
                "fill-color": "#ff0000",
                "fill-opacity": 0.8
            }
        }]
    }"""
    )

    style = load_thumbnail_style(style_file)

    assert style is not None
    assert style.fill_color == "#ff0000"
    assert style.fill_opacity == 0.8
    assert style.color_field is None
    assert style.color_map is None


@pytest.mark.unit
def test_load_thumbnail_style_categorical(tmp_path: Path):
    """Load a style with categorical match expression."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [{
            "type": "fill",
            "paint": {
                "fill-color": ["match", ["get", "land_use"],
                    "residential", "#ff6b6b",
                    "commercial", "#4ecdc4",
                    "#95afc0"
                ],
                "fill-opacity": 0.7
            }
        }]
    }"""
    )

    style = load_thumbnail_style(style_file)

    assert style is not None
    assert style.fill_color == "#95afc0"  # default from match
    assert style.fill_opacity == 0.7
    assert style.color_field == "land_use"
    assert style.color_map == {"residential": "#ff6b6b", "commercial": "#4ecdc4"}


@pytest.mark.unit
def test_load_thumbnail_style_with_outline(tmp_path: Path):
    """Load a style with fill-outline-color."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [{
            "type": "fill",
            "paint": {
                "fill-color": "#3388ff",
                "fill-opacity": 0.6,
                "fill-outline-color": "#2266cc"
            }
        }]
    }"""
    )

    style = load_thumbnail_style(style_file)

    assert style is not None
    assert style.fill_color == "#3388ff"
    assert style.edge_color == "#2266cc"


@pytest.mark.unit
def test_load_thumbnail_style_no_fill_layer(tmp_path: Path):
    """Return None when style has no fill layer."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [{
            "type": "line",
            "paint": {"line-color": "#ff0000"}
        }]
    }"""
    )

    style = load_thumbnail_style(style_file)
    assert style is None


@pytest.mark.unit
def test_load_thumbnail_style_missing_file():
    """Return None for missing style file."""
    style = load_thumbnail_style(Path("/nonexistent/style.json"))
    assert style is None


@pytest.mark.unit
def test_load_thumbnail_style_invalid_json(tmp_path: Path):
    """Return None for invalid JSON."""
    style_file = tmp_path / "style.json"
    style_file.write_text("not valid json")

    style = load_thumbnail_style(style_file)
    assert style is None


@pytest.mark.unit
def test_load_thumbnail_style_default_opacity(tmp_path: Path):
    """Use default opacity when not specified."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [{"type": "fill", "paint": {"fill-color": "#ff0000"}}]
    }"""
    )

    style = load_thumbnail_style(style_file)

    assert style is not None
    assert style.fill_opacity == 1.0  # Mapbox GL default


@pytest.mark.unit
def test_load_thumbnail_style_uses_first_fill_layer(tmp_path: Path):
    """Use the first fill layer when multiple exist."""
    style_file = tmp_path / "style.json"
    style_file.write_text(
        """{
        "version": 8,
        "layers": [
            {"type": "line", "paint": {"line-color": "#000000"}},
            {"type": "fill", "paint": {"fill-color": "#ff0000"}},
            {"type": "fill", "paint": {"fill-color": "#00ff00"}}
        ]
    }"""
    )

    style = load_thumbnail_style(style_file)

    assert style is not None
    assert style.fill_color == "#ff0000"  # First fill layer


@pytest.mark.unit
def test_load_thumbnail_style_from_fixture():
    """Load from existing test fixture."""
    fixture_path = (
        Path(__file__).parent.parent
        / "fixtures"
        / "metadata"
        / "style"
        / "valid"
        / "style_categorical.json"
    )

    if not fixture_path.exists():
        pytest.skip("Fixture not found")

    style = load_thumbnail_style(fixture_path)

    assert style is not None
    assert style.color_field == "land_use"
    assert style.color_map is not None
    assert "residential" in style.color_map


# resolve_colors_for_gdf tests


@pytest.mark.unit
def test_resolve_colors_uniform():
    """Return uniform color when no color_map."""
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    gdf = geopandas.GeoDataFrame({"a": [1, 2, 3]}, geometry=[Point(0, 0)] * 3)
    style = ThumbnailStyle(
        fill_color="#ff0000",
        fill_opacity=0.5,
        edge_color=None,
        color_field=None,
        color_map=None,
    )

    colors = resolve_colors_for_gdf(gdf, style)

    assert colors == "#ff0000"


@pytest.mark.unit
def test_resolve_colors_categorical():
    """Resolve categorical colors from field values."""
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    gdf = geopandas.GeoDataFrame(
        {"land_use": ["residential", "commercial", "residential"]},
        geometry=[Point(0, 0)] * 3,
    )
    style = ThumbnailStyle(
        fill_color="#000000",
        fill_opacity=0.7,
        edge_color=None,
        color_field="land_use",
        color_map={"residential": "#ff6b6b", "commercial": "#4ecdc4"},
    )

    colors = resolve_colors_for_gdf(gdf, style)

    assert list(colors) == ["#ff6b6b", "#4ecdc4", "#ff6b6b"]


@pytest.mark.unit
def test_resolve_colors_case_insensitive():
    """Match field names case-insensitively."""
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    # GDF has uppercase column, style expects lowercase
    gdf = geopandas.GeoDataFrame(
        {"LAND_USE": ["residential", "commercial"]},
        geometry=[Point(0, 0)] * 2,
    )
    style = ThumbnailStyle(
        fill_color="#000000",
        fill_opacity=0.7,
        edge_color=None,
        color_field="land_use",  # lowercase
        color_map={"residential": "#ff6b6b", "commercial": "#4ecdc4"},
    )

    colors = resolve_colors_for_gdf(gdf, style)

    assert list(colors) == ["#ff6b6b", "#4ecdc4"]


@pytest.mark.unit
def test_resolve_colors_missing_field():
    """Use default color when field not in GDF."""
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    gdf = geopandas.GeoDataFrame(
        {"other_field": ["a", "b"]},
        geometry=[Point(0, 0)] * 2,
    )
    style = ThumbnailStyle(
        fill_color="#default",
        fill_opacity=0.7,
        edge_color=None,
        color_field="land_use",  # not in GDF
        color_map={"residential": "#ff6b6b"},
    )

    colors = resolve_colors_for_gdf(gdf, style)

    # Should fall back to default fill_color
    assert colors == "#default"


@pytest.mark.unit
def test_resolve_colors_unmapped_values():
    """Use default color for values not in color_map."""
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    gdf = geopandas.GeoDataFrame(
        {"land_use": ["residential", "unknown_type"]},
        geometry=[Point(0, 0)] * 2,
    )
    style = ThumbnailStyle(
        fill_color="#default",
        fill_opacity=0.7,
        edge_color=None,
        color_field="land_use",
        color_map={"residential": "#ff6b6b"},  # no mapping for unknown_type
    )

    colors = resolve_colors_for_gdf(gdf, style)

    assert list(colors) == ["#ff6b6b", "#default"]


@pytest.mark.unit
def test_resolve_colors_unmapped_uses_explicit_fallback():
    pytest.importorskip("geopandas")
    import geopandas
    from shapely.geometry import Point

    gdf = geopandas.GeoDataFrame(
        {"land_use": ["residential", "unknown_type"]},
        geometry=[Point(0, 0)] * 2,
    )
    style = ThumbnailStyle(
        fill_color="#dadada",  # pale WFS default — must NOT be used
        fill_opacity=0.2,
        edge_color=None,
        color_field="land_use",
        color_map={"residential": "#ff6b6b"},
    )

    colors = resolve_colors_for_gdf(gdf, style, fallback="#3388ff")

    assert list(colors) == ["#ff6b6b", "#3388ff"]


@pytest.mark.unit
def test_resolve_color_for_properties_unmapped_uses_explicit_fallback():
    """Per-feature (PMTiles) resolution honors an explicit fallback too."""
    style = ThumbnailStyle(
        fill_color="#dadada",  # pale WFS default — must NOT be used
        fill_opacity=0.2,
        edge_color=None,
        color_field="land_use",
        color_map={"residential": "#ff6b6b"},
    )

    mapped = resolve_color_for_properties({"land_use": "residential"}, style, fallback="#3388ff")
    unmapped = resolve_color_for_properties({"land_use": "unknown_type"}, style, fallback="#3388ff")

    assert mapped == "#ff6b6b"
    assert unmapped == "#3388ff"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("label", "values"),
    [
        ("1", [1, 1.0, "1", Decimal("1.00")]),
        (1, [1, 1.0]),
        ("0.5", [0.5]),
        ("1e-7", [1e-7]),
        ("true", [True]),
    ],
)
def test_a_value_matches_its_label_as_in_maplibre(label: str | int, values: list[Any]) -> None:
    """MapLibre writes 1.0 as "1" and True as "true"."""
    geopandas = pytest.importorskip("geopandas")
    from shapely.geometry import Point

    style = ThumbnailStyle("#000000", 1, None, color_field="v", color_map={label: "#ff0000"})

    for value in values:
        gdf = geopandas.GeoDataFrame({"v": [value, None]}, geometry=[Point(0, 0)] * 2)
        assert list(resolve_colors_for_gdf(gdf, style)) == ["#ff0000", "#000000"]
        assert resolve_color_for_properties({"v": value}, style) == "#ff0000"


@pytest.mark.unit
def test_a_null_is_in_no_class() -> None:
    pandas = pytest.importorskip("pandas")
    labels = {"nan": "#ff0000", "None": "#ff0000", "<NA>": "#ff0000"}
    style = ThumbnailStyle("#000000", 1, None, color_field="v", color_map=labels)

    for column in (["a", None], pandas.array(["a", None], dtype="string"), [1.0, float("nan")]):
        frame = pandas.DataFrame({"v": column})
        assert list(resolve_colors_for_gdf(frame, style)) == ["#000000", "#000000"]


@pytest.mark.unit
def test_a_nullable_or_categorical_column_resolves() -> None:
    pandas = pytest.importorskip("pandas")
    style = ThumbnailStyle("#000000", 1, None, color_field="v", color_map={"1": "#ff0000"})

    for dtype in ("Int64", "category", "float64"):
        frame = pandas.DataFrame({"v": pandas.Series([1, None, 2], dtype=dtype)})
        assert list(resolve_colors_for_gdf(frame, style)) == ["#ff0000", "#000000", "#000000"]


@pytest.mark.unit
def test_a_list_of_labels_shares_one_color() -> None:
    expression = ["match", ["get", "zone"], ["a", "b"], "#ff0000", "c", "#0000ff", "#cccccc"]

    assert parse_match_expression(expression) == (
        "zone",
        {"a": "#ff0000", "b": "#ff0000", "c": "#0000ff"},
        "#cccccc",
    )
