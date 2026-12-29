"""Tests for the SLD to MapLibre GL converter."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest

from portolan_cli.extract.common.converters.sld import SLDConverterError, convert_sld

from .sld_builders import (
    between,
    both,
    compare,
    css,
    document,
    drawn,
    equal,
    line,
    point,
    polygon,
    rule,
    text,
)

pytestmark = pytest.mark.unit

FIXTURES_DIR = Path(__file__).parents[4] / "fixtures" / "styles"

RED, BLUE, GREY = "#e31a1c", "#1f78b4", "#747474"

MARK = "PointSymbolizer draws on point features only, and not on lines or polygons"
FILL = "PolygonSymbolizer fills polygon features only, and not lines or points"
LABEL = "a label along a line is not drawn on point features"
THICK = polygon(RED, css(stroke=BLUE, stroke_width=3))
ALONG = text("a", "<LabelPlacement><LinePlacement/></LabelPlacement>")


def _ring(opacity: float) -> str:
    """Return a circle of radius 4 with a stroke of 4."""
    stroke = css(stroke=GREY, stroke_width=4, stroke_opacity=opacity)
    mark = f"<WellKnownName>circle</WellKnownName><Fill/><Stroke>{stroke}</Stroke>"
    return point(mark, "<Size>8</Size>")


def convert(*styles: str, **columns: type) -> tuple[list[dict[str, Any]], list[str]]:
    """Convert one FeatureTypeStyle for each argument. Return the layers and the losses."""
    style, warnings = convert_sld(
        document(*styles), "x", columns=columns or None, return_warnings=True
    )
    return style["layers"], warnings


class TestFixtures:
    """Two SLDs from a municipal GeoServer."""

    def test_categorical_polygons_with_outline_and_labels(self) -> None:
        sld = (FIXTURES_DIR / "sld_categorical.xml").read_text()
        style = convert_sld(sld, "barrios", columns={"color_id": int, "nombre": str})

        assert style["version"] == 8
        assert style["name"] == "barrios_y_pueblos"
        fill, outline, label = style["layers"]
        assert [layer["id"] for layer in style["layers"]] == ["fill-0", "line-1", "symbol-2"]
        assert fill["paint"]["fill-color"][:6] == [
            "match", ["get", "color_id"], 1, "#c4db69", 2, "#4bdf5c",
        ]  # fmt: skip
        assert fill["paint"]["fill-opacity"] == 0.4
        assert outline["paint"] == {"line-color": "#ffffff", "line-width": 2}
        assert label["layout"]["text-field"] == ["get", "nombre"]
        assert label["minzoom"] == 12.45

    def test_stacked_points(self) -> None:
        style, warnings = convert_sld(
            (FIXTURES_DIR / "sld_simple_point.xml").read_text(), "airports", return_warnings=True
        )

        assert [layer["paint"] for layer in style["layers"]] == [
            {"circle-color": "#232323", "circle-radius": 12},
            {"circle-color": "#ffffff", "circle-radius": 9},
            {"circle-color": "#000000", "circle-radius": 7},
        ]
        assert warnings == [
            "rule '1': PointSymbolizer: mark 'ttf://DejaVu Sans#0x2708' is drawn as a circle"
        ]


class TestDrawingOrder:
    """Each symbolizer keeps its place, its rule, and its FeatureTypeStyle."""

    def test_casing_stays_under_the_coloured_line(self) -> None:
        layers, warnings = convert(
            rule(line(GREY, 7) + line(RED, 6), equal("material", "asfalto"))
            + rule(line(GREY, 7) + line("#a6611a", 6), equal("material", "tierra")),
            material=str,
        )

        assert [layer["paint"] for layer in layers] == [
            {"line-color": GREY, "line-width": 7},
            {
                "line-color": [
                    "match", ["get", "material"], "asfalto", RED, "tierra", "#a6611a", "#a6611a",
                ],
                "line-width": 6,
            },
        ]  # fmt: skip
        assert warnings == []

    def test_unfiltered_rule_draws_every_symbolizer(self) -> None:
        layers, _ = convert(rule(polygon("#ffffff") + polygon(None, css(stroke=RED)) + line(BLUE)))

        assert [layer["type"] for layer in layers] == ["fill", "line", "line"]

    def test_each_feature_type_style_keeps_its_own_column(self) -> None:
        layers, _ = convert(
            rule(polygon("#1d91de"), equal("tipo", "abierto")),
            rule(polygon("#b2b2b2"), equal("peso", "-1")),
            tipo=str,
            peso=int,
        )

        assert [layer["filter"] for layer in layers] == [
            ["==", ["get", "tipo"], "abierto"],
            ["==", ["get", "peso"], -1],
        ]

    def test_labels_draw_over_a_later_style(self) -> None:
        name = "<ogc:PropertyName>name</ogc:PropertyName>"
        layers, _ = convert(rule(text(name)), rule(polygon(RED)))

        assert [layer["type"] for layer in layers] == ["fill", "symbol"]

    def test_the_default_alternative_style_is_converted(self) -> None:
        sld = document(rule(line(RED))).replace(
            "</UserStyle>",
            "</UserStyle><UserStyle><Name>night</Name><IsDefault>1</IsDefault>"
            f"<FeatureTypeStyle>{rule(line(BLUE))}</FeatureTypeStyle></UserStyle>",
        )
        style, warnings = convert_sld(sld, "x", return_warnings=True)

        assert [layer["paint"]["line-color"] for layer in style["layers"]] == [BLUE]
        assert warnings == ["the SLD has other styles that are not converted: unnamed"]


class TestCategories:
    """Equality rules become one ``match``."""

    def test_plain_categories_make_one_layer(self) -> None:
        layers, warnings = convert(
            rule(polygon(RED), equal("zone", "a")) + rule(polygon(BLUE), equal("zone", "b")),
            zone=str,
        )

        assert layers == [
            {
                "id": "fill-0",
                "type": "fill",
                "source": "data",
                "source-layer": "x",
                "filter": ["in", ["get", "zone"], ["literal", ["a", "b"]]],
                "paint": {"fill-color": ["match", ["get", "zone"], "a", RED, "b", BLUE, BLUE]},
            }
        ]
        assert warnings == []

    @pytest.mark.parametrize(
        ("columns", "source", "labels"),
        [
            ({"line": str}, ["get", "line"], ["227", "1.0"]),
            ({"line": int}, ["get", "line"], [227, 1]),
            ({"line": float}, ["to-string", ["get", "line"]], ["227", "1"]),
            ({}, ["to-string", ["get", "line"]], ["227", "1.0", "1"]),
        ],
    )
    def test_labels_follow_the_column_type(
        self, columns: dict[str, type], source: list[Any], labels: list[Any]
    ) -> None:
        layers, _ = convert(
            rule(line(RED), equal("line", "227")) + rule(line(BLUE), equal("line", "1.0")),
            **columns,
        )

        color = layers[0]["paint"]["line-color"]
        assert color[1] == source
        assert color[2:-1:2] == labels
        assert [type(label) for label in color[2:-1:2]] == [type(label) for label in labels]

    @pytest.mark.parametrize("value", [1, 1.0, "1.0"])
    def test_a_number_matches_a_column_of_unknown_type(self, value: float | str) -> None:
        same = {"layers": convert(rule(line(RED), equal("v", "1.0")))[0]}
        other = {"layers": convert(rule(line(RED), compare("NotEqualTo", "v", "1.0")))[0]}

        assert drawn(same, {"v": value}) == [{"line-color": RED, "line-width": 1}]
        assert drawn(other, {"v": value}) == []
        assert drawn(same, {"v": 2}) == []
        assert drawn(other, {"v": 2}) == [{"line-color": RED, "line-width": 1}]

    def test_a_column_that_the_data_lacks_is_reported(self) -> None:
        _, warnings = convert(rule(line(RED), equal("gone", 1)), other=int)

        assert warnings == [
            "rule '1': the filter tests column 'gone', which the data does not have"
        ]

    def test_an_or_lists_values(self) -> None:
        either = f"<ogc:Or>{equal('zone', 'a')}{equal('zone', 'b')}</ogc:Or>"
        layers, _ = convert(
            rule(line(RED), either) + rule(line(BLUE), equal("zone", "c")), zone=str
        )

        assert layers[0]["paint"]["line-color"] == [
            "match", ["get", "zone"], "a", RED, "b", RED, "c", BLUE, BLUE,
        ]  # fmt: skip

    def test_a_repeated_value_keeps_the_later_rule_on_top(self) -> None:
        style = convert_sld(
            document(
                rule(line(RED), equal("zone", "a"))
                + rule(line(GREY), equal("zone", "b"))
                + rule(line(BLUE), equal("zone", "a"))
            ),
            "x",
        )

        assert [paint["line-color"] for paint in drawn(style, {"zone": "a"})] == [RED, BLUE]

    def test_the_else_rule_is_the_default(self) -> None:
        layers, _ = convert(
            rule(line(RED), equal("zone", "a")) + rule(line(GREY), "else"), zone=str
        )

        assert len(layers) == 1
        assert "filter" not in layers[0]
        assert layers[0]["paint"]["line-color"] == ["match", ["get", "zone"], "a", RED, GREY]

    def test_the_else_rule_does_not_draw_the_features_of_a_lost_rule(self) -> None:
        """No filter can say which features the lost rule selects, so none is drawn as other."""
        like = (
            "<PropertyIsLike><PropertyName>a</PropertyName><Literal>A%</Literal></PropertyIsLike>"
        )
        layers, warnings = convert(
            rule(line(RED), like, scales=(None, 10000))
            + rule(line(BLUE), equal("a", "x"))
            + rule(line(GREY), "else")
        )

        style = {"layers": layers}
        assert [layer["line-color"] for layer in drawn(style, {"a": "Ab"}, 10)] == [GREY]
        assert drawn(style, {"a": "Ab"}, 20) == []
        assert "the else rule is not drawn where the filter of another rule is lost" in warnings

    @pytest.mark.parametrize("columns", [{}, {"a": str}, {"a": float}])
    def test_an_empty_literal_does_not_select_a_null(self, columns: dict[str, type]) -> None:
        for test in (equal("a", ""), compare("NotEqualTo", "a", "")):
            layers, _ = convert(rule(line(RED), test), **columns)

            assert drawn({"layers": layers}, {"a": None}) == []

    def test_the_else_rule_draws_text_in_a_column_of_numbers(self) -> None:
        layers, _ = convert(
            rule(line(RED), compare("GreaterThan", "a", 5)) + rule(line(GREY), "else"), a=str
        )

        for value, color in (("7", RED), ("3", GREY), ("n/a", GREY), ("", GREY), (None, GREY)):
            paint = drawn({"layers": layers}, {"a": value})
            assert [layer["line-color"] for layer in paint] == [color]

    @pytest.mark.parametrize(
        ("number", "label"),
        [("0.00001", "0.00001"), ("1e-7", "1e-7"), ("2.50", "2.5"), ("1.5E22", "1.5e+22")],
    )
    def test_a_decimal_is_compared_as_maplibre_writes_it(self, number: str, label: str) -> None:
        """A single rule compares numbers. The labels of a ``match`` are text."""
        first = rule(line(RED), equal("a", number))
        (alone,), _ = convert(first, a=float)
        (both_rules,), _ = convert(first + rule(line(BLUE), equal("a", 1)), a=float)

        assert alone["filter"] == ["==", ["get", "a"], float(number)]
        assert both_rules["paint"]["line-color"][2::2][:2] == [label, "1"]

    @pytest.mark.parametrize(
        ("kind", "literal", "lossy"),
        [
            (datetime, "2020-01-01T00:00:00Z", True),
            (date, "2020-01-01T00:00:00Z", True),
            (date, "2020-01-01", False),
        ],
    )
    def test_a_filter_on_a_time_is_reported(self, kind: type, literal: str, lossy: bool) -> None:
        _, warnings = convert(rule(line(RED), compare("GreaterThan", "a", literal)), a=kind)

        loss = "rule '1': the filter compares the time in column 'a' as text, and can miss"
        assert warnings == [loss] * lossy

    def test_only_some_classes_have_an_outline(self) -> None:
        outline = css(stroke=GREY, stroke_width=3)
        style = convert_sld(
            document(
                rule(polygon(RED), equal("zone", "a"))
                + rule(polygon(BLUE, outline), equal("zone", "b"))
            ),
            "x",
            columns={"zone": str},
        )

        assert [layer["type"] for layer in style["layers"]] == ["fill", "line"]
        assert style["layers"][1]["filter"] == ["in", ["get", "zone"], ["literal", ["b"]]]
        assert drawn(style, {"zone": "a"}) == [{"fill-color": RED}]

    def test_a_mixed_filter_keeps_its_range(self) -> None:
        layers, warnings = convert(
            rule(line(RED), both(equal("zone", "a"), compare("GreaterThan", "area", 5)))
            + rule(line(BLUE), equal("zone", "a")),
            zone=str,
            area=float,
        )

        assert [layer["filter"] for layer in layers] == [
            [
                "all",
                ["==", ["get", "zone"], "a"],
                ["!=", ["get", "area"], None],
                [">", ["get", "area"], 5],
            ],
            ["==", ["get", "zone"], "a"],
        ]
        assert warnings == []


class TestGraduated:
    """Range rules become one ``step``."""

    @staticmethod
    def half_open(low: object, high: object) -> str:
        return both(compare("GreaterThan", "nbi", low), compare("LessThanOrEqualTo", "nbi", high))

    def test_range_pairs_make_one_step(self) -> None:
        layers, warnings = convert(
            rule(polygon(RED), self.half_open(0, 5)) + rule(polygon(BLUE), self.half_open(5, 9)),
            nbi=int,
        )

        assert [layer["paint"] for layer in layers] == [
            {"fill-color": ["step", ["get", "nbi"], RED, 6, BLUE]}
        ]
        assert layers[0]["filter"] == [
            "all", ["!=", ["get", "nbi"], None], [">", ["get", "nbi"], 0], ["<=", ["get", "nbi"], 9],
        ]  # fmt: skip
        assert warnings == []

    @pytest.mark.parametrize(("value", "color"), [(3.4725, RED), (3.4726, BLUE)])
    def test_a_break_belongs_to_the_class_that_includes_it(self, value: float, color: str) -> None:
        style = convert_sld(
            document(
                rule(polygon(RED), self.half_open(0, 3.4725))
                + rule(polygon(BLUE), self.half_open(3.4725, 9))
            ),
            "x",
            columns={"nbi": float},
        )

        assert len(style["layers"]) == 1
        assert drawn(style, {"nbi": value}) == [{"fill-color": color}]

    def test_between_integers_leaves_no_gap(self) -> None:
        layers, _ = convert(
            rule(polygon(RED), between("nbi", 1, 5)) + rule(polygon(BLUE), between("nbi", 6, 10)),
            nbi=int,
        )

        assert layers[0]["paint"]["fill-color"] == ["step", ["get", "nbi"], RED, 6, BLUE]
        assert layers[0]["filter"][0] == "all"

    @pytest.mark.parametrize("order", [1, -1])
    def test_a_shared_bound_goes_to_the_rule_that_draws_last(self, order: int) -> None:
        rules = [
            rule(polygon(RED), between("nbi", 0, 5)),
            rule(polygon(BLUE), between("nbi", 5, 10)),
        ][::order]
        style = convert_sld(document("".join(rules)), "x", columns={"nbi": float})

        assert len(style["layers"]) == 1
        assert drawn(style, {"nbi": 5}) == [{"fill-color": BLUE if order == 1 else RED}]

    @pytest.mark.parametrize(
        ("first", "second", "layers"),
        [
            (line(RED, 2), line(BLUE, 2), 1),
            (line(RED, 1), line(BLUE, 3), 1),
            (line(RED, 6), line(BLUE, 2), 2),
            (line(RED), line(BLUE, stroke_opacity=0.5), 2),
            (line(RED), line(BLUE, stroke_dasharray="4 2"), 2),
            (line(RED) + line(GREY), line(BLUE), 3),
            (line(RED) + line(GREY, 3), line(BLUE, 2), 3),
            (polygon(RED), polygon(BLUE), 1),
            (polygon(RED), polygon(BLUE, fill_opacity=0.5), 2),
            (polygon(RED, css(stroke=GREY, stroke_width=4)), polygon(BLUE), 3),
            (point("circle", "<Size>4</Size>"), point("circle", "<Size>8</Size>"), 1),
            (point("circle", "<Size>8</Size>"), point("circle", "<Size>4</Size>"), 2),
            (_ring(0.5), point("circle", "<Size>8</Size>"), 2),
            (_ring(1), point("circle", "<Size>9</Size>"), 2),
            (point("circle", "<Size>9</Size>"), _ring(0.5), 2),
            (point("circle", "<Size>9</Size>"), _ring(1), 1),
        ],
    )
    def test_classes_share_a_layer_when_the_later_one_covers_the_shared_bound(
        self, first: str, second: str, layers: int
    ) -> None:
        rules = rule(first, between("nbi", 0, 5)) + rule(second, between("nbi", 5, 10))
        style = {"layers": convert(rules, nbi=float)[0]}

        assert len(style["layers"]) == layers
        assert drawn(style, {"nbi": 5})[-1] == drawn(style, {"nbi": 6})[-1]
        if layers > 1:
            assert drawn(style, {"nbi": 5}) == [
                *drawn(style, {"nbi": 4}),
                *drawn(style, {"nbi": 6}),
            ]

    def test_a_class_with_no_integer_leaves_one_value(self) -> None:
        """MapLibre rejects a ``step`` with no break."""
        (layer,), _ = convert(
            rule(line(RED), self.half_open(0, 0.5)) + rule(line(BLUE), self.half_open(0.5, 5)),
            nbi=int,
        )

        assert layer["paint"]["line-color"] == BLUE

    def test_a_gap_and_a_null_are_not_drawn(self) -> None:
        style = convert_sld(
            document(
                rule(polygon(RED), between("nbi", 0, 1)) + rule(polygon(BLUE), between("nbi", 4, 5))
            ),
            "x",
            columns={"nbi": float},
        )

        assert len(style["layers"]) == 1
        assert [drawn(style, {"nbi": value}) for value in (3, None, -1, 6)] == [[], [], [], []]

    def test_ranges_beside_categories_keep_both(self) -> None:
        layers, warnings = convert(
            rule(polygon(GREY), equal("nbi", 0))
            + rule(polygon(RED), self.half_open(0, 5))
            + rule(polygon(BLUE), compare("GreaterThan", "nbi", 5)),
            nbi=int,
        )

        assert [layer["paint"]["fill-color"] for layer in layers] == [
            GREY,
            ["step", ["get", "nbi"], RED, 6, BLUE],
        ]
        assert warnings == []

    def test_an_unsupported_filter_is_reported(self) -> None:
        like = compare("Like", "name", "a%")
        layers, warnings = convert(rule(line(RED), like) + rule(line(BLUE)))

        assert [layer["paint"]["line-color"] for layer in layers] == [BLUE]
        assert warnings == [
            "rule '1': not drawn, because MapLibre has no expression for PropertyIsLike"
        ]


class TestScales:
    """Scale denominators become zoom ranges."""

    def test_the_largest_denominator_is_the_lowest_zoom(self) -> None:
        # The 2^10 and 2^12 fractions of the 512 px world tile at 0.28 mm per pixel.
        layers, _ = convert(rule(line(RED), scales=(68247.35, 272989.4)))

        assert (layers[0]["minzoom"], layers[0]["maxzoom"]) == (10, 12)

    def test_the_same_classes_at_two_scales_share_two_layers(self) -> None:
        layers, _ = convert(
            "".join(
                rule(line(color, width), equal("zone", zone), scales=scales)
                for zone, color in (("a", RED), ("b", BLUE))
                for width, scales in ((1, (50000, None)), (3, (None, 50000)))
            ),
            zone=str,
        )

        assert [layer["paint"]["line-width"] for layer in layers] == [1, 3]
        assert layers[0]["maxzoom"] == layers[1]["minzoom"]

    def test_the_else_rule_covers_the_zooms_that_the_others_leave(self) -> None:
        style = convert_sld(
            document(
                rule(line(RED), equal("zone", "a"), scales=(50000, None)) + rule(line(GREY), "else")
            ),
            "x",
        )

        colors = [
            [paint["line-color"] for paint in drawn(style, {"zone": "a"}, zoom)] for zoom in (5, 20)
        ]
        assert colors == [[RED], [GREY]]

    def test_a_scale_range_that_no_zoom_shows_is_reported(self) -> None:
        _, warnings = convert(rule(line(RED), scales=(None, 1)) + rule(line(BLUE)))

        assert warnings == ["rule '1': not drawn, because its scale range is outside zoom 0 to 24"]


class TestPaint:
    """Strokes, sizes, and colours survive."""

    def test_mark_stroke_and_diameter(self) -> None:
        mark = (
            "<WellKnownName>circle</WellKnownName>"
            f"<Fill>{css(fill='#ffffff')}</Fill>"
            f"<Stroke>{css(stroke=BLUE, stroke_width=2, stroke_opacity=0.5)}</Stroke>"
        )
        layers, warnings = convert(rule(point(mark, "<Size>10</Size>"), equal("tipo", "A")))

        assert layers[0]["paint"] == {
            "circle-color": "#ffffff",
            "circle-radius": 5,
            "circle-stroke-color": BLUE,
            "circle-stroke-width": 2,
            "circle-stroke-opacity": 0.5,
        }
        assert warnings == []

    def test_a_mark_beside_a_polygon_is_not_drawn_on_its_vertices(self) -> None:
        layers, warnings = convert(rule(polygon(RED) + point("circle"), equal("a", 1)), a=int)

        fill, circle = layers
        points = ["in", ["geometry-type"], ["literal", ["Point", "MultiPoint"]]]
        assert fill["filter"] == ["==", ["get", "a"], 1]
        assert circle["filter"] == ["all", points, ["==", ["get", "a"], 1]]
        assert "PointSymbolizer draws on point features only, and not on lines or polygons" in (
            warnings
        )

    @pytest.mark.parametrize(
        ("body", "geometries", "drawn_types", "losses"),
        [
            (point("circle"), {"Point"}, ["circle"], []),
            (
                point("circle") + polygon(RED),
                {"Point", "Polygon"},
                ["circle", "fill"],
                [MARK, FILL],
            ),
            (polygon(RED), {"Polygon"}, ["fill"], []),
            (point("circle") + line(RED), {"LineString"}, ["line"], [MARK]),
            (polygon(RED) + line(RED), {"LineString"}, ["line"], [FILL]),
            (ALONG, {"Point", "LineString"}, ["symbol"], [LABEL]),
            (polygon(RED), {"Point", "GeometryCollection"}, ["fill"], [FILL]),
            (point("circle"), {"Polygon", "GeometryCollection"}, ["circle"], [MARK]),
            (point("circle"), {"GeometryCollection"}, ["circle"], []),
        ],
    )
    def test_a_layer_fits_the_geometry_of_the_data(
        self, body: str, geometries: set[str], drawn_types: list[str], losses: list[str]
    ) -> None:
        style, warnings = convert_sld(
            document(rule(body)), "x", geometries=geometries, return_warnings=True
        )

        assert [layer["type"] for layer in style["layers"]] == drawn_types
        assert [loss for loss in warnings if loss in {MARK, FILL, LABEL}] == losses
        assert ("filter" in style["layers"][0]) == (drawn_types[0] == "circle" and bool(losses))

    @pytest.mark.parametrize(
        ("body", "geometry", "loss"),
        [
            (point("circle"), "Polygon", "PointSymbolizer draws on point features only"),
            (polygon(RED), "LineString", "PolygonSymbolizer fills polygon features only"),
            (line(RED), "Point", "lines and outlines do not draw on point features"),
            (THICK, "Point", "lines and outlines do not draw on point features"),
            (ALONG, "Point", "a label along a line is not drawn on point features"),
        ],
    )
    def test_a_style_that_fits_no_feature_is_an_error(
        self, body: str, geometry: str, loss: str
    ) -> None:
        with pytest.raises(SLDConverterError, match=loss):
            convert_sld(document(rule(body)), "x", geometries={geometry})

    @pytest.mark.parametrize(("geometry", "lossy"), [("LineString", True), ("Polygon", False)])
    def test_a_thin_outline_on_lines_is_reported(self, geometry: str, lossy: bool) -> None:
        """A fill layer draws a thin outline, and a fill layer draws no line."""
        body = polygon(RED, css(stroke=BLUE)) + line(GREY)
        _, warnings = convert_sld(
            document(rule(body)), "x", geometries={geometry}, return_warnings=True
        )

        assert ("a thin polygon outline is not drawn on lines" in warnings) == lossy

    def test_a_mark_with_only_a_stroke_is_hollow(self) -> None:
        layers, _ = convert(rule(point(f"<Stroke>{css(stroke=BLUE)}</Stroke>")))

        assert layers[0]["paint"]["circle-opacity"] == 0

    def test_a_hairline_outline_needs_no_line_layer(self) -> None:
        layers, _ = convert(rule(polygon(RED, css(stroke=GREY, stroke_width=1))))

        assert [layer["paint"] for layer in layers] == [
            {"fill-color": RED, "fill-outline-color": GREY}
        ]

    def test_an_outline_below_one_pixel_keeps_its_width(self) -> None:
        """The outline of a MapLibre fill is always one pixel wide."""
        layers, _ = convert(rule(polygon(RED, css(stroke=GREY, stroke_width=0.26))))

        assert [layer["paint"] for layer in layers] == [
            {"fill-color": RED},
            {"line-color": GREY, "line-width": 0.26},
        ]

    def test_a_polygon_without_a_fill_is_only_an_outline(self) -> None:
        layers, _ = convert(rule(polygon(None, css(stroke=GREY))))

        assert [(layer["type"], layer["paint"]) for layer in layers] == [
            ("line", {"line-color": GREY, "line-width": 1})
        ]

    def test_dashes_are_measured_in_line_widths(self) -> None:
        dashed = line(RED, 2, stroke_dasharray="6 3", stroke_linecap="round")
        layers, warnings = convert(rule(dashed))

        assert layers[0]["layout"] == {"line-cap": "round"}
        assert layers[0]["paint"]["line-dasharray"] == [3, 1.5]
        assert warnings == []

    def test_a_concatenated_colour_is_read(self) -> None:
        function = (
            '<ogc:Function name="strConcat"><ogc:Literal>#</ogc:Literal>'
            "<ogc:Literal>33a02c</ogc:Literal></ogc:Function>"
        )
        layers, warnings = convert(rule(polygon(function)))

        assert layers[0]["paint"] == {"fill-color": "#33a02c"}
        assert warnings == []

    @pytest.mark.parametrize(
        ("symbolizer", "loss"),
        [
            (
                polygon("<ogc:PropertyName>color</ogc:PropertyName>"),
                "PolygonSymbolizer: fill is computed per feature; the default is used",
            ),
            (
                polygon("reddish"),
                "PolygonSymbolizer: fill 'reddish' is not a hex colour; the default is used",
            ),
            (
                "<PointSymbolizer><Graphic><ExternalGraphic/></Graphic></PointSymbolizer>",
                "PointSymbolizer: ExternalGraphic is not supported",
            ),
            (
                line(RED, 2, stroke_dashoffset=4),
                "LineSymbolizer: stroke-dashoffset is not supported",
            ),
            (
                line(RED).replace("<LineSymbolizer>", '<LineSymbolizer uom="metre">'),
                "LineSymbolizer: sizes in metre are read as pixels",
            ),
            (
                line(RED) + '<VendorOption name="inclusion">legendOnly</VendorOption>',
                "VendorOption 'inclusion' is not supported",
            ),
            (line(RED) + "<RasterSymbolizer/>", "RasterSymbolizer is not supported"),
        ],
    )
    def test_each_loss_is_reported(self, symbolizer: str, loss: str) -> None:
        layers, warnings = convert(rule(symbolizer))

        assert layers
        assert f"rule '1': {loss}" in warnings

    def test_a_hatch_becomes_a_solid_fill_of_its_colour(self) -> None:
        mark = f"<Mark><Stroke>{css(stroke=BLUE)}</Stroke></Mark>"
        hatch = (
            f"<PolygonSymbolizer><Fill><GraphicFill><Graphic>{mark}</Graphic></GraphicFill></Fill>"
            "</PolygonSymbolizer>"
        )
        layers, warnings = convert(rule(hatch))

        assert layers[0]["paint"] == {"fill-color": BLUE}
        assert warnings == ["rule '1': PolygonSymbolizer: GraphicFill is not supported"]


class TestLabels:
    """A TextSymbolizer becomes a ``symbol`` layer."""

    NAME = "<ogc:PropertyName>name</ogc:PropertyName>"

    def test_every_supported_property(self) -> None:
        extra = (
            f"<Font>{css(font_family='Noto Sans', font_size=10, font_weight='normal')}</Font>"
            "<LabelPlacement><PointPlacement>"
            "<AnchorPoint><AnchorPointX>0</AnchorPointX><AnchorPointY>0</AnchorPointY></AnchorPoint>"
            "<Displacement><DisplacementX>5</DisplacementX><DisplacementY>20</DisplacementY>"
            "</Displacement><Rotation>45</Rotation></PointPlacement></LabelPlacement>"
            f"<Halo><Radius>2</Radius><Fill>{css(fill='#ffffff')}</Fill></Halo>"
            f"<Fill>{css(fill='#333333', fill_opacity=0.5)}</Fill>"
        )
        layers, warnings = convert(rule(text(self.NAME, extra)))

        assert layers[0]["type"] == "symbol"
        assert layers[0]["layout"] == {
            "text-field": ["get", "name"],
            "text-font": ["Noto Sans Regular"],
            "text-anchor": "bottom-left",
            "text-offset": [0.5, -2],
            "text-rotate": 45,
            "text-size": 10,
        }
        assert layers[0]["paint"] == {
            "text-color": "#333333",
            "text-opacity": 0.5,
            "text-halo-color": "#ffffff",
            "text-halo-width": 2,
        }
        assert warnings == []

    def test_defaults(self) -> None:
        layers, warnings = convert(rule(text(self.NAME)))

        assert layers[0]["layout"]["text-anchor"] == "left"
        assert layers[0]["layout"]["text-size"] == 12
        assert layers[0]["paint"] == {"text-color": "#000000"}
        assert warnings == []

    @pytest.mark.parametrize(
        ("placement", "anchor"),
        [
            ("<PointPlacement/>", "left"),
            (
                "<PointPlacement><AnchorPoint><AnchorPointX>0.5</AnchorPointX></AnchorPoint>"
                "</PointPlacement>",
                "center",
            ),
            ("<LinePlacement/>", "center"),
        ],
    )
    def test_the_default_anchor_is_that_of_geoserver(self, placement: str, anchor: str) -> None:
        layers, _ = convert(rule(text(self.NAME, f"<LabelPlacement>{placement}</LabelPlacement>")))

        assert layers[0]["layout"]["text-anchor"] == anchor

    def test_a_label_along_a_line(self) -> None:
        extra = "<LabelPlacement><LinePlacement/></LabelPlacement>"
        layers, _ = convert(rule(text(self.NAME, extra)))

        assert layers[0]["layout"]["symbol-placement"] == "line"

    def test_mixed_text_and_columns(self) -> None:
        label = f"{self.NAME} (<ogc:PropertyName>code</ogc:PropertyName>)"
        layers, _ = convert(rule(text(label)))

        assert layers[0]["layout"]["text-field"] == [
            "concat", ["get", "name"], " (", ["get", "code"], ")",
        ]  # fmt: skip

    def test_a_label_keeps_the_filter_of_its_rule(self) -> None:
        layers, _ = convert(rule(line(RED) + text(self.NAME), equal("zone", "a")), zone=str)

        assert layers[1]["type"] == "symbol"
        assert layers[1]["filter"] == ["==", ["get", "zone"], "a"]

    def test_a_computed_label_is_reported(self) -> None:
        function = f'<ogc:Function name="strTrim">{self.NAME}</ogc:Function>'
        layers, warnings = convert(rule(line(RED) + text(function)))

        assert [layer["type"] for layer in layers] == ["line"]
        assert warnings == [
            "rule '1': TextSymbolizer: the label is not drawn, because it uses Function 'strTrim'"
        ]

    def test_a_replaced_font_is_reported(self) -> None:
        font = f"<Font>{css(font_family='Arial', font_weight='bold')}</Font>"
        _, warnings = convert(rule(text(self.NAME, font)))

        assert warnings == [
            "rule '1': TextSymbolizer: font 'Arial bold' is drawn as Noto Sans Regular"
        ]

    def test_only_a_style_with_labels_names_a_glyph_server(self) -> None:
        with_label = convert_sld(document(rule(text(self.NAME))), "x")
        without = convert_sld(document(rule(line(RED))), "x")

        assert with_label["glyphs"].endswith("/{fontstack}/{range}.pbf")
        assert "glyphs" not in without


class TestDocuments:
    """Whole documents that are broken, empty, or in SLD 1.1."""

    @pytest.mark.parametrize("filtered", [True, False])
    def test_a_filter_on_the_whole_layer_is_reported(self, filtered: bool) -> None:
        test = f"<ogc:Filter>{equal('a', 1)}</ogc:Filter>" * filtered
        sld = document(rule(line(RED))).replace(
            "<UserStyle>",
            f"<LayerFeatureConstraints><FeatureTypeConstraint>{test}</FeatureTypeConstraint>"
            "</LayerFeatureConstraints><UserStyle>",
        )
        _, warnings = convert_sld(sld, "x", return_warnings=True)

        assert warnings == ["the filter in LayerFeatureConstraints is not supported"] * filtered

    @pytest.mark.parametrize("sld", ["not valid xml", b"\xff\xfe\x00"])
    def test_invalid_xml(self, sld: str | bytes) -> None:
        with pytest.raises(SLDConverterError, match="Invalid SLD XML"):
            convert_sld(sld, "x")

    def test_no_rules(self) -> None:
        with pytest.raises(SLDConverterError, match="No rules"):
            convert_sld('<StyledLayerDescriptor xmlns="http://www.opengis.net/sld"/>', "x")

    def test_nothing_to_draw_names_the_losses(self) -> None:
        with pytest.raises(SLDConverterError, match="RasterSymbolizer is not supported"):
            convert(rule("<RasterSymbolizer/>"))

    def test_sld_1_1(self) -> None:
        sld = """<StyledLayerDescriptor xmlns="http://www.opengis.net/sld" version="1.1.0"
            xmlns:se="http://www.opengis.net/se" xmlns:ogc="http://www.opengis.net/ogc">
          <NamedLayer><se:Name>ws:roads</se:Name><UserStyle><se:FeatureTypeStyle><se:Rule>
            <se:PolygonSymbolizer><se:Fill>
              <se:SvgParameter name="fill">#00ff00</se:SvgParameter>
            </se:Fill></se:PolygonSymbolizer>
          </se:Rule></se:FeatureTypeStyle></UserStyle></NamedLayer></StyledLayerDescriptor>"""
        style = convert_sld(sld, "x")

        assert style["name"] == "roads"
        assert style["layers"][0]["paint"] == {"fill-color": "#00ff00"}

    def test_the_declared_encoding_is_read(self) -> None:
        sld = '<?xml version="1.0" encoding="ISO-8859-1"?>' + document(
            rule(line(RED), equal("uso", "año"))
        )
        style = convert_sld(sld.encode("latin-1"), "x", columns={"uso": str})

        assert style["layers"][0]["filter"] == ["==", ["get", "uso"], "año"]
