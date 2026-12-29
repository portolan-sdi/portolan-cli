"""Tests for the check of the CRS and the location of a WFS download."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import assume, example, given
from hypothesis import strategies as st
from pyproj import CRS

from portolan_cli.extract.wfs.discovery import LayerInfo
from portolan_cli.extract.wfs.placement import (
    Box,
    MisplacedLayerError,
    Placement,
    check_placement,
    crs_label,
    fit,
    parse_crs,
    rows_outside,
    same_crs,
    transform_box,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

WGS84 = CRS.from_epsg(4326)
MOLDOVA: Box = (26.6, 45.4, 30.2, 48.5)


def _layer(bbox: Box | None = MOLDOVA, crs: list[str] | None = None) -> LayerInfo:
    return LayerInfo(name="a:places", typename="a:places", bbox=bbox, crs_list=crs or [])


def _check(
    layer: LayerInfo,
    requested: CRS | None,
    found: Placement,
    declared: str | None = None,
) -> str:
    return check_placement(layer, requested, found, lambda: declared)[0]


def _turned(box: Box) -> Box:
    return (box[1], box[0], box[3], box[2])


@st.composite
def _extents(draw: st.DrawFn) -> tuple[Box, Box]:
    """Return the extent of a layer, and an extent of data inside it."""
    west, south = draw(st.floats(-170, 160)), draw(st.floats(-80, 70))
    width, height = draw(st.floats(0.01, 10)), draw(st.floats(0.01, 10))
    box = (west, south, west + width, south + height)
    x = sorted(draw(st.tuples(st.floats(0, 1), st.floats(0, 1))))
    y = sorted(draw(st.tuples(st.floats(0, 1), st.floats(0, 1))))
    return box, (
        west + x[0] * width,
        south + y[0] * height,
        west + x[1] * width,
        south + y[1] * height,
    )


@given(_extents())
@example((MOLDOVA, MOLDOVA))
@example((MOLDOVA, (28.0, 47.0, 28.0, 47.0)))
def test_data_inside_the_layer_is_verified_and_its_transpose_is_not(
    extents: tuple[Box, Box],
) -> None:
    box, data = extents
    ambiguous = fit(_turned(data), box) >= 0.9
    expected = "unverified" if ambiguous else "verified"
    assert _check(_layer(box), WGS84, Placement(WGS84, data)) == expected

    assume(data[0] >= -90 and data[2] <= 90)
    assume(fit(_turned(data), box) < 0.5)
    with pytest.raises(MisplacedLayerError, match="latitude and longitude swapped"):
        _check(_layer(box), WGS84, Placement(WGS84, _turned(data)))


def test_a_projected_extent_is_compared_in_lon_lat() -> None:
    moldref = CRS.from_epsg(4026)
    found = Placement(moldref, transform_box((28.0, 47.0, 28.5, 47.5), WGS84, moldref))

    assert _check(_layer(), moldref, found) == "verified"


def test_degrees_with_a_projected_label_fail() -> None:
    found = Placement(CRS.from_epsg(4026), (28.0, 47.0, 28.5, 47.5))

    with pytest.raises(MisplacedLayerError, match="do not fit its CRS"):
        _check(_layer(), CRS.from_epsg(4026), found)


def test_a_guessed_crs_that_moves_the_layer_fails() -> None:
    swiss = CRS.from_epsg(2056)
    chur = transform_box((9.4, 46.7, 9.7, 46.9), WGS84, swiss)
    layer = _layer((8.6, 46.1, 10.5, 47.1), ["EPSG:2056"])

    assert _check(layer, swiss, Placement(swiss, chur)) == "verified"
    with pytest.raises(MisplacedLayerError, match="came back in EPSG:3035"):
        _check(layer, swiss, Placement(CRS.from_epsg(3035), chur))


def test_a_crs_area_of_use_is_not_an_advertised_extent() -> None:
    utm = CRS.from_epsg(25833)
    wide = Placement(utm, transform_box((4.0, 58.0, 31.0, 71.0), WGS84, utm))

    assert _check(_layer(None, ["EPSG:25833"]), utm, wide) == "unverified"


def test_a_server_that_advertises_swapped_bounds_does_not_fail_correct_data() -> None:
    """The area of use of the default CRS is a second witness."""
    layer = _layer(_turned(MOLDOVA), ["EPSG:4026"])

    assert _check(layer, WGS84, Placement(WGS84, (28.0, 47.0, 28.5, 47.5))) == "verified"


@pytest.mark.parametrize("bounds", [None, (28.0, 47.0, 28.5, 47.5)])
def test_a_layer_without_an_advertised_extent_is_unverified(bounds: Box | None) -> None:
    assert _check(_layer(None), WGS84, Placement(WGS84, bounds)) == "unverified"


def test_a_declared_crs_without_an_advertised_extent_is_not_a_failure() -> None:
    swiss = CRS.from_epsg(2056)
    found = Placement(swiss, transform_box((9.4, 46.7, 9.7, 46.9), WGS84, swiss))

    assert _check(_layer(None), WGS84, found, "urn:ogc:def:crs:EPSG::2056") == "unverified"
    with pytest.raises(MisplacedLayerError, match="declares no CRS and no extent"):
        _check(_layer(None), WGS84, found)


def test_rows_outside_a_box_that_crosses_the_antimeridian(tmp_path: Path) -> None:
    path = tmp_path / "fiji.parquet"
    boxes = [
        {"xmin": x, "ymin": -15.0, "xmax": x, "ymax": -15.0} for x in (175.0, -175.0, 120.0, -90.0)
    ]
    pq.write_table(pa.table({"bbox": boxes}), path)

    assert rows_outside(path, (170.0, -20.0, -170.0, -10.0), 1.0) == 2
    assert rows_outside(path, (100.0, -20.0, 180.0, -10.0), 0.0) == 2


@pytest.mark.parametrize("name", ["CRS:84", "http://www.opengis.net/gml/srs/epsg.xml#4326"])
def test_parse_crs_reads_the_names_that_servers_use(name: str) -> None:
    found = parse_crs(name)

    assert found is not None
    assert same_crs(found, WGS84)
    assert parse_crs("EPSG4326-typo") is None


def test_crs84_and_epsg_4326_are_the_same_in_xy_order() -> None:
    crs84 = CRS.from_user_input("OGC:CRS84")

    assert crs_label(crs84) == "OGC:CRS84"
    assert same_crs(crs84, WGS84)
    assert not same_crs(WGS84, CRS.from_epsg(3857))


def test_a_single_point_in_a_projected_crs_has_a_place() -> None:
    mercator = CRS.from_epsg(3857)
    point = Placement(mercator, (3116945.0, 5942074.0, 3116945.0, 5942074.0))

    assert _check(_layer((27.0, 46.0, 29.0, 48.0)), mercator, point) == "verified"


WORLD = (-180.0, -90.0, 180.0, 90.0)


@pytest.mark.parametrize("swapped", [False, True])
def test_a_world_wide_extent_does_not_verify_the_axis_order(swapped: bool) -> None:
    data = _turned(MOLDOVA) if swapped else MOLDOVA
    outcome, warning = check_placement(_layer(WORLD), WGS84, Placement(WGS84, data), lambda: None)

    assert outcome == "unverified"
    assert "latitude and longitude swapped" in (warning or "")


def test_a_regional_default_crs_catches_a_swap_that_a_world_wide_extent_hides() -> None:
    layer = _layer(WORLD, ["EPSG:4026"])

    assert _check(layer, WGS84, Placement(WGS84, MOLDOVA)) == "verified"
    with pytest.raises(MisplacedLayerError, match="latitude and longitude swapped"):
        _check(layer, WGS84, Placement(WGS84, _turned(MOLDOVA)))


def test_world_wide_data_verifies_against_a_world_wide_extent() -> None:
    assert (
        _check(_layer(WORLD), WGS84, Placement(WGS84, (-179.0, -56.0, 179.0, 83.0))) == "verified"
    )


def test_one_misplaced_row_gives_both_boxes() -> None:
    outcome, warning = check_placement(
        _layer((27.0, 46.0, 29.0, 48.0)),
        WGS84,
        Placement(WGS84, (0.0, 0.0, 28.0, 47.0)),
        lambda: None,
    )

    assert outcome == "outside_extent"
    assert "The data is in (0, 0, 28, 47)" in (warning or "")
    assert "the server advertises (27, 46, 29, 48)" in (warning or "")
