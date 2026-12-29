"""Tests for the check of the CRS and the location of a WFS download."""

from __future__ import annotations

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
    same_crs,
    transform_box,
)

pytestmark = pytest.mark.unit

WGS84 = CRS.from_epsg(4326)
MOLDOVA: Box = (26.6, 45.4, 30.2, 48.5)


def _layer(bbox: Box | None = MOLDOVA, crs: list[str] | None = None) -> LayerInfo:
    return LayerInfo(name="a:places", typename="a:places", bbox=bbox, crs_list=crs or [])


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
    assert check_placement(_layer(box), WGS84, Placement(WGS84, data)) == "verified"

    assume(data[0] >= -90 and data[2] <= 90)
    assume(fit(_turned(data), box) < 0.5)
    with pytest.raises(MisplacedLayerError, match="latitude and longitude swapped"):
        check_placement(_layer(box), WGS84, Placement(WGS84, _turned(data)))


def test_a_projected_extent_is_compared_in_lon_lat() -> None:
    moldref = CRS.from_epsg(4026)
    found = Placement(moldref, transform_box((28.0, 47.0, 28.5, 47.5), WGS84, moldref))

    assert check_placement(_layer(), moldref, found) == "verified"


def test_degrees_with_a_projected_label_fail() -> None:
    found = Placement(CRS.from_epsg(4026), (28.0, 47.0, 28.5, 47.5))

    with pytest.raises(MisplacedLayerError, match="do not fit its CRS"):
        check_placement(_layer(), CRS.from_epsg(4026), found)


def test_a_guessed_crs_that_moves_the_layer_fails() -> None:
    swiss = CRS.from_epsg(2056)
    chur = transform_box((9.4, 46.7, 9.7, 46.9), WGS84, swiss)
    layer = _layer((8.6, 46.1, 10.5, 47.1), ["EPSG:2056"])

    assert check_placement(layer, swiss, Placement(swiss, chur)) == "verified"
    with pytest.raises(MisplacedLayerError, match="came back in EPSG:3035"):
        check_placement(layer, swiss, Placement(CRS.from_epsg(3035), chur))


def test_a_server_that_advertises_swapped_bounds_does_not_fail_correct_data() -> None:
    """The area of use of the default CRS is a second witness."""
    layer = _layer(_turned(MOLDOVA), ["EPSG:4026"])

    assert check_placement(layer, WGS84, Placement(WGS84, (28.0, 47.0, 28.5, 47.5))) == "verified"


@pytest.mark.parametrize("bounds", [None, (28.0, 47.0, 28.5, 47.5)])
def test_a_layer_without_an_advertised_extent_is_unverified(bounds: Box | None) -> None:
    assert check_placement(_layer(None), WGS84, Placement(WGS84, bounds)) == "unverified"


def test_crs84_and_epsg_4326_are_the_same_in_xy_order() -> None:
    crs84 = CRS.from_user_input("OGC:CRS84")

    assert crs_label(crs84) == "OGC:CRS84"
    assert same_crs(crs84, WGS84)
    assert not same_crs(WGS84, CRS.from_epsg(3857))
