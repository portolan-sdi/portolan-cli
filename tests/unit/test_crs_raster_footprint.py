"""The WGS84 footprint of a raster at the edge of the globe or of its projection."""

from __future__ import annotations

import math

import numpy as np
import pytest
from hypothesis import assume, example, given
from hypothesis import strategies as st
from pyproj import Transformer

from portolan_cli.crs import transform_bbox_to_wgs84
from portolan_core.errors import CRSMismatchError, CRSTransformError

pytestmark = pytest.mark.unit

MOLLWEIDE = "ESRI:54009"
SINUSOIDAL = "ESRI:54008"
EQUAL_EARTH_PACIFIC = "EPSG:8859"
WEB_MERCATOR = "EPSG:3857"

_ROTATED_POLE = (
    'GEOGCRS["rotated",BASEGEOGCRS["WGS 84",DATUM["World Geodetic System 1984",'
    'ELLIPSOID["WGS 84",6378137,298.257223563]]],DERIVINGCONVERSION["pole",'
    'METHOD["Pole rotation (GRIB convention)"],'
    'PARAMETER["Latitude of the southern pole (GRIB convention)",{south_pole_lat},'
    'ANGLEUNIT["degree",0.0174532925199433]],'
    'PARAMETER["Longitude of the southern pole (GRIB convention)",0,'
    'ANGLEUNIT["degree",0.0174532925199433]],'
    'PARAMETER["Axis rotation (GRIB convention)",{axis_rotation},'
    'ANGLEUNIT["degree",0.0174532925199433]]],CS[ellipsoidal,2],'
    'AXIS["longitude",east],AXIS["latitude",north],'
    'ANGLEUNIT["degree",0.0174532925199433]]'
)

#: The real 43202-column grid of Zenodo record 18429133.
CELL = 360.0167 / 43202
GRID = (-180.0079, 87.0, -180.0079 + 360.0167, 90.0)


@pytest.mark.parametrize("crs", ["EPSG:4326", None, "EPSG:4269", "EPSG:4258"])
def test_a_grid_one_cell_past_the_globe_snaps_to_it(crs: str | None) -> None:
    bbox = transform_bbox_to_wgs84(GRID, crs, cell_size=(CELL, CELL))

    assert bbox == pytest.approx((-180.0, 87.0, 180.0, 90.0), abs=1e-9)


@pytest.mark.parametrize(
    ("bbox", "cell"),
    [
        (GRID, None),
        ((-180.0, -90.0, 180.0 + 2 * CELL, 90.0), CELL),
        # One pixel of 500 km: the overshoot is under a cell, but the cell is in metres.
        ((0.0, 0.0, 500_000.0, 500_000.0), 500_000.0),
        ((-400.0, 0.0, -100.0, 60.0), 30.0),
        ((500_000.0, 4_400_000.0, 500_100.0, 4_400_100.0), 1.0),
        # Not global, so data past a pole has the wrong CRS.
        ((0.0, 0.0, 181.0, 91.0), 1.0),
        ((0.0, 80.0, 10.0, 91.0), 1.0),
    ],
)
def test_coordinates_out_of_range_still_fail(
    bbox: tuple[float, float, float, float], cell: float | None
) -> None:
    with pytest.raises(CRSMismatchError):
        transform_bbox_to_wgs84(bbox, "EPSG:4326", cell_size=None if cell is None else (cell, cell))


@given(
    cell=st.floats(1e-4, 5.0),
    past=st.tuples(*[st.floats(0.0, 1.0)] * 4),
)
@example(cell=5.0, past=(1.0, 1.0, 1.0, 1.0))
def test_an_overshoot_within_a_cell_gives_the_globe(
    cell: float, past: tuple[float, float, float, float]
) -> None:
    west, south, east, north = (share * cell for share in past)
    grid = (-180.0 - west, -90.0 - south, 180.0 + east, 90.0 + north)

    assert transform_bbox_to_wgs84(grid, "EPSG:4326", cell_size=(cell, cell)) == (
        -180.0,
        -90.0,
        180.0,
        90.0,
    )


def test_a_pole_to_pole_strip_snaps_its_latitude() -> None:
    strip = (0.0, -90.5, 10.0, 90.5)

    assert transform_bbox_to_wgs84(strip, "EPSG:4326", cell_size=(1.0, 1.0)) == (0, -90, 10, 90)


@given(
    cell=st.floats(1e-3, 5.0),
    past=st.floats(0.01, 1.5),
    gap=st.floats(1.6, 1e4),
    high=st.booleans(),
)
@example(cell=1.0, past=1.0, gap=90.0, high=True)
def test_a_grid_that_is_not_global_gets_no_tolerance_in_latitude(
    cell: float, past: float, gap: float, high: bool
) -> None:
    """The grid passes one pole and stops short of the other one by over 1.5 cells."""
    assume(gap * cell < 180.0)
    south, north = -90.0 + gap * cell, 90.0 + past * cell
    if not high:
        south, north = -north, -south

    with pytest.raises(CRSMismatchError):
        transform_bbox_to_wgs84((0.0, south, 10.0, north), "EPSG:4326", cell_size=(cell, cell))


@given(cell=st.floats(1e-4, 5.0), extra=st.floats(1.6, 1e6))
def test_an_overshoot_past_the_tolerance_fails(cell: float, extra: float) -> None:
    with pytest.raises(CRSMismatchError):
        transform_bbox_to_wgs84(
            (-180.0, -90.0, 180.0 + cell * extra, 90.0), "EPSG:4326", cell_size=(cell, cell)
        )


@pytest.mark.parametrize(
    ("bbox", "crs", "expected"),
    [
        # The corners of a global Mollweide or sinusoidal grid are not on the globe.
        ((-18_041_000, -9_000_000, 18_041_000, 9_000_000), MOLLWEIDE, (-180, -89.0914, 180, 89.0914)),
        ((-20_037_508.4, -6e6, 20_037_508.4, 6e6), SINUSOIDAL, (-180, -54.1265, 180, 54.1265)),
        ((-17_243_959, -8_392_927, 17_243_959, 8_392_927), EQUAL_EARTH_PACIFIC, (-180, -90, 180, 90)),
        # Edge tiles, cut by the domain edge at longitude -180.
        ((-18_041_000, 0, -17_041_000, 1_000_000), MOLLWEIDE, (-180, 0, -170.0312, 8.0980)),
        ((-18_041_000, 5e6, -10_041_000, 9e6), MOLLWEIDE, (-180, 41.8942, -120.3730, 66.7216)),
        # A tile over the pole holds every longitude. A tile beside it does not.
        ((-1e6, 8e6, 1e6, 9.1e6), MOLLWEIDE, (-180, 72.7715, 180, 90)),
        ((0, 8e6, 9e6, 9.1e6), MOLLWEIDE, (0, 72.7715, 180, 90)),
        # Equal Earth draws the pole as a line, so a polar tile keeps its own longitudes.
        ((-1e6, 8e6, 1e6, 8.5e6), "EPSG:8857", (-17.62, 75.3362, 17.62, 90)),
        # One corner of this MODIS tile is outside the domain.
        ((-18_903_158.5, 1_111_950.5, -17_791_208, 2_223_901), SINUSOIDAL, (-180, 10.0551, -162.2977, 20.1042)),
        # Both poles are inside, and neither falls on a sample.
        ((-12_752_000,) * 2 + (12_752_000,) * 2, "+proj=laea +lat_0=20 +datum=WGS84", (-180, -90, 180, 90)),
        ((-20.1e6, -10.1e6, 19.5e6, 10.1e6), SINUSOIDAL, (-180, -90, 180, 90)),
        # Polar grids stay on the globe, so they take the edge path.
        ((-3e6, -3e6, 3e6, 3e6), "EPSG:3031", (-180, -90, 180, -52.3171)),
        ((1e5, 1e5, 3e6, 3e6), "EPSG:3031", (1.9092, -88.6985, 88.0908, -52.3171)),
        # The pole is a corner, so it has no longitude of its own.
        ((0, 0, 100_000, 100_000), "EPSG:3413", (45, 88.6946, 135, 90)),
        # The south edge passes the pole at 7 km, and the far corner is outside the domain.
        ((-9.1e6, 7e3, 9.4e6, 9.4e6), "EPSG:6931", (90.0427, -90, -90.0441, 89.9373)),
        # The corners of an EASE-Grid 2.0 hemisphere pass the far pole.
        ((-9.1e6, -9.1e6, 9.1e6, 9.1e6), "EPSG:6931", (-180, -90, 180, 90)),
        # Web Mercator repeats the globe, so a raster can cross the antimeridian.
        ((19_000_000, 0, 21_000_000, 1_000_000), WEB_MERCATOR, (170.6801, 0, -171.3536, 8.9466)),
    ],
)  # fmt: skip
def test_projected_footprint(
    bbox: tuple[float, float, float, float],
    crs: str,
    expected: tuple[float, float, float, float],
) -> None:
    assert transform_bbox_to_wgs84(bbox, crs) == pytest.approx(expected, abs=2e-2)


@pytest.mark.parametrize("side", [100.0, 1_000.0, 10_000.0])
def test_a_datum_with_several_shifts_stays_in_the_domain(side: float) -> None:
    """PROJ can pick one NAD27 shift for the way out and another for the way back."""
    x, y = 490_000.0, 5_455_000.0

    west, south, east, north = transform_bbox_to_wgs84((x, y, x + side, y + side), "EPSG:26710")

    assert -123.2 < west < east < -122.9
    assert 49.2 < south < north < 49.4


def _corners_as_lon_lat(
    bbox: tuple[float, float, float, float], crs: str
) -> tuple[list[float], list[float]]:
    minx, miny, maxx, maxy = bbox
    to_wgs84 = Transformer.from_crs(crs, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs84.transform([minx, maxx, maxx, minx], [miny, miny, maxy, maxy])
    return list(lon), list(lat)


@given(
    lon=st.floats(-75.5, -74.5),
    lat=st.floats(-80.0, 80.0),
    width=st.just(0.0) | st.floats(1e-3, 200.0),
    height=st.just(0.0) | st.floats(1e-3, 200.0),
    crs=st.sampled_from(
        [
            "EPSG:3857",
            "EPSG:32618",
            "EPSG:3035",
            "EPSG:6931",
            "EPSG:6932",
            "EPSG:6933",
            "EPSG:8857",
            MOLLWEIDE,
        ]
    ),
)
# PROJ is 1.8 mm off on the way back here.
@example(lon=-75.0, lat=-21.8, width=1.0, height=1.0, crs="EPSG:6932")
def test_a_small_projected_bbox_holds_its_corners(
    lon: float, lat: float, width: float, height: float, crs: str
) -> None:
    x, y = Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform(lon, lat)
    source = (x, y, x + width, y + height)

    west, south, east, north = transform_bbox_to_wgs84(source, crs)

    # An edge of 200 metres bows by less than 1e-5 degrees.
    lons, lats = _corners_as_lon_lat(source, crs)
    assert (west, east) == pytest.approx((min(lons), max(lons)), abs=1e-5)
    assert (south, north) == pytest.approx((min(lats), max(lats)), abs=1e-5)


def test_a_point_in_web_mercator_is_a_point_on_the_globe() -> None:
    x, y = 3_116_945.0, 5_942_074.0

    bbox = transform_bbox_to_wgs84((x, y, x, y), WEB_MERCATOR)

    assert bbox == pytest.approx((28.0, 47.0, 28.0, 47.0), abs=2e-2)
    assert bbox[0] == bbox[2]
    assert bbox[1] == bbox[3]


#: Half the world in x, in metres, and a height that stays on the globe.
WHOLE_WORLDS = [("EPSG:6933", 17_367_530.4451615, 7e6), (WEB_MERCATOR, 20_037_508.342789244, 2e7)]


@given(
    world=st.sampled_from(WHOLE_WORLDS),
    south=st.floats(-1.0, -0.01),
    north=st.floats(0.01, 1.0),
    past=st.just(0.0) | st.floats(0.0, 30_000.0),
)
def test_a_projected_grid_of_the_whole_world_holds_every_longitude(
    world: tuple[str, float, float], south: float, north: float, past: float
) -> None:
    crs, half, top = world

    bbox = transform_bbox_to_wgs84((-half - past, south * top, half + past, north * top), crs)

    assert (bbox[0], bbox[2]) == (-180.0, 180.0)
    assert bbox[1] < 0 < bbox[3]


GEOGRAPHIC = ["EPSG:4326", "EPSG:4269", "EPSG:4258", "EPSG:4167", "EPSG:4283"]


@pytest.mark.parametrize("crs", GEOGRAPHIC)
@pytest.mark.parametrize(
    ("west", "east", "expected"),
    [
        (0.0, 360.0, (-180.0, 180.0)),
        # Half a cell off, and one meridian twice.
        (-0.5, 359.5, (-180.0, 180.0)),
        (-0.5, 360.5, (-180.0, 180.0)),
        (-179.5, 180.5, (-180.0, 180.0)),
        (-180.5, 179.5, (-180.0, 180.0)),
        (200.0, 300.0, (-160.0, -60.0)),
        (180.0, 360.0, (-180.0, 0.0)),
        (100.0, 260.0, (100.0, -100.0)),
        (175.0, 181.0, (175.0, -179.0)),
        # A grid can count from any turn.
        (300.0, 380.0, (-60.0, 20.0)),
        (360.0, 370.0, (0.0, 10.0)),
        (540.0, 720.0, (-180.0, 0.0)),
        (-190.0, -170.0, (170.0, -170.0)),
        (-360.0, -190.0, (0.0, 170.0)),
        (10.0, 370.0, (-180.0, 180.0)),
        (74.12, 434.12, (-180.0, 180.0)),
        (-200.0, 160.0, (-180.0, 180.0)),
    ],
)
def test_longitudes_past_180_wrap(
    crs: str, west: float, east: float, expected: tuple[float, float]
) -> None:
    bbox = transform_bbox_to_wgs84((west, -60.0, east, 70.0), crs, cell_size=(1.0, 1.0))

    assert bbox == pytest.approx((expected[0], -60.0, expected[1], 70.0), abs=1e-4)


@pytest.mark.parametrize("crs", GEOGRAPHIC)
@pytest.mark.parametrize(
    "bbox",
    [
        (0.0, -10.0, 400.0, 10.0),
        (200.0, 60.0, 210.0, 113.0),
        (-179.0, 0.0, 200.0, 10.0),
        (-370.0, 0.0, -350.0, 10.0),
        (710.0, 0.0, 730.0, 10.0),
    ],
)
def test_coordinates_that_are_no_longitudes_or_latitudes_fail(
    crs: str, bbox: tuple[float, float, float, float]
) -> None:
    with pytest.raises(CRSMismatchError):
        transform_bbox_to_wgs84(bbox, crs, cell_size=(1.0, 1.0))


@given(
    crs=st.sampled_from(["EPSG:4326", "EPSG:4269"]),
    west=st.floats(-360.0, 719.0),
    columns=st.integers(1, 720),
    cell=st.floats(1e-3, 5.0),
    south=st.floats(-90.0, 80.0),
)
@example(crs="EPSG:4326", west=0.0, columns=43_200, cell=360.0 / 43_200, south=-90.0)
# A file can hold a rounded cell size, so the grid ends a little short of 360.
@example(crs="EPSG:4269", west=0.0, columns=719, cell=0.5006954102920, south=-90.0)
def test_the_wrapped_bbox_holds_every_cell(
    crs: str, west: float, columns: int, cell: float, south: float
) -> None:
    assume(columns * cell <= 360.0 and west + columns * cell <= 720.0)
    source = (west, south, west + columns * cell, south + 10.0)

    left, bottom, right, top = transform_bbox_to_wgs84(source, crs, cell_size=(cell, cell))

    assert -180.0 <= left <= 180.0
    assert -180.0 <= right <= 180.0
    assert (bottom, top) == pytest.approx((south, south + 10.0), abs=1e-4)
    width = right - left if right >= left else right - left + 360.0
    for column in {0, columns // 3, columns // 2, columns - 1}:
        past = (west + (column + 0.5) * cell - left) % 360.0
        assert past <= width + 1e-4


@given(west=st.floats(100.0, 179.0), width=st.floats(82.0, 170.0))
def test_a_nad83_bbox_past_180_crosses_the_antimeridian(west: float, width: float) -> None:
    bbox = transform_bbox_to_wgs84((west, 10.0, west + width, 20.0), "EPSG:4269")

    assert bbox == pytest.approx((west, 10.0, west + width - 360.0, 20.0), abs=1e-3)


def test_a_nad83_bbox_past_the_pole_fails() -> None:
    with pytest.raises(CRSMismatchError):
        transform_bbox_to_wgs84((-100.0, 60.0, -90.0, 113.0), "EPSG:4269")


@pytest.mark.parametrize(
    ("start", "rotation"), [(-22.75, 0), (337.25, 0), (157.25, 180), (-202.75, 180)]
)
def test_a_rotated_pole_grid_over_the_pole_holds_it(start: float, rotation: int) -> None:
    """An Arctic climate model grid. Its own longitudes can start below 0 or run to 360."""
    rotated = _ROTATED_POLE.format(south_pole_lat=-6.55, axis_rotation=rotation)

    bbox = transform_bbox_to_wgs84((start, -22.75, start + 45.5, 22.75), rotated)

    assert bbox == pytest.approx((-180.0, 53.2, 180.0, 90.0), abs=0.1)


@pytest.mark.parametrize("start", [-22.75, 337.25])
def test_an_edge_beside_a_rotated_pole_takes_the_closest_point(start: float) -> None:
    rotated = _ROTATED_POLE.format(south_pole_lat=0, axis_rotation=0)
    _west, _south, _east, north = transform_bbox_to_wgs84((start, 0.05, start + 45.5, 20), rotated)

    assert north == pytest.approx(89.95, abs=1e-4)


def test_a_global_rotated_pole_grid_holds_both_poles() -> None:
    """One pole is on the ±180 seam of the grid."""
    rotated = _ROTATED_POLE.format(south_pole_lat=-6.55, axis_rotation=0)

    bbox = transform_bbox_to_wgs84((-180.0, -90.0, 180.0, 90.0), rotated)

    assert bbox == (-180.0, -90.0, 180.0, 90.0)


def test_a_bbox_wholly_outside_the_domain_fails() -> None:
    with pytest.raises(CRSTransformError, match="outside the domain"):
        transform_bbox_to_wgs84((-18_041_000, 8e6, -17_041_000, 9e6), MOLLWEIDE)


_TO_MOLLWEIDE = Transformer.from_crs("EPSG:4326", MOLLWEIDE, always_xy=True)


@given(
    lon=st.floats(-179.0, 179.0),
    lat=st.floats(-85.0, 85.0),
    west=st.floats(5e4, 5e6),
    south=st.floats(5e4, 5e6),
    east=st.floats(5e4, 5e6),
    north=st.floats(5e4, 5e6),
)
# The north edge is 210 metres short of the pole, where one step turns 80 degrees.
@example(lon=0.0, lat=72.0, west=114331.0, south=270713.0, east=448785.0, north=1081464.0)
def test_the_footprint_holds_a_point_of_the_raster(
    lon: float, lat: float, west: float, south: float, east: float, north: float
) -> None:
    x, y = _TO_MOLLWEIDE.transform(lon, lat)
    # The interior samples are 1/64 of the tile apart, so keep the point near the centre.
    assume(max(west, east) < 4 * min(west, east) and max(south, north) < 4 * min(south, north))

    box = transform_bbox_to_wgs84((x - west, y - south, x + east, y + north), MOLLWEIDE)

    assert all(math.isfinite(value) for value in box)
    assert -180 <= box[0] <= lon <= box[2] <= 180
    assert -90 <= box[1] <= lat <= box[3] <= 90


@given(
    crs=st.sampled_from(["EPSG:3413", "EPSG:3031", "EPSG:3995"]),
    west=st.floats(-4e6, 3e6),
    south=st.floats(-4e6, 3e6),
    width=st.floats(1e5, 6e6),
    height=st.floats(1e5, 6e6),
)
# The east edge passes the pole at 7 km, between two samples that are 500 km apart.
@example(crs="EPSG:3413", west=-4007343.4, south=-1650138.6, width=4e6, height=5.15e6)
def test_a_polar_footprint_holds_its_dense_edges(
    crs: str, west: float, south: float, width: float, height: float
) -> None:
    source = (west, south, west + width, south + height)

    left, bottom, right, top = transform_bbox_to_wgs84(source, crs)

    along = np.linspace(0.0, 1.0, 6001)
    xs = np.concatenate([west + along * width] * 2 + [np.full(6001, x) for x in source[::2]])
    ys = np.concatenate([np.full(6001, y) for y in source[1::2]] + [south + along * height] * 2)
    lon, lat = Transformer.from_crs(crs, "EPSG:4326", always_xy=True).transform(xs, ys)
    assert bottom - 1e-3 <= lat.min()
    assert lat.max() <= top + 1e-3
    # A degree of longitude is short near the pole, so measure the miss along the parallel.
    turn = right - left if right >= left else right - left + 360.0
    past = np.mod(lon - left, 360.0)
    miss = np.where(past > turn, np.minimum(past - turn, 360.0 - past), 0.0)
    assert (miss * np.cos(np.radians(lat))).max() <= 1e-3
