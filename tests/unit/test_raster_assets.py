"""The grid fields of the rasters of one item."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.metadata.cog import COGMetadata
from portolan_cli.raster_assets import (
    GRID_FIELDS,
    DataFiles,
    covering_bbox,
    is_about,
    raster_footprint,
    shift_notice,
    state_grids,
)
from portolan_cli.stac import projection_properties

pytestmark = pytest.mark.unit


@st.composite
def _headers(draw: st.DrawFn, crs: tuple[str | None, ...] = ("EPSG:4326", "EPSG:32618")) -> Any:
    size = draw(st.sampled_from([0.01, 0.02, 0.5]))
    width, height = draw(st.integers(1, 40)), draw(st.integers(1, 40))
    west, north = draw(st.integers(-100, 100)), draw(st.integers(-40, 60))
    return COGMetadata(
        bbox=(west, north - size * height, west + size * width, north),
        crs=draw(st.sampled_from(crs)),
        width=width,
        height=height,
        band_count=1,
        dtype="uint8",
        nodata=None,
        resolution=(size, size),
        transform=(size, 0.0, west, 0.0, -size, north),
    )


def _item_properties(header: COGMetadata) -> dict[str, Any]:
    return projection_properties(header) | {"raster:spatial_resolution": header.resolution[0]}


@given(first=_headers(), second=_headers(("EPSG:4326", "EPSG:32618", None)))
def test_a_client_reads_the_facts_of_the_asset_header(
    first: COGMetadata, second: COGMetadata
) -> None:
    properties = _item_properties(first)
    asset: dict[str, Any] = {"href": "./b.tif", "title": "kept"}

    files = DataFiles({"a": first, "b": second}, {}, frozenset(), 2)
    changed = state_grids({"b": asset}, properties, files, first)

    read = properties | asset
    assert read["proj:code"] == second.crs
    assert read["proj:bbox"] == list(second.bbox)
    assert read["proj:shape"] == [second.height, second.width]
    assert read["proj:transform"] == list(second.transform or ())
    assert read["raster:spatial_resolution"] == pytest.approx(second.resolution[0])
    assert bool(changed) == bool(set(GRID_FIELDS) & asset.keys())
    assert asset["title"] == "kept"

    again = dict(asset)
    assert state_grids({"b": again}, properties, files, first) == []
    assert again == asset


@given(
    first=_headers(("EPSG:4326", "EPSG:32618", None)),
    second=_headers(("EPSG:4326", "EPSG:32618", None)),
    field=st.sampled_from(GRID_FIELDS),
)
def test_a_value_that_a_person_wrote_is_on_no_asset(
    first: COGMetadata, second: COGMetadata, field: str
) -> None:
    properties = _item_properties(first) | {field: "from a person"}
    assets: dict[str, dict[str, Any]] = {"a": {}, "b": {}}

    state_grids(assets, properties, DataFiles({"a": first, "b": second}, {}, frozenset(), 2), first)

    assert not any(field in asset for asset in assets.values())


@given(headers=st.lists(_headers(("EPSG:4326",)), min_size=1, max_size=4))
def test_the_covering_bbox_holds_each_footprint(headers: list[COGMetadata]) -> None:
    boxes = [raster_footprint(header) for header in headers]

    west, south, east, north = covering_bbox(boxes) or []

    for box in boxes:
        assert box is not None
        assert west <= box[0] <= box[2] <= east
        assert south <= box[1] <= box[3] <= north


@pytest.mark.parametrize(
    ("box", "expected"),
    [
        ([0.0, 0.0, 10.0, 10.0], True),
        ([0.05, 0.0, 10.0, 10.0], True),
        ([0.5, 0.0, 10.0, 10.0], False),
        ([0.0, 0.0, 10.0], False),
        (None, False),
    ],
)
def test_two_releases_agree_within_a_hundredth(box: object, expected: bool) -> None:
    assert is_about(box, [0.0, 0.0, 10.0, 10.0]) is expected


@pytest.mark.parametrize(
    ("boxes", "expected"),
    [
        ([[177.0, -20.0, -175.0, -15.0]] * 2, [177.0, -20.0, -175.0, -15.0]),
        ([[177.0, -20.0, -175.0, -15.0], [170.0, -5.0, 178.0, 0.0]], [170.0, -20.0, -175.0, 0.0]),
        ([[177.0, 0.0, -175.0, 1.0], [-176.0, 0.0, -160.0, 1.0]], [177.0, 0.0, -160.0, 1.0]),
        ([[177.0, 0.0, -175.0, 1.0], [-180.0, -5.0, 180.0, 5.0]], [-180.0, -5.0, 180.0, 5.0]),
    ],
)
def test_the_covering_bbox_keeps_a_crossing(boxes: list[list[float]], expected: object) -> None:
    assert covering_bbox(boxes) == pytest.approx(expected)


def _grid(west: float, columns: int, cell: float, nodata: float | None = -9.0) -> COGMetadata:
    return COGMetadata(
        bbox=(west, -10.0, west + columns * cell, 10.0),
        crs="EPSG:4326",
        width=columns,
        height=20,
        band_count=1,
        dtype="float32",
        nodata=nodata,
        resolution=(cell, 1.0),
        transform=(cell, 0.0, west, 0.0, -1.0, 10.0),
    )


@pytest.mark.parametrize(
    ("header", "command", "result"),
    [
        (_grid(0, 360, 1), "-te -180 -10 180 10", "(Each value stays the same.)"),
        (_grid(-0.5, 360, 1), "-te -180.5 -10 179.5 10", "(Each value stays the same.)"),
        # An odd number of columns has no cell edge at 180, so the copy starts half a cell early.
        (_grid(0, 45, 8), "-te -184 -10 176 10", "(Each value stays the same.)"),
        (_grid(-0.5, 361, 1), "-te -180.5 -10 180.5 10", "first and last meridian become one"),
        (_grid(200, 100, 1), "-te -160 -10 -60 10", "(Each value stays the same.)"),
        (_grid(300, 80, 1), "-te -60 -10 20 10", "(Each value stays the same.)"),
        (_grid(-350, 10, 1), "-te 10 -10 20 10", "(Each value stays the same.)"),
        (_grid(74.5, 360, 1), "-te -180.5 -10 179.5 10", "(Each value stays the same.)"),
        (_grid(-190, 20, 1), "-te -180 -10 180 10", "(Each value stays the same.)"),
        (_grid(-190.5, 20, 1), "-te -180 -10 180 10", "up to half a cell"),
        (_grid(100, 160, 1), "-te -180 -10 180 10", "(Each value stays the same.)"),
        (_grid(100, 107, 1.5), "-te -180 -10 180 10", "up to half a cell"),
        (_grid(100, 160, 1, None), "-te -180 -10 180 10", "Empty cells become 0"),
    ],
)
def test_the_notice_gives_the_command_that_shifts_a_copy(
    header: COGMetadata, command: str, result: str
) -> None:
    notice = shift_notice({Path("a/sst.tif"): header, Path("a/b.tif"): _grid(-180, 360, 1)})

    assert notice is not None
    assert notice.startswith("1 raster has longitudes outside -180 to 180, for example sst.tif.")
    assert f"run: gdalwarp {command} a/sst.tif a/sst-shifted.tif" in notice
    assert result in notice


@pytest.mark.parametrize(
    ("header", "commands"),
    [
        (_grid(540, 180, 1), ["gdal_translate -a_ullr -180 10 0 -10 a/sst.tif a/sst-shifted.tif"]),
        (_grid(180.0, 361, 1), [
            "gdal_translate -a_ullr -180 10 181 -10 a/sst.tif a/sst-moved.tif",
            "gdalwarp -te -180 -10 181 10 a/sst-moved.tif a/sst-shifted.tif",
        ]),
        (_grid(500, 100, 1), [
            "gdal_translate -a_ullr 140 10 240 -10 a/sst.tif a/sst-moved.tif",
            "gdalwarp -te -180 -10 180 10 a/sst-moved.tif a/sst-shifted.tif",
        ]),
        (_grid(360, 360, 1), [
            "gdal_translate -a_ullr 0 10 360 -10 a/sst.tif a/sst-moved.tif",
            "gdalwarp -te -180 -10 180 10 a/sst-moved.tif a/sst-shifted.tif",
        ]),
    ],
)  # fmt: skip
def test_a_grid_past_540_moves_a_turn_first(header: COGMetadata, commands: list[str]) -> None:
    notice = shift_notice({Path("a/sst.tif"): header})

    assert notice is not None
    assert f"run: {' && '.join(commands)} (" in notice


def test_a_grid_that_has_no_whole_turn_to_remove_needs_one_command() -> None:
    notice = shift_notice({Path("a/sst.tif"): _grid(179.5, 361, 1)})

    assert notice is not None
    assert "gdal_translate" not in notice
    assert "gdalwarp -te -180.5 -10 180.5 10 a/sst.tif" in notice


def test_the_command_keeps_the_row_order_of_a_south_up_grid() -> None:
    grid = replace(_grid(540, 180, 1), transform=(1, 0.0, 540, 0.0, 1.0, -10.0))

    notice = shift_notice({Path("a/sst.tif"): grid})

    assert notice is not None
    assert "gdal_translate -a_ullr -180 -10 0 10 a/sst.tif" in notice


def test_the_command_runs_from_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    inside, outside = (
        shift_notice({folder / "g" / "sst.tif": _grid(0, 360, 1)})
        for folder in (tmp_path, tmp_path.parent)
    )

    assert inside is not None
    assert " g/sst.tif g/sst-shifted.tif (" in inside
    assert outside is not None
    assert f" {(tmp_path.parent / 'g' / 'sst.tif').as_posix()} " in outside


def test_the_command_quotes_a_name_with_a_space() -> None:
    notice = shift_notice({Path("a/sea temp.tif"): _grid(0, 360, 1)})

    assert notice is not None
    assert "gdalwarp -te -180 -10 180 10 'a/sea temp.tif' 'a/sea temp-shifted.tif' (" in notice


def test_a_raster_that_ends_at_180_needs_no_notice() -> None:
    grids = [_grid(-180.5, 361, 1), _grid(-180.5, 360, 1), _grid(0, 180, 1), _grid(-180, 9, 1)]

    assert shift_notice({Path(f"{i}.tif"): grid for i, grid in enumerate(grids)}) is None
