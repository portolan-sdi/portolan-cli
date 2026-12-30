"""``add`` for files whose coordinates are not plain -180 to 180 longitudes."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import geopandas
import numpy as np
import pyogrio.raw
import pytest
import rasterio
import shapely
from click.testing import CliRunner
from rasterio.transform import from_origin
from rasterio.warp import Resampling, reproject

from portolan_cli.cli import cli
from portolan_cli.metadata.update import update_item_metadata
from tests.unit.test_crs_raster_footprint import _ROTATED_POLE

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration


@pytest.fixture
def root(tmp_path: Path, run_cli: RunCli) -> Path:
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    return root


def _grid(path: Path, crs: str, west: float, columns: int) -> np.ndarray:
    """Write a grid of 5-degree cells from 60 south to 60 north."""
    values = np.arange(24 * columns, dtype="float32").reshape(24, columns)
    path.parent.mkdir(parents=True)
    with rasterio.open(
        path, "w", driver="GTiff", width=columns, height=24, count=1, dtype="float32",
        crs=crs, transform=from_origin(west, 60, 5, 5), nodata=-1,
    ) as dst:  # fmt: skip
        dst.write(values, 1)
    return values


def _json(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


@pytest.mark.parametrize("crs", ["EPSG:4326", "EPSG:4269"])
def test_a_raster_past_180_gets_a_wrapped_bbox(root: Path, crs: str) -> None:
    grids = {
        "world": (0, 72),
        "west": (200, 20),
        "crossing": (100, 32),
        "late": (300, 16),
        "early": (-190, 4),
        "from_10": (10, 72),
    }
    pixels = {
        name: _grid(root / "sst" / name / f"{name}.tif", crs, *grid) for name, grid in grids.items()
    }

    result = CliRunner().invoke(cli, ["add", str(root / "sst"), "--portolan-dir", str(root)])

    assert result.exit_code == 0, result.output
    assert result.output.count("outside -180 to 180") == 1
    assert "6 rasters have longitudes outside -180 to 180" in result.output
    items = {name: _json(root / "sst" / name / f"{name}.json") for name in grids}
    assert items["world"]["bbox"] == pytest.approx([-180, -60, 180, 60], abs=1e-4)
    assert items["west"]["bbox"] == pytest.approx([-160, -60, -60, 60], abs=1e-4)
    assert items["crossing"]["bbox"] == pytest.approx([100, -60, -100, 60], abs=1e-4)
    assert items["late"]["bbox"] == pytest.approx([-60, -60, 20, 60], abs=1e-4)
    assert items["early"]["bbox"] == pytest.approx([170, -60, -170, 60], abs=1e-4)
    assert items["from_10"]["bbox"] == pytest.approx([-180, -60, 180, 60], abs=1e-4)
    parts = [ring[0] for ring in items["crossing"]["geometry"]["coordinates"]]
    assert [(min(x), max(x)) for x in ([p[0] for p in ring] for ring in parts)] == [
        pytest.approx((100, 180), abs=1e-4),
        pytest.approx((-180, -100), abs=1e-4),
    ]
    extent = _json(root / "sst" / "collection.json")["extent"]["spatial"]["bbox"]
    assert extent[0] == pytest.approx([-180, -60, 180, 60], abs=1e-4)
    for name, (west, columns) in grids.items():
        properties = items[name]["properties"]
        assert properties["proj:bbox"] == [west, -60, west + 5 * columns, 60]
        assert properties["proj:transform"][:6] == [5, 0, west, 0, -5, 60]
        with rasterio.open(root / "sst" / name / f"{name}.tif") as src:
            np.testing.assert_array_equal(src.read(1), pixels[name])


@pytest.mark.parametrize(
    ("west", "columns", "old"),
    [
        # What release 0.10.0 wrote for these grids.
        (0, 72, [0.0, -60.0, 0.0, 60.0]),
        (-2.5, 72, [-2.5, -60.3247868, -2.5, 60.3247868]),
        (-2.5, 73, [-2.5, -60.0, 2.5, 60.0]),
        (-182.5, 73, [177.5, -60.3299116, -177.5, 60.3299116]),
        (180, 72, [180.0, -60.0, -180.0, 60.0]),
    ],
)
def test_check_fix_gives_a_whole_turn_its_width(
    root: Path, run_cli: RunCli, west: float, columns: int, old: list[float]
) -> None:
    _grid(root / "sst" / "world" / "world.tif", "EPSG:4269", west, columns)
    run_cli("add", str(root / "sst"), "--portolan-dir", str(root))
    path = root / "sst" / "world" / "world.json"
    item, (a, b, c, d) = _json(path), old
    ring = [[a, b], [a, d], [c, d], [c, b], [a, b]]
    broken = {"bbox": old, "geometry": {"type": "Polygon", "coordinates": [ring]}}
    path.write_text(json.dumps(item | broken), encoding="utf-8")

    run_cli("check", str(root), "--fix", expect=None)

    assert _json(path)["bbox"] == pytest.approx([-180, -60, 180, 60], abs=1e-6)
    assert _json(path)["geometry"] == item["geometry"]
    extent = _json(root / "sst" / "collection.json")["extent"]["spatial"]["bbox"]
    assert extent[0] == pytest.approx([-180, -60, 180, 60], abs=1e-6)


def test_check_fix_keeps_a_narrow_bbox_that_a_person_wrote(root: Path, run_cli: RunCli) -> None:
    _grid(root / "sst" / "world" / "world.tif", "EPSG:4269", 0, 72)
    run_cli("add", str(root / "sst"), "--portolan-dir", str(root))
    path = root / "sst" / "world" / "world.json"
    west, south, east, north = box = [10.0, -60.0, 30.0, 60.0]
    ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
    mine = {"bbox": box, "geometry": {"type": "Polygon", "coordinates": [ring]}}
    path.write_text(json.dumps(_json(path) | mine), encoding="utf-8")

    run_cli("check", str(root), "--fix", expect=None)

    assert {key: _json(path)[key] for key in mine} == mine


def test_the_shift_in_the_notice_keeps_the_pixels(root: Path, run_cli: RunCli) -> None:
    """``gdalwarp -te`` and ``reproject`` are the same GDAL warper."""
    values = _grid(root / "sst" / "world" / "world.tif", "EPSG:4326", 0, 72)
    result = run_cli("add", str(root / "sst"), "--portolan-dir", str(root))
    extent = result.output.partition("gdalwarp -te ")[2].split()[:4]
    assert [float(value) for value in extent] == [-180, -60, 180, 60]

    shifted = np.zeros_like(values)
    reproject(
        values, shifted, src_crs="EPSG:4326", dst_crs="EPSG:4326",
        src_transform=from_origin(0, 60, 5, 5), dst_transform=from_origin(-180, 60, 5, 5),
        resampling=Resampling.nearest,
    )  # fmt: skip

    np.testing.assert_array_equal(shifted, np.roll(values, 36, axis=1))


def test_a_geoparquet_file_past_180_gets_a_wrapped_bbox(root: Path, run_cli: RunCli) -> None:
    path = root / "zones" / "zones.parquet"
    path.parent.mkdir()
    frame = geopandas.GeoDataFrame(geometry=[shapely.box(200, 10, 300, 20)], crs="EPSG:4326")
    frame.to_parquet(path)

    CliRunner().invoke(cli, ["add", str(path), "--portolan-dir", str(root)])

    collection = _json(path.parent / "collection.json")
    assert collection["extent"]["spatial"]["bbox"] == [[-160.0, 10.0, -60.0, 20.0]]


def test_a_refresh_of_a_geoparquet_item_keeps_the_wrap(tmp_path: Path) -> None:
    path = tmp_path / "zones.parquet"
    frame = geopandas.GeoDataFrame(geometry=[shapely.box(200, 10, 300, 20)], crs="EPSG:4326")
    frame.to_parquet(path)
    item: dict[str, Any] = {
        "type": "Feature", "stac_version": "1.1.0", "id": "zones", "geometry": None, "bbox": None,
        "properties": {}, "links": [], "collection": "zones",
        "assets": {"data": {"href": "./zones.parquet", "roles": ["data"]}},
    }  # fmt: skip
    (tmp_path / "zones.json").write_text(json.dumps(item), encoding="utf-8")

    update_item_metadata(tmp_path / "zones.json", path)

    assert _json(tmp_path / "zones.json")["bbox"] == [-160.0, 10.0, -60.0, 20.0]


def test_a_flatgeobuf_file_on_a_rotated_pole_holds_the_pole(root: Path) -> None:
    path = root / "arctic" / "arctic.fgb"
    path.parent.mkdir()
    pyogrio.raw.write(
        path,
        np.array([shapely.to_wkb(shapely.box(-22.75, -22.75, 22.75, 22.75))]),
        [np.array([1])],
        ["a"],
        geometry_type="Polygon",
        crs=_ROTATED_POLE.format(south_pole_lat=-6.55, axis_rotation=0),
        driver="FlatGeobuf",
    )

    result = CliRunner().invoke(cli, ["add", str(path), "--portolan-dir", str(root)])

    assert result.exit_code == 0, result.output
    bbox = _json(path.parent / "collection.json")["extent"]["spatial"]["bbox"]
    assert bbox == [pytest.approx([-180.0, 53.2, 180.0, 90.0], abs=0.1)]
