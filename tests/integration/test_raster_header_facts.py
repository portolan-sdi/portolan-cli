"""What the catalog records about a raster matches the header of the raster."""

from __future__ import annotations

import json
import math
import zipfile
from typing import TYPE_CHECKING, Any

import numpy as np
import pyarrow.parquet as pq
import pytest
import rasterio
from rasterio.transform import Affine

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration

NORTH_UP = Affine(30, 0, 500_000, 0, -30, 4_400_000)
SOUTH_UP = Affine(30, 0, 500_000, 0, 30, 4_400_000)
ROTATED = Affine.translation(500_000, 4_400_000) * Affine.rotation(30) * Affine.scale(30, -30)


def _scene(path: Path, transform: Affine = NORTH_UP, nodata: float | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pixels = np.arange(64 * 48, dtype="float32").reshape(1, 48, 64)
    with rasterio.open(
        path, "w", driver="GTiff", width=64, height=48, count=1, dtype="float32",
        crs="EPSG:32618", transform=transform, nodata=nodata,
    ) as dst:  # fmt: skip
        dst.write(pixels)
    return path


def _strict_json(path: Path) -> dict[str, Any]:
    """Parse as RFC 8259, which has no NaN or Infinity literal."""

    def reject(literal: str) -> None:
        raise AssertionError(f"{path} holds {literal}")

    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"), parse_constant=reject)
    return document


def _added_item(catalog: Path, run_cli: RunCli) -> tuple[Path, dict[str, Any]]:
    raster = _scene(catalog / "grid" / "a" / "a.tif")
    run_cli("add", str(raster), "--portolan-dir", str(catalog))
    item_path = raster.with_suffix(".json")
    return item_path, _strict_json(item_path)


def _to_gdal_order(item_path: Path) -> list[float]:
    """Write the transform as Portolan wrote it before, and return the STAC order."""
    item = _strict_json(item_path)
    a, b, c, d, e, f = item["properties"]["proj:transform"]
    item["properties"]["proj:transform"] = [c, a, b, f, d, e]
    item_path.write_text(json.dumps(item, indent=2), encoding="utf-8")
    return [a, b, c, d, e, f]


@pytest.fixture
def catalog(tmp_path: Path, run_cli: RunCli) -> Path:
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    return root


def test_a_mirror_holds_nan_beside_numeric_nodata(catalog: Path, run_cli: RunCli) -> None:
    values = {"nan": math.nan, "low": -9999.0, "inf": -math.inf, "none": None}
    for name, nodata in values.items():
        _scene(catalog / "grid" / name / f"{name}.tif", nodata=nodata)

    run_cli("add", str(catalog / "grid"), "--portolan-dir", str(catalog))

    recorded = {
        name: _strict_json(catalog / "grid" / name / f"{name}.json")["assets"]["data"]["bands"][0]
        for name in values
    }
    assert recorded["nan"]["nodata"] == "nan"
    assert recorded["low"]["nodata"] == -9999.0
    assert recorded["inf"]["nodata"] == "-inf"
    assert "nodata" not in recorded["none"]
    rows = pq.read_table(catalog / "grid" / "items.parquet").to_pylist()
    mirrored = {row["id"]: row["assets"]["data"]["bands"][0]["nodata"] for row in rows}
    assert math.isnan(mirrored["nan"])
    assert (mirrored["low"], mirrored["inf"], mirrored["none"]) == (-9999.0, -math.inf, None)


@pytest.mark.parametrize(
    "transform", [NORTH_UP, SOUTH_UP, ROTATED], ids=["north", "south", "rotated"]
)
def test_check_fix_repairs_gdal_order(catalog: Path, run_cli: RunCli, transform: Affine) -> None:
    raster = _scene(catalog / "grid" / "a" / "a.tif", transform)
    _scene(catalog / "grid" / "b" / "b.tif", transform)
    run_cli("add", str(catalog / "grid"), "--portolan-dir", str(catalog))
    item_path = raster.with_suffix(".json")
    other = catalog / "grid" / "b" / "b.json"
    with rasterio.open(raster) as src:
        header = tuple(src.transform)[:6]
    assert _strict_json(item_path)["properties"]["proj:transform"] == pytest.approx(header)
    expected = _to_gdal_order(item_path)
    broken, untouched = item_path.read_bytes(), other.read_bytes()

    run_cli("check", str(catalog), "--fix", "--dry-run", expect=None)
    assert item_path.read_bytes() == broken

    run_cli("check", str(catalog), "--fix", expect=None)
    assert _strict_json(item_path)["properties"]["proj:transform"] == expected
    assert _strict_json(other) == json.loads(untouched)
    rows = pq.read_table(catalog / "grid" / "items.parquet").to_pylist()
    assert {row["id"]: row["proj:transform"] for row in rows}["a"] == expected

    repaired = item_path.read_bytes()
    run_cli("check", str(catalog), "--fix", expect=None)
    assert item_path.read_bytes() == repaired


def test_check_fix_keeps_a_transform_it_cannot_explain(catalog: Path, run_cli: RunCli) -> None:
    item_path, item = _added_item(catalog, run_cli)
    foreign = [1.0, 0.0, 7.0, 0.0, -1.0, 9.0]
    item["properties"]["proj:transform"] = foreign
    item_path.write_text(json.dumps(item, indent=2), encoding="utf-8")

    run_cli("check", str(catalog), "--fix", expect=None)

    assert _strict_json(item_path)["properties"]["proj:transform"] == foreign


def test_check_fix_reports_a_transform_it_cannot_check(catalog: Path, run_cli: RunCli) -> None:
    rasters = [_scene(catalog / "grid" / name / f"{name}.tif") for name in ("gone", "far", "ok")]
    run_cli("add", str(catalog / "grid"), "--portolan-dir", str(catalog))
    gone, far, _ = (raster.with_suffix(".json") for raster in rasters)
    _to_gdal_order(gone)
    _to_gdal_order(far)
    item = _strict_json(far)
    item["assets"]["data"]["href"] = "https://example.invalid/far.tif?v=2"
    far.write_text(json.dumps(item, indent=2), encoding="utf-8")
    pixels = [raster.read_bytes() for raster in rasters]
    for raster in rasters:
        raster.unlink()

    result = run_cli("check", str(catalog), "--fix", "--no-data", expect=None)

    # The transform of "ok" is in STAC order by its shape, so it needs no raster.
    assert "2 items have raster metadata that was not checked" in result.output

    # The raster is back, so the next run repairs the item, and the catalog is whole again.
    for raster, content in zip(rasters, pixels, strict=True):
        raster.write_bytes(content)
    item["assets"]["data"]["href"] = "./far.tif"
    far.write_text(json.dumps(item, indent=2), encoding="utf-8")
    result = run_cli("check", str(catalog), "--fix", expect=None)
    assert "was not checked" not in result.output
    assert _strict_json(gone)["properties"]["proj:transform"][0] == 30
    assert _strict_json(far)["properties"]["proj:transform"][0] == 30


@pytest.mark.parametrize("href", ["https://example.invalid/far.tif?v=2", "https://[bad/far.tif"])
def test_check_fix_counts_an_item_with_one_raster_missing(
    catalog: Path, run_cli: RunCli, href: str
) -> None:
    item_path, item = _added_item(catalog, run_cli)
    # A raster on another grid is local. The one that the transform describes is remote.
    item["properties"]["proj:transform"] = [0.0, 5.0, 0.0, 9.0, 0.0, -5.0]
    item["assets"]["far"] = {
        "href": href,
        "roles": ["data"],
    }
    item_path.write_text(json.dumps(item, indent=2), encoding="utf-8")

    result = run_cli("check", str(catalog), "--fix", "--no-data", expect=None)

    assert "1 item has raster metadata that was not checked" in result.output
    # The catalog fixture checks the tree at teardown, so take the odd asset out.
    item = _strict_json(item_path)
    del item["assets"]["far"]
    item_path.write_text(json.dumps(item, indent=2), encoding="utf-8")


def test_a_south_up_raster_has_a_sorted_bbox(catalog: Path, run_cli: RunCli) -> None:
    north = _scene(catalog / "grid" / "n" / "n.tif", Affine(30, 0, 500_000, 0, -30, 4_401_440))
    south = _scene(catalog / "grid" / "s" / "s.tif", SOUTH_UP)

    run_cli("add", str(catalog / "grid"), "--portolan-dir", str(catalog))

    items = [_strict_json(path.with_suffix(".json")) for path in (north, south)]
    assert items[0]["bbox"] == pytest.approx(items[1]["bbox"])
    assert items[1]["properties"]["proj:bbox"] == [500_000, 4_400_000, 501_920, 4_401_440]
    assert items[1]["properties"]["raster:spatial_resolution"] == 30


@pytest.fixture
def old_catalog(tmp_path: Path, fixtures_dir: Path, run_cli: RunCli) -> Path:
    """A catalog that release 0.10.0 wrote, with each fact that it recorded wrongly.

    ``run_cli`` is here so that its teardown checks the repaired tree.
    """
    with zipfile.ZipFile(fixtures_dir / "catalog_written_by_0_10_0.zip") as archive:
        archive.extractall(tmp_path)
    return tmp_path / "catalog"


def _stac_files(root: Path) -> dict[str, bytes]:
    paths = [*root.rglob("*.json"), *root.rglob("*.parquet")]
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in paths}


def test_check_fix_repairs_null_nodata(old_catalog: Path, run_cli: RunCli) -> None:
    item_path = old_catalog / "grid" / "nan" / "nan.json"
    bands = _strict_json(item_path)["assets"]["data"]["bands"]
    assert [band["nodata"] for band in bands] == [None, None]

    run_cli("check", str(old_catalog), "--fix", expect=None)

    repaired = _strict_json(item_path)["assets"]["data"]["bands"]
    assert repaired == [band | {"nodata": "nan"} for band in bands]
    rows = {row["id"]: row for row in pq.read_table(old_catalog / "grid/items.parquet").to_pylist()}
    assert all(math.isnan(band["nodata"]) for band in rows["nan"]["assets"]["data"]["bands"])


@pytest.mark.parametrize("dry_run", [True, False])
def test_the_terminal_says_which_values_are_corrected(
    old_catalog: Path, run_cli: RunCli, dry_run: bool
) -> None:
    flags = ["--dry-run"] if dry_run else []

    result = run_cli("check", str(old_catalog), "--fix", *flags, expect=None)

    verb = "Would correct" if dry_run else "Corrected"
    lines = " ".join(result.output.split())
    assert f"{verb} published values" in lines
    assert "1 file: nodata comes from the raster header" in lines
    assert "2 files: the geometry types are under the key for their number" in lines

    if not dry_run:
        again = run_cli("check", str(old_catalog), "--fix", expect=None)
        assert "Corrected published values" not in again.output


def test_check_fix_repairs_a_list_of_geometry_types(old_catalog: Path, run_cli: RunCli) -> None:
    one, mixed = (old_catalog / name / "collection.json" for name in ("one", "mixed"))
    assert _strict_json(one)["geoparquet:geometry_type"] == ["Polygon"]
    assert _strict_json(mixed)["geoparquet:geometry_type"] == ["LineString", "Point"]

    run_cli("check", str(old_catalog), "--fix", expect=None)

    assert _strict_json(one)["geoparquet:geometry_type"] == "Polygon"
    repaired = _strict_json(mixed)
    assert repaired["geoparquet:geometry_types"] == ["LineString", "Point"]
    assert "geoparquet:geometry_type" not in repaired


def test_check_fix_repairs_the_cell_size_of_a_rotated_raster(
    old_catalog: Path, run_cli: RunCli
) -> None:
    item_path = old_catalog / "grid" / "rot" / "rot.json"
    assert _strict_json(item_path)["properties"]["raster:spatial_resolution"] < 26

    run_cli("check", str(old_catalog), "--fix", expect=None)

    size = _strict_json(item_path)["properties"]["raster:spatial_resolution"]
    assert size == pytest.approx(30)
    summaries = _strict_json(old_catalog / "grid" / "collection.json")["summaries"]
    assert summaries["raster:spatial_resolution"] == pytest.approx([30])


def test_check_fix_sorts_the_bbox_of_a_south_up_raster(old_catalog: Path, run_cli: RunCli) -> None:
    item_path = old_catalog / "grid" / "south" / "south.json"
    west, north, east, south = _strict_json(item_path)["properties"]["proj:bbox"]
    assert south < north

    run_cli("check", str(old_catalog), "--fix", expect=None)

    assert _strict_json(item_path)["properties"]["proj:bbox"] == [west, south, east, north]


def test_check_fix_of_an_old_catalog_is_dry_and_settles(old_catalog: Path, run_cli: RunCli) -> None:
    before = _stac_files(old_catalog)
    run_cli("check", str(old_catalog), "--fix", "--dry-run", expect=None)
    assert _stac_files(old_catalog) == before

    run_cli("check", str(old_catalog), "--fix", expect=None)
    repaired = _stac_files(old_catalog)
    assert repaired != before

    run_cli("check", str(old_catalog), "--fix", expect=None)
    assert _stac_files(old_catalog) == repaired
