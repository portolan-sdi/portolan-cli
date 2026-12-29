"""What the catalog records about a raster matches the header of the raster."""

from __future__ import annotations

import json
import math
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
    assert "2 items have a proj:transform that was not checked" in result.output

    # The raster is back, so the next run repairs the item, and the catalog is whole again.
    for raster, content in zip(rasters, pixels, strict=True):
        raster.write_bytes(content)
    item["assets"]["data"]["href"] = "./far.tif"
    far.write_text(json.dumps(item, indent=2), encoding="utf-8")
    result = run_cli("check", str(catalog), "--fix", expect=None)
    assert "was not checked" not in result.output
    assert "have a proj:transform" not in result.output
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

    assert "1 item has a proj:transform that was not checked" in result.output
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
