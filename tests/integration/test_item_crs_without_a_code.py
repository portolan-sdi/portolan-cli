"""A CRS that no code names is null under ``proj:code``, with its PROJJSON beside it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import numpy as np
import pyarrow.parquet as pq
import pytest
import rasterio
from pyproj import CRS
from rasterio.transform import Affine

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration

CUSTOM = CRS("+proj=tmerc +lat_0=41 +lon_0=-99.3 +k=0.9998 +datum=WGS84").to_wkt()
ALBERS = CRS("ESRI:102003").to_wkt()


@pytest.fixture(params=[(CUSTOM, None), (ALBERS, "ESRI:102003")], ids=["custom", "esri"])
def crs(request: pytest.FixtureRequest) -> tuple[str, str | None]:
    pair: tuple[str, str | None] = request.param
    return pair


def _raster(path: Path, crs: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path, "w", driver="GTiff", width=8, height=6, count=1, dtype="uint8",
        crs=crs, transform=Affine(5, 0, 1_000, 0, -5, 2_000),
    ) as dst:  # fmt: skip
        dst.write(np.ones((1, 6, 8), dtype="uint8"))


@pytest.fixture
def root(tmp_path: Path, run_cli: RunCli, crs: tuple[str, str | None]) -> Path:
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    _raster(root / "g" / "s" / "a.tif", "EPSG:32618")
    _raster(root / "g" / "s" / "b.tif", crs[0])
    _raster(root / "g" / "one" / "one.tif", crs[0])
    run_cli("add", str(root / "g"), "--portolan-dir", str(root))
    return root


FEET = CRS("+proj=tmerc +lat_0=41 +lon_0=-99.3 +k=0.9998 +units=us-ft +datum=NAD83").to_wkt()


def test_the_mirror_holds_a_crs_in_feet(tmp_path: Path, run_cli: RunCli) -> None:
    """PROJJSON gives the unit of a foot CRS as an object, and that of a metre CRS as a string."""
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    for name, crs in (("feet", FEET), ("metres", CUSTOM), ("utm", "EPSG:32618")):
        _raster(root / "g" / name / f"{name}.tif", crs)
    run_cli("add", str(root / "g"), "--portolan-dir", str(root), "--stac-geoparquet")

    rows = {row["id"]: row for row in pq.read_table(root / "g" / "items.parquet").to_pylist()}

    assert CRS(json.loads(rows["feet"]["proj:projjson"])) == CRS(FEET)
    assert CRS(json.loads(rows["metres"]["proj:projjson"])) == CRS(CUSTOM)
    assert rows["utm"]["proj:projjson"] is None


def _json(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _holders(root: Path) -> list[dict[str, Any]]:
    """The object that states the CRS: an item, and the second raster of another item."""
    scene = _json(root / "g" / "s" / "s.json")
    second = next(a for a in scene["assets"].values() if a["href"].endswith("b.tif"))
    return [_json(root / "g" / "one" / "one.json")["properties"], second]


def _assert_states(holder: dict[str, Any], code: str | None) -> None:
    assert holder["proj:code"] == code
    projjson = holder.get("proj:projjson")
    assert (projjson is not None) == (code is None)
    assert projjson is None or CRS(projjson) == CRS(CUSTOM)


def test_add_never_writes_wkt_as_a_code(root: Path, crs: tuple[str, str | None]) -> None:
    for holder in _holders(root):
        _assert_states(holder, crs[1])
    codes = _json(root / "g" / "collection.json")["summaries"]["proj:code"]
    assert set(codes) == {"EPSG:32618", crs[1]} - {None}


def test_check_fix_repairs_the_wkt_of_an_older_release(
    root: Path, crs: tuple[str, str | None], run_cli: RunCli
) -> None:
    fresh = [path.read_text(encoding="utf-8") for path in sorted(root.rglob("*.json"))]
    for path in (root / "g" / "s" / "s.json", root / "g" / "one" / "one.json"):
        item = _json(path)
        for holder in (item["properties"], *item["assets"].values()):
            if "proj:code" in holder and holder["proj:code"] == crs[1]:
                holder["proj:code"] = crs[0]
                holder.pop("proj:projjson", None)
        path.write_text(json.dumps(item, indent=2), encoding="utf-8")
    assert all(holder["proj:code"] == crs[0] for holder in _holders(root))

    run_cli("check", str(root), "--fix", expect=None)

    for holder in _holders(root):
        _assert_states(holder, crs[1])
    settled = [path.read_text(encoding="utf-8") for path in sorted(root.rglob("*.json"))]
    assert len(settled) == len(fresh)
    run_cli("check", str(root), "--fix", expect=None)
    assert [p.read_text(encoding="utf-8") for p in sorted(root.rglob("*.json"))] == settled
