"""`add` accepts a global grid whose edges pass ±180 by about one cell."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration


def test_a_grid_one_cell_past_the_antimeridian_is_added(tmp_path: Path, run_cli: RunCli) -> None:
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    raster = root / "grid" / "a" / "a.tif"
    raster.parent.mkdir(parents=True)
    cell = 0.5
    with rasterio.open(
        raster, "w", driver="GTiff", width=722, height=360, count=1, dtype="float32",
        crs="EPSG:4326", transform=from_origin(-180.4, 90, cell, cell),
    ) as dst:  # fmt: skip
        dst.write(np.ones((1, 360, 722), "float32"))

    run_cli("add", str(raster), "--portolan-dir", str(root))

    item = json.loads((raster.parent / "a.json").read_text())
    collection = json.loads((root / "grid" / "collection.json").read_text())
    assert item["bbox"] == [-180.0, -90.0, 180.0, 90.0]
    assert item["properties"]["proj:bbox"] == pytest.approx([-180.4, -90.0, 180.6, 90.0])
    assert collection["extent"]["spatial"]["bbox"] == [[-180.0, -90.0, 180.0, 90.0]]
    checked = json.loads(run_cli("check", str(root), "--json", expect=None).stdout)
    rules = {finding["rule_id"] for finding in checked["data"]["findings"]}
    assert not rules & {"PTL-BBX-001", "PTL-DAT-005", "PTL-DAT-016"}
