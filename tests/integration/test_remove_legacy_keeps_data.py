"""``check --fix --remove-legacy`` deletes a source only when an output replaces all of it."""

from __future__ import annotations

from typing import TYPE_CHECKING

import geopandas
import numpy as np
import pyarrow.parquet as pq
import pyogrio
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import Point

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from click.testing import Result

    RunCli = Callable[..., Result]

pytestmark = pytest.mark.integration


@pytest.fixture
def root(tmp_path: Path, run_cli: RunCli) -> Path:
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    (root / "c").mkdir()
    return root


@pytest.mark.parametrize("geometry", ["geometry", "geom"])
def test_a_geoparquet_that_the_fix_rewrites_stays(
    root: Path, run_cli: RunCli, geometry: str
) -> None:
    source = root / "c" / "a.parquet"
    points = {geometry: [Point(0, 0), Point(1, 1)]}
    geopandas.GeoDataFrame(points, geometry=geometry, crs="EPSG:4326").to_parquet(source)
    config = root / ".portolan" / "config.yaml"
    rewrites = config.read_text(encoding="utf-8")
    config.write_text(rewrites + "conversion:\n  vector:\n    add_bbox: false\n", encoding="utf-8")
    run_cli("add", "--portolan-dir", str(root), str(source))
    config.write_text(rewrites, encoding="utf-8")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert "Converted 1 file(s)" in result.output
    assert pq.read_metadata(source).num_rows == 2
    # The fix does not add the new bbox column to table:columns, but a forced add does.
    run_cli("add", "--portolan-dir", str(root), "--force", str(source))


def test_a_geotiff_that_the_fix_rewrites_stays(root: Path, run_cli: RunCli) -> None:
    source = root / "c" / "a.tif"
    grid = {"width": 600, "height": 600, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    place = from_origin(0, 1, 0.001, 0.001)
    with rasterio.open(source, "w", driver="GTiff", transform=place, **grid) as dataset:
        dataset.write(np.ones((1, 600, 600), "uint8"))

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert "Converted 1 file(s)" in result.output
    assert source.exists()


@pytest.mark.parametrize("layers", [("roads",), ("roads", "parks"), ("roads", "a table")])
def test_a_source_with_an_unconverted_layer_stays(
    root: Path, run_cli: RunCli, layers: tuple[str, ...]
) -> None:
    source = root / "c" / "a.gpkg"
    for layer in layers:
        points = geopandas.GeoDataFrame({"n": [1]}, geometry=[Point(0, 0)], crs="EPSG:4326")
        frame = points.drop(columns="geometry") if layer == "a table" else points
        pyogrio.write_dataframe(frame, source, layer=layer, driver="GPKG")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.with_suffix(".parquet").exists()
    assert source.exists() == (len(layers) > 1)
    assert ("Kept a.gpkg" in result.output) == (len(layers) > 1)
