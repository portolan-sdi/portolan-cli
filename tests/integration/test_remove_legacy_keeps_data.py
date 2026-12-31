"""``check --fix --remove-legacy`` deletes a source only when an output replaces all of it."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import geopandas
import numpy as np
import pyarrow.parquet as pq
import pyogrio
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import Point, Polygon, box

from portolan_cli.scan.check import check_directory

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from click.testing import Result

    RunCli = Callable[..., Result]

pytestmark = pytest.mark.integration

converts_geopackage = pytest.mark.skipif(
    sys.platform == "darwin",
    reason="geoparquet-io aborts on macOS, in read_spatial_to_arrow (upstream bug)",
)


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


@converts_geopackage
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


SQUARE = box(0, 0, 1, 1)
BOWTIE = Polygon([(5, 5), (6, 6), (6, 5), (5, 6)])


def write_source(source: Path, shapes: list[Polygon], extras: frozenset[str] = frozenset()) -> None:
    """Write one row for each shape, with the name of the file and the row in ``row``."""
    rows = {"row": [f"{source.name} {index}" for index in range(len(shapes))]}
    frame = geopandas.GeoDataFrame(rows, geometry=shapes, crs="EPSG:4326")
    if source.suffix == ".csv":
        frame.drop(columns="geometry").assign(lat=1.5, lon=2.5).to_csv(source, index=False)
        return
    frame.to_file(source)
    if "layer" in extras:
        pyogrio.write_dataframe(frame, source, layer="second", driver="GPKG")
    if "table" in extras:
        table = frame.drop(columns="geometry")
        pyogrio.write_dataframe(table, source, layer="a table", driver="GPKG")
    if "raster" in extras:
        grid = {"width": 64, "height": 64, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
        place = from_origin(0, 1, 0.01, 0.01)
        append = {"APPEND_SUBDATASET": "YES", "RASTER_TABLE": "image"}
        with rasterio.open(source, "w", driver="GPKG", transform=place, **grid, **append) as image:
            image.write(np.ones((1, 64, 64), "uint8"))


@pytest.mark.parametrize("flags", [[], ["--remove-legacy"]])
def test_sources_with_one_stem_get_one_output_each(
    root: Path, run_cli: RunCli, flags: list[str]
) -> None:
    """The default worker count converts the files in processes that share no memory."""
    names = ["a.csv", "a.geojson", "a.shp"]
    for name in names:
        write_source(root / "c" / name, [SQUARE, SQUARE])

    run_cli("check", str(root), "--fix", *flags, expect=None)

    outputs = (root / "c").glob("*.parquet")
    rows = [row for path in outputs for row in pq.read_table(path)["row"].to_pylist()]
    assert sorted(rows) == [f"{name} {index}" for name in names for index in (0, 1)]
    assert [name for name in names if (root / "c" / name).exists()] == ([] if flags else names)


def test_a_source_without_a_free_output_name_fails_alone(root: Path, run_cli: RunCli) -> None:
    for name in ("a.geojson", "b.geojson"):
        write_source(root / "c" / name, [SQUARE])
    for name in ("a.parquet", "a-geojson.parquet"):
        geopandas.GeoDataFrame({"mine": [1]}, geometry=[SQUARE], crs="EPSG:4326").to_parquet(
            root / "c" / name
        )

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert "would replace a.parquet" in result.output
    assert (root / "c" / "a.geojson").exists()
    assert not (root / "c" / "b.geojson").exists()
    assert "mine" in pq.read_schema(root / "c" / "a.parquet").names


def test_a_forced_run_writes_a_shared_name_once(root: Path) -> None:
    source = root / "c" / "a.tiff"
    grid = {"width": 600, "height": 600, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    place = from_origin(0, 1, 0.001, 0.001)
    with rasterio.open(source, "w", driver="GTiff", transform=place, **grid) as image:
        image.write(np.ones((1, 600, 600), "uint8"))
    check_directory(root / "c", fix=True)

    report = check_directory(root / "c", fix=True, force=True).conversion_report

    assert report is not None
    assert [(result.source, result.output) for result in report.results] == [
        (source, source.with_suffix(".tif"))
    ]
