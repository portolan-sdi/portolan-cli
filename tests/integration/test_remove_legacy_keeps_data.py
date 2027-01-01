"""``check --fix --remove-legacy`` deletes a source only when an output replaces all of it."""

from __future__ import annotations

import shutil
import sqlite3
import sys
import tempfile
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, nullcontext
from multiprocessing import get_context
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import patch

import geopandas
import numpy as np
import pyarrow.parquet as pq
import pyogrio
import pytest
import rasterio
from hypothesis import example, given
from hypothesis import strategies as st
from rasterio.transform import from_origin
from shapely import from_wkb, normalize
from shapely.geometry import Point, Polygon, box

from portolan_cli.convert import convert_directory
from portolan_cli.scan.check import check_directory

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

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
    if "view" in extras:
        with closing(sqlite3.connect(source)) as database:
            database.execute(f'CREATE VIEW "some rows" AS SELECT * FROM "{source.stem}"')
            # GDAL lists no unregistered view when the file has this extension.
            database.execute(
                "INSERT INTO gpkg_extensions VALUES (NULL, NULL, 'gdal_aspatial', 'x', 'read-write')"
            )
            database.commit()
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
    rows = [str(row) for path in outputs for row in pq.read_table(path)["row"].to_pylist()]
    assert sorted(rows) == [f"{name} {index}" for name in names for index in (0, 1)]
    assert [name for name in names if (root / "c" / name).exists()] == (
        ["a.csv", "a.geojson"] if flags else names
    )


def test_a_source_without_a_free_output_name_fails_alone(root: Path, run_cli: RunCli) -> None:
    for name in ("a.geojson", "b.shp"):
        write_source(root / "c" / name, [SQUARE])
    for name in ("a.parquet", "a-geojson.parquet"):
        geopandas.GeoDataFrame({"mine": [1]}, geometry=[SQUARE], crs="EPSG:4326").to_parquet(
            root / "c" / name
        )

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert "would replace a.parquet" in result.output
    assert (root / "c" / "a.geojson").exists()
    assert not (root / "c" / "b.shp").exists()
    assert "mine" in pq.read_schema(root / "c" / "a.parquet").names


@converts_geopackage
@pytest.mark.parametrize(
    ("shapes", "extras", "reason"),
    [
        ([SQUARE], {"raster"}, "the output holds only one layer of it"),
        ([SQUARE], {"view"}, "the output holds only one layer of it"),
        ([SQUARE, BOWTIE], set(), "the output has other rows or shapes"),
    ],
)
def test_a_source_with_more_than_its_output_stays(
    root: Path, run_cli: RunCli, shapes: list[Polygon], extras: set[str], reason: str
) -> None:
    source = root / "c" / "a.gpkg"
    write_source(source, shapes, frozenset(extras))

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.with_suffix(".parquet").exists()
    assert source.exists()
    assert f"Kept a.gpkg: {reason}" in result.output


def write_tiff(source: Path, *values: int, **options: object) -> None:
    """Write one image for each value."""
    grid = {"width": 600, "height": 600, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    place = from_origin(0, 1, 0.001, 0.001)
    for index, value in enumerate(values):
        append = {"APPEND_SUBDATASET": "YES"} if index else {}
        with rasterio.open(
            source, "w", driver="GTiff", transform=place, **grid, **options, **append
        ) as image:
            image.write(np.full((1, 600, 600), value, "uint8"))


def test_a_tiff_goes_when_its_output_has_each_pixel(root: Path, run_cli: RunCli) -> None:
    source = root / "c" / "a.tiff"
    write_tiff(source, 1)

    run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.with_suffix(".tif").exists()
    assert not source.exists()


@pytest.mark.parametrize("name", ["a.tif", "a.tiff"])
@pytest.mark.parametrize("compression", ["DEFLATE", "JPEG"])
@pytest.mark.parametrize("command", ["check", "add"])
def test_a_tiff_with_two_images_stays_as_it_is(
    root: Path, run_cli: RunCli, name: str, compression: str, command: str
) -> None:
    source = root / "c" / "item" / name
    source.parent.mkdir()
    write_tiff(source, 1, 2)
    before = source.read_bytes()
    with (root / ".portolan" / "config.yaml").open("a", encoding="utf-8") as config:
        config.write(f"conversion:\n  cog:\n    compression: {compression}\n")

    if command == "check":
        result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)
    else:
        result = run_cli("add", "--portolan-dir", str(root), str(source), expect=None)

    assert source.read_bytes() == before
    assert "has 2 images, and a COG holds one. The file is unchanged." in result.output


def test_a_tiled_tiff_with_two_images_gets_no_statistics(root: Path, run_cli: RunCli) -> None:
    """The file is a valid COG, so ``add`` rewrites it only to add the statistics."""
    source = root / "c" / "item" / "a.tif"
    source.parent.mkdir()
    write_tiff(source, 1, 2, tiled=True, blockxsize=512, blockysize=512)

    result = run_cli("add", "--portolan-dir", str(root), str(source), expect=None)

    with rasterio.open(source) as image:
        assert len(image.subdatasets) == 2
    assert "has 2 images, and a COG holds one. The file is unchanged." in result.output


def test_a_text_source_stays_because_a_conversion_changes_its_values(
    root: Path, run_cli: RunCli
) -> None:
    texts = {
        "a.csv": 'id,geometry\n12345678901234567890123,"POLYGON((5 5,6 6,6 5,5 6,5 5))"\n',
        "b.tsv": "day\tlat\tlon\n01/02/2020\t1\t1\n",
        "c.geojson": '{"type": "FeatureCollection", "title": "lost", "features": [{"type": "Feature", '
        '"properties": {"n": 18446744073709551615}, '
        '"geometry": {"type": "Point", "coordinates": [1, 1]}}]}',
    }
    for name, text in texts.items():
        (root / "c" / name).write_text(text, encoding="utf-8")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    for name, text in texts.items():
        assert (root / "c" / name).with_suffix(".parquet").exists()
        assert (root / "c" / name).read_text(encoding="utf-8") == text
        assert f"Kept {name}: its values are text" in result.output


@converts_geopackage
@pytest.mark.parametrize(
    ("column", "goes"),
    [
        ("extra TEXT(20)", True),
        ("extra VARCHAR(20)", False),
        ("extra BIGINT", False),
        ("extra NUMERIC(10,2)", False),
        ("extra TIMESTAMP", False),
        ("extra UUID", False),
        ("extra JSON", False),
        # The covering column of the output has this name.
        ("bbox BIGINT", False),
    ],
)
def test_a_geopackage_stays_when_gdal_ignores_one_of_its_columns(
    root: Path, run_cli: RunCli, column: str, *, goes: bool
) -> None:
    source = root / "c" / "a.gpkg"
    write_source(source, [SQUARE])
    with closing(sqlite3.connect(source)) as database:
        database.execute(f"ALTER TABLE a ADD COLUMN {column}")
        database.commit()

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.exists() != goes
    name = column.split(maxsplit=1)[0]
    assert (f"Kept a.gpkg: the output has no column {name}" in result.output) != goes


@pytest.mark.parametrize("encoding_file", [True, False])
def test_a_shapefile_stays_when_nothing_names_its_encoding(
    root: Path, run_cli: RunCli, *, encoding_file: bool
) -> None:
    """``check --fix`` writes a guess to the missing file, and Cyrillic text then changes."""
    source = root / "c" / "a.shp"
    frame = geopandas.GeoDataFrame({"name": ["Привет"]}, geometry=[SQUARE], crs="EPSG:4326")
    frame.to_file(source, encoding="cp1251")
    if not encoding_file:
        source.with_suffix(".cpg").unlink()

    # The second run finds the guess of the first run.
    for flags in ([], ["--remove-legacy"]):
        run_cli("check", str(root), "--fix", *flags, expect=None)

    assert source.exists() != encoding_file
    names = pq.read_table(source.with_suffix(".parquet"))["name"].to_pylist()
    assert (names == ["Привет"]) == encoding_file


@converts_geopackage
def test_the_case_of_the_extension_has_no_effect(root: Path, run_cli: RunCli) -> None:
    write_source(root / "c" / "a.gpkg", [SQUARE], frozenset({"raster"}))
    (root / "c" / "a.gpkg").rename(root / "c" / "a.GPKG")
    (root / "c" / "b.CSV").write_text("n,lat,lon\n1,1,1\n", encoding="utf-8")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert "Kept a.GPKG: the output holds only one layer of it" in result.output
    assert "Kept b.CSV: its values are text" in result.output


def test_the_xml_metadata_of_a_source_stays(root: Path, run_cli: RunCli) -> None:
    write_source(root / "c" / "a.shp", [SQUARE])
    write_tiff(root / "c" / "b.tiff", 1)
    for name in ("a.shp.xml", "b.tiff.aux.xml"):
        (root / "c" / name).write_text("<PAMDataset/>", encoding="utf-8")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert not (root / "c" / "a.shp").exists()
    assert (root / "c" / "a.shp.xml").exists()
    assert (root / "c" / "b.tiff").exists()
    assert (root / "c" / "b.tiff.aux.xml").exists()
    assert "Kept b.tiff: the output does not hold its .aux.xml file" in result.output


@pytest.mark.parametrize("workers", ["1", "2"])
def test_two_identical_rasters_get_one_output_each(
    root: Path, run_cli: RunCli, workers: str
) -> None:
    write_tiff(root / "c" / "a.tif", 1)
    shutil.copy(root / "c" / "a.tif", root / "c" / "a.tiff")

    run_cli("check", str(root), "--fix", "--workers", workers, expect=None)

    assert {path.name for path in (root / "c").glob("a*.tif*")} == {
        "a.tif",
        "a.tiff",
        "a-tiff.tif",
    }


@pytest.mark.parametrize("relative", ["files", "output"])
def test_two_copies_of_an_old_output_get_one_output_each(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, relative: str
) -> None:
    """The copies name a third file as their source, and the two paths differ in spelling."""
    write_tiff(tmp_path / "old.tiff", 1)
    check_directory(tmp_path, fix=True)
    for name in ("a.tif", "a.tiff"):
        shutil.copy(tmp_path / "old.tif", tmp_path / name)
    monkeypatch.chdir(tmp_path)

    inputs, output = (Path(), tmp_path) if relative == "files" else (tmp_path, Path())
    files = [inputs / "a.tif", inputs / "a.tiff"]

    report = convert_directory(tmp_path, output_dir=output, file_paths=files, force=True)

    names = [result.output and result.output.name for result in report.results]
    assert names == ["a.tif", "a-tiff.tif"]


def test_a_raster_with_a_lossy_output_stays(root: Path, run_cli: RunCli) -> None:
    source = root / "c" / "a.tiff"
    grid = {"width": 600, "height": 600, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    noise = np.random.default_rng(0).integers(0, 255, (1, 600, 600), "uint8")
    place = from_origin(0, 1, 0.001, 0.001)
    with rasterio.open(source, "w", driver="GTiff", transform=place, **grid) as image:
        image.write(noise)
    with (root / ".portolan" / "config.yaml").open("a", encoding="utf-8") as config:
        config.write("conversion:\n  cog:\n    compression: JPEG\n")

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.with_suffix(".tif").exists()
    assert "Kept a.tiff: the output does not hold each pixel of it" in result.output


def test_a_source_keeps_its_partition_directory_when_its_neighbor_goes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text(
        "conversion:\n  vector:\n    spatial_index: kdtree\n    partition: true\n",
        encoding="utf-8",
    )
    points = [Point(index % 200 / 20, index // 200 / 20) for index in range(60_000)]
    for name in ("a.geojson", "a.shp"):
        frame = geopandas.GeoDataFrame(
            {"src": [name] * len(points)}, geometry=points, crs="EPSG:4326"
        )
        frame.to_file(tmp_path / name)
    sources = [tmp_path / "a.geojson", tmp_path / "a.shp"]

    first = check_directory(
        tmp_path, fix=True, remove_legacy=True, catalog_path=tmp_path, workers=2
    ).conversion_report
    assert first is not None
    assert all(source.exists() for source in sources)
    assert "Kept a.shp: Portolan cannot prove that the partitions came from it" in caplog.text
    again = convert_directory(tmp_path, file_paths=sources[1:], catalog_path=tmp_path)

    outputs = [tmp_path / "a", tmp_path / "a-shp"]
    assert [result.output for result in first.results] == outputs
    assert [result.output for result in again.results] == outputs[1:]
    for source, output in zip(sources, outputs, strict=True):
        values = [pq.ParquetFile(path).read(["src"]) for path in output.rglob("*.parquet")]
        assert {row["src"] for table in values for row in table.to_pylist()} == {source.name}


@pytest.mark.parametrize(("taken", "output"), [("a-shp", "a"), ("a", "a-shp")])
def test_partitions_take_a_name_that_no_file_has(
    root: Path, run_cli: RunCli, taken: str, output: str
) -> None:
    config = root / ".portolan" / "config.yaml"
    with config.open("a", encoding="utf-8") as text:
        text.write("conversion:\n  vector:\n    spatial_index: kdtree\n    partition: true\n")
    points = [Point(index % 200 / 20, index // 200 / 20) for index in range(60_000)]
    frame = geopandas.GeoDataFrame({"n": range(60_000)}, geometry=points, crs="EPSG:4326")
    frame.to_file(root / "c" / "a.shp")
    (root / "c" / taken).write_text("notes", encoding="utf-8")

    result = run_cli("check", str(root), "--fix", expect=None)

    assert "Converted 1 file(s)" in result.output
    assert (root / "c" / taken).read_text(encoding="utf-8") == "notes"
    parts = (root / "c" / output).rglob("*.parquet")
    assert sum(pq.read_metadata(part).num_rows for part in parts) == 60_000


@pytest.mark.parametrize("taken", ["a", "a-geojson"])
@pytest.mark.parametrize("old", [range(60_000), range(130_000)])
def test_a_partition_directory_with_other_rows_is_not_an_output(
    root: Path, run_cli: RunCli, old: range, taken: str
) -> None:
    config = root / ".portolan" / "config.yaml"
    with config.open("a", encoding="utf-8") as text:
        text.write("conversion:\n  vector:\n    spatial_index: kdtree\n    partition: true\n")
    source = root / "c" / "a.geojson"

    def write(numbers: range) -> None:
        points = [Point(index % 200 / 20, index // 200 / 20) for index in range(len(numbers))]
        geopandas.GeoDataFrame(
            {"filename": numbers, "portolan_path": numbers}, geometry=points, crs="EPSG:4326"
        ).to_file(source)

    def files() -> dict[Path, bytes]:
        return {path: path.read_bytes() for path in (root / "c").rglob("*.parquet")}

    write(old)
    run_cli("check", str(root), "--fix", expect=None)
    (root / "c" / "a").rename(root / "c" / taken)
    before = files()
    again = run_cli("check", str(root), "--fix", expect=None)
    assert "Converted 1 file(s)" in again.output
    assert files() == before

    write(range(500_000, 560_000))
    result = run_cli("check", str(root), "--fix", expect=None)

    assert "already holds partitions" in result.output
    assert "The source may have changed." in result.output
    assert "Delete the directory and run again." in result.output
    assert "Converted" not in result.output
    assert files() == before


@pytest.mark.parametrize(
    ("index", "crs", "resolution", "kept"),
    [
        ("kdtree", "EPSG:4326", 2, True),
        ("kdtree", "EPSG:4258", 2, False),
        ("kdtree", "EPSG:4326", 3, False),
        ("quadkey", "EPSG:4326", 2, True),
        ("quadkey", "EPSG:4326", 3, False),
    ],
)
def test_a_kept_partition_directory_has_the_crs_and_the_cells_of_this_run(
    tmp_path: Path, index: str, crs: str, resolution: int, *, kept: bool
) -> None:
    points = [Point(index % 200 * 0.8, index // 200 * 0.8) for index in range(20_000)]
    source = tmp_path / "a.shp"
    (tmp_path / ".portolan").mkdir()

    def convert(crs: str, resolution: int) -> str | None:
        (tmp_path / ".portolan" / "config.yaml").write_text(
            f"conversion:\n  vector:\n    spatial_index: {index}\n    partition: true\n"
            f"    resolution: {resolution}\n",
            encoding="utf-8",
        )
        geopandas.GeoDataFrame({"n": range(20_000)}, geometry=points, crs=crs).to_file(source)
        report = convert_directory(tmp_path, file_paths=[source], catalog_path=tmp_path)
        return report.results[0].error

    assert convert("EPSG:4326", 2) is None
    error = convert(crs, resolution)
    assert error is None if kept else "already holds partitions" in str(error)

    if kept:
        cell = next((tmp_path / "a").iterdir())
        (tmp_path / "a" / "extra").mkdir()
        cell.rename(tmp_path / "a" / "extra" / cell.name)
        assert "already holds partitions" in str(convert(crs, resolution))


@pytest.mark.parametrize(("index", "lost"), [("quadkey", 1), ("kdtree", 0)])
def test_a_partitioned_conversion_fails_when_a_row_has_no_cell(
    root: Path, run_cli: RunCli, index: str, lost: int
) -> None:
    config = root / ".portolan" / "config.yaml"
    with config.open("a", encoding="utf-8") as text:
        text.write(f"conversion:\n  vector:\n    spatial_index: {index}\n    partition: true\n")
    points = np.array([Point(index % 200 / 20, index // 200 / 20) for index in range(60_000)])
    points[0] = None
    source = root / "c" / "a.geojson"
    geopandas.GeoDataFrame({"n": range(60_000)}, geometry=points, crs="EPSG:4326").to_file(source)

    result = run_cli("check", str(root), "--fix", "--remove-legacy", expect=None)

    assert source.exists()
    parts = list((root / "c").rglob("*.parquet"))
    if lost:
        assert "1 of 60000 rows" in result.output
        assert "null geometry" in result.output
        assert [path.name for path in (root / "c").iterdir() if path.is_dir()] == []
    else:
        assert sum(pq.read_metadata(part).num_rows for part in parts) == 60_000


@pytest.mark.parametrize(
    ("name", "output"), [("a.parquet", "a-shp.parquet"), ("a-shp.parquet", "a.parquet")]
)
def test_a_file_output_takes_a_name_that_no_directory_has(
    root: Path, run_cli: RunCli, name: str, output: str
) -> None:
    write_source(root / "c" / "a.shp", [SQUARE])
    (root / "c" / name).mkdir()
    (root / "c" / name / "notes.txt").write_text("notes", encoding="utf-8")

    run_cli("check", str(root), "--fix", expect=None)

    assert pq.read_metadata(root / "c" / output).num_rows == 1
    assert (root / "c" / name / "notes.txt").read_text(encoding="utf-8") == "notes"


def test_a_forced_run_writes_a_shared_name_once(root: Path) -> None:
    source = root / "c" / "a.tiff"
    write_tiff(source, 1)
    check_directory(root / "c", fix=True)

    report = check_directory(root / "c", fix=True, force=True).conversion_report

    assert report is not None
    assert [(result.source, result.output) for result in report.results] == [
        (source, source.with_suffix(".tif"))
    ]


def test_a_forced_rewrite_runs_when_the_two_paths_differ_in_spelling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    grid = {"width": 600, "height": 600, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    with rasterio.open(tmp_path / "a.tif", "w", driver="COG", **grid) as image:
        image.write(np.ones((1, 600, 600), "uint8"))
    monkeypatch.chdir(tmp_path)

    report = convert_directory(
        tmp_path, output_dir=tmp_path, file_paths=[Path("a.tif")], force=True
    )

    assert report.succeeded == 1


@pytest.fixture(scope="module")
def workers() -> Iterator[ProcessPoolExecutor]:
    """One pool for all examples, because each new process imports the package again."""
    with ProcessPoolExecutor(2, mp_context=get_context("spawn")) as pool:
        yield pool


Sources = dict[tuple[str, str], tuple[list[Polygon], frozenset[str]]]


@converts_geopackage
@given(
    sources=st.dictionaries(
        st.tuples(st.sampled_from("ab"), st.sampled_from(["csv", "shp", "geojson", "gpkg"])),
        st.tuples(
            st.lists(st.sampled_from([SQUARE, BOWTIE]), min_size=1, max_size=3),
            st.frozensets(st.sampled_from(["layer", "table", "raster"])),
        ),
        min_size=1,
        max_size=4,
    )
)
@example(sources={("a", ext): ([SQUARE], frozenset()) for ext in ("csv", "geojson", "shp")})
@example(sources={("a", "gpkg"): ([SQUARE], frozenset({"raster"}))})
@example(sources={("a", "gpkg"): ([SQUARE], frozenset({"table"}))})
@example(sources={("a", "shp"): ([SQUARE, BOWTIE], frozenset())})
def test_each_row_is_in_an_output_or_in_a_kept_source(
    workers: ProcessPoolExecutor, sources: Sources
) -> None:
    with tempfile.TemporaryDirectory() as scratch:
        directory = Path(scratch)
        for (stem, ext), (shapes, extras) in sources.items():
            write_source(
                directory / f"{stem}.{ext}", shapes, extras if ext == "gpkg" else frozenset()
            )

        with patch("concurrent.futures.ProcessPoolExecutor", return_value=nullcontext(workers)):
            report = check_directory(directory, fix=True, remove_legacy=True, workers=2)

        assert report.conversion_report is not None
        assert report.conversion_report.succeeded == len(sources)
        rows = Counter(
            (row["row"], normalize(from_wkb(row["geometry"])).wkt)
            for path in directory.glob("*.parquet")
            for row in pq.read_table(path).to_pylist()
        )
        for (stem, ext), (shapes, extras) in sources.items():
            if (directory / f"{stem}.{ext}").exists():
                continue
            assert ext != "gpkg" or not extras
            for index, shape in enumerate(shapes):
                stored = Point(2.5, 1.5) if ext == "csv" else shape
                assert rows[f"{stem}.{ext} {index}", normalize(stored).wkt] == 1
