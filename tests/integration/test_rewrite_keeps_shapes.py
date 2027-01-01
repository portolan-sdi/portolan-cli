"""An in-place rewrite of a publisher's GeoParquet changes no shape, valid or not."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import geopandas
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely.geometry import Point, Polygon

from portolan_cli.preparation import convert_vector
from portolan_cli.report import reporting

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from click.testing import Result
    from shapely.geometry.base import BaseGeometry

    RunCli = Callable[..., Result]

pytestmark = pytest.mark.integration

BOWTIE = Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)])
ZERO_AREA = Polygon([(0, 0), (1, 1), (2, 2), (0, 0)])


def _write(path: Path, shapes: list[BaseGeometry | None]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = {"row": range(len(shapes)), "geometry": shapes}
    geopandas.GeoDataFrame(frame, crs="EPSG:4326").to_parquet(path)
    return path


def _shapes(path: Path) -> dict[int, bytes | None]:
    """The geometry bytes of each row."""
    table = pq.ParquetFile(path).read()
    shapes = pa.chunked_array(table["geometry"]).cast(pa.binary())
    rows: list[Any] = table["row"].to_pylist()
    return dict(zip(rows, shapes.to_pylist(), strict=True))


def test_add_keeps_an_invalid_polygon(tmp_path: Path, run_cli: RunCli) -> None:
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    source = _write(root / "c" / "a.parquet", [BOWTIE, ZERO_AREA, Point(5, 5)])
    before = _shapes(source)

    run_cli("add", "--portolan-dir", str(root), str(source))

    assert _shapes(source) == before
    assert "bbox" in pq.read_schema(source).names


def test_a_name_with_glob_characters_reads_no_other_file(tmp_path: Path) -> None:
    source = _write(tmp_path / "a[1].parquet", [Point(5, 5)])
    _write(tmp_path / "a1.parquet", [Point(6, 6)])

    convert_vector(source, tmp_path, strict=True)

    assert "bbox" in pq.read_schema(source).names


FIELDS = ("xmin", "ymin", "xmax", "ymax")
BOUNDS = [dict.fromkeys(FIELDS, 1.0), dict.fromkeys(FIELDS, 2.0)]
SIX_FIELDS = [{**box, "zmin": 0.0, "zmax": 9.0} for box in BOUNDS]
OTHER = [dict.fromkeys(FIELDS, 7.0), dict.fromkeys(FIELDS, 8.0)]


@pytest.mark.parametrize(
    ("geometry", "bbox", "covering", "rewritten"),
    [
        ("geometry", BOUNDS, None, True),
        ("geometry", OTHER, None, False),
        ("geom", OTHER, None, False),
        ("geometry", SIX_FIELDS, None, False),
        ("geometry", OTHER, "b2", False),
        ("geometry", SIX_FIELDS, "bbox", False),
        ("geometry", OTHER, "bbox", True),
    ],
    ids=[
        "equal",
        "differs",
        "differs-geom",
        "six-fields",
        "declared-on-b2",
        "six-fields-declared",
        "stale-declared",
    ],
)
def test_a_rewrite_replaces_only_the_bounds_of_a_declared_covering(
    tmp_path: Path, geometry: str, bbox: list[Any], covering: str | None, rewritten: bool
) -> None:
    """The writer computes bbox again, so it could lose published values."""
    source = tmp_path / "a.parquet"
    frame = geopandas.GeoDataFrame({geometry: [Point(1, 1), Point(2, 2)]}, geometry=geometry)
    frame.set_crs(4326).to_parquet(source)
    table = pq.read_table(source).append_column("bbox", pa.array(bbox))
    if covering == "b2":
        table = table.append_column(covering, pa.array(BOUNDS))
    if covering:
        geo = json.loads(table.schema.metadata[b"geo"])
        paths = {field: [covering, field] for field in FIELDS}
        geo["columns"][geometry]["covering"] = {"bbox": paths}
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, source)
    before = source.read_bytes()

    warnings: list[str] = []
    with reporting(lambda level, message: warnings.append(message) if level == "warn" else None):
        convert_vector(source, tmp_path, reconvert=True)

    # A file with a declared covering passes the check, so only the others get the second sentence.
    lost = "Kept a.parquet as it is: it would lose values of the columns ['bbox']"
    report = "" if covering else ". 'portolan check' will still report this file."
    assert warnings == ([] if rewritten else [lost + report])
    expected = BOUNDS if rewritten else bbox
    assert pq.ParquetFile(source).read()["bbox"].to_pylist() == expected
    assert (source.read_bytes() != before) is rewritten
