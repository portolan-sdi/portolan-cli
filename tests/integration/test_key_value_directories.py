"""A ``key=value`` directory name never changes or adds a column of the file in it."""

from __future__ import annotations

import datetime
import shutil
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import geopandas
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from shapely.geometry import LineString, Point, Polygon

from portolan_cli.partitioning import partition_geoparquet
from portolan_cli.preparation import convert_tabular, convert_vector
from portolan_core.errors import ConversionError

if TYPE_CHECKING:
    from collections.abc import Callable

    from click.testing import Result

    RunCli = Callable[..., Result]

pytestmark = pytest.mark.integration


def _frame(**columns: list[Any]) -> geopandas.GeoDataFrame:
    rows = len(next(iter(columns.values())))
    return geopandas.GeoDataFrame(
        columns, geometry=[Point(i, i) for i in range(rows)], crs="EPSG:4326"
    )


def _column(path: Path, name: str) -> list[Any]:
    # ParquetFile, because the dataset readers also take columns from the path.
    return sorted(pq.ParquetFile(path).read()[name].to_pylist())


@pytest.mark.parametrize(
    "suffix",
    [
        ".parquet",
        ".csv",
        ".tsv",
        ".geojson",
        ".shp",
        pytest.param(
            ".gpkg",
            marks=pytest.mark.skipif(
                sys.platform == "darwin",
                reason="geoparquet-io aborts on macOS, in read_spatial_to_arrow (upstream bug)",
            ),
        ),
    ],
)
@pytest.mark.parametrize("key", ["gid", "other"])
def test_a_vector_source_keeps_its_columns(tmp_path: Path, suffix: str, key: str) -> None:
    source = tmp_path / f"{key}=44" / f"a{suffix}"
    source.parent.mkdir()
    frame = _frame(gid=["parcel-a", "parcel-b"])
    if suffix == ".parquet":
        frame.to_parquet(source)
    elif suffix in {".csv", ".tsv"}:
        points = frame.drop(columns="geometry").assign(lat=[1, 2], lon=[1, 2])
        points.to_csv(source, index=False, sep="\t" if suffix == ".tsv" else ",")
    else:
        frame.to_file(source)

    output = convert_vector(source, source.parent)

    assert _column(output, "gid") == ["parcel-a", "parcel-b"]
    assert "other" not in pq.read_metadata(output).schema.names


def _refuse_link(*_args: Any, **_kwargs: Any) -> None:
    raise OSError("a required privilege is not held by the client")


@pytest.mark.parametrize("links", [True, False])
@pytest.mark.parametrize("key", ["year", "other"])
def test_a_table_keeps_its_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str, links: bool
) -> None:
    """Windows refuses a link without the privilege."""
    if not links:
        monkeypatch.setattr(Path, "symlink_to", _refuse_link)
    source = tmp_path / f"{key}=2020" / "t.csv"
    source.parent.mkdir()
    source.write_text("id,year\n1,1999\n2,1998\n", encoding="utf-8")

    output = convert_tabular(source, source.parent)

    assert pq.ParquetFile(output).read().to_pydict() == {"id": [1, 2], "year": [1999, 1998]}


def test_a_temporary_directory_with_an_equals_sign_is_an_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No path to the source is free of a key, so a conversion would change the column."""
    source = tmp_path / "year=2020" / "t.csv"
    source.parent.mkdir()
    source.write_text("id,year\n1,1999\n", encoding="utf-8")
    monkeypatch.setattr(tempfile, "tempdir", str(source.parent))

    with pytest.raises(ConversionError, match="set TMPDIR"):
        convert_tabular(source, source.parent)

    assert not source.with_suffix(".parquet").exists()


def test_a_failed_link_removes_no_partition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "gid=44" / "a.parquet"
    kept = source.parent / "kdtree_cell=0" / "0.parquet"
    kept.parent.mkdir(parents=True)
    kept.write_bytes(b"data")
    _frame(gid=["parcel-a"]).to_parquet(source)
    monkeypatch.setattr(tempfile, "tempdir", str(source.parent))

    with pytest.raises(ConversionError, match="set TMPDIR"):
        partition_geoparquet(source, source.parent)

    assert kept.read_bytes() == b"data"


def test_a_size_partition_keeps_its_columns(tmp_path: Path) -> None:
    source = tmp_path / "gid=44" / "a.parquet"
    source.parent.mkdir()
    _frame(gid=["parcel-a"] * 4000).to_parquet(source)

    files = partition_geoparquet(source, source.parent, target_rows=2000)

    assert len(files) == 2
    assert {value for file in files for value in _column(file, "gid")} == {"parcel-a"}


def test_the_partitions_of_a_collection_share_one_schema(tmp_path: Path, run_cli: RunCli) -> None:
    """The values 01 and 44 have different inferred types."""
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    files = [root / "blocks" / f"fips={fips}" / f"{fips}.parquet" for fips in ("01", "02", "44")]
    for file in files:
        file.parent.mkdir(parents=True)
        _frame(fips=[file.stem, file.stem]).to_parquet(file)

    result = run_cli("add", "--portolan-dir", str(root), str(root / "blocks"))

    assert "Schema inconsistency" not in result.output
    assert (root / "blocks" / "items.parquet").is_file()
    assert [_column(file, "fips") for file in files] == [[f, f] for f in ("01", "02", "44")]
    assert len({str(pq.ParquetFile(file).schema_arrow) for file in files}) == 1


keys = st.from_regex(r"[A-Za-z_][A-Za-z0-9_é]{0,6}", fullmatch=True).filter(
    lambda key: key.lower() not in {"geometry", "bbox", "row"}
)
values = st.one_of(
    st.from_regex(r"[0-9]{1,4}", fullmatch=True),
    st.dates().map(str),
    st.sampled_from(["true", "null", "1.5", "1e5", "é"]),
)
#: The last value has a digit below a microsecond, so the file stays as it is.
SUB_MICROSECOND = pa.array([1000, None, 3001], pa.timestamp("ns", "UTC"))
columns = st.sampled_from(
    [
        SUB_MICROSECOND,
        *(
            pa.array([1000, None, 3000], kind)
            for zone in ("UTC", "Europe/Paris", "+05:30")
            for kind in (pa.timestamp("us", zone), pa.timestamp("ns", zone))
        ),
        pa.array(["1", None, "x"]),
        pa.array([1, None, 3], pa.int32()),
        pa.array([1, 2, 3], pa.int64()),
        pa.array([1.5, None, 3], pa.float64()),
        pa.array([True, None, False]),
        pa.array([datetime.date(2020, 1, 1), None, datetime.date(1, 1, 1)]),
        pa.array([1, None, 3], pa.timestamp("ms")),
    ]
)


coordinates = st.tuples(st.integers(-9, 9), st.integers(-9, 9)).map(
    lambda xy: (xy[0] / 2, xy[1] / 2)
)
shapes = st.one_of(
    st.none(),
    coordinates.map(Point),
    st.just(Point()),
    st.lists(coordinates, min_size=2, max_size=5).map(LineString),
    st.lists(coordinates, min_size=3, max_size=6).map(Polygon),
)
BOWTIE = Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)])
ZERO_AREA = Polygon([(0, 0), (1, 1), (2, 2), (0, 0)])
#: An undeclared bbox column: a struct of the field names, or text.
boxes = st.sampled_from(
    [
        pa.array(["north", None, "south"]),
        *(
            pa.array([dict.fromkeys(names.split(), float(i)) for i in range(3)])
            for names in ("xmin ymin xmax ymax", "xmin ymin zmin xmax ymax zmax")
        ),
    ]
)


def _content(path: Path, names: list[str]) -> tuple[pa.Schema, list[str]]:
    """The schema of the named columns, and each row with its geometry bytes.

    Two schemas are equal when they hold the same instants, in any unit and time zone.
    """
    table = pq.ParquetFile(path).read().select(names)
    kinds = [
        pa.timestamp("ns", kind.tz and "UTC") if isinstance(kind, pa.TimestampType) else kind
        for kind in table.schema.types
    ]
    table = table.cast(pa.schema(list(zip(names, kinds, strict=True))))
    # geoparquet-io registers an extension type, so the same bytes read as two types.
    shapes = pa.chunked_array(table["geometry"]).cast(pa.binary())
    table = table.drop_columns(["geometry"])
    rows = sorted(map(str, zip(table.to_pylist(), shapes.to_pylist(), strict=True)))
    return table.schema.remove_metadata(), rows


@given(
    key=keys,
    value=values,
    column=st.none() | columns,
    bbox=st.none() | boxes,
    geometry=st.lists(shapes, min_size=3, max_size=3),
)
@example("fips", "44", pa.array(["parcel-a", None, "parcel-b"]), None, [Point(1, 1)] * 3)
@example("when", "44", SUB_MICROSECOND, None, [Point(1, 1)] * 3)
@example("other", "44", None, None, [BOWTIE, ZERO_AREA, None])
def test_a_rewrite_keeps_the_schema_the_rows_and_the_shapes(
    key: str,
    value: str,
    column: pa.Array[Any] | None,
    bbox: Any,
    geometry: list[Any],
) -> None:
    with tempfile.TemporaryDirectory() as scratch:
        source = Path(scratch) / f"{key}={value}" / "a.parquet"
        source.parent.mkdir()
        frame = {"row": [0, 1, 2]}
        geopandas.GeoDataFrame(frame, geometry=geometry, crs="EPSG:4326").to_parquet(source)
        table = pq.ParquetFile(source).read()
        for name, added in ((key, column), ("bbox", bbox)):
            table = table if added is None else table.append_column(name, added)
        pq.write_table(table, source)
        names = table.schema.names
        before = _content(source, names)

        convert_vector(source, source.parent)

        assert _content(source, names) == before
        # The covering is bbox_1 beside a bbox column of text. A kept file gains no column.
        added = set(pq.ParquetFile(source).schema_arrow.names) - set(names)
        if column is SUB_MICROSECOND:
            assert not added
        elif bbox is None:
            assert added == {"bbox"}
        else:
            assert added <= {"bbox_1"}


@pytest.mark.realdata
@pytest.mark.parametrize(
    "name", ["fieldmaps-boundaries", "nwi-wetlands", "open-buildings", "road-detections"]
)
def test_a_rewrite_keeps_each_row_of_a_real_file(
    tmp_path: Path, fixtures_dir: Path, name: str
) -> None:
    original = fixtures_dir / "realdata" / f"{name}.parquet"
    names = pq.read_schema(original).names
    source = tmp_path / f"{names[0]}=44" / original.name
    source.parent.mkdir()
    shutil.copy(original, source)

    convert_vector(source, source.parent)

    assert source.read_bytes() != original.read_bytes()
    assert _content(source, names) == _content(original, names)
