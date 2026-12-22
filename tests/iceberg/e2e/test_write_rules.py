"""The table follows the write rules of ``gpio convert iceberg``: ZSTD level 9, uint64, the file CRS.

Each test writes through DuckDB 1.5.6 into the REST catalog of the compose stack.
"""

from __future__ import annotations

import json
import struct
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from portolan_cli.backends.iceberg.backend import (
    GeometryCrsError,
    IcebergBackend,
    SchemaChangeError,
)
from portolan_cli.backends.iceberg.rest import NoSuchTableError
from tests.iceberg.e2e.conftest import write_geo_parquet

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.backends.protocol import SchemaFingerprint
    from tests.iceberg_stack import IcebergStack

pytestmark = pytest.mark.e2e

SCHEMA: SchemaFingerprint = {
    "columns": ["id", "geometry"],
    "types": {"geometry": "geometry"},
    "hash": "w1",
}
CELLS: SchemaFingerprint = {"columns": ["id", "a5"], "types": {"a5": "uint64"}, "hash": "w2"}
UINT64_MAX = 18446744073709551615
PROJJSON_25830 = json.dumps(
    {
        "type": "ProjectedCRS",
        "name": "ETRS89 / UTM zone 30N",
        "id": {"authority": "EPSG", "code": 25830},
    }
)


class _GeoArrowWkb(pa.ExtensionType):
    """The ``geoarrow.wkb`` type, which pyarrow writes as the Parquet geometry logical type."""

    def __init__(self, crs: str | None) -> None:
        self.crs = crs
        super().__init__(pa.binary(), "geoarrow.wkb")

    def __arrow_ext_serialize__(self) -> bytes:
        return json.dumps({"crs": self.crs}).encode() if self.crs else b"{}"

    @classmethod
    def __arrow_ext_deserialize__(
        cls, _storage_type: pa.DataType, serialized: bytes
    ) -> _GeoArrowWkb:
        return cls(json.loads(serialized or b"{}").get("crs"))


def _native_geoparquet(path: Path, crs: str, footer: dict[str, str] | None = None) -> Path:
    """Write three UTM points with the Parquet geometry logical type in ``crs``."""
    points = [struct.pack("<BIdd", 1, 1, 440000.0 + i, 4474000.0 + i) for i in range(3)]
    geometry = pa.ExtensionArray.from_storage(_GeoArrowWkb(crs), pa.array(points, pa.binary()))
    table = pa.table({"id": pa.array(range(3), pa.int64()), "geometry": geometry})
    if footer:
        table = table.replace_schema_metadata({k.encode(): v.encode() for k, v in footer.items()})
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


def _field_types(stack: IcebergStack, collection: str) -> dict[str, str]:
    return stack.fields(collection)


def test_the_table_writes_zstd_level_9_data_files(
    iceberg_stack: IcebergStack, tmp_path: Path
) -> None:
    (tmp_path / "zstd").mkdir()
    asset = write_geo_parquet(tmp_path / "zstd" / "zstd.parquet")

    IcebergBackend(catalog_root=tmp_path).publish(
        "zstd", {"zstd.parquet": str(asset)}, SCHEMA, False, "zstd"
    )

    properties = iceberg_stack.metadata("zstd")["properties"]
    assert properties["write.parquet.compression-codec"] == "zstd"
    assert properties["write.parquet.compression-level"] == "9"
    data = [k for k in iceberg_stack.objects("zstd", "data/") if k.endswith(".parquet")]
    assert len(data) == 1
    location = f"s3://{iceberg_stack.lane.bucket}/{data[0]}"
    assert iceberg_stack.rows(
        "zstd", f"SELECT DISTINCT compression FROM parquet_metadata('{location}')"
    ) == [("ZSTD",)]


def test_a_uint64_column_keeps_its_largest_value_over_two_versions(
    iceberg_stack: IcebergStack, tmp_path: Path
) -> None:
    (tmp_path / "cells").mkdir()
    path = tmp_path / "cells" / "cells.parquet"
    pq.write_table(
        pa.table(
            {"id": pa.array([0, 1], pa.int64()), "a5": pa.array([1, UINT64_MAX], pa.uint64())}
        ),
        path,
    )
    backend = IcebergBackend(catalog_root=tmp_path)

    backend.publish("cells", {"cells.parquet": str(path)}, CELLS, False, "cells")
    backend.publish("cells", {"cells.parquet": str(path)}, CELLS, False, "again")

    assert _field_types(iceberg_stack, "cells")["a5"] == "decimal(20, 0)"
    assert len(backend.list_versions("cells")) == 2
    assert iceberg_stack.rows("cells", "SELECT a5::VARCHAR FROM t ORDER BY id") == [
        ("1",),
        (str(UINT64_MAX),),
    ]


NESTED = pa.table(
    {
        "id": pa.array([0, 1], pa.int64()),
        "price": pa.array([Decimal("0.01"), Decimal("0.02")], pa.decimal128(10, 2)),
        "props": pa.array(
            [{"a": 1, "b": "x", "c": 1}, {"a": 2, "b": "y", "c": UINT64_MAX}],
            pa.struct([("a", pa.int32()), ("b", pa.string()), ("c", pa.uint64())]),
        ),
        "tags": pa.array([[1, 2], [3]], pa.list_(pa.int64())),
        "counts": pa.array([[("k", 1)], [("v", 2)]], pa.map_(pa.string(), pa.int64())),
        "seen": pa.array([0, 1], pa.int64()).cast(pa.timestamp("us", tz="UTC")),
    }
)
NESTED_SCHEMA: SchemaFingerprint = {"columns": NESTED.column_names, "types": {}, "hash": "w3"}


def _publish_nested(tmp_path: Path, table: pa.Table, message: str) -> IcebergBackend:
    path = tmp_path / "nested" / "nested.parquet"
    path.parent.mkdir(exist_ok=True)
    pq.write_table(table, path)
    backend = IcebergBackend(catalog_root=tmp_path)
    backend.publish("nested", {"nested.parquet": str(path)}, NESTED_SCHEMA, False, message)
    return backend


def test_nested_and_decimal_columns_publish_again_unchanged(
    iceberg_stack: IcebergStack, tmp_path: Path
) -> None:
    _publish_nested(tmp_path, NESTED, "first")
    backend = _publish_nested(tmp_path, NESTED, "again")

    assert len(backend.list_versions("nested")) == 2
    assert iceberg_stack.rows("nested", "SELECT props.c::VARCHAR FROM t ORDER BY id") == [
        ("1",),
        (str(UINT64_MAX),),
    ]


@pytest.mark.parametrize(
    ("column", "values"),
    [
        ("price", pa.array([Decimal("1.2345"), Decimal(2)], pa.decimal128(18, 4))),
        (
            "props",
            pa.array(
                [{"a": 1.5, "b": "x", "c": 1, "d": 3}, {"a": 2.0, "b": "y", "c": 2, "d": 4}],
                pa.struct(
                    [("a", pa.float64()), ("b", pa.string()), ("c", pa.uint64()), ("d", pa.int64())]
                ),
            ),
        ),
    ],
    ids=["wider-decimal", "struct-with-a-new-field"],
)
def test_a_changed_parameter_or_nested_field_refuses_the_publish(
    iceberg_stack: IcebergStack, tmp_path: Path, column: str, values: pa.Array
) -> None:
    backend = _publish_nested(tmp_path, NESTED, "first")
    changed = NESTED.set_column(NESTED.column_names.index(column), column, values)

    with pytest.raises(SchemaChangeError, match=column):
        _publish_nested(tmp_path, changed, "changed")

    assert len(backend.list_versions("nested")) == 1
    assert iceberg_stack.rows("nested", "SELECT price::VARCHAR, props.a FROM t ORDER BY id") == [
        ("0.01", 1),
        ("0.02", 2),
    ]


@pytest.mark.parametrize(
    ("crs", "footer"),
    [("srid:25830", None), ("projjson:the_crs", {"the_crs": PROJJSON_25830})],
    ids=["srid", "projjson-key"],
)
def test_an_indirect_crs_types_the_column_with_its_epsg_code(
    iceberg_stack: IcebergStack, tmp_path: Path, crs: str, footer: dict[str, str] | None
) -> None:
    asset = _native_geoparquet(tmp_path / "utm" / "utm.parquet", crs, footer)

    IcebergBackend(catalog_root=tmp_path).publish(
        "utm", {"utm.parquet": str(asset)}, SCHEMA, False, "utm"
    )

    assert _field_types(iceberg_stack, "utm")["geometry"] == "geometry(EPSG:25830)"
    assert iceberg_stack.rows("utm", "SELECT ST_X(geometry) FROM t ORDER BY id LIMIT 1") == [
        (440000.0,)
    ]


def test_a_crs_with_no_authority_code_refuses_the_publish_and_makes_no_table(
    iceberg_stack: IcebergStack, tmp_path: Path
) -> None:
    asset = _native_geoparquet(tmp_path / "bad" / "bad.parquet", "projjson:gone")

    with pytest.raises(GeometryCrsError, match="gone"):
        IcebergBackend(catalog_root=tmp_path).publish(
            "bad", {"bad.parquet": str(asset)}, SCHEMA, False, "bad"
        )

    with pytest.raises(NoSuchTableError):
        iceberg_stack.load_table("bad")
