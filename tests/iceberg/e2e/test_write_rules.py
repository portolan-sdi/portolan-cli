"""The table follows the write rules of ``gpio convert iceberg``: ZSTD level 9, uint64, the file CRS.

Each test writes through DuckDB 1.5.6 into the REST catalog of the compose stack.
"""

from __future__ import annotations

import json
import struct
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from portolan_cli.backends.iceberg.backend import GeometryCrsError, IcebergBackend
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
    fields = stack.metadata(collection)["schemas"][-1]["fields"]
    return {str(f["name"]): str(f["type"]) for f in fields}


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
