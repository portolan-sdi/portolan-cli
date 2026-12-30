"""A nodata value survives each JSON, CSV, and Parquet file that Portolan writes."""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.schema.export import (
    export_schema_csv,
    export_schema_json,
    export_schema_parquet,
)
from portolan_cli.schema.import_ import (
    import_schema_csv,
    import_schema_json,
    import_schema_parquet,
)
from portolan_core.models.schema import (
    BandSchema,
    SchemaModel,
    nodata_from_json,
    nodata_to_json,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.unit


@given(st.none() | st.integers() | st.floats())
@example(math.nan)
@example(math.inf)
@example(-math.inf)
def test_nodata_survives_strict_json(value: float | None) -> None:
    text = json.dumps(nodata_to_json(value), allow_nan=False)
    back = nodata_from_json(json.loads(text))

    assert back == value or (math.isnan(back) and value is not None and math.isnan(value))


@pytest.mark.parametrize(
    ("write", "read"),
    [
        (export_schema_json, import_schema_json),
        (export_schema_csv, import_schema_csv),
        (export_schema_parquet, import_schema_parquet),
    ],
)
def test_a_schema_file_keeps_each_nodata(
    tmp_path: Path,
    write: Callable[[SchemaModel, Path], Path],
    read: Callable[[Path], SchemaModel],
) -> None:
    values = [math.nan, -9999.0, -math.inf, None]
    schema = SchemaModel(
        schema_version="1.0.0",
        format="cog",
        columns=[
            BandSchema(name=f"band_{i}", data_type="float32", nodata=value)
            for i, value in enumerate(values, start=1)
        ],
    )

    columns = read(write(schema, tmp_path / "schema")).columns
    back = [column.nodata for column in columns if isinstance(column, BandSchema)]

    assert back[0] is not None
    assert math.isnan(back[0])
    assert back[1:] == values[1:]
