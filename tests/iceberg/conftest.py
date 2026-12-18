"""Shared fixtures for the Iceberg backend tests, on the fake lake of ``tests.iceberg.fake_lake``.

The e2e tests add the compose stack. ``tests/conftest.py`` strips ``PORTOLAN_ICEBERG_*`` exports.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.iceberg.fake_lake import Lake

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture
def lake(tmp_path: Path) -> Lake:
    """A backend on the fake catalog and the fake connection, rooted in ``tmp_path``."""
    return Lake(tmp_path)


@pytest.fixture
def parquet_file(tmp_path: Path) -> Path:
    """A Parquet file with three rows and no geometry."""
    table = pa.table(
        {
            "id": pa.array([1, 2, 3], type=pa.int64()),
            "name": pa.array(["alpha", "beta", "gamma"], type=pa.string()),
            "value": pa.array([10.5, 20.0, 30.7], type=pa.float64()),
        }
    )
    path = tmp_path / "test_data.parquet"
    pq.write_table(table, path)
    return path
