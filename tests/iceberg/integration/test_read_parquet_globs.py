"""DuckDB reads the exact files ``read_parquet_sql`` names, whatever characters their names hold."""

from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb
import pytest

from portolan_cli.backends.iceberg.ddl import read_parquet_sql

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    ("name", "neighbour"),
    [("a[1].parquet", "a1.parquet"), ("b*.parquet", "bx.parquet"), ("c?.parquet", "cz.parquet")],
)
def test_a_glob_character_in_a_file_name_reads_that_file_only(
    tmp_path: Path, name: str, neighbour: str
) -> None:
    con = duckdb.connect()
    con.execute(f"COPY (SELECT 'wanted' AS v) TO '{tmp_path / name}'")
    con.execute(f"COPY (SELECT 'neighbour' AS v) TO '{tmp_path / neighbour}'")

    rows = con.execute(f"SELECT v FROM {read_parquet_sql([str(tmp_path / name)])}").fetchall()

    assert rows == [("wanted",)]
