"""DuckDB reads the exact files ``read_parquet_sql`` names, whatever characters their names hold."""

from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb
import pytest

from portolan_cli.backends.iceberg.ddl import footer_value_sql, read_parquet_sql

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


def test_a_footer_read_of_a_glob_named_file_reads_that_file(tmp_path: Path) -> None:
    con = duckdb.connect()
    for name, value in (("a[1].parquet", "wanted"), ("a1.parquet", "neighbour")):
        con.execute(f"COPY (SELECT 1 AS v) TO '{tmp_path / name}' (KV_METADATA {{k: '{value}'}})")

    rows = con.execute(footer_value_sql(str(tmp_path / "a[1].parquet"), "k")).fetchall()

    assert rows == [("wanted",)]
