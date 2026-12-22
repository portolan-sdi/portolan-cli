"""DuckDB reads the exact files ``read_parquet_sql`` names, whatever characters their names hold."""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import duckdb
import pytest

from portolan_cli.backends.iceberg.ddl import footer_value_sql, read_parquet_sql

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


# Windows forbids * and ? in a file name, so no such file exists there to be misread.
_POSIX_ONLY = pytest.mark.skipif(sys.platform == "win32", reason="Windows forbids * and ? in names")


@pytest.mark.parametrize(
    ("wanted", "neighbour"),
    [
        pytest.param("a[1].parquet", "a1.parquet", id="bracket-in-file"),
        pytest.param("d[1]/x.parquet", "d1/x.parquet", id="bracket-in-folder"),
        pytest.param("b*.parquet", "bx.parquet", id="star-in-file", marks=_POSIX_ONLY),
        pytest.param("c?.parquet", "cz.parquet", id="question-mark-in-file", marks=_POSIX_ONLY),
    ],
)
def test_a_glob_character_in_a_path_reads_that_file_only(
    tmp_path: Path, wanted: str, neighbour: str
) -> None:
    con = duckdb.connect()
    for name, value in ((wanted, "wanted"), (neighbour, "neighbour")):
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True)
        con.execute(f"COPY (SELECT '{value}' AS v) TO '{path}'")

    rows = con.execute(f"SELECT v FROM {read_parquet_sql([str(tmp_path / wanted)])}").fetchall()

    assert rows == [("wanted",)]


def test_a_footer_read_of_a_glob_named_file_reads_that_file(tmp_path: Path) -> None:
    con = duckdb.connect()
    for name, value in (("a[1].parquet", "wanted"), ("a1.parquet", "neighbour")):
        con.execute(f"COPY (SELECT 1 AS v) TO '{tmp_path / name}' (KV_METADATA {{k: '{value}'}})")

    rows = con.execute(footer_value_sql(str(tmp_path / "a[1].parquet"), "k")).fetchall()

    assert rows == [("wanted",)]
