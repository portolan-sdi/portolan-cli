"""SQL text for the DuckDB session that writes an Iceberg table, with every name and literal quoted.

Columns copy the ``DESCRIBE`` types, so a geometry keeps its CRS. Tables are format version 3.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

#: The Iceberg format version every table the backend creates has.
FORMAT_VERSION = 3

#: The characters DuckDB expands in a ``read_parquet`` path.
_GLOB_CHARACTER = re.compile(r"[*?\[]")


def quote_identifier(name: str) -> str:
    """Return ``name`` as a double-quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    """Return ``value`` as a single-quoted SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def qualified_table(catalog: str, namespace: str, name: str) -> str:
    """Return the three-part name of a table in an attached catalog.

    The catalog alias of the session stays unquoted. The namespace and the table name are quoted.
    """
    return f"{catalog}.{quote_identifier(namespace)}.{quote_identifier(name)}"


def read_parquet_sql(paths: Sequence[str], *, hive_partitioning: bool = False) -> str:
    """Return a ``read_parquet`` over ``paths`` with ``union_by_name``, or raise ValueError if empty.

    ``hive_partitioning`` reads the ``key=value`` directories of a partitioned collection.
    """
    if not paths:
        raise ValueError("read_parquet needs at least one file")
    files = ", ".join(quote_literal(_literal_glob(path)) for path in paths)
    hive = "true" if hive_partitioning else "false"
    return f"read_parquet([{files}], union_by_name = true, hive_partitioning = {hive})"


def _literal_glob(path: str) -> str:
    """Return ``path`` as a DuckDB glob that matches that one file: ``[*]`` is a literal ``*``."""
    return _GLOB_CHARACTER.sub(lambda match: f"[{match.group(0)}]", path)


def describe_sql(source: str) -> str:
    """Return the ``DESCRIBE`` whose rows give each column's name and type."""
    # S608: the source is SQL this module built from quoted literals, not user text.
    return f"DESCRIBE SELECT * FROM {source}"  # noqa: S608


def create_table_sql(
    table: str, columns: Sequence[tuple[str, str]], *, format_version: int = FORMAT_VERSION
) -> str:
    """Return the ``CREATE TABLE`` for ``(name, type)`` columns at ``format_version``.

    Raises ValueError when ``columns`` is empty.
    """
    if not columns:
        raise ValueError("a table needs at least one column")
    body = ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in columns)
    return f"CREATE TABLE {table} ({body}) WITH ('format-version' = {format_version})"


def add_columns_sql(table: str, columns: Sequence[tuple[str, str]]) -> list[str]:
    """Return one ``ALTER TABLE ... ADD COLUMN`` per column."""
    return [
        f"ALTER TABLE {table} ADD COLUMN {quote_identifier(name)} {kind}" for name, kind in columns
    ]
