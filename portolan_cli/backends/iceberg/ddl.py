"""SQL text and type rules for the DuckDB session that writes an Iceberg table, with names quoted.

The rules match ``gpio convert iceberg``: ZSTD level 9, uint64 as decimal, and the file CRS.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

#: The Iceberg format version every table the backend creates has.
FORMAT_VERSION = 3

#: The table properties of every new table. DuckDB writes Snappy without them.
WRITE_PROPERTIES: Mapping[str, str] = {
    "write.parquet.compression-codec": "zstd",
    "write.parquet.compression-level": "9",
}

#: The Iceberg type of a DuckDB UBIGINT. It holds every uint64 value exactly.
UINT64_AS_ICEBERG = "DECIMAL(20,0)"

# A quoted field name, or a UBIGINT that ends a type, a list element, or a nested field.
_UBIGINT_IN_TYPE = re.compile(r'"(?:[^"]|"")*"|(?<!\w)UBIGINT(?=[\[,)]|$)')
_GEOMETRY_LOGICAL_TYPE = re.compile(r"GeometryType\(crs=(?P<crs>.*)\)", re.DOTALL)
_SRID = re.compile(r"srid:(?P<code>[1-9][0-9]*)")
_AUTHORITY_CODE = re.compile(r"[A-Za-z][A-Za-z0-9_.]*:[A-Za-z0-9_.]+")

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
    table: str,
    columns: Sequence[tuple[str, str]],
    *,
    format_version: int = FORMAT_VERSION,
    properties: Mapping[str, str] = WRITE_PROPERTIES,
) -> str:
    """Return the ``CREATE TABLE`` for ``(name, type)`` columns at ``format_version``, with ``properties``.

    Raises ValueError when ``columns`` is empty.
    """
    if not columns:
        raise ValueError("a table needs at least one column")
    body = ", ".join(f"{quote_identifier(name)} {kind}" for name, kind in columns)
    options = "".join(
        f", {quote_literal(key)} = {quote_literal(value)}" for key, value in properties.items()
    )
    return f"CREATE TABLE {table} ({body}) WITH ('format-version' = {format_version}{options})"


def add_columns_sql(table: str, columns: Sequence[tuple[str, str]]) -> list[str]:
    """Return one ``ALTER TABLE ... ADD COLUMN`` per column."""
    return [
        f"ALTER TABLE {table} ADD COLUMN {quote_identifier(name)} {kind}" for name, kind in columns
    ]


def insert_sql(table: str, source: str, casts: Mapping[str, str]) -> str:
    """Return the ``INSERT`` of every row of ``source``, with each column of ``casts`` cast in place."""
    replace = ", ".join(
        f"CAST({quote_identifier(name)} AS {kind}) AS {quote_identifier(name)}"
        for name, kind in casts.items()
    )
    columns = f"* REPLACE ({replace})" if replace else "*"
    # S608: the source is SQL this module built from quoted literals, not user text.
    return f"INSERT INTO {table} BY NAME SELECT {columns} FROM {source}"  # noqa: S608


def iceberg_type(duckdb_type: str) -> str:
    """Return the type that a column of ``duckdb_type`` takes in the table.

    Iceberg has no unsigned type, so each UBIGINT, nested ones too, becomes ``DECIMAL(20,0)``.
    """
    return _UBIGINT_IN_TYPE.sub(
        lambda match: match.group(0) if match.group(0).startswith('"') else UINT64_AS_ICEBERG,
        duckdb_type,
    )


def geometry_crs_sql(paths: Sequence[str]) -> str:
    """Return the query of the Parquet geometry logical type of each column of each file."""
    files = ", ".join(quote_literal(_literal_glob(path)) for path in paths)
    # S608: every path is a quoted literal.
    return (
        f"SELECT file_name, name, logical_type FROM parquet_schema([{files}]) "  # noqa: S608
        "WHERE starts_with(logical_type, 'GeometryType(')"
    )


def footer_value_sql(path: str, key: str) -> str:
    """Return the query of one value of the key-value metadata in the footer of a file."""
    # S608: the path and the key are quoted literals.
    return (
        f"SELECT decode(value) FROM parquet_kv_metadata({quote_literal(_literal_glob(path))}) "  # noqa: S608
        f"WHERE key = encode({quote_literal(key)})"
    )


def parquet_crs(logical_type: str | None) -> str | None:
    """Return the CRS of a Parquet geometry logical type, or None when it has none."""
    match = _GEOMETRY_LOGICAL_TYPE.fullmatch(logical_type or "")
    if match is None or match.group("crs") in ("", "<null>"):
        return None
    return match.group("crs")


def authority_code(crs: str | None, footer: Mapping[str, str]) -> str:
    """Return the ``AUTHORITY:code`` of a Parquet geometry CRS. No CRS means ``OGC:CRS84``.

    Raises ValueError when the CRS names no authority code, or ``projjson:`` names no footer key.
    """
    if crs is None:
        return "OGC:CRS84"
    if srid := _SRID.fullmatch(crs):
        return f"EPSG:{srid.group('code')}"
    if crs.startswith("srid:"):
        raise ValueError(f"the CRS {crs} is not a positive EPSG code")
    if crs.startswith("projjson:"):
        key = crs.removeprefix("projjson:")
        if key not in footer:
            raise ValueError(f"the CRS {crs} names the footer key {key}, which the file has not")
        crs = footer[key]
    if _AUTHORITY_CODE.fullmatch(crs):
        return crs
    return _projjson_authority_code(crs)


def _projjson_authority_code(text: str) -> str:
    try:
        document = json.loads(text)
    except ValueError:
        document = None
    identifier = document.get("id") if isinstance(document, dict) else None
    if isinstance(identifier, dict):
        code = f"{identifier.get('authority')}:{identifier.get('code')}"
        if _AUTHORITY_CODE.fullmatch(code):
            return code
    raise ValueError(f"the CRS has no authority code: {text[:80]}")
