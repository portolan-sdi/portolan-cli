"""SQL text the DuckDB session runs against an attached Iceberg catalog, with every name quoted.

The DDL copies the ``DESCRIBE`` types, so a ``GEOMETRY('EPSG:25830')`` column keeps its CRS.
"""

from __future__ import annotations

import pytest

from portolan_cli.backends.iceberg.ddl import (
    add_columns_sql,
    authority_code,
    create_table_sql,
    describe_sql,
    footer_value_sql,
    geometry_crs_sql,
    iceberg_type,
    insert_sql,
    parquet_crs,
    qualified_table,
    quote_identifier,
    quote_literal,
    read_parquet_sql,
)

pytestmark = pytest.mark.unit


def test_quote_identifier_doubles_embedded_quotes() -> None:
    assert quote_identifier("plain") == '"plain"'
    assert quote_identifier('say "hi"') == '"say ""hi"""'


def test_quote_literal_doubles_embedded_quotes() -> None:
    assert quote_literal("a'b") == "'a''b'"
    assert quote_literal("C:\\data\\x.parquet") == "'C:\\data\\x.parquet'"


def test_qualified_table_quotes_each_part() -> None:
    assert (
        qualified_table("lake", "portolake", "my-collection") == 'lake."portolake"."my-collection"'
    )


def test_read_parquet_lists_every_file_and_unions_by_name() -> None:
    sql = read_parquet_sql(["/a/one.parquet", "/a/two's.parquet"])

    assert sql == (
        "read_parquet(['/a/one.parquet', '/a/two''s.parquet'], "
        "union_by_name = true, hive_partitioning = false)"
    )


def test_read_parquet_escapes_glob_characters_in_a_file_name() -> None:
    """DuckDB expands ``*``, ``?`` and ``[`` in a path. A bracket makes each one literal."""
    sql = read_parquet_sql(["/a/b[1]*?.parquet"])

    assert sql.startswith("read_parquet(['/a/b[[]1][*][?].parquet'], ")


def test_read_parquet_can_read_hive_partitions() -> None:
    sql = read_parquet_sql(["/a/cell=1/x.parquet"], hive_partitioning=True)

    assert sql.endswith("hive_partitioning = true)")


def test_read_parquet_refuses_an_empty_list() -> None:
    with pytest.raises(ValueError, match="at least one"):
        read_parquet_sql([])


def test_describe_wraps_a_source() -> None:
    assert describe_sql("read_parquet(['x'])") == "DESCRIBE SELECT * FROM read_parquet(['x'])"


def test_create_table_copies_the_described_types_and_asks_for_version_3() -> None:
    columns = [
        ("id", "BIGINT"),
        ("name", "VARCHAR"),
        ("geometry", "GEOMETRY('EPSG:25830')"),
        ("bbox", "STRUCT(xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE)"),
    ]

    sql = create_table_sql('lake."portolake"."roads"', columns)

    assert sql == (
        'CREATE TABLE lake."portolake"."roads" ('
        '"id" BIGINT, "name" VARCHAR, "geometry" GEOMETRY(\'EPSG:25830\'), '
        '"bbox" STRUCT(xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE)'
        ") WITH ('format-version' = 3, 'write.parquet.compression-codec' = 'zstd', "
        "'write.parquet.compression-level' = '9')"
    )


def test_create_table_refuses_no_columns() -> None:
    with pytest.raises(ValueError, match="at least one column"):
        create_table_sql('lake."ns"."t"', [])


def test_add_columns_gives_one_statement_per_column() -> None:
    statements = add_columns_sql('lake."ns"."t"', [("a", "INTEGER"), ("b c", "VARCHAR")])

    assert statements == [
        'ALTER TABLE lake."ns"."t" ADD COLUMN "a" INTEGER',
        'ALTER TABLE lake."ns"."t" ADD COLUMN "b c" VARCHAR',
    ]


# --- the write rules of gpio convert iceberg ---

PROJJSON_25830 = '{"type": "ProjectedCRS", "id": {"authority": "EPSG", "code": 25830}}'


@pytest.mark.parametrize(
    ("described", "expected"),
    [
        ("UBIGINT", "DECIMAL(20,0)"),
        ("UBIGINT[]", "DECIMAL(20,0)[]"),
        ("MAP(UBIGINT, VARCHAR)", "MAP(DECIMAL(20,0), VARCHAR)"),
        ('STRUCT(id UBIGINT, "UBIGINT" VARCHAR)', 'STRUCT(id DECIMAL(20,0), "UBIGINT" VARCHAR)'),
        ("BIGINT", "BIGINT"),
        ("UBIGINTX", "UBIGINTX"),
        ("GEOMETRY('EPSG:25830')", "GEOMETRY('EPSG:25830')"),
    ],
)
def test_iceberg_type_writes_every_uint64_as_decimal_20_0(described: str, expected: str) -> None:
    assert iceberg_type(described) == expected


@pytest.mark.parametrize(
    ("logical_type", "expected"),
    [
        ("GeometryType(crs=srid:25830)", "srid:25830"),
        ("GeometryType(crs=projjson:the_crs)", "projjson:the_crs"),
        ("GeometryType(crs=EPSG:25830)", "EPSG:25830"),
        ("GeometryType(crs=<null>)", None),
        ("GeometryType(crs=)", None),
        ("StringType()", None),
        (None, None),
    ],
)
def test_parquet_crs_reads_the_crs_of_a_geometry_logical_type(
    logical_type: str | None, expected: str | None
) -> None:
    assert parquet_crs(logical_type) == expected


@pytest.mark.parametrize(
    ("crs", "footer", "expected"),
    [
        (None, {}, "OGC:CRS84"),
        ("srid:25830", {}, "EPSG:25830"),
        ("projjson:the_crs", {"the_crs": PROJJSON_25830}, "EPSG:25830"),
        (PROJJSON_25830, {}, "EPSG:25830"),
        ("EPSG:25830", {}, "EPSG:25830"),
        ("OGC:CRS84", {}, "OGC:CRS84"),
    ],
)
def test_authority_code_resolves_each_parquet_crs_form(
    crs: str | None, footer: dict[str, str], expected: str
) -> None:
    assert authority_code(crs, footer) == expected


@pytest.mark.parametrize(
    ("crs", "footer", "message"),
    [
        ("projjson:gone", {}, "gone"),
        ("projjson:the_crs", {"the_crs": '{"type": "ProjectedCRS"}'}, "no authority code"),
        ("projjson:the_crs", {"the_crs": "not json"}, "no authority code"),
        ('{"type": "ProjectedCRS"}', {}, "no authority code"),
        ("srid:0", {}, "srid:0"),
        ("EPSG:25830') AS x; DROP TABLE t; --", {}, "no authority code"),
    ],
)
def test_authority_code_refuses_a_crs_it_cannot_name(
    crs: str, footer: dict[str, str], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        authority_code(crs, footer)


def test_geometry_crs_sql_reads_the_geometry_logical_types_of_every_file() -> None:
    sql = geometry_crs_sql(["/a/one.parquet", "/a/two's.parquet"])

    assert sql == (
        "SELECT file_name, name, logical_type FROM parquet_schema("
        "['/a/one.parquet', '/a/two''s.parquet']) "
        "WHERE starts_with(logical_type, 'GeometryType(')"
    )


def test_footer_value_sql_reads_one_key_of_the_footer() -> None:
    sql = footer_value_sql("/a/one.parquet", "the_crs")

    assert sql == (
        "SELECT decode(value) FROM parquet_kv_metadata('/a/one.parquet') "
        "WHERE key = encode('the_crs')"
    )


def test_insert_without_casts_selects_every_column() -> None:
    assert insert_sql('lake."ns"."t"', "read_parquet(['x'])", {}) == (
        'INSERT INTO lake."ns"."t" BY NAME SELECT * FROM read_parquet([\'x\'])'
    )


def test_insert_casts_each_mapped_column_in_place() -> None:
    casts = {"a5": "DECIMAL(20,0)", "geometry": "GEOMETRY('EPSG:25830')"}

    assert insert_sql('lake."ns"."t"', "read_parquet(['x'])", casts) == (
        'INSERT INTO lake."ns"."t" BY NAME SELECT * REPLACE ('
        'CAST("a5" AS DECIMAL(20,0)) AS "a5", '
        'CAST("geometry" AS GEOMETRY(\'EPSG:25830\')) AS "geometry"'
        ") FROM read_parquet(['x'])"
    )
