"""``IcebergBackend`` on the fake catalog and the fake DuckDB connection.

The tests assert the SQL and the REST commit bodies, which is what a real catalog receives.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from portolan_cli.backends.iceberg.backend import (
    GeometryCrsError,
    LegacyTableError,
    SchemaChangeError,
)
from portolan_cli.backends.iceberg.rest import CommitConflictError, RestCatalogError
from portolan_cli.backends.iceberg.versioning import property_key, tag_name
from portolan_cli.backends.protocol import VersioningBackend
from tests.iceberg.fake_lake import POINTS, SCHEMA, Lake

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit


def _guard(main_at: int) -> list[dict[str, Any]]:
    """The requirements of a commit on the roads table, guarded on ``main``."""
    return [
        {"type": "assert-table-uuid", "uuid": "uuid-portolake-roads"},
        {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": main_at},
    ]


# --- construction ---


def test_the_backend_satisfies_the_protocol(lake: Lake) -> None:
    assert isinstance(lake.backend, VersioningBackend)


def test_construction_makes_no_request_and_runs_no_sql(lake: Lake) -> None:
    assert lake.catalog.requests == []
    assert lake.connection.statements == []


def test_an_empty_or_traversing_collection_name_is_refused(lake: Lake) -> None:
    with pytest.raises(ValueError, match="empty"):
        lake.backend.list_versions("")
    with pytest.raises(ValueError, match="Invalid"):
        lake.backend.list_versions("../other")


# --- reads on a missing table ---


def test_list_versions_is_empty_without_a_table(lake: Lake) -> None:
    assert lake.backend.list_versions("roads") == []


def test_get_current_version_raises_without_a_table(lake: Lake) -> None:
    with pytest.raises(FileNotFoundError, match="roads"):
        lake.backend.get_current_version("roads")


# --- the first publish ---


def test_the_first_publish_creates_a_v3_table_from_the_file_schema(lake: Lake) -> None:
    version = lake.publish()

    assert version.version == "1.0.0"
    assert version.message == "first"
    assert version.changes == ["roads.parquet"]
    assert version.assets["roads.parquet"].href == "roads/roads.parquet"
    assert lake.sql[0].startswith("SELECT 1 FROM read_parquet([")  # the source has rows
    assert lake.sql[1].startswith("DESCRIBE SELECT * FROM read_parquet([")
    assert lake.sql[2] == (
        'CREATE TABLE lake."portolake"."roads" ("id" BIGINT, "name" VARCHAR, '
        "\"geometry\" GEOMETRY('OGC:CRS84')) WITH ('format-version' = 3, "
        "'write.parquet.compression-codec' = 'zstd', 'write.parquet.compression-level' = '9')"
    )
    assert lake.metadata()["format-version"] == 3
    assert lake.catalog.columns("portolake", "roads") == [
        ("id", "long"),
        ("name", "string"),
        ("geometry", "geometry(OGC:CRS84)"),
    ]


def test_the_first_publish_inserts_without_a_truncate(lake: Lake) -> None:
    path = lake.source("roads", "roads.parquet")

    lake.publish(assets={"roads.parquet": path})

    writes = [s for s in lake.sql if s.startswith(("BEGIN", "TRUNCATE", "INSERT", "COMMIT"))]
    assert writes == [
        "BEGIN",
        f'INSERT INTO lake."portolake"."roads" BY NAME SELECT * FROM read_parquet([\'{path}\'], '
        "union_by_name = true, hive_partitioning = false)",
        "COMMIT",
    ]


def test_the_version_record_is_one_commit_after_the_rows(lake: Lake) -> None:
    """The property and the tag land together, guarded on the snapshot DuckDB made."""
    version = lake.publish()

    metadata = lake.metadata()
    snapshot_id = metadata["current-snapshot-id"]
    assert lake.commits[-1] == {
        "requirements": _guard(snapshot_id),
        "updates": [
            {
                "action": "set-properties",
                "updates": {property_key("1.0.0"): metadata["properties"][property_key("1.0.0")]},
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": tag_name("1.0.0"),
                "type": "tag",
                "snapshot-id": snapshot_id,
            },
        ],
    }
    record = json.loads(metadata["properties"][property_key("1.0.0")])
    assert record["assets"]["roads.parquet"]["href"] == "roads/roads.parquet"
    assert version.created.timestamp() * 1000 == metadata["snapshots"][-1]["timestamp-ms"]


def test_the_namespace_is_created_once(lake: Lake) -> None:
    lake.publish()
    lake.publish(assets={"more.parquet": lake.source("roads", "more.parquet")}, message="second")

    creates = [
        r
        for r in lake.catalog.requests
        if r.method == "POST" and r.url.path.endswith("/namespaces")
    ]
    assert len(creates) == 1


def test_a_publish_with_no_parquet_on_a_new_table_is_refused(lake: Lake) -> None:
    path = lake.root / "roads" / "thumb.png"
    path.parent.mkdir()
    path.write_bytes(b"png")

    with pytest.raises(ValueError, match="no Parquet data asset"):
        lake.backend.publish("roads", {"thumb.png": str(path)}, SCHEMA, False, "m")

    assert lake.sql == []


def _two_files(lake: Lake) -> tuple[str, str]:
    """Publish ``roads.parquet`` as 1.0.0 and return it with a second, unpublished file."""
    first = lake.source("roads", "roads.parquet")
    lake.publish(assets={"roads.parquet": first})
    return first, lake.source("roads", "more.parquet")


# --- later publishes ---


def test_a_later_publish_replaces_the_rows_with_the_merged_asset_set(lake: Lake) -> None:
    first, second = _two_files(lake)

    version = lake.publish(assets={"more.parquet": second}, message="second")

    assert version.version == "1.1.0"
    assert sorted(version.assets) == ["more.parquet", "roads.parquet"]
    writes = [s for s in lake.sql if s.startswith(("TRUNCATE", "INSERT"))][-2:]
    assert writes[0] == 'TRUNCATE lake."portolake"."roads"'
    assert f"'{first}', '{second}'" in writes[1]
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.0.0", "1.1.0"]


def test_a_breaking_publish_bumps_the_major(lake: Lake) -> None:
    lake.publish()

    version = lake.publish(breaking=True, message="breaking")

    assert version.version == "2.0.0"
    assert version.breaking is True


def test_an_explicit_version_is_used_and_a_duplicate_is_refused(lake: Lake) -> None:
    assert lake.publish(version="3.1.0").version == "3.1.0"

    with pytest.raises(ValueError, match=r"3\.1\.0"):
        lake.publish(version="3.1.0")


def test_removed_assets_leave_the_record_and_the_rows(lake: Lake) -> None:
    first, second = _two_files(lake)

    version = lake.publish(
        assets={"more.parquet": second}, removed={"roads.parquet"}, message="replace"
    )

    assert list(version.assets) == ["more.parquet"]
    insert = [s for s in lake.sql if s.startswith("INSERT")][-1]
    assert first not in insert
    assert second in insert


def test_a_publish_that_only_removes_truncates_and_tags_the_delete_snapshot(lake: Lake) -> None:
    lake.publish()

    version = lake.backend.publish("roads", {}, SCHEMA, False, "drop", removed={"roads.parquet"})

    assert version.version == "1.1.0"
    assert version.assets == {}
    writes = [s for s in lake.sql if s.startswith(("TRUNCATE", "INSERT"))][-1:]
    assert writes == ['TRUNCATE lake."portolake"."roads"']
    assert lake.metadata()["snapshots"][-1]["summary"]["operation"] == "delete"
    assert (
        lake.metadata()["refs"]["v1.1.0"]["snapshot-id"] == lake.metadata()["current-snapshot-id"]
    )


def test_a_publish_onto_an_empty_table_runs_no_truncate_and_tags_the_same_snapshot(
    lake: Lake,
) -> None:
    """DuckDB makes no snapshot for a TRUNCATE of an empty table, so the writer runs none."""
    lake.publish()
    lake.backend.publish("roads", {}, SCHEMA, False, "drop", removed={"roads.parquet"})
    emptied = lake.metadata()["current-snapshot-id"]
    statements = len(lake.sql)

    version = lake.backend.publish("roads", {}, SCHEMA, False, "still empty")

    assert version.version == "1.2.0"
    assert not [s for s in lake.sql[statements:] if s.startswith(("TRUNCATE", "INSERT"))]
    assert lake.metadata()["refs"]["v1.2.0"]["snapshot-id"] == emptied
    empty = lake.source("roads", "empty.parquet", rows=0)
    lake.publish(assets={"empty.parquet": empty}, message="an empty file")
    assert lake.metadata()["refs"]["v1.3.0"]["snapshot-id"] == emptied
    lake.publish(assets={"roads.parquet": lake.source("roads", "roads.parquet")}, message="rows")
    assert lake.metadata()["snapshots"][-1]["summary"]["operation"] == "append"


def test_a_first_version_with_no_rows_is_refused_before_the_table_is_created(lake: Lake) -> None:
    empty = lake.source("roads", "empty.parquet", rows=0)

    with pytest.raises(ValueError, match="no rows"):
        lake.publish(assets={"empty.parquet": empty})

    assert not [s for s in lake.sql if s.startswith("CREATE TABLE")]


def test_a_carried_over_asset_must_exist_locally(lake: Lake) -> None:
    first = lake.source("roads", "roads.parquet")
    lake.publish(assets={"roads.parquet": first})
    (lake.root / "roads" / "roads.parquet").unlink()
    second = lake.source("roads", "more.parquet")

    with pytest.raises(ValueError, match=r"roads/roads\.parquet"):
        lake.publish(assets={"more.parquet": second})


def test_mirrors_and_companions_are_not_table_rows(lake: Lake) -> None:
    data = lake.source("roads", "roads.parquet")
    mirror = lake.source("roads", "items.parquet", columns=[("id", "VARCHAR")])
    thumb = lake.root / "roads" / "roads.thumb.jpg"
    thumb.write_bytes(b"jpg")

    version = lake.publish(
        assets={"roads.parquet": data, "items.parquet": mirror, "roads.thumb.jpg": str(thumb)}
    )

    insert = [s for s in lake.sql if s.startswith("INSERT")][-1]
    assert data in insert
    assert mirror not in insert
    assert "thumb" not in insert
    assert sorted(version.assets) == ["items.parquet", "roads.parquet", "roads.thumb.jpg"]


# --- schema evolution ---


def test_a_new_column_is_added_before_the_rows(lake: Lake) -> None:
    lake.publish()
    wider = lake.source("roads", "wider.parquet", columns=[*POINTS, ("lanes", "INTEGER")])

    lake.publish(assets={"wider.parquet": wider})

    assert 'ALTER TABLE lake."portolake"."roads" ADD COLUMN "lanes" INTEGER' in lake.sql
    assert lake.catalog.columns("portolake", "roads")[-1] == ("lanes", "int")


def test_a_changed_column_type_refuses_the_publish_before_any_write(lake: Lake) -> None:
    lake.publish()
    changed = lake.source("roads", "changed.parquet", columns=[("id", "VARCHAR"), *POINTS[1:]])
    snapshots = len(lake.metadata()["snapshots"])

    with pytest.raises(SchemaChangeError, match="id"):
        lake.publish(assets={"changed.parquet": changed}, removed={"roads.parquet"})

    assert len(lake.metadata()["snapshots"]) == snapshots
    assert not any(s.startswith(("TRUNCATE", "INSERT")) for s in lake.sql[-3:])


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("DECIMAL(10,2)", "DECIMAL(18,4)"),
        ("STRUCT(A INTEGER, B VARCHAR)", "STRUCT(A DOUBLE, B VARCHAR, C INTEGER)"),
    ],
    ids=["decimal-scale", "struct-fields"],
)
def test_a_changed_type_parameter_refuses_the_publish(lake: Lake, before: str, after: str) -> None:
    first = lake.source("roads", "first.parquet", columns=[*POINTS, ("extra", before)])
    lake.publish(assets={"first.parquet": first})
    changed = lake.source("roads", "changed.parquet", columns=[*POINTS, ("extra", after)])

    with pytest.raises(SchemaChangeError, match="extra"):
        lake.publish(assets={"changed.parquet": changed}, removed={"first.parquet"})


def test_a_geometry_column_with_its_crs_matches_the_bare_table_column(lake: Lake) -> None:
    lake.publish()

    lake.publish(assets={"roads.parquet": lake.source("roads", "roads.parquet")})

    assert len(lake.metadata()["snapshots"]) >= 2


# --- the write rules of gpio convert iceberg ---

#: A file with an A5 cell column, which DuckDB reads as UBIGINT.
U64 = [("id", "BIGINT"), ("a5", "UBIGINT"), ("geometry", "GEOMETRY('OGC:CRS84')")]
#: The DESCRIBE of a file whose geometry CRS DuckDB does not read.
BARE = [("id", "BIGINT"), ("geometry", "GEOMETRY")]
PROJJSON_25830 = '{"type": "ProjectedCRS", "id": {"authority": "EPSG", "code": 25830}}'


def _insert(lake: Lake) -> str:
    return next(s for s in lake.sql if s.startswith("INSERT"))


def test_a_new_table_writes_zstd_level_9_data_files(lake: Lake) -> None:
    lake.publish()

    properties = lake.metadata()["properties"]
    assert properties["write.parquet.compression-codec"] == "zstd"
    assert properties["write.parquet.compression-level"] == "9"


def test_a_uint64_column_is_decimal_20_0_in_the_table_and_the_insert(lake: Lake) -> None:
    data = lake.source("roads", "a5.parquet", columns=U64)

    lake.publish(assets={"a5.parquet": data})

    assert ("a5", "decimal(20,0)") in lake.catalog.columns("portolake", "roads")
    assert 'SELECT * REPLACE (CAST("a5" AS DECIMAL(20,0)) AS "a5") FROM ' in _insert(lake)


def test_a_second_version_of_a_uint64_file_adds_no_column_and_changes_no_type(
    lake: Lake,
) -> None:
    data = lake.source("roads", "a5.parquet", columns=U64)
    lake.publish(assets={"a5.parquet": data})

    lake.publish(assets={"a5.parquet": data}, message="second")

    assert len(lake.backend.list_versions("roads")) == 2
    assert not any(s.startswith("ALTER TABLE") for s in lake.sql)


def test_an_srid_crs_that_duckdb_drops_types_the_column_with_its_epsg_code(lake: Lake) -> None:
    data = lake.source(
        "roads",
        "utm.parquet",
        columns=BARE,
        geometry={"geometry": "GeometryType(crs=srid:25830)"},
    )

    lake.publish(assets={"utm.parquet": data})

    assert ("geometry", "geometry(EPSG:25830)") in lake.catalog.columns("portolake", "roads")
    assert 'CAST("geometry" AS GEOMETRY(\'EPSG:25830\')) AS "geometry"' in _insert(lake)


def test_a_projjson_key_crs_resolves_through_the_footer_of_the_file(lake: Lake) -> None:
    data = lake.source(
        "roads",
        "utm.parquet",
        columns=BARE,
        geometry={"geometry": "GeometryType(crs=projjson:the_crs)"},
        footer={"the_crs": PROJJSON_25830},
    )

    lake.publish(assets={"utm.parquet": data})

    assert ("geometry", "geometry(EPSG:25830)") in lake.catalog.columns("portolake", "roads")


def test_a_null_crs_keeps_the_default_geometry_type_and_casts_nothing(lake: Lake) -> None:
    data = lake.source(
        "roads", "ll.parquet", columns=BARE, geometry={"geometry": "GeometryType(crs=<null>)"}
    )

    lake.publish(assets={"ll.parquet": data})

    assert ("geometry", "geometry") in lake.catalog.columns("portolake", "roads")
    assert "REPLACE" not in _insert(lake)


def test_a_crs_with_no_authority_code_refuses_the_publish_before_any_write(lake: Lake) -> None:
    data = lake.source(
        "roads",
        "utm.parquet",
        columns=BARE,
        geometry={"geometry": "GeometryType(crs=projjson:gone)"},
    )

    with pytest.raises(GeometryCrsError, match=r"utm\.parquet.*gone"):
        lake.publish(assets={"utm.parquet": data})

    assert lake.catalog.tables == {}
    assert not any(s.startswith(("CREATE TABLE", "INSERT")) for s in lake.sql)


def test_files_in_two_crs_refuse_the_publish(lake: Lake) -> None:
    utm = lake.source(
        "roads", "utm.parquet", columns=BARE, geometry={"geometry": "GeometryType(crs=srid:25830)"}
    )
    ll = lake.source(
        "roads", "ll.parquet", columns=BARE, geometry={"geometry": "GeometryType(crs=srid:4326)"}
    )

    with pytest.raises(GeometryCrsError, match=r"EPSG:25830, EPSG:4326"):
        lake.publish(assets={"utm.parquet": utm, "ll.parquet": ll})

    assert lake.catalog.tables == {}


def test_a_column_typed_with_its_crs_reads_no_footer(lake: Lake) -> None:
    lake.publish()

    assert not any("parquet_schema" in s for s in lake.sql)
    assert "REPLACE" not in _insert(lake)


# --- partitions ---


def _partition_by_region(lake: Lake) -> None:
    (lake.root / "roads").mkdir()
    (lake.root / "roads" / "collection.json").write_text(
        json.dumps({"partition:keys": [{"name": "region", "type": "string"}]}), encoding="utf-8"
    )


def test_partition_keys_in_collection_json_make_an_identity_spec_and_a_hive_read(
    lake: Lake,
) -> None:
    _partition_by_region(lake)
    path = lake.source("roads", "region=a/part.parquet", columns=[*POINTS, ("region", "VARCHAR")])

    lake.publish(assets={"region=a/part.parquet": path})

    assert "hive_partitioning = true" in lake.sql[0]
    source_id = next(
        f["id"] for f in lake.metadata()["schemas"][-1]["fields"] if f["name"] == "region"
    )
    spec_commit = lake.commits[0]
    assert spec_commit["updates"] == [
        {
            "action": "add-spec",
            "spec": {
                "spec-id": 1,
                "fields": [
                    {
                        "name": "region",
                        "transform": "identity",
                        "source-id": source_id,
                        "field-id": 1000,
                    }
                ],
            },
        },
        {"action": "set-default-spec", "spec-id": -1},
        {"action": "set-properties", "updates": {"portolan.record": "1"}},
    ]
    assert lake.metadata()["default-spec-id"] == 1


def test_a_partition_key_the_files_lack_drops_the_new_table(lake: Lake) -> None:
    _partition_by_region(lake)

    with pytest.raises(ValueError, match="region"):
        lake.publish()

    assert ("portolake", "roads") not in lake.catalog.tables


def test_an_unpartitioned_collection_gets_only_the_record_marker(lake: Lake) -> None:
    lake.publish()

    assert lake.commits[0]["updates"] == [
        {"action": "set-properties", "updates": {"portolan.record": "1"}}
    ]


# --- concurrency ---


def test_a_main_that_moved_between_the_rows_and_the_record_is_a_conflict(lake: Lake) -> None:
    lake.publish()
    original = lake.catalog.add_snapshot

    def racing(ns: str, name: str, operation: str) -> int:
        snapshot_id = original(ns, name, operation)
        if operation == "append":
            original(ns, name, "append")  # another writer lands right after
        return snapshot_id

    lake.catalog.add_snapshot = racing  # type: ignore[method-assign, assignment]

    with pytest.raises(CommitConflictError):
        lake.publish(message="second")


def test_a_failed_record_commit_moves_main_back_to_the_last_version(lake: Lake) -> None:
    """Rows with no record are not a version, so main returns to the snapshot of 1.0.0."""
    lake.publish()
    first = lake.metadata()["current-snapshot-id"]
    lake.catalog.commit_errors = [(500, False)]

    with pytest.raises(RestCatalogError):
        lake.publish(message="second")

    assert lake.metadata()["refs"]["main"]["snapshot-id"] == first
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.0.0"]
    assert lake.backend.get_current_version("roads").version == "1.0.0"


def test_a_failed_first_publish_drops_the_table_it_created(lake: Lake) -> None:
    """Without the drop, the empty table locks its schema and CRS for every later publish."""
    lake.catalog.commit_errors = [None, (500, False)]  # the create lands, the record fails

    with pytest.raises(RestCatalogError):
        lake.publish()

    assert ("portolake", "roads") not in lake.catalog.tables
    assert lake.publish().version == "1.0.0"


def test_a_record_that_landed_despite_an_error_keeps_the_first_table(lake: Lake) -> None:
    lake.catalog.commit_errors = [None, (504, True)]

    assert lake.publish().version == "1.0.0"
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.0.0"]


def test_a_conflict_on_the_new_table_keeps_it(lake: Lake) -> None:
    """A conflict means another writer uses the table, so the failed publish leaves it."""
    lake.catalog.commit_errors = [(409, False)]

    with pytest.raises(CommitConflictError):
        lake.publish()

    assert ("portolake", "roads") in lake.catalog.tables


@pytest.mark.parametrize("change", ["uuid", "tag", "record", "snapshot"])
def test_the_drop_keeps_a_table_that_is_not_only_this_publishs(lake: Lake, change: str) -> None:
    lake.catalog.create_table("portolake", "roads", [("id", "long")])
    metadata = lake.metadata()
    uuid = metadata["table-uuid"]
    if change == "uuid":
        metadata["table-uuid"] = "uuid-of-another-table"
    elif change == "tag":
        metadata["refs"]["audit"] = {"snapshot-id": 1, "type": "tag"}
    elif change == "record":
        metadata["properties"][property_key("1.0.0")] = "{}"
    else:
        lake.catalog.add_snapshot("portolake", "roads", "append")  # another writer's rows

    lake.backend._drop_new_table("portolake", "roads", uuid)

    assert ("portolake", "roads") in lake.catalog.tables


def test_a_record_commit_that_landed_despite_an_error_is_a_publish(lake: Lake) -> None:
    lake.publish()
    lake.catalog.commit_errors = [(504, True)]

    version = lake.publish(message="second")

    assert version.version == "1.1.0"
    assert lake.backend.get_current_version("roads").version == "1.1.0"


def test_a_rolled_back_asset_does_not_return_with_the_next_publish(lake: Lake) -> None:
    """With main on a snapshot no tag names, the base is its nearest tagged ancestor."""
    lake.publish(assets={"a.parquet": lake.source("roads", "a.parquet")})
    lake.publish(assets={"b.parquet": lake.source("roads", "b.parquet")}, message="a+b")
    lake.backend.rollback("roads", "1.0.0")
    lake.catalog.add_snapshot("portolake", "roads", "append")  # another writer, no record

    version = lake.publish(assets={"c.parquet": lake.source("roads", "c.parquet")}, message="a+c")

    assert sorted(version.assets) == ["a.parquet", "c.parquet"]


def test_the_newest_of_two_tags_on_one_snapshot_is_current(lake: Lake) -> None:
    lake.publish()
    lake.backend.publish("roads", {}, SCHEMA, False, "drop", removed={"roads.parquet"})
    empty = lake.source("roads", "empty.parquet", rows=0)

    lake.publish(assets={"empty.parquet": empty}, message="an empty file")

    assert lake.backend.get_current_version("roads").version == "1.2.0"
    version = lake.publish(assets={"more.parquet": lake.source("roads", "more.parquet")})
    assert sorted(version.assets) == ["empty.parquet", "more.parquet"]


# --- current and rollback ---


def test_the_current_version_follows_main(lake: Lake) -> None:
    lake.publish()
    lake.publish(message="second")

    assert lake.backend.get_current_version("roads").version == "1.1.0"


def test_rollback_moves_main_to_the_tagged_snapshot(lake: Lake) -> None:
    lake.publish()
    lake.publish(message="second")
    before = lake.metadata()["current-snapshot-id"]
    target = lake.metadata()["refs"]["v1.0.0"]["snapshot-id"]

    restored = lake.backend.rollback("roads", "1.0.0")

    assert restored.version == "1.0.0"
    assert lake.commits[-1] == {
        "requirements": _guard(before),
        "updates": [
            {
                "action": "set-snapshot-ref",
                "ref-name": "main",
                "type": "branch",
                "snapshot-id": target,
            }
        ],
    }
    assert lake.backend.get_current_version("roads").version == "1.0.0"
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.0.0", "1.1.0"]


def test_a_publish_after_a_rollback_bumps_from_the_newest_version(lake: Lake) -> None:
    lake.publish()
    lake.publish(message="second")
    lake.backend.rollback("roads", "1.0.0")

    version = lake.publish(message="third")

    assert version.version == "1.2.0"
    assert sorted(version.assets) == ["roads.parquet"]


def test_rollback_to_an_unknown_version_raises(lake: Lake) -> None:
    lake.publish()

    with pytest.raises(ValueError, match=r"9\.9\.9"):
        lake.backend.rollback("roads", "9.9.9")


def test_rollback_without_a_table_raises_file_not_found(lake: Lake) -> None:
    with pytest.raises(FileNotFoundError):
        lake.backend.rollback("roads", "1.0.0")


def test_an_untagged_main_reports_the_newest_version(lake: Lake) -> None:
    """A snapshot another writer made is current, but it is not a Portolan version."""
    lake.publish()
    lake.catalog.add_snapshot("portolake", "roads", "append")

    assert lake.backend.get_current_version("roads").version == "1.0.0"


# --- prune ---


def _three_versions(lake: Lake) -> None:
    lake.publish()
    lake.publish(message="second")
    lake.publish(message="third")


def test_prune_dry_run_names_the_victims_and_commits_nothing(lake: Lake) -> None:
    _three_versions(lake)
    commits = len(lake.commits)

    pruned = lake.backend.prune("roads", keep=1, dry_run=True)

    assert [v.version for v in pruned] == ["1.0.0", "1.1.0"]
    assert len(lake.commits) == commits
    assert len(lake.backend.list_versions("roads")) == 3


def test_prune_removes_the_tags_the_records_and_the_snapshots(lake: Lake) -> None:
    _three_versions(lake)
    metadata = lake.metadata()
    newest = metadata["refs"]["v1.2.0"]["snapshot-id"]
    newest_ms = next(s["timestamp-ms"] for s in metadata["snapshots"] if s["snapshot-id"] == newest)
    # The two tagged victims and the two untagged delete snapshots before them.
    victims = [s["snapshot-id"] for s in metadata["snapshots"] if s["timestamp-ms"] < newest_ms]
    assert len(victims) == 4

    pruned = lake.backend.prune("roads", keep=1, dry_run=False)

    assert [v.version for v in pruned] == ["1.0.0", "1.1.0"]
    assert lake.commits[-1]["updates"] == [
        {"action": "remove-snapshot-ref", "ref-name": "v1.0.0"},
        {"action": "remove-snapshot-ref", "ref-name": "v1.1.0"},
        {"action": "remove-properties", "removals": [property_key("1.0.0"), property_key("1.1.0")]},
        {"action": "remove-snapshots", "snapshot-ids": victims},
    ]
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.2.0"]
    assert {s["snapshot-id"] for s in lake.metadata()["snapshots"]}.isdisjoint(victims)


def test_prune_is_guarded_on_main_and_keeps_a_snapshot_a_branch_points_at(lake: Lake) -> None:
    _three_versions(lake)
    metadata = lake.metadata()
    first = metadata["refs"]["v1.0.0"]["snapshot-id"]
    delete_snapshot = metadata["snapshots"][1]["snapshot-id"]
    metadata["refs"]["audit"] = {"snapshot-id": delete_snapshot, "type": "branch"}

    lake.backend.prune("roads", keep=1, dry_run=False)

    commit = lake.commits[-1]
    assert commit["requirements"] == _guard(metadata["current-snapshot-id"])
    removed = next(u for u in commit["updates"] if u["action"] == "remove-snapshots")
    assert first in removed["snapshot-ids"]
    assert delete_snapshot not in removed["snapshot-ids"]


def test_prune_keeps_a_snapshot_another_ref_points_at(lake: Lake) -> None:
    """The tag of a pruned version goes. A user tag on the same snapshot keeps the snapshot."""
    _three_versions(lake)
    metadata = lake.metadata()
    tagged = metadata["refs"]["v1.1.0"]["snapshot-id"]
    metadata["refs"]["audit-2026"] = {"snapshot-id": tagged, "type": "tag"}

    pruned = lake.backend.prune("roads", keep=1, dry_run=False)

    assert [v.version for v in pruned] == ["1.0.0", "1.1.0"]
    removed = next(u for u in lake.commits[-1]["updates"] if u["action"] == "remove-snapshots")
    assert tagged not in removed["snapshot-ids"]
    assert "v1.1.0" not in lake.metadata()["refs"]
    assert lake.metadata()["refs"]["audit-2026"]["snapshot-id"] == tagged


def test_prune_keeps_the_current_version_even_when_it_is_old(lake: Lake) -> None:
    _three_versions(lake)
    lake.backend.rollback("roads", "1.0.0")

    pruned = lake.backend.prune("roads", keep=1, dry_run=False)

    assert [v.version for v in pruned] == ["1.1.0"]
    assert [v.version for v in lake.backend.list_versions("roads")] == ["1.0.0", "1.2.0"]


def test_prune_with_nothing_beyond_keep_returns_nothing(lake: Lake) -> None:
    _three_versions(lake)

    assert lake.backend.prune("roads", keep=3, dry_run=False) == []
    assert lake.backend.prune("missing", keep=1, dry_run=False) == []


def test_prune_deletes_the_data_files_only_the_victims_reach(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Merge-on-read keeps an old data file live until something deletes it."""
    _three_versions(lake)
    metadata = lake.metadata()
    first = metadata["refs"]["v1.0.0"]["snapshot-id"]
    second = metadata["refs"]["v1.1.0"]["snapshot-id"]
    third = metadata["refs"]["v1.2.0"]["snapshot-id"]
    shared = "s3://warehouse/portolake/roads/data/shared.parquet"
    gone = "s3://warehouse/portolake/roads/data/gone.parquet"
    deletes = "s3://warehouse/portolake/roads/data/gone-deletes.puffin"
    lake.connection.files[("portolake", "roads", first)] = [("DATA", "ADDED", "EXISTING", gone)]
    lake.connection.files[("portolake", "roads", second)] = [
        ("DATA", "EXISTING", "EXISTING", gone),
        ("DELETE", "ADDED", "POSITION_DELETES", deletes),
        ("DATA", "ADDED", "EXISTING", shared),
    ]
    lake.connection.files[("portolake", "roads", third)] = [
        ("DATA", "EXISTING", "EXISTING", shared)
    ]
    deleted: list[str] = []
    monkeypatch.setattr("portolan_cli.api.delete_file", lambda url, **kwargs: deleted.append(url))

    lake.backend.prune("roads", keep=1, dry_run=False)

    assert sorted(deleted) == sorted([gone, deletes])


def _prune_oldest_with_files(
    lake: Lake, monkeypatch: pytest.MonkeyPatch, files: list[str]
) -> list[str]:
    """Give version 1.0.0's snapshot ``files``, prune it, and return what was deleted."""
    first = lake.metadata()["refs"]["v1.0.0"]["snapshot-id"]
    lake.connection.files[("portolake", "roads", first)] = [
        ("DATA", "ADDED", "EXISTING", url) for url in files
    ]
    deleted: list[str] = []
    monkeypatch.setattr("portolan_cli.api.delete_file", lambda url, **kwargs: deleted.append(url))
    lake.backend.prune("roads", keep=2, dry_run=False)
    return deleted


def test_prune_never_deletes_a_file_outside_the_table_location(
    lake: Lake, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The manifests name the files. A path outside the table is skipped, not deleted."""
    _three_versions(lake)
    inside = "s3://warehouse/portolake/roads/data/gone.parquet"
    elsewhere = "s3://warehouse/portolake/other/data/theirs.parquet"
    traversal = "s3://warehouse/portolake/roads/../other/data/theirs.parquet"

    deleted = _prune_oldest_with_files(lake, monkeypatch, [inside, elsewhere, traversal])

    assert deleted == [inside]
    assert elsewhere in caplog.text
    assert traversal in caplog.text


def test_prune_deletes_nothing_when_the_catalog_moves_the_table_location(
    lake: Lake, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The location comes from the catalog too. One that is not <warehouse>/ns/name is refused."""
    _three_versions(lake)
    lake.metadata()["location"] = "s3://warehouse"

    deleted = _prune_oldest_with_files(
        lake, monkeypatch, ["s3://warehouse/other/data/theirs.parquet"]
    )

    assert deleted == []
    assert "deleted no file" in caplog.text


def test_a_record_href_that_leaves_the_catalog_is_refused(lake: Lake, tmp_path: Path) -> None:
    """The record is catalog data. An href with .. must not read a file outside the catalog."""
    lake.publish()
    record = json.loads(lake.metadata()["properties"][property_key("1.0.0")])
    record["assets"]["roads.parquet"]["href"] = "../../outside.parquet"
    lake.metadata()["properties"][property_key("1.0.0")] = json.dumps(record)
    (tmp_path / "outside.parquet").write_bytes(b"x")

    with pytest.raises(ValueError, match="does not stay inside the catalog"):
        lake.publish(assets={}, message="second")

    with pytest.raises(ValueError, match="does not stay inside the catalog"):
        lake.backend.pull(remote_url="gs://b/c", local_root=tmp_path / "pulled", collection="roads")


def test_a_failed_file_delete_does_not_fail_the_prune(
    lake: Lake, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _three_versions(lake)
    first = lake.metadata()["refs"]["v1.0.0"]["snapshot-id"]
    lake.connection.files[("portolake", "roads", first)] = [
        ("DATA", "ADDED", "EXISTING", "s3://warehouse/portolake/roads/data/gone.parquet")
    ]

    def refuse(url: str, **kwargs: Any) -> None:
        raise OSError("access denied")

    monkeypatch.setattr("portolan_cli.api.delete_file", refuse)

    pruned = lake.backend.prune("roads", keep=2, dry_run=False)

    assert [v.version for v in pruned] == ["1.0.0"]
    assert "gone.parquet" in caplog.text


# --- legacy tables ---


def _legacy_table(lake: Lake) -> None:
    lake.catalog.create_table(
        "portolake", "old", [("id", "long"), ("geometry", "binary")], format_version=2
    )
    snapshot_id = lake.catalog.add_snapshot("portolake", "old", "append")
    summary = lake.metadata("old")["snapshots"][-1]["summary"]
    summary["portolake.version"] = "1.0.0"
    summary["portolake.assets"] = json.dumps(
        {"old.parquet": {"sha256": "a", "size_bytes": 1, "href": "old/old.parquet"}}
    )
    assert snapshot_id


def test_a_legacy_table_is_listed_and_current_but_refuses_writes(lake: Lake) -> None:
    _legacy_table(lake)

    assert [v.version for v in lake.backend.list_versions("old")] == ["1.0.0"]
    assert lake.backend.get_current_version("old").assets["old.parquet"].href == "old/old.parquet"
    with pytest.raises(LegacyTableError, match="read-only"):
        lake.publish("old")
    with pytest.raises(LegacyTableError):
        lake.backend.rollback("old", "1.0.0")
    with pytest.raises(LegacyTableError):
        lake.backend.prune("old", keep=1, dry_run=False)


# --- drift and push ---


def test_check_drift_reports_the_current_version(lake: Lake) -> None:
    lake.publish()

    report = lake.backend.check_drift("roads")

    assert report["has_drift"] is False
    assert report["local_version"] == "1.0.0"
    assert lake.backend.check_drift("missing")["local_version"] is None


def test_push_is_blocked_with_a_message_for_each_case(lake: Lake) -> None:
    assert lake.backend.supports_push() is False
    assert "add" in lake.backend.push_blocked_message("gs://bucket/c").lower()
    assert "not supported" in lake.backend.push_blocked_message(None).lower()
