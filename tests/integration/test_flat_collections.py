"""Collection creation must preserve a flat collection layout."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import pytest
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

from portolan_cli.add import add, add_directory, run_add
from portolan_cli.catalog import init_catalog
from portolan_cli.cli import cli
from portolan_cli.external import add_external
from portolan_cli.scan.core import scan_directory
from portolan_core.errors import NestedCollectionError

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.integration

_SOURCE = Path(__file__).parents[1] / "fixtures" / "vector" / "valid" / "points.parquet"


def _source(root: Path, directory: str, fixture: Path) -> Path:
    path = root / directory / fixture.name
    path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(fixture, path)
    return path


def _snapshot(root: Path) -> dict[Path, tuple[int, bytes]]:
    return {
        path.relative_to(root): (path.stat().st_mtime_ns, path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("order", ["together", "outer-first", "inner-first"])
def test_refuses_new_nesting(tmp_path: Path, valid_points_geojson: Path, order: str) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    outer = _source(tmp_path, "col", valid_points_geojson)
    inner = _source(tmp_path, "col/sub", valid_points_geojson)
    paths = [tmp_path]
    if order != "together":
        first, second = (outer, inner) if order == "outer-first" else (inner, outer)
        assert run_add([first], tmp_path, generate_thumbnails=False).added
        paths = [second]
    assert any(
        issue.issue_type.value == "nested_collection" for issue in scan_directory(tmp_path).issues
    )
    before = _snapshot(tmp_path)
    result = CliRunner().invoke(
        cli,
        [
            "--format",
            "json",
            "add",
            "--no-thumbnails",
            "--portolan-dir",
            str(tmp_path),
            *map(str, paths),
        ],
    )
    assert result.exit_code == 1, result.output
    envelope = json.loads(result.stdout)
    assert envelope["success"] is False
    assert envelope["errors"][0]["type"] == "NestedCollectionError"
    message = envelope["errors"][0]["message"]
    assert "'col/sub'" in message
    assert "'col'" in message
    assert ("outside" if order == "outer-first" else "becomes a catalog") in message
    assert _snapshot(tmp_path) == before


def test_scan_reports_prospective_nesting(tmp_path: Path, valid_points_geojson: Path) -> None:
    _source(tmp_path, "col", valid_points_geojson)
    _source(tmp_path, "col/sub", valid_points_geojson)
    result = scan_directory(tmp_path)
    issues = [issue for issue in result.issues if issue.issue_type.value == "nested_collection"]
    assert issues
    assert result.has_errors
    assert "col/sub" in issues[0].message
    assert "subdirectory" in issues[0].message


@pytest.mark.skipif(
    os.name == "nt" or getattr(os, "geteuid", lambda: 0)() == 0,
    reason="Requires POSIX directory permissions and an unprivileged user",
)
@pytest.mark.parametrize("command", ["add", "add-external"])
def test_add_unreadable_descendant_reports_refusal(
    tmp_path: Path, valid_points_geojson: Path, command: str
) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    source = _source(tmp_path, "col", valid_points_geojson)
    child = source.parent / "unreadable"
    child.mkdir()
    (child / "collection.json").write_text("{}", encoding="utf-8")
    before = _snapshot(tmp_path)
    child.chmod(0)
    try:
        args = (
            [str(source)]
            if command == "add"
            else ["https://example.com/data.parquet", "--collection", "col", "--license", "CC0-1.0"]
        )
        result = CliRunner().invoke(
            cli, [command, "--json", "--portolan-dir", str(tmp_path), *args]
        )
    finally:
        child.chmod(0o755)
    assert result.exit_code == 1, result.output
    error = json.loads(result.stdout)["errors"][0]
    assert error["type"] == "PermissionError"
    assert "unreadable" in error["message"]
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("directory", [False, True])
def test_direct_add_refuses_before_writing(
    tmp_path: Path, valid_points_geojson: Path, directory: bool
) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    outer = _source(tmp_path, "col", valid_points_geojson)
    inner = _source(tmp_path, "col/sub", valid_points_geojson)
    assert run_add([outer], tmp_path, generate_thumbnails=False).added
    before = _snapshot(tmp_path)
    operation = add_directory if directory else add
    with pytest.raises(ValueError, match="subdirectory"):
        operation(
            path=inner.parent if directory else inner,
            catalog_root=tmp_path,
            collection_id="col/sub",
        )
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("existing", ["col", "col/sub"])
def test_external_add_refuses_nested_target(
    tmp_path: Path, valid_points_geojson: Path, existing: str
) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    source = _source(tmp_path, existing, valid_points_geojson)
    assert run_add([source], tmp_path, generate_thumbnails=False).added
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="subdirectory"):
        add_external(
            catalog_root=tmp_path,
            url="https://example.com/data.parquet",
            collection_id="col/sub" if existing == "col" else "col",
            license="CC-BY-4.0",
        )
    assert _snapshot(tmp_path) == before


_directories = st.lists(st.sampled_from(["a", "b", "c"]), min_size=1, max_size=3).map("/".join)


@given(
    st.lists(st.lists(_directories, min_size=1, max_size=3, unique=True), min_size=1, max_size=4)
)
@settings(max_examples=15, deadline=None)
def test_add_sequence_preserves_flat_collections(batches: list[list[str]]) -> None:
    with TemporaryDirectory() as directory:
        root = Path(directory)
        init_catalog(root, license_id="CC-BY-4.0")
        for batch in batches:
            paths = [_source(root, collection, _SOURCE) for collection in batch]
            before = _snapshot(root)
            existing = {path.parent for path in root.rglob("collection.json")}
            targets = existing | {path.parent for path in paths}
            if any(not targets.isdisjoint(path.parents) for path in targets):
                with pytest.raises(NestedCollectionError, match="collection"):
                    run_add(paths, root, generate_thumbnails=False)
                assert _snapshot(root) == before
            else:
                assert not run_add(paths, root, generate_thumbnails=False).failures
            collections = {path.parent for path in root.rglob("collection.json")}
            assert all(collections.isdisjoint(path.parents) for path in collections)


def test_scan_dry_run_reports_conflict_without_writing(
    tmp_path: Path, valid_points_geojson: Path
) -> None:
    _source(tmp_path, "col", valid_points_geojson)
    _source(tmp_path, "col/sub", valid_points_geojson)
    before = _snapshot(tmp_path)
    result = CliRunner().invoke(cli, ["scan", str(tmp_path), "--fix", "--dry-run", "--strict"])
    assert result.exit_code == 1, result.output
    assert "col/sub" in result.output
    assert "subdirectory" in result.output
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("table_first", [False, True])
def test_standalone_table_cannot_nest(
    tmp_path: Path, valid_points_geojson: Path, table_first: bool
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    outer = _source(tmp_path, "col", valid_points_geojson)
    table = tmp_path / "col" / "sub" / "table.csv"
    table.parent.mkdir()
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    first, second = (table, outer) if table_first else (outer, table)
    assert run_add([first], tmp_path, generate_thumbnails=False).added
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="col/sub"):
        run_add([second], tmp_path, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before


@pytest.fixture
def legacy_catalog(tmp_path: Path, valid_points_geojson: Path) -> Path:
    from portolan_cli.stac import create_collection
    from portolan_core.json_io import write_json_atomic

    root = tmp_path / "legacy"
    init_catalog(root, license_id="CC-BY-4.0")
    inner = _source(root, "col/sub", valid_points_geojson)
    assert run_add([inner], root, generate_thumbnails=False).added
    outer = _source(root, "col", valid_points_geojson)
    collection = create_collection(
        collection_id="col", title="Col", description="Col", license="CC-BY-4.0"
    )
    write_json_atomic(outer.parent / "collection.json", collection.to_dict())
    assert run_add([outer], root, generate_thumbnails=False).added
    return root


def test_existing_nested_collections_can_be_updated_and_removed(legacy_catalog: Path) -> None:
    for directory in ("col", "col/sub"):
        source = legacy_catalog / directory / "points.geojson"
        data = json.loads(source.read_text())
        data["features"][0]["properties"]["updated"] = True
        source.write_text(json.dumps(data), encoding="utf-8")
        outcome = run_add([source], legacy_catalog, generate_thumbnails=False)
        assert not outcome.failures, outcome.failures
        assert [item.collection_id for item in outcome.added] == [directory]
    asset = legacy_catalog / "col/sub/points.parquet"
    result = CliRunner().invoke(
        cli, ["rm", "--portolan-dir", str(legacy_catalog), "--force", str(asset)]
    )
    assert result.exit_code == 0, result.output
    assert not asset.exists()
    assert (legacy_catalog / "col/collection.json").exists()
    assert (legacy_catalog / "col/sub/collection.json").exists()


@pytest.mark.usefixtures("_aws_env")
@pytest.mark.parametrize("order", [("col", "col/sub"), ("col/sub", "col")])
def test_existing_nested_collections_can_be_pushed_and_pulled(
    legacy_catalog: Path, s3_bucket: tuple[str, str], order: tuple[str, str]
) -> None:
    import boto3

    from portolan_cli.sync.pull import pull
    from portolan_cli.sync.push import push

    bucket, endpoint = s3_bucket
    remote = f"s3://{bucket}/catalog"
    client = boto3.client("s3", endpoint_url=endpoint)
    target = legacy_catalog.parent / "pulled"
    init_catalog(target, license_id="CC-BY-4.0")

    def children(key: str) -> set[str]:
        data = json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())
        return {link["href"].removeprefix("./") for link in data["links"] if link["rel"] == "child"}

    published: set[str] = set()
    for collection in order:
        pushed = push(catalog_root=legacy_catalog, collection=collection, destination=remote)
        assert pushed.success, pushed.errors
        published.add(collection)
        expected = ({"col/collection.json"} if "col" in published else set()) | (
            {"col/catalog.json"} if "col/sub" in published else set()
        )
        assert children("catalog/catalog.json") == expected
        keys = {
            item["Key"]
            for item in client.list_objects_v2(Bucket=bucket, Prefix="catalog/").get("Contents", [])
        }
        assert ("catalog/col/collection.json" in keys) == ("col" in published)
        assert ("catalog/col/catalog.json" in keys) == ("col/sub" in published)
        assert ("catalog/col/sub/collection.json" in keys) == ("col/sub" in published)
        if "col/sub" in published:
            assert children("catalog/col/catalog.json") == {"sub/collection.json"}
        pulled = pull(remote_url=remote, local_root=target, collection=collection, stac_tree=True)
        assert pulled.success, pulled
        assert (target / collection / "collection.json").is_file()
        assert (target / collection / "points.parquet").read_bytes() == (
            legacy_catalog / collection / "points.parquet"
        ).read_bytes()


@pytest.mark.parametrize("csv_data", ["lat,lon\n1,2\n", "name,value\nA,1\n"])
def test_refuses_csv_before_conversion(
    tmp_path: Path, valid_points_geojson: Path, monkeypatch: pytest.MonkeyPatch, csv_data: str
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    outer = _source(tmp_path, "col", valid_points_geojson)
    assert run_add([outer], tmp_path, generate_thumbnails=False).added
    csv_file = tmp_path / "col" / "nested" / "data.csv"
    csv_file.parent.mkdir()
    csv_file.write_text(csv_data, encoding="utf-8")
    before = _snapshot(tmp_path)

    def no_conversion(*_args: object, **_kwargs: object) -> None:
        pytest.fail("A refused file reached conversion")

    monkeypatch.setattr("geoparquet_io.convert", no_conversion)
    with pytest.raises(ValueError, match="outside"):
        run_add([csv_file], tmp_path, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before


def test_whole_batch_refused(tmp_path: Path, valid_points_geojson: Path) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    for directory in ("col", "col/sub", "unrelated/theme/roads"):
        _source(tmp_path, directory, valid_points_geojson)
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="becomes a catalog"):
        run_add([tmp_path], tmp_path, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("existing_host", [False, True])
@pytest.mark.parametrize("plugin_mode", [None, "declines", "pinned"])
def test_csv_beside_raster_respects_selected_handler(
    tmp_path: Path,
    valid_rgb_cog: Path,
    existing_host: bool,
    plugin_mode: str | None,
    register_plugin: Callable[..., None],
) -> None:
    from portolan_cli.hookspecs import hookimpl
    from portolan_core.config import set_setting
    from tests.unit.plugins.stub_handler import StubHandler

    class DeclinesCSV(StubHandler):
        def claims(self, path: Path) -> bool:
            return False

    class CSVPlugin:
        @hookimpl
        def portolan_formats(self) -> list[StubHandler]:
            return [DeclinesCSV("special-csv", frozenset({".csv"}))]

    if plugin_mode is not None:
        register_plugin(CSVPlugin())
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    raster = _source(tmp_path, "col/scene", valid_rgb_cog)
    if existing_host:
        assert run_add([raster], tmp_path, generate_thumbnails=False).added
    table = raster.with_suffix(".csv")
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    paths = [table] if existing_host else [raster, table]
    if plugin_mode == "pinned":
        set_setting(tmp_path, "conversion.handlers.csv", "special-csv")
        before = _snapshot(tmp_path)
        with pytest.raises(NestedCollectionError, match="col/scene"):
            run_add(paths, tmp_path, generate_thumbnails=False)
        assert _snapshot(tmp_path) == before
        return
    result = run_add(paths, tmp_path, generate_thumbnails=False)
    assert result.failures == []
    assert not any(
        i.issue_type.value == "nested_collection" for i in scan_directory(tmp_path).issues
    )
    assert {p.parent for p in tmp_path.rglob("collection.json")} == {tmp_path / "col"}
    assert any(table.name in p.read_text() for p in raster.parent.glob("*.json"))
    assert not list(tmp_path.rglob("*.backup"))


@pytest.mark.parametrize("file_type", ["csv", "parquet"])
def test_geospatial_table_beside_raster_is_a_new_target(
    tmp_path: Path, valid_rgb_cog: Path, valid_points_parquet: Path, file_type: str
) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    raster = _source(tmp_path, "col/scene", valid_rgb_cog)
    if file_type == "csv":
        table = raster.parent / "points.csv"
        table.write_text("lat,lon\n1,2\n", encoding="utf-8")
    else:
        table = _source(tmp_path, "col/scene", valid_points_parquet)
    before = _snapshot(tmp_path)
    with pytest.raises(ValueError, match="becomes a catalog"):
        run_add([raster, table], tmp_path, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("existing_host", [False, True])
def test_plain_parquet_plugin_does_not_make_a_companion_a_collection(
    tmp_path: Path, valid_rgb_cog: Path, register_plugin: Callable[..., None], existing_host: bool
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_cli.hookspecs import hookimpl
    from tests.unit.plugins.stub_handler import StubHandler

    class ParquetPlugin:
        @hookimpl
        def portolan_formats(self) -> list[StubHandler]:
            return [StubHandler("plain-parquet", frozenset({".parquet"}))]

    register_plugin(ParquetPlugin())
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    raster = _source(tmp_path, "col/scene", valid_rgb_cog)
    if existing_host:
        assert run_add([raster], tmp_path, generate_thumbnails=False).added
    table = raster.parent / "table.parquet"
    pq.write_table(pa.table({"value": [1]}), table)
    paths = [table] if existing_host else [raster, table]
    assert not any(
        i.issue_type.value == "nested_collection" for i in scan_directory(tmp_path).issues
    )
    result = run_add(paths, tmp_path, generate_thumbnails=False)
    assert result.failures == []
    assert {p.parent for p in tmp_path.rglob("collection.json")} == {tmp_path / "col"}
    assert any(table.name in p.read_text() for p in raster.parent.glob("*.json"))


@pytest.fixture
def nested_csv(tmp_path: Path, valid_points_geojson: Path) -> Path:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    outer = _source(tmp_path, "col", valid_points_geojson)
    assert run_add([outer], tmp_path, generate_thumbnails=False).added
    source = tmp_path / "col/sub/data.csv"
    source.parent.mkdir()
    source.write_text("lat,lon\n1,2\n", encoding="utf-8")
    return source


def test_force_reused_spatial_csv_refused_before_preparation(
    tmp_path: Path, nested_csv: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.formats import in_run, is_geoparquet
    from portolan_cli.preparation import convert_vector
    from portolan_core.run_state import RunState

    with in_run(RunState.open(tmp_path)):
        output = convert_vector(nested_csv, nested_csv.parent, tmp_path)
    assert is_geoparquet(output)
    nested_csv.write_text("name,value\nA,1\n", encoding="utf-8")
    before = _snapshot(tmp_path)

    def no_preparation(*_args: object, **_kwargs: object) -> None:
        pytest.fail("A reused spatial output reached preparation")

    monkeypatch.setattr("portolan_cli.add.prepare_item", no_preparation)
    with pytest.raises(NestedCollectionError, match="outside 'col'"):
        run_add([nested_csv], tmp_path, force=True, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before


def test_prepared_target_checked_when_csv_probe_misses_geometry(
    tmp_path: Path, nested_csv: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("portolan_cli.add._csv_has_geometry", lambda *_args, **_kwargs: False)
    with pytest.raises(NestedCollectionError, match="outside 'col'"):
        run_add([nested_csv], tmp_path, generate_thumbnails=False)
    assert not (nested_csv.parent / "collection.json").exists()
    assert not (tmp_path / "col/catalog.json").exists()


def test_force_does_not_infer_geometry_from_unowned_parquet(
    tmp_path: Path, nested_csv: Path
) -> None:
    nested_csv.write_text("name,value\nA,1\n", encoding="utf-8")
    output = nested_csv.with_suffix(".parquet")
    shutil.copyfile(_SOURCE, output)
    before = _snapshot(tmp_path)
    result = run_add([nested_csv], tmp_path, force=True, generate_thumbnails=False)
    assert [failure.path for failure in result.failures] == [nested_csv]
    assert "Tabular data support is disabled" in result.failures[0].error
    assert _snapshot(tmp_path) == before


@pytest.mark.parametrize("existing_outer", [False, True])
@pytest.mark.parametrize("prefix", ["", "region/"])
def test_failed_companion_host_cannot_create_a_nested_table(
    tmp_path: Path,
    valid_points_geojson: Path,
    monkeypatch: pytest.MonkeyPatch,
    prefix: str,
    existing_outer: bool,
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    set_setting(tmp_path, "tabular.convert", True)
    outer = _source(tmp_path, f"{prefix}col", valid_points_geojson)
    if existing_outer:
        assert run_add([outer], tmp_path, generate_thumbnails=False).added
    updated = _source(tmp_path, f"{prefix}unrelated/theme/roads", valid_points_geojson)
    assert run_add([updated], tmp_path, generate_thumbnails=False).added
    for source in (outer, updated):
        content = json.loads(source.read_text())
        content["features"][0]["properties"]["changed"] = "new value"
        source.write_text(json.dumps(content), encoding="utf-8")
    fresh = _source(tmp_path, f"{prefix}unrelated/theme/places", valid_points_geojson)
    raster = outer.parent / "scene" / "scene.tif"
    raster.parent.mkdir()
    raster.write_bytes(b"not a raster")
    table = raster.with_suffix(".csv")
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    before = _snapshot(tmp_path)

    def no_tabular_conversion(*_args: object, **_kwargs: object) -> None:
        pytest.fail("A refused table reached conversion")

    monkeypatch.setattr("portolan_cli.add.convert_tabular", no_tabular_conversion)
    with pytest.raises(NestedCollectionError, match=f"{prefix}col/scene"):
        run_add(
            [outer, updated, fresh, raster, table],
            tmp_path,
            force=True,
            reconvert=True,
            generate_thumbnails=False,
        )
    assert not (table.parent / "collection.json").exists()
    assert _snapshot(tmp_path) == before


def test_failed_host_target_is_not_carried_by_a_disabled_table(tmp_path: Path) -> None:
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    outer = tmp_path / "col"
    scene = outer / "scene"
    (scene / ".portolan").mkdir(parents=True)
    (scene / ".portolan/config.yaml").write_text("tabular:\n  enabled: true\n")
    raster = scene / "scene.tif"
    raster.write_bytes(b"not a raster")
    inner_table = scene / "table.csv"
    outer_table = outer / "table.csv"
    for table in (inner_table, outer_table):
        table.write_text("name,value\nA,1\n", encoding="utf-8")
    result = run_add([outer_table, raster, inner_table], tmp_path, generate_thumbnails=False)
    assert {failure.path for failure in result.failures} == {outer_table, raster}
    assert [item.collection_id for item in result.added] == ["col/scene"]
    assert {p.parent for p in tmp_path.rglob("collection.json")} == {scene}


@pytest.mark.parametrize("fresh_ancestor", [False, True])
def test_valid_companion_allows_independent_conversion(
    tmp_path: Path, valid_rgb_cog: Path, valid_points_geojson: Path, fresh_ancestor: bool
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    raster = _source(tmp_path, "col/scene", valid_rgb_cog)
    table = raster.with_suffix(".csv")
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    unrelated = _source(tmp_path, "col" if fresh_ancestor else "other/roads", valid_points_geojson)
    outcome = run_add([unrelated, raster, table], tmp_path, generate_thumbnails=False, workers=2)
    assert outcome.failures == []
    assert {p.parent for p in tmp_path.rglob("collection.json")} == {
        tmp_path / "col",
        unrelated.parent,
    }
    assert unrelated.with_suffix(".parquet").is_file()
    assert any(table.name in p.read_text() for p in raster.parent.glob("*.json"))


@pytest.mark.parametrize("workers", [1, 2])
def test_late_nested_refusal_preserves_existing_raster_bytes(
    tmp_path: Path, valid_rgb_cog: Path, valid_points_geojson: Path, workers: int
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    outer = _source(tmp_path, "col", valid_points_geojson)
    invalid = outer.parent / "scene/scene.tif"
    invalid.parent.mkdir()
    invalid.write_bytes(b"not a raster")
    valid = _source(tmp_path, "other/scene", valid_rgb_cog)
    for raster in (invalid, valid):
        raster.with_suffix(".csv").write_text("name,value\nA,1\n")
    before = _snapshot(tmp_path)
    with pytest.raises(NestedCollectionError, match="col/scene"):
        run_add(
            [outer, invalid, invalid.with_suffix(".csv"), valid, valid.with_suffix(".csv")],
            tmp_path,
            generate_thumbnails=False,
            workers=workers,
        )
    after = _snapshot(tmp_path)
    assert {path: after[path] for path in before} == before
    assert not list(tmp_path.rglob("collection.json"))
    assert not list(tmp_path.rglob("*.backup"))


def test_tabular_target_cannot_replace_organizer_above_collection(
    tmp_path: Path, valid_points_geojson: Path
) -> None:
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "tabular.enabled", True)
    child = _source(tmp_path, "theme/child", valid_points_geojson)
    assert run_add([child], tmp_path, generate_thumbnails=False).added
    organizer = tmp_path / "theme/catalog.json"
    organizer.rename(organizer.with_name("collection.json"))
    table = tmp_path / "theme/data.csv"
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    independent = _source(tmp_path, "independent", valid_points_geojson)
    before = _snapshot(tmp_path)

    assert any(
        issue.issue_type.value == "nested_collection" for issue in scan_directory(tmp_path).issues
    )
    with pytest.raises(NestedCollectionError, match="becomes a catalog"):
        run_add([table, independent], tmp_path, generate_thumbnails=False)
    assert _snapshot(tmp_path) == before
