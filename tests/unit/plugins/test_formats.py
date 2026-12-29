"""Tests for format handler discovery and precedence."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from portolan_cli.hookspecs import hookimpl
from portolan_cli.plugins.formats import FormatHandler, format_handlers, handler_for
from portolan_cli.plugins.manager import PluginWarning
from portolan_core.errors import AmbiguousFormatError, UnknownFormatHandlerError
from tests.unit.plugins.stub_handler import StubHandler

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.unit


class _Plugin:
    def __init__(self, *handlers: object) -> None:
        self._handlers = list(handlers)

    @hookimpl
    def portolan_formats(self) -> list[object]:
        return self._handlers


def _touch(tmp_path: Path, name: str) -> Path:
    path = tmp_path / name
    path.write_text("x", encoding="utf-8")
    return path


def _pin(tmp_path: Path, handler: str, extension: str = ".tif") -> None:
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text(
        f"conversion:\n  handlers:\n    {extension}: {handler}\n", encoding="utf-8"
    )


def test_builtin_handlers_route_vector_and_raster(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    gpkg = handler_for(_touch(tmp_path, "a.gpkg"))
    tif = handler_for(_touch(tmp_path, "a.tif"))

    assert gpkg is not None
    assert tif is not None
    assert (gpkg.name, gpkg.family) == ("geoparquet", "vector")
    assert (tif.name, tif.family) == ("cog", "raster")


def test_unknown_extension_has_no_handler(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    assert handler_for(_touch(tmp_path, "notes.txt")) is None


def test_stac_json_is_not_geojson(register_plugin: Callable[..., None], tmp_path: Path) -> None:
    path = tmp_path / "item.json"
    path.write_text('{"type": "Feature", "stac_version": "1.1.0"}', encoding="utf-8")

    assert handler_for(path) is None


def test_plugin_adds_a_new_extension(register_plugin: Callable[..., None], tmp_path: Path) -> None:
    xyz = StubHandler("xyz", frozenset({".xyz"}))
    register_plugin(_Plugin(xyz), "points-plugin")

    assert handler_for(_touch(tmp_path, "a.xyz")) is xyz


def test_plugin_comes_before_a_builtin(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    better_tif = StubHandler("better-tif", frozenset({".tif"}), family="raster")
    register_plugin(_Plugin(better_tif), "tif-plugin")

    assert handler_for(_touch(tmp_path, "a.tif")) is better_tif


def test_two_plugins_for_one_extension_need_a_pin(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    register_plugin(_Plugin(StubHandler("one", frozenset({".tif"}))), "one-plugin")
    register_plugin(_Plugin(StubHandler("two", frozenset({".tif"}))), "two-plugin")

    with pytest.raises(AmbiguousFormatError, match=r"conversion\.handlers") as err:
        handler_for(_touch(tmp_path, "a.tif"))

    assert "'one'" in str(err.value)
    assert "'two'" in str(err.value)


def test_config_pin_selects_the_handler(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    register_plugin(_Plugin(StubHandler("one", frozenset({".tif"}))), "one-plugin")
    register_plugin(_Plugin(StubHandler("two", frozenset({".tif"}))), "two-plugin")
    _pin(tmp_path, "cog")

    handler = handler_for(_touch(tmp_path, "a.tif"), catalog_root=tmp_path)

    assert handler is not None
    assert handler.name == "cog"


def test_pin_to_a_missing_handler_is_an_error(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    _pin(tmp_path, "nope")

    with pytest.raises(UnknownFormatHandlerError, match="'nope'"):
        handler_for(_touch(tmp_path, "a.tif"), catalog_root=tmp_path)


def test_non_handler_result_is_dropped_with_a_warning(
    register_plugin: Callable[..., None],
) -> None:
    register_plugin(_Plugin(object()), "odd-plugin")

    with pytest.warns(PluginWarning, match="'odd-plugin'.*not a FormatHandler"):
        handlers = format_handlers()

    assert handlers
    assert all(isinstance(h, FormatHandler) for _, h in handlers)


class _BarePlugin:
    """A plugin that returns one handler instead of a list of handlers."""

    @hookimpl
    def portolan_formats(self) -> object:
        return StubHandler("bare", frozenset({".xyz"}))


def test_non_list_result_is_dropped_with_a_warning(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    register_plugin(_BarePlugin(), "bare-plugin")

    with pytest.warns(PluginWarning, match="'bare-plugin'.*not a list"):
        handlers = format_handlers()

    assert "bare" not in {h.name for _, h in handlers}
    assert handler_for(_touch(tmp_path, "a.tif")) is not None


def _pin_two_plugins(
    register_plugin: Callable[..., None], tmp_path: Path, pin: str, extension: str = ".tif"
) -> Path:
    register_plugin(_Plugin(StubHandler("one", frozenset({extension}))), "one-plugin")
    register_plugin(_Plugin(StubHandler("two", frozenset({extension}))), "two-plugin")
    _pin(tmp_path, pin, extension)
    collection = tmp_path / "rasters" / "item"
    collection.mkdir(parents=True)
    return _touch(collection, f"a{extension}")


def test_status_reads_the_pin(register_plugin: Callable[..., None], tmp_path: Path) -> None:
    from portolan_cli.formats import CloudNativeStatus, get_cloud_native_status

    path = _pin_two_plugins(register_plugin, tmp_path, "one", ".xyz")

    with pytest.raises(AmbiguousFormatError):
        get_cloud_native_status(path)
    info = get_cloud_native_status(path, catalog_root=tmp_path)

    assert info.status == CloudNativeStatus.CONVERTIBLE
    assert info.display_name == "Test"


def test_effective_status_reads_the_pin(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    from portolan_cli.conversion_config import ConversionOverrides
    from portolan_cli.formats import CloudNativeStatus, get_effective_status

    path = _pin_two_plugins(register_plugin, tmp_path, "one", ".xyz")

    info = get_effective_status(path, overrides=ConversionOverrides(), root=tmp_path)

    assert info.status == CloudNativeStatus.CONVERTIBLE


def test_pin_to_a_builtin_hides_the_plugin_status(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    from portolan_cli.formats import _plugin_handler

    path = _pin_two_plugins(register_plugin, tmp_path, "cog", ".xyz")

    with pytest.raises(AmbiguousFormatError):
        _plugin_handler(path)
    assert _plugin_handler(path, catalog_root=tmp_path) == (None, True)


def test_scan_reads_the_pin(register_plugin: Callable[..., None], tmp_path: Path) -> None:
    from portolan_cli.scan.core import ScanOptions, scan_directory

    _pin_two_plugins(register_plugin, tmp_path, "one", ".xyz")

    result = scan_directory(tmp_path / "rasters", ScanOptions())

    assert [f.path.name for f in result.ready] == ["a.xyz"]


@pytest.mark.parametrize("command", ["scan", "add"])
def test_scan_and_add_report_ambiguous_format_handlers(
    register_plugin: Callable[..., None], tmp_path: Path, command: str
) -> None:
    import json

    from click.testing import CliRunner

    from portolan_cli.catalog import init_catalog
    from portolan_cli.cli import cli
    from portolan_cli.scan.core import scan_directory

    register_plugin(_Plugin(StubHandler("one", frozenset({".xyz"}))), "one-plugin")
    register_plugin(_Plugin(StubHandler("two", frozenset({".xyz"}))), "two-plugin")
    init_catalog(tmp_path, license_id="CC-BY-4.0")
    custom = tmp_path / "custom/data.xyz"
    custom.parent.mkdir()
    custom.write_text("x")
    for subdir in ("other", "other/sub"):
        directory = tmp_path / subdir
        directory.mkdir()
        (directory / "data.geojson").write_text('{"type":"FeatureCollection","features":[]}')
    if command == "add":
        result = CliRunner().invoke(
            cli, ["add", "--json", "--portolan-dir", str(tmp_path), str(custom)]
        )
        assert result.exit_code == 1
        assert json.loads(result.stdout)["errors"][0]["type"] == "AmbiguousFormatError"
        assert not (custom.parent / "collection.json").exists()
    else:
        scan = scan_directory(tmp_path)
        assert any("conversion.handlers" in issue.message for issue in scan.issues)
        assert any(
            "'other/sub'" in issue.message and "'other'" in issue.message for issue in scan.issues
        )


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("handler_error", ["ambiguous", "conversion", "runtime"])
def test_scan_plain_parquet_handler_failure_preserves_nesting(
    register_plugin: Callable[..., None], tmp_path: Path, handler_error: str, nested: bool
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.errors import ConversionError

    class BrokenOutput(StubHandler):
        def output_path(self, source: Path, output_dir: Path) -> Path:
            if handler_error == "runtime":
                raise RuntimeError("cannot plan output")
            raise ConversionError("cannot plan output")

    if handler_error != "ambiguous":
        register_plugin(_Plugin(BrokenOutput("broken", frozenset({".parquet"}))), "broken-plugin")
        expected = "cannot plan output"
    else:
        register_plugin(_Plugin(StubHandler("one", frozenset({".parquet"}))), "one-plugin")
        register_plugin(_Plugin(StubHandler("two", frozenset({".parquet"}))), "two-plugin")
        expected = "conversion.handlers"
    inner = tmp_path / "col/sub"
    inner.mkdir(parents=True)
    for directory in (inner.parent, inner) if nested else ():
        (directory / "data.geojson").write_text('{"type":"FeatureCollection","features":[]}')
    table = inner.parent / "table.parquet"
    pq.write_table(pa.table({"value": [1]}), table)
    scan = scan_directory(tmp_path)
    expected_ready = {inner.parent / "data.geojson", inner / "data.geojson"} if nested else set()
    assert {file.path for file in scan.ready} == expected_ready
    assert any(
        issue.path == table
        and issue.issue_type == IssueType.FORMAT_HANDLER
        and expected in issue.message
        for issue in scan.issues
    )
    assert (
        any("'col/sub'" in issue.message and "'col'" in issue.message for issue in scan.issues)
        == nested
    )


def test_collection_id_reads_the_pin(register_plugin: Callable[..., None], tmp_path: Path) -> None:
    from portolan_cli.collection_id import infer_nested_collection_id

    tif = _pin_two_plugins(register_plugin, tmp_path, "cog")

    assert infer_nested_collection_id(tif, tmp_path) == "rasters"


class _BrokenClaims(StubHandler):
    def claims(self, path: Path) -> bool:
        raise RuntimeError("broken claims")


def test_a_claims_error_skips_the_handler_with_a_warning(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    register_plugin(_Plugin(_BrokenClaims("broken", frozenset({".tif"}))), "broken-plugin")

    with pytest.warns(PluginWarning, match="'broken-plugin'.*broken claims"):
        handler = handler_for(_touch(tmp_path, "a.tif"))

    assert handler is not None
    assert handler.name == "cog"


def test_plugin_for_a_builtin_extension_keeps_the_cog_check(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    import shutil
    from pathlib import Path as _Path

    from portolan_cli.formats import CloudNativeStatus, get_cloud_native_status

    fixtures = _Path(__file__).parents[2] / "fixtures" / "raster"
    cog = tmp_path / "cog.tif"
    plain = tmp_path / "plain.tif"
    shutil.copy(fixtures / "valid" / "rgb.tif", cog)
    shutil.copy(fixtures / "natural-earth-non-cog.tif", plain)
    register_plugin(_Plugin(StubHandler("better-tif", frozenset({".tif"}))), "tif-plugin")

    assert get_cloud_native_status(cog).status == CloudNativeStatus.CLOUD_NATIVE
    plain_info = get_cloud_native_status(plain)
    assert plain_info.status == CloudNativeStatus.CONVERTIBLE
    assert plain_info.target_format == "Test"
    handler = handler_for(plain)
    assert handler is not None
    assert handler.name == "better-tif"


def test_two_plugins_for_a_builtin_extension_raise_in_the_status(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    from portolan_cli.formats import get_cloud_native_status

    register_plugin(_Plugin(StubHandler("one", frozenset({".tif"}))), "one-plugin")
    register_plugin(_Plugin(StubHandler("two", frozenset({".tif"}))), "two-plugin")

    with pytest.raises(AmbiguousFormatError):
        get_cloud_native_status(_touch(tmp_path, "a.tif"))


class _PointsOut(StubHandler):
    def output_path(self, source: Path, output_dir: Path) -> Path:
        return output_dir / f"{source.stem}.points"


def test_dry_run_preview_names_the_handler_output(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    import shutil
    from pathlib import Path as _Path

    from portolan_cli.scan.check import check_directory

    fixtures = _Path(__file__).parents[2] / "fixtures" / "vector" / "valid"
    source = tmp_path / "points.geojson"
    shutil.copy(fixtures / "points.geojson", source)
    register_plugin(_Plugin(_PointsOut("points-out", frozenset({".geojson"}))), "points-plugin")

    report = check_directory(tmp_path, fix=True, dry_run=True)

    assert report.conversion_report is not None
    assert [r.output for r in report.conversion_report.results] == [tmp_path / "points.points"]


class _BrokenSidecarOutput(StubHandler):
    def __init__(self) -> None:
        super().__init__("broken", frozenset({".dbf"}))
        self.calls: list[Path] = []

    def output_path(self, source: Path, output_dir: Path) -> Path:
        self.calls.append(source)
        raise RuntimeError("cannot plan output")


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("handler_error", ["ambiguous", "runtime"])
def test_scan_plugin_sidecar_error_preserves_physical_inventory(
    register_plugin: Callable[..., None], tmp_path: Path, nested: bool, handler_error: str
) -> None:
    from portolan_cli.add import add_files
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.classify import SkippedFile
    from portolan_cli.scan.core import IssueType, scan_directory

    handler = _BrokenSidecarOutput()
    if handler_error == "ambiguous":
        register_plugin(_Plugin(StubHandler("one", frozenset({".dbf"}))), "one-plugin")
        register_plugin(_Plugin(StubHandler("two", frozenset({".dbf"}))), "two-plugin")
    else:
        register_plugin(_Plugin(handler), "broken-plugin")
    init_catalog(tmp_path, license_id="CC0-1.0")
    roads = tmp_path / "roads"
    roads.mkdir()
    for suffix in ("shp", "dbf", "shx"):
        _touch(roads, f"roads.{suffix}")
    if nested:
        inner = roads / "sub"
        inner.mkdir()
        (inner / "data.geojson").write_text('{"type":"FeatureCollection","features":[]}')
    result = scan_directory(tmp_path if nested else roads)
    assert [
        (issue.path.name, issue.issue_type)
        for issue in result.issues
        if issue.issue_type == IssueType.FORMAT_HANDLER
    ] == [("roads.dbf", IssueType.FORMAT_HANDLER)]
    assert any(issue.issue_type == IssueType.NESTED_COLLECTION for issue in result.issues) == nested
    assert {file.path.name for file in result.ready} == (
        {"roads.shp", "data.geojson"} if nested else {"roads.shp"}
    )
    assert handler.calls == ([roads / "roads.dbf"] if handler_error == "runtime" else [])
    skipped = [file.path if isinstance(file, SkippedFile) else file for file in result.skipped]
    assert {file.name for file in skipped if file.parent == roads} == {"roads.dbf", "roads.shx"}
    assert not any(
        issue.issue_type in {IssueType.INCOMPLETE_SHAPEFILE, IssueType.ORPHAN_SIDECAR}
        for issue in result.issues
    )
    with pytest.raises(AmbiguousFormatError if handler_error == "ambiguous" else RuntimeError):
        add_files(paths=[roads / "roads.dbf"], catalog_root=tmp_path)


def _hidden_linked_sidecar_catalog(tmp_path: Path) -> tuple[Path, Path]:
    from portolan_cli.catalog import init_catalog

    init_catalog(tmp_path, license_id="CC0-1.0")
    roads = tmp_path / "roads"
    (roads / "sub").mkdir(parents=True)
    hidden = roads / ".hidden"
    hidden.mkdir()
    dbf = _touch(hidden, "roads.dbf")
    (roads / "roads.dbf").symlink_to(dbf)
    _touch(roads, "roads.shp")
    _touch(roads, "roads.shx")
    (roads / "sub/data.geojson").write_text('{"type":"FeatureCollection","features":[]}')
    return roads, dbf


def test_scan_fallback_reports_hidden_linked_sidecar_handler_error(
    register_plugin: Callable[..., None], tmp_path: Path
) -> None:
    from portolan_cli.scan.classify import SkippedFile
    from portolan_cli.scan.core import IssueType, scan_directory

    roads, dbf = _hidden_linked_sidecar_catalog(tmp_path)
    handler = _BrokenSidecarOutput()
    register_plugin(_Plugin(handler), "broken-plugin")

    result = scan_directory(tmp_path)
    assert {file.path for file in result.ready} == {
        roads / "roads.shp",
        roads / "sub/data.geojson",
    }
    skipped = [file.path if isinstance(file, SkippedFile) else file for file in result.skipped]
    assert roads / "roads.shx" in skipped
    assert handler.calls == [dbf], result.issues
    assert [
        issue.path for issue in result.issues if issue.issue_type == IssueType.FORMAT_HANDLER
    ] == [dbf]
    assert any(
        issue.issue_type == IssueType.NESTED_COLLECTION
        and "'roads/sub'" in issue.message
        and "'roads'" in issue.message
        for issue in result.issues
    )


@pytest.mark.parametrize("with_pmtiles", [False, True])
@pytest.mark.parametrize("hidden", [False, True])
def test_scan_fallback_reuses_sidecar_output_plan(
    register_plugin: Callable[..., None], tmp_path: Path, with_pmtiles: bool, hidden: bool
) -> None:
    from portolan_cli.scan.core import IssueType, scan_directory

    class SinglePlan(StubHandler):
        def __init__(self) -> None:
            super().__init__("single-plan", frozenset({".dbf"}))
            self.calls: list[Path] = []

        def output_path(self, source: Path, output_dir: Path) -> Path:
            self.calls.append(source)
            if len(self.calls) > 1:
                raise RuntimeError("output already planned")
            return output_dir / f"{source.stem}.parquet"

    roads, dbf = _hidden_linked_sidecar_catalog(tmp_path)
    if not hidden:
        visible = roads / dbf.name
        visible.unlink()
        dbf.rename(visible)
        dbf = visible
    if with_pmtiles:
        _touch(roads, "roads.pmtiles")
    handler = SinglePlan()
    register_plugin(_Plugin(handler), "single-plan-plugin")

    result = scan_directory(tmp_path)
    assert handler.calls == [dbf]
    assert not any(issue.issue_type == IssueType.FORMAT_HANDLER for issue in result.issues)
    assert any(issue.issue_type == IssueType.NESTED_COLLECTION for issue in result.issues)


@pytest.mark.parametrize("different_parent", [False, True])
def test_pmtiles_pair_with_planned_geoparquet_output(
    register_plugin: Callable[..., None], tmp_path: Path, different_parent: bool
) -> None:
    from portolan_cli.add import _collect_files_for_add

    class RenamedOutput(StubHandler):
        def output_path(self, source: Path, output_dir: Path) -> Path:
            return (output_dir / "outputs" if different_parent else output_dir) / "network.parquet"

    roads = tmp_path / "roads"
    roads.mkdir()
    source = _touch(roads, "roads.xyz")
    wrong = _touch(roads, "roads.pmtiles")
    output_dir = roads / "outputs" if different_parent else roads
    output_dir.mkdir(exist_ok=True)
    right = _touch(output_dir, "network.pmtiles")
    register_plugin(_Plugin(RenamedOutput("renamed", frozenset({".xyz"}))), "renamed-plugin")

    skipped: list[Path] = []
    collected = _collect_files_for_add([source, wrong, right], tmp_path, None, skipped, force=True)
    assert {path for path, _ in collected} == {source, right}
    assert skipped == [wrong]


def test_pmtiles_plan_checks_existing_parquet_content(
    register_plugin: Callable[..., None], tmp_path: Path, fixtures_dir: Path
) -> None:
    import shutil

    from portolan_cli.add import _collect_files_for_add

    collection = tmp_path / "roads"
    collection.mkdir()
    fixtures = fixtures_dir / "scan/geoparquet_with_companions"
    spatial = collection / "data.parquet"
    plain = collection / "lookup.parquet"
    shutil.copyfile(fixtures / spatial.name, spatial)
    shutil.copyfile(fixtures / plain.name, plain)
    spatial_tiles = _touch(collection, "data.pmtiles")
    plain_tiles = _touch(collection, "lookup.pmtiles")
    register_plugin(_Plugin(StubHandler("parquet", frozenset({".parquet"}))), "parquet-plugin")

    skipped: list[Path] = []
    collected = _collect_files_for_add([collection], tmp_path, None, skipped, force=True)
    assert {path for path, _ in collected} == {spatial, plain, spatial_tiles}
    assert skipped == [plain_tiles]


@pytest.mark.parametrize("ignored", [False, True])
def test_scan_cross_directory_pmtiles_match_add(
    register_plugin: Callable[..., None], tmp_path: Path, ignored: bool
) -> None:
    from portolan_cli.add import add_files
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.config import set_setting
    from portolan_core.errors import NestedCollectionError

    planned: list[Path] = []

    class RenamedOutput(StubHandler):
        def output_path(self, source: Path, output_dir: Path) -> Path:
            planned.append(source)
            return output_dir / "outputs/network.parquet"

    init_catalog(tmp_path, license_id="CC0-1.0")
    roads = tmp_path / "roads"
    (roads / "outputs").mkdir(parents=True)
    source = _touch(roads, "roads.xyz")
    tiles = _touch(roads / "outputs", "network.pmtiles")
    register_plugin(_Plugin(RenamedOutput("renamed", frozenset({".xyz"}))), "renamed-plugin")
    if ignored:
        set_setting(tmp_path, "ignored_files", ["network.parquet"])

    result = scan_directory(tmp_path)
    assert planned == [source]
    assert not any(issue.issue_type == IssueType.FORMAT_HANDLER for issue in result.issues)
    issues = [issue for issue in result.issues if issue.issue_type == IssueType.NESTED_COLLECTION]
    if ignored:
        assert issues == []
        assert add_files(paths=[source, tiles], catalog_root=tmp_path) == ([], [source, tiles], [])
    else:
        with pytest.raises(NestedCollectionError) as error:
            add_files(paths=[source, tiles], catalog_root=tmp_path)
        assert [issue.message for issue in issues] == [error.value.message]


@pytest.mark.parametrize("kind", ["string", "none"])
def test_scan_invalid_output_plan_reports_file_and_checks_other_branch(
    register_plugin: Callable[..., None], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    from unittest.mock import Mock

    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC0-1.0")
    set_setting(tmp_path, "ignored_files", [])
    bad = tmp_path / "bad"
    bad.mkdir()
    source = _touch(bad, "roads.xyz")
    _touch(bad, "roads.pmtiles")
    good = tmp_path / "good"
    (good / "sub").mkdir(parents=True)
    for directory in (good, good / "sub"):
        (directory / "points.geojson").write_text('{"type":"FeatureCollection","features":[]}')
    handler = StubHandler("bad-output", frozenset({".xyz"}))
    output_path = Mock(return_value=str(bad / "roads.parquet") if kind == "string" else None)
    monkeypatch.setattr(handler, "output_path", output_path)
    register_plugin(_Plugin(handler), "bad-output-plugin")

    result = scan_directory(tmp_path)
    issues = [issue for issue in result.issues if issue.issue_type == IssueType.FORMAT_HANDLER]
    assert [issue.path for issue in issues] == [source]
    assert "Path" in issues[0].message
    output_path.assert_called_once()
    assert any(
        issue.issue_type == IssueType.NESTED_COLLECTION
        and "'good/sub'" in issue.message
        and "'good'" in issue.message
        for issue in result.issues
    )
