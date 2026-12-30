"""Failure-boundary regressions for the deferred add commit."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from portolan_cli.add import add_files
from portolan_cli.cli import cli
from portolan_cli.extract.common.report import (
    ExtractionReport,
    ExtractionSummary,
    LayerResult,
    MetadataExtracted,
)
from portolan_core.versions import read_versions

if TYPE_CHECKING:
    from typing import IO


pytestmark = pytest.mark.integration


def _extraction_report() -> ExtractionReport:
    return ExtractionReport(
        extraction_date="2026-10-27T00:00:00+00:00",
        source_url="https://example.com/wfs",
        portolan_version="test",
        gpio_version="test",
        metadata_extracted=MetadataExtracted(
            source_url="https://example.com/wfs",
            description=None,
            attribution=None,
            keywords=None,
            producer=None,
            processing_notes=None,
            known_issues=None,
            license_info_raw=None,
        ),
        layers=[LayerResult(0, "roads", "success", 1, 1, 0.0, "roads/roads.parquet", [], None, 1)],
        summary=ExtractionSummary(1, 1, 0, 0, 0, 1, 1, 0.0),
    )


def test_extract_post_init_and_tabular_add_share_footer(conformant_catalog: Path) -> None:
    """The post-init format probe and deferred table metadata share one actual open."""
    from portolan_cli.extract.common.orchestrator_base import init_extracted_catalog
    from portolan_cli.formats import is_geoparquet
    from portolan_cli.version_ops import commit_run
    from portolan_core.config import set_setting
    from portolan_core.run_state import RunState

    root = conformant_catalog
    collection = root / "roads"
    collection.mkdir()
    source = collection / "roads.parquet"
    pq.write_table(pa.table({"name": ["Main Street"]}), source)
    set_setting(root, "tabular.enabled", True)
    state = RunState.open(root)

    def probe(_root: Path, files: list[Path], _fresh: bool) -> None:
        assert files == [source]
        assert is_geoparquet(source) is False

    with patch("pyarrow.parquet.ParquetFile", wraps=pq.ParquetFile) as opens:
        added = init_extracted_catalog(
            root, _extraction_report(), title=None, description=None, post_init=probe, state=state
        )
    assert added == ([source], {"roads"})
    assert opens.call_count == 1, f"one file opened {opens.call_count} times"
    commit_run(state)
    stac = json.loads((collection / "collection.json").read_text())
    assert stac["table:row_count"] == 1


@pytest.mark.parametrize("paths_kind", ["csv", "directory"])
def test_unchanged_item_companion_does_not_write(
    conformant_catalog: Path,
    valid_rgb_cog: Path,
    paths_kind: str,
) -> None:
    """An unchanged CSV in a raster item uses its owner's version before preparation."""
    root = conformant_catalog
    item = root / "imagery" / "scene"
    item.mkdir(parents=True)
    raster = item / "scene.tif"
    raster.write_bytes(valid_rgb_cog.read_bytes())
    companion = item / "attributes.csv"
    companion.write_text("id,name\n1,Scene\n")
    added, _skipped, failures = add_files(paths=[item], catalog_root=root)
    assert failures == []
    assert [info.collection_id for info in added] == ["imagery"]
    before = {path: path.stat().st_mtime_ns for path in root.rglob("*") if path.is_file()}

    added, skipped, failures = add_files(
        paths=[companion if paths_kind == "csv" else item], catalog_root=root
    )

    assert (added, failures) == ([], [])
    assert companion in skipped
    after = {path: path.stat().st_mtime_ns for path in root.rglob("*") if path.is_file()}
    assert after == before, "unchanged item companion rewrote catalog files"


def test_thumbnail_registration_and_version_share_one_hash(
    conformant_catalog: Path,
    valid_points_parquet: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registering and staging an adopted thumbnail read its bytes just once."""
    from pathlib import Path

    from portolan_cli.collection_thumbnail import ensure_collection_thumbnails
    from portolan_core.run_state import RunState

    root = conformant_catalog
    collection = root / "roads"
    collection.mkdir()
    data = collection / "roads.parquet"
    data.write_bytes(valid_points_parquet.read_bytes())
    assert add_files(paths=[data], catalog_root=root)[2] == []
    thumbnail = collection / "thumbnail.png"
    thumbnail.write_bytes(b"thumbnail supplied by the user")
    state = RunState.open(root)
    read_paths = []
    open_file = Path.open

    def record_open(path: Path, mode: str = "r", *args: Any, **kwargs: Any) -> IO[Any]:
        if path == thumbnail and mode == "rb":
            read_paths.append(path)
        return open_file(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", record_open)
    ensure_collection_thumbnails(root, {"roads"}, generate=True, state=state)

    assert read_paths == [thumbnail], "thumbnail bytes were hashed more than once"
    assert "thumbnail.png" in state.staged()["roads"].assets


@pytest.mark.parametrize("format_name", ["vector", "raster"])
def test_force_noop_does_not_write_an_empty_version(
    conformant_catalog: Path,
    valid_points_parquet: Path,
    valid_rgb_cog: Path,
    format_name: str,
) -> None:
    """Forced metadata refreshes do not append a version when the asset bytes agree."""
    root = conformant_catalog
    if format_name == "vector":
        data = root / "roads" / "roads.parquet"
        fixture = valid_points_parquet
    else:
        data = root / "imagery" / "scene" / "scene.tif"
        fixture = valid_rgb_cog
    data.parent.mkdir(parents=True)
    data.write_bytes(fixture.read_bytes())
    args = ["add", "--no-thumbnails", "--portolan-dir", str(root), str(data)]
    runner = CliRunner()
    first = runner.invoke(cli, args, catch_exceptions=False)
    assert first.exit_code == 0, first.output
    before = {path: path.read_bytes() for path in root.rglob("versions.json")}
    before_mtime = {path: path.stat().st_mtime_ns for path in before}

    second = runner.invoke(cli, [*args, "--force"], catch_exceptions=False)

    assert second.exit_code == 0, second.output
    assert {path: path.read_bytes() for path in before} == before
    assert {path: path.stat().st_mtime_ns for path in before} == before_mtime


def test_phase_two_pool_continues_after_one_failed_file(
    conformant_catalog: Path,
    valid_points_parquet: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One worker's preparation error leaves both successful assets in one version."""
    import portolan_cli.add as add_module

    root = conformant_catalog
    collection = root / "roads"
    collection.mkdir()
    paths = [collection / f"{name}.parquet" for name in ("a", "b", "c")]
    for path in paths:
        path.write_bytes(valid_points_parquet.read_bytes())
    prepare = add_module.prepare_item

    def fail_middle(*args: Any, **kwargs: Any) -> Any:
        if kwargs["path"] == paths[1]:
            raise ValueError("middle preparation failed")
        return prepare(*args, **kwargs)

    monkeypatch.setattr(add_module, "prepare_item", fail_middle)
    added, skipped, failures = add_files(paths=paths, catalog_root=root, workers=4)

    assert skipped == []
    assert {info.item_id for info in added} == {"a", "c"}
    assert [(failure.path, failure.error) for failure in failures] == [
        (paths[1], "middle preparation failed")
    ]
    versions = read_versions(collection / "versions.json")
    assert len(versions.versions) == 1
    assert set(versions.versions[-1].assets) == {"a.parquet", "c.parquet"}


def _add_to_tiles(root: Path, raster: Path, child_href: str) -> None:
    from portolan_cli.stac import create_collection

    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["links"].append({"rel": "child", "href": child_href})
    (root / "tiles/collection.json").write_text(json.dumps(collection))
    added, _, failures = add_files(paths=[raster], catalog_root=root)
    assert failures == []
    assert [info.collection_id for info in added] == ["tiles"]


@pytest.mark.parametrize("uri_prefix", ["file://", "file://localhost", "file:"])
@pytest.mark.parametrize("item_name", ["old item.json", "old%20item.json"])
@pytest.mark.parametrize("child_name", ["old child.json", "old#child.json"])
def test_add_reads_and_saves_decoded_file_uri_child(
    conformant_catalog: Path, valid_rgb_cog: Path, uri_prefix: str, item_name: str, child_name: str
) -> None:
    import pystac

    from portolan_cli.stac import create_item
    from portolan_core.stac_links import file_href, resolve_href

    root = conformant_catalog
    raster = root / "tiles/tile_0_0/tile_0_0.tif"
    raster.parent.mkdir(parents=True)
    raster.write_bytes(valid_rgb_cog.read_bytes())
    child_dir = root / "old" / child_name
    child_dir.mkdir(parents=True)

    item = child_dir / item_name
    item_data = create_item(item_id="old", bbox=[0, 0, 1, 1]).to_dict()
    item_data["collection"] = "tiles"
    item_data["links"].append({"rel": "collection", "href": "../../tiles/collection.json"})
    item.write_text(json.dumps(item_data))
    other_item = child_dir / (
        "old%20item.json" if item_name == "old item.json" else "old item.json"
    )
    other_item.write_text(json.dumps(create_item(item_id="other", bbox=[2, 2, 3, 3]).to_dict()))
    other_original = other_item.read_bytes()
    child = pystac.Catalog(id="old", description="Old").to_dict()
    child["links"].append({"rel": "item", "href": file_href(item_name)})
    decoded = child_dir / "catalog.json"
    decoded.write_text(json.dumps(child))
    decoy = child_dir.parent / file_href(child_name) / "catalog.json"
    decoy.parent.mkdir()
    decoy.write_text(json.dumps(pystac.Catalog(id="decoy", description="Decoy").to_dict()))
    _add_to_tiles(root, raster, decoded.as_uri().replace("file://", uri_prefix))

    assert json.loads(decoy.read_text())["id"] == "decoy"
    assert other_item.read_bytes() == other_original
    tiles = root / "tiles/collection.json"
    _assert_relative_links(
        item, {"root": root / "catalog.json", "parent": decoded, "collection": tiles}
    )
    saved = json.loads(decoded.read_text())
    assert saved["id"] == "old"
    assert [
        resolve_href(child_dir, link["href"]) for link in saved["links"] if link["rel"] == "item"
    ] == [item]


def _assert_relative_links(document: Path, expected: dict[str, Path]) -> None:
    from urllib.parse import urlsplit

    from portolan_core.stac_links import resolve_href

    links = json.loads(document.read_text(encoding="utf-8"))["links"]
    for rel, target in expected.items():
        hrefs = [link["href"] for link in links if link["rel"] == rel]
        assert len(hrefs) == 1
        href = hrefs[0]
        parsed = urlsplit(href)
        assert not parsed.scheme
        assert not parsed.netloc
        assert not parsed.query
        assert not parsed.fragment
        assert not Path(href).is_absolute()
        assert resolve_href(document.parent, href) == target


def test_add_does_not_save_unowned_file_uri_child_collection(
    conformant_catalog: Path, valid_rgb_cog: Path
) -> None:
    from portolan_cli.stac import create_collection, create_item

    root = conformant_catalog
    raster = root / "tiles/tile_0_0/tile_0_0.tif"
    raster.parent.mkdir(parents=True)
    raster.write_bytes(valid_rgb_cog.read_bytes())
    child_dir = root / "old"
    child_dir.mkdir()
    item = child_dir / "old item.json"
    item.write_text(json.dumps(create_item(item_id="old", bbox=[0, 0, 1, 1]).to_dict()))
    child = create_collection(collection_id="old", description="Old").to_dict()
    child["links"].append({"rel": "item", "href": "old%20item.json"})
    foreign = child_dir / "child#collection.json"
    foreign.write_text(json.dumps(child))
    before = {path: path.read_bytes() for path in (foreign, item)}

    _add_to_tiles(root, raster, foreign.as_uri())

    assert {path: path.read_bytes() for path in before} == before


@pytest.mark.parametrize("uri_owner", [False, True])
@pytest.mark.parametrize("kind", ["fragment", "query", "dot-segments"])
def test_add_preserves_distinct_item_link_targets(
    conformant_catalog: Path, valid_rgb_cog: Path, uri_owner: bool, kind: str
) -> None:
    import os

    import pystac

    from portolan_cli.stac import create_item
    from portolan_core.stac_links import resolve_href

    if kind == "query" and os.name == "nt":
        pytest.skip("Windows does not support query delimiters in filenames")
    root = conformant_catalog
    raster = root / "tiles/tile_0_0/tile_0_0.tif"
    raster.parent.mkdir(parents=True)
    raster.write_bytes(valid_rgb_cog.read_bytes())
    child_dir = root / "old"
    child_dir.mkdir()
    decoy = child_dir / "old.json"
    if kind == "dot-segments":
        external = root.parent / "external"
        (external / "sub").mkdir(parents=True)
        (child_dir / "jump").symlink_to(external / "sub", target_is_directory=True)
        decoy = external / "old.json"
        item = child_dir / "old.json"
        href = "jump/../old.json"
    else:
        item = child_dir / ("old.json#copy.json" if kind == "fragment" else "old.json?copy.json")
        href = item.name.replace("#", "%23").replace("?", "%3F")
    item_data = create_item(item_id="old", bbox=[0, 0, 1, 1]).to_dict()
    item_data["collection"] = "tiles"
    item_data["links"].append({"rel": "collection", "href": "../tiles/collection.json"})
    item.write_text(json.dumps(item_data))
    decoy.write_text(json.dumps(create_item(item_id="other", bbox=[2, 2, 3, 3]).to_dict()))
    original = decoy.read_bytes()
    child = pystac.Catalog(id="old", description="Old").to_dict()
    child["links"].append({"rel": "item", "href": href})
    child_path = child_dir / "catalog.json"
    child_path.write_text(json.dumps(child))
    _add_to_tiles(root, raster, child_path.as_uri() if uri_owner else "../old/catalog.json")

    assert decoy.read_bytes() == original
    tiles = root / "tiles/collection.json"
    _assert_relative_links(
        item, {"root": root / "catalog.json", "parent": child_path, "collection": tiles}
    )
    saved = json.loads(child_path.read_text())
    assert [
        resolve_href(child_dir, link["href"]) for link in saved["links"] if link["rel"] == "item"
    ] == [item]


@pytest.mark.parametrize("extensions", [None, "", 0, {}, [None]])
def test_add_validates_existing_stac_extensions(
    conformant_catalog: Path, valid_rgb_cog: Path, extensions: object
) -> None:
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    root = conformant_catalog
    raster = root / "tiles/tile_0_0/tile_0_0.tif"
    raster.parent.mkdir(parents=True)
    raster.write_bytes(valid_rgb_cog.read_bytes())
    path = root / "tiles/collection.json"
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["stac_extensions"] = extensions
    path.write_text(json.dumps(collection))
    if extensions is not None:
        with pytest.raises(InputValidationError, match="stac_extensions must be a list of strings"):
            add_files(paths=[raster], catalog_root=root)
        return

    added, _, failures = add_files(paths=[raster], catalog_root=root)

    assert failures == []
    assert [info.collection_id for info in added] == ["tiles"]
    assert isinstance(json.loads(path.read_text())["stac_extensions"], list)
    assert raster.with_suffix(".json").is_file()
