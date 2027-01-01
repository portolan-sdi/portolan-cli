"""Tests for stac_parquet module - STAC GeoParquet generation."""

from __future__ import annotations

import json
import os
import stat
import tempfile
from datetime import UTC
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pytest
from hypothesis import example, given
from hypothesis import strategies as st

# Fixtures


@pytest.mark.unit
def test_mirror_refreshes_after_item_edit_with_restored_mtime(collection_with_items: Path) -> None:
    """A same-length edit must not keep the old mirror when POSIX ctime moves."""
    import os

    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet, track_parquet_in_versions
    from portolan_cli.version_ops import commit_run
    from portolan_core.run_state import RunState

    if os.name != "posix":
        pytest.skip("Windows ctime is creation time, not a content-change signal")
    collection = collection_with_items
    state = RunState.open(collection.parent)
    output = generate_items_parquet(collection, state=state)
    track_parquet_in_versions(collection, collection.parent, state=state)
    commit_run(state)
    item = collection / "scene-000/scene-000.json"
    before = item.stat()
    item.write_text(item.read_text().replace("Landsat Scene 0", "Changed Scene 0"))
    os.utime(item, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert item.stat().st_size == before.st_size
    assert item.stat().st_mtime_ns == before.st_mtime_ns
    assert item.stat().st_ctime_ns != before.st_ctime_ns

    generate_items_parquet(collection, state=RunState.open(collection.parent))

    table = pq.read_table(output)
    titles = dict(
        zip(table.column("id").to_pylist(), table.column("title").to_pylist(), strict=True)
    )
    assert titles["scene-000"] == "Changed Scene 0"


@pytest.mark.unit
@pytest.mark.parametrize(
    "damage",
    [
        "malformed",
        "missing",
        "dangling",
        "outside",
        "collection_alias",
        "array",
        "wrong_type",
        "no_links",
        "no_links_readme",
        "no_links_agents",
        "bad_links",
        "invalid_rel",
        "empty_rel",
        "blank_rel",
        "padded_rel",
        "invalid_href",
        "loop",
        "nul",
        "nul_tail",
        "padded_href",
        "padded_href_query",
        "padded_href_fragment",
        "leading_href",
        "blank_href",
        "query_only_href",
        "fragment_only_href",
        "directory_href",
        "encoded_directory_href",
        "dot_href",
        "dot_dot_href",
        "encoded_dot_href",
        "existing_directory_href",
        "misspelled_child",
        "dangling_child",
        "outside_child",
        "starting_null_href",
        "starting_padded_rel",
        "organizer_nul_item",
        "organizer_query_item",
        "organizer_fragment_item",
        "organizer_directory_item",
        "organizer_existing_directory_item",
    ],
)
def test_document_generation_does_not_make_mirror_traversal_tolerant(  # noqa: PLR0915 - shared damage cases
    collection_with_items: Path, tmp_path: Path, damage: str
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.readme import generate_readme_for_collection
    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    collection = collection_with_items
    document = collection / "collection.json"
    data = json.loads(document.read_text())
    hidden = next(link for link in data["links"] if link["href"].endswith("scene-004.json"))
    data["links"].remove(hidden)
    data["links"].insert(0, {"rel": "child", "href": "broken/catalog.json"})
    document.write_text(json.dumps(data))
    bad = collection / "broken/catalog.json"
    bad.parent.mkdir()
    bad.write_text(
        json.dumps(
            {
                "type": "Catalog",
                "id": "broken",
                "description": "Organizer",
                "stac_version": "1.1.0",
                "links": [{"rel": "item", "href": "../scene-004/scene-004.json"}],
            }
        )
    )
    mirror = generate_items_parquet(collection)
    register_mirror_asset(collection)
    assert pq.read_table(mirror).num_rows == 5
    before = mirror.read_bytes()
    data = json.loads(document.read_text())
    if damage == "missing":
        bad.unlink()
    elif damage in {"dangling", "outside"}:
        bad.unlink()
        target = (bad.parent if damage == "dangling" else tmp_path) / "missing.json"
        bad.symlink_to(target)
    elif damage in {"loop", "collection_alias"}:
        bad.unlink()
        bad.symlink_to(bad if damage == "loop" else document)
    elif damage in {
        "nul",
        "nul_tail",
        "padded_href",
        "padded_href_query",
        "padded_href_fragment",
        "leading_href",
        "blank_href",
        "query_only_href",
        "fragment_only_href",
        "directory_href",
        "encoded_directory_href",
        "dot_href",
        "dot_dot_href",
        "encoded_dot_href",
        "existing_directory_href",
        "misspelled_child",
        "dangling_child",
        "outside_child",
    }:
        data["links"][0]["href"] = {
            "nul": "broken/%00/catalog.json",
            "nul_tail": "broken/catalog.json%00",
            "padded_href": "broken/catalog.json ",
            "padded_href_query": "broken/catalog.json ?version=1",
            "padded_href_fragment": "broken/catalog.json #section",
            "leading_href": " broken/catalog.json",
            "blank_href": "  ",
            "query_only_href": "?version=1",
            "fragment_only_href": "#section",
            "directory_href": "broken/?version=1",
            "encoded_directory_href": "broken%2F#section",
            "dot_href": "./.",
            "dot_dot_href": "broken/..",
            "encoded_dot_href": "broken/%2E",
            "existing_directory_href": "broken",
            "misspelled_child": "broken/catalog.jso",
            "dangling_child": "broken/catalog.jso",
            "outside_child": "broken/catalog.jso",
        }[damage]
        alternative = bad.with_suffix(".jso")
        if damage == "dangling_child":
            alternative.symlink_to(bad.parent / "missing.json")
        elif damage == "outside_child":
            alternative.symlink_to(tmp_path / "missing.json")
        document.write_text(json.dumps(data))
    elif damage.startswith("starting_"):
        data["links"][-1].update(
            {"starting_null_href": {"href": None}, "starting_padded_rel": {"rel": " item"}}[damage]
        )
        document.write_text(json.dumps(data))
    elif damage.startswith("organizer_"):
        organizer_data = json.loads(bad.read_text())
        organizer_data["links"][0]["href"] = {
            "organizer_nul_item": "../scene-004/%00.json",
            "organizer_query_item": "?version=1",
            "organizer_fragment_item": "#section",
            "organizer_directory_item": "../scene-004%2F?version=1",
            "organizer_existing_directory_item": "../scene-004",
        }[damage]
        bad.write_text(json.dumps(organizer_data))
    else:
        bad.write_text(
            {
                "malformed": "{",
                "array": "[]",
                "wrong_type": '{"type": "Feature", "links": []}',
                "no_links": '{"type": "Catalog"}',
                "no_links_readme": '{"type": "Catalog"}',
                "no_links_agents": '{"type": "Catalog"}',
                "bad_links": '{"type": "Catalog", "links": null}',
                "invalid_rel": '{"type": "Catalog", "links": [{"rel": [], "href": "item.json"}]}',
                "empty_rel": '{"type": "Catalog", "links": [{"rel": "", "href": "item.json"}]}',
                "blank_rel": '{"type": "Catalog", "links": [{"rel": "  ", "href": "item.json"}]}',
                "padded_rel": '{"type": "Catalog", "links": [{"rel": "item ", "href": "../scene-004/scene-004.json"}]}',
                "invalid_href": '{"type": "Catalog", "links": [{"rel": "item", "href": null}]}',
            }[damage],
            encoding="utf-8",
        )

    readme = generate_readme_for_collection(collection, collection.parent)

    missing = 3 if damage.startswith("starting_") else 4
    for index in range(5):
        asset = f"scene-{index:03d}/scene-{index:03d}.tif"
        assert (f"[{asset}]({asset})" in readme) == (index != missing)
    from portolan_core.errors import InvalidStacObjectError

    _scaffold_damaged_organizer(damage, collection.parent, bad)

    match = {
        "malformed": "Expecting property name",
        "padded_href": r"collection\.json",
        "padded_href_query": r"collection\.json",
        "padded_href_fragment": r"collection\.json",
        "leading_href": r"collection\.json",
        "blank_href": r"collection\.json",
        "query_only_href": r"collection\.json",
        "fragment_only_href": r"collection\.json",
        "directory_href": r"collection\.json",
        "encoded_directory_href": r"collection\.json",
        "dot_href": r"collection\.json",
        "dot_dot_href": r"collection\.json",
        "encoded_dot_href": r"collection\.json",
        "existing_directory_href": r"broken",
        "misspelled_child": r"broken[/\\]+catalog\.jso",
        "dangling_child": r"broken[/\\]+catalog\.jso",
        "outside_child": r"broken[/\\]+catalog\.jso",
        "starting_null_href": r"collection\.json",
        "starting_padded_rel": r"collection\.json",
        "organizer_nul_item": r"%00",
        "organizer_existing_directory_item": r"scene-004",
    }.get(damage, r"broken[/\\].*catalog\.json")
    errors = (
        (IsADirectoryError,)
        if damage == "existing_directory_href"
        else (ValueError, FileNotFoundError, InvalidStacObjectError)
    )
    with pytest.raises(errors, match=match):
        generate_items_parquet(collection)
    assert mirror.read_bytes() == before
    if damage.startswith("no_links"):
        assert json.loads(bad.read_text()) == {"type": "Catalog"}


@pytest.mark.unit
@pytest.mark.parametrize("winerror", [None, 1921])
def test_mirror_reports_a_symlink_loop_from_stat(
    collection_with_items: Path, monkeypatch: pytest.MonkeyPatch, winerror: int | None
) -> None:
    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset
    from portolan_core.errors import InvalidStacObjectError
    from portolan_core.stac_links import owned_item_hrefs

    collection = collection_with_items
    mirror = generate_items_parquet(collection)
    register_mirror_asset(collection)
    before = mirror.read_bytes()
    document = collection / "collection.json"
    loop = collection / "broken/catalog.json"
    loop.parent.mkdir()
    loop.symlink_to(loop)
    data = json.loads(document.read_text())
    data["links"].append({"rel": "child", "href": "broken/catalog.json"})
    document.write_text(json.dumps(data))
    resolve = type(loop).resolve

    def resolve_loop(path: Path, strict: bool = False) -> Path:
        return path if path == loop and not strict else resolve(path, strict=strict)

    monkeypatch.setattr(type(loop), "resolve", resolve_loop)
    if winerror is not None:
        read_stat = type(loop).stat

        class SymlinkLoopError(OSError):
            winerror: int

        def stat_loop(path: Path, *, follow_symlinks: bool = True) -> os.stat_result:
            if path == loop and follow_symlinks:
                error = SymlinkLoopError("The name of the file cannot be resolved")
                error.winerror = winerror
                raise error
            return read_stat(path, follow_symlinks=follow_symlinks)

        monkeypatch.setattr(type(loop), "stat", stat_loop)
    assert len(owned_item_hrefs(document, logical=True, tolerate_invalid=True)) == 5
    with pytest.raises(InvalidStacObjectError, match=r"broken/catalog\.json"):
        generate_items_parquet(collection)
    assert mirror.read_bytes() == before


def _scaffold_damaged_organizer(damage: str, root: Path, organizer: Path) -> None:
    if damage == "no_links_readme":
        from portolan_cli.readme import ensure_readmes

        assert ensure_readmes(root)
        assert (organizer.parent / "README.md").is_file()
    elif damage == "no_links_agents":
        from portolan_core.agents_md import ensure_agents_md_tree

        assert ensure_agents_md_tree(root)
        assert (organizer.parent / "AGENTS.md").is_file()


@pytest.mark.unit
def test_mirror_follows_a_readable_organizer_with_a_different_target_name(
    collection_with_organizing_catalogs: Path,
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet

    collection = collection_with_organizing_catalogs
    organizer = collection / "2024/catalog.json"
    provider = collection.parent / "other.json"
    organizer.rename(provider)
    organizer.symlink_to(provider)

    mirror = generate_items_parquet(collection)
    assert set(pq.read_table(mirror)["id"].to_pylist()) == {"scene-2023", "scene-2024"}


@pytest.mark.unit
@pytest.mark.parametrize(
    "damage", ["valid", "valid_bulk", "separate", "malformed", "unsupported", "missing_type"]
)
def test_mirror_classifies_children_by_document_type(
    collection_with_organizing_catalogs: Path, damage: str
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import (
        generate_items_parquet,
        generate_stac_geoparquet,
        register_mirror_asset,
    )
    from portolan_core.errors import InvalidStacObjectError
    from portolan_core.query import list_items
    from portolan_core.stac_links import owned_item_hrefs

    collection = collection_with_organizing_catalogs
    document = collection / "collection.json"
    mirror = generate_items_parquet(collection)
    register_mirror_asset(collection)
    before = mirror.read_bytes()
    data = json.loads(document.read_text())
    organizer = collection / "2024/collection.json"
    if damage == "separate":
        separate = collection / "separate/catalog.json"
        separate.parent.mkdir()
        separate.write_text(
            json.dumps(
                {
                    "type": "Collection",
                    "links": [{"rel": "item", "href": "missing.json"}],
                }
            )
        )
        data["links"].append({"rel": "child", "href": "separate/catalog.json"})
    else:
        (collection / "2024/catalog.json").rename(organizer)
        for link in data["links"]:
            if link["href"].endswith("2024/catalog.json"):
                link["href"] = "2024/collection.json"
    document.write_text(json.dumps(data))
    if damage in {"valid", "valid_bulk", "separate"}:
        assert pq.read_table(generate_items_parquet(collection)).num_rows == 2
        assert len(owned_item_hrefs(document, tolerate_invalid=True)) == 2
        if damage == "valid":
            items = list_items(collection.parent)
            assert sorted((item.collection_id, item.item_id) for item in items) == [
                ("landsat", "scene-2023"),
                ("landsat", "scene-2024"),
            ]
        elif damage == "valid_bulk":
            before_organizer = organizer.read_bytes()
            result = generate_stac_geoparquet(collection.parent)
            assert not result.errors
            assert [(r.collection, r.item_count) for r in result.results] == [("landsat", 2)]
            assert not (organizer.parent / "items.parquet").exists()
            assert organizer.read_bytes() == before_organizer
        return
    organizer.write_text(
        {
            "malformed": "{",
            "unsupported": '{"type": "Feature", "links": []}',
            "missing_type": '{"links": []}',
        }[damage]
    )
    with pytest.raises(InvalidStacObjectError, match=r"collection\.json"):
        generate_items_parquet(collection)
    assert mirror.read_bytes() == before
    assert len(owned_item_hrefs(document, tolerate_invalid=True)) == 1


@pytest.mark.unit
def test_repair_item_beneath_renamed_organizer_refreshes_owning_collection(
    collection_with_organizing_catalogs: Path,
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset
    from portolan_cli.validation.fixers import repair_written_items
    from portolan_core.bbox import bbox_geometry

    collection = collection_with_organizing_catalogs
    document = collection / "collection.json"
    organizer = collection / "2024/collection.json"
    (organizer.parent / "catalog.json").rename(organizer)
    data = json.loads(document.read_text())
    for link in data["links"]:
        if link["href"].endswith("2024/catalog.json"):
            link["href"] = "2024/collection.json"
    document.write_text(json.dumps(data))
    mirror = generate_items_parquet(collection)
    register_mirror_asset(collection)
    item = organizer.parent / "scene-2024/scene-2024.json"
    item_data = json.loads(item.read_text())
    for link in item_data["links"]:
        if link["rel"] == "parent":
            link["href"] = "../collection.json"
    item_data["bbox"] = [2.0, 3.0, 3.0, 4.0]
    item_data["geometry"] = bbox_geometry(item_data["bbox"])
    item.write_text(json.dumps(item_data))

    repair_written_items(collection.parent, [item], dry_run=False)

    assert json.loads(document.read_text())["extent"]["spatial"]["bbox"] == [
        [-122.5, 3.0, 3.0, 37.8]
    ]
    table = pq.read_table(mirror)
    boxes = dict(zip(table["id"].to_pylist(), table["bbox"].to_pylist(), strict=True))
    assert boxes["scene-2024"] == {"xmin": 2.0, "ymin": 3.0, "xmax": 3.0, "ymax": 4.0}
    assert not (organizer.parent / "items.parquet").exists()


@pytest.mark.unit
@pytest.mark.parametrize("reader", ["inspection", "query"])
def test_readable_organizer_alias_uses_catalog_boundary(
    collection_with_organizing_catalogs: Path, reader: str
) -> None:
    from portolan_cli.inspect import CollectionInfo, inspect_collection, inspect_target
    from portolan_core.query import list_items

    collection = collection_with_organizing_catalogs
    root = collection.parent
    organizer = collection / "2024/catalog.json"
    provider = root / "other.json"
    organizer.rename(provider)
    organizer.symlink_to(provider)

    if reader == "inspection":
        info = inspect_target(collection, catalog_root=root)
        assert isinstance(info, CollectionInfo)
        assert info.item_count == 2
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")
        assert inspect_collection(collection).item_count == 2
    else:
        assert {item.item_id for item in list_items(root)} == {"scene-2023", "scene-2024"}


@pytest.mark.unit
def test_mirror_follows_native_absolute_organizer(
    collection_with_organizing_catalogs: Path,
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet

    collection = collection_with_organizing_catalogs
    document = collection / "collection.json"
    data = json.loads(document.read_text())
    name = "CATALOG.JSON" if os.name == "nt" else "catalog.json"
    data["links"][-2:] = [
        {"rel": "item", "href": "2023/scene-2023/scene-2023.json"},
        {"rel": "child", "href": str(collection / "2024" / name)},
    ]
    document.write_text(json.dumps(data))

    assert set(pq.read_table(generate_items_parquet(collection))["id"].to_pylist()) == {
        "scene-2023",
        "scene-2024",
    }


@pytest.mark.unit
@pytest.mark.skipif(os.name == "nt", reason="Windows disallows trailing spaces in filenames")
def test_mirror_follows_a_percent_encoded_literal_item_name(
    collection_with_organizing_catalogs: Path,
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet

    collection = collection_with_organizing_catalogs
    organizer = collection / "2024/catalog.json"
    item = organizer.parent / "scene-2024/scene-2024.json"
    item.rename(item.with_name("scene-2024.json "))
    data = json.loads(organizer.read_text())
    data["links"][-1]["href"] += "%20"
    data["links"] += [
        {"rel": "child", "href": "https://example.org/catalog/?view=1"},
        {"rel": "item", "href": "//example.org/items/#section"},
    ]
    organizer.write_text(json.dumps(data))

    assert pq.read_table(generate_items_parquet(collection)).num_rows == 2


@pytest.mark.unit
def test_scaffold_restamps_organizer_readme_for_owning_collection(
    collection_with_organizing_catalogs: Path,
) -> None:
    from portolan_cli.readme import ensure_readmes, generate_readmes
    from portolan_core.checksums import file_fields

    collection = collection_with_organizing_catalogs
    item = collection / "2024/scene-2024/scene-2024.json"
    data = json.loads(item.read_text())
    data["assets"]["documentation"] = {"href": "../README.md", "file:size": 1}
    item.write_text(json.dumps(data))

    assert ensure_readmes(collection.parent)

    readme = collection / "2024/README.md"
    asset = json.loads(item.read_text())["assets"]["documentation"]
    assert file_fields(readme).items() <= asset.items()
    assert generate_readmes(collection.parent, check=True).stale == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("referrer_first", "cycle", "alias", "suffix"),
    [
        (True, False, False, ""),
        (False, False, False, ""),
        (True, True, False, ""),
        (True, True, True, ""),
        (True, False, False, "?view=1"),
        (True, False, False, "#section"),
    ],
)
def test_scaffold_restamps_cross_collection_readmes_and_stays_fresh(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    referrer_first: bool,
    cycle: bool,
    alias: bool,
    suffix: str,
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli
    from portolan_cli.readme import ensure_readmes
    from portolan_core.checksums import file_fields

    referrer, target = ("a", "b") if referrer_first else ("b", "a")
    root = tmp_path / "catalog"
    organizer = root / target / "2024/catalog.json"
    organizer.parent.mkdir(parents=True)
    (root / "catalog.json").write_text(json.dumps({"type": "Catalog", "id": "root", "links": []}))
    config = root / ".portolan/config.yaml"
    config.parent.mkdir()
    config.write_text("version: 1\n")
    organizer.write_text(json.dumps({"type": "Catalog", "id": "2024", "links": []}))
    reference = f"../{target}/README.md{suffix}"
    if alias:
        (root / "guide.md").symlink_to(root / target / "README.md")
        reference = "../guide.md"
    references = ((referrer, reference), (target, "2024/README.md"))
    for name, href in references:
        document = root / name / "collection.json"
        document.parent.mkdir(parents=True, exist_ok=True)
        assets = {
            "documentation": {"href": href, "file:size": 1},
            "self": {"href": "README.md", "file:size": 1},
        }
        if name == target and cycle:
            assets["cycle"] = {"href": f"../{referrer}/README.md", "file:size": 1}
        document.write_text(
            json.dumps(
                {
                    "type": "Collection",
                    "id": name,
                    "links": [],
                    "assets": assets,
                }
            )
        )

    assert ensure_readmes(root)

    for name, href in references:
        directory = root / name
        assets = json.loads((directory / "collection.json").read_text())["assets"]
        assert (
            file_fields(directory / href.removesuffix(suffix)).items()
            <= assets["documentation"].items()
        )
        assert file_fields(directory / "README.md").items() <= assets["self"].items()
        if name == target and cycle:
            assert file_fields(root / referrer / "README.md").items() <= assets["cycle"].items()

    assert (
        f"[../{target}/README.md](../{target}/README.md)"
        in (root / referrer / "README.md").read_text()
    )
    monkeypatch.chdir(root)
    result = CliRunner().invoke(cli, ["readme", "--check", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["data"]["fresh"] is True


@pytest.mark.unit
def test_mirror_refuses_a_symlink_without_overwriting_its_target(
    collection_with_items: Path,
) -> None:
    from portolan_cli.stac_parquet import generate_items_parquet

    target = collection_with_items / "unrelated.tif"
    target.write_bytes(b"other catalog data")
    mirror = collection_with_items / "items.parquet"
    mirror.symlink_to(target)

    with pytest.raises(ValueError, match="symbolic link"):
        generate_items_parquet(collection_with_items)

    assert target.read_bytes() == b"other catalog data"
    assert mirror.is_symlink()
    assert mirror.resolve() == target


@pytest.mark.unit
@pytest.mark.skipif(os.name != "posix", reason="POSIX permission modes")
@pytest.mark.parametrize(
    ("old_mode", "symlink"),
    [(None, False), (0o644, False), (0o640, False), (0o444, False), (0o600, True)],
)
def test_mirror_replacement_permissions(
    collection_with_items: Path, old_mode: int | None, *, symlink: bool
) -> None:
    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    mirror = collection_with_items / "items.parquet"
    target = collection_with_items / "other.parquet" if symlink else mirror
    if old_mode is not None:
        target.write_bytes(b"old mirror")
        target.chmod(old_mode)
    if symlink:
        mirror.symlink_to(target)
        with pytest.raises(ValueError, match="symbolic link"):
            generate_items_parquet(collection_with_items)
        assert mirror.is_symlink()
        assert target.read_bytes() == b"old mirror"
        assert stat.S_IMODE(target.stat().st_mode) == old_mode
        return
    if old_mode is not None:
        register_mirror_asset(collection_with_items)

    mask = os.umask(0o027)
    try:
        generate_items_parquet(collection_with_items)
    finally:
        os.umask(mask)

    expected_mode = 0o640 if old_mode is None else old_mode
    assert stat.S_IMODE(mirror.stat().st_mode) == expected_mode


@pytest.mark.unit
def test_failed_mirror_write_preserves_previous_mirror(
    collection_with_items: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stac_geoparquet.arrow

    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    mirror = collection_with_items / "items.parquet"
    mirror.write_bytes(b"old mirror")
    register_mirror_asset(collection_with_items)
    before = set(collection_with_items.iterdir())

    def partial_write(_table: object, path: Path, **_options: object) -> None:
        path.write_bytes(b"partial mirror")
        raise OSError("write failed")

    monkeypatch.setattr(stac_geoparquet.arrow, "to_parquet", partial_write)
    with pytest.raises(OSError, match="write failed"):
        generate_items_parquet(collection_with_items)

    assert mirror.read_bytes() == b"old mirror"
    assert set(collection_with_items.iterdir()) == before


def _write_version_snapshot(collection_dir: Path, version: str) -> None:
    """Write a versions.json with one snapshot, as the add flow would."""
    from datetime import datetime

    from portolan_core.versions import Asset, Version, VersionsFile, write_versions

    write_versions(
        collection_dir / "versions.json",
        VersionsFile(
            spec_version="1.0.0",
            current_version=version,
            versions=[
                Version(
                    version=version,
                    created=datetime(2024, 1, 1, tzinfo=UTC),
                    message="add",
                    breaking=False,
                    assets={
                        "scene-000.tif": Asset(
                            sha256="0" * 64,
                            size_bytes=1,
                            href="landsat/scene-000/scene-000.tif",
                            mtime=0.0,
                        )
                    },
                    changes=["scene-000.tif"],
                )
            ],
        ),
    )


@pytest.fixture
def collection_with_items(tmp_path: Path) -> Path:
    """Create a collection with multiple STAC items for testing."""
    # Create catalog structure
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()

    # Create catalog.json
    catalog_json = {
        "type": "Catalog",
        "stac_version": "1.0.0",
        "id": "test-catalog",
        "description": "Test catalog for stac-geoparquet",
        "links": [
            {"rel": "root", "href": "./catalog.json"},
            {"rel": "child", "href": "./landsat/collection.json"},
        ],
    }
    (catalog_root / "catalog.json").write_text(json.dumps(catalog_json, indent=2))

    # Create collection directory
    collection_dir = catalog_root / "landsat"
    collection_dir.mkdir()

    # Create 5 items (below default threshold of 100, but testable)
    item_links = []
    for i in range(5):
        item_id = f"scene-{i:03d}"
        item_dir = collection_dir / item_id
        item_dir.mkdir()

        # Create item.json
        item_json = {
            "type": "Feature",
            "stac_version": "1.0.0",
            "id": item_id,
            "geometry": {
                "type": "Polygon",
                "coordinates": [
                    [
                        [-122.5 + i * 0.1, 37.7],
                        [-122.4 + i * 0.1, 37.7],
                        [-122.4 + i * 0.1, 37.8],
                        [-122.5 + i * 0.1, 37.8],
                        [-122.5 + i * 0.1, 37.7],
                    ]
                ],
            },
            "bbox": [-122.5 + i * 0.1, 37.7, -122.4 + i * 0.1, 37.8],
            "properties": {
                "datetime": f"2024-01-{i + 1:02d}T00:00:00Z",
                "title": f"Landsat Scene {i}",
            },
            "assets": {
                "data": {
                    "href": f"./{item_id}.tif",
                    "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                    "roles": ["data"],
                }
            },
            "links": [],
            "collection": "landsat",
        }
        (item_dir / f"{item_id}.json").write_text(json.dumps(item_json, indent=2))
        item_links.append({"rel": "item", "href": f"./{item_id}/{item_id}.json"})

    # Create collection.json
    collection_json = {
        "type": "Collection",
        "stac_version": "1.0.0",
        "id": "landsat",
        "description": "Landsat imagery collection",
        "license": "CC-BY-4.0",
        "extent": {
            "spatial": {"bbox": [[-122.5, 37.7, -122.0, 37.8]]},
            "temporal": {"interval": [["2024-01-01T00:00:00Z", None]]},
        },
        "links": [
            {"rel": "root", "href": "../catalog.json"},
            {"rel": "self", "href": "./collection.json"},
            *item_links,
        ],
    }
    (collection_dir / "collection.json").write_text(json.dumps(collection_json, indent=2))

    return collection_dir


@pytest.mark.unit
def test_standalone_nested_mirror_uses_the_root_link(collection_with_items: Path) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import count_items, generate_items_parquet

    root = collection_with_items.parent
    group = root / "group"
    group.mkdir()
    collection = collection_with_items.rename(group / collection_with_items.name)
    base = "https://example.org/catalog/"
    catalog = root / "catalog.json"
    document = json.loads(catalog.read_text())
    document["links"].append({"rel": "self", "href": base + "catalog.json"})
    catalog.write_text(json.dumps(document))
    path = collection / "collection.json"
    document = json.loads(path.read_text())
    for link in document["links"]:
        if link["rel"] == "root":
            link["href"] = "../../catalog.json"
        if link["rel"] == "item":
            link["href"] = base + "group/landsat/" + link["href"].removeprefix("./")
    document["links"].append({"rel": "item", "href": "https://foreign.example/item.json"})
    path.write_text(json.dumps(document))

    assert count_items(collection) == 5
    assert pq.read_table(generate_items_parquet(collection)).num_rows == 5


@pytest.mark.unit
def test_failed_mirror_write_preserves_previous_file(
    collection_with_items: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stac_geoparquet.arrow

    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    mirror = generate_items_parquet(collection_with_items)
    register_mirror_asset(collection_with_items)
    before = mirror.read_bytes()

    def fail(_table: object, dest: Path, **_options: object) -> None:
        dest.write_bytes(b"partial output")
        raise OSError("write failed")

    monkeypatch.setattr(stac_geoparquet.arrow, "to_parquet", fail)
    with pytest.raises(OSError, match="write failed"):
        generate_items_parquet(collection_with_items)
    assert mirror.read_bytes() == before


@pytest.mark.unit
def test_standalone_mirror_from_catalog_root_alias(
    collection_with_items: Path, tmp_path: Path
) -> None:
    from portolan_cli.stac_parquet import count_items, generate_items_parquet

    root = collection_with_items.parent
    (root / ".portolan").mkdir()
    (root / ".portolan" / "config.yaml").write_text("{}")
    alias = tmp_path / "alias"
    try:
        alias.symlink_to(root, target_is_directory=True)
    except OSError:
        pytest.skip("Symlinks are unavailable")
    collection = alias / collection_with_items.name
    assert count_items(collection) == 5
    assert generate_items_parquet(collection).is_file()


@pytest.fixture
def collection_with_organizing_catalogs(tmp_path: Path) -> Path:
    """A collection whose items hang off organizing catalogs (core.md:168-170)."""
    catalog_root = tmp_path / "catalog"
    collection_dir = catalog_root / "landsat"
    collection_dir.mkdir(parents=True)

    (catalog_root / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "stac_version": "1.1.0",
                "id": "test-catalog",
                "description": "Test catalog",
                "links": [
                    {"rel": "root", "href": "./catalog.json"},
                    {"rel": "child", "href": "./landsat/collection.json"},
                ],
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    for index, year in enumerate(("2023", "2024")):
        year_dir = collection_dir / year
        item_id = f"scene-{year}"
        item_dir = year_dir / item_id
        item_dir.mkdir(parents=True)
        (year_dir / "catalog.json").write_text(
            json.dumps(
                {
                    "type": "Catalog",
                    "stac_version": "1.1.0",
                    "id": f"landsat-{year}",
                    "description": f"Scenes from {year}",
                    "links": [
                        {"rel": "root", "href": "../../catalog.json"},
                        {"rel": "parent", "href": "../collection.json"},
                        {"rel": "item", "href": f"./{item_id}/{item_id}.json"},
                    ],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        (item_dir / f"{item_id}.json").write_text(
            json.dumps(
                {
                    "type": "Feature",
                    "stac_version": "1.1.0",
                    "id": item_id,
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [-122.5 + index, 37.7],
                                [-122.4 + index, 37.7],
                                [-122.4 + index, 37.8],
                                [-122.5 + index, 37.8],
                                [-122.5 + index, 37.7],
                            ]
                        ],
                    },
                    "bbox": [-122.5 + index, 37.7, -122.4 + index, 37.8],
                    "properties": {"datetime": f"{year}-01-01T00:00:00Z"},
                    "assets": {
                        "data": {
                            "href": f"./{item_id}.tif",
                            "type": ("image/tiff; application=geotiff; profile=cloud-optimized"),
                            "roles": ["data"],
                        }
                    },
                    "links": [
                        {"rel": "root", "href": "../../../catalog.json"},
                        {"rel": "parent", "href": "../catalog.json"},
                        {"rel": "collection", "href": "../../collection.json"},
                    ],
                    "collection": "landsat",
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    (collection_dir / "collection.json").write_text(
        json.dumps(
            {
                "type": "Collection",
                "stac_version": "1.1.0",
                "id": "landsat",
                "description": "Landsat imagery grouped by year",
                "license": "CC-BY-4.0",
                "extent": {
                    "spatial": {"bbox": [[-122.5, 37.7, -121.4, 37.8]]},
                    "temporal": {"interval": [["2023-01-01T00:00:00Z", None]]},
                },
                "links": [
                    {"rel": "root", "href": "../catalog.json"},
                    {"rel": "parent", "href": "../catalog.json"},
                    {"rel": "child", "href": "./2023/catalog.json"},
                    {"rel": "child", "href": "./2024/catalog.json"},
                ],
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    return collection_dir


@pytest.fixture
def collection_with_many_items(tmp_path: Path) -> Path:
    """Create a collection with 150 items (above default threshold)."""
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()

    # Create catalog.json
    catalog_json = {
        "type": "Catalog",
        "stac_version": "1.0.0",
        "id": "test-catalog",
        "description": "Test catalog with many items",
        "links": [
            {"rel": "root", "href": "./catalog.json"},
            {"rel": "child", "href": "./eurosat/collection.json"},
        ],
    }
    (catalog_root / "catalog.json").write_text(json.dumps(catalog_json, indent=2))

    # Create collection directory
    collection_dir = catalog_root / "eurosat"
    collection_dir.mkdir()

    # Create 150 items (above default threshold of 100)
    item_links = []
    for i in range(150):
        item_id = f"tile-{i:04d}"
        item_dir = collection_dir / item_id
        item_dir.mkdir()

        # Create minimal item.json
        item_json = {
            "type": "Feature",
            "stac_version": "1.0.0",
            "id": item_id,
            "geometry": {
                "type": "Point",
                "coordinates": [i * 0.01, 45.0 + i * 0.001],
            },
            "bbox": [i * 0.01, 45.0 + i * 0.001, i * 0.01, 45.0 + i * 0.001],
            "properties": {"datetime": "2024-01-01T00:00:00Z"},
            "assets": {
                "data": {
                    "href": f"./{item_id}.tif",
                    "type": "image/tiff; application=geotiff",
                    "roles": ["data"],
                }
            },
            "links": [],
            "collection": "eurosat",
        }
        (item_dir / f"{item_id}.json").write_text(json.dumps(item_json, indent=2))
        item_links.append({"rel": "item", "href": f"./{item_id}/{item_id}.json"})

    # Create collection.json
    collection_json = {
        "type": "Collection",
        "stac_version": "1.0.0",
        "id": "eurosat",
        "description": "EuroSAT tiles",
        "license": "CC-BY-4.0",
        "extent": {
            "spatial": {"bbox": [[0, 45, 1.5, 45.15]]},
            "temporal": {"interval": [["2024-01-01T00:00:00Z", None]]},
        },
        "links": [
            {"rel": "root", "href": "../catalog.json"},
            {"rel": "self", "href": "./collection.json"},
            *item_links,
        ],
    }
    (collection_dir / "collection.json").write_text(json.dumps(collection_json, indent=2))

    return collection_dir


# Item Traversal


class TestOwnedItemHrefs:
    """The item walker is public so README generation can reuse it."""

    @pytest.mark.unit
    def test_returns_href_and_resolved_path_pairs(self, collection_with_items: Path) -> None:
        """Each pair carries the written href and the file it resolves to."""
        from portolan_core.stac_links import owned_item_hrefs

        owned = owned_item_hrefs(collection_with_items / "collection.json")

        assert [href for href, _ in owned] == [
            f"./scene-{i:03d}/scene-{i:03d}.json" for i in range(5)
        ]
        assert all(path.exists() for _, path in owned)

    @pytest.mark.unit
    def test_a_query_with_encoded_nul_keeps_its_local_item(
        self, collection_with_items: Path
    ) -> None:
        from portolan_core.stac_links import owned_item_hrefs

        path = collection_with_items / "collection.json"
        before = owned_item_hrefs(path)
        collection = json.loads(path.read_text())
        link = next(link for link in collection["links"] if link["href"] == before[0][0])
        link["href"] += "?token=%00#part"
        path.write_text(json.dumps(collection))

        assert owned_item_hrefs(path) == [(link["href"], before[0][1]), *before[1:]]

    @pytest.mark.unit
    def test_a_network_path_reference_does_not_name_a_local_item(
        self, collection_with_items: Path
    ) -> None:
        from portolan_core.stac_links import owned_item_hrefs

        path = collection_with_items / "collection.json"
        before = owned_item_hrefs(path)
        collection = json.loads(path.read_text())
        collection["links"].append(
            {"rel": "item", "href": "//" + before[0][1].as_posix().lstrip("/")}
        )
        path.write_text(json.dumps(collection))

        assert owned_item_hrefs(path) == before

    @pytest.mark.unit
    def test_native_unc_structural_href_does_not_resolve_on_the_filesystem(
        self, collection_with_items: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from portolan_core import stac_links

        path = collection_with_items / "collection.json"
        before = stac_links.owned_item_hrefs(path)
        remote = r"\\server\share\item.json"
        data = json.loads(path.read_text())
        data["links"].append({"rel": "item", "href": remote})
        path.write_text(json.dumps(data))
        absolute = type(path).is_absolute
        resolve = stac_links._local_link_path

        monkeypatch.setattr(
            type(path),
            "is_absolute",
            lambda candidate: str(candidate) == remote or absolute(candidate),
        )

        def local(root: Path, base: Path, href: str, *, logical: bool = False) -> Path | None:
            assert href != remote, "A UNC href must never reach filesystem resolution"
            return resolve(root, base, href, logical=logical)

        monkeypatch.setattr(stac_links, "_local_link_path", local)
        assert stac_links.owned_item_hrefs(path) == before

    @pytest.mark.unit
    def test_descends_organizing_catalogs(self, collection_with_organizing_catalogs: Path) -> None:
        """Items behind an organizing catalog still belong to the collection."""
        from portolan_core.stac_links import owned_item_hrefs

        assert len(owned_item_hrefs(collection_with_organizing_catalogs / "collection.json")) == 2

    @pytest.mark.unit
    def test_missing_node_returns_empty(self, tmp_path: Path) -> None:
        """A collection with no collection.json owns nothing."""
        from portolan_core.stac_links import owned_item_hrefs

        assert owned_item_hrefs(tmp_path / "collection.json") == []

    @pytest.mark.unit
    @pytest.mark.parametrize("rel", ["child", "item"])
    def test_structural_target_must_be_a_regular_file(
        self, collection_with_items: Path, monkeypatch: pytest.MonkeyPatch, rel: str
    ) -> None:

        from portolan_cli.readme import generate_readme_for_collection
        from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset
        from portolan_core.errors import InvalidStacObjectError
        from portolan_core.stac_links import owned_item_hrefs

        if not hasattr(os, "mkfifo"):
            pytest.skip("FIFOs are unavailable")
        collection = collection_with_items
        mirror = generate_items_parquet(collection)
        register_mirror_asset(collection)
        before = mirror.read_bytes()
        child = collection / "other.json"
        os.mkfifo(child)
        document = collection / "collection.json"
        data = json.loads(document.read_text())
        data["links"].append({"rel": rel, "href": "other.json"})
        document.write_text(json.dumps(data))
        original_read = type(child).read_text

        def read_text(path: Path, **kwargs: Any) -> str:
            assert path != child, "Must not open a FIFO as a document"
            return original_read(path, **kwargs)

        monkeypatch.setattr(type(child), "read_text", read_text)
        readme = generate_readme_for_collection(collection, collection.parent)
        assert "[scene-004/scene-004.tif](scene-004/scene-004.tif)" in readme

        assert len(owned_item_hrefs(document, tolerate_invalid=True)) == 5
        with pytest.raises(InvalidStacObjectError, match=r"other\.json"):
            generate_items_parquet(collection)
        assert mirror.read_bytes() == before

    @pytest.mark.unit
    def test_child_link_cycle_terminates(self, tmp_path: Path) -> None:
        """Two catalogs that link to each other do not recurse without end."""
        from portolan_core.stac_links import owned_item_hrefs

        (tmp_path / "a").mkdir()
        (tmp_path / "collection.json").write_text(
            json.dumps({"links": [{"rel": "child", "href": "./a/catalog.json"}]})
        )
        (tmp_path / "a" / "catalog.json").write_text(
            json.dumps(
                {
                    "type": "Catalog",
                    "links": [
                        {"rel": "item", "href": "./x/x.json"},
                        {"rel": "child", "href": "../a/catalog.json"},
                    ],
                }
            )
        )

        owned = owned_item_hrefs(tmp_path / "collection.json")

        assert [href for href, _ in owned] == ["./x/x.json"]

    @pytest.mark.unit
    def test_shared_catalog_in_two_branches_is_walked_twice(self, tmp_path: Path) -> None:
        """The cycle guard skips only catalogs active in the current branch."""
        from portolan_core.stac_links import owned_item_hrefs

        for name in ("a", "b", "shared"):
            (tmp_path / name).mkdir()
        (tmp_path / "collection.json").write_text(
            json.dumps(
                {
                    "links": [
                        {"rel": "child", "href": "./a/catalog.json"},
                        {"rel": "child", "href": "./b/catalog.json"},
                    ]
                }
            )
        )
        for name in ("a", "b"):
            (tmp_path / name / "catalog.json").write_text(
                json.dumps(
                    {
                        "type": "Catalog",
                        "links": [{"rel": "child", "href": "../shared/catalog.json"}],
                    }
                )
            )
        (tmp_path / "shared" / "catalog.json").write_text(
            json.dumps({"type": "Catalog", "links": [{"rel": "item", "href": "./s/s.json"}]})
        )

        owned = owned_item_hrefs(tmp_path / "collection.json")

        assert [href for href, _ in owned] == ["./s/s.json", "./s/s.json"]


# Item Count and Threshold


class TestItemCount:
    """Tests for counting items."""

    @pytest.mark.unit
    def test_count_retains_missing_item_beneath_file(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import count_items, generate_items_parquet

        (tmp_path / "blocked").write_text("file")
        (tmp_path / "collection.json").write_text(
            json.dumps({"links": [{"rel": "item", "href": "blocked/item.json"}]})
        )
        assert count_items(tmp_path) == 1
        with pytest.raises(ValueError, match=r"stale item links.*blocked/item\.json"):
            generate_items_parquet(tmp_path)

    @pytest.mark.unit
    def test_count_items_in_collection(self, collection_with_items: Path) -> None:
        """Test that count_items returns correct count from collection.json links."""
        from portolan_cli.stac_parquet import count_items

        count = count_items(collection_with_items)
        assert count == 5

    @pytest.mark.unit
    def test_count_items_many_items(self, collection_with_many_items: Path) -> None:
        """Test counting many items in large collection."""
        from portolan_cli.stac_parquet import count_items

        count = count_items(collection_with_many_items)
        assert count == 150

    @pytest.mark.unit
    def test_count_items_descends_organizing_catalogs(
        self, collection_with_organizing_catalogs: Path
    ) -> None:
        """Items under an organizing catalog still belong to the collection.

        Counting only the collection's own ``rel="item"`` links returned 0 here.
        """
        from portolan_cli.stac_parquet import count_items

        assert count_items(collection_with_organizing_catalogs) == 2


# Generate items.parquet


class TestGenerateItemsParquet:
    """Tests for generating items.parquet from STAC items."""

    @pytest.mark.unit
    def test_mirror_includes_items_under_organizing_catalogs(
        self, collection_with_organizing_catalogs: Path
    ) -> None:
        """The mirror must carry every item the collection owns, however nested.

        Reading only the collection's own item links raised "No items found".
        """
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet

        parquet_path = generate_items_parquet(collection_with_organizing_catalogs)

        ids = pq.read_table(parquet_path, columns=["id"]).column("id").to_pylist()
        assert sorted(cast("list[str]", ids)) == ["scene-2023", "scene-2024"]

    @pytest.mark.unit
    def test_generate_items_parquet_creates_file(self, collection_with_items: Path) -> None:
        """Test that generate_items_parquet creates items.parquet file."""
        from portolan_cli.stac_parquet import generate_items_parquet

        parquet_path = generate_items_parquet(collection_with_items)

        assert parquet_path.exists()
        assert parquet_path.name == "items.parquet"
        assert parquet_path.parent == collection_with_items

    @pytest.mark.unit
    def test_generate_items_parquet_is_valid_geoparquet(self, collection_with_items: Path) -> None:
        """Test that generated file is valid GeoParquet with geometry column."""
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet

        parquet_path = generate_items_parquet(collection_with_items)

        # Read and verify structure
        table = pq.read_table(parquet_path)
        assert "geometry" in table.column_names
        assert "id" in table.column_names
        assert len(table) == 5  # 5 items

    @pytest.mark.unit
    def test_generate_items_parquet_preserves_item_ids(self, collection_with_items: Path) -> None:
        """Test that all item IDs are preserved in parquet."""
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet

        parquet_path = generate_items_parquet(collection_with_items)

        table = pq.read_table(parquet_path)
        ids = set(table["id"].to_pylist())
        expected_ids = {f"scene-{i:03d}" for i in range(5)}
        assert ids == expected_ids

    @pytest.mark.unit
    def test_generate_items_parquet_includes_bbox(self, collection_with_items: Path) -> None:
        """Test that bbox is included in parquet columns."""
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet

        parquet_path = generate_items_parquet(collection_with_items)

        table = pq.read_table(parquet_path)
        # stac-geoparquet stores bbox as separate columns or struct
        assert "bbox" in table.column_names or all(
            col in table.column_names
            for col in ["bbox.xmin", "bbox.ymin", "bbox.xmax", "bbox.ymax"]
        )

    @pytest.mark.unit
    def test_generate_items_parquet_handles_empty_collection(self, tmp_path: Path) -> None:
        """Test that empty collection raises appropriate error."""
        from portolan_cli.stac_parquet import generate_items_parquet

        # Create collection with no items
        collection_dir = tmp_path / "empty-collection"
        collection_dir.mkdir()

        collection_json = {
            "type": "Collection",
            "stac_version": "1.0.0",
            "id": "empty",
            "description": "Empty collection",
            "license": "CC-BY-4.0",
            "extent": {
                "spatial": {"bbox": [[-180, -90, 180, 90]]},
                "temporal": {"interval": [[None, None]]},
            },
            "links": [
                {"rel": "self", "href": "./collection.json"},
            ],
        }
        (collection_dir / "collection.json").write_text(json.dumps(collection_json, indent=2))

        with pytest.raises(ValueError, match="No items found"):
            generate_items_parquet(collection_dir)


# Collection Link Management


def _scattered_collection(root: Path, side: int) -> Path:
    """Write a collection of side x side grid items, linked in a shuffled order."""
    import random

    collection_dir = root / "grid"
    collection_dir.mkdir(parents=True)
    cells = [(x, y) for x in range(side) for y in range(side)]
    random.Random(7).shuffle(cells)
    links = []
    for x, y in cells:
        item_id = f"cell-{x:02d}-{y:02d}"
        ring = [[x, y], [x + 1, y], [x + 1, y + 1], [x, y + 1], [x, y]]
        item = {
            "type": "Feature",
            "stac_version": "1.0.0",
            "id": item_id,
            "geometry": {"type": "Polygon", "coordinates": [ring]},
            "bbox": [x, y, x + 1, y + 1],
            "properties": {"datetime": "2024-01-01T00:00:00Z"},
            "assets": {"data": {"href": f"./{item_id}.tif", "roles": ["data"]}},
            "links": [],
            "collection": "grid",
        }
        (collection_dir / f"{item_id}.json").write_text(json.dumps(item))
        links.append({"rel": "item", "href": f"./{item_id}.json"})
    collection = {
        "type": "Collection",
        "stac_version": "1.0.0",
        "id": "grid",
        "description": "Grid",
        "license": "CC-BY-4.0",
        "extent": {
            "spatial": {"bbox": [[0, 0, side, side]]},
            "temporal": {"interval": [["2024-01-01T00:00:00Z", None]]},
        },
        "links": [{"rel": "self", "href": "./collection.json"}, *links],
    }
    (collection_dir / "collection.json").write_text(json.dumps(collection))
    return collection_dir


@pytest.mark.unit
def test_the_items_mirror_orders_its_rows_spatially(tmp_path: Path) -> None:
    """PTL-DAT-006 needs ordered rows. Link order is not spatial, so the writer sorts."""
    import pyarrow.parquet as pq
    from geoparquet_io.api.table import Table

    from portolan_cli.stac_parquet import generate_items_parquet

    collection_dir = _scattered_collection(tmp_path, 20)
    table = pq.read_table(generate_items_parquet(collection_dir))

    ids = table.column("id").to_pylist()
    assert len(ids) == len(set(ids)) == 400
    resorted = Table(table, geometry_column="geometry").sort_hilbert().to_arrow()
    assert resorted.column("id").to_pylist() == ids, "items.parquet rows are not in Hilbert order"


def _items_at(collection_dir: Path, places: list[int], order: list[int]) -> Path:
    """Write one item at each place, with a NaN nodata value, linked in ``order``."""
    collection_dir.mkdir()
    for index, x in enumerate(places):
        item = {
            "type": "Feature",
            "stac_version": "1.0.0",
            "id": f"i{index}",
            "geometry": {"type": "Point", "coordinates": [x, 0]},
            "bbox": [x, 0, x, 0],
            "properties": {"datetime": "2024-01-01T00:00:00Z"},
            "assets": {"data": {"href": "./a.tif", "bands": [{"nodata": "nan"}]}},
            "links": [],
        }
        (collection_dir / f"i{index}.json").write_text(json.dumps(item))
    links = [{"rel": "item", "href": f"./i{index}.json"} for index in order]
    collection = {"type": "Collection", "id": "c", "links": links}
    (collection_dir / "collection.json").write_text(json.dumps(collection))
    return collection_dir


@pytest.mark.unit
@given(data=st.data(), places=st.lists(st.integers(0, 3), min_size=1, max_size=9))
@example(data=None, places=[1, 1, 0])
def test_the_mirror_depends_on_the_items_and_not_on_their_link_order(
    data: st.DataObject | None, places: list[int]
) -> None:
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet

    order = list(range(len(places)))
    shuffled = data.draw(st.permutations(order)) if data else order[::-1]
    with tempfile.TemporaryDirectory() as directory, pytest.MonkeyPatch.context() as patch:
        patch.setattr("portolan_cli.stac_parquet._ROW_GROUP_ROWS", 4, raising=False)
        first, second = (
            generate_items_parquet(_items_at(Path(directory) / name, places, links))
            for name, links in (("a", order), ("b", shuffled))
        )
        assert first.read_bytes() == second.read_bytes()
        footer = pq.ParquetFile(first).metadata

    groups = [footer.row_group(index) for index in range(footer.num_row_groups)]
    assert sum(group.num_rows for group in groups) == len(places)
    assert max(group.num_rows for group in groups) <= 4
    assert {group.column(0).compression for group in groups} == {"ZSTD"}


@pytest.mark.unit
def test_the_mirror_of_an_earlier_release_stays_until_an_item_changes(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    collection_dir = _items_at(tmp_path / "c", [1, 1, 0], [2, 1, 0])
    mirror = generate_items_parquet(collection_dir)
    register_mirror_asset(collection_dir)
    rows = pq.read_table(mirror)
    # Rows of one place kept the link order, in a Snappy file.
    pq.write_table(rows.take([0, 2, 1]), mirror)
    old = mirror.read_bytes()

    generate_items_parquet(collection_dir)
    assert mirror.read_bytes() == old

    # A copied catalog can write the metadata of the geometry field with other JSON spaces.
    crs = json.loads(rows.schema.metadata[b"geo"])["columns"]["geometry"]["crs"]
    respaced: dict[bytes | str, bytes | str] = {
        "ARROW:extension:name": "geoarrow.wkb",
        "ARROW:extension:metadata": json.dumps({"crs": crs}, indent=1),
    }
    index = rows.schema.get_field_index("geometry")
    field = pa.field("geometry", pa.binary(), metadata=respaced)
    plain = rows["geometry"].cast(pa.binary())
    copied = rows.set_column(index, field, plain).replace_schema_metadata(rows.schema.metadata)
    pq.write_table(copied, mirror)
    old = mirror.read_bytes()
    generate_items_parquet(collection_dir)
    assert mirror.read_bytes() == old

    pq.write_table(rows, mirror, write_statistics=False)
    generate_items_parquet(collection_dir)
    group = pq.read_metadata(mirror).row_group(0)
    assert all(
        group.column(i).is_stats_set
        for i in range(group.num_columns)
        if group.column(i).path_in_schema.startswith("bbox.")
    )

    pq.write_table(rows.replace_schema_metadata(None), mirror)
    generate_items_parquet(collection_dir)
    assert b"geo" in pq.read_schema(mirror).metadata

    item = json.loads((collection_dir / "i1.json").read_text())
    item["properties"]["title"] = "New"
    (collection_dir / "i1.json").write_text(json.dumps(item))
    generate_items_parquet(collection_dir)
    assert pq.read_table(mirror)["id"].to_pylist() == ["i2", "i0", "i1"]
    assert pq.read_table(mirror)["title"].to_pylist() == [None, None, "New"]


@pytest.mark.unit
def test_a_mirror_that_loses_an_item_does_not_replace_the_old_one(
    collection_with_items: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stac_geoparquet.arrow

    from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

    mirror = collection_with_items / "items.parquet"
    mirror.write_bytes(b"old mirror")
    register_mirror_asset(collection_with_items)
    write = stac_geoparquet.arrow.to_parquet

    def lossy(rows: Any, path: Path, **options: Any) -> None:
        write(pa.RecordBatchReader.from_stream(rows).read_all().slice(1), path, **options)

    monkeypatch.setattr(stac_geoparquet.arrow, "to_parquet", lossy)
    with pytest.raises(ValueError, match="does not hold the id of each item"):
        generate_items_parquet(collection_with_items)

    assert mirror.read_bytes() == b"old mirror"


class TestMirrorRegistration:
    """Tests for registering the item mirror in collection.json."""

    @pytest.mark.unit
    def test_register_mirror_writes_no_link(self, collection_with_items: Path) -> None:
        """Registration writes the collection-level asset and no link at all."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        collection_json = json.loads((collection_with_items / "collection.json").read_text())
        parquet_links = [
            link
            for link in collection_json["links"]
            if link.get("type") == "application/vnd.apache.parquet"
        ]
        assert parquet_links == []
        assert collection_json["assets"]["geoparquet-items"]["href"] == "./items.parquet"

    @pytest.mark.unit
    def test_register_mirror_removes_legacy_link(self, collection_with_items: Path) -> None:
        """A rel="items" link written by an older CLI is removed on refresh."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)

        collection_json_path = collection_with_items / "collection.json"
        data = json.loads(collection_json_path.read_text())
        data["links"].append(
            {
                "rel": "items",
                "href": "./items.parquet",
                "type": "application/vnd.apache.parquet",
                "title": "STAC items as GeoParquet",
            }
        )
        collection_json_path.write_text(json.dumps(data))

        register_mirror_asset(collection_with_items)

        collection_json = json.loads(collection_json_path.read_text())
        assert all(link.get("rel") != "items" for link in collection_json["links"])

    @pytest.mark.unit
    def test_register_mirror_idempotent(self, collection_with_items: Path) -> None:
        """Registering twice keeps exactly one asset and still no link."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        register_mirror_asset(collection_with_items)

        collection_json = json.loads((collection_with_items / "collection.json").read_text())
        mirror_assets = [
            asset
            for asset in collection_json["assets"].values()
            if asset.get("href") == "./items.parquet"
        ]
        assert len(mirror_assets) == 1
        assert all(link.get("rel") != "items" for link in collection_json["links"])

    @pytest.mark.unit
    def test_has_mirror_asset_returns_true_when_present(self, collection_with_items: Path) -> None:
        """has_mirror_asset returns True once the asset is registered."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            has_mirror_asset,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        assert has_mirror_asset(collection_with_items) is True

    @pytest.mark.unit
    def test_has_mirror_asset_detects_legacy_link_only_catalog(
        self, collection_with_items: Path
    ) -> None:
        """A legacy catalog registered only via the link still counts as mirrored."""
        from portolan_cli.stac_parquet import has_mirror_asset

        collection_json_path = collection_with_items / "collection.json"
        data = json.loads(collection_json_path.read_text())
        data["links"].append(
            {
                "rel": "items",
                "href": "./items.parquet",
                "type": "application/vnd.apache.parquet",
            }
        )
        collection_json_path.write_text(json.dumps(data))

        assert has_mirror_asset(collection_with_items) is True

    @pytest.mark.unit
    def test_has_mirror_asset_returns_false_when_missing(self, collection_with_items: Path) -> None:
        """has_mirror_asset returns False when nothing registers the mirror."""
        from portolan_cli.stac_parquet import has_mirror_asset

        assert has_mirror_asset(collection_with_items) is False


# Full Workflow


class TestFullWorkflow:
    """Tests for the complete stac-geoparquet generation workflow."""

    @pytest.mark.unit
    def test_generate_and_register_workflow(self, collection_with_items: Path) -> None:
        """Test the full workflow: generate parquet, register asset, verify."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            has_mirror_asset,
            register_mirror_asset,
        )

        # Initial state: no parquet
        assert not (collection_with_items / "items.parquet").exists()
        assert has_mirror_asset(collection_with_items) is False

        # Generate and register
        parquet_path = generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        # Final state: parquet exists and registered
        assert parquet_path.exists()
        assert has_mirror_asset(collection_with_items) is True

    @pytest.mark.unit
    def test_regenerate_parquet_overwrites(self, collection_with_items: Path) -> None:
        """Test that regenerating parquet overwrites existing file."""
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset

        # Generate first time
        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        # Add a new item to the collection
        item_id = "scene-new"
        item_dir = collection_with_items / item_id
        item_dir.mkdir()

        item_json = {
            "type": "Feature",
            "stac_version": "1.0.0",
            "id": item_id,
            "geometry": {"type": "Point", "coordinates": [-122.0, 37.5]},
            "bbox": [-122.0, 37.5, -122.0, 37.5],
            "properties": {"datetime": "2024-01-10T00:00:00Z"},
            "assets": {
                "data": {
                    "href": f"./{item_id}.tif",
                    "type": "image/tiff; application=geotiff",
                    "roles": ["data"],
                }
            },
            "links": [],
            "collection": "landsat",
        }
        (item_dir / f"{item_id}.json").write_text(json.dumps(item_json, indent=2))

        # Update collection.json with new item link
        collection_json = json.loads((collection_with_items / "collection.json").read_text())
        collection_json["links"].append({"rel": "item", "href": f"./{item_id}/{item_id}.json"})
        (collection_with_items / "collection.json").write_text(
            json.dumps(collection_json, indent=2)
        )

        # Regenerate
        parquet_path = generate_items_parquet(collection_with_items)

        # Verify new item count (5 original + 1 new = 6)
        table = pq.read_table(parquet_path)
        assert len(table) == 6


# Error Handling


class TestErrorHandling:
    """Tests for error handling in stac-parquet module."""

    @pytest.mark.unit
    def test_stale_item_link_raises_error(self, tmp_path: Path) -> None:
        """Test that missing item files raise ValueError with clear message."""
        from portolan_cli.stac_parquet import generate_items_parquet

        # Create collection with item link but no actual item file
        collection_dir = tmp_path / "stale-collection"
        collection_dir.mkdir()

        collection_json = {
            "type": "Collection",
            "stac_version": "1.0.0",
            "id": "stale",
            "description": "Collection with stale links",
            "license": "CC-BY-4.0",
            "extent": {
                "spatial": {"bbox": [[-180, -90, 180, 90]]},
                "temporal": {"interval": [[None, None]]},
            },
            "links": [
                {"rel": "self", "href": "./collection.json"},
                {"rel": "item", "href": "./missing-item/item.json"},  # This doesn't exist
            ],
        }
        (collection_dir / "collection.json").write_text(json.dumps(collection_json, indent=2))
        with pytest.raises(ValueError, match="stale item links"):
            generate_items_parquet(collection_dir)


# Collection-Level Asset


class TestCollectionLevelAsset:
    """Tests for collection-level asset."""

    @pytest.mark.unit
    def test_register_mirror_creates_collection_asset(self, collection_with_items: Path) -> None:
        """The asset carries the spec role and media type (PORTO-FMT-041)."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        collection_json = json.loads((collection_with_items / "collection.json").read_text())

        assert "assets" in collection_json
        assert "geoparquet-items" in collection_json["assets"]

        asset = collection_json["assets"]["geoparquet-items"]
        assert asset["href"] == "./items.parquet"
        assert asset["type"] == "application/vnd.apache.parquet"
        assert asset["roles"] == ["collection-mirror"]

    @pytest.mark.unit
    def test_collection_asset_idempotent(self, collection_with_items: Path) -> None:
        """Registering twice doesn't duplicate the asset."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)

        register_mirror_asset(collection_with_items)
        register_mirror_asset(collection_with_items)

        collection_json = json.loads((collection_with_items / "collection.json").read_text())

        # Should have exactly one parquet asset
        parquet_assets = [
            (k, v)
            for k, v in collection_json.get("assets", {}).items()
            if v.get("href") == "./items.parquet"
        ]
        assert len(parquet_assets) == 1

    @pytest.mark.unit
    @pytest.mark.parametrize("legacy_roles", [["stac-items"], ["data", "collection-mirror"]])
    def test_legacy_asset_is_upgraded_to_the_spec_role(
        self, collection_with_items: Path, legacy_roles: list[str]
    ) -> None:
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        collection_json_path = collection_with_items / "collection.json"
        data = json.loads(collection_json_path.read_text())
        # Simulate a catalog written by an older version: community role only,
        # plus an unrelated asset that must stay untouched.
        data["assets"]["geoparquet-items"]["roles"] = legacy_roles
        data["assets"]["thumbnail"] = {"href": "./thumb.png", "roles": ["thumbnail"]}
        collection_json_path.write_text(json.dumps(data, indent=2))

        register_mirror_asset(collection_with_items)

        data = json.loads(collection_json_path.read_text())
        roles = data["assets"]["geoparquet-items"]["roles"]
        assert roles == ["collection-mirror"]
        assert data["assets"]["thumbnail"]["roles"] == ["thumbnail"]

    @pytest.mark.unit
    def test_remove_mirror_removes_asset_and_legacy_link(self, collection_with_items: Path) -> None:
        """Removal drops the asset and any legacy rel="items" link."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
            remove_mirror_from_collection,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        # Add a legacy link so removal has to clean both registrations
        collection_json_path = collection_with_items / "collection.json"
        data = json.loads(collection_json_path.read_text())
        data["links"].append(
            {"rel": "items", "href": "./items.parquet", "type": "application/vnd.apache.parquet"}
        )
        collection_json_path.write_text(json.dumps(data))

        result = remove_mirror_from_collection(collection_with_items)
        assert result is True

        collection_json = json.loads(collection_json_path.read_text())
        assert "geoparquet-items" not in collection_json.get("assets", {})
        assert all(link.get("rel") != "items" for link in collection_json["links"])


# file:size / file:checksum on the mirror asset


def _mirror_asset(collection_dir: Path) -> dict[str, object]:
    """The geoparquet-items asset as it stands on disk."""
    data = json.loads((collection_dir / "collection.json").read_text())
    asset: dict[str, object] = data["assets"]["geoparquet-items"]
    return asset


def _append_item(collection_dir: Path, item_id: str) -> None:
    """Add one more item so the next items.parquet differs from the last."""
    item_dir = collection_dir / item_id
    item_dir.mkdir()
    item_json = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": item_id,
        "geometry": {
            "type": "Polygon",
            "coordinates": [
                [[-121.5, 37.7], [-121.4, 37.7], [-121.4, 37.8], [-121.5, 37.8], [-121.5, 37.7]]
            ],
        },
        "bbox": [-121.5, 37.7, -121.4, 37.8],
        "properties": {"datetime": "2024-02-01T00:00:00Z", "title": f"Landsat {item_id}"},
        "assets": {
            "data": {
                "href": f"./{item_id}.tif",
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "roles": ["data"],
            }
        },
        "links": [],
        "collection": "landsat",
    }
    (item_dir / f"{item_id}.json").write_text(json.dumps(item_json, indent=2))

    collection_path = collection_dir / "collection.json"
    data = json.loads(collection_path.read_text())
    data["links"].append({"rel": "item", "href": f"./{item_id}/{item_id}.json"})
    collection_path.write_text(json.dumps(data, indent=2))


class TestMirrorAssetFileFields:
    """The mirror asset must publish file:size and file:checksum."""

    @pytest.mark.unit
    def test_asset_carries_file_size_and_checksum(self, collection_with_items: Path) -> None:
        import hashlib

        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        raw = (collection_with_items / "items.parquet").read_bytes()
        asset = _mirror_asset(collection_with_items)
        assert asset["file:size"] == len(raw)
        assert asset["file:checksum"] == f"1220{hashlib.sha256(raw).hexdigest()}"

    @pytest.mark.unit
    def test_checksum_is_a_well_formed_multihash(self, collection_with_items: Path) -> None:
        # PORTO-CORE-029 / PTL-AST-004. Assert with rashid's own predicate so the
        # test cannot drift away from the rule that gates the catalog.
        from rashid_core.api import is_well_formed_multihash

        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        assert is_well_formed_multihash(_mirror_asset(collection_with_items)["file:checksum"])

    @pytest.mark.unit
    def test_regenerating_the_parquet_refreshes_the_checksum(
        self, collection_with_items: Path
    ) -> None:
        import hashlib

        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        first = dict(_mirror_asset(collection_with_items))

        _append_item(collection_with_items, "scene-005")
        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)

        raw = (collection_with_items / "items.parquet").read_bytes()
        asset = _mirror_asset(collection_with_items)
        assert asset["file:checksum"] != first["file:checksum"]
        assert asset["file:checksum"] == f"1220{hashlib.sha256(raw).hexdigest()}"
        assert asset["file:size"] == len(raw)

    @pytest.mark.unit
    def test_an_older_asset_without_the_fields_is_backfilled(
        self, collection_with_items: Path
    ) -> None:
        """A catalog written before this fix must gain the fields on the next run."""
        import hashlib

        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        data = json.loads(collection_path.read_text())
        data["assets"] = {
            "geoparquet-items": {
                "href": "./items.parquet",
                "type": "application/vnd.apache.parquet",
                "roles": ["stac-items"],
            }
        }
        collection_path.write_text(json.dumps(data, indent=2))

        register_mirror_asset(collection_with_items)

        raw = (collection_with_items / "items.parquet").read_bytes()
        asset = _mirror_asset(collection_with_items)
        assert asset["file:size"] == len(raw)
        assert asset["file:checksum"] == f"1220{hashlib.sha256(raw).hexdigest()}"

    @pytest.mark.unit
    def test_fields_are_absent_when_the_parquet_was_never_written(
        self, collection_with_items: Path
    ) -> None:
        """Never fabricate. Registration still happens; the claim does not."""
        from portolan_cli.stac_parquet import register_mirror_asset

        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert "file:size" not in asset
        assert "file:checksum" not in asset

    @pytest.mark.unit
    def test_stale_fields_are_stripped_when_the_parquet_disappears(
        self, collection_with_items: Path
    ) -> None:
        """Absence is a PTL-AST-003 warning; a claim about missing bytes is an error."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        assert "file:size" in _mirror_asset(collection_with_items)

        (collection_with_items / "items.parquet").unlink()
        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert "file:size" not in asset
        assert "file:checksum" not in asset

    @pytest.mark.unit
    def test_a_foreign_href_is_not_stamped_from_items_parquet(
        self, collection_with_items: Path
    ) -> None:
        """The asset matches by key too, so stamp each asset from its own href."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        data = json.loads(collection_path.read_text())
        data["assets"] = {
            "geoparquet-items": {
                "href": "./elsewhere.parquet",
                "type": "application/vnd.apache.parquet",
                "roles": ["stac-items"],
            }
        }
        collection_path.write_text(json.dumps(data, indent=2))

        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert "file:size" not in asset
        assert "file:checksum" not in asset

    @pytest.mark.unit
    def test_the_file_extension_is_declared_once(self, collection_with_items: Path) -> None:
        from portolan_cli.stac import EXTENSION_URLS
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        register_mirror_asset(collection_with_items)

        data = json.loads((collection_with_items / "collection.json").read_text())
        assert data["stac_extensions"].count(EXTENSION_URLS["file"]) == 1

    @pytest.mark.unit
    def test_a_second_call_without_regeneration_rewrites_nothing(
        self, collection_with_items: Path
    ) -> None:
        """Refreshing must not mark the collection modified when nothing moved."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        before = collection_path.read_text()

        register_mirror_asset(collection_with_items)

        assert collection_path.read_text() == before


class TestUnverifiableHrefsAreLeftAlone:
    """Only a missing local file proves a published claim is false."""

    @staticmethod
    def _write_mirror(collection_dir: Path, asset: dict[str, object]) -> None:
        collection_path = collection_dir / "collection.json"
        data = json.loads(collection_path.read_text())
        data["assets"] = {"geoparquet-items": asset}
        collection_path.write_text(json.dumps(data, indent=2))

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "href",
        [
            "https://data.example.org/imagery/items.parquet",
            "s3://example-bucket/imagery/items.parquet",
            "/srv/catalog/imagery/items.parquet",
        ],
        ids=["https", "s3", "absolute-local"],
    )
    def test_an_unreadable_href_keeps_its_published_claim(
        self, collection_with_items: Path, href: str
    ) -> None:
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        claim = f"1220{'ab' * 32}"
        self._write_mirror(
            collection_with_items,
            {
                "href": href,
                "type": "application/vnd.apache.parquet",
                "roles": ["stac-items"],
                "file:size": 4096,
                "file:checksum": claim,
            },
        )

        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert asset["file:size"] == 4096
        assert asset["file:checksum"] == claim

    @pytest.mark.unit
    def test_a_directory_href_keeps_its_published_claim(self, collection_with_items: Path) -> None:
        """A FileGDB asset is a directory; compute_checksum rejects one outright."""
        from portolan_cli.stac_parquet import register_mirror_asset

        (collection_with_items / "layers.gdb").mkdir()
        claim = f"1220{'cd' * 32}"
        self._write_mirror(
            collection_with_items,
            {
                "href": "./layers.gdb",
                "type": "application/vnd.apache.parquet",
                "roles": ["stac-items"],
                "file:size": 8192,
                "file:checksum": claim,
            },
        )

        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert asset["file:size"] == 8192
        assert asset["file:checksum"] == claim

    @pytest.mark.unit
    def test_a_null_valued_field_is_still_removed(self, collection_with_items: Path) -> None:
        """Membership decides, not the popped value: null is a field, and it must go."""
        from portolan_cli.stac_parquet import register_mirror_asset

        self._write_mirror(
            collection_with_items,
            {
                "href": "./items.parquet",
                "type": "application/vnd.apache.parquet",
                "roles": ["stac-items"],
                "file:size": None,
                "file:checksum": None,
            },
        )

        register_mirror_asset(collection_with_items)

        asset = _mirror_asset(collection_with_items)
        assert "file:size" not in asset
        assert "file:checksum" not in asset


class TestFileExtensionDeclaration:
    """The declaration follows the fields, in both directions."""

    @pytest.mark.unit
    def test_it_is_withdrawn_when_the_last_file_field_goes(
        self, collection_with_items: Path
    ) -> None:
        from portolan_cli.stac import EXTENSION_URLS
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        assert EXTENSION_URLS["file"] in json.loads(collection_path.read_text())["stac_extensions"]

        (collection_with_items / "items.parquet").unlink()
        register_mirror_asset(collection_with_items)

        data = json.loads(collection_path.read_text())
        assert EXTENSION_URLS["file"] not in data["stac_extensions"]

    @pytest.mark.unit
    def test_it_survives_while_item_assets_still_carry_the_fields(
        self, collection_with_items: Path
    ) -> None:
        from portolan_cli.stac import EXTENSION_URLS
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        collection_path = collection_with_items / "collection.json"

        item_path = collection_with_items / "scene-000" / "scene-000.json"
        item = json.loads(item_path.read_text())
        item["assets"]["data"]["file:size"] = 1024
        item_path.write_text(json.dumps(item, indent=2))

        (collection_with_items / "items.parquet").unlink()
        register_mirror_asset(collection_with_items)

        data = json.loads(collection_path.read_text())
        assert EXTENSION_URLS["file"] in data["stac_extensions"]

    @pytest.mark.unit
    def test_a_stale_asset_count_no_longer_keeps_the_uri(self, collection_with_items: Path) -> None:
        """The removed tally is not evidence: only a live file: field is."""
        from portolan_cli.stac import EXTENSION_URLS
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        register_mirror_asset(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        data = json.loads(collection_path.read_text())
        data["portolan:asset_count"] = 3
        collection_path.write_text(json.dumps(data, indent=2))

        (collection_with_items / "items.parquet").unlink()
        register_mirror_asset(collection_with_items)

        data = json.loads(collection_path.read_text())
        assert EXTENSION_URLS["file"] not in data["stac_extensions"]

    @pytest.mark.unit
    def test_a_malformed_extension_list_does_not_crash(self, collection_with_items: Path) -> None:
        """stac_extensions as a string is invalid STAC; report it, do not append to it."""
        from portolan_cli.stac_parquet import (
            generate_items_parquet,
            register_mirror_asset,
        )

        generate_items_parquet(collection_with_items)
        collection_path = collection_with_items / "collection.json"
        data = json.loads(collection_path.read_text())
        data["stac_extensions"] = "https://stac-extensions.github.io/file/v2.1.0/schema.json"
        collection_path.write_text(json.dumps(data, indent=2))

        register_mirror_asset(collection_with_items)

        data = json.loads(collection_path.read_text())
        assert data["stac_extensions"] == (
            "https://stac-extensions.github.io/file/v2.1.0/schema.json"
        )


# generate_parquet_mirrors (post-add orchestration)


class TestGenerateParquetMirrors:
    """Tests for the post-add mirror orchestration."""

    @pytest.mark.unit
    def test_explicit_flag_generates_parquet(self, collection_with_items: Path) -> None:
        """--stac-geoparquet (generate_parquet=True) generates items.parquet."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent
        report = generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=True,
        )

        assert (collection_with_items / "items.parquet").exists()
        assert report.generated == ["landsat"]
        assert report.failed == {}

    @pytest.mark.unit
    def test_default_generates_without_flag_or_config(self, collection_with_items: Path) -> None:
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent
        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
        )

        assert (collection_with_items / "items.parquet").exists()
        collection_json = json.loads((collection_with_items / "collection.json").read_text())
        assert "geoparquet-items" in collection_json["assets"]

    @pytest.mark.unit
    def test_config_opt_out_disables_generation(self, collection_with_items: Path) -> None:
        """parquet.enabled=false suppresses the default generation."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent
        (catalog_root / ".portolan").mkdir(exist_ok=True)
        (catalog_root / ".portolan" / "config.yaml").write_text("parquet:\n  enabled: false\n")

        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
        )

        assert not (collection_with_items / "items.parquet").exists()

    @pytest.mark.unit
    def test_explicit_flag_overrides_opt_out(self, collection_with_items: Path) -> None:
        """--stac-geoparquet generates even when config opts out."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent
        (catalog_root / ".portolan").mkdir(exist_ok=True)
        (catalog_root / ".portolan" / "config.yaml").write_text("parquet:\n  enabled: false\n")

        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=True,
        )

        assert (collection_with_items / "items.parquet").exists()

    @pytest.mark.unit
    def test_missing_collection_json_is_skipped(self, tmp_path: Path) -> None:
        """An affected collection without collection.json is a no-op, not an error."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        (tmp_path / "catalog.json").write_text("{}")
        # Should not raise even though 'ghost' has no collection.json
        generate_parquet_mirrors(
            tmp_path,
            {"ghost"},
            generate_parquet=True,
        )
        assert not (tmp_path / "ghost" / "items.parquet").exists()

    @pytest.mark.unit
    def test_empty_affected_is_noop(self, tmp_path: Path) -> None:
        """No affected collections returns without touching the filesystem."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        # No exception, nothing created
        report = generate_parquet_mirrors(tmp_path, set(), generate_parquet=True)
        assert report.generated == []
        assert report.failed == {}

    @pytest.mark.unit
    def test_itemless_collection_gets_no_mirror(self, tmp_path: Path) -> None:
        """A collection with only collection-level assets publishes no mirror."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors

        collection_dir = tmp_path / "vectors"
        collection_dir.mkdir()
        (collection_dir / "collection.json").write_text(
            json.dumps(
                {
                    "type": "Collection",
                    "stac_version": "1.1.0",
                    "id": "vectors",
                    "description": "Collection-level vector asset only",
                    "license": "CC-BY-4.0",
                    "extent": {
                        "spatial": {"bbox": [[0, 0, 1, 1]]},
                        "temporal": {"interval": [[None, None]]},
                    },
                    "links": [],
                    "assets": {
                        "vectors": {"href": "./vectors.parquet", "roles": ["data"]},
                    },
                }
            )
        )

        report = generate_parquet_mirrors(tmp_path, {"vectors"}, generate_parquet=False)

        assert not (collection_dir / "items.parquet").exists()
        assert report.generated == []

    @pytest.mark.unit
    def test_mirror_folds_into_the_version_add_just_wrote(
        self, collection_with_items: Path
    ) -> None:
        from portolan_cli.stac_parquet import generate_parquet_mirrors
        from portolan_core.versions import read_versions

        catalog_root = collection_with_items.parent
        _write_version_snapshot(collection_with_items, "1.0.0")

        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
            versioned_collections={"landsat"},
        )

        versions = read_versions(collection_with_items / "versions.json")
        assert [v.version for v in versions.versions] == ["1.0.0"]
        assert "items.parquet" in versions.versions[-1].assets

    @pytest.mark.unit
    def test_unversioned_collection_gets_its_own_version(self, collection_with_items: Path) -> None:
        from portolan_cli.stac_parquet import generate_parquet_mirrors
        from portolan_core.versions import read_versions

        catalog_root = collection_with_items.parent
        _write_version_snapshot(collection_with_items, "1.0.0")

        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
            versioned_collections=set(),
        )

        versions = read_versions(collection_with_items / "versions.json")
        assert [v.version for v in versions.versions] == ["1.0.0", "1.0.1"]
        assert "items.parquet" in versions.versions[-1].assets

    @pytest.mark.unit
    def test_unchanged_mirror_is_not_reversioned(self, collection_with_items: Path) -> None:
        """Re-adding with identical items records nothing new in versions.json."""
        from portolan_cli.stac_parquet import generate_parquet_mirrors
        from portolan_core.versions import read_versions

        catalog_root = collection_with_items.parent
        _write_version_snapshot(collection_with_items, "1.0.0")

        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
            versioned_collections={"landsat"},
        )
        first = read_versions(collection_with_items / "versions.json")

        # Second run: same items, regenerated mirror, no versioned snapshot
        generate_parquet_mirrors(
            catalog_root,
            {"landsat"},
            generate_parquet=False,
            versioned_collections=set(),
        )
        second = read_versions(collection_with_items / "versions.json")

        assert [v.version for v in second.versions] == [v.version for v in first.versions]

    @pytest.mark.unit
    def test_explicit_failure_reraises(self, collection_with_items: Path) -> None:
        """An explicit --stac-geoparquet generation failure propagates (fails the command)."""
        from unittest.mock import patch

        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent
        with (
            patch(
                "portolan_cli.stac_parquet.generate_items_parquet",
                side_effect=RuntimeError("boom"),
            ),
            pytest.raises(RuntimeError, match="boom"),
        ):
            generate_parquet_mirrors(
                catalog_root,
                {"landsat"},
                generate_parquet=True,
            )

    @pytest.mark.unit
    def test_auto_failure_warns_not_raises(self, collection_with_items: Path) -> None:
        """A default-generation failure goes into the report instead of raising."""
        from unittest.mock import patch

        from portolan_cli.stac_parquet import generate_parquet_mirrors

        catalog_root = collection_with_items.parent

        with patch(
            "portolan_cli.stac_parquet.generate_items_parquet",
            side_effect=RuntimeError("boom"),
        ):
            # generate_parquet=False → default path → should NOT raise
            report = generate_parquet_mirrors(
                catalog_root,
                {"landsat"},
                generate_parquet=False,
            )
        assert not (collection_with_items / "items.parquet").exists()
        assert report.generated == []
        assert str(report.failed["landsat"]) == "boom"

    @pytest.mark.unit
    def test_auto_count_failure_is_reported_and_other_collection_is_generated(
        self, collection_with_items: Path
    ) -> None:
        from portolan_cli.stac_parquet import generate_parquet_mirrors, generate_stac_geoparquet

        root = collection_with_items.parent
        broken = root / "broken"
        broken.mkdir()
        (broken / "collection.json").write_text(
            json.dumps(
                {"type": "Collection", "links": [{"rel": "child", "href": "missing/catalog.json"}]}
            )
        )
        report = generate_parquet_mirrors(root, {"broken", "landsat"}, generate_parquet=False)
        assert report.generated == ["landsat"]
        assert isinstance(report.failed["broken"], FileNotFoundError)
        assert (collection_with_items / "items.parquet").is_file()
        with pytest.raises(FileNotFoundError, match=r"catalog\.json"):
            generate_parquet_mirrors(root, {"broken"}, generate_parquet=True)
        explicit = generate_stac_geoparquet(root)
        assert [outcome.collection for outcome in explicit.results] == ["landsat"]
        assert [outcome.collection for outcome in explicit.outcomes if outcome.error] == ["broken"]


_FILE_URI = "https://stac-extensions.github.io/file/v2.1.0/schema.json"
_TABLE_URI = "https://stac-extensions.github.io/table/v1.2.0/schema.json"


def _stale_collection(tmp_path: Path) -> Path:
    """A collection whose README asset and item asset carry stale file fields."""
    collection_dir = tmp_path / "roads"
    item_dir = collection_dir / "scene"
    item_dir.mkdir(parents=True)
    (collection_dir / "README.md").write_text("# new text\n", encoding="utf-8")
    (item_dir / "scene.tif").write_bytes(b"new bytes")
    stale = {"file:size": 1, "file:checksum": "1220" + "0" * 64}
    item = {
        "type": "Feature",
        "stac_version": "1.1.0",
        "id": "scene",
        "stac_extensions": [],
        "properties": {"table:column_statistics": {}},
        "assets": {"data": {"href": "scene.tif", "roles": ["data"], **stale}},
        "links": [],
    }
    (item_dir / "scene.json").write_text(json.dumps(item), encoding="utf-8")
    collection = {
        "type": "Collection",
        "id": "roads",
        "stac_extensions": [],
        "assets": {"documentation": {"href": "./README.md", "roles": ["documentation"], **stale}},
        "links": [{"rel": "item", "href": "./scene/scene.json"}],
    }
    (collection_dir / "collection.json").write_text(json.dumps(collection), encoding="utf-8")
    return collection_dir


class TestRestampCollectionAssets:
    """One pass stamps file fields and declares the extensions they use."""

    @pytest.mark.unit
    def test_it_stamps_the_collection_and_its_items(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import restamp_collection_assets
        from portolan_core.checksums import file_fields

        collection_dir = _stale_collection(tmp_path)

        assert restamp_collection_assets(collection_dir) is True

        collection = json.loads((collection_dir / "collection.json").read_text())
        item = json.loads((collection_dir / "scene" / "scene.json").read_text())
        readme_fields = file_fields(collection_dir / "README.md")
        assert {k: collection["assets"]["documentation"][k] for k in readme_fields} == (
            readme_fields
        )
        tif_fields = file_fields(collection_dir / "scene" / "scene.tif")
        assert {k: item["assets"]["data"][k] for k in tif_fields} == tif_fields
        assert collection["stac_extensions"] == [_FILE_URI]
        # The item declares the extensions of its own fields.
        assert item["stac_extensions"] == [_FILE_URI, _TABLE_URI]
        assert restamp_collection_assets(collection_dir) is False

    @pytest.mark.unit
    def test_only_limits_the_stamp_to_the_named_files(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import restamp_collection_assets

        collection_dir = _stale_collection(tmp_path)

        item_json = collection_dir / "scene" / "scene.json"
        item_bytes = item_json.read_bytes()

        restamp_collection_assets(collection_dir, only={collection_dir / "README.md"})

        # The item names no selected file, so the pass leaves it as it was. A
        # write there would also leave items.parquet behind the item.
        assert item_json.read_bytes() == item_bytes

    @pytest.mark.unit
    def test_an_item_can_name_an_asset_in_its_collection(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import restamp_collection_assets
        from portolan_core.checksums import file_fields

        collection_dir = _stale_collection(tmp_path)
        item_json = collection_dir / "scene" / "scene.json"
        item = json.loads(item_json.read_text())
        item["assets"]["data"]["href"] = "../README.md"
        item_json.write_text(json.dumps(item))

        restamp_collection_assets(collection_dir)

        assert (
            file_fields(collection_dir / "README.md").items()
            <= json.loads(item_json.read_text())["assets"]["data"].items()
        )

    @pytest.mark.unit
    @pytest.mark.parametrize("ownership", ["owned", "unowned", "read_only"])
    def test_item_file_alias_preserves_link_and_provider(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ownership: str
    ) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.checksums import file_fields

        collection = _stale_collection(tmp_path)
        item = collection / "scene/scene.json"
        target = collection / "shared/target.json"
        target.parent.mkdir()
        data = json.loads(item.read_text())
        data["assets"] = {"docs": {"href": "../README.md"}}
        target.write_text(json.dumps(data))
        item.unlink()
        item.symlink_to(target)
        document = collection / "collection.json"
        stac = json.loads(document.read_text())
        if ownership != "unowned":
            stac["links"].append({"rel": "item", "href": "shared/target.json"})
        document.write_text(json.dumps(stac))
        if ownership == "read_only":
            target.chmod(0o444)
            real_access = os.access
            monkeypatch.setattr(
                os, "access", lambda path, mode: path == target or real_access(path, mode)
            )
        before = target.read_bytes()

        readme = collection / "README.md"
        write_readme(readme, "# regenerated\n", catalog_root=tmp_path)

        assert item.is_symlink()
        assert item.resolve() == target
        if ownership == "owned":
            assert (
                file_fields(readme).items()
                <= json.loads(target.read_text())["assets"]["docs"].items()
            )
        else:
            assert target.read_bytes() == before

    @pytest.mark.unit
    @pytest.mark.parametrize("direct", [False, True])
    def test_external_absolute_item_alias_requires_direct_ownership(
        self, tmp_path: Path, *, direct: bool
    ) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.checksums import file_fields
        from portolan_core.stac_links import guide_item_hrefs

        root = tmp_path / "catalog"
        collection = _stale_collection(root)
        item = collection / "scene/scene.json"
        readme = collection / "README.md"
        data = json.loads(item.read_text())
        data["assets"] = {"docs": {"href": "docs.md"}}
        item.write_text(json.dumps(data))
        alias = tmp_path / "external/alias.json"
        alias.parent.mkdir()
        alias.symlink_to(item)
        for directory in (item.parent, alias.parent):
            (directory / "docs.md").symlink_to(readme)
        document = collection / "collection.json"
        stac = json.loads(document.read_text())
        stac["links"] = [{"rel": "item", "href": str(alias)}]
        expected = [(str(alias), alias)]
        if direct:
            stac["links"].append({"rel": "item", "href": "scene/scene.json"})
            expected.append(("scene/scene.json", item))
        document.write_text(json.dumps(stac))
        before = item.read_bytes()

        assert guide_item_hrefs(document, root) == expected
        write_readme(readme, "# regenerated\n", catalog_root=root)

        assert alias.is_symlink()
        if direct:
            assert (
                file_fields(readme).items()
                <= json.loads(item.read_text())["assets"]["docs"].items()
            )
        else:
            assert item.read_bytes() == before

    @pytest.mark.unit
    @pytest.mark.parametrize("owned", [True, False])
    def test_logical_item_directory_alias_and_item_only_readme(
        self, tmp_path: Path, *, owned: bool
    ) -> None:
        from portolan_cli.readme import generate_readmes

        collection = _stale_collection(tmp_path)
        shared = tmp_path / "shared"
        (collection / "scene").rename(shared)
        (collection / "scene").symlink_to(shared, target_is_directory=True)
        document = collection / "collection.json"
        data = json.loads(document.read_text())
        data.pop("assets")
        if owned:
            data["links"].append({"rel": "item", "href": "../shared/scene.json"})
        document.write_text(json.dumps(data))
        item = shared / "scene.json"
        data = json.loads(item.read_text())
        data["assets"] = {"docs": {"href": "../README.md"}}
        item.write_text(json.dumps(data))
        (tmp_path / "README.md").write_text("different root documentation")
        before = item.read_bytes()

        generated = generate_readmes(tmp_path, "roads", recursive=False)

        assert generated.fresh == [str(collection.relative_to(tmp_path) / "README.md")]
        assert (collection / "scene").is_symlink()
        assert item.read_bytes() == before
        assert json.loads(document.read_text())["stac_extensions"] == []
        if owned:
            assert "[../README.md](../README.md)" in (collection / "README.md").read_text()
        assert generate_readmes(tmp_path, "roads", check=True, recursive=False).stale == []

    @pytest.mark.unit
    def test_collection_keeps_file_extension_for_document_fields(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import restamp_collection_assets

        collection = _stale_collection(tmp_path)
        document = collection / "collection.json"
        data = json.loads(document.read_text())
        data["links"] = []
        data["file:size"] = 100
        data["stac_extensions"] = [_FILE_URI]
        document.write_text(json.dumps(data))
        (collection / "README.md").unlink()

        assert restamp_collection_assets(collection)

        data = json.loads(document.read_text())
        assert "file:size" not in data["assets"]["documentation"]
        assert data["stac_extensions"] == [_FILE_URI]
        before = document.stat().st_mtime_ns
        assert not restamp_collection_assets(collection)
        assert document.stat().st_mtime_ns == before

    @pytest.mark.unit
    def test_item_only_readme_declares_collection_file_extension(self, tmp_path: Path) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.checksums import file_fields

        collection = _stale_collection(tmp_path)
        document = collection / "collection.json"
        data = json.loads(document.read_text())
        data["assets"] = {}
        document.write_text(json.dumps(data))
        item = collection / "scene/scene.json"
        data = json.loads(item.read_text())
        data["assets"] = {"docs": {"href": "../README.md"}}
        item.write_text(json.dumps(data))

        readme = collection / "README.md"
        write_readme(readme, "# regenerated\n", catalog_root=tmp_path)

        data = json.loads(item.read_text())
        assert file_fields(readme).items() <= data["assets"]["docs"].items()
        assert _FILE_URI in data["stac_extensions"]
        assert json.loads(document.read_text())["stac_extensions"] == [_FILE_URI]


class TestWriteReadme:
    """``readme`` left the documentation asset stale."""

    @pytest.mark.unit
    def test_writing_the_readme_restamps_its_asset(self, tmp_path: Path) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.checksums import file_fields

        collection_dir = _stale_collection(tmp_path)
        readme = collection_dir / "README.md"

        write_readme(readme, "# regenerated\n")

        asset = json.loads((collection_dir / "collection.json").read_text())["assets"][
            "documentation"
        ]
        assert asset["file:size"] == readme.stat().st_size
        assert asset["file:checksum"] == file_fields(readme)["file:checksum"]

    @pytest.mark.unit
    def test_collection_document_under_a_catalog_root_alias_is_stamped(
        self, tmp_path: Path
    ) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.checksums import file_fields

        root = tmp_path / "catalog"
        collection = _stale_collection(root)
        alias = tmp_path / "alias"
        alias.symlink_to(root, target_is_directory=True)
        readme = alias / "roads/README.md"

        write_readme(readme, "# regenerated\n", catalog_root=root)

        asset = json.loads((collection / "collection.json").read_text())["assets"]["documentation"]
        assert file_fields(readme).items() <= asset.items()
        assert alias.is_symlink()

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "suffix",
        [
            "#overview",
            pytest.param(
                "?view=1", marks=pytest.mark.skipif(os.name == "nt", reason="Forbidden filename")
            ),
        ],
    )
    def test_literal_readme_filename_takes_precedence(self, tmp_path: Path, suffix: str) -> None:
        from portolan_cli.readme import generate_readme_for_collection, write_readme
        from portolan_core.checksums import file_fields

        collection = _stale_collection(tmp_path)
        literal = collection / f"README.md{suffix}"
        literal.write_text("separate documentation")
        document = collection / "collection.json"
        data = json.loads(document.read_text())
        asset = {"href": literal.name, **file_fields(literal)}
        data["assets"] = {"docs": asset}
        document.write_text(json.dumps(data))
        readme = collection / "README.md"
        expected = generate_readme_for_collection(collection, tmp_path)
        assert literal.name in expected

        write_readme(readme, expected, catalog_root=tmp_path)

        assert json.loads(document.read_text())["assets"]["docs"] == asset
        assert generate_readme_for_collection(collection, tmp_path) == expected

    @pytest.mark.unit
    def test_writing_the_readme_rejects_an_invalid_collection(self, tmp_path: Path) -> None:
        from portolan_cli.readme import write_readme
        from portolan_core.errors import InvalidStacObjectError

        collection_dir = _stale_collection(tmp_path)
        readme = collection_dir / "README.md"
        before = readme.read_bytes()
        (collection_dir / "collection.json").write_text("{")

        with pytest.raises(InvalidStacObjectError, match=r"collection\.json"):
            write_readme(readme, "# regenerated\n")

        assert readme.read_bytes() == before

    @pytest.mark.integration
    @pytest.mark.parametrize("recursive", [True, False])
    def test_the_readme_command_restamps_the_documentation_asset(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recursive: bool
    ) -> None:
        """The issue's repro: a catalog that carries the README as an asset."""
        import shutil
        from pathlib import Path

        from click.testing import CliRunner

        from portolan_cli.cli import cli
        from portolan_core.checksums import file_fields

        runner = CliRunner()
        assert (
            runner.invoke(cli, ["init", str(tmp_path), "--auto", "--license", "CC0-1.0"]).exit_code
            == 0
        )
        collection_dir = tmp_path / "roads"
        collection_dir.mkdir()
        fixture = Path(__file__).parents[1] / "fixtures" / "vector" / "valid" / "points.parquet"
        shutil.copy(fixture, collection_dir / "roads.parquet")
        add = ["add", "--portolan-dir", str(tmp_path), str(collection_dir / "roads.parquet")]
        assert runner.invoke(cli, add).exit_code == 0
        # An older add --force registered the README.
        collection_json = collection_dir / "collection.json"
        data = json.loads(collection_json.read_text())
        data["assets"]["documentation"] = {
            "href": "./README.md",
            "roles": ["documentation"],
            **file_fields(collection_dir / "README.md"),
        }
        collection_json.write_text(json.dumps(data))
        (collection_dir / "README.md").write_text("# hand edit\n", encoding="utf-8")
        monkeypatch.chdir(tmp_path)

        args = ["readme"] if recursive else ["readme", "roads", "--no-recursive"]
        result = runner.invoke(cli, args)

        assert result.exit_code == 0, result.output
        asset = json.loads(collection_json.read_text())["assets"]["documentation"]
        fields = file_fields(collection_dir / "README.md")
        assert {key: asset[key] for key in fields} == fields


class TestMirrorOnPluginBackend:
    """A plugin backend never receives the item mirror as a data asset."""

    @pytest.mark.unit
    def test_mirror_is_not_published_to_the_plugin(
        self, collection_with_items: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        from portolan_cli import version_ops
        from portolan_cli.stac_parquet import generate_parquet_mirrors
        from portolan_core.versions import read_versions

        catalog_root = collection_with_items.parent
        (catalog_root / ".portolan").mkdir(exist_ok=True)
        (catalog_root / ".portolan" / "config.yaml").write_text("backend: fake\n")
        _write_version_snapshot(collection_with_items, "1.0.0")
        published: list[Any] = []

        def fake_publish(collection: str, **kwargs: Any) -> Any:
            published.append((collection, kwargs["assets"]))
            return object()

        monkeypatch.setattr(version_ops, "publish_version", fake_publish)

        generate_parquet_mirrors(
            catalog_root, {"landsat"}, generate_parquet=False, versioned_collections={"landsat"}
        )

        assert published == []
        latest = read_versions(collection_with_items / "versions.json").versions[-1]
        assert latest.version == "1.0.0"
        assert sorted(latest.assets) == ["items.parquet", "scene-000.tif"]

        from portolan_cli.validation.fixers import _retire_mirror

        _retire_mirror(collection_with_items, catalog_root, None)

        assert published == []
        latest = read_versions(collection_with_items / "versions.json").versions[-1]
        assert sorted(latest.assets) == ["scene-000.tif"]
        assert not (collection_with_items / "items.parquet").exists()
