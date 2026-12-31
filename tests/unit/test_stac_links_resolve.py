"""Link href resolution in ``stac_links``: ``resolve_href`` and ``published_files``."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from urllib.parse import quote

import pytest

from portolan_core.stac_links import (
    contained_asset_path,
    href_names,
    local_file,
    owned_item_links,
    published_files,
    published_tree,
    resolve_href,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("href", ["./a.json#part", "./a.json?v=2", "sub/../a.json"])
def test_the_href_names_the_file_rashid_resolves(tmp_path: Path, href: str) -> None:
    """Rashid drops the query and the fragment and normalizes the path."""
    assert resolve_href(tmp_path, href) == tmp_path / "a.json"


@pytest.mark.parametrize("href", ["%2e%2e/item.json", "%2E%2E/item.json"])
def test_an_encoded_parent_segment_reaches_the_parent(tmp_path: Path, href: str) -> None:
    """Rashid gives None for an href that leaves base_dir, and the old rule decodes it."""
    group = tmp_path / "collection" / "group"

    assert resolve_href(group, href) == (tmp_path / "collection" / "item.json").resolve()


@pytest.mark.parametrize("href", ["../../outside.parquet", "./%2e%2e/%2e%2e/outside.parquet"])
def test_an_href_that_leaves_the_catalog_names_no_published_file(href: str) -> None:
    """Push and clone transfer files of the catalog only."""
    document = {"assets": {"data": {"href": href}}, "links": [{"rel": "item", "href": href}]}

    files, items = published_files(document, "roads/collection.json")

    assert files == {"roads/README.md", "roads/AGENTS.md"}
    assert items == set()


@pytest.mark.parametrize(
    "href",
    [
        "%2Ftmp%2Foutside.json",
        "C%3A/x.json",
        "C%3Ax.json",
        "c:/x.json",
        "a%5C..%5C..%5Cx.json",
        "..\\..\\x.json",
        "a%00.json",
    ],
)
def test_an_href_that_decodes_outside_the_tree_names_no_published_file(href: str) -> None:
    """The rule reads the decoded path, the same on every host."""
    document = {"assets": {"data": {"href": href}}, "links": [{"rel": "item", "href": href}]}

    files, items = published_files(document, "roads/collection.json")

    assert files == {"roads/README.md", "roads/AGENTS.md"}
    assert items == set()


def test_the_tree_walk_reads_no_document_outside_the_catalog(tmp_path: Path) -> None:
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({"assets": {"d": {"href": "./secret.parquet"}}}))
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()
    href = quote(outside.as_posix(), safe="")
    (catalog_root / "catalog.json").write_text(
        json.dumps({"links": [{"rel": "item", "href": href}]})
    )

    published = published_tree(catalog_root, ["catalog.json"])

    assert published == {"catalog.json", "README.md", "AGENTS.md"}


@pytest.mark.parametrize("kind", ["file-uri", "localhost", "native", "encoded", "reenter"])
def test_owned_links_resolve_contained_local_paths(tmp_path: Path, kind: str) -> None:
    root = tmp_path / "catalog"
    collection = root / "tiles/collection.json"
    collection.parent.mkdir(parents=True)
    item = root / "old item.json"
    item.write_text("{}")
    href = {
        "file-uri": item.as_uri(),
        "localhost": item.as_uri().replace("file://", "file://localhost"),
        "native": str(item),
        "encoded": "../old%20item.json",
        "reenter": "../../catalog/old%20item.json",
    }[kind]
    external = tmp_path / "outside.json"
    external.write_text("{}")
    alias = collection.parent / "alias.json"
    hrefs = [href, external.as_uri()]
    try:
        alias.symlink_to(item)
    except OSError:
        pass
    else:
        hrefs.append(alias.name)
    collection.write_text(
        json.dumps(
            {
                "type": "Collection",
                "links": [{"rel": "item", "href": value} for value in hrefs],
            }
        )
    )

    assert owned_item_links(collection, within=root) == [
        (href, item.resolve(), collection.resolve())
    ]


def test_strict_owned_links_skip_remote_file_uri(tmp_path: Path) -> None:
    collection = tmp_path / "collection.json"
    item = tmp_path / "item.json"
    item.write_text("{}", encoding="utf-8")
    hrefs = ["file://unavailable.example/share/item.json", item.as_uri()]
    collection.write_text(
        json.dumps({"type": "Collection", "links": [{"rel": "item", "href": h} for h in hrefs]}),
        encoding="utf-8",
    )
    assert owned_item_links(collection, within=tmp_path, strict=True) == [
        (hrefs[1], item.resolve(), collection.resolve())
    ]


def test_grouping_catalog_with_an_encoded_name_is_published(tmp_path: Path) -> None:
    group = tmp_path / "roads" / "group"
    group.mkdir(parents=True)
    links = [{"rel": "child", "href": "./group/catalog%2ejson"}]
    (tmp_path / "roads" / "collection.json").write_text(json.dumps({"links": links}))
    (group / "catalog.json").write_text(json.dumps({"links": []}))

    assert "roads/group/catalog.json" in published_tree(tmp_path, ["roads/collection.json"])


@pytest.mark.parametrize("document", [{"assets": {"a": None}}, {"assets": None, "links": None}])
def test_null_asset_names_no_file(document: dict[str, object]) -> None:
    files, below = published_files(document, "roads/collection.json")
    assert (files, below) == ({"roads/README.md", "roads/AGENTS.md"}, set())


@pytest.mark.parametrize(
    ("files", "href", "named"),
    [
        ({"a b.csv", "a%20b.csv"}, "a%20b.csv", "a b.csv"),
        ({"a b.csv", "a%20b.csv"}, "a%2520b.csv", "a%20b.csv"),
        ({"a%20b.csv"}, "a%20b.csv", "a b.csv"),
        ({"a#1.csv"}, "a%231.csv", "a#1.csv"),
    ],
)
def test_an_asset_href_names_its_decoded_file_only(
    tmp_path: Path, files: set[str], href: str, named: str
) -> None:
    for name in files:
        (tmp_path / name).touch()

    assert local_file(tmp_path, href) == tmp_path.resolve() / named
    assert contained_asset_path(tmp_path, tmp_path, href) == tmp_path.resolve() / named
    assert {name for name in files if href_names(tmp_path, href, tmp_path / name)} == files & {
        named
    }
