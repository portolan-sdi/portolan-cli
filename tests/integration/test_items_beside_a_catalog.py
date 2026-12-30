"""``check --fix`` keeps the item links that a collection and a person gave."""

from __future__ import annotations

import json
import shutil
from typing import TYPE_CHECKING, Any

import geopandas
import numpy as np
import pytest
import rasterio
from rasterio.transform import Affine
from shapely.geometry import box

from portolan_cli.stac import create_collection
from portolan_core.json_io import write_json_atomic
from portolan_core.stac_links import owned_item_hrefs

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration


def _json(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _hrefs(path: Path, rel: str) -> list[str]:
    return sorted(link["href"] for link in _json(path)["links"] if link["rel"] == rel)


def _legacy_collection(root: Path, directory: Path) -> None:
    """Seed a Collection that already exists in the historical nested layout."""
    collection = create_collection(
        collection_id=directory.relative_to(root).as_posix(),
        description=directory.name,
        license="CC-BY-4.0",
    )
    write_json_atomic(directory / "collection.json", collection.to_dict())


@pytest.fixture
def group(tmp_path: Path, run_cli: RunCli) -> Path:
    """Two scenes and a preexisting nested vector collection from an older catalog."""
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    folder = root / "g"
    for name in ("a", "b"):
        (folder / name).mkdir(parents=True)
        with rasterio.open(
            folder / name / f"{name}.tif", "w", driver="GTiff", width=16, height=16, count=1,
            dtype="uint8", crs="EPSG:32618", transform=Affine(30, 0, 500_000, 0, -30, 4_400_000),
        ) as dst:  # fmt: skip
            dst.write(np.ones((1, 16, 16), dtype="uint8"))
    (folder / "v").mkdir()
    frame = geopandas.GeoDataFrame(geometry=[box(-72, 41, -71, 42)], crs="EPSG:4326")
    frame.to_parquet(folder / "v" / "v.parquet")
    _legacy_collection(root, folder)
    _legacy_collection(root, folder / "v")
    run_cli("add", str(folder), "--portolan-dir", str(root))
    assert (folder / "catalog.json").exists()
    assert _hrefs(folder / "collection.json", "item") == ["./a/a.json", "./b/b.json"]
    return folder


def _assert_items_are_linked(group: Path) -> None:
    assert _hrefs(group / "collection.json", "item") == ["./a/a.json", "./b/b.json"]
    assert _hrefs(group / "catalog.json", "item") == []
    for name in ("a", "b"):
        for rel in ("collection", "parent"):
            assert _hrefs(group / name / f"{name}.json", rel) == ["../collection.json"]


def test_check_fix_keeps_the_item_links(group: Path, run_cli: RunCli) -> None:
    run_cli("check", str(group.parent), "--fix", expect=None)

    _assert_items_are_linked(group)


def _all_hrefs(path: Path, rel: str) -> list[str]:
    return [link["href"] for link in _json(path)["links"] if link["rel"] == rel]


def test_check_fix_keeps_the_order_and_an_external_item(group: Path, run_cli: RunCli) -> None:
    """The dropped parent link gives the repair of the links work to do."""
    path = group / "collection.json"
    collection = _json(path)
    external = {"rel": "item", "href": "https://example.com/c.json", "title": "Far away"}
    items = [link for link in collection["links"] if link["rel"] == "item"]
    others = [link for link in collection["links"] if link["rel"] not in {"item", "parent"}]
    collection["links"] = [*others, items[1], external, items[0]]
    path.write_text(json.dumps(collection), encoding="utf-8")

    result = run_cli("check", str(group.parent), "--fix", "--no-data", "--json", expect=None)

    assert not any(
        f["rule_id"] == "PTL-LNK-003" for f in json.loads(result.stdout)["data"]["findings"]
    )
    assert _all_hrefs(path, "parent") == ["../catalog.json"]
    assert _all_hrefs(path, "item") == ["./b/b.json", external["href"], "./a/a.json"]
    assert external | {"type": "application/geo+json"} in _json(path)["links"]


@pytest.mark.parametrize("identity", ["self", "config", "flag", "path"])
def test_an_absolute_link_to_an_own_item_gives_one_link(
    group: Path, run_cli: RunCli, identity: str
) -> None:
    root = group.parent
    url = "https://host.example/cat/catalog.json"
    args = []
    if identity == "self":
        catalog = _json(root / "catalog.json")
        catalog["links"].append({"rel": "self", "href": url})
        (root / "catalog.json").write_text(json.dumps(catalog))
    elif identity == "config":
        config = root / ".portolan" / "config.yaml"
        config.write_text(config.read_text() + f"\npublish:\n  public_url: {url}\n")
    elif identity == "flag":
        args = ["--url", url]
    base = str(root).replace("/", "\\") if identity == "path" else "https://host.example/cat"
    separator = "\\" if identity == "path" else "/"
    path = group / "collection.json"
    collection = _json(path)
    for link in collection["links"]:
        if link["href"] == "./b/b.json":
            link.update(href=separator.join((base, "g", "b", "b.json")), title="Scene B")
    collection["links"] = [link for link in collection["links"] if link["rel"] != "parent"]
    collection["links"].append(
        {
            "rel": "item",
            "href": separator.join((base, "g", "gone", "gone.json")),
            "type": "application/geo+json",
        }
    )
    collection["links"].reverse()
    path.write_text(json.dumps(collection), encoding="utf-8")

    run_cli("check", str(group.parent), "--fix", "--no-data", *args, expect=None)

    assert _all_hrefs(path, "item") == ["./b/b.json", "./a/a.json"]
    assert "Scene B" in [link.get("title") for link in _json(path)["links"]]


def test_a_link_to_another_host_stays_when_the_base_is_known(group: Path, run_cli: RunCli) -> None:
    """The path of the external link ends in the path of an own item that has no link."""
    root = _json(group.parent / "catalog.json")
    root["links"].append({"rel": "self", "href": "https://mine.example/cat/catalog.json"})
    (group.parent / "catalog.json").write_text(json.dumps(root), encoding="utf-8")
    path = group / "collection.json"
    collection = _json(path)
    collection["links"] = [link for link in collection["links"] if link["href"] != "./b/b.json"]
    external = "https://other.example/g/b/b.json"
    collection["links"].append({"rel": "item", "href": external, "title": "Theirs"})
    path.write_text(json.dumps(collection), encoding="utf-8")

    run_cli("check", str(group.parent), "--fix", expect=None)

    assert _all_hrefs(path, "item") == ["./a/a.json", external, "./b/b.json"]


@pytest.mark.parametrize("rel", ["license", "item"])
def test_a_malformed_href_does_not_stop_the_repair(group: Path, run_cli: RunCli, rel: str) -> None:
    path = group / "collection.json"
    collection = _json(path)
    collection["links"] = [link for link in collection["links"] if link["href"] != "./b/b.json"]
    collection["links"].append({"rel": rel, "href": "https://[bad/x.json"})
    path.write_text(json.dumps(collection), encoding="utf-8")

    run_cli("check", str(group.parent), "--fix", expect=None)

    assert "./b/b.json" in _all_hrefs(path, "item")
    assert "https://[bad/x.json" in _all_hrefs(path, rel)
    # The invariant check at teardown cannot parse the malformed href.
    fixed = _json(path)
    fixed["links"] = [link for link in fixed["links"] if "[bad" not in link["href"]]
    path.write_text(json.dumps(fixed), encoding="utf-8")


@pytest.mark.parametrize("has_collection_below", [False, True])
def test_an_item_of_an_organizing_catalog_keeps_its_collection(
    group: Path, run_cli: RunCli, has_collection_below: bool
) -> None:
    """A person put item b under a catalog that organizes the items of the collection."""
    if has_collection_below:
        (group / "b" / "w").mkdir()
        shutil.copy(group / "v" / "v.parquet", group / "b" / "w" / "w.parquet")
        _legacy_collection(group.parent, group / "b" / "w")
        run_cli("add", str(group / "b" / "w"), "--portolan-dir", str(group.parent))
    catalog = _json(group / "catalog.json") | {"id": "b-group", "links": []}
    (group / "b" / "catalog.json").write_text(json.dumps(catalog), encoding="utf-8")

    run_cli("check", str(group.parent), "--fix", expect=None)

    item = group / "b" / "b.json"
    assert _all_hrefs(item, "collection") == ["../collection.json"]
    owned = {item.name for _href, item in owned_item_hrefs(group / "collection.json")}
    assert owned == {"a.json", "b.json"}
    if has_collection_below:
        assert _all_hrefs(item, "parent") == ["../collection.json"]
        assert _all_hrefs(group / "b" / "catalog.json", "item") == []
    else:
        assert _all_hrefs(item, "parent") == ["./catalog.json"]
        assert _all_hrefs(group / "b" / "catalog.json", "item") == ["./b.json"]
        assert _all_hrefs(group / "b" / "catalog.json", "parent") == ["../collection.json"]
        assert _all_hrefs(group / "collection.json", "child") == ["./b/catalog.json"]


def test_check_fix_restores_the_item_links(group: Path, run_cli: RunCli) -> None:
    """An older ``check --fix`` moved each item link to the catalog."""
    catalog, collection = _json(group / "catalog.json"), _json(group / "collection.json")
    catalog["links"] += [link for link in collection["links"] if link["rel"] == "item"]
    collection["links"] = [link for link in collection["links"] if link["rel"] != "item"]
    documents = {group / "catalog.json": catalog, group / "collection.json": collection}
    for name in ("a", "b"):
        path = group / name / f"{name}.json"
        item = documents[path] = _json(path)
        item["links"] = [link for link in item["links"] if link["rel"] != "collection"]
        for link in item["links"]:
            if link["rel"] == "parent":
                link["href"] = "../catalog.json"
    for path, document in documents.items():
        path.write_text(json.dumps(document), encoding="utf-8")

    run_cli("check", str(group.parent), "--fix", expect=None)

    _assert_items_are_linked(group)


def test_check_fix_keeps_a_relative_query_and_authored_link_title(
    group: Path, run_cli: RunCli
) -> None:
    path = group / "collection.json"
    collection = _json(path)
    authored = next(link for link in collection["links"] if link["href"] == "./b/b.json")
    authored.update(href="./b/b.json?rev=old#part", title="Publisher label")
    collection["links"] = [link for link in collection["links"] if link["rel"] != "parent"]
    path.write_text(json.dumps(collection))
    root = group.parent / "catalog.json"
    catalog = _json(root)
    catalog.pop("title", None)
    root.write_text(json.dumps(catalog))

    run_cli("check", str(group.parent), "--fix", "--metadata", "--no-data", expect=None)

    assert authored in _json(path)["links"]
