"""The shared catalog walker, and the commands that read through it."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from click.testing import CliRunner
from rashid_core import validate
from rashid_core.api import CatalogGraph, ValidationOptions

from portolan_cli.cli import cli
from portolan_cli.validation.fixers import apply_fixers
from portolan_core.stac_links import (
    catalog_collections,
    iter_links,
    iter_stac_objects,
    owned_item_hrefs,
    published_tree,
    resolve_href,
)

_EXTENT = {"spatial": {"bbox": [[0, 0, 1, 1]]}, "temporal": {"interval": [[None, None]]}}


def _stac(path: Path, kind: str, *children: str, **extra: object) -> None:
    """Write a minimal Catalog or Collection at ``path`` with child links."""
    obj: dict[str, object] = {
        "type": kind,
        "id": path.parent.name,
        "stac_version": "1.1.0",
        "description": "d",
        "links": [{"rel": "child", "href": href} for href in children],
        **extra,
    }
    if kind == "Collection":
        obj.update(license="CC-BY-4.0", extent=_EXTENT)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj), encoding="utf-8")


def _track(catalog_root: Path, collection_id: str) -> None:
    """Give a collection one collection-level asset and a versions.json that tracks it."""
    col_dir = catalog_root / collection_id
    (col_dir / "data.parquet").write_bytes(b"PAR1")
    asset = {"sha256": "0" * 64, "size_bytes": 4, "href": f"{collection_id}/data.parquet"}
    version = {
        "version": "1.0.0",
        "created": "2026-10-10T00:00:00Z",
        "breaking": False,
        "assets": {"data.parquet": asset},
        "changes": ["data.parquet"],
    }
    manifest = {"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]}
    (col_dir / "versions.json").write_text(json.dumps(manifest), encoding="utf-8")


@pytest.fixture
def mixed_catalog(tmp_path: Path) -> Path:
    """A managed catalog with a linked, an unlinked, a nested, and a hidden collection."""
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text("version: 1\n")
    _stac(
        tmp_path / "catalog.json",
        "Catalog",
        "./buildings/collection.json",
        "./climate/catalog.json",
    )
    _stac(tmp_path / "climate" / "catalog.json", "Catalog", "./heat/collection.json")
    # roads has no child link from the root. check reports PTL-LNK-002 for it.
    for collection_id in ("buildings", "roads", "climate/heat"):
        _stac(tmp_path / collection_id / "collection.json", "Collection")
        _track(tmp_path, collection_id)
    # A dot-directory holds caches and backups, never a published collection.
    _stac(tmp_path / ".portolan" / "backup" / "collection.json", "Collection")
    return tmp_path


_EXPECTED = ["buildings", "climate/heat", "roads"]


def _invoke(catalog_root: Path, *args: str) -> dict[str, object]:
    result = CliRunner().invoke(cli, [*args, "--catalog", str(catalog_root), "--json"])
    assert result.exit_code == 0, result.output
    data: dict[str, object] = json.loads(result.output)["data"]
    return data


class TestCatalogCollections:
    """``catalog_collections`` returns the collection set ``check`` sees."""

    @pytest.mark.unit
    def test_finds_linked_unlinked_and_nested(self, mixed_catalog: Path) -> None:
        """Every visible collection counts. A child link is not necessary."""
        assert catalog_collections(mixed_catalog) == _EXPECTED

    @pytest.mark.unit
    def test_matches_the_check_graph(self, mixed_catalog: Path) -> None:
        """The set equals the collections in rashid's CatalogGraph, which check walks."""
        graph = CatalogGraph.load(mixed_catalog)
        expected = sorted(str(node.path.parent) for node in graph.iter("collection"))

        assert catalog_collections(mixed_catalog) == expected

    @pytest.mark.unit
    def test_root_collection_json_is_not_a_member(self, tmp_path: Path) -> None:
        """A collection.json at the root is not a collection below the root."""
        _stac(tmp_path / "catalog.json", "Catalog")
        _stac(tmp_path / "collection.json", "Collection")

        assert catalog_collections(tmp_path) == []


class TestIterStacObjects:
    """``iter_stac_objects`` yields each visible STAC object that parses."""

    @pytest.mark.unit
    def test_skips_unparseable_and_non_object_files(self, tmp_path: Path) -> None:
        """Broken JSON and a top-level array are skipped. A valid catalog is yielded."""
        _stac(tmp_path / "catalog.json", "Catalog")
        (tmp_path / "broken").mkdir()
        (tmp_path / "broken" / "collection.json").write_text("{not json", encoding="utf-8")
        (tmp_path / "array").mkdir()
        (tmp_path / "array" / "collection.json").write_text("[]", encoding="utf-8")

        found = [
            (path.relative_to(tmp_path).as_posix(), data["type"])
            for path, data in iter_stac_objects(tmp_path)
        ]

        assert found == [("catalog.json", "Catalog")]
        assert catalog_collections(tmp_path) == ["array", "broken"]


class TestIterLinks:
    """``iter_links`` filters the links of one STAC object."""

    @pytest.mark.unit
    def test_yields_wanted_rels_with_resolved_paths(self, tmp_path: Path) -> None:
        """Only the wanted rels come back, and each path resolves against base_dir."""
        data: dict[str, object] = {
            "links": [
                {"rel": "self", "href": "./catalog.json"},
                {"rel": "child", "href": "./a/collection.json"},
                {"rel": "item", "href": "b/b.json"},
            ]
        }

        result = [(href, path) for _link, href, path in iter_links(data, tmp_path, ("child",))]

        assert result == [("./a/collection.json", tmp_path / "a" / "collection.json")]

    @pytest.mark.unit
    def test_skips_links_without_a_string_href(self, tmp_path: Path) -> None:
        """A missing, empty, or non-string href is not a link to follow."""
        data: dict[str, object] = {
            "links": [
                {"rel": "item"},
                {"rel": "item", "href": ""},
                {"rel": "item", "href": 7},
                "not-a-dict",
                {"rel": "item", "href": "./ok/ok.json"},
            ]
        }

        hrefs = [href for _link, href, _path in iter_links(data, tmp_path, ("item",))]

        assert hrefs == ["./ok/ok.json"]

    @pytest.mark.unit
    def test_yields_the_link_dict_for_in_place_edits(self, tmp_path: Path) -> None:
        """The yielded link is the dict inside ``data``."""
        link = {"rel": "child", "href": "./a/collection.json"}
        data: dict[str, object] = {"links": [link]}

        (yielded, _href, _path) = next(iter_links(data, tmp_path, ("child",)))

        assert yielded is link

    @pytest.mark.unit
    def test_links_that_are_not_a_list(self, tmp_path: Path) -> None:
        """A malformed ``links`` value yields nothing."""
        assert list(iter_links({"links": {"rel": "child"}}, tmp_path, ("child",))) == []


class TestResolveHref:
    """``resolve_href`` resolves a relative href against the linking directory."""

    @pytest.mark.unit
    def test_dot_slash(self, tmp_path: Path) -> None:
        """A ``./`` href stays below base_dir."""
        assert resolve_href(tmp_path, "./a/b.json") == tmp_path / "a" / "b.json"

    @pytest.mark.unit
    def test_parent_href_resolves(self, tmp_path: Path) -> None:
        """A ``../`` href resolves to an absolute path above base_dir."""
        assert (
            resolve_href(tmp_path / "sub", "../catalog.json")
            == (tmp_path / "catalog.json").resolve()
        )

    @pytest.mark.unit
    def test_bare_href(self, tmp_path: Path) -> None:
        """A bare href joins base_dir."""
        assert resolve_href(tmp_path, "item.json") == tmp_path / "item.json"

    @pytest.mark.unit
    def test_percent_encoded_href_names_the_decoded_file(self, tmp_path: Path) -> None:
        """rashid writes link hrefs as URI references, so ``%20`` is a space."""
        assert resolve_href(tmp_path, "./%C3%A9t%C3%A9%202024.json") == tmp_path / "été 2024.json"

    @pytest.mark.unit
    def test_encoded_percent_sign_round_trips(self, tmp_path: Path) -> None:
        """A real ``%`` in a filename is ``%25`` in the href."""
        assert resolve_href(tmp_path, "./100%25.json") == tmp_path / "100%.json"

    @pytest.mark.unit
    def test_absolute_href_is_not_decoded(self, tmp_path: Path) -> None:
        """Only a relative href names a file below the catalog."""
        # The anchor is "/" on POSIX and the drive of tmp_path on Windows.
        expected = Path(tmp_path.anchor) / "data" / "a%20b.json"
        assert resolve_href(tmp_path, "/data/a%20b.json") == expected


class TestCommandsAgree:
    """``list``, ``status``, and ``check`` report the same collections."""

    @pytest.mark.integration
    def test_list_and_status_report_the_check_collections(self, mixed_catalog: Path) -> None:
        """All three commands see buildings, climate/heat, and the unlinked roads."""
        graph = CatalogGraph.load(mixed_catalog)
        check_ids = sorted(str(node.path.parent) for node in graph.iter("collection"))

        list_data = _invoke(mixed_catalog, "list")
        status_data = _invoke(mixed_catalog, "status", "--offline")
        assert isinstance(list_data["collections"], list)
        assert isinstance(status_data["collections"], list)

        assert check_ids == _EXPECTED
        assert sorted(col["id"] for col in list_data["collections"]) == _EXPECTED
        assert sorted(col["collection"] for col in status_data["collections"]) == _EXPECTED

    @pytest.mark.integration
    @pytest.mark.parametrize(
        ("organizer_name", "readable_separate"),
        [("catalog.json", True), ("collection.json", True), ("collection.json", False)],
    )
    def test_list_descends_organizing_catalogs(
        self, mixed_catalog: Path, organizer_name: str, readable_separate: bool
    ) -> None:
        collection = mixed_catalog / "roads"
        organizer = collection / "2024" / organizer_name
        _stac(organizer, "Catalog", "./separate/collection.json")
        item = organizer.parent / "scene-2024"
        item.mkdir()
        (item / "scene-2024.parquet").write_bytes(b"PAR1")
        (item / "scene-2024.json").write_text(json.dumps({"type": "Feature"}))
        _stac(organizer.parent / "separate/collection.json", "Collection")
        if not readable_separate:
            (organizer.parent / "separate/collection.json").write_text("{")
        _track(mixed_catalog, "roads/2024/separate")
        (organizer.parent / "README.md").write_text("Generated guide")
        (organizer.parent / "legend.png").write_bytes(b"PNG")
        manifest_path = collection / "versions.json"
        manifest = json.loads(manifest_path.read_text())
        key = "2024/scene-2024/scene-2024.parquet"
        manifest["versions"][0]["assets"][key] = {
            "sha256": "0" * 64,
            "size_bytes": 4,
            "href": f"roads/{key}",
        }
        manifest["versions"][0]["assets"]["2024/legend.png"] = {
            "sha256": "0" * 64,
            "size_bytes": 3,
            "href": "roads/2024/legend.png",
        }
        manifest_path.write_text(json.dumps(manifest))

        data = _invoke(mixed_catalog, "list")
        assert isinstance(data["collections"], list)
        collections = {col["id"]: col for col in data["collections"]}
        assert "roads/2024" not in collections
        items = {item["id"]: item for item in collections["roads"]["items"]}
        assert set(items) == {"2024", "2024/scene-2024"}
        assert [(a["path"], a["status"]) for a in items["2024"]["assets"]] == [
            ("legend.png", "tracked")
        ]
        assert items["2024/scene-2024"] == {
            "id": "2024/scene-2024",
            "tracked": 1,
            "untracked": 0,
            "modified": 0,
            "deleted": 0,
            "assets": [
                {
                    "path": "scene-2024.parquet",
                    "status": "tracked",
                    "format": "GeoParquet",
                    "size": 4,
                }
            ],
        }
        assert collections["roads/2024/separate"]["assets"][0]["path"] == "data.parquet"

    @pytest.mark.integration
    def test_check_flags_the_unlinked_collection(self, mixed_catalog: Path) -> None:
        """``check`` still reports the missing child link for roads as PTL-LNK-002."""
        result = CliRunner().invoke(
            cli, ["check", str(mixed_catalog), "--metadata", "--no-data", "--json"]
        )
        findings = json.loads(result.output)["data"]["findings"]

        assert [f["message"] for f in findings if f["rule_id"] == "PTL-LNK-002"] == [
            "contained object 'roads/collection.json' has no child link"
        ]

    @pytest.mark.integration
    def test_list_shows_collection_level_files(self, mixed_catalog: Path) -> None:
        """A collection-level asset appears in ``list``, so the collection is not empty."""
        collections = _invoke(mixed_catalog, "list")["collections"]
        assert isinstance(collections, list)
        roads = next(col for col in collections if col["id"] == "roads")

        assert roads["assets"] == [
            {"path": "data.parquet", "status": "tracked", "format": "GeoParquet", "size": 4}
        ]
        assert roads["items"] == []


class TestStatusMatchesPush:
    """``status`` reports every collection ``check`` sees and every one ``push`` uploads."""

    @pytest.mark.unit
    def test_versioned_collections(self, tmp_path: Path) -> None:
        """Every visible directory below the root that holds versions.json."""
        from portolan_core.stac_links import versioned_collections

        for rel in ("orphan", "a/nested", ".portolan/backup", ""):
            (tmp_path / rel).mkdir(parents=True, exist_ok=True)
            (tmp_path / rel / "versions.json").write_text("{}")
        _stac(tmp_path / "draft" / "collection.json", "Collection")

        assert versioned_collections(tmp_path) == ["a/nested", "orphan"]

    @pytest.mark.integration
    def test_status_reports_the_check_and_push_collections(self, mixed_catalog: Path) -> None:
        """A versions.json without collection.json, and the reverse, both appear."""
        from portolan_cli.sync.push import discover_collections

        (mixed_catalog / "orphan").mkdir()
        _track(mixed_catalog, "orphan")
        _stac(mixed_catalog / "draft" / "collection.json", "Collection")

        status_data = _invoke(mixed_catalog, "status", "--offline")
        assert isinstance(status_data["collections"], list)
        status_ids = sorted(col["collection"] for col in status_data["collections"])

        assert "orphan" in discover_collections(mixed_catalog)
        assert "draft" in catalog_collections(mixed_catalog)
        assert status_ids == ["buildings", "climate/heat", "draft", "orphan", "roads"]


class TestManagedFiles:
    """``list`` and ``status`` agree that Portolan's own files are not untracked data."""

    @pytest.mark.integration
    def test_list_and_status_skip_untracked_managed_files(self, mixed_catalog: Path) -> None:
        """README.md, AGENTS.md, and metadata.yaml are not reported as untracked."""
        roads = mixed_catalog / "roads"
        for name in ("README.md", "AGENTS.md", "metadata.yaml"):
            (roads / name).write_text("x")
        (roads / "extra.csv").write_text("a,b\n")

        list_cols = _invoke(mixed_catalog, "list")["collections"]
        status_cols = _invoke(mixed_catalog, "status", "--offline")["collections"]
        assert isinstance(list_cols, list)
        assert isinstance(status_cols, list)
        list_roads = next(col for col in list_cols if col["id"] == "roads")
        status_roads = next(col for col in status_cols if col["collection"] == "roads")

        assert [(a["path"], a["status"]) for a in list_roads["assets"]] == [
            ("data.parquet", "tracked"),
            ("extra.csv", "untracked"),
        ]
        assert status_roads["untracked_files"] == ["extra.csv"]

    @pytest.mark.integration
    def test_list_shows_a_tracked_managed_file(self, mixed_catalog: Path) -> None:
        """A managed file that versions.json tracks still appears as tracked."""
        roads = mixed_catalog / "roads"
        (roads / "README.md").write_text("x")
        manifest = json.loads((roads / "versions.json").read_text())
        manifest["versions"][0]["assets"]["README.md"] = {
            "sha256": "0" * 64,
            "size_bytes": 1,
            "href": "roads/README.md",
        }
        (roads / "versions.json").write_text(json.dumps(manifest))

        list_cols = _invoke(mixed_catalog, "list")["collections"]
        assert isinstance(list_cols, list)
        list_roads = next(col for col in list_cols if col["id"] == "roads")

        assert [(a["path"], a["status"]) for a in list_roads["assets"]] == [
            ("README.md", "tracked"),
            ("data.parquet", "tracked"),
        ]


# A name with a space and a non-ASCII character, and its URI spelling.
_NAME = "été 2024"
_ENCODED = "%C3%A9t%C3%A9%202024"
_COG = "image/tiff; application=geotiff; profile=cloud-optimized"


def _encoded_item_catalog(root: Path, *, item_link: bool) -> Path:
    """A catalog whose one item and its COG sit in ``roads/été 2024/``."""
    _stac(root / "catalog.json", "Catalog", "./roads/collection.json")
    links = [{"rel": "item", "href": f"./{_ENCODED}/{_ENCODED}.json"}] if item_link else []
    _stac(root / "roads" / "collection.json", "Collection", links=links)
    item_dir = root / "roads" / _NAME
    item_dir.mkdir()
    (item_dir / f"{_NAME}.tif").write_bytes(b"II*\x00")
    item = {
        "type": "Feature",
        "stac_version": "1.1.0",
        "id": "ete-2024",
        "collection": "roads",
        "geometry": {"type": "Point", "coordinates": [0.5, 0.5]},
        "bbox": [0.5, 0.5, 0.5, 0.5],
        "properties": {"datetime": "2024-01-01T00:00:00Z"},
        "assets": {"data": {"href": f"./{_ENCODED}.tif", "type": _COG, "roles": ["data"]}},
        "links": [],
    }
    (item_dir / f"{_NAME}.json").write_text(json.dumps(item), encoding="utf-8")
    return root / "roads"


class TestEncodedItemHrefs:
    """The walkers read the percent-encoded hrefs that the links fixer writes."""

    @pytest.mark.unit
    def test_owned_item_hrefs_finds_the_file(self, tmp_path: Path) -> None:
        roads = _encoded_item_catalog(tmp_path, item_link=True)

        assert owned_item_hrefs(roads / "collection.json") == [
            (f"./{_ENCODED}/{_ENCODED}.json", roads / _NAME / f"{_NAME}.json")
        ]

    @pytest.mark.unit
    def test_owned_item_hrefs_accepts_a_catalog_root_alias(self, tmp_path: Path) -> None:
        root = tmp_path / "c"
        roads = _encoded_item_catalog(root, item_link=True)
        alias = tmp_path / "alias"
        try:
            alias.symlink_to(root, target_is_directory=True)
        except OSError:
            pytest.skip("Symlinks are unavailable")
        assert owned_item_hrefs(alias / "roads" / "collection.json", within=alias) == [
            (f"./{_ENCODED}/{_ENCODED}.json", roads.resolve() / _NAME / f"{_NAME}.json")
        ]

    @pytest.mark.integration
    def test_the_mirror_loads_the_item(self, tmp_path: Path) -> None:
        from portolan_cli.stac_parquet import generate_items_parquet

        roads = _encoded_item_catalog(tmp_path, item_link=True)

        assert generate_items_parquet(roads) == roads / "items.parquet"

    @pytest.mark.unit
    def test_published_tree_includes_the_item_and_its_assets(self, tmp_path: Path) -> None:
        _encoded_item_catalog(tmp_path, item_link=True)

        published = published_tree(tmp_path, ["roads/collection.json"])

        item_dir = f"roads/{_NAME}"
        assert published == {
            "roads/collection.json",
            "roads/README.md",
            "roads/AGENTS.md",
            f"{item_dir}/{_NAME}.json",
            f"{item_dir}/{_NAME}.tif",
            f"{item_dir}/{_NAME}.tif.aux.xml",
            f"{item_dir}/README.md",
            f"{item_dir}/AGENTS.md",
        }

    @pytest.mark.integration
    def test_the_walkers_read_what_check_fix_writes(self, tmp_path: Path) -> None:
        """``apply_fixers`` writes the encoded item link, and the walkers follow it."""
        roads = _encoded_item_catalog(tmp_path, item_link=False)
        options = ValidationOptions(structural=False, extensions=False, data=False)

        apply_fixers(tmp_path, validate(tmp_path, options=options).findings, dry_run=False)

        item_json = roads / _NAME / f"{_NAME}.json"
        assert owned_item_hrefs(roads / "collection.json") == [
            (f"./{_ENCODED}/{_ENCODED}.json", item_json)
        ]
        assert f"roads/{_NAME}/{_NAME}.json" in published_tree(tmp_path, ["roads/collection.json"])
