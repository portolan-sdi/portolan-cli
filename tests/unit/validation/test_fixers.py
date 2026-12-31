"""The fixer registry: the mechanical half of `portolan check --fix`."""

from __future__ import annotations

import json
import os
from pathlib import Path, PureWindowsPath
from typing import Any

import pytest
from rashid_core import validate
from rashid_core.api import Severity, ValidationOptions
from rashid_core.model import Finding

from portolan_cli.metadata.fix import FixAction, FixResult
from portolan_cli.validation import fixers as fixers_module
from portolan_cli.validation.fixers import FIXERS, apply_fixers, auto_fixer_keys
from portolan_cli.validation.remediation import RULE_REMEDIATION, Bucket

pytestmark = pytest.mark.unit


def _finding(rule_id: str, path: str = "collection.json") -> Finding:
    return Finding(
        rule_id=rule_id,
        severity=Severity.ERROR,
        message=f"{rule_id} fired",
        path=path,
    )


def _write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def _read_json(path: Path) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return loaded


def _snapshot(root: Path) -> dict[str, bytes]:
    """Every file under ``root``, by relative path, for dry-run comparison."""
    return {
        str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()
    }


def _guard_catalog_reads(root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    read_text = Path.read_text

    def guarded_read(path: Path, *args: Any, **kwargs: Any) -> str:
        assert path.resolve().is_relative_to(root.resolve()), f"off-tree read: {path}"
        return read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", guarded_read)


def _tiny_catalog(root: Path, *, collection: str = "roads") -> Path:
    """A two-level tree: root catalog + one collection, minimal but parseable."""
    _write_json(
        root / "catalog.json",
        {"type": "Catalog", "id": "cat", "stac_version": "1.1.0", "description": "c", "links": []},
    )
    _write_json(
        root / collection / "collection.json",
        {
            "type": "Collection",
            "id": collection,
            "stac_version": "1.1.0",
            "description": "d",
            "license": "CC-BY-4.0",
            "extent": {
                "spatial": {"bbox": [[0.0, 0.0, 1.0, 1.0]]},
                "temporal": {"interval": [[None, None]]},
            },
            "links": [],
        },
    )
    return root / collection


def _organizing_catalog(root: Path, *, collection: str = "roads") -> Path:
    """A collection whose items sit under an organizing catalog (core.md:168-170)."""
    collection_dir = _tiny_catalog(root, collection=collection)
    _write_json(
        collection_dir / "US" / "catalog.json",
        {
            "type": "Catalog",
            "id": f"{collection}-US",
            "stac_version": "1.1.0",
            "description": "US",
            "links": [],
        },
    )
    item_json = collection_dir / "US" / "US_AB.json"
    _write_json(
        item_json,
        {
            "type": "Feature",
            "id": "US_AB",
            "stac_version": "1.1.0",
            "geometry": None,
            "bbox": [0.0, 0.0, 1.0, 1.0],
            "properties": {"datetime": "2024-01-01T00:00:00Z"},
            "assets": {},
            "collection": collection,
            "links": [
                {"rel": "root", "href": "../../catalog.json", "type": "application/json"},
                {"rel": "parent", "href": "./catalog.json", "type": "application/json"},
                {"rel": "collection", "href": "../collection.json", "type": "application/json"},
            ],
        },
    )
    return item_json


class TestRegistryCompleteness:
    """The registry and the remediation table must name the same fixers."""

    def test_every_auto_rule_has_a_fixer(self) -> None:
        missing = {
            rule_id: remediation.fixer
            for rule_id, remediation in RULE_REMEDIATION.items()
            if remediation.bucket is Bucket.AUTO and remediation.fixer not in FIXERS
        }
        assert missing == {}

    def test_every_auto_rule_names_a_fixer(self) -> None:
        unnamed = [
            rule_id
            for rule_id, remediation in RULE_REMEDIATION.items()
            if remediation.bucket is Bucket.AUTO and not remediation.fixer
        ]
        assert unnamed == []

    def test_every_fixer_is_reachable_from_a_rule(self) -> None:
        referenced = {
            remediation.fixer
            for remediation in RULE_REMEDIATION.values()
            if remediation.bucket is Bucket.AUTO
        }
        assert set(FIXERS) - referenced == set()

    def test_non_auto_rules_name_no_fixer(self) -> None:
        stray = [
            rule_id
            for rule_id, remediation in RULE_REMEDIATION.items()
            if remediation.bucket is not Bucket.AUTO and remediation.fixer is not None
        ]
        assert stray == []


class TestAutoFixerKeys:
    def test_collects_distinct_keys_in_registry_order(self) -> None:
        keys = auto_fixer_keys(
            [_finding("PTL-TTL-003"), _finding("PTL-CNF-001"), _finding("PTL-TTL-001")]
        )
        assert keys == ["schema_uri", "titles"]

    def test_ignores_instruct_and_external_findings(self) -> None:
        assert auto_fixer_keys([_finding("PTL-LIC-001"), _finding("PTL-LIV-001")]) == []

    def test_unknown_rule_id_is_not_auto(self) -> None:
        assert auto_fixer_keys([_finding("PTL-ZZZ-999")]) == []

    def test_an_info_finding_selects_no_fixer(self) -> None:
        info = Finding(
            rule_id="PTL-DAT-006",
            severity=Severity.INFO,
            message="too few rows to judge",
            path="roads/roads.parquet",
        )
        assert auto_fixer_keys([info]) == []
        assert auto_fixer_keys([info, _finding("PTL-DAT-006")]) == ["convert"]


class TestApplyFixers:
    """Orchestration: each distinct key runs once, results merge into a FixReport."""

    def test_each_key_runs_once(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[str] = []

        def make(name: str) -> Any:
            def fixer(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
                calls.append(name)
                return [
                    FixResult(
                        file_path=root / name,
                        action=FixAction.UPDATED,
                        success=True,
                        message=name,
                    )
                ]

            return fixer

        monkeypatch.setattr(
            fixers_module, "FIXERS", {"schema_uri": make("schema_uri"), "titles": make("titles")}
        )

        run = apply_fixers(
            tmp_path,
            [_finding("PTL-TTL-001"), _finding("PTL-TTL-003"), _finding("PTL-CNF-001")],
            dry_run=False,
        )

        assert calls == ["schema_uri", "titles"]
        assert [r.message for r in run.report.results] == ["schema_uri", "titles"]

    def test_skip_excludes_a_key(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[str] = []

        def fixer(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
            calls.append("convert")
            return []

        monkeypatch.setattr(fixers_module, "FIXERS", {"convert": fixer})

        apply_fixers(tmp_path, [_finding("PTL-DAT-003")], dry_run=False, skip={"convert"})

        assert calls == []

    def test_dry_run_reaches_the_fixer(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: list[bool] = []

        def fixer(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
            seen.append(dry_run)
            return []

        monkeypatch.setattr(fixers_module, "FIXERS", {"titles": fixer})
        apply_fixers(tmp_path, [_finding("PTL-TTL-001")], dry_run=True)

        assert seen == [True]

    def test_a_raising_fixer_becomes_a_failed_result(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def boom(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
            raise OSError("disk went away")

        monkeypatch.setattr(fixers_module, "FIXERS", {"titles": boom})
        run = apply_fixers(tmp_path, [_finding("PTL-TTL-001")], dry_run=False)

        assert run.report.failure_count == 1
        assert "disk went away" in run.report.results[0].message

    def test_no_auto_findings_produces_an_empty_report(self, tmp_path: Path) -> None:
        run = apply_fixers(tmp_path, [_finding("PTL-LIC-001")], dry_run=False)
        assert run.report.results == []

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "self", "href": "./collection.json"}]
        data["assets"] = {"data": {"href": "./roads.parquet"}}
        _write_json(collection / "collection.json", data)

        before = _snapshot(tmp_path)
        apply_fixers(
            tmp_path,
            [
                _finding("PTL-LNK-003"),
                _finding("PTL-TTL-001"),
                _finding("PTL-CNF-001"),
                _finding("PTL-FIL-001"),
                _finding("PTL-AST-001"),
            ],
            dry_run=True,
        )

        assert _snapshot(tmp_path) == before


class TestFixerRun:
    """The run tells the caller which fixers were asked for, which acted, and why not."""

    @staticmethod
    def _acting(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
        return [FixResult(root / "acted", FixAction.UPDATED, True, "acted")]

    @staticmethod
    def _skipping(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
        return [
            FixResult(root / "a.json", FixAction.SKIPPED, True, "nothing to derive it from"),
            FixResult(root / "b.json", FixAction.SKIPPED, True, "nothing to derive it from"),
        ]

    def _patch(self, monkeypatch: pytest.MonkeyPatch, registry: dict[str, Any]) -> None:
        monkeypatch.setattr(fixers_module, "FIXERS", registry)

    def test_applied_lists_only_fixers_that_changed_something(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, {"schema_uri": self._acting, "titles": self._skipping})

        run = apply_fixers(
            tmp_path, [_finding("PTL-CNF-001"), _finding("PTL-TTL-001")], dry_run=False
        )

        assert run.selected == ["schema_uri", "titles"]
        assert run.applied == ["schema_uri"]

    def test_skip_reasons_dedupe_a_fully_skipped_fixer(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, {"titles": self._skipping})

        run = apply_fixers(tmp_path, [_finding("PTL-TTL-001")], dry_run=False)

        assert run.skip_reasons == {"titles": ["nothing to derive it from"]}

    def test_a_fixer_that_acted_has_no_skip_reason(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, {"schema_uri": self._acting})

        run = apply_fixers(tmp_path, [_finding("PTL-CNF-001")], dry_run=False)

        assert run.skip_reasons == {}

    def test_skip_parameter_removes_the_key_from_selected(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, {"schema_uri": self._acting, "titles": self._acting})

        run = apply_fixers(
            tmp_path,
            [_finding("PTL-CNF-001"), _finding("PTL-TTL-001")],
            dry_run=False,
            skip={"titles"},
        )

        assert run.selected == ["schema_uri"]

    def test_a_raising_fixer_is_selected_but_not_applied(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def boom(root: Path, dry_run: bool, _state: object = None) -> list[FixResult]:
            raise OSError("disk went away")

        self._patch(monkeypatch, {"titles": boom})

        run = apply_fixers(tmp_path, [_finding("PTL-TTL-001")], dry_run=False)

        assert run.selected == ["titles"]
        assert run.applied == []
        assert run.report.failure_count == 1


class TestComposedFixers:
    """`required_files` already runs `agents` and `readme`; it must not run them twice."""

    def test_composite_absorbs_its_members(self) -> None:
        keys = auto_fixer_keys(
            [_finding("PTL-FIL-001"), _finding("PTL-FIL-002"), _finding("PTL-FIL-003")]
        )
        assert keys == ["required_files"]

    def test_members_still_run_without_the_composite(self) -> None:
        assert auto_fixer_keys([_finding("PTL-FIL-003")]) == ["readme"]

    def test_registry_still_exposes_every_member(self) -> None:
        assert {"required_files", "agents", "readme"} <= set(FIXERS)


class TestLinksFixer:
    """PTL-LNK-001..006: the structural link block is derivable from the tree."""

    def test_self_link_is_removed(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "self", "href": "./collection.json", "type": "application/json"}]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        rels = [link["rel"] for link in _read_json(collection / "collection.json")["links"]]
        assert "self" not in rels

    def test_root_and_parent_links_are_added(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)

        FIXERS["links"](tmp_path, False)

        links = _read_json(collection / "collection.json")["links"]
        by_rel = {link["rel"]: link for link in links}
        assert by_rel["root"]["href"] == "../catalog.json"
        assert by_rel["root"]["type"] == "application/json"
        assert by_rel["parent"]["href"] == "../catalog.json"

    def test_child_link_is_backfilled_on_the_parent(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)

        FIXERS["links"](tmp_path, False)

        links = _read_json(tmp_path / "catalog.json")["links"]
        child = [link for link in links if link["rel"] == "child"]
        assert child == [
            {
                "rel": "child",
                "href": "./roads/collection.json",
                "type": "application/json",
                "title": "roads",
            }
        ]

    def test_item_link_uses_the_geojson_media_type(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _write_json(
            collection / "scene-a" / "scene-a.json",
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "scene-a",
                "geometry": None,
                "bbox": [0.0, 0.0, 1.0, 1.0],
                "properties": {"datetime": "2024-01-01T00:00:00Z"},
                "assets": {},
                "links": [],
            },
        )

        FIXERS["links"](tmp_path, False)

        links = _read_json(collection / "collection.json")["links"]
        item = next(link for link in links if link["rel"] == "item")
        assert item["href"] == "./scene-a/scene-a.json"
        assert item["type"] == "application/geo+json"

    def test_item_gets_root_parent_and_collection_links(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        item_json = collection / "scene-a" / "scene-a.json"
        _write_json(
            item_json,
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "scene-a",
                "geometry": None,
                "bbox": [0.0, 0.0, 1.0, 1.0],
                "properties": {"datetime": "2024-01-01T00:00:00Z"},
                "assets": {},
                "links": [
                    {"rel": rel, "href": "https://old.example/object.json"}
                    for rel in ("root", "parent", "collection")
                ],
            },
        )

        FIXERS["links"](tmp_path, False)

        links = _read_json(item_json)["links"]
        assert len(links) == 3
        by_rel = {link["rel"]: link for link in links}
        assert by_rel["root"]["href"] == "../../catalog.json"
        assert by_rel["parent"]["href"] == "../collection.json"
        assert by_rel["collection"]["href"] == "../collection.json"

    def test_item_under_an_organizing_catalog_keeps_its_collection_link(
        self, tmp_path: Path
    ) -> None:
        item_json = _organizing_catalog(tmp_path)

        FIXERS["links"](tmp_path, False)

        by_rel = {link["rel"]: link for link in _read_json(item_json)["links"]}
        assert by_rel["parent"]["href"] == "./catalog.json"
        assert by_rel["collection"]["href"] == "../collection.json"
        assert by_rel["collection"]["type"] == "application/json"

    def test_organizing_catalog_gets_no_collection_link(self, tmp_path: Path) -> None:
        """Only items carry a collection link; the catalog between keeps parent."""
        _organizing_catalog(tmp_path)

        FIXERS["links"](tmp_path, False)

        links = _read_json(tmp_path / "roads" / "US" / "catalog.json")["links"]
        by_rel = {link["rel"]: link for link in links}
        assert "collection" not in by_rel
        assert by_rel["parent"]["href"] == "../collection.json"

    def test_rebuild_survives_a_non_tuple_structural_rels(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from rashid_core.api import STRUCTURAL_RELS

        monkeypatch.setattr(fixers_module, "STRUCTURAL_RELS", frozenset(STRUCTURAL_RELS))
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [
            {"rel": "self", "href": "./collection.json", "type": "application/json"},
            {"rel": "license", "href": "https://example.org/license", "type": "text/html"},
        ]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        rels = [link["rel"] for link in _read_json(collection / "collection.json")["links"]]
        assert "self" not in rels
        assert "license" in rels

    @pytest.mark.parametrize("backslashes", [False, True])
    def test_absolute_href_is_relativized(self, tmp_path: Path, backslashes: bool) -> None:
        collection = _tiny_catalog(tmp_path)
        href = str(tmp_path / "catalog.json")
        if backslashes:
            href = href.replace("/", "\\")
        data = _read_json(collection / "collection.json")
        data["links"] = [
            {
                "rel": "root",
                "href": href,
                "type": "application/json",
                "title": "Authored root",
            }
        ]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        root_link = next(
            link
            for link in _read_json(collection / "collection.json")["links"]
            if link["rel"] == "root"
        )
        assert root_link["href"] == "../catalog.json"
        assert root_link["title"] == "Authored root"

    def test_wrong_media_type_is_corrected(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "root", "href": "../catalog.json", "type": "text/html"}]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        root_link = next(
            link
            for link in _read_json(collection / "collection.json")["links"]
            if link["rel"] == "root"
        )
        assert root_link["type"] == "application/json"

    def test_title_survives_an_equivalent_href_spelling(self, tmp_path: Path) -> None:
        """`roads/collection.json` and `./roads/collection.json` are the same link."""
        _tiny_catalog(tmp_path)
        data = _read_json(tmp_path / "catalog.json")
        data["links"] = [
            {
                "rel": "child",
                "href": "roads/collection.json",
                "type": "application/json",
                "title": "Hand-written title",
            }
        ]
        _write_json(tmp_path / "catalog.json", data)

        FIXERS["links"](tmp_path, False)

        child = next(
            link
            for link in _read_json(tmp_path / "catalog.json")["links"]
            if link["rel"] == "child"
        )
        assert child["title"] == "Hand-written title"
        assert child["href"] == "./roads/collection.json"

    def test_a_root_link_keeps_auth_refs(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "root", "href": "../catalog.json", "auth:refs": ["oidc"]}]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        links = _read_json(collection / "collection.json")["links"]
        assert links[0] == {
            "rel": "root",
            "href": "../catalog.json",
            "auth:refs": ["oidc"],
            "type": "application/json",
        }

    def test_a_parent_link_to_a_stale_target_gives_no_fields(self, tmp_path: Path) -> None:
        """A structural link matches by rel and target, so a stale parent carries nothing."""
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "parent", "href": "../old/catalog.json", "title": "Old"}]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        links = _read_json(collection / "collection.json")["links"]
        assert links[1] == {"rel": "parent", "href": "../catalog.json", "type": "application/json"}

    @pytest.mark.parametrize(
        ("href", "carried"),
        [
            ("https://example.org/demo/catalog.json", True),
            ("https://example.org/demo/old/catalog.json", False),
            ("https://other.example/demo/catalog.json", False),
            ("../../catalog.json", False),
            ("", False),
        ],
    )
    def test_an_absolute_ancestor_link_under_the_published_base_keeps_its_fields(
        self, tmp_path: Path, href: str, *, carried: bool
    ) -> None:
        """The root self link names the published base, so an absolute link under it matches."""
        collection = _tiny_catalog(tmp_path)
        catalog = _read_json(tmp_path / "catalog.json")
        catalog["links"] = [{"rel": "self", "href": "https://example.org/demo/catalog.json"}]
        _write_json(tmp_path / "catalog.json", catalog)
        data = _read_json(collection / "collection.json")
        extra = {"title": "Published home", "auth:refs": ["oidc"]}
        data["links"] = [{"rel": rel, "href": href, **extra} for rel in ("root", "parent")]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        links = _read_json(collection / "collection.json")["links"]
        made = {"href": "../catalog.json", "type": "application/json"}
        expected = [
            {"rel": rel, **(extra if carried else {}), **made} for rel in ("root", "parent")
        ]
        assert links == expected

    @pytest.mark.parametrize("translated", [False, True])
    def test_links_try_the_configured_base_after_a_dead_self_base(
        self, tmp_path: Path, *, translated: bool
    ) -> None:
        _tiny_catalog(tmp_path)
        if translated:
            _add_translation(tmp_path)
        root = tmp_path / "catalog.json"
        data = _read_json(root)
        data["links"].append({"rel": "self", "href": "https://host/catalog.json"})
        _write_json(root, data)
        folder = "ro/" if translated else ""
        source = tmp_path / folder / "catalog.json"
        data = _read_json(source)
        before = {"rel": "via", "href": "https://example.org/source"}
        after = {"rel": "license", "href": "https://example.org/license"}
        child = {
            "rel": "child",
            "href": f"https://host/cat/{folder}roads/collection.json",
            "title": "Authored title",
            "auth:refs": ["oidc"],
        }
        data["links"].extend([before, child, after])
        _write_json(source, data)
        config = tmp_path / ".portolan" / "config.yaml"
        config.parent.mkdir()
        config.write_text("publish:\n  public_url: https://host/cat/catalog.json\n")

        FIXERS["links"](tmp_path, False)

        links = _read_json(source)["links"]
        assert links[-3:] == [
            before,
            {**child, "href": "./roads/collection.json", "type": "application/json"},
            after,
        ]

    @pytest.mark.skipif(os.name != "nt", reason="Windows filesystem path comparison")
    def test_native_absolute_child_uses_case_insensitive_path(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        source = tmp_path / "catalog.json"
        data = _read_json(source)
        href = str(collection.with_name("ROADS") / "COLLECTION.JSON")
        child = {
            "rel": "child",
            "href": href[0].swapcase() + href[1:],
            "title": "Authored",
            "auth:refs": ["oidc"],
        }
        data["links"] = [child]
        _write_json(source, data)

        FIXERS["links"](tmp_path, False)

        links = _read_json(source)["links"]
        assert [link for link in links if link["rel"] == "child"] == [
            {**child, "href": "./roads/collection.json", "type": "application/json"}
        ]

    def test_windows_absolute_link_preserves_authored_fields_and_order(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _tiny_catalog(tmp_path)
        graph = fixers_module._graph(tmp_path)
        root = graph.root
        assert root is not None
        monkeypatch.setattr(graph, "root_path", PureWindowsPath("C:/Catalog"))
        monkeypatch.setattr(fixers_module, "Path", PureWindowsPath)
        child = {
            "rel": "child",
            "href": r"c:\CATALOG\ROADS\COLLECTION.JSON",
            "title": "Authored",
            "auth:refs": ["oidc"],
        }
        before = {"rel": "via", "href": "https://example.org/source"}
        after = {"rel": "license", "href": "https://example.org/license"}
        root.data["links"] = [before, child, after]

        assert fixers_module._rebuild_links(root, graph) == [
            {"rel": "root", "href": "./catalog.json", "type": "application/json"},
            before,
            {**child, "href": "./roads/collection.json", "type": "application/json"},
            after,
        ]

    def test_non_structural_links_survive(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["links"] = [
            {"rel": "license", "href": "https://example.org/license", "type": "text/html"}
        ]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        rels = [link["rel"] for link in _read_json(collection / "collection.json")["links"]]
        assert "license" in rels

    def test_link_title_is_preserved(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        data = _read_json(tmp_path / "catalog.json")
        data["links"] = [
            {
                "rel": "child",
                "href": "./roads/collection.json",
                "type": "application/json",
                "title": "Hand-written title",
            }
        ]
        _write_json(tmp_path / "catalog.json", data)

        FIXERS["links"](tmp_path, False)

        child = next(
            link
            for link in _read_json(tmp_path / "catalog.json")["links"]
            if link["rel"] == "child"
        )
        assert child["title"] == "Hand-written title"

    def test_a_new_item_link_takes_the_item_title(self, tmp_path: Path) -> None:
        """An item keeps its title under properties, as ``add`` reads it."""
        collection = _tiny_catalog(tmp_path)
        _write_json(
            collection / "a" / "a.json",
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "a",
                "geometry": None,
                "properties": {"title": "Scene A", "datetime": "2024-01-01T00:00:00Z"},
                "links": [],
                "assets": {},
            },
        )

        FIXERS["links"](tmp_path, False)

        item = next(
            link
            for link in _read_json(collection / "collection.json")["links"]
            if link["rel"] == "item"
        )
        assert item["title"] == "Scene A"

    def test_dry_run_writes_nothing_but_reports(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        before = _snapshot(tmp_path)

        results = FIXERS["links"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert [r.file_path.name for r in results] == ["catalog.json", "collection.json"]


def _add_translation(root: Path, tag: str = "ro") -> None:
    """Make ``root/<tag>`` an alternate-language tree of the catalog at ``root``."""
    _tiny_catalog(root / tag)
    for path, href in (
        (root / "catalog.json", f"./{tag}/catalog.json"),
        (root / tag / "catalog.json", "../catalog.json"),
    ):
        data = _read_json(path)
        data["links"] = [{"rel": "alternate", "href": href, "type": "application/json"}]
        _write_json(path, data)


def _link_and_file_findings_after_fix(root: Path) -> list[str]:
    """Run ``check --fix``'s fixers, then list the PTL-LNK and PTL-FIL findings left."""
    for collection_json in root.rglob("collection.json"):
        (collection_json.parent / "README.md").write_text(
            "# Roads\n\nLicense: CC-BY-4.0. Source: a test.\n", encoding="utf-8"
        )
    options = ValidationOptions(structural=False, extensions=False, data=False)
    apply_fixers(root, validate(root, options=options).findings, dry_run=False)
    return sorted(
        f"{finding.rule_id} {finding.path}"
        for finding in validate(root, options=options).findings
        if finding.rule_id.startswith(("PTL-LNK", "PTL-FIL"))
    )


class TestLinksFixerAgreesWithRashid:
    """The links fixer writes the links rashid expects, so a re-check finds none."""

    def test_translated_catalog_has_no_link_findings(self, tmp_path: Path) -> None:
        """Each language tree links to its own root, and no child crosses languages."""
        _tiny_catalog(tmp_path)
        _add_translation(tmp_path)

        assert _link_and_file_findings_after_fix(tmp_path) == []

    @pytest.mark.parametrize(
        ("has_own_base", "host", "prefix", "is_external"),
        [
            (True, "other", "", True),
            (False, "other", "", True),
            (False, "mine", "", False),
            (False, "mine", "elsewhere/", False),
        ],
    )
    def test_a_translation_reads_the_base_of_its_own_root(
        self, tmp_path: Path, has_own_base: bool, host: str, prefix: str, is_external: bool
    ) -> None:
        """A translation without a self link takes the base of the main root."""
        _tiny_catalog(tmp_path)
        _add_translation(tmp_path)
        base = "https://mine.example/cat/"
        root = tmp_path / ("ro/catalog.json" if has_own_base else "catalog.json")
        data = _read_json(root)
        href = f"{base}{root.relative_to(tmp_path).as_posix()}"
        data["links"].append({"rel": "self", "href": href, "type": "application/json"})
        _write_json(root, data)
        child = f"https://{host}.example/cat/{prefix}ro/roads/collection.json"
        translated = _read_json(tmp_path / "ro" / "catalog.json")
        translated["links"].append({"rel": "child", "href": child, "title": "Roads"})
        _write_json(tmp_path / "ro" / "catalog.json", translated)

        FIXERS["links"](tmp_path, False)

        links = _read_json(tmp_path / "ro" / "catalog.json")["links"]
        own = "./roads/collection.json"
        assert [link["href"] for link in links if link["rel"] == "child"] == (
            [child, own] if is_external else [own]
        )

    def test_relative_link_keeps_suffix_on_the_encoded_path(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path, collection="summer roads")
        catalog = _read_json(tmp_path / "catalog.json")
        catalog["links"] = [
            {"rel": "child", "href": "./summer roads/collection.json?rev=1#part", "title": "Summer"}
        ]
        _write_json(tmp_path / "catalog.json", catalog)

        FIXERS["links"](tmp_path, False)

        [child] = [
            link
            for link in _read_json(tmp_path / "catalog.json")["links"]
            if link["rel"] == "child"
        ]
        assert child == {
            "rel": "child",
            "href": "./summer%20roads/collection.json?rev=1#part",
            "type": "application/json",
            "title": "Summer",
        }

    def test_non_ascii_name_with_a_space_has_no_link_findings(self, tmp_path: Path) -> None:
        """A directory named ``été 2024`` gets the href ``./%C3%A9t%C3%A9%202024/...``."""
        _tiny_catalog(tmp_path, collection="été 2024")

        assert _link_and_file_findings_after_fix(tmp_path) == []
        child = next(
            link
            for link in _read_json(tmp_path / "catalog.json")["links"]
            if link["rel"] == "child"
        )
        assert child["href"] == "./%C3%A9t%C3%A9%202024/collection.json"

    def test_unparseable_child_gets_no_child_link(self, tmp_path: Path) -> None:
        """A ``catalog.json`` that is not JSON is not a child to link."""
        _tiny_catalog(tmp_path)
        (tmp_path / "misc").mkdir()
        (tmp_path / "misc" / "catalog.json").write_text("invalid JSON", encoding="utf-8")

        assert _link_and_file_findings_after_fix(tmp_path) == []


class TestBboxFixer:
    """PTL-BBX-001: a collection extent is the union of what it contains."""

    def _collection_with_items(self, tmp_path: Path, extent_bbox: list[float]) -> Path:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [extent_bbox]
        _write_json(collection / "collection.json", data)
        for name, bbox in (("a", [0.0, 0.0, 2.0, 2.0]), ("b", [1.0, -1.0, 3.0, 1.0])):
            _write_json(
                collection / name / f"{name}.json",
                {
                    "type": "Feature",
                    "stac_version": "1.1.0",
                    "id": name,
                    "geometry": None,
                    "bbox": bbox,
                    "properties": {"datetime": "2024-01-01T00:00:00Z"},
                    "assets": {},
                    "links": [],
                },
            )
        return collection

    def test_extent_is_recomputed_from_item_bboxes(self, tmp_path: Path) -> None:
        collection = self._collection_with_items(tmp_path, [200.0, -95.0, 300.0, 95.0])

        FIXERS["bbox"](tmp_path, False)

        extent = _read_json(collection / "collection.json")["extent"]["spatial"]["bbox"]
        assert extent == [[0.0, -1.0, 3.0, 2.0]]

    def test_extent_covers_items_under_an_organizing_catalog(self, tmp_path: Path) -> None:
        _organizing_catalog(tmp_path)
        collection_json = tmp_path / "roads" / "collection.json"
        data = _read_json(collection_json)
        data["extent"]["spatial"]["bbox"] = [[0.0, 0.0, 200.0, 100.0]]
        _write_json(collection_json, data)

        results = FIXERS["bbox"](tmp_path, False)

        assert _read_json(collection_json)["extent"]["spatial"]["bbox"] == [[0.0, 0.0, 1.0, 1.0]]
        assert [r.action for r in results] == [FixAction.UPDATED]

    def test_an_antimeridian_extent_is_rebuilt_as_add_writes_it(self, tmp_path: Path) -> None:
        collection = self._collection_with_items(tmp_path, [200.0, -95.0, 300.0, 95.0])
        item = _read_json(collection / "b" / "b.json")
        item["bbox"] = [177.0, -20.0, -175.0, -15.0]
        _write_json(collection / "b" / "b.json", item)

        FIXERS["bbox"](tmp_path, False)

        extent = _read_json(collection / "collection.json")["extent"]["spatial"]["bbox"]
        assert extent == [
            [-180.0, -20.0, 180.0, 2.0],
            [-180.0, -20.0, -175.0, -15.0],
            [0.0, -20.0, 180.0, 2.0],
        ]

    def test_valid_extent_is_left_alone(self, tmp_path: Path) -> None:
        self._collection_with_items(tmp_path, [0.0, -1.0, 3.0, 2.0])
        before = _snapshot(tmp_path)

        results = FIXERS["bbox"](tmp_path, False)

        assert _snapshot(tmp_path) == before
        assert results == []

    def test_no_derivable_source_is_skipped_not_invented(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [[float("1e309"), 0.0, 1.0, 1.0]]
        _write_json(collection / "collection.json", data)

        results = FIXERS["bbox"](tmp_path, False)

        assert [r.action for r in results] == [FixAction.SKIPPED]
        assert "nothing readable to derive it from" in results[0].message

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        self._collection_with_items(tmp_path, [200.0, -95.0, 300.0, 95.0])
        before = _snapshot(tmp_path)

        results = FIXERS["bbox"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert len(results) == 1


class TestAssetsFixer:
    """PTL-AST-001: media type and roles are derivable from the file extension."""

    def _collection_with_asset(self, tmp_path: Path, asset: dict[str, Any]) -> Path:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {"data": asset}
        _write_json(collection / "collection.json", data)
        return collection

    def test_missing_type_is_derived_from_the_extension(self, tmp_path: Path) -> None:
        collection = self._collection_with_asset(
            tmp_path, {"href": "./roads.parquet", "roles": ["data"]}
        )

        FIXERS["assets"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["type"] == "application/vnd.apache.parquet"

    def test_missing_roles_are_derived_from_the_extension(self, tmp_path: Path) -> None:
        collection = self._collection_with_asset(
            tmp_path, {"href": "./thumbnail.png", "type": "image/png"}
        )

        FIXERS["assets"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["roles"] == ["thumbnail"]

    def test_existing_type_is_not_overwritten(self, tmp_path: Path) -> None:
        collection = self._collection_with_asset(
            tmp_path,
            {"href": "./roads.parquet", "type": "application/x-custom", "roles": ["data"]},
        )

        results = FIXERS["assets"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["type"] == "application/x-custom"
        assert results == []

    def test_unknown_extension_is_skipped_not_guessed(self, tmp_path: Path) -> None:
        collection = self._collection_with_asset(tmp_path, {"href": "./notes.qqq"})

        results = FIXERS["assets"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert "type" not in asset
        assert "roles" not in asset
        assert [r.action for r in results] == [FixAction.SKIPPED]
        assert "not in the extension registry" in results[0].message

    def test_a_known_asset_is_still_typed_beside_an_unknown_one(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {
            "data": {"href": "./roads.parquet"},
            "notes": {"href": "./notes.qqq"},
        }
        _write_json(collection / "collection.json", data)

        results = FIXERS["assets"](tmp_path, False)

        assets = _read_json(collection / "collection.json")["assets"]
        assert assets["data"]["type"] == "application/vnd.apache.parquet"
        assert {r.action for r in results} == {FixAction.UPDATED, FixAction.SKIPPED}

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        self._collection_with_asset(tmp_path, {"href": "./roads.parquet"})
        before = _snapshot(tmp_path)

        results = FIXERS["assets"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert len(results) == 1


class TestChecksumFixer:
    """PTL-AST-003/004 and PTL-DAT-001/002: size and checksum come from the bytes."""

    def _collection_with_file(self, tmp_path: Path, asset: dict[str, Any]) -> Path:
        collection = _tiny_catalog(tmp_path)
        (collection / "roads.parquet").write_bytes(b"hello portolan")
        data = _read_json(collection / "collection.json")
        data["assets"] = {"data": {"href": "./roads.parquet", **asset}}
        _write_json(collection / "collection.json", data)
        return collection

    def test_size_and_checksum_are_computed(self, tmp_path: Path) -> None:
        import hashlib

        collection = self._collection_with_file(tmp_path, {})

        FIXERS["checksum"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["file:size"] == len(b"hello portolan")
        assert asset["file:checksum"] == "1220" + hashlib.sha256(b"hello portolan").hexdigest()

    def test_bare_digest_is_reencoded_as_multihash(self, tmp_path: Path) -> None:
        import hashlib

        digest = hashlib.sha256(b"hello portolan").hexdigest()
        collection = self._collection_with_file(
            tmp_path, {"file:checksum": digest, "file:size": len(b"hello portolan")}
        )

        FIXERS["checksum"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["file:checksum"] == f"1220{digest}"

    def test_stale_checksum_is_recomputed(self, tmp_path: Path) -> None:
        collection = self._collection_with_file(
            tmp_path, {"file:checksum": "1220" + "0" * 64, "file:size": 3}
        )

        FIXERS["checksum"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["data"]
        assert asset["file:size"] == len(b"hello portolan")
        assert asset["file:checksum"] != "1220" + "0" * 64

    def test_correct_asset_is_left_alone(self, tmp_path: Path) -> None:
        import hashlib

        self._collection_with_file(
            tmp_path,
            {
                "file:size": len(b"hello portolan"),
                "file:checksum": "1220" + hashlib.sha256(b"hello portolan").hexdigest(),
            },
        )
        before = _snapshot(tmp_path)

        results = FIXERS["checksum"](tmp_path, False)

        assert _snapshot(tmp_path) == before
        assert results == []

    def test_remote_href_is_skipped(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {"data": {"href": "https://example.org/roads.parquet"}}
        _write_json(collection / "collection.json", data)

        results = FIXERS["checksum"](tmp_path, False)

        assert results == []
        assert "file:size" not in _read_json(collection / "collection.json")["assets"]["data"]

    @pytest.mark.parametrize("href", ["./collection.json", "./%63ollection.json"])
    @pytest.mark.parametrize("fields", [{}, {"file:size": 1, "file:checksum": "1220" + "0" * 64}])
    def test_self_referencing_asset_has_no_file_fields(
        self, tmp_path: Path, href: str, fields: dict[str, Any]
    ) -> None:
        collection = self._collection_with_file(tmp_path, {})
        (collection / "%63ollection.json").write_text("separate literal file")
        path = collection / "collection.json"
        data = _read_json(path)
        data["assets"]["self"] = {"href": href, **fields}
        _write_json(path, data)

        before = _snapshot(tmp_path)
        FIXERS["checksum"](tmp_path, True)
        assert _snapshot(tmp_path) == before

        FIXERS["checksum"](tmp_path, False)

        assets = _read_json(path)["assets"]
        assert assets["self"] == {"href": href}
        assert assets["data"]["file:size"] == len(b"hello portolan")
        assert FIXERS["checksum"](tmp_path, False) == []

    @pytest.mark.parametrize("href_kind", ["native", "file-uri", "published", "self-link"])
    def test_absolute_self_reference_is_repaired(self, tmp_path: Path, href_kind: str) -> None:
        collection = self._collection_with_file(tmp_path, {})
        path = collection / "collection.json"
        data = _read_json(path)
        hrefs = {
            "native": str(path),
            "file-uri": path.as_uri(),
            "published": "https://example.test/roads/collection.json",
            "self-link": "https://example.test:443/roads/collection.json",
        }
        if href_kind == "published":
            root_doc = _read_json(tmp_path / "catalog.json")
            root_doc["links"] = [{"rel": "self", "href": "https://example.test/catalog.json"}]
            _write_json(tmp_path / "catalog.json", root_doc)
        if href_kind == "self-link":
            data["links"] = [{"rel": "self", "href": "https://example.test/roads/collection.json"}]
        href = hrefs[href_kind]
        data["assets"]["self"] = {"href": href, "file:size": 1, "file:checksum": "1220" + "0" * 64}
        _write_json(path, data)

        FIXERS["checksum"](tmp_path, False)

        assert _read_json(path)["assets"]["self"] == {"href": "./collection.json"}

    def _collection_with_self_link(
        self, tmp_path: Path, fields: dict[str, Any], *, key: str = "self", suffix: str = ""
    ) -> Path:
        collection = self._collection_with_file(tmp_path, {})
        path = collection / "collection.json"
        data = _read_json(path)
        url = "https://example.test/roads/collection.json"
        data["links"] = [{"rel": "self", "href": url}]
        data["assets"][key] = {"href": url + suffix, **fields}
        _write_json(path, data)
        return path

    def test_remote_asset_with_a_different_query_keeps_its_fields(self, tmp_path: Path) -> None:
        path = self._collection_with_self_link(
            tmp_path,
            {"file:size": 1, "file:checksum": "1220" + "0" * 64},
            key="remote",
            suffix="?rev=1",
        )
        remote = _read_json(path)["assets"]["remote"]

        FIXERS["checksum"](tmp_path, False)

        assert _read_json(path)["assets"]["remote"] == remote

    def _assert_relative_self_reference(self, tmp_path: Path, path: Path) -> None:
        assert _read_json(path)["assets"]["self"] == {"href": "./collection.json"}
        after = validate(tmp_path, options=ValidationOptions(data=False)).findings
        assert not any(
            finding.rule_id == "PTL-AST-003"
            and (finding.json_pointer or "").startswith("/assets/self/")
            for finding in after
        )

    def test_links_repair_keeps_a_conformant_absolute_self_reference(self, tmp_path: Path) -> None:
        path = self._collection_with_self_link(tmp_path, {})

        FIXERS["links"](tmp_path, False)

        self._assert_relative_self_reference(tmp_path, path)

    @pytest.mark.parametrize("prefix", ["", "//example.test"])
    def test_self_reference_url_preserves_request_suffix(self, tmp_path: Path, prefix: str) -> None:
        path = self._collection_with_self_link(tmp_path, {"file:size": 1})
        data = _read_json(path)
        data["links"][0]["href"] += "?rev=1"
        data["assets"]["self"]["href"] = f"{prefix}/roads/collection.json?rev=1#section"
        _write_json(path, data)

        FIXERS["links"](tmp_path, False)
        FIXERS["checksum"](tmp_path, False)

        assert _read_json(path)["assets"]["self"] == {"href": "./collection.json?rev=1#section"}

    def test_link_repair_preserves_a_symlinked_collection_link(self, tmp_path: Path) -> None:
        directory = _tiny_catalog(tmp_path)
        path = directory / "collection.json"
        target = directory / "metadata.json"
        path.rename(target)
        path.symlink_to(target)
        root = tmp_path / "catalog.json"
        data = _read_json(root)
        data["links"] = [
            {"rel": "child", "href": "./roads/collection.json", "type": "application/json"}
        ]
        _write_json(root, data)

        FIXERS["links"](tmp_path, False)

        assert path.is_symlink()
        assert any(link["href"] == "./roads/collection.json" for link in _read_json(root)["links"])

    def test_link_repair_refreshes_asset_fields_of_rewritten_item(self, tmp_path: Path) -> None:
        from portolan_core.checksums import file_fields

        item = _organizing_catalog(tmp_path)
        FIXERS["links"](tmp_path, False)
        data = _read_json(item)
        url = "https://example.test/roads/US/US_AB.json"
        data["links"].append({"rel": "self", "href": url})
        data["assets"]["self"] = {"href": url}
        _write_json(item, data)
        collection = tmp_path / "roads" / "collection.json"
        data = _read_json(collection)
        old_fields = file_fields(item)
        data["assets"] = {"item-json": {"href": "./US/US_AB.json", **old_fields}}
        _write_json(collection, data)

        before = _snapshot(tmp_path)
        FIXERS["links"](tmp_path, True)
        assert _snapshot(tmp_path) == before
        FIXERS["links"](tmp_path, False)

        fields = file_fields(item)
        assert fields != old_fields
        assert _read_json(collection)["assets"]["item-json"] == {
            "href": "./US/US_AB.json",
            **fields,
        }

    @pytest.mark.parametrize("override", [False, True])
    def test_registry_repairs_absolute_self_reference_from_precheck(
        self, tmp_path: Path, override: bool
    ) -> None:
        from portolan_cli.validation.config import load_rules_config

        path = self._collection_with_self_link(tmp_path, {"file:size": 1})
        if override:
            config = tmp_path / ".portolan" / "config.yaml"
            config.parent.mkdir()
            config.write_text("check:\n  severity:\n    PTL-AST-003: warning\n")
        findings = validate(
            tmp_path,
            options=ValidationOptions(data=False, config=load_rules_config(tmp_path)),
        ).findings
        selected = [finding for finding in findings if finding.rule_id == "PTL-AST-003"]
        assert any(finding.json_pointer == "/assets/self/file:size" for finding in selected)

        result = apply_fixers(tmp_path, [*selected, _finding("PTL-LNK-001")], dry_run=False)

        assert "checksum" in result.applied
        self._assert_relative_self_reference(tmp_path, path)

    def test_symlink_to_containing_document_is_not_hashed(self, tmp_path: Path) -> None:
        collection = self._collection_with_file(tmp_path, {})
        path = collection / "collection.json"
        (collection / "alias.json").symlink_to(path)
        data = _read_json(path)
        data["assets"]["alias"] = {"href": "./alias.json", "file:size": 1}
        _write_json(path, data)

        results = FIXERS["checksum"](tmp_path, False)

        assert _read_json(path)["assets"]["alias"] == {"href": "./alias.json"}
        assert any(result.reason and "alias.json" in result.reason for result in results)
        before = _snapshot(tmp_path)
        FIXERS["checksum"](tmp_path, False)
        assert _snapshot(tmp_path) == before

    def test_item_alias_is_not_replaced_with_a_document(self, tmp_path: Path) -> None:
        path = _organizing_catalog(tmp_path)
        alias = path.with_name("alias.json")
        alias.symlink_to(path)
        data = _read_json(path)
        data["assets"]["alias"] = {"href": "./alias.json", "file:size": 1}
        _write_json(path, data)

        FIXERS["checksum"](tmp_path, False)

        assert alias.is_symlink()
        assert _read_json(path)["assets"]["alias"] == {"href": "./alias.json"}
        before = _snapshot(tmp_path)
        FIXERS["checksum"](tmp_path, False)
        assert alias.is_symlink()
        assert _snapshot(tmp_path) == before

    def test_restricted_checksum_repair_ignores_unowned_symlinks(self, tmp_path: Path) -> None:
        path = _organizing_catalog(tmp_path)
        data = _read_json(path)
        data["assets"]["self"] = {"href": path.as_uri(), "file:size": 1}
        _write_json(path, data)
        (tmp_path / "dangling.json").symlink_to(tmp_path / "absent.json")

        fixers_module._fix_checksums(tmp_path, False, owned_items=frozenset({path}))

        assert _read_json(path)["assets"]["self"] == {"href": f"./{path.name}"}
        assert (tmp_path / "dangling.json").is_symlink()

    def test_disabled_file_field_rule_does_not_prevent_bare_digest_repair(
        self, tmp_path: Path
    ) -> None:
        from portolan_cli.validation.config import load_rules_config

        collection = self._collection_with_file(tmp_path, {})
        path = collection / "collection.json"
        data = _read_json(path)
        data["assets"]["self"] = {"href": path.as_uri(), "file:checksum": "0" * 64}
        _write_json(path, data)
        config = tmp_path / ".portolan" / "config.yaml"
        config.parent.mkdir()
        config.write_text("check:\n  disabled:\n    - PTL-AST-003\n")
        options = ValidationOptions(data=False, config=load_rules_config(tmp_path))
        findings = validate(tmp_path, options=options).findings
        bare = [finding for finding in findings if finding.rule_id == "PTL-AST-004"]
        assert len(bare) == 1

        result = apply_fixers(tmp_path, bare, dry_run=False)

        assert result.applied == ["checksum"]
        assert _read_json(path)["assets"]["self"] == {"href": "./collection.json"}
        assert not any(
            finding.rule_id == "PTL-AST-004"
            for finding in validate(tmp_path, options=options).findings
        )

    @pytest.mark.parametrize("size", [True, 1.0])
    def test_file_size_must_be_an_integer(self, tmp_path: Path, size: Any) -> None:
        collection = self._collection_with_file(tmp_path, {"file:size": size})
        (collection / "roads.parquet").write_bytes(b"a")
        FIXERS["checksum"](tmp_path, False)
        repaired = _read_json(collection / "collection.json")["assets"]["data"]["file:size"]
        assert repaired == 1
        assert type(repaired) is int

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        self._collection_with_file(tmp_path, {})
        before = _snapshot(tmp_path)

        results = FIXERS["checksum"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert len(results) == 1


class TestStylesFixer:
    """PTL-VIZ-005: a style asset in a PMTiles collection is a MapLibre style."""

    def test_style_media_type_is_corrected(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {
            "tiles": {"href": "./roads.pmtiles", "type": "application/vnd.pmtiles"},
            "styles/default": {
                "href": "./styles/default.json",
                "type": "application/json",
                "roles": ["style"],
            },
        }
        _write_json(collection / "collection.json", data)

        FIXERS["styles"](tmp_path, False)

        assets = _read_json(collection / "collection.json")["assets"]
        assert assets["styles/default"]["type"] == "application/vnd.mapbox.style+json"

    def test_collection_without_pmtiles_is_untouched(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {
            "styles/default": {
                "href": "./styles/default.json",
                "type": "application/json",
                "roles": ["style"],
            }
        }
        _write_json(collection / "collection.json", data)
        before = _snapshot(tmp_path)

        assert FIXERS["styles"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before


class TestItemMirrorFixer:
    """PTL-MIR-002: a published mirror carries the collection-mirror role."""

    def test_mirror_role_and_type_are_set(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        (collection / "items.parquet").write_bytes(b"parquet")
        data = _read_json(collection / "collection.json")
        data["assets"] = {"geoparquet-items": {"href": "./items.parquet", "roles": ["stac-items"]}}
        _write_json(collection / "collection.json", data)

        FIXERS["item_mirror"](tmp_path, False)

        asset = _read_json(collection / "collection.json")["assets"]["geoparquet-items"]
        assert "collection-mirror" in asset["roles"]
        assert asset["type"] == "application/vnd.apache.parquet"

    def test_conformant_mirror_is_left_alone(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        (collection / "items.parquet").write_bytes(b"parquet")
        data = _read_json(collection / "collection.json")
        data["assets"] = {
            "geoparquet-items": {
                "href": "./items.parquet",
                "roles": ["stac-items", "collection-mirror"],
                "type": "application/vnd.apache.parquet",
            }
        }
        _write_json(collection / "collection.json", data)
        before = _snapshot(tmp_path)

        assert FIXERS["item_mirror"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before


class TestPartitionFixer:
    """PTL-PRT-001: the partition block is readable off the Hive layout on disk."""

    def test_fields_are_backfilled_from_the_layout(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        (collection / "year=2024").mkdir()
        (collection / "year=2024" / "part.parquet").write_bytes(b"x")
        data = _read_json(collection / "collection.json")
        data["partition:scheme"] = "hive"
        _write_json(collection / "collection.json", data)

        FIXERS["partition"](tmp_path, False)

        fixed = _read_json(collection / "collection.json")
        assert [key["name"] for key in fixed["partition:keys"]] == ["year"]
        assert "partition:glob" not in fixed
        assert any(
            uri.startswith("https://schemas.portolan-sdi.org/incubating/partition/")
            for uri in fixed["stac_extensions"]
        )

    @staticmethod
    def _with_glob_asset(root: Path, href: str) -> Path:
        """A Hive collection with one item link and one glob asset."""
        collection = _tiny_catalog(root)
        (collection / "year=2024").mkdir()
        (collection / "year=2024" / "part.parquet").write_bytes(b"x")
        data = _read_json(collection / "collection.json")
        item: dict[str, Any] = {"type": "Feature", "id": "year=2024", "links": []}
        item["assets"] = {"data": {"href": "./part.parquet", "roles": ["data"]}}
        _write_json(collection / "year=2024" / "year=2024.json", item)
        data["links"] = [{"rel": "item", "href": "./year=2024/year=2024.json"}]
        data["assets"] = {"all": {"href": href, "roles": ["data"]}}
        _write_json(collection / "collection.json", data)
        return collection

    def test_a_missing_remote_is_reported(self, tmp_path: Path) -> None:
        self._with_glob_asset(tmp_path, "./year=*/*.parquet")

        messages = [result.message for result in FIXERS["partition"](tmp_path, False)]

        assert any("PORTOLAN_REMOTE" in message for message in messages), messages

    def test_the_remote_gives_the_bucket_glob(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("PORTOLAN_REMOTE", "s3://bucket/cat")
        collection = self._with_glob_asset(tmp_path, "./year=*/*.parquet")

        FIXERS["partition"](tmp_path, False)

        fixed = _read_json(collection / "collection.json")
        assert fixed["partition:glob"] == "s3://bucket/cat/roads/year=*/*.parquet"
        before = _snapshot(tmp_path)
        assert FIXERS["partition"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    def test_a_glob_asset_that_repeats_the_partitions_goes(self, tmp_path: Path) -> None:
        collection = self._with_glob_asset(tmp_path, "./year=*/*.parquet")

        messages = [result.message for result in FIXERS["partition"](tmp_path, False)]

        assert any("asset 'all'" in message for message in messages), messages
        fixed = _read_json(collection / "collection.json")
        assert fixed["assets"] == {}
        assert (collection / "year=2024" / "part.parquet").read_bytes() == b"x"

    def test_a_mirror_glob_stays_and_is_reported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("PORTOLAN_REMOTE", "s3://bucket/cat")
        collection = self._with_glob_asset(tmp_path, "./extra/*.csv")
        data = _read_json(collection / "collection.json")
        data["partition:glob"] = "s3://mirror/roads/year=*/*.parquet"
        _write_json(collection / "collection.json", data)
        FIXERS["partition"](tmp_path, False)
        before = _snapshot(tmp_path)

        (result,) = FIXERS["partition"](tmp_path, False)

        assert "s3://mirror/roads" in result.message
        assert _snapshot(tmp_path) == before

    def test_a_glob_that_nobody_can_list_gets_one_remedy(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("PORTOLAN_REMOTE", "s3://bucket/cat")
        collection = self._with_glob_asset(tmp_path, "./extra/*.csv")
        data = _read_json(collection / "collection.json")
        data["partition:glob"] = "https://cdn.example.org/roads/year=*/*.parquet"
        _write_json(collection / "collection.json", data)

        messages = [result.message for result in FIXERS["partition"](tmp_path, False)]

        assert all("PORTOLAN_REMOTE" not in message for message in messages), messages
        assert any("delete the field" in message for message in messages), messages

    def test_a_glob_asset_for_other_files_stays(self, tmp_path: Path) -> None:
        collection = self._with_glob_asset(tmp_path, "./extra/*.csv")

        FIXERS["partition"](tmp_path, False)

        assert "all" in _read_json(collection / "collection.json")["assets"]

    def test_unpartitioned_collection_is_untouched(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        before = _snapshot(tmp_path)

        assert FIXERS["partition"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before


class TestSchemaUriFixer:
    def test_schema_uri_is_stamped(self, tmp_path: Path) -> None:
        from portolan_core.constants import PORTOLAN_SCHEMA_URI

        _tiny_catalog(tmp_path)

        results = FIXERS["schema_uri"](tmp_path, False)

        extensions = _read_json(tmp_path / "catalog.json")["stac_extensions"]
        assert PORTOLAN_SCHEMA_URI in extensions
        assert len(results) == 2

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        before = _snapshot(tmp_path)

        results = FIXERS["schema_uri"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert len(results) == 2


class TestRequiredFilesFixer:
    def _set_example_asset(self, collection: Path, href: str, media_type: str) -> None:
        path = collection / "collection.json"
        data = _read_json(path)
        data["assets"] = {"data": {"href": href, "type": media_type, "roles": ["data"]}}
        _write_json(path, data)

    def test_readme_and_agents_md_are_scaffolded(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)

        FIXERS["required_files"](tmp_path, False)

        for directory in (tmp_path, collection):
            assert (directory / "README.md").exists()
            assert (directory / "AGENTS.md").exists()

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        before = _snapshot(tmp_path)

        results = FIXERS["required_files"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert results != []

    @pytest.mark.parametrize("recursive", [False, True])
    @pytest.mark.parametrize("malformed", [b"{", b"[]", b"\xff", None, "dangling", "unreadable"])
    def test_readme_rejects_bad_collection_before_writing(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        malformed: bytes | str | None,
        *,
        recursive: bool,
    ) -> None:
        from click.testing import CliRunner

        from portolan_cli.cli import cli

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")
        FIXERS["required_files"](root, False)
        for directory in (root, collection):
            (directory / "README.md").write_bytes(b"# Existing guide\r\n")
        document = collection / "collection.json"
        if malformed == "unreadable":
            read_text = Path.read_text

            def unreadable(path: Path, *args: Any, **kwargs: Any) -> str:
                if path == document:
                    raise PermissionError("collection unreadable")
                return read_text(path, *args, **kwargs)

            monkeypatch.setattr(Path, "read_text", unreadable)
        elif isinstance(malformed, bytes):
            document.write_bytes(malformed)
        else:
            document.unlink()
            if malformed is None:
                document.mkdir()
            else:
                document.symlink_to(collection / "missing.json")
        before = {path: path.read_bytes() for path in root.rglob("*.md")}
        monkeypatch.chdir(root)
        args = ["readme"] if recursive else ["readme", "roads", "--no-recursive"]

        result = CliRunner().invoke(cli, [*args, "--json"])

        assert {path: path.read_bytes() for path in before} == before
        assert result.exit_code == 1, result.output
        envelope = json.loads(result.output)
        assert envelope["success"] is False
        assert envelope["errors"][0]["type"] == "InvalidStacObjectError"
        assert "collection.json" in envelope["errors"][0]["message"]

    @pytest.mark.parametrize("recursive", [False, True])
    @pytest.mark.parametrize("malformed", [b"{", b"[]", b"\xff", None])
    @pytest.mark.parametrize("suffix", ["", "#overview", "?view=1"])
    def test_readme_command_restamps_with_tolerant_logical_organizers(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        malformed: bytes | None,
        suffix: str,
        *,
        recursive: bool,
    ) -> None:
        from click.testing import CliRunner

        from portolan_cli.cli import cli
        from portolan_core.checksums import file_fields

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")
        bad = collection / "bad/catalog.json"
        bad.parent.mkdir()
        if malformed is not None:
            bad.write_bytes(malformed)
        organizer = collection / "organizer/catalog.json"
        _write_json(
            root / "shared/catalog.json",
            {
                "type": "Catalog",
                "id": "organizer",
                "links": [
                    {"rel": "item", "href": "../../sibling/item.json"},
                    {"rel": "agents", "href": "./AGENTS.md", "type": "text/markdown"},
                    {
                        "rel": "describedby",
                        "href": "./README.md",
                        "type": "text/markdown",
                        "title": "Human-readable documentation",
                    },
                ],
            },
        )
        organizer.parent.mkdir()
        organizer.symlink_to(root / "shared/catalog.json")
        item = root / "sibling/item.json"
        _write_json(
            item,
            {
                "type": "Feature",
                "id": "valid",
                "assets": {
                    "data": {
                        "href": "sample.parquet",
                        "type": "application/vnd.apache.parquet",
                        "roles": ["data"],
                    },
                    "docs": {"href": f"../roads/README.md{suffix}", "roles": ["documentation"]},
                },
            },
        )
        document = collection / "collection.json"
        data = _read_json(document)
        data["links"] = [
            {"rel": "child", "href": "bad/catalog.json"},
            {"rel": "child", "href": "organizer/catalog.json"},
        ]
        data["assets"] = {
            "docs": {"href": f"../roads/README.md{suffix}", "roles": ["documentation"]}
        }
        _write_json(document, data)
        FIXERS["required_files"](root, False)
        assert organizer.is_symlink()
        readme = collection / "README.md"
        expected = readme.read_bytes()
        fields = file_fields(readme)
        for path in (document, item):
            asset = _read_json(path)["assets"]["docs"]
            assert {key: asset[key] for key in fields} == fields
        assert b"read_parquet('../sibling/sample.parquet')" in expected
        monkeypatch.chdir(root)
        args = ["readme", "roads"] + ([] if recursive else ["--no-recursive"])
        runner = CliRunner()
        checked = runner.invoke(cli, [*args, "--check"])
        assert checked.exit_code == 0, checked.output
        readme.write_bytes(b"stale\n")

        result = runner.invoke(cli, args)

        assert result.exit_code == 0, result.output
        assert readme.read_bytes() == expected
        fields = file_fields(readme)
        for path in (document, item):
            asset = _read_json(path)["assets"]["docs"]
            assert {key: asset[key] for key in fields} == fields
        assert runner.invoke(cli, [*args, "--check"]).exit_code == 0
        assert organizer.is_symlink()
        if malformed is not None:
            assert bad.read_bytes() == malformed

    @pytest.mark.parametrize("inner_alias", [False, True])
    def test_repaired_readme_check_normalizes_absolute_catalog_alias(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, inner_alias: bool
    ) -> None:
        from click.testing import CliRunner

        from portolan_cli.cli import cli

        root = tmp_path / "catalog"
        _tiny_catalog(root)
        alias = tmp_path / "alias"
        alias.symlink_to(root, target_is_directory=True)
        name = "roads"
        if inner_alias:
            name = "logical"
            (root / name).symlink_to(root / "roads", target_is_directory=True)
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")
        data = _read_json(root / "catalog.json")
        data["links"] = [{"rel": "child", "href": str(alias / name / "collection.json")}]
        _write_json(root / "catalog.json", data)
        FIXERS["required_files"](root, False)
        readme = root / "README.md"
        expected = readme.read_bytes()
        assert f"[roads]({name}/README.md)".encode() in expected
        monkeypatch.chdir(root)
        runner = CliRunner()

        checked = runner.invoke(cli, ["readme", "--check"])

        assert checked.exit_code == 0, checked.output
        assert runner.invoke(cli, ["readme"]).exit_code == 0
        assert readme.read_bytes() == expected

    @pytest.mark.parametrize("collection_state", ["valid", "malformed", "external"])
    def test_required_guides_prefer_collection_in_shared_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, collection_state: str
    ) -> None:
        from click.testing import CliRunner

        from portolan_cli.cli import cli

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")
        catalog = collection / "catalog.json"
        document = collection / "collection.json"
        _write_json(catalog, {"type": "Catalog", "id": "organizer", "links": []})
        self._set_example_asset(collection, "roads.parquet", "application/vnd.apache.parquet")
        if collection_state == "malformed":
            document.write_bytes(b"{")
        elif collection_state == "external":
            outside = tmp_path / "outside.json"
            document.rename(outside)
            document.symlink_to(outside)
            _guard_catalog_reads(root, monkeypatch)

        FIXERS["required_files"](root, False)

        if collection_state != "valid":
            assert not (collection / "README.md").exists()
            assert not (collection / "AGENTS.md").exists()
            if collection_state == "malformed":
                assert document.read_bytes() == b"{"
            else:
                assert document.is_symlink()
            assert _read_json(catalog)["links"] == []
            return
        readme = (collection / "README.md").read_bytes()
        agents = (collection / "AGENTS.md").read_bytes()
        assert readme.startswith(b"# roads\n")
        assert agents.startswith("# AGENTS.md — roads\n".encode())
        for guide in (readme, agents):
            assert b"read_parquet('roads.parquet')" in guide
        for path in (catalog, document):
            links = {link["rel"]: link["href"] for link in _read_json(path)["links"]}
            assert links == {"agents": "./AGENTS.md", "describedby": "./README.md"}
        monkeypatch.chdir(root)
        checked = CliRunner().invoke(cli, ["readme", "--check"])
        assert checked.exit_code == 0, checked.output

    @pytest.mark.parametrize("symlink", [False, True])
    @pytest.mark.parametrize("nested", [False, True])
    def test_readme_repair_excludes_off_tree_child_metadata(
        self, tmp_path: Path, *, symlink: bool, nested: bool
    ) -> None:
        from portolan_cli.readme import generate_catalog_readme

        root = tmp_path / "catalog"
        _tiny_catalog(root)
        private = _tiny_catalog(tmp_path / "private", collection="hidden")
        data = _read_json(private / "collection.json")
        data.update(
            title="Private title", description="Private description", license="Private license"
        )
        data["extent"]["spatial"]["bbox"] = [[10.0, 20.0, 30.0, 40.0]]
        _write_json(private / "collection.json", data)
        directory = root / "group" if nested else root
        if nested:
            _write_json(directory / "catalog.json", {"type": "Catalog", "id": "group", "links": []})
        if symlink:
            (directory / "shortcut").symlink_to(private, target_is_directory=True)
            href = "./shortcut/collection.json?rev=1"
        else:
            href = ("../" if nested else "") + "../private/hidden/collection.json?rev=1"
        root_data = _read_json(root / "catalog.json")
        root_data["links"] = [{"rel": "child", "href": "./roads/collection.json?rev=1"}]
        if nested:
            root_data["links"].append({"rel": "child", "href": "./group/catalog.json"})
        _write_json(root / "catalog.json", root_data)
        data = _read_json(directory / "catalog.json")
        if nested:
            data["links"].append({"rel": "child", "href": "../roads/collection.json?rev=1"})
        data["links"].append({"rel": "child", "href": href})
        _write_json(directory / "catalog.json", data)

        assert "East: 30.0000" in generate_catalog_readme(root)
        assert "Private title" in generate_catalog_readme(directory)

        FIXERS["readme"](root, False)

        readme = (root / "README.md").read_text(encoding="utf-8")
        assert "East: 1.0000" in readme
        assert "[roads](roads/README.md)" in readme
        child_readme = (directory / "README.md").read_text(encoding="utf-8")
        if nested:
            assert "[roads](../roads/README.md)" in child_readme
        assert "Private title" not in child_readme
        assert "Private description" not in child_readme
        assert "Private license" not in child_readme

    @pytest.mark.parametrize("fixer", ["readme", "agents", "required_files"])
    @pytest.mark.parametrize("cached", [False, True])
    @pytest.mark.parametrize("level", ["root", "group", "collection"])
    def test_readme_repair_excludes_off_tree_yaml_at_every_level(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        fixer: str,
        *,
        cached: bool,
        level: str,
    ) -> None:
        from portolan_cli.readme import generate_catalog_readme, generate_readme_for_collection
        from portolan_core.run_state import RunState

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root / "group")
        _write_json(
            root / "catalog.json",
            {
                "type": "Catalog",
                "id": "root",
                "links": [{"rel": "child", "href": "group/catalog.json"}],
            },
        )
        group = _read_json(root / "group/catalog.json")
        group["links"] = [{"rel": "child", "href": "roads/collection.json"}]
        _write_json(root / "group/catalog.json", group)
        private = tmp_path / "metadata.yaml"
        private.write_text(
            "title: Private title\ndescription: Private description\nprocessing_notes: Private notes\n"
            "quick_start:\n  bbox: [0.2, 0.2, 0.3, 0.3]\n"
        )
        self._set_example_asset(collection, "roads.tif", "image/tiff")
        for name, directory in (
            ("root", root),
            ("group", root / "group"),
            ("collection", collection),
        ):
            file = directory / ".portolan/metadata.yaml"
            file.parent.mkdir()
            if name == level:
                file.symlink_to(private)
            else:
                file.write_text(f"title: Public {name}\nlicense: CC0-1.0\n")
        directory = {"root": root, "group": root / "group", "collection": collection}[level]
        explicit = (
            generate_readme_for_collection(directory, root)
            if level == "collection"
            else generate_catalog_readme(directory, catalog_root=root)
        )
        assert "# Private title" in explicit
        assert "box = (0.2, 0.2, 0.3, 0.3)" in generate_readme_for_collection(collection, root)
        state = RunState(root) if cached else None
        if state is not None:
            assert state.metadata(collection)["quick_start"]["bbox"] == [0.2, 0.2, 0.3, 0.3]
        _guard_catalog_reads(root, monkeypatch)
        FIXERS[fixer](root, False, state)

        for name, directory in (
            ("root", root),
            ("group", root / "group"),
            ("collection", collection),
        ):
            if fixer != "agents":
                readme = (directory / "README.md").read_text(encoding="utf-8")
                assert "Private" not in readme
                if name != level:
                    assert f"# Public {name}\n" in readme
                    assert "CC0-1.0" in readme
        if fixer != "agents":
            assert "box = (0.495, 0.495, 0.505, 0.505)" in (collection / "README.md").read_text()
        if fixer != "readme":
            assert "box = (0.495, 0.495, 0.505, 0.505)" in (collection / "AGENTS.md").read_text()

    @pytest.mark.parametrize("fixer", ["readme", "agents", "required_files"])
    @pytest.mark.parametrize("cached", [False, True])
    @pytest.mark.parametrize("outside_json", [False, True])
    def test_scaffolding_does_not_read_external_publication_config(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        fixer: str,
        *,
        cached: bool,
        outside_json: bool,
    ) -> None:
        from portolan_core.run_state import RunState

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        private = tmp_path / "private.yaml"
        private.write_text(
            "publish:\n  public_url: https://private.example\n  docs_url: https://private.example\n"
        )
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.symlink_to(private)
        state = RunState(root) if cached else None
        if state is not None:
            assert state.config(root)["publish"]["public_url"] == "https://private.example"
        if outside_json:
            _write_json(tmp_path / "outside.json", {"type": "Catalog", "id": "private"})
            (root / "outside.json").symlink_to(tmp_path / "outside.json")
        data = _read_json(root / "catalog.json")
        data["links"] = [{"rel": "child", "href": "roads/collection.json"}]
        _write_json(root / "catalog.json", data)
        self._set_example_asset(collection, "roads.parquet", "application/vnd.apache.parquet")
        _guard_catalog_reads(root, monkeypatch)

        FIXERS[fixer](root, False, state)

        if fixer != "agents":
            assert "[roads](roads/README.md)" in (root / "README.md").read_text()
        names = {
            "readme": ["README.md"],
            "agents": ["AGENTS.md"],
            "required_files": ["README.md", "AGENTS.md"],
        }[fixer]
        for name in names:
            content = (collection / name).read_text()
            assert "read_parquet('roads.parquet')" in content
            assert "private.example" not in content

    @pytest.mark.parametrize("absolute_query", [False, True])
    @pytest.mark.parametrize("symlink", [False, True])
    def test_readme_repair_follows_local_child_using_logical_path(
        self, tmp_path: Path, *, absolute_query: bool, symlink: bool
    ) -> None:
        from portolan_cli.readme import generate_catalog_readme

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root / "group")
        group = root / "group/catalog.json"
        shared = root / "shared/catalog.json"
        _write_json(
            shared if symlink else group,
            {
                "type": "Catalog",
                "id": "shared",
                "links": [{"rel": "child", "href": "./roads/collection.json"}],
            },
        )
        if symlink:
            group.unlink()
            group.symlink_to(shared)
        href = f"{group.as_posix()}?rev=1#section" if absolute_query else "./group/catalog.json"
        _write_json(
            root / "catalog.json",
            {
                "type": "Catalog",
                "id": "root",
                "links": [
                    {"rel": "child", "href": href},
                    {
                        "rel": "child",
                        "href": "https://example.org/catalog.json?rev=2#section",
                        "title": "External",
                    },
                ],
            },
        )
        metadata = group.parent / ".portolan/metadata.yaml"
        metadata.parent.mkdir()
        metadata.write_text("title: Logical group\n")
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [[10.0, 20.0, 30.0, 40.0]]
        _write_json(collection / "collection.json", data)
        assert "East: 30.0000" in generate_catalog_readme(root)

        FIXERS["readme"](root, False)

        readme = (root / "README.md").read_text(encoding="utf-8")
        assert "East: 30.0000" in readme
        assert "## Catalogs\n" in readme
        assert "[Logical group](group/README.md)" in readme
        assert "[External](https://example.org/catalog.json?rev=2#section)" in readme

    @pytest.mark.parametrize("root_alias", [False, True])
    def test_readme_repair_inherits_metadata_from_logical_parents(
        self, tmp_path: Path, *, root_alias: bool
    ) -> None:
        from portolan_cli.readme import generate_readme_for_collection
        from portolan_core.run_state import RunState

        root = tmp_path / "catalog"
        target = _tiny_catalog(root / "physical")
        logical = root / "logical"
        for directory in (target.parent, logical):
            metadata = directory / ".portolan/metadata.yaml"
            metadata.parent.mkdir(parents=True)
            metadata.write_text(f"processing_notes: {directory.name} notes\n")
        (logical / "roads").symlink_to(target, target_is_directory=True)
        state = RunState(root)
        explicit = generate_readme_for_collection(logical / "roads", root, state=state)
        assert "physical notes" in explicit
        if root_alias:
            alias = tmp_path / "alias"
            alias.symlink_to(root, target_is_directory=True)
            root = alias

        repaired = generate_readme_for_collection(
            root / "logical/roads", root, state=state, contain_links=True
        )

        assert "logical notes" in repaired
        assert "physical notes" not in repaired

    @pytest.mark.parametrize("fixer", ["readme", "agents", "required_files"])
    def test_readme_repair_uses_the_logical_item_link_base(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fixer: str
    ) -> None:
        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        organizer = collection / "organizer"
        organizer.mkdir()
        shared = root / "shared/catalog.json"
        _write_json(
            shared,
            {
                "type": "Catalog",
                "id": "organizer",
                "links": [
                    {"rel": "item", "href": "./item.json"},
                    {"rel": "item", "href": "./private.json"},
                    {"rel": "child", "href": "./private/catalog.json"},
                    {"rel": "child", "href": "./catalog.json"},
                    {
                        "rel": "describedby",
                        "href": "./README.md",
                        "type": "text/markdown",
                        "title": "Human-readable documentation",
                    },
                ],
            },
        )
        (organizer / "catalog.json").symlink_to(shared)
        for path, name in (
            (organizer / "item.json", "local"),
            (tmp_path / "private.json", "private"),
        ):
            _write_json(
                path,
                {
                    "type": "Feature",
                    "id": name,
                    "assets": {
                        "data": {
                            "href": f"{name}.parquet",
                            "type": "application/vnd.apache.parquet",
                            "roles": ["data"],
                        }
                    },
                },
            )
        (organizer / "private.json").symlink_to(tmp_path / "private.json")
        private = tmp_path / "private-catalog"
        _write_json(private / "catalog.json", {"type": "Catalog", "links": []})
        (organizer / "private").symlink_to(private, target_is_directory=True)
        data = _read_json(collection / "collection.json")
        data["links"] = [{"rel": "child", "href": "./organizer/catalog.json"}]
        _write_json(collection / "collection.json", data)

        _guard_catalog_reads(root, monkeypatch)
        FIXERS[fixer](root, False)

        if fixer != "agents":
            readme = (collection / "README.md").read_text()
            assert "[organizer/local.parquet](organizer/local.parquet)" in readme
            assert "private.parquet" not in readme
        if fixer != "readme":
            agents = (collection / "AGENTS.md").read_text()
            assert "read_parquet('organizer/local.parquet')" in agents
            assert "private.parquet" not in agents

    @pytest.mark.parametrize("fixer", ["readme", "agents", "required_files"])
    def test_scaffolding_skips_off_tree_root_self_link(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fixer: str
    ) -> None:
        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        _write_json(
            tmp_path / "outside.json",
            {
                "type": "Catalog",
                "id": "private",
                "links": [
                    {"rel": "self", "href": "https://private.example/catalog.json"},
                ],
            },
        )
        (root / "catalog.json").unlink()
        (root / "catalog.json").symlink_to(tmp_path / "outside.json")
        self._set_example_asset(collection, "roads.parquet", "application/vnd.apache.parquet")
        _guard_catalog_reads(root, monkeypatch)
        FIXERS[fixer](root, False)

        for name in ("README.md", "AGENTS.md"):
            if (name == "README.md" and fixer == "agents") or (
                name == "AGENTS.md" and fixer == "readme"
            ):
                continue
            content = (collection / name).read_text()
            assert "private.example" not in content
            assert "roads.parquet" in content

    @pytest.mark.parametrize("fixer", ["readme", "required_files"])
    @pytest.mark.parametrize(
        ("name", "absolute", "encoded"),
        [
            ("summer roads", True, True),
            ("summer%20roads", True, True),
            ("summer%20roads", True, False),
            ("summer roads", False, False),
            ("summer # roads", False, True),
            ("summer # roads", True, True),
        ],
    )
    def test_repaired_readme_passes_cli_check_with_local_link_suffixes(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        fixer: str,
        name: str,
        *,
        absolute: bool,
        encoded: bool,
    ) -> None:
        from urllib.parse import quote

        from click.testing import CliRunner

        from portolan_cli.cli import cli

        root = tmp_path / "catalog"
        collection = _tiny_catalog(root / "group", collection=name)
        data = _read_json(collection / "collection.json")
        data.update(title="Summer roads")
        data["extent"]["spatial"]["bbox"] = [[10.0, 20.0, 30.0, 40.0]]
        item = root / "group/items with spaces/item.json"
        _write_json(
            item,
            {
                "type": "Feature",
                "id": "sample",
                "assets": {
                    "data": {
                        "href": "sample.parquet",
                        "type": "application/vnd.apache.parquet",
                        "roles": ["data"],
                    }
                },
            },
        )
        data["links"] = [{"rel": "item", "href": quote(item.as_posix(), safe="/:") + "?rev=1#part"}]
        _write_json(collection / "collection.json", data)
        path = collection / "collection.json"
        href = path.as_posix() if absolute else path.relative_to(root / "group").as_posix()
        if encoded:
            href = quote(href, safe="/:")
        group = _read_json(root / "group/catalog.json")
        group["links"] = [{"rel": "child", "href": href + "?rev=1#part"}]
        _write_json(root / "group/catalog.json", group)
        external = "https://example.org/catalog.json?rev=2#part"
        _write_json(
            root / "catalog.json",
            {
                "type": "Catalog",
                "id": "root",
                "links": [
                    {"rel": "child", "href": "./group/catalog.json?rev=1#part"},
                    {"rel": "child", "href": external, "title": "External catalog"},
                ],
            },
        )
        config = root / ".portolan/config.yaml"
        config.parent.mkdir()
        config.write_text("version: 1\n")

        FIXERS[fixer](root, False)

        readme = (root / "README.md").read_text()
        assert "## Catalogs\n" in readme
        assert "## Collections\n" not in readme
        assert "[cat](group/README.md)" in readme
        assert f"[External catalog]({external})" in readme
        assert "East: 30.0000" in readme
        group_readme = (root / "group/README.md").read_text()
        assert f"[Summer roads]({quote(name)}/README.md)" in group_readme
        assert (
            "read_parquet('../items with spaces/sample.parquet')"
            in (collection / "README.md").read_text()
        )
        monkeypatch.chdir(root)
        checked = CliRunner().invoke(cli, ["readme", "--check"], catch_exceptions=False)
        assert checked.exit_code == 0, checked.output

    @pytest.mark.parametrize("fixer", ["readme", "agents", "required_files"])
    @pytest.mark.parametrize("malformed", [b"{", b"[]", b"\xff", None])
    def test_scaffolding_skips_malformed_organizer_and_keeps_valid_item(
        self, tmp_path: Path, fixer: str, malformed: bytes | None
    ) -> None:
        root = tmp_path / "catalog"
        collection = _tiny_catalog(root)
        bad = collection / "bad/catalog.json"
        bad.parent.mkdir()
        if malformed is None:
            bad.mkdir()
        else:
            bad.write_bytes(malformed)
        _write_json(
            collection / "valid/item.json",
            {
                "type": "Feature",
                "id": "valid",
                "assets": {
                    "data": {
                        "href": "sample.parquet",
                        "type": "application/vnd.apache.parquet",
                        "roles": ["data"],
                    }
                },
            },
        )
        data = _read_json(collection / "collection.json")
        data["links"] = [
            {"rel": "child", "href": "bad/catalog.json"},
            {"rel": "item", "href": "valid/item.json"},
        ]
        _write_json(collection / "collection.json", data)

        FIXERS[fixer](root, False)

        if fixer != "agents":
            assert "read_parquet('valid/sample.parquet')" in (collection / "README.md").read_text()
        if fixer != "readme":
            assert "read_parquet('valid/sample.parquet')" in (collection / "AGENTS.md").read_text()
        if malformed is None:
            assert bad.is_dir()
        else:
            assert bad.read_bytes() == malformed


class TestMarkdownLinkGapParity:
    """The readme/agents fixers must fire on every case rashid PTL-FIL-002/-003 flags."""

    def _scaffolded(self, tmp_path: Path) -> Path:
        """A catalog whose README/AGENTS files and links already conform."""
        _tiny_catalog(tmp_path)
        FIXERS["required_files"](tmp_path, False)
        return tmp_path / "catalog.json"

    def _mutate_link(self, catalog_json: Path, rel: str, **changes: Any) -> None:
        data = _read_json(catalog_json)
        for link in data["links"]:
            if link.get("rel") == rel:
                link.update(changes)
        _write_json(catalog_json, data)

    def test_conforming_tree_is_left_alone(self, tmp_path: Path) -> None:
        self._scaffolded(tmp_path)

        assert FIXERS["readme"](tmp_path, False) == []
        assert FIXERS["agents"](tmp_path, False) == []

    @pytest.mark.parametrize(
        ("fixer", "rel", "changes"),
        [
            ("readme", "describedby", {"type": "text/html"}),
            ("readme", "describedby", {"href": "/etc/README.md"}),
            ("readme", "describedby", {"href": "./nowhere/README.md"}),
            ("agents", "agents", {"type": "text/html"}),
            ("agents", "agents", {"href": "/etc/AGENTS.md"}),
            ("agents", "agents", {"href": "./nowhere/AGENTS.md"}),
        ],
    )
    def test_a_broken_link_is_detected(
        self, tmp_path: Path, fixer: str, rel: str, changes: dict[str, Any]
    ) -> None:
        catalog_json = self._scaffolded(tmp_path)
        self._mutate_link(catalog_json, rel, **changes)

        results = FIXERS[fixer](tmp_path, False)

        assert [r.file_path for r in results] == [catalog_json]

    @pytest.mark.parametrize(("fixer", "rel"), [("readme", "describedby"), ("agents", "agents")])
    def test_one_conforming_link_is_enough(self, tmp_path: Path, fixer: str, rel: str) -> None:
        """A second link under the rel, such as a data dictionary, is not a gap."""
        catalog_json = self._scaffolded(tmp_path)
        data = _read_json(catalog_json)
        data["links"].append({"rel": rel, "href": "./dictionary.html", "type": "text/html"})
        _write_json(catalog_json, data)
        before = _snapshot(tmp_path)

        assert FIXERS[fixer](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    @pytest.mark.parametrize(
        ("fixer", "rel", "href"),
        [
            ("readme", "describedby", "./READ%4DE.md"),
            ("agents", "agents", "./AGENTS.md#usage"),
            ("readme", "describedby", "../roads/README.md"),
        ],
    )
    def test_an_href_rashid_resolves_to_the_sibling_is_not_a_gap(
        self, tmp_path: Path, fixer: str, rel: str, href: str
    ) -> None:
        """Rashid decodes the href, drops its fragment and resolves it from the catalog root."""
        self._scaffolded(tmp_path)
        self._mutate_link(tmp_path / "roads" / "collection.json", rel, href=href)
        before = _snapshot(tmp_path)

        assert FIXERS[fixer](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    @pytest.mark.parametrize(("fixer", "rel"), [("readme", "describedby"), ("agents", "agents")])
    def test_a_relative_catalog_root_works(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fixer: str, rel: str
    ) -> None:
        catalog_json = self._scaffolded(tmp_path / "catalog")
        self._mutate_link(catalog_json, rel, type="text/html")
        monkeypatch.chdir(tmp_path)

        results = FIXERS[fixer](Path("catalog"), True)

        assert [r.file_path.name for r in results] == ["catalog.json"]

    def test_a_missing_file_is_detected(self, tmp_path: Path) -> None:
        self._scaffolded(tmp_path)
        (tmp_path / "README.md").unlink()

        results = FIXERS["readme"](tmp_path, False)

        assert [r.file_path for r in results] == [tmp_path / "catalog.json"]
        assert (tmp_path / "README.md").exists()

    def test_a_gap_the_repair_cannot_close_is_reported_skipped(self, tmp_path: Path) -> None:
        """`check --fix` must not claim a repair whose finding will survive."""
        catalog_json = self._scaffolded(tmp_path)
        self._mutate_link(catalog_json, "agents", href=str(tmp_path / "AGENTS.md"))

        results = FIXERS["agents"](tmp_path, False)

        assert [r.action for r in results] == [FixAction.SKIPPED]
        assert "by hand" in results[0].message


class TestConvertFixer:
    """`convert` is registered but does nothing: conversion belongs to the geo-asset pass."""

    def test_convertible_bytes_are_untouched(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        source = collection / "roads.geojson"
        source.write_text('{"type": "FeatureCollection", "features": []}', encoding="utf-8")
        before = _snapshot(tmp_path)

        results = FIXERS["convert"](tmp_path, False)

        assert _snapshot(tmp_path) == before
        assert [r.action for r in results] == [FixAction.SKIPPED]

    def test_the_skip_names_the_pass_that_owns_conversion(self, tmp_path: Path) -> None:
        """The skip names the geo-asset pass, which rewrites the files these findings name."""
        _tiny_catalog(tmp_path)

        results = FIXERS["convert"](tmp_path, False)

        assert results[0].message == (
            "Conversion runs in the geo-asset pass; re-run `portolan check --fix` "
            "without --metadata"
        )


def _copy_fixture(name: str, destination: Path) -> Path:
    """Copy a repo test fixture next to a STAC object under ``tmp_path``."""
    import shutil

    source = Path(__file__).resolve().parents[2] / "fixtures" / name
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(source, destination)
    return destination


#: A GeoParquet fixture and the WGS84 footprint actually recorded in its
#: metadata — not a default, not a whole-world stand-in the fixer could invent.
_FIXTURE = "scan/clean_flat/example.parquet"
_FIXTURE_BBOX = (-180.0, -90.0, 180.0, 83.6451)


class TestBboxFixerFromAssets:
    """PTL-BBX-001 also fires on items and on asset-only collections."""

    def _item(self, collection: Path, *, bbox: Any, assets: dict[str, Any], **extra: Any) -> Path:
        item_json = collection / "scene-a" / "scene-a.json"
        data: dict[str, Any] = {
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": "scene-a",
            "properties": {"datetime": "2024-01-01T00:00:00Z"},
            "assets": assets,
            "links": [],
            **extra,
        }
        if bbox is not None:
            data["bbox"] = bbox
        _write_json(item_json, data)
        return item_json

    def test_item_bbox_is_recomputed_from_its_own_asset(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        item_json = self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./data.parquet"}},
        )

        FIXERS["bbox"](tmp_path, False)

        assert _read_json(item_json)["bbox"] == pytest.approx(_FIXTURE_BBOX)

    def test_a_valid_item_bbox_is_left_alone(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        self._item(
            collection, bbox=[0.0, 0.0, 1.0, 1.0], assets={"data": {"href": "./data.parquet"}}
        )
        before = _snapshot(tmp_path)

        FIXERS["bbox"](tmp_path, False)

        assert _snapshot(tmp_path) == before

    def test_geometry_is_synthesized_when_absent(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        item_json = self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./data.parquet"}},
        )

        FIXERS["bbox"](tmp_path, False)

        geometry = _read_json(item_json)["geometry"]
        assert geometry["type"] == "Polygon"
        assert geometry["coordinates"][0][0] == pytest.approx([_FIXTURE_BBOX[0], _FIXTURE_BBOX[1]])

    def test_an_existing_geometry_is_never_overwritten(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        hand_written = {"type": "Point", "coordinates": [4.3, 52.07]}
        item_json = self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./data.parquet"}},
            geometry=hand_written,
        )

        FIXERS["bbox"](tmp_path, False)

        assert _read_json(item_json)["geometry"] == hand_written

    def test_an_unreadable_suffix_is_skipped_never_invented(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        (collection / "scene-a").mkdir(parents=True, exist_ok=True)
        (collection / "scene-a" / "notes.qqq").write_bytes(b"not geospatial")
        item_json = self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./notes.qqq"}},
        )

        results = FIXERS["bbox"](tmp_path, False)

        assert _read_json(item_json)["bbox"] == [200.0, -95.0, 300.0, 95.0]
        assert item_json in [r.file_path for r in results if r.action is FixAction.SKIPPED]

    def test_asset_only_collection_extent_is_recomputed(self, tmp_path: Path) -> None:
        """a vector collection carries the data itself and has no children."""
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "roads.parquet")
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [[200.0, -95.0, 300.0, 95.0]]
        data["assets"] = {"data": {"href": "./roads.parquet"}}
        _write_json(collection / "collection.json", data)

        FIXERS["bbox"](tmp_path, False)

        extent = _read_json(collection / "collection.json")["extent"]["spatial"]["bbox"]
        assert extent[0] == pytest.approx(list(_FIXTURE_BBOX))

    def test_child_bboxes_still_win_over_collection_assets(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "roads.parquet")
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [[200.0, -95.0, 300.0, 95.0]]
        data["assets"] = {"data": {"href": "./roads.parquet"}}
        _write_json(collection / "collection.json", data)
        self._item(collection, bbox=[0.0, 0.0, 2.0, 2.0], assets={})

        FIXERS["bbox"](tmp_path, False)

        extent = _read_json(collection / "collection.json")["extent"]["spatial"]["bbox"]
        assert extent == [[0.0, 0.0, 2.0, 2.0]]

    def test_a_repaired_item_feeds_the_collection_extent(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./data.parquet"}},
        )
        data = _read_json(collection / "collection.json")
        data["extent"]["spatial"]["bbox"] = [[200.0, -95.0, 300.0, 95.0]]
        _write_json(collection / "collection.json", data)

        FIXERS["bbox"](tmp_path, False)

        extent = _read_json(collection / "collection.json")["extent"]["spatial"]["bbox"]
        assert extent[0] == pytest.approx(list(_FIXTURE_BBOX))

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _copy_fixture(_FIXTURE, collection / "scene-a" / "data.parquet")
        self._item(
            collection,
            bbox=[200.0, -95.0, 300.0, 95.0],
            assets={"data": {"href": "./data.parquet"}},
        )
        before = _snapshot(tmp_path)

        results = FIXERS["bbox"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert [r.action for r in results] == [FixAction.UPDATED]


class TestItemMirrorCogPredicate:
    """PTL-MIR-001 is scoped to COG scene items, not to any TIFF."""

    def _collection_with_raster_item(
        self, tmp_path: Path, media_type: str, *, collection_id: str = "roads"
    ) -> Path:
        collection = _tiny_catalog(tmp_path, collection=collection_id)
        _write_json(
            collection / "scene-a" / "scene-a.json",
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "scene-a",
                "geometry": None,
                "bbox": [0.0, 0.0, 1.0, 1.0],
                "properties": {"datetime": "2024-01-01T00:00:00Z"},
                "assets": {"data": {"href": "./scene-a.tif", "type": media_type}},
                "links": [],
            },
        )
        return collection

    def test_a_plain_tiff_does_not_request_a_mirror(self, tmp_path: Path) -> None:
        self._collection_with_raster_item(tmp_path, "image/tiff")

        assert FIXERS["item_mirror"](tmp_path, True) == []

    def test_a_geotiff_without_the_profile_does_not_request_a_mirror(self, tmp_path: Path) -> None:
        # what item.py writes for a .tif, so it is the value that actually
        # reaches this predicate on a real catalog
        self._collection_with_raster_item(tmp_path, "image/tiff; application=geotiff")
        before = _snapshot(tmp_path)

        assert FIXERS["item_mirror"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    def test_a_cog_profile_requests_a_mirror(self, tmp_path: Path) -> None:
        self._collection_with_raster_item(
            tmp_path, "image/tiff; application=geotiff; profile=cloud-optimized"
        )

        results = FIXERS["item_mirror"](tmp_path, True)

        assert [r.action for r in results] == [FixAction.CREATED]

    @pytest.mark.parametrize("refresh", [False, True])
    def test_malformed_organizer_does_not_strand_healthy_sibling(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refresh: bool
    ) -> None:
        import pyarrow.parquet as pq

        from portolan_cli.stac_parquet import generate_items_parquet, register_mirror_asset
        from portolan_core.bbox import bbox_geometry

        changed = []
        for name in ("broken", "healthy"):
            collection = self._collection_with_raster_item(
                tmp_path,
                "image/tiff; application=geotiff; profile=cloud-optimized",
                collection_id=name,
            )
            document = collection / "collection.json"
            data = _read_json(document)
            data["links"] = [{"rel": "item", "href": "scene-a/scene-a.json"}]
            _write_json(document, data)
            item_path = collection / "scene-a/scene-a.json"
            item = _read_json(item_path)
            item["geometry"] = bbox_geometry(item["bbox"])
            _write_json(item_path, item)
            if refresh:
                generate_items_parquet(collection)
                register_mirror_asset(collection)
            item["bbox"] = [2.0, 3.0, 3.0, 4.0]
            item["geometry"] = bbox_geometry(item["bbox"])
            _write_json(item_path, item)
            changed.append(item_path)

        broken = tmp_path / "broken"
        document = broken / "collection.json"
        organizer = broken / "organizer/catalog.json"
        organizer.parent.mkdir()
        organizer.write_text("{")
        data = _read_json(document)
        data["links"].append({"rel": "child", "href": "organizer/catalog.json"})
        _write_json(document, data)
        before = _snapshot(broken)

        if refresh:
            # Keep the broken link so both derivation and mirror refresh encounter it.
            monkeypatch.setattr(fixers_module, "POST_ITEM_WRITE_FIXERS", ())
            results = fixers_module.repair_written_items(tmp_path, changed, dry_run=False)
        else:
            results = FIXERS["item_mirror"](tmp_path, False)

        skipped = [r for r in results if r.action == FixAction.SKIPPED]
        assert [r.file_path.relative_to(broken).as_posix() for r in skipped] == (
            ["collection.json", "items.parquet"] if refresh else ["collection.json"]
        )
        assert all(str(organizer) in r.message for r in skipped)
        assert _snapshot(broken) == before
        healthy = tmp_path / "healthy"
        healthy_data = _read_json(healthy / "collection.json")
        assert healthy_data["assets"]["geoparquet-items"]["roles"] == ["collection-mirror"]
        assert pq.read_table(healthy / "items.parquet")["bbox"].to_pylist() == [
            {"xmin": 2.0, "ymin": 3.0, "xmax": 3.0, "ymax": 4.0}
        ]
        if refresh:
            assert healthy_data["extent"]["spatial"]["bbox"] == [[2.0, 3.0, 3.0, 4.0]]

    def test_a_cog_under_an_organizing_catalog_requests_a_mirror(self, tmp_path: Path) -> None:
        collection = _tiny_catalog(tmp_path)
        _write_json(
            collection / "2024" / "catalog.json",
            {
                "type": "Catalog",
                "stac_version": "1.1.0",
                "id": "roads-2024",
                "description": "2024",
                "links": [],
            },
        )
        _write_json(
            collection / "2024" / "scene-a" / "scene-a.json",
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "scene-a",
                "geometry": None,
                "bbox": [0.0, 0.0, 1.0, 1.0],
                "properties": {"datetime": "2024-01-01T00:00:00Z"},
                "assets": {
                    "data": {
                        "href": "./scene-a.tif",
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                    }
                },
                "links": [],
            },
        )

        results = FIXERS["item_mirror"](tmp_path, True)

        assert [r.action for r in results] == [FixAction.CREATED]

    def test_dry_run_reports_the_action_the_real_run_takes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from portolan_cli import stac_parquet

        monkeypatch.setattr(stac_parquet, "generate_items_parquet", lambda directory, state: None)
        monkeypatch.setattr(stac_parquet, "register_mirror_asset", lambda directory, state: None)
        self._collection_with_raster_item(
            tmp_path, "image/tiff; application=geotiff; profile=cloud-optimized"
        )

        dry = FIXERS["item_mirror"](tmp_path, True)
        real = FIXERS["item_mirror"](tmp_path, False)

        assert [r.action for r in dry] == [r.action for r in real] == [FixAction.CREATED]


class TestPmtilesFixer:
    """PTL-VIZ-003: a PMTiles asset carries a collection-level rel='pmtiles' link."""

    def _collection_with_pmtiles(self, tmp_path: Path) -> Path:
        collection = _tiny_catalog(tmp_path)
        (collection / "roads.pmtiles").write_bytes(b"pmtiles")
        data = _read_json(collection / "collection.json")
        data["assets"] = {"tiles": {"href": "./roads.pmtiles", "type": "application/vnd.pmtiles"}}
        _write_json(collection / "collection.json", data)
        return collection

    def test_the_link_and_extension_are_added(self, tmp_path: Path) -> None:
        collection = self._collection_with_pmtiles(tmp_path)

        results = FIXERS["pmtiles"](tmp_path, False)

        fixed = _read_json(collection / "collection.json")
        assert [link["href"] for link in fixed["links"] if link["rel"] == "pmtiles"] == [
            "./roads.pmtiles"
        ]
        assert [r.action for r in results] == [FixAction.UPDATED]

    @pytest.mark.parametrize("href", ["./ROADS.PMTILES", "./roads.pmtiles?v=2"])
    def test_the_fixer_repairs_every_asset_the_rule_flags(self, tmp_path: Path, href: str) -> None:
        """PTL-VIZ-003 reads the href path in any case and without its query."""
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["assets"] = {"tiles": {"href": href}}
        _write_json(collection / "collection.json", data)

        FIXERS["pmtiles"](tmp_path, False)

        fixed = _read_json(collection / "collection.json")
        assert [link["href"] for link in fixed["links"] if link["rel"] == "pmtiles"] == [href]

    def test_a_collection_without_pmtiles_is_untouched(self, tmp_path: Path) -> None:
        _tiny_catalog(tmp_path)
        before = _snapshot(tmp_path)

        assert FIXERS["pmtiles"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    def test_a_registered_link_is_not_duplicated(self, tmp_path: Path) -> None:
        collection = self._collection_with_pmtiles(tmp_path)
        FIXERS["pmtiles"](tmp_path, False)
        before = _snapshot(tmp_path)

        assert FIXERS["pmtiles"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before
        assert collection.exists()

    def test_dry_run_writes_nothing(self, tmp_path: Path) -> None:
        self._collection_with_pmtiles(tmp_path)
        before = _snapshot(tmp_path)

        results = FIXERS["pmtiles"](tmp_path, True)

        assert _snapshot(tmp_path) == before
        assert len(results) == 1


class TestNodeWriting:
    def test_non_ascii_titles_survive_a_fixer_write(self, tmp_path: Path) -> None:
        """`write_json_atomic` keeps `ensure_ascii=False`, so "Córdoba" stays literal."""
        collection = _tiny_catalog(tmp_path)
        data = _read_json(collection / "collection.json")
        data["title"] = "Córdoba"
        data["links"] = [{"rel": "self", "href": "./collection.json"}]
        _write_json(collection / "collection.json", data)

        FIXERS["links"](tmp_path, False)

        raw = (collection / "collection.json").read_text(encoding="utf-8")
        assert "Córdoba" in raw
        assert "\\u00f3" not in raw


class TestThumbnailFixer:
    """PTL-VIZ-001 has two repairs: retype a mistyped thumbnail, or make one."""

    def _collection_with_thumbnail(self, tmp_path: Path, media_type: str) -> Path:
        collection_dir = _tiny_catalog(tmp_path)
        (collection_dir / "roads.thumb.jpg").write_bytes(b"\xff\xd8\xff fake-jpeg")
        data = _read_json(collection_dir / "collection.json")
        data["assets"] = {
            "thumbnail": {
                "href": "./roads.thumb.jpg",
                "type": media_type,
                "roles": ["thumbnail"],
            }
        }
        _write_json(collection_dir / "collection.json", data)
        return collection_dir

    def test_retypes_from_the_file_it_points_at(self, tmp_path: Path) -> None:
        collection_dir = self._collection_with_thumbnail(tmp_path, "image/gif")

        results = FIXERS["thumbnail"](tmp_path, False)

        assert [r.action for r in results] == [FixAction.UPDATED]
        asset = _read_json(collection_dir / "collection.json")["assets"]["thumbnail"]
        assert asset["type"] == "image/jpeg"

    def test_a_correctly_typed_thumbnail_is_left_alone(self, tmp_path: Path) -> None:
        collection_dir = self._collection_with_thumbnail(tmp_path, "image/jpeg")
        before = _snapshot(tmp_path)

        assert FIXERS["thumbnail"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before
        assert collection_dir.exists()

    def test_an_href_that_is_not_an_image_is_not_retyped(self, tmp_path: Path) -> None:
        """Retyping a thumbnail that points at a CSV would state a falsehood."""
        collection_dir = _tiny_catalog(tmp_path)
        (collection_dir / "notes.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        data = _read_json(collection_dir / "collection.json")
        data["assets"] = {
            "thumbnail": {
                "href": "./notes.csv",
                "type": "text/csv",
                "roles": ["thumbnail"],
            }
        }
        _write_json(collection_dir / "collection.json", data)

        assert FIXERS["thumbnail"](tmp_path, False) == []
        asset = _read_json(collection_dir / "collection.json")["assets"]["thumbnail"]
        assert asset["type"] == "text/csv"

    def test_dry_run_reports_only_what_the_real_run_would_do(self, tmp_path: Path) -> None:
        collection_dir = _tiny_catalog(tmp_path)
        (collection_dir / "rates.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        data = _read_json(collection_dir / "collection.json")
        data["assets"] = {"rates": {"href": "./rates.csv", "roles": ["data"]}}
        _write_json(collection_dir / "collection.json", data)

        assert FIXERS["thumbnail"](tmp_path, True) == []
        assert FIXERS["thumbnail"](tmp_path, False) == []

    def test_dry_run_writes_nothing_for_a_collection_it_would_fix(self, tmp_path: Path) -> None:
        collection_dir = self._collection_with_thumbnail(tmp_path, "image/gif")
        before = _snapshot(tmp_path)

        results = FIXERS["thumbnail"](tmp_path, True)

        assert [r.action for r in results] == [FixAction.UPDATED]
        assert _snapshot(tmp_path) == before
        assert collection_dir.exists()


class TestMediaTypes:
    """PTL-DAT-003: the declared media type follows the bytes of the asset."""

    COG = "image/tiff; application=geotiff; profile=cloud-optimized"

    def _asset(self, tmp_path: Path, name: str, content: bytes, declared: str) -> Path:
        collection = _tiny_catalog(tmp_path)
        (collection / name).write_bytes(content)
        data = _read_json(collection / "collection.json")
        data["assets"] = {"data": {"href": f"./{name}", "type": declared}}
        _write_json(collection / "collection.json", data)
        return collection / "collection.json"

    @pytest.mark.parametrize(
        ("name", "content", "expected"),
        [
            ("a.parquet", b"PAR1" + b"\0" * 8, "application/vnd.apache.parquet"),
            ("a.pmtiles", b"PMTiles\x03", "application/vnd.pmtiles"),
            ("a.png", b"\x89PNG\r\n\x1a\n", "image/png"),
            ("a.jpg", b"\xff\xd8\xff\xe0", "image/jpeg"),
            ("a.tif", b"II*\x00" + b"\0" * 8, "image/tiff; application=geotiff"),
            ("a.tif", b"MM\x00*" + b"\0" * 8, "image/tiff; application=geotiff"),
        ],
    )
    def test_the_bytes_decide_the_type(
        self, tmp_path: Path, name: str, content: bytes, expected: str
    ) -> None:
        declared = "image/jpeg" if name == "a.png" else "image/png"
        collection = self._asset(tmp_path, name, content, declared)

        FIXERS["media_type"](tmp_path, False)

        assert _read_json(collection)["assets"]["data"]["type"] == expected

    def test_a_cog_gets_the_cog_profile(self, tmp_path: Path) -> None:
        cog = Path(__file__).parents[2] / "fixtures" / "raster" / "valid" / "rgb.tif"
        collection = self._asset(tmp_path, "a.tif", cog.read_bytes(), "image/png")

        FIXERS["media_type"](tmp_path, False)

        assert _read_json(collection)["assets"]["data"]["type"] == self.COG

    @pytest.mark.parametrize(
        ("name", "content", "declared"),
        [
            ("a.png", b"\x89PNG\r\n\x1a\n", "image/png; charset=binary"),
            ("a.tif", b"II*\x00" + b"\0" * 8, "image/tiff; application=geotiff; profile=x"),
            ("a.parquet", b"PAR1" + b"\0" * 8, "application/x-parquet; version=2"),
        ],
    )
    def test_a_type_of_the_right_format_is_kept(
        self, tmp_path: Path, name: str, content: bytes, declared: str
    ) -> None:
        self._asset(tmp_path, name, content, declared)
        before = _snapshot(tmp_path)

        assert FIXERS["media_type"](tmp_path, False) == []
        assert _snapshot(tmp_path) == before

    def test_an_unreadable_asset_is_skipped_with_a_reason(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        self._asset(tmp_path, "a.png", b"\x89PNG\r\n\x1a\n", "image/jpeg")
        before = _snapshot(tmp_path)

        real_open = Path.open

        def denied(self: Path, *args: Any, **kwargs: Any) -> Any:
            if self.name == "a.png":
                raise PermissionError(13, "Permission denied", str(self))
            return real_open(self, *args, **kwargs)

        monkeypatch.setattr(Path, "open", denied)
        with caplog.at_level("WARNING", logger="portolan_cli.validation.fixers"):
            results = FIXERS["media_type"](tmp_path, False)
        monkeypatch.undo()

        assert results == []
        assert _snapshot(tmp_path) == before
        assert "Cannot read a.png to type it: [Errno 13] Permission denied" in caplog.text


def test_required_file_repair_skips_dangling_symlinks_outside_the_root(tmp_path: Path) -> None:
    root = tmp_path / "catalog"
    collection = _tiny_catalog(root)
    outside = [tmp_path / name for name in ("README.md", "AGENTS.md")]
    for path in outside:
        (collection / path.name).symlink_to(path)

    FIXERS["required_files"](root, False)

    assert not any(path.exists() for path in outside)
