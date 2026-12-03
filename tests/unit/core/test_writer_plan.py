"""Tests for the catalog writer plan in portolan_core.writer (#1133)."""

from __future__ import annotations

import copy
import dataclasses
import json
import re
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any
from urllib.parse import quote

import pytest
from rashid_core import _href as rashid_href
from rashid_core.api import newest_profile_version, profile_uri

from portolan_core.writer import (
    CatalogWriteError,
    DeleteOperation,
    InvalidDocumentError,
    InvalidKeyError,
    MissingOwnerError,
    PutOperation,
    WritePlan,
    apply_plan,
    plan_catalog,
)
from tests.support.core_catalog import (
    SOUTH,
    golden_documentation,
    golden_documents,
    golden_files,
)

pytestmark = pytest.mark.unit


def _plan(**kwargs: Any) -> WritePlan:
    return plan_catalog(golden_documents(), golden_documentation(), **kwargs)


def _puts(plan: WritePlan) -> dict[str, PutOperation]:
    return {op.key: op for op in plan.operations if isinstance(op, PutOperation)}


def _deletes(plan: WritePlan) -> list[str]:
    return [op.key for op in plan.operations if isinstance(op, DeleteOperation)]


class TestGoldenCatalog:
    def test_puts_match_the_hand_written_catalog_byte_for_byte(self) -> None:
        puts = _puts(_plan())

        assert sorted(puts) == sorted(golden_files())
        for key, expected in golden_files().items():
            assert puts[key].content == expected, key

    def test_media_types_follow_the_file_kind(self) -> None:
        puts = _puts(_plan())

        assert puts["catalog.json"].media_type == "application/json"
        assert puts["boundaries/collection.json"].media_type == "application/json"
        assert puts[f"{SOUTH}/Estación Sur.json"].media_type == "application/geo+json"
        assert puts["README.md"].media_type == "text/markdown"

    def test_each_object_is_written_after_every_object_it_links_down_to(self) -> None:
        keys = [op.key for op in _plan().operations]

        assert keys[-1] == "catalog.json"
        assert keys.index(f"{SOUTH}/Estación Sur.json") < keys.index(
            "environment/air-quality/collection.json"
        )
        assert keys.index("environment/air-quality/collection.json") < keys.index(
            "environment/catalog.json"
        )
        assert keys.index("boundaries/README.md") < keys.index("boundaries/collection.json")

    def test_the_input_documents_are_not_changed(self) -> None:
        documents = golden_documents()
        before = copy.deepcopy(documents)

        plan_catalog(documents, golden_documentation())

        assert documents == before

    def test_a_missing_profile_uri_gets_the_newest_bundled_profile(self) -> None:
        documents = golden_documents()
        del documents["environment/catalog.json"]["stac_extensions"]

        content = _puts(plan_catalog(documents, golden_documentation()))[
            "environment/catalog.json"
        ].content

        assert json.loads(content)["stac_extensions"] == [profile_uri(newest_profile_version())]


class TestManagedDeletes:
    PRIOR = (
        "catalog.json",
        "removed/collection.json",
        "removed/README.md",
        "removed/AGENTS.md",
        "removed/item-1/item-1.json",
    )

    def test_a_removed_collection_listed_as_managed_is_deleted(self) -> None:
        plan = _plan(prior_managed_keys=self.PRIOR)

        assert _deletes(plan) == [
            "removed/item-1/item-1.json",
            "removed/AGENTS.md",
            "removed/README.md",
            "removed/collection.json",
        ]

    def test_deletes_come_after_every_put(self) -> None:
        operations = _plan(prior_managed_keys=self.PRIOR).operations

        kinds = [isinstance(op, PutOperation) for op in operations]
        assert kinds == sorted(kinds, reverse=True)

    def test_keys_never_listed_are_not_deleted(self) -> None:
        assert _deletes(_plan()) == []

    def test_the_key_prefix_applies_to_puts_and_deletes(self) -> None:
        plan = _plan(prior_managed_keys=self.PRIOR, key_prefix="catalogs/demo/")

        assert sorted(_puts(plan)) == sorted(f"catalogs/demo/{k}" for k in golden_files())
        assert _deletes(plan) == [
            "catalogs/demo/removed/item-1/item-1.json",
            "catalogs/demo/removed/AGENTS.md",
            "catalogs/demo/removed/README.md",
            "catalogs/demo/removed/collection.json",
        ]

    def test_a_prior_key_that_is_not_catalog_metadata_is_refused(self) -> None:
        with pytest.raises(InvalidKeyError, match=r"boundaries/boundaries.parquet"):
            _plan(prior_managed_keys=["boundaries/boundaries.parquet"])


class TestPlainData:
    def test_the_same_input_gives_the_same_operations(self) -> None:
        assert _plan(prior_managed_keys=["old/collection.json"]) == _plan(
            prior_managed_keys=["old/collection.json"]
        )

    def test_the_plan_round_trips_through_plain_dicts(self) -> None:
        plan = _plan(prior_managed_keys=["old/collection.json"])

        data = dataclasses.asdict(plan)
        rebuilt = WritePlan(
            operations=tuple(
                PutOperation(**op) if "content" in op else DeleteOperation(**op)
                for op in data["operations"]
            ),
            managed_keys=data["managed_keys"],
        )

        assert rebuilt == plan
        assert data["operations"][-1] == {"key": "old/collection.json"}


class TestDirectoryAsset:
    def test_a_directory_asset_passes_through_without_a_checksum(self) -> None:
        documents = golden_documents()
        zarr = {
            "href": "./pm25.zarr/",
            "type": "application/vnd+zarr",
            "roles": ["data"],
            "file:size": 123456,
        }
        documents[f"{SOUTH}/Estación Sur.json"]["assets"]["pm25"] = zarr

        content = _puts(plan_catalog(documents, golden_documentation()))[
            f"{SOUTH}/Estación Sur.json"
        ].content

        assert json.loads(content)["assets"]["pm25"] == zarr


class TestBadInput:
    @pytest.mark.parametrize("key", ["/abs/catalog.json", "a/../catalog.json", "", "a//b.json"])
    def test_a_bad_document_key_is_refused(self, key: str) -> None:
        documents = golden_documents()
        documents[key] = documents["environment/catalog.json"]

        with pytest.raises(InvalidKeyError):
            plan_catalog(documents, golden_documentation())

    @pytest.mark.parametrize("prefix", ["/abs", "a/../b"])
    def test_a_bad_key_prefix_is_refused(self, prefix: str) -> None:
        with pytest.raises(InvalidKeyError):
            _plan(key_prefix=prefix)

    def test_a_child_without_a_title_is_refused(self) -> None:
        documents = golden_documents()
        del documents["boundaries/collection.json"]["title"]

        with pytest.raises(InvalidDocumentError, match=r"boundaries/collection.json"):
            plan_catalog(documents, golden_documentation())

    def test_a_catalog_without_its_readme_is_refused(self) -> None:
        documentation = golden_documentation()
        del documentation["environment/README.md"]

        with pytest.raises(InvalidDocumentError, match=r"environment/README.md"):
            plan_catalog(golden_documents(), documentation)

    def test_documentation_without_an_owner_is_refused(self) -> None:
        documentation = golden_documentation()
        documentation["ghost/README.md"] = "# Ghost\n"

        with pytest.raises(MissingOwnerError, match=r"ghost/README.md"):
            plan_catalog(golden_documents(), documentation)

    def test_a_document_of_the_wrong_kind_is_refused(self) -> None:
        documents = golden_documents()
        documents["environment/catalog.json"]["type"] = "Collection"

        with pytest.raises(InvalidDocumentError, match=r"environment/catalog.json"):
            plan_catalog(documents, golden_documentation())

    def test_stac_extensions_that_is_not_a_list_is_refused(self) -> None:
        documents = golden_documents()
        documents["environment/catalog.json"]["stac_extensions"] = "not-a-list"

        with pytest.raises(InvalidDocumentError, match=r"environment/catalog.json"):
            plan_catalog(documents, golden_documentation())

    def test_a_tree_without_a_root_catalog_is_refused(self) -> None:
        documents = golden_documents()
        del documents["catalog.json"]
        documentation = golden_documentation()
        del documentation["README.md"], documentation["AGENTS.md"]

        with pytest.raises(InvalidDocumentError, match=r"catalog.json"):
            plan_catalog(documents, documentation)

    def test_an_item_outside_a_collection_is_refused(self) -> None:
        documents = golden_documents()
        documents["environment/stray/stray.json"] = documents.pop(f"{SOUTH}/Estación Sur.json")

        with pytest.raises(InvalidDocumentError, match=r"environment/stray/stray.json"):
            plan_catalog(documents, golden_documentation())


class TestCustomSink:
    def test_a_custom_sink_receives_the_operations_in_plan_order(self) -> None:
        calls: list[tuple[str, str]] = []

        class RecordingSink:
            def put(self, key: str, content: bytes, media_type: str) -> None:
                calls.append(("put", key))

            def delete(self, key: str) -> None:
                calls.append(("delete", key))

        plan = _plan(prior_managed_keys=["old/collection.json"])
        apply_plan(plan, RecordingSink())

        assert calls == [
            ("put" if isinstance(op, PutOperation) else "delete", op.key) for op in plan.operations
        ]
        assert calls[-1] == ("delete", "old/collection.json")


def _links_of(plan: WritePlan, key: str) -> list[dict[str, Any]]:
    links: list[dict[str, Any]] = json.loads(_puts(plan)[key].content)["links"]
    return links


class TestReviewFixes:
    def test_keys_that_differ_only_by_case_are_refused(self) -> None:
        item = "environment/air-quality/station-north/station-north.json"

        with pytest.raises(InvalidKeyError, match=r"Station-North.json"):
            _plan(prior_managed_keys=[item.replace("station-north.json", "Station-North.json")])

    def test_a_prior_key_that_a_new_asset_references_is_refused(self) -> None:
        documents = golden_documents()
        documents["boundaries/collection.json"]["assets"]["style"] = {
            "href": "./style.json",
            "type": "application/json",
            "roles": ["style"],
        }

        with pytest.raises(InvalidKeyError, match=r"boundaries/style.json"):
            plan_catalog(
                documents, golden_documentation(), prior_managed_keys=["boundaries/style.json"]
            )

    def test_a_prior_key_that_matches_an_asset_except_for_case_is_refused(self) -> None:
        documents = golden_documents()
        documents["boundaries/collection.json"]["assets"]["style"] = {
            "href": "./style.json",
            "type": "application/json",
            "roles": ["style"],
        }

        with pytest.raises(InvalidKeyError, match=r"boundaries/Style.json"):
            plan_catalog(
                documents, golden_documentation(), prior_managed_keys=["boundaries/Style.json"]
            )

    @pytest.mark.parametrize("prior", [f"{SOUTH}/pm25.zarr/zarr.json", f"{SOUTH}/PM25.zarr/x.json"])
    def test_a_prior_key_inside_a_directory_asset_is_refused(self, prior: str) -> None:
        documents = golden_documents()
        documents[f"{SOUTH}/Estación Sur.json"]["assets"]["pm25"]["href"] = "./pm25.zarr/"

        with pytest.raises(InvalidKeyError, match=re.escape(repr(prior))):
            plan_catalog(documents, golden_documentation(), prior_managed_keys=[prior])

    @pytest.mark.parametrize(
        "key", ["versions.json", "boundaries/versions.json", "Versions.json", "a/VERSIONS.json"]
    )
    def test_a_versions_json_prior_key_is_refused(self, key: str) -> None:
        with pytest.raises(InvalidKeyError, match=re.escape(repr(key))):
            _plan(prior_managed_keys=[key])

    @pytest.mark.parametrize("name", ["versions.json", "Versions.json"])
    @pytest.mark.parametrize("prior", [True, False])
    def test_a_stac_document_under_a_versions_json_key_is_refused(
        self, name: str, *, prior: bool
    ) -> None:
        key = f"boundaries/{name}"
        documents = golden_documents()
        documents[key] = copy.deepcopy(documents[f"{SOUTH}/Estación Sur.json"])

        with pytest.raises(InvalidKeyError, match=re.escape(repr(key))):
            plan_catalog(documents, golden_documentation(), prior_managed_keys=[key] * prior)

    def test_absolute_structural_links_stay_in_place(self) -> None:
        documents = golden_documents()
        external = {
            "rel": "child",
            "href": "https://other.example/collection.json",
            "type": "application/json",
            "title": "Elsewhere",
        }
        via = documents["boundaries/collection.json"]["links"][1]
        documents["boundaries/collection.json"]["links"] = [external, via]

        links = _links_of(
            plan_catalog(documents, golden_documentation()), "boundaries/collection.json"
        )

        assert links[-2:] == [external, via]
        assert [link["rel"] for link in links] == [
            "root",
            "parent",
            "agents",
            "describedby",
            "child",
            "via",
        ]

    def test_a_describedby_link_to_another_markdown_file_stays(self) -> None:
        documents = golden_documents()
        dictionary = {"rel": "describedby", "href": "./data-dictionary.md", "type": "text/markdown"}
        documents["boundaries/collection.json"]["links"].append(dictionary)

        links = _links_of(
            plan_catalog(documents, golden_documentation()), "boundaries/collection.json"
        )

        assert links[-1] == dictionary
        assert [link["href"] for link in links if link["rel"] == "describedby"] == [
            "./README.md",
            "./data-dictionary.md",
        ]

    def test_a_nested_collection_is_refused(self) -> None:
        documents = golden_documents()
        documents["boundaries/inner/collection.json"] = copy.deepcopy(
            documents["boundaries/collection.json"]
        )
        documentation = golden_documentation()
        documentation["boundaries/inner/README.md"] = "# Inner\n"
        documentation["boundaries/inner/AGENTS.md"] = "# Inner\n"

        with pytest.raises(InvalidDocumentError, match=r"boundaries/inner/collection.json"):
            plan_catalog(documents, documentation)

    @pytest.mark.parametrize("prefix", ["/", "///", "a//b", "a\\b", "a/./b"])
    def test_a_prefix_with_an_empty_or_bad_segment_is_refused(self, prefix: str) -> None:
        with pytest.raises(InvalidKeyError):
            _plan(key_prefix=prefix)

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("links", {"rel": "child"}),
            ("links", ["not-a-link"]),
            ("links", [{"rel": [], "href": "x"}]),
            ("links", [{"rel": "via", "href": 3}]),
            ("assets", ["not-a-mapping"]),
            ("assets", {"data": "not-an-asset"}),
            ("assets", {"data": {"href": None}}),
        ],
    )
    def test_malformed_links_or_assets_are_refused(self, field: str, value: object) -> None:
        documents = golden_documents()
        documents["boundaries/collection.json"][field] = value

        with pytest.raises(InvalidDocumentError, match=r"boundaries/collection.json"):
            plan_catalog(documents, golden_documentation())


@pytest.fixture(params=["posix", "windows"])
def host(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Run a test as on POSIX, then as on a case-insensitive Windows host.

    Each case sets the host path type, so it means the same on every runner.
    Rashid's own tests patch the host the same way.
    """
    host_path = PureWindowsPath if request.param == "windows" else PurePosixPath
    monkeypatch.setattr(rashid_href, "_HOST_PATH", host_path)
    return str(request.param)


def _with_catalog(key: str) -> tuple[dict[str, Any], dict[str, str]]:
    """The golden input plus one more catalog at ``key``, with its documentation."""
    documents: dict[str, Any] = golden_documents()
    documents[key] = copy.deepcopy(documents["environment/catalog.json"])
    documentation = golden_documentation()
    directory = key.rpartition("/")[0]
    documentation[f"{directory}/README.md"] = "# Extra\n"
    documentation[f"{directory}/AGENTS.md"] = "# Extra\n"
    return documents, documentation


class TestRashidKeyRules:
    """Every key that Rashid's CatalogGraph.from_documents refuses is an InvalidKeyError."""

    @pytest.mark.parametrize(
        "key",
        ["a\\b/catalog.json", "/abs/catalog.json", "a/../b/catalog.json", "c//i/catalog.json"],
    )
    def test_a_key_that_is_not_a_relative_posix_path_is_refused(self, host: str, key: str) -> None:
        documents, documentation = _with_catalog("extra/catalog.json")
        documents[key] = documents.pop("extra/catalog.json")

        with pytest.raises(InvalidKeyError, match="relative POSIX path"):
            plan_catalog(documents, documentation)

    def test_a_second_spelling_of_one_key_is_refused(self, host: str) -> None:
        documents = golden_documents()
        documents["./catalog.json"] = documents["catalog.json"]

        with pytest.raises(InvalidKeyError, match="relative POSIX path"):
            plan_catalog(documents, golden_documentation())

    @pytest.mark.parametrize("key", ["C:/catalog.json", "C:x/catalog.json", "a:b/catalog.json"])
    def test_a_drive_key_is_refused_on_every_host(self, host: str, key: str) -> None:
        documents, documentation = _with_catalog(key)

        with pytest.raises(InvalidKeyError, match=re.escape(repr(key))):
            plan_catalog(documents, documentation)

    def test_a_drive_prior_key_is_refused_on_every_host(self, host: str) -> None:
        with pytest.raises(InvalidKeyError, match=r"'C:/old/collection.json'"):
            _plan(prior_managed_keys=["C:/old/collection.json"])

    @pytest.mark.parametrize("prefix", ["C:/catalogs", "C:"])
    def test_a_drive_prefix_is_refused_on_every_host(self, host: str, prefix: str) -> None:
        with pytest.raises(InvalidKeyError):
            _plan(key_prefix=prefix)

    def test_directories_that_differ_only_by_case_are_refused(self, host: str) -> None:
        documents, documentation = _with_catalog("Environment/extra/catalog.json")

        with pytest.raises(InvalidKeyError, match="'Environment' and 'environment'"):
            plan_catalog(documents, documentation)

    def test_documents_that_differ_only_by_case_are_refused(self, host: str) -> None:
        documents = golden_documents()
        item = documents["environment/air-quality/station-north/station-north.json"]
        documents["environment/air-quality/station-north/Station-North.json"] = item

        with pytest.raises(InvalidKeyError, match=r"Station-North.json"):
            plan_catalog(documents, golden_documentation())


class TestCarriedLinkFields:
    """A made link keeps the other fields of the input link with its rel and target."""

    def test_a_structural_link_keeps_auth_refs_and_its_title(self) -> None:
        documents = golden_documents()
        documents["catalog.json"]["links"] = [
            {
                "rel": "child",
                "href": "boundaries/collection.json",
                "auth:refs": ["oidc"],
                "title": "Boundaries by hand",
            }
        ]
        documents["boundaries/collection.json"]["links"].append(
            {"rel": "root", "href": "../catalog.json", "auth:refs": ["oidc"]}
        )

        plan = plan_catalog(documents, golden_documentation())

        [child] = [link for link in _links_of(plan, "catalog.json") if "boundaries" in link["href"]]
        assert child == {
            "rel": "child",
            "href": "./boundaries/collection.json",
            "auth:refs": ["oidc"],
            "title": "Boundaries by hand",
            "type": "application/json",
        }
        root = _links_of(plan, "boundaries/collection.json")[0]
        assert root == {
            "rel": "root",
            "href": "../catalog.json",
            "auth:refs": ["oidc"],
            "type": "application/json",
        }

    def test_a_parent_link_to_a_stale_target_gives_no_fields(self) -> None:
        documents = golden_documents()
        documents["environment/air-quality/collection.json"]["links"] = [
            {"rel": "parent", "href": "../../catalog.json", "auth:refs": ["oidc"]}
        ]

        links = _links_of(
            plan_catalog(documents, golden_documentation()),
            "environment/air-quality/collection.json",
        )

        assert links[1] == {"rel": "parent", "href": "../catalog.json", "type": "application/json"}


class TestManagedKeys:
    def test_managed_keys_are_the_sorted_root_relative_put_keys(self) -> None:
        plan = _plan(key_prefix="catalogs/demo", prior_managed_keys=["old/collection.json"])

        assert plan.managed_keys == tuple(sorted(golden_files()))

    def test_two_plans_round_trip_when_a_collection_directory_equals_the_prefix(self) -> None:
        """A valid key can start with the prefix, so the planner never refuses one."""
        documents = golden_documents()
        documents["roads/collection.json"] = documents.pop("boundaries/collection.json")
        documents["catalog.json"]["links"] = []
        documentation = {
            key.replace("boundaries/", "roads/"): text
            for key, text in golden_documentation().items()
        }
        first = plan_catalog(documents, documentation, key_prefix="roads")
        del documents["roads/collection.json"]
        smaller = {k: v for k, v in documentation.items() if not k.startswith("roads/")}

        second = plan_catalog(
            documents, smaller, key_prefix="roads", prior_managed_keys=first.managed_keys
        )

        assert "roads/collection.json" in first.managed_keys
        assert _deletes(second) == [
            "roads/roads/AGENTS.md",
            "roads/roads/README.md",
            "roads/roads/collection.json",
        ]


class TestSpecVersion:
    def test_a_document_without_a_profile_gets_the_given_version(self) -> None:
        documents = golden_documents()
        del documents["environment/catalog.json"]["stac_extensions"]

        plan = plan_catalog(documents, golden_documentation(), spec_version="v0.1.0")

        written = json.loads(_puts(plan)["environment/catalog.json"].content)
        assert written["stac_extensions"] == [profile_uri("v0.1.0")]

    def test_a_document_that_declares_a_profile_keeps_it(self) -> None:
        plan = _plan(spec_version="v0.1.0")

        assert _puts(plan)["catalog.json"].content == golden_files()["catalog.json"]

    @pytest.mark.parametrize("version", ["v9.9.9", "0.3.0", ""])
    def test_a_version_that_rashid_does_not_bundle_is_refused(self, version: str) -> None:
        with pytest.raises(CatalogWriteError, match=re.escape(repr(version))):
            _plan(spec_version=version)


def test_managed_keys_pass_back_when_an_asset_names_a_put_key() -> None:
    """A prior key that the new plan puts again is not a delete, so the asset check skips it."""
    documents = golden_documents()
    documents["boundaries/collection.json"]["assets"]["readme"] = {
        "href": "./README.md",
        "roles": ["metadata"],
    }
    first = plan_catalog(documents, golden_documentation())

    second = plan_catalog(documents, golden_documentation(), prior_managed_keys=first.managed_keys)

    assert second == first


BASE = "https://data.example.org/catalogs/demo"


class TestBaseUrl:
    def test_each_document_gets_an_absolute_self_link_first(self) -> None:
        plan = _plan(base_url=BASE)

        assert _links_of(plan, "catalog.json")[0] == {
            "rel": "self",
            "href": f"{BASE}/catalog.json",
            "type": "application/json",
        }
        assert _links_of(plan, f"{SOUTH}/Estación Sur.json")[0] == {
            "rel": "self",
            "href": f"{BASE}/environment/air-quality/Estaci%C3%B3n%20Sur/Estaci%C3%B3n%20Sur.json",
            "type": "application/geo+json",
        }

    def test_one_trailing_slash_of_the_base_is_dropped(self) -> None:
        assert _plan(base_url=f"{BASE}/") == _plan(base_url=BASE)

    def test_the_self_link_ignores_the_key_prefix(self) -> None:
        plan = _plan(base_url=BASE, key_prefix="other/prefix")

        content = _puts(plan)["other/prefix/boundaries/collection.json"].content
        assert json.loads(content)["links"][0]["href"] == f"{BASE}/boundaries/collection.json"

    @pytest.mark.parametrize(
        "href", ["./catalog.json", "https://old.example.org/catalog.json", "catalog.json"]
    )
    def test_an_input_self_link_is_replaced(self, href: str) -> None:
        documents = golden_documents()
        documents["catalog.json"]["links"].append({"rel": "self", "href": href, "x": 1})

        links = _links_of(
            plan_catalog(documents, golden_documentation(), base_url=BASE), "catalog.json"
        )

        assert [link for link in links if link["rel"] == "self"] == [
            {"rel": "self", "href": f"{BASE}/catalog.json", "type": "application/json"}
        ]

    def test_without_a_base_an_input_self_link_passes_through(self) -> None:
        documents = golden_documents()
        own = {"rel": "self", "href": "./catalog.json", "type": "application/json"}
        documents["catalog.json"]["links"].append(own)

        links = _links_of(plan_catalog(documents, golden_documentation()), "catalog.json")

        assert links[-1] == own

    @pytest.mark.parametrize(
        "base",
        [
            "catalogs/demo",
            "/catalogs/demo",
            "//data.example.org/x",
            "C:/catalogs",
            "https://data.example.org/x?v=1",
            "https://data.example.org/x#top",
            "https://data.example.org/x?",
            "",
            "https://user@/catalog",
            "https://:443/catalog",
            "https://user:secret@data.example.org/catalog",
        ],
    )
    def test_a_relative_base_or_one_with_a_query_or_fragment_is_refused(self, base: str) -> None:
        with pytest.raises(CatalogWriteError, match="base_url must be an absolute URL"):
            _plan(base_url=base)

    @pytest.mark.parametrize(
        ("base", "shown"),
        [
            ("https://user:secret@data.example.org/c", "'https://data.example.org/c'"),
            ("https://data.example.org/c?token=secret#x", "'https://data.example.org/c'"),
            ("catalogs/demo", "a value with no host"),
            ("https://user:secret@[bad/c", "an unparsable URL"),
            ("alice:secret@data.example.org/catalog", "a value with no host"),
            ("user:secret@host", "a value with no host"),
            ("https:///secret/c", "a value with no host"),
        ],
    )
    def test_the_error_shows_no_user_query_or_fragment(self, base: str, shown: str) -> None:
        with pytest.raises(CatalogWriteError) as raised:
            _plan(base_url=base)

        assert str(raised.value).endswith(shown)
        assert "secret" not in str(raised.value)


STYLE_KEY = "boundaries/styles/default.json"
STYLE = {"version": 8, "name": "Boundaries", "sources": {}, "layers": []}


def _styled() -> dict[str, Any]:
    documents: dict[str, Any] = golden_documents()
    documents["boundaries/collection.json"]["assets"]["style"] = {
        "href": "./styles/default.json",
        "type": "application/vnd.mapbox.style+json",
        "roles": ["style", "default"],
    }
    documents[STYLE_KEY] = copy.deepcopy(STYLE)
    return documents


class TestStyles:
    def test_a_style_that_a_collection_asset_names_is_put_before_everything(self) -> None:
        plan = plan_catalog(_styled(), golden_documentation())

        first = plan.operations[0]
        assert first == PutOperation(
            STYLE_KEY,
            (json.dumps(STYLE, indent=2) + "\n").encode(),
            "application/vnd.mapbox.style+json",
        )
        assert STYLE_KEY in plan.managed_keys

    def test_a_style_stays_out_of_the_structural_links(self) -> None:
        plan = plan_catalog(_styled(), golden_documentation())

        links = _links_of(plan, "boundaries/collection.json")
        assert [link["href"] for link in links if "styles" in link["href"]] == []
        assert json.loads(_puts(plan)[STYLE_KEY].content) == STYLE

    def test_a_json_key_that_no_style_asset_names_is_still_a_stac_item(self) -> None:
        documents = _styled()
        documents["boundaries/styles/other.json"] = copy.deepcopy(STYLE)

        with pytest.raises(InvalidDocumentError, match=r"boundaries/styles/other.json"):
            plan_catalog(documents, golden_documentation())

    def test_a_style_asset_of_an_item_does_not_make_a_style(self) -> None:
        documents = golden_documents()
        item = documents[f"{SOUTH}/Estación Sur.json"]
        item["assets"]["style"] = {"href": "./style.json", "roles": ["style"]}
        documents[f"{SOUTH}/style.json"] = copy.deepcopy(STYLE)

        with pytest.raises(InvalidDocumentError, match=r"style.json"):
            plan_catalog(documents, golden_documentation())

    @pytest.mark.parametrize("style", [[1, 2], "text", None, {"bad": float("nan")}])
    def test_a_style_that_is_not_a_json_object_is_refused(self, style: object) -> None:
        documents = _styled()
        documents[STYLE_KEY] = style

        with pytest.raises(InvalidDocumentError, match=re.escape(STYLE_KEY)):
            plan_catalog(documents, golden_documentation())

    def test_a_prior_style_that_the_new_documents_hold_is_a_put(self) -> None:
        plan = plan_catalog(_styled(), golden_documentation(), prior_managed_keys=[STYLE_KEY])

        assert STYLE_KEY in _puts(plan)
        assert _deletes(plan) == []

    def test_a_prior_style_that_no_asset_names_is_deleted(self) -> None:
        assert _deletes(_plan(prior_managed_keys=[STYLE_KEY])) == [STYLE_KEY]

    def test_a_prior_style_that_an_asset_names_without_its_content_is_refused(self) -> None:
        documents = _styled()
        del documents[STYLE_KEY]

        with pytest.raises(InvalidKeyError, match=re.escape(repr(STYLE_KEY))):
            plan_catalog(documents, golden_documentation(), prior_managed_keys=[STYLE_KEY])


def test_a_style_asset_without_an_href_is_refused_as_a_bad_asset() -> None:
    documents = _styled()
    del documents["boundaries/collection.json"]["assets"]["style"]["href"]

    with pytest.raises(InvalidDocumentError, match=r"boundaries/collection.json"):
        plan_catalog(documents, golden_documentation())


class TestStyleCollisions:
    @pytest.mark.parametrize("name", ["versions.json", "Versions.json"])
    def test_a_style_asset_that_names_a_versions_json_is_refused(self, name: str) -> None:
        documents = _styled()
        key = f"boundaries/{name}"
        documents["boundaries/collection.json"]["assets"]["style"]["href"] = f"./{name}"
        documents[key] = documents.pop(STYLE_KEY)

        with pytest.raises(InvalidKeyError, match=re.escape(repr(key))):
            plan_catalog(documents, golden_documentation())

    def test_a_style_asset_that_names_a_stac_item_is_refused(self) -> None:
        documents = golden_documents()
        item = "environment/air-quality/station-north/station-north.json"
        documents["environment/air-quality/collection.json"]["assets"]["style"] = {
            "href": "./station-north/station-north.json",
            "roles": ["style"],
        }

        with pytest.raises(InvalidDocumentError, match=re.escape(item)):
            plan_catalog(documents, golden_documentation())


BASE = "https://example.org/demo"


class TestAbsoluteAssetHrefs:
    """An asset href under ``base_url`` names the key that the self link encodes."""

    def _absolute_style(self, href: str = f"{BASE}/{STYLE_KEY}") -> dict[str, Any]:
        documents = _styled()
        documents["boundaries/collection.json"]["assets"]["style"]["href"] = href
        return documents

    def test_a_prior_style_named_by_an_absolute_href_without_content_is_refused(self) -> None:
        documents = self._absolute_style()
        del documents[STYLE_KEY]

        with pytest.raises(InvalidKeyError, match=re.escape(repr(STYLE_KEY))):
            plan_catalog(
                documents, golden_documentation(), base_url=BASE, prior_managed_keys=[STYLE_KEY]
            )

    @pytest.mark.parametrize(
        "href",
        [
            f"{BASE}/{STYLE_KEY}",
            f"HTTPS://EXAMPLE.org/demo/{STYLE_KEY}?v=2#x",
            f"https://example.org:443/demo/{STYLE_KEY}",
        ],
    )
    def test_a_style_named_by_an_absolute_href_with_content_is_a_put(self, href: str) -> None:
        plan = plan_catalog(
            self._absolute_style(href),
            golden_documentation(),
            base_url=BASE + "/",
            prior_managed_keys=[STYLE_KEY],
        )

        assert _puts(plan)[STYLE_KEY].media_type == "application/vnd.mapbox.style+json"
        assert _deletes(plan) == []

    def test_an_absolute_href_whose_first_segment_holds_a_colon_names_its_key(self) -> None:
        """A colon in the first segment of the path after the base is no scheme."""
        documents = _styled()
        collection = documents.pop("boundaries/collection.json")
        collection["id"] = "c0:"
        collection["assets"]["style"]["href"] = f"{BASE}/c0:/styles/default.json"
        documents["c0:/collection.json"] = collection
        documents["c0:/styles/default.json"] = documents.pop(STYLE_KEY)
        documentation = {
            k.replace("boundaries/", "c0:/"): v for k, v in golden_documentation().items()
        }

        plan = plan_catalog(documents, documentation, base_url=BASE)

        assert _puts(plan)["c0:/styles/default.json"].media_type == (
            "application/vnd.mapbox.style+json"
        )

    def test_an_item_asset_named_by_an_encoded_absolute_href_is_protected(self) -> None:
        documents = golden_documents()
        key = f"{SOUTH}/a b@c.json"
        href = f"{BASE}/{quote(key, safe='/@')}"
        documents[f"{SOUTH}/Estación Sur.json"]["assets"]["extra"] = {"href": href}

        with pytest.raises(InvalidKeyError, match=re.escape(repr(key))):
            plan_catalog(documents, golden_documentation(), base_url=BASE, prior_managed_keys=[key])

    @pytest.mark.parametrize(
        ("href", "base"),
        [
            (f"{BASE}/{STYLE_KEY}", None),
            (f"https://example.org/other/{STYLE_KEY}", BASE),
            (f"https://example.org/demo-2/{STYLE_KEY}", BASE),
            (f"https://cdn.example.org/demo/{STYLE_KEY}", BASE),
            (f"https://example.org:8443/demo/{STYLE_KEY}", BASE),
            (f"http://example.org/demo/{STYLE_KEY}", BASE),
            (f"{BASE}/../{STYLE_KEY}", BASE),
        ],
    )
    def test_an_absolute_href_outside_the_base_protects_nothing(
        self, href: str, base: str | None
    ) -> None:
        documents = self._absolute_style(href)
        del documents[STYLE_KEY]

        plan = plan_catalog(
            documents, golden_documentation(), base_url=base, prior_managed_keys=[STYLE_KEY]
        )

        assert _deletes(plan) == [STYLE_KEY]


class TestItemNamedLikeAContainer:
    """Rashid reads the type of a document, so an item may have the id ``catalog`` or ``collection``."""

    @pytest.mark.parametrize("item_id", ["catalog", "collection"])
    def test_an_item_with_a_container_name_is_an_item(self, item_id: str) -> None:
        documents = golden_documents()
        key = f"boundaries/{item_id}/{item_id}.json"
        documents[key] = copy.deepcopy(documents[f"{SOUTH}/Estación Sur.json"])
        documents[key]["id"] = item_id

        puts = _puts(plan_catalog(documents, golden_documentation()))

        item = json.loads(puts[key].content)
        assert puts[key].media_type == "application/geo+json"
        assert item["collection"] == "boundaries"
        assert [(link["rel"], link["href"]) for link in item["links"]] == [
            ("root", "../../catalog.json"),
            ("parent", "../collection.json"),
            ("collection", "../collection.json"),
        ]
        collection = json.loads(puts["boundaries/collection.json"].content)
        assert {"rel": "item", "href": f"./{item_id}/{item_id}.json"} in [
            {"rel": link["rel"], "href": link["href"]} for link in collection["links"]
        ]

    def test_a_style_asset_of_an_item_named_collection_names_no_style(self) -> None:
        documents = golden_documents()
        item = copy.deepcopy(documents[f"{SOUTH}/Estación Sur.json"])
        item["id"] = "collection"
        north = "environment/air-quality/station-north/station-north.json"
        item["assets"]["style"] = {"href": f"../../{north}", "roles": ["style"]}
        documents["boundaries/collection/collection.json"] = item

        puts = _puts(plan_catalog(documents, golden_documentation()))

        assert puts[north].media_type == "application/geo+json"
        assert puts["boundaries/collection/collection.json"].media_type == "application/geo+json"

    def test_an_item_does_not_own_documentation(self) -> None:
        documents = golden_documents()
        documents["boundaries/catalog/catalog.json"] = copy.deepcopy(
            documents[f"{SOUTH}/Estación Sur.json"]
        )
        documentation = {**golden_documentation(), "boundaries/catalog/README.md": "# x\n"}

        with pytest.raises(MissingOwnerError):
            plan_catalog(documents, documentation)
