"""`portolan push` uploads every published file whose remote object is stale, and no other file."""

from __future__ import annotations

import asyncio
import hashlib
import json
from typing import TYPE_CHECKING, Any

import obstore as obs
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from portolan_cli.sync.push import (
    PushAllResult,
    PushConflictError,
    PushResult,
    push_all_collections,
    push_async,
)
from portolan_core.errors import LinkOutsideCatalogError
from tests.memory_remote import memory_remote, record_puts, stored_json, stored_keys

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from obstore.store import MemoryStore

pytestmark = pytest.mark.unit

REMOTE = "s3://bucket/catalog"
DATA = b"PAR1 data"


def write_json(path: Path, document: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")


def edit_json(path: Path, **fields: Any) -> None:
    write_json(path, {**json.loads(path.read_text(encoding="utf-8")), **fields})


def write_versions(root: Path, *snapshots: dict[str, bytes]) -> None:
    """Write roads/versions.json with one version per snapshot of root-relative files."""
    versions = [
        {
            "version": f"1.0.{number}",
            "created": "2026-01-01T00:00:00+00:00",
            "breaking": False,
            "changes": sorted(assets),
            "assets": {
                href.removeprefix("roads/"): {
                    "sha256": hashlib.sha256(content).hexdigest(),
                    "size_bytes": len(content),
                    "href": href,
                }
                for href, content in assets.items()
            },
        }
        for number, assets in enumerate(snapshots)
    ]
    write_json(
        root / "roads" / "versions.json",
        {
            "spec_version": "1.0.0",
            "current_version": versions[-1]["version"],
            "versions": versions,
        },
    )


DOCUMENTS = [
    "roads/collection.json",
    "roads/north/north.json",
    "roads/README.md",
    "roads/AGENTS.md",
    "roads/styles/default.json",
    "roads/thumbnail.png",
    "catalog.json",
    "README.md",
    "AGENTS.md",
]


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    """A catalog with one collection that holds an item, a style, a thumbnail, and side files."""
    return write_catalog(tmp_path / "catalog")


def write_catalog(root: Path) -> Path:
    (root / ".portolan").mkdir(parents=True)
    (root / ".portolan" / "config.yaml").write_text("version: 1\n")
    write_json(
        root / "catalog.json",
        {
            "type": "Catalog",
            "id": "c",
            "description": "old",
            "links": [{"rel": "child", "href": "./roads/collection.json"}],
        },
    )
    (root / "README.md").write_text("root old", encoding="utf-8")
    (root / "AGENTS.md").write_text("root agents old", encoding="utf-8")
    write_json(root / "versions.json", {"collections": {"roads": "1.0.0"}})
    roads = root / "roads"
    write_json(
        roads / "collection.json",
        {
            "type": "Collection",
            "id": "roads",
            "description": "old",
            "links": [{"rel": "item", "href": "./north/north.json"}],
            "assets": {
                "tiles": {"href": "./part=*/*.parquet"},
                "style": {"href": "./styles/default.json"},
                "thumbnail": {"href": "./thumbnail.png"},
            },
        },
    )
    write_json(
        roads / "north" / "north.json",
        {
            "type": "Feature",
            "id": "north",
            "properties": {"title": "old"},
            "assets": {"data": {"href": "./north.parquet"}},
        },
    )
    (roads / "north" / "north.parquet").write_bytes(DATA)
    write_json(roads / "styles" / "default.json", {"version": 8, "name": "old"})
    (roads / "thumbnail.png").write_bytes(b"png old")
    (roads / "README.md").write_text("roads old", encoding="utf-8")
    (roads / "AGENTS.md").write_text("agents old", encoding="utf-8")
    write_versions(root, {"roads/north/north.parquet": DATA})
    return root


def push_one(root: Path, **options: Any) -> PushResult:
    return asyncio.run(push_async(root, "roads", REMOTE, **options))


def push_all(root: Path, **options: Any) -> PushAllResult:
    return push_all_collections(root, REMOTE, **options)


def stored(store: MemoryStore, key: str) -> bytes:
    return bytes(obs.get(store, f"catalog/{key}").bytes())


PUSHES = pytest.mark.parametrize("push", [push_one, push_all], ids=["collection", "catalog"])


@PUSHES
@pytest.mark.parametrize("key", DOCUMENTS)
def test_metadata_only_push_uploads_exactly_the_edited_file(
    catalog: Path, push: Any, key: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with memory_remote() as store:
        assert push(catalog).success
        path = catalog / key
        path.write_bytes(path.read_bytes().replace(b"old", b"new"))
        puts = record_puts(monkeypatch)

        result = push(catalog)

        assert result.success
        assert puts == [f"catalog/{key}"]
        assert b"new" in stored(store, key)


@PUSHES
@pytest.mark.parametrize("force", [False, True], ids=["plain", "force"])
def test_push_with_no_local_edit_uploads_no_document(
    catalog: Path, push: Any, force: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    with memory_remote():
        push(catalog)
        puts = record_puts(monkeypatch)

        result = push(catalog, force=force)

    assert result.success
    # A force push always writes the collection manifest again.
    assert puts == (["catalog/roads/versions.json"] if force else [])
    uploaded = result.files_uploaded if push is push_one else result.total_files_uploaded
    assert uploaded == 0


def test_metadata_only_push_restores_a_deleted_document(catalog: Path) -> None:
    with memory_remote() as store:
        push_one(catalog)
        before = stored_keys(store)
        obs.delete(store, "catalog/roads/north/north.json")

        assert push_one(catalog).success

        assert stored_keys(store) == before


def test_metadata_only_push_resolves_the_partition_glob(catalog: Path) -> None:
    with memory_remote() as store:
        push_one(catalog)
        part = catalog / "roads" / "part=1" / "1.parquet"
        part.parent.mkdir()
        part.write_bytes(DATA)
        fields = {"partition:scheme": "hive", "partition:keys": [{"name": "part"}]}
        edit_json(catalog / "roads" / "collection.json", description="new", **fields)

        push_one(catalog)

        remote = stored_json(store, "catalog/roads/collection.json")
    assert remote["description"] == "new"
    assert remote["partition:glob"] == f"{REMOTE}/roads/part=*/*.parquet"


def test_root_catalog_with_merged_child_links_is_not_stale(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The remote keeps a child link of another writer, which the local catalog lacks."""
    other = {"rel": "child", "href": "./rivers/collection.json"}
    with memory_remote() as store:
        push_all(catalog)
        remote = stored_json(store, "catalog/catalog.json")
        remote["links"].append(other)
        body = json.dumps(remote, indent=2).encode()
        digest = hashlib.sha256(body).hexdigest()
        kind: Any = {"Content-Type": "application/json", "sha256": digest}
        obs.put(store, "catalog/catalog.json", body, attributes=kind)
        obs.put(store, "catalog/rivers/collection.json", b'{"type":"Collection","links":[]}')
        puts = record_puts(monkeypatch)

        push_all(catalog)
        assert puts == []

        edit_json(catalog / "catalog.json", description="new")
        push_all(catalog)

        assert puts == ["catalog/catalog.json"]
        merged = stored_json(store, "catalog/catalog.json")
        assert merged["description"] == "new"
        assert other in merged["links"]


def test_scoped_push_deduplicates_an_encoded_existing_root_child(catalog: Path) -> None:
    local_child = {"rel": "child", "href": "./other/collection.json", "title": "Local"}
    remote_child = {"rel": "child", "href": "./other/collection%2ejson", "title": "Remote"}
    with memory_remote() as store:
        push_one(catalog)
        remote = stored_json(store, "catalog/catalog.json")
        remote["links"].append(remote_child)
        obs.put(store, "catalog/catalog.json", json.dumps(remote).encode())
        obs.put(store, "catalog/other/collection.json", b'{"type":"Collection","links":[]}')
        local = json.loads((catalog / "catalog.json").read_text())
        edit_json(catalog / "catalog.json", description="new", links=[*local["links"], local_child])
        before = stored_keys(store)

        assert push_one(catalog).success

        merged = stored_json(store, "catalog/catalog.json")
        assert merged["description"] == "new"
        assert [link for link in merged["links"] if "other/" in link.get("href", "")] == [
            local_child
        ]
        assert stored_keys(store) == before


def test_metadata_only_push_sends_documents_before_what_names_them(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with memory_remote():
        push_one(catalog)
        for name in ("catalog.json", "roads/collection.json", "roads/north/north.json"):
            edit_json(catalog / name, extra="new")
        (catalog / "roads" / "README.md").write_text("new", encoding="utf-8")
        puts = record_puts(monkeypatch)

        push_one(catalog)

    assert puts == [
        "catalog/roads/north/north.json",
        "catalog/roads/collection.json",
        "catalog/catalog.json",
        "catalog/roads/README.md",
    ]


def add_group(root: Path) -> None:
    """Put a catalog with one item between the collection and the item."""
    roads = root / "roads"
    write_json(roads / "group" / "one" / "one.json", {"type": "Feature", "id": "one"})
    links = [{"rel": "item", "href": "./one/one.json"}]
    write_json(roads / "group" / "catalog.json", {"type": "Catalog", "id": "g", "links": links})
    links = [
        {"rel": "item", "href": "./north/north.json"},
        {"rel": "child", "href": "./group/catalog.json"},
    ]
    edit_json(roads / "collection.json", links=links)


@pytest.mark.parametrize("new_version", [False, True])
def test_catalog_that_groups_items_goes_live_before_the_collection(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, new_version: bool
) -> None:
    async def fail_group(key: str) -> None:
        if fail and key.endswith("group/catalog.json"):
            raise OSError("injected")

    with memory_remote() as store:
        push_one(catalog)
        add_group(catalog)
        if new_version:
            data = {"roads/north/north.parquet": DATA}
            write_versions(catalog, data, data)
        fail = True
        puts = record_puts(monkeypatch, before=fail_group)
        assert push_one(catalog).success is False
        assert "group" not in stored(store, "roads/collection.json").decode()

        fail = False
        puts.clear()
        assert push_one(catalog).success is True
    order = [
        puts.index(f"catalog/roads/{name}")
        for name in ("group/one/one.json", "group/catalog.json", "collection.json")
        if f"catalog/roads/{name}" in puts
    ]
    assert order == sorted(order)
    assert "catalog/roads/group/catalog.json" in puts


def test_failed_item_upload_fails_the_push_and_keeps_the_old_collection(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail_items(key: str) -> None:
        if key.endswith("north.json"):
            raise OSError("injected")

    with memory_remote() as store:
        push_one(catalog)
        edit_json(catalog / "roads" / "north" / "north.json", extra="new")
        edit_json(catalog / "roads" / "collection.json", description="new")
        record_puts(monkeypatch, before=fail_items)

        result = push_one(catalog)

        assert result.success is False
        assert "injected" in result.errors[0]
        assert stored_json(store, "catalog/roads/collection.json")["description"] == "old"


def test_unreadable_remote_object_is_uploaded(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A checkout that never saw the object cannot tell which side is newer."""
    real_get = obs.get_async

    async def deny(store: Any, key: str, **options: Any) -> Any:
        if key.endswith("roads/README.md"):
            raise PermissionError("403")
        return await real_get(store, key, **options)

    with memory_remote():
        push_one(catalog)
        monkeypatch.setattr(obs, "get_async", deny)
        for record in (catalog / ".portolan" / "remotes").glob("*.json"):
            record.unlink()
        puts = record_puts(monkeypatch)

        push_one(catalog)

    assert puts == ["catalog/roads/README.md"]


def test_new_version_uploads_only_the_stale_documents(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    new = DATA + b" more"
    with memory_remote():
        push_one(catalog)
        (catalog / "roads" / "north" / "north.parquet").write_bytes(new)
        write_versions(
            catalog, {"roads/north/north.parquet": DATA}, {"roads/north/north.parquet": new}
        )
        edit_json(catalog / "roads" / "north" / "north.json", extra="new")
        puts = record_puts(monkeypatch)

        result = push_one(catalog)

    assert result.versions_pushed == 1
    assert puts == [
        "catalog/roads/north/north.parquet",
        "catalog/roads/north/north.json",
        "catalog/roads/versions.json",
    ]


@settings(max_examples=40, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    edits=st.dictionaries(
        st.sampled_from(DOCUMENTS), st.sampled_from(["edit", "delete", "corrupt"]), max_size=6
    ),
    push=st.sampled_from([push_one, push_all]),
)
def test_push_converges_for_any_mix_of_stale_documents(
    tmp_path_factory: pytest.TempPathFactory, edits: dict[str, str], push: Any
) -> None:
    """One push sends each local edit, the next one sends none, and a forced one sends the rest.

    A document that only the remote changed can be the edit of another writer, so it stays.
    """
    root = write_catalog(tmp_path_factory.mktemp("push") / "catalog")
    with memory_remote() as store, pytest.MonkeyPatch.context() as patcher:
        assert push(root).success
        expected = {key: stored(store, key) for key in DOCUMENTS}
        changed = set()
        rewritten: dict[str, bytes] = {}
        for key, action in edits.items():
            if action == "edit":
                path = root / key
                path.write_bytes(path.read_bytes().replace(b"old", b"new"))
                expected[key] = expected[key].replace(b"old", b"new")
            elif action == "delete":
                obs.delete(store, f"catalog/{key}")
            elif key == "catalog.json":
                # Push adds the local child links to it, whichever side is newer.
                continue
            else:
                rewritten[key] = expected[key][::-1]
                obs.put(store, f"catalog/{key}", rewritten[key])
                continue
            changed.add(f"catalog/{key}")
        puts = record_puts(patcher)

        assert push(root).success
        assert set(puts) == changed
        assert {key: stored(store, key) for key in DOCUMENTS} == {**expected, **rewritten}

        puts.clear()
        assert push(root).success
        assert puts == []

        assert push(root, force=True).success
        assert {key: stored(store, key) for key in DOCUMENTS} == expected


def test_push_without_a_collection_json_fails(catalog: Path) -> None:
    with memory_remote():
        push_one(catalog)
        (catalog / "roads" / "collection.json").unlink()

        with pytest.raises(FileNotFoundError, match=r"collection\.json not found for 'roads'"):
            push_one(catalog)


@pytest.mark.parametrize("moment", ["before the first write", "during the last write"])
def test_metadata_only_push_detects_a_concurrent_version(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, moment: str
) -> None:
    """Another writer publishes a version after this push read the versions.json."""
    with memory_remote() as store:
        push_one(catalog)
        (catalog / "README.md").write_text("new", encoding="utf-8")

        def other_writer() -> None:
            obs.put(store, "catalog/roads/versions.json", b'{"versions": []}')

        real_get = obs.get_async

        async def get(target: Any, key: str, **options: Any) -> Any:
            if key == "catalog/roads/collection.json":
                other_writer()
            return await real_get(target, key, **options)

        async def write_during_put(_key: str) -> None:
            other_writer()

        early = moment == "before the first write"
        if early:
            monkeypatch.setattr(obs, "get_async", get)
        puts = record_puts(monkeypatch, before=None if early else write_during_put)

        with pytest.raises(PushConflictError, match="Remote changed during push"):
            push_one(catalog)

    assert puts == ([] if early else ["catalog/README.md"])


@PUSHES
@pytest.mark.parametrize("new_version", [False, True], ids=["same-version", "new-version"])
def test_failed_readme_upload_fails_the_push(
    catalog: Path, push: Any, new_version: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail_readme(key: str) -> None:
        if key == "catalog/roads/README.md":
            raise OSError("injected")

    with memory_remote() as store:
        push(catalog)
        (catalog / "roads" / "README.md").write_text("new", encoding="utf-8")
        (catalog / "README.md").write_text("new", encoding="utf-8")
        if new_version:
            assets = {"roads/north/north.parquet": DATA}
            write_versions(catalog, assets, assets)
        record_puts(monkeypatch, before=fail_readme)

        result = push(catalog)

        assert result.success is False
        errors = result.errors if push is push_one else result.collection_errors["roads"]
        assert [message for message in errors if "injected" in message] == errors != []
        assert len(stored_json(store, "catalog/roads/versions.json")["versions"]) == (
            2 if new_version else 1
        )
        # The collection is live, so the root files still upload.
        assert stored(store, "README.md") == b"new"


def test_root_comparison_keeps_the_concurrency_limit(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with memory_remote():
        push_all(catalog)
        active = peak = 0
        real_get = obs.get_async

        async def get(store: Any, key: str, **options: Any) -> Any:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.001)
            active -= 1
            return await real_get(store, key, **options)

        monkeypatch.setattr(obs, "get_async", get)
        push_all(catalog, workers=1, file_concurrency=1)

    assert peak == 1


@PUSHES
@pytest.mark.parametrize(
    "href",
    [
        # Shares its name with the versioned roads/tiles.parquet.
        "roads/extra/tiles.parquet",
        # Only the older version tracks it.
        "roads/old.png",
        # Looks like an item file, but no item directory of the collection holds it.
        "roads/north/legend/legend.json",
        "roads/roads.json",
    ],
)
def test_published_file_outside_the_current_version_uploads(
    catalog: Path, push: Any, href: str
) -> None:
    path = catalog / href
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"published")
    edit_json(
        catalog / "roads" / "collection.json",
        assets={"extra": {"href": f"./{href.removeprefix('roads/')}"}},
    )
    data = {"roads/north/north.parquet": DATA, "roads/tiles.parquet": b"tiles"}
    (catalog / "roads" / "tiles.parquet").write_bytes(b"tiles")
    write_versions(catalog, {**data, "roads/old.png": b"published"}, data)
    with memory_remote() as store:
        push(catalog)
        assert stored(store, href) == b"published"


def test_root_document_named_like_the_catalog_directory_uploads(tmp_path: Path) -> None:
    root = write_catalog(tmp_path / "legend")
    write_json(root / "legend.json", {"legend": []})
    edit_json(root / "catalog.json", assets={"legend": {"href": "./legend.json"}})
    with memory_remote() as store:
        push_all(root)
        assert json.loads(stored(store, "legend.json")) == {"legend": []}


def put_document(
    store: MemoryStore, root: Path, href: str, attributes: dict[str, str], content: bytes = b""
) -> None:
    """Store an object as another client wrote it, with the local bytes unless given others."""
    obs.put(store, f"catalog/{href}", content or (root / href).read_bytes(), attributes=attributes)


@PUSHES
def test_published_document_with_an_old_content_type_uploads_again(
    catalog: Path, push: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    with memory_remote() as store:
        push(catalog)
        put_document(store, catalog, "roads/README.md", {"Content-Type": "text/markdown"})
        put_document(
            store, catalog, "roads/styles/default.json", {"Content-Type": "application/json"}
        )
        with monkeypatch.context() as scoped:
            puts = record_puts(scoped)
            push(catalog)
        assert sorted(puts) == ["catalog/roads/README.md", "catalog/roads/styles/default.json"]
        types = {
            key: obs.get(store, f"catalog/roads/{key}").attributes["Content-Type"]
            for key in ("README.md", "styles/default.json")
        }
        assert types == {
            "README.md": "text/markdown; charset=utf-8",
            "styles/default.json": "application/vnd.mapbox.style+json",
        }
        puts = record_puts(monkeypatch)
        push(catalog)
        assert puts == []


@pytest.mark.parametrize("same_bytes", [True, False])
def test_object_without_a_digest_uploads_once_unless_another_writer_changed_it(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, same_bytes: bool
) -> None:
    """An older portolan recorded no digest."""
    content = (catalog / "roads" / "thumbnail.png").read_bytes()
    with memory_remote() as store:
        push_one(catalog)
        put_document(
            store,
            catalog,
            "roads/thumbnail.png",
            {"Content-Type": "image/png"},
            content if same_bytes else content[::-1],
        )
        puts = record_puts(monkeypatch)
        push_one(catalog)
        push_one(catalog)
    assert puts == (["catalog/roads/thumbnail.png"] if same_bytes else [])


def test_document_with_a_digest_is_not_downloaded(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    downloads: list[str] = []
    real_get = obs.get_async

    async def get(store: Any, key: str, **options: Any) -> Any:
        if not (options.get("options") or {}).get("head"):
            downloads.append(key)
        return await real_get(store, key, **options)

    with memory_remote():
        push_one(catalog)
        monkeypatch.setattr(obs, "get_async", get)
        push_one(catalog)
    assert sorted(downloads) == [
        "catalog/catalog.json",
        "catalog/roads/versions.json",
        "catalog/versions.json",
    ]


@PUSHES
@pytest.mark.parametrize("tracked", [False, True], ids=["readme", "tracked-readme"])
def test_dry_run_lists_each_document_that_the_push_sends(
    catalog: Path, push: Any, monkeypatch: pytest.MonkeyPatch, tracked: bool
) -> None:
    if tracked:
        readme = "roads/README.md"
        assets = {"roads/north/north.parquet": DATA, readme: (catalog / readme).read_bytes()}
        write_versions(catalog, assets)
    lines: list[str] = []
    push(catalog, dry_run=True, report=lambda _level, message: lines.append(message.strip()))
    names = [line.split()[-1] for line in lines if line]
    listed = [name for name in names if (catalog / name).is_file()]
    with memory_remote():
        puts = record_puts(monkeypatch)
        push(catalog)
    # The two manifests change with every push, so the dry run gives versions, not the file.
    sent = {key.removeprefix("catalog/") for key in puts if not key.endswith("versions.json")}
    assert sent <= set(listed)
    assert len(listed) == len(set(listed))


def test_dry_run_without_a_collection_json_returns_the_error(catalog: Path) -> None:
    (catalog / "roads" / "collection.json").unlink()
    assert "collection.json not found" in push_one(catalog, dry_run=True).errors[0]
    errors = push_all(catalog, dry_run=True).collection_errors
    assert "collection.json not found" in errors["roads"][0]


@PUSHES
@pytest.mark.parametrize("rel", ["README.md", "roads/README.md"])
def test_document_that_links_outside_the_catalog_stops_the_push(
    catalog: Path, tmp_path: Path, rel: str, push: Callable[[Path], object]
) -> None:
    outside = tmp_path / "private.md"
    outside.write_text("secret")
    (catalog / rel).unlink()
    (catalog / rel).symlink_to(outside)
    with memory_remote() as store:
        with pytest.raises(LinkOutsideCatalogError, match=rel):
            push(catalog)
        assert not stored_keys(store)


def test_null_asset_does_not_stop_the_push(catalog: Path) -> None:
    edit_json(catalog / "roads" / "collection.json", assets={"gone": None})
    with memory_remote() as store:
        assert push_one(catalog).success
        assert stored_json(store, "catalog/roads/collection.json")["assets"] == {"gone": None}


@pytest.mark.parametrize("dry_run", [False, True])
def test_link_to_a_file_outside_the_catalog_stops_the_push(
    catalog: Path, tmp_path: Path, dry_run: bool
) -> None:
    outside = tmp_path / "private.parquet"
    outside.write_bytes(DATA)
    link = catalog / "roads" / "north" / "north.parquet"
    link.unlink()
    link.symlink_to(outside)
    with memory_remote() as store:
        with pytest.raises(LinkOutsideCatalogError) as raised:
            push_one(catalog, dry_run=dry_run)
        assert "roads/north/north.parquet" in str(raised.value)
        assert str(outside) in str(raised.value)
        assert not stored_keys(store)


def test_link_inside_the_catalog_publishes_the_name_of_the_link(catalog: Path) -> None:
    link = catalog / "roads" / "north" / "north.parquet"
    link.rename(link.with_name("real.parquet"))
    link.symlink_to("real.parquet")
    with memory_remote() as store:
        assert push_one(catalog).success
        assert "catalog/roads/north/north.parquet" in stored_keys(store)
        assert "catalog/roads/north/real.parquet" not in stored_keys(store)


@PUSHES
def test_required_collection_document_cannot_resolve_to_control_file(
    catalog: Path, push: Callable[[Path], object]
) -> None:
    document = catalog / "roads/collection.json"
    private = catalog / ".portolan/collection.json"
    document.rename(private)
    document.symlink_to(private)
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match=r"roads/collection\.json"):
            push(catalog)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("canonical", [True, False])
def test_required_item_document_cannot_resolve_to_control_file(
    catalog: Path, push: Callable[[Path], object], canonical: bool
) -> None:
    item = catalog / "roads/north/north.json"
    if not canonical:
        rel = "north/other.json"
        edit_json(catalog / "roads/collection.json", links=[{"rel": "item", "href": rel}])
        item.rename(catalog / "roads" / rel)
        item = catalog / "roads" / rel
    private = catalog / ".portolan/item.json"
    item.rename(private)
    item.symlink_to(private)
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match=item.name):
            push(catalog)
        assert not stored_keys(store)


def test_catalog_push_uploads_a_versioned_root_readme_once(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rel = "README.md"
    readme = (catalog / rel).read_bytes()
    write_versions(catalog, {"roads/north/north.parquet": DATA, rel: readme})
    with memory_remote() as store:
        puts = record_puts(monkeypatch)
        assert push_all(catalog).success
        assert stored(store, rel) == readme
        assert puts.count(f"catalog/{rel}") == 1


def test_push_refuses_an_item_source_alias_to_a_manifest_asset(catalog: Path) -> None:
    alias = catalog / "roads/north/alias.json"
    alias.symlink_to("north.parquet")
    edit_json(
        catalog / "roads/collection.json", links=[{"rel": "item", "href": "north/alias.json"}]
    )
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match=r"alias\.json"):
            push_one(catalog)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("kind", ["excluded", "invalid", "missing", "missing-group"])
def test_push_refuses_unpublishable_required_link(
    catalog: Path, push: Callable[[Path], object], kind: str
) -> None:
    href = {
        "excluded": "north/private.log",
        "invalid": "north/invalid.json",
        "missing": "north/missing.json",
        "missing-group": "north/group/catalog.json",
    }[kind]
    path = catalog / "roads" / href
    if kind == "excluded":
        path.write_text('{"type":"Feature"}')
    if kind == "invalid":
        path.write_text('{"type":"Catalog"}')
    rel = "child" if kind == "missing-group" else "item"
    edit_json(catalog / "roads/collection.json", links=[{"rel": rel, "href": href}])
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match=path.name):
            push(catalog)
        assert not stored_keys(store)


def test_push_refuses_duplicate_href_with_different_checksums(catalog: Path) -> None:
    path = catalog / "roads/versions.json"
    manifest = json.loads(path.read_bytes())
    assets = manifest["versions"][-1]["assets"]
    entry = assets["north/north.parquet"]
    assets["contradiction"] = {**entry, "sha256": "0" * 64}
    # The last entry agrees with the file, so collapsing by href hides the contradiction.
    assets["last"] = entry
    write_json(path, manifest)
    with memory_remote() as store:
        with pytest.raises((PushConflictError, ValueError), match="Conflicting"):
            push_one(catalog)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("as_json", [False, True])
def test_cli_push_redacts_http_store_setup_errors(
    catalog: Path, push: Callable[[Path], object], as_json: bool
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    remote = "HTTPS://reader:password@example.org/catalog?token=secret-token"
    args = ["push", remote, "--catalog", str(catalog)]
    if push is push_one:
        args += ["-c", "roads"]
    if as_json:
        args.append("--json")
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1, result.output
    assert "reader" not in result.output
    assert "password" not in result.output
    assert "secret-token" not in result.output


@PUSHES
def test_push_redacts_http_upload_errors_and_logs(
    catalog: Path,
    push: Callable[[Path], Any],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    remote = "https://reader:password@example.org/catalog?token=secret-token"

    async def fail(*_args: Any, **_kwargs: Any) -> Any:
        logging.getLogger("test.push").warning("Upload failed at %s", remote)
        raise OSError(f"Upload failed at {remote}")

    with memory_remote():
        monkeypatch.setattr(obs, "put_async", fail)
        result: PushResult | PushAllResult
        if push is push_one:
            result = asyncio.run(push_async(catalog, "roads", remote))
        else:
            result = push_all_collections(catalog, remote)
    assert not result.success
    details = str(result) + caplog.text
    for secret in ("reader", "password", "secret-token"):
        assert secret not in details


@pytest.mark.parametrize("nested", [False, True])
def test_http_clone_uses_query_on_object_requests_and_keeps_child_links(
    catalog: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nested: bool
) -> None:
    import threading
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import urlsplit

    from click.testing import CliRunner

    from portolan_cli.cli import cli

    collection = "group/roads" if nested else "roads"
    child = "group/catalog.json" if nested else "roads/collection.json"
    if nested:
        (catalog / "group").mkdir()
        (catalog / "roads").rename(catalog / collection)
        manifest = catalog / collection / "versions.json"
        manifest.write_text(manifest.read_text().replace('"roads/', '"group/roads/'))
        write_json(catalog / "versions.json", {"collections": {collection: "1.0.0"}})
    edit_json(
        catalog / "catalog.json",
        links=[{"rel": "child", "href": f"{child}?token=secret-token"}],
    )
    requested: list[str] = []

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(tmp_path), **kwargs)

        def do_GET(self) -> None:
            requested.append(self.path)
            super().do_GET()

        def log_message(self, _format: str, *args: Any) -> None:
            pass

    real_store = obs.store.from_url

    def http_store(url: str, **kwargs: Any) -> Any:
        return real_store(url, client_options={"allow_http": True}, **kwargs)

    monkeypatch.setattr(obs.store, "from_url", http_store)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    target = tmp_path / "clone"
    try:
        base = f"http://127.0.0.1:{server.server_port}/catalog"
        remote = f"{base}?token=secret-token"
        if nested:
            write_json(
                catalog / "group/catalog.json",
                {
                    "type": "Catalog",
                    "links": [
                        {
                            "rel": "child",
                            "href": f"{base}/{collection}/collection.json?token=secret-token",
                        }
                    ],
                },
            )
        result = CliRunner().invoke(cli, ["clone", remote, str(target)])
        assert result.exit_code == 0, result.output
    finally:
        server.shutdown()
        thread.join()
        server.server_close()
    requests = [urlsplit(url) for url in requested]
    assert f"/catalog/{collection}/versions.json" in {url.path for url in requests}
    assert all(url.query == "token=secret-token" for url in requests)
    links = json.loads((target / "catalog.json").read_bytes())["links"]
    assert links == [{"rel": "child", "href": child}]
    if nested:
        links = json.loads((target / "group/catalog.json").read_bytes())["links"]
        assert links == [{"rel": "child", "href": "roads/collection.json"}]


@PUSHES
@pytest.mark.parametrize("remote_state", ["valid", "missing", "invalid"])
def test_missing_local_required_item_needs_valid_remote_copy(
    catalog: Path, push: Callable[[Path], Any], remote_state: str
) -> None:
    rel = "roads/north/north.json"
    with memory_remote() as store:
        push(catalog)
        (catalog / rel).unlink()
        edit_json(catalog / "roads/collection.json", description="new")
        if remote_state == "missing":
            obs.delete(store, f"catalog/{rel}")
        elif remote_state == "invalid":
            obs.put(store, f"catalog/{rel}", b'{"type":"Catalog"}')
        if remote_state == "valid":
            assert push(catalog).success
            assert stored_json(store, "catalog/roads/collection.json")["description"] == "new"
        else:
            with pytest.raises(PushConflictError, match=r"north\.json"):
                push(catalog)
            assert stored_json(store, "catalog/roads/collection.json")["description"] == "old"


def test_catalog_push_refuses_missing_child_before_publishing_parent(catalog: Path) -> None:
    edit_json(catalog / "catalog.json", links=[{"rel": "child", "href": "missing/collection.json"}])
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match=r"missing/collection\.json"):
            push_all(catalog)
        assert not stored_keys(store)


@pytest.mark.parametrize("assets", [[], {"bad": {}}, {"data": None}])
@PUSHES
def test_push_rejects_malformed_required_assets(catalog: Path, push: Any, assets: Any) -> None:
    edit_json(catalog / "roads/north/north.json", assets=assets)
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match="STAC assets"):
            push(catalog)
        assert not stored_keys(store)


@pytest.mark.parametrize("force", [False, True])
def test_retry_repairs_missing_remote_organizer(catalog: Path, force: bool) -> None:
    write_json(
        catalog / "catalog.json",
        {
            "type": "Catalog",
            "links": [{"rel": "child", "href": "group/catalog.json"}],
        },
    )
    write_json(
        catalog / "group/catalog.json",
        {
            "type": "Catalog",
            "links": [{"rel": "child", "href": "roads/collection.json"}],
        },
    )
    (catalog / "roads").rename(catalog / "group/roads")
    edit_json(catalog / "versions.json", collections={"group/roads": "1.0.0"})
    manifest = catalog / "group/roads/versions.json"
    data = json.loads(manifest.read_bytes())
    data["versions"][-1]["assets"]["north/north.parquet"]["href"] = (
        "group/roads/north/north.parquet"
    )
    write_json(manifest, data)
    with memory_remote() as store:
        obs.put(store, "catalog/catalog.json", (catalog / "catalog.json").read_bytes())
        assert push_all(catalog, force=force).success
        assert stored(store, "group/catalog.json") == (catalog / "group/catalog.json").read_bytes()


@pytest.mark.parametrize("entries", [None, [], "invalid"])
def test_push_accepts_null_and_rejects_malformed_remote_index(catalog: Path, entries: Any) -> None:
    with memory_remote() as store:
        assert push_all(catalog).success
        obs.put(store, "catalog/versions.json", json.dumps({"collections": entries}).encode())
        if entries is None:
            assert push_all(catalog).success
        else:
            with pytest.raises(PushConflictError, match=r"Invalid remote catalog versions\.json"):
                push_all(catalog)


@PUSHES
def test_first_push_publishes_empty_manifest(catalog: Path, push: Any) -> None:
    edit_json(catalog / "roads/versions.json", current_version=None, versions=[])
    with memory_remote() as store:
        assert push(catalog).success
        assert stored_json(store, "catalog/roads/versions.json")["versions"] == []


@pytest.mark.parametrize("contained", [True, False])
def test_push_checks_contained_absolute_child(catalog: Path, contained: bool) -> None:
    destination = REMOTE if contained else "s3://another/catalog"
    edit_json(
        catalog / "catalog.json",
        links=[
            {"rel": "child", "href": "roads/collection.json"},
            {"rel": "child", "href": f"{destination}/missing/collection.json"},
        ],
    )
    with memory_remote() as store:
        if contained:
            with pytest.raises(PushConflictError, match=r"missing/collection\.json"):
                push_all(catalog)
            assert not stored_keys(store)
        else:
            assert push_all(catalog).success
            assert {
                "rel": "child",
                "href": f"{destination}/missing/collection.json",
            } in stored_json(store, "catalog/catalog.json")["links"]


@PUSHES
@pytest.mark.parametrize("rel", ["roads/collection.json", "roads/north/north.json"])
def test_push_rejects_nonobject_required_document_before_drift(
    catalog: Path, push: Any, rel: str
) -> None:
    (catalog / rel).write_text("[]")
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match="STAC document must be a JSON object"):
            push(catalog)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("dry_run", [False, True])
def test_push_reports_asset_drift_before_invalid_asset_shape(
    catalog: Path, push: Any, dry_run: bool
) -> None:
    from portolan_core.errors import PushDriftError

    edit_json(catalog / "roads/north/north.json", assets=[])
    (catalog / "roads/north/north.parquet").write_bytes(b"changed local bytes")
    with memory_remote() as store:
        if dry_run and push is push_all:
            result = push(catalog, dry_run=True)
            assert not result.success
            assert isinstance(result.collection_exceptions["roads"], PushDriftError)
        else:
            with pytest.raises(PushDriftError, match=r"north\.parquet"):
                push(catalog, dry_run=dry_run)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    "manifest", [{}, {"spec_version": 1, "current_version": None, "versions": []}]
)
def test_first_push_rejects_malformed_empty_manifest(
    catalog: Path, push: Any, manifest: dict[str, Any], dry_run: bool
) -> None:
    write_json(catalog / "roads/versions.json", manifest)
    with memory_remote() as store:
        with pytest.raises((ValueError, PushConflictError), match=r"versions\.json"):
            push(catalog, dry_run=dry_run)
        assert not stored_keys(store)


@pytest.mark.parametrize("nested", [False, True])
def test_catalog_dry_run_validates_organizer_assets(catalog: Path, nested: bool) -> None:
    if nested:
        write_json(catalog / "group/catalog.json", {"type": "Catalog", "assets": []})
        (catalog / "roads").rename(catalog / "group/roads")
        manifest = catalog / "group/roads/versions.json"
        manifest.write_text(manifest.read_text().replace('"roads/', '"group/roads/'))
        edit_json(catalog / "catalog.json", links=[{"rel": "child", "href": "group/catalog.json"}])
    else:
        edit_json(catalog / "catalog.json", assets=[])
    with memory_remote() as store:
        with pytest.raises(PushConflictError, match="STAC assets"):
            push_all(catalog, dry_run=True)
        assert not stored_keys(store)


@PUSHES
@pytest.mark.parametrize("force", [False, True])
def test_no_list_allows_creation_and_unchanged_objects(
    catalog: Path, push: Any, monkeypatch: pytest.MonkeyPatch, force: bool
) -> None:
    from obstore.exceptions import PermissionDeniedError

    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionDeniedError("listing denied")

    with memory_remote() as store:
        monkeypatch.setattr(obs, "list", denied)
        assert push(catalog, force=force).success
        assert stored(store, "roads/README.md") == b"roads old"
        assert push(catalog, force=force).success


@pytest.mark.parametrize("scenario", ["missing", "equal", "race", "forbidden_head"])
def test_no_list_asset_creation_uses_condition_and_skips_equal_bytes(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    from obstore.exceptions import PermissionDeniedError

    with memory_remote() as store:
        key = "catalog/roads/north/north.parquet"
        if scenario == "equal":
            obs.put(store, key, DATA)
        real_put, real_get = obs.put_async, obs.get_async
        written = []

        def denied(*args: Any, **kwargs: Any) -> Any:
            raise PermissionDeniedError("listing denied")

        async def put(store: Any, path: str, *args: Any, **kwargs: Any) -> Any:
            if path == key:
                written.append(kwargs.get("mode"))
                if scenario == "race":
                    obs.put(store, key, b"other writer")
            return await real_put(store, path, *args, **kwargs)

        async def get(store: Any, path: str, **kwargs: Any) -> Any:
            if (
                scenario == "forbidden_head"
                and path == key
                and kwargs.get("options", {}).get("head")
            ):
                raise PermissionDeniedError("missing key without list permission")
            return await real_get(store, path, **kwargs)

        monkeypatch.setattr(obs, "list", denied)
        monkeypatch.setattr(obs, "put_async", put)
        monkeypatch.setattr(obs, "get_async", get)
        result = push_one(catalog, force=True)
        assert result.success == (scenario != "race")
        assert stored(store, "roads/north/north.parquet") == (
            b"other writer" if scenario == "race" else DATA
        )
        assert written == ([] if scenario == "equal" else ["create"])


@pytest.mark.parametrize("collection", [None, "roads", "roads/"])
def test_cli_dry_run_refuses_malformed_empty_manifest(
    catalog: Path, collection: str | None
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    write_json(catalog / "roads/versions.json", {})
    args = ["push", REMOTE, "--catalog", str(catalog), "--dry-run"]
    if collection is not None:
        args.extend(["-c", collection])
    with memory_remote() as store:
        result = CliRunner().invoke(cli, args)
        assert result.exit_code == 1, result.output
        assert "versions.json" in result.output
        assert not stored_keys(store)


def test_recovery_href_normalization_keeps_literal_object_store_prefix() -> None:
    from portolan_cli.sync.transport import _relative_document_hrefs

    base = "s3://bucket/catalog?token=literal"
    external = "s3://bucket/catalog/roads/other.json"
    document = {
        "links": [
            {"rel": "item", "href": f"{base}/roads/../roads/item.json"},
            {"rel": "style", "href": f"{base}/roads/style%23night.json"},
            {"rel": "style", "href": external},
            {"rel": "root", "href": f"{base}/"},
        ]
    }
    normalized = _relative_document_hrefs(document, "roads/collection.json", remote_url=base)
    assert [link["href"] for link in normalized["links"]] == [
        "item.json",
        "style%23night.json",
        external,
        f"{base}/",
    ]


def test_recovery_href_normalization_handles_windows_absolute_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pathlib import PureWindowsPath
    from typing import cast

    from portolan_cli.sync import transport

    class WindowsPath(PureWindowsPath):
        def resolve(self) -> WindowsPath:
            return self

    monkeypatch.setattr(transport, "Path", WindowsPath)
    root = cast("Path", WindowsPath("C:/catalog"))
    document = {
        "links": [
            {"rel": "item", "href": r"C:\catalog\roads\north\north.json"},
            {"rel": "style", "href": "C:/catalog/roads/my%20style.json"},
            {"rel": "style", "href": r"C:\outside\style.json"},
            {"rel": "style", "href": r"C:roads\style.json"},
        ]
    }
    normalized = transport._relative_document_hrefs(document, "roads/collection.json", root=root)
    assert [link["href"] for link in normalized["links"]] == [
        "north/north.json",
        "my%20style.json",
        r"C:\outside\style.json",
        r"C:roads\style.json",
    ]


def test_recovery_href_normalization_resolves_contained_file_uri(tmp_path: Path) -> None:
    from portolan_cli.sync.transport import _relative_document_hrefs

    root = tmp_path / "catalog"
    contained = (root / "roads/my style.json").as_uri()
    external = (tmp_path / "other.json").as_uri()
    document = {"links": [{"rel": "style", "href": href} for href in (contained, external)]}
    normalized = _relative_document_hrefs(document, "roads/collection.json", root=root)
    assert [link["href"] for link in normalized["links"]] == ["my%20style.json", external]


def test_recovery_href_normalization_preserves_undecodable_file_uri(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from urllib.request import url2pathname

    from portolan_cli.sync import transport

    root = tmp_path / "catalog"
    contained = (root / "roads/my style.json").as_uri()
    malformed = "file:///C:/invalid:drive.json"

    def decode(path: str) -> str:
        if path == "/C:/invalid:drive.json":
            raise OSError("Bad path")
        return url2pathname(path)

    monkeypatch.setattr(transport, "url2pathname", decode)
    document = {
        "links": [{"rel": "style", "href": href} for href in (malformed, contained)],
        "assets": {"external": {"href": malformed}, "style": {"href": contained}},
    }
    normalized = transport._relative_document_hrefs(document, "roads/collection.json", root=root)

    assert [link["href"] for link in normalized["links"]] == [malformed, "my%20style.json"]
    assert normalized["assets"] == {
        "external": {"href": malformed},
        "style": {"href": "my%20style.json"},
    }


def test_structural_source_diagnostic_uses_portable_href(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pathlib import PureWindowsPath
    from typing import cast

    from portolan_cli.sync import push

    root = cast("Path", PureWindowsPath("C:/catalog"))
    path = root / "roads/sub/versions.json"
    monkeypatch.setattr(push, "_source_path", lambda *_args, **_kwargs: path)
    with pytest.raises(PushConflictError, match=r"roads/sub/versions\.json"):
        push._required_source(root, path, "Feature")

    invalid = tmp_path / "invalid.json"
    invalid.write_text("invalid JSON")
    monkeypatch.setattr(push, "_required_source", lambda *_args, **_kwargs: invalid)
    monkeypatch.setattr(push, "_refuse_manifest_source", lambda *_args, **_kwargs: None)
    with pytest.raises(
        PushConflictError, match=r"Invalid required document roads/north/north\.json"
    ):
        push._local_required_document(root, root / "roads/north/north.json", "Feature", set(), [])
