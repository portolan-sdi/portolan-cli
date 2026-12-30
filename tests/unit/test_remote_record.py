"""The record of the last remote state decides which side of a document is newer."""

from __future__ import annotations

import itertools
import json
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.sync.remote_record import (
    RemoteRecord,
    changed_side,
    document_digest,
    merge_root_catalog,
    merge_root_index,
    without_dead_links,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

STEPS = st.lists(
    st.tuples(st.sampled_from("ab"), st.sampled_from(["edit", "push", "pull"])), max_size=25
)


@given(steps=STEPS)
def test_no_sequence_of_two_writers_loses_an_edit(steps: list[tuple[str, str]]) -> None:
    """Each edit is published, kept in replaced/, still local, or edited again by its writer."""
    texts = (str(number) for number in itertools.count())
    remote = next(texts)
    local = dict.fromkeys("ab", remote)
    seen = dict.fromkeys("ab", remote)
    published = {remote}
    edits: set[str] = set()
    kept: set[str] = set()
    edited_again: set[str] = set()
    for writer, step in steps:
        side = changed_side(local[writer], remote, seen[writer])
        if step == "edit":
            edited_again.add(local[writer])
            local[writer] = next(texts)
            edits.add(local[writer])
        elif step == "push" and side == "local":
            # Nobody published since this writer last looked.
            assert remote == seen[writer]
            remote = seen[writer] = local[writer]
            published.add(remote)
        elif step == "pull" and side in {"remote", "both"}:
            if side == "both":
                kept.add(local[writer])
            local[writer] = seen[writer] = remote
    assert edits <= published | kept | edited_again | set(local.values())


@given(local=st.text(max_size=2), remote=st.text(max_size=2), seen=st.text(max_size=2))
def test_sides_are_symmetric(local: str, remote: str, seen: str) -> None:
    swapped = {"local": "remote", "remote": "local"}
    side = changed_side(local, remote, seen)
    assert changed_side(remote, local, seen) == swapped.get(side, side)
    assert (side == "same") == (local == remote)
    assert changed_side(local, remote, None) in {"same", "unknown"}


def test_record_keeps_the_entries_of_another_collection(tmp_path: Path) -> None:
    first, second = (RemoteRecord(tmp_path, "s3://bucket/cat") for _ in range(2))
    first.save({"a/README.md": "1"})
    second.save({"b/README.md": "2"})
    after = RemoteRecord(tmp_path, "s3://bucket/cat/")
    assert (after.get("a/README.md"), after.get("b/README.md")) == ("1", "2")
    assert RemoteRecord(tmp_path, "s3://other/cat").get("a/README.md") is None
    assert RemoteRecord(tmp_path, "s3://bucket/cat", "http://staging").get("a/README.md") is None


@pytest.mark.parametrize("content", ["", "{", "[]", '{"documents": null}', '{"documents": [1]}'])
def test_unreadable_record_counts_as_no_record(tmp_path: Path, content: str) -> None:
    record = RemoteRecord(tmp_path, "s3://bucket/cat")
    record.save({"README.md": "1"})
    next((tmp_path / ".portolan" / "remotes").glob("*.json")).write_text(content)
    assert RemoteRecord(tmp_path, "s3://bucket/cat").get("README.md") is None


def catalog_json(title: str, children: set[str]) -> bytes:
    links: list[dict[str, Any]] = [{"rel": "root", "href": "./catalog.json"}]
    links += [{"rel": "child", "href": f"./{name}/collection.json"} for name in sorted(children)]
    return json.dumps({"type": "Catalog", "title": title, "links": links}).encode()


NAMES = st.sets(st.sampled_from("abcd"))
TITLES = st.sampled_from(["old", "new", "other"])


@given(ours=NAMES, theirs=NAMES, local=TITLES, remote=TITLES, seen=TITLES)
def test_root_catalog_keeps_the_child_links_of_both_and_the_newer_text(
    ours: set[str], theirs: set[str], local: str, remote: str, seen: str
) -> None:
    left, right = catalog_json(local, ours), catalog_json(remote, theirs)
    base = document_digest("catalog.json", catalog_json(seen, set()))
    merged = json.loads(merge_root_catalog(left, right, base))
    children = [link["href"] for link in merged["links"] if link["rel"] == "child"]
    assert sorted(children) == [f"./{name}/collection.json" for name in sorted(ours | theirs)]
    assert merged["title"] == (remote if local == seen else local)


@pytest.mark.parametrize(
    ("collection", "selected"),
    [
        ("col", {"./col/collection.json"}),
        ("col/sub", {"./col/catalog%2ejson", "./col/sub/collection.json"}),
    ],
)
@pytest.mark.parametrize("remote_parent", [False, True])
def test_single_collection_root_publishes_only_selected_children(
    collection: str, selected: set[str], remote_parent: bool
) -> None:
    root = {"rel": "root", "href": "./catalog.json"}
    children = {
        "./col/collection.json",
        "./col/catalog%2ejson",
        "./col/sub/collection.json",
        "./col/other/collection.json",
        "./other/collection.json",
    }
    held = {"./other/collection.json"}
    if remote_parent:
        held.add("./col/collection.json")
    local = {"links": [root, *[{"rel": "child", "href": href} for href in sorted(children)]]}
    remote = {"links": [root, *[{"rel": "child", "href": href} for href in sorted(held)]]}
    result = json.loads(
        without_dead_links(json.dumps(local).encode(), json.dumps(remote).encode(), collection)
    )
    assert root in result["links"]
    assert {link["href"] for link in result["links"] if link["rel"] == "child"} == selected | held


@pytest.mark.parametrize("remote_newer", [False, True])
def test_scoped_root_merge_keeps_one_local_child_and_its_attributes(remote_newer: bool) -> None:
    local_child = {"rel": "child", "href": "./other/collection.json", "title": "Local item"}
    remote_child = {"rel": "child", "href": "./other/collection%2ejson", "title": "Remote item"}
    selected = {"rel": "child", "href": "./selected/collection.json"}
    local = json.dumps({"title": "Local", "links": [local_child, selected]}).encode()
    remote = json.dumps({"title": "Remote", "links": [remote_child]}).encode()
    scoped = without_dead_links(local, remote, "selected")
    seen = document_digest("catalog.json", local if remote_newer else remote)
    merged = json.loads(merge_root_catalog(scoped, remote, seen))
    expected = [remote_child, selected] if remote_newer else [local_child, selected]
    assert merged["links"] == expected


@pytest.mark.parametrize(
    "prefix", ["https://example.org/", "s3://bucket/", "file:///outside/", "/outside/", "../"]
)
def test_root_merge_preserves_distinct_nonlocal_href_spellings(prefix: str) -> None:
    local_child = {"rel": "child", "href": f"{prefix}other/collection.json"}
    remote_child = {"rel": "child", "href": f"{prefix}other/collection%2ejson"}
    local = json.dumps({"links": [local_child]}).encode()
    remote = json.dumps({"links": [remote_child]}).encode()
    scoped = without_dead_links(local, remote, "selected")
    assert json.loads(scoped)["links"] == []
    merged = json.loads(merge_root_catalog(local, remote, None))
    assert merged["links"] == [local_child, remote_child]


ENTRIES = st.dictionaries(
    st.sampled_from("abc"),
    st.builds(
        lambda number, day: {"updated": f"2026-01-0{day}", "current_version": f"1.0.{number}"},
        st.integers(0, 2),
        st.integers(1, 5),
    ),
)


@given(ours=ENTRIES, theirs=ENTRIES)
def test_root_index_keeps_the_newer_entry_of_each_collection(
    ours: dict[str, Any], theirs: dict[str, Any]
) -> None:
    local, remote = (json.dumps({"collections": side}).encode() for side in (ours, theirs))
    merged = merge_root_index(local, remote)
    entries = json.loads(merged)["collections"]
    assert set(entries) == set(ours) | set(theirs)
    for name, entry in entries.items():
        dates = [side[name]["updated"] for side in (ours, theirs) if name in side]
        versions = {side[name]["current_version"] for side in (ours, theirs) if name in side}
        assert entry in (ours.get(name), theirs.get(name))
        if len(versions) == 2:
            assert entry["updated"] == max(dates)
    # A second push of either side has nothing to add.
    assert merge_root_index(merged, merged) == merged
    assert merge_root_index(remote, merged) == merged


def test_record_counts_what_a_stopped_push_sent_until_the_next_save(tmp_path: Path) -> None:
    RemoteRecord(tmp_path, "s3://b/c").save({"README.md": "old"})
    for digest in ("first", "second"):
        RemoteRecord(tmp_path, "s3://b/c").begin({"README.md": digest})
    record = RemoteRecord(tmp_path, "s3://b/c")
    assert [record.get("README.md", d) for d in ("first", "second", "other")] == [
        "first",
        "second",
        "old",
    ]
    record.save({"README.md": "second"})
    assert record.get("README.md", "first") == "second"


@pytest.mark.parametrize(
    ("server", "clean"),
    [
        ("https://reader:password@example.org:9000", "https://example.org:9000"),
        ("https://reader@example.org:9000", "https://example.org:9000"),
        ("https://reader:password<x@example.org:9000", "https://example.org:9000"),
        ("https://reader:password@example.org:9000?token=x'private", "https://example.org:9000"),
        ("https://reader:password`x@example.org:9000", "https://example.org:9000"),
        ("https://reader:password'x@example.org:9000?token=private", "https://example.org:9000"),
        ("reader:password@example.org:9000?token=private", "example.org:9000"),
        (
            "reader:password@example.org:9000?token=private&next=https://example.test",
            "example.org:9000",
        ),
        ("http://reader:password@[example.org:9000?token=x'private", "http://[example.org:9000"),
    ],
)
def test_record_omits_endpoint_credentials(tmp_path: Path, server: str, clean: str) -> None:
    record = RemoteRecord(tmp_path, "s3://bucket/cat", server)
    record.save({"README.md": "old"})
    (path,) = (tmp_path / ".portolan" / "remotes").glob("*.json")
    assert json.loads(path.read_text())["remote"] == f"s3://bucket/cat {clean}"
    assert RemoteRecord(tmp_path, "s3://bucket/cat", clean).get("README.md") == "old"


def test_record_distinguishes_literal_prefixes(tmp_path: Path) -> None:
    urls = ["s3://bucket/catalog&key=one", "s3://bucket/catalog&key=two"]
    for url, digest in zip(urls, ("one", "two"), strict=True):
        RemoteRecord(tmp_path, url, "https://example.org").save({"README.md": digest})
    assert [
        RemoteRecord(tmp_path, url, "https://example.org").get("README.md") for url in urls
    ] == ["one", "two"]


@pytest.mark.parametrize("scheme", ["http", "https"])
def test_record_http_url_keeps_identity_when_credentials_rotate(
    tmp_path: Path, scheme: str
) -> None:
    remote = f"{scheme}://reader:password@example.org/catalog?token=x'private&user=alice&view=one%2fother"
    RemoteRecord(tmp_path, remote).save({"README.md": "old"})
    (path,) = (tmp_path / ".portolan/remotes").glob("*.json")
    clean = f"{scheme}://example.org/catalog?view=one%2fother"
    assert json.loads(path.read_text())["remote"] == clean
    rotated = f"{scheme}://other:changed@example.org/catalog?view=one%2fother&token=new&user=bob"
    assert RemoteRecord(tmp_path, rotated).get("README.md") == "old"
    assert (
        RemoteRecord(tmp_path, clean.replace("view=one%2fother", "view=two")).get("README.md")
        is None
    )


def test_record_removes_credentials_from_nested_http_query(tmp_path: Path) -> None:
    remote = "https://example.org/catalog?next=https%3A%2F%2Fhost%2Fdata%3Ftoken%3DSECRET&view=one"
    RemoteRecord(tmp_path, remote).save({"README.md": "old"})
    (path,) = (tmp_path / ".portolan/remotes").glob("*.json")
    assert "SECRET" not in path.read_text()
    assert "view=one" in path.read_text()


def test_record_removes_repeatedly_encoded_nested_credentials(tmp_path: Path) -> None:
    from urllib.parse import unquote

    remote = "https://example.org/catalog?next=https%253A%252F%252Fhost%252Fdata%253Ftoken%253D%2553%2545%2543%2552%2545%2554"
    RemoteRecord(tmp_path, remote).save({"README.md": "old"})
    (path,) = (tmp_path / ".portolan/remotes").glob("*.json")
    assert "SECRET" not in unquote(unquote(path.read_text()))
