"""Round-trip properties of the catalog writer over generated catalogs.

Each property compares two write paths, or a write path with its own result.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote

import obstore
import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from obstore.store import MemoryStore
from rashid_core.api import STRUCTURAL_RELS, is_absolute_href, resolve_local_href

from portolan_cli.validation.fixers import FIXERS
from portolan_core import writer
from tests.integration.core.test_writer_apply import _tree
from tests.property.test_writer_invariance import (
    BASE,
    PCHAR,
    Documents,
    Publication,
    _container,
    assume_keys_fit_this_host,
    catalogs,
    publications,
)

pytestmark = pytest.mark.unit

Objects = dict[str, tuple[bytes, dict[str, Any]]]
# Objects that the writer never manages. Each must stay as it is.
FOREIGN = {"versions.json": b"{}", "c0/data.parquet": b"PAR1"}


def _subset(draw: st.DrawFn, pub: Publication) -> Publication:
    """``pub`` without some collections, items, and styles. A style asset may outlive its file."""
    documents = copy.deepcopy(pub.documents)
    documentation = dict(pub.documentation)
    for key, node in pub.documents.items():
        if key not in documents:
            continue
        directory = key.rsplit("/", 1)[0] + "/"
        if node.get("type") == "Collection" and not draw(st.booleans()):
            for gone in [k for k in documents if k.startswith(directory)]:
                del documents[gone]
            for gone in [k for k in documentation if k.startswith(directory)]:
                del documentation[gone]
        elif node.get("type") == "Feature" and not draw(st.booleans()):
            del documents[key]
        elif "style" in node.get("assets", {}) and not draw(st.booleans()):
            del documents[f"{directory}styles/default.json"]
            if draw(st.booleans()):
                del documents[key]["assets"]["style"]
    return pub._replace(documents=documents, documentation=documentation)


@st.composite
def histories(draw: st.DrawFn) -> tuple[Publication, Publication]:
    """Two publications A and B of one catalog, each a random part of it."""
    universe = draw(publications())
    return _subset(draw, universe), _subset(draw, universe)


def _plan(pub: Publication, prior: tuple[str, ...] = ()) -> writer.WritePlan:
    return writer.plan_catalog(
        pub.documents,
        pub.documentation,
        prior_managed_keys=prior,
        key_prefix=pub.key_prefix,
        base_url=pub.base_url,
    )


def _asset_keys(pub: Publication) -> set[str]:
    """The root-relative keys that the asset hrefs of ``pub`` name, computed apart from the writer."""
    keys = set()
    for key, node in pub.documents.items():
        for asset in node.get("assets", {}).values():
            href = asset["href"]
            target: PurePosixPath | None
            if pub.base_url is not None and href.startswith(pub.base_url + "/"):
                target = PurePosixPath(unquote(href[len(pub.base_url) + 1 :]))
            else:
                target = resolve_local_href(key, href)
            if target is not None:
                keys.add(target.as_posix())
    return keys


def _stale_assets(a: writer.WritePlan, fresh: writer.WritePlan, b: Publication) -> set[str]:
    """Keys that plan A put, plan B does not put, and an asset of B names."""
    folded = {key.casefold() for key in _asset_keys(b)}
    return {k for k in set(a.managed_keys) - set(fresh.managed_keys) if k.casefold() in folded}


def _full(prefix: str, key: str) -> str:
    return f"{prefix}/{key}" if prefix else key


def _objects(store: MemoryStore) -> Objects:
    paths = sorted(meta["path"] for batch in obstore.list(store) for meta in batch)
    found: Objects = {}
    for path in paths:
        result = obstore.get(store, path)
        found[path] = (bytes(result.bytes()), dict(result.attributes))
    return found


def _colon_style() -> tuple[Publication, Publication]:
    """The shrunk failure: a style under ``base_url`` in a directory whose name holds a colon."""
    a = Publication(
        {"catalog.json": _container("Catalog", "root", "Root")},
        {"README.md": "# r\n", "AGENTS.md": "# a\n"},
        "",
        BASE,
    )
    collection = _container("Collection", "c0:", "Zero")
    collection["assets"]["style"] = {"href": f"{BASE}/c0:/styles/default.json", "roles": ["style"]}
    documents = {
        **a.documents,
        "c0:/collection.json": collection,
        "c0:/styles/default.json": {"version": 8, "layers": []},
    }
    documentation = {**a.documentation, "c0:/README.md": "# r\n", "c0:/AGENTS.md": "# a\n"}
    return a, a._replace(documents=documents, documentation=documentation)


@given(history=histories())
@example(history=_colon_style())
def test_a_replan_from_managed_keys_leaves_no_orphan_and_loses_nothing(
    history: tuple[Publication, Publication],
) -> None:
    """Plan A, then plan B with the managed keys of A, gives the store of B alone.

    Objects that the writer never managed stay. No delete names an asset of B.
    """
    a, b = history
    plan_a, fresh = _plan(a), _plan(b)
    if _stale_assets(plan_a, fresh, b):
        with pytest.raises(writer.InvalidKeyError):
            _plan(b, plan_a.managed_keys)
        return
    plan_b = _plan(b, plan_a.managed_keys)
    deleted = {op.key for op in plan_b.operations if isinstance(op, writer.DeleteOperation)}
    assert not deleted & {_full(b.key_prefix, key) for key in _asset_keys(b)}

    store = MemoryStore()
    for key, content in FOREIGN.items():
        obstore.put(store, _full(b.key_prefix, key), content)
    writer.apply_plan(plan_a, writer.ObstoreSink(store))
    writer.apply_plan(plan_b, writer.ObstoreSink(store))
    alone = MemoryStore()
    writer.apply_plan(fresh, writer.ObstoreSink(alone))

    expected = {path: body for path, (body, _) in _objects(alone).items()}
    expected |= {_full(b.key_prefix, key): content for key, content in FOREIGN.items()}
    assert {path: body for path, (body, _) in _objects(store).items()} == expected


def _empty_directories(root: Path) -> list[str]:
    return [
        Path(path).relative_to(root).as_posix()
        for path, dirs, files in os.walk(root)
        if not dirs and not files and Path(path) != root
    ]


@given(history=histories())
def test_a_replan_on_a_local_folder_gives_the_tree_of_the_new_catalog_alone(
    history: tuple[Publication, Publication],
) -> None:
    """On POSIX, plan A then plan B on a folder gives the files of B alone and no empty directory."""
    a, b = history
    plan_a, fresh = _plan(a), _plan(b)
    if _stale_assets(plan_a, fresh, b):
        return
    plan_b = _plan(b, plan_a.managed_keys)
    assume_keys_fit_this_host(plan_a, plan_b, fresh)
    with tempfile.TemporaryDirectory() as tmp:
        both, alone = Path(tmp, "both"), Path(tmp, "alone")
        writer.apply_plan(plan_a, writer.LocalSink(both))
        writer.apply_plan(plan_b, writer.LocalSink(both))
        writer.apply_plan(fresh, writer.LocalSink(alone))
        assert _tree(both) == _tree(alone)
        # A host without dir_fd keeps empty directories by design.
        if writer._SAFE_WALK:
            assert _empty_directories(both) == []


@given(
    history=histories(),
    attributes=st.one_of(st.none(), st.just({"Cache-Control": "max-age=60"})),
)
def test_the_sync_and_the_async_apply_give_equal_objects(
    history: tuple[Publication, Publication], attributes: dict[str, str] | None
) -> None:
    """``apply_plan`` and ``apply_plan_async`` give the same objects and attributes for any plan."""
    a, b = history
    plan_a, fresh = _plan(a), _plan(b)
    plan_b = fresh if _stale_assets(plan_a, fresh, b) else _plan(b, plan_a.managed_keys)
    sync_store, async_store = MemoryStore(), MemoryStore()
    for plan in (plan_a, plan_b):
        writer.apply_plan(plan, writer.ObstoreSink(sync_store, attributes))
        asyncio.run(writer.apply_plan_async(plan, writer.ObstoreSink(async_store, attributes)))
    assert _objects(sync_store) == _objects(async_store)


@given(catalog=catalogs())
def test_the_links_fixer_changes_no_file_that_the_writer_wrote(
    catalog: tuple[Documents, dict[str, str]],
) -> None:
    """The links fixer of ``check --fix`` is a no-op on a tree that the writer wrote.

    Without ``base_url``, because the fixer drops each ``self`` link by design.
    """
    plan = writer.plan_catalog(*catalog)
    assume_keys_fit_this_host(plan)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        writer.apply_plan(plan, writer.LocalSink(root))
        before = _tree(root)
        results = FIXERS["links"](root, False)
        assert [(str(r.file_path), r.message) for r in results] == []
        assert _tree(root) == before


@given(pub=publications())
def test_each_structural_href_resolves_to_a_put_key(pub: Publication) -> None:
    """Each relative link that the writer makes resolves to a put key.

    A pchar-only target gives no percent escape. A made root link keeps the input fields.
    """
    plan = _plan(pub)
    managed = set(plan.managed_keys)
    rels = {*STRUCTURAL_RELS, "agents", "describedby"}
    for op in plan.operations:
        assert isinstance(op, writer.PutOperation)
        key = op.key.removeprefix(f"{pub.key_prefix}/") if pub.key_prefix else op.key
        if not key.endswith(".json") or key.endswith("default.json"):
            continue
        links = json.loads(op.content)["links"]
        given = [link for link in pub.documents[key]["links"] if link["rel"] == "root"]
        if given:
            # The made root link keeps the title and auth:refs of the input root link.
            root = [link for link in links if link["rel"] == "root"]
            assert root == [{**given[0], "href": root[0]["href"], "type": "application/json"}]
        for link in links:
            if link["rel"] not in rels or is_absolute_href(link["href"]):
                continue
            target = resolve_local_href(key, link["href"])
            assert target is not None, (key, link)
            assert target.as_posix() in managed, (key, link)
            if all(set(part) <= set(PCHAR) for part in target.parts):
                assert "%" not in link["href"], (key, link)
