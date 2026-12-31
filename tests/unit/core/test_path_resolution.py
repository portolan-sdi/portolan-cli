"""One root resolution per run gives the paths and the item owners of a full resolution."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_core import stac_links
from portolan_core.run_state import RunState

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.name != "posix", reason="Windows always takes the full resolution"),
]

NAMES = ["a", "b", "a/a", "a/b", "b/a", "a/a/b"]
TARGETS = ["a", "b", "../a", "../b", ".", "..", "missing", "a/a", "{root}/a", "{root}/../out", "/"]
# A tree entry is a directory (""), a file ("file"), or a symlink to the given target.
TREES = st.dictionaries(
    st.sampled_from(NAMES), st.sampled_from(["", "", "file", *TARGETS]), max_size=6
)
PATHS = [*NAMES, ".", "a/../b", "a/../../out/x", "missing/a", "a/b/missing", "../out/x", "a\x00b"]


def _plant(root: Path, tree: dict[str, str]) -> None:
    """Build ``tree`` in an empty root, without an entry below a file or a symlink."""
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    for name, kind in sorted(tree.items()):
        path = root / name
        if path.parent.is_symlink() or not path.parent.is_dir():
            continue
        if kind == "":
            path.mkdir()
        elif kind == "file":
            path.write_text("x", encoding="utf-8")
        else:
            path.symlink_to(kind.format(root=root))


def _outcome(resolve: object, *args: object) -> object:
    assert callable(resolve)
    try:
        return resolve(*args)
    except (OSError, RuntimeError, ValueError) as error:
        return type(error)


@given(before=TREES, after=TREES)
@example(before={"a": "", "a/b": "file"}, after={"b": "", "b/a": "file", "a": "b"})
@example(before={"a": "b", "b": "a"}, after={"a": "a"})
@example(before={"a": "{root}/../out"}, after={"a": ""})
def test_a_path_resolves_as_the_full_resolution_does(
    before: dict[str, str], after: dict[str, str], tmp_path_factory: pytest.TempPathFactory
) -> None:
    """The run state keeps no result, so a path that becomes a symlink resolves to its new target."""
    root = tmp_path_factory.mktemp("tree") / "root"
    _plant(root, before)
    physical = root.resolve()
    for tree in (before, after):
        _plant(root, tree)
        for name in PATHS:
            path = root / name
            expected = _outcome(path.resolve)
            assert _outcome(stac_links.resolve_below, physical, path) == expected
            inside = isinstance(expected, Path) and expected.is_relative_to(physical)
            assert stac_links.contained_path(root, path) == (expected if inside else None)


def _catalog(root: Path, items: list[str], hrefs: list[str]) -> None:
    root.mkdir(parents=True)
    links = [{"rel": "child", "href": f"./{name}/collection.json"} for name in ("c", "d")]
    _write(root / "catalog.json", {"type": "Catalog", "id": "root", "links": links})
    for name in ("c", "d"):
        linked = [{"rel": "item", "href": href} for href in hrefs]
        _write(root / name / "collection.json", {"type": "Collection", "id": name, "links": linked})
    for item in items:
        _write(root / item, _item(Path(item).stem))


def _item(item_id: str) -> dict[str, object]:
    return {
        "type": "Feature",
        "stac_version": "1.1.0",
        "id": item_id,
        "geometry": None,
        "properties": {},
        "links": [],
        "assets": {"data": {"href": f"./{item_id}.tif"}},
    }


def _write(path: Path, document: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document), encoding="utf-8")


ITEMS = ["c/one/x.json", "c/two/y.json", "d/one/z.json"]
ITEM_HREFS = [
    "./one/x.json",
    "./two/y.json",
    "../c/one/x.json",
    "../c/two/y.json",
    "./link/x.json",
    "./link/z.json",
    "./%6Fne/x.json",
    "./missing.json",
]
LINKS = st.dictionaries(
    st.sampled_from(["c/link", "d/link", "c/two/y.json", "d/one", "c/one/x.tif"]),
    st.sampled_from(["one", "two", "../c/one", "../d/one", "../../out", "../one/x.json", "."]),
    max_size=3,
)


def _symlink(root: Path, links: dict[str, str]) -> None:
    for name, target in links.items():
        path = root / name
        if path.is_symlink() or path.is_file():
            path.unlink()
        elif path.is_dir():
            shutil.rmtree(path)
        path.symlink_to(target)


def _owners(root: Path) -> dict[str, Any]:
    state = RunState.open(root)
    asked = [root / name for name in [*ITEMS, "c/link/x.json", "d/link/z.json"]]
    return {
        "items": state.owned_item_paths(),
        "assets": {
            file: [item.path for item in items]
            for file, items in stac_links.owned_asset_index(state.owned_item_paths())[0].items()
        },
        "collections": [_outcome(state.item_collections, path) for path in asked],
        "links": [
            stac_links.owned_item_links(root / name / "collection.json", within=root)
            for name in ("c", "d")
        ],
    }


@given(
    hrefs=st.lists(st.sampled_from(ITEM_HREFS), min_size=1, max_size=4, unique=True),
    links=LINKS,
    later=LINKS,
    alias=st.booleans(),
)
@example(hrefs=["./one/x.json"], links={"d/one": "../c/one"}, later={}, alias=False)
@example(hrefs=["./link/x.json"], links={}, later={"c/link": "one"}, alias=True)
@example(hrefs=["./two/y.json"], links={"c/two/y.json": "../one/x.json"}, later={}, alias=False)
@example(hrefs=["./one/x.json"], links={"c/one/x.tif": "../two/y.tif"}, later={}, alias=False)
def test_the_owners_equal_those_of_the_full_resolution(
    hrefs: list[str],
    links: dict[str, str],
    later: dict[str, str],
    alias: bool,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """Symlinks below the root, and a symlink as the root, give the same item owners."""
    home = tmp_path_factory.mktemp("owners")
    _catalog(home / "real", ITEMS, hrefs)
    root = home / "real"
    if alias:
        root = home / "alias"
        root.symlink_to("real")
    for change in (links, later):
        _symlink(root, change)
        short = _owners(root)
        assert [file.resolve() for file in short["assets"]] == list(short["assets"])
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(stac_links, "_is_plain_below", lambda _root, _path: False)
            assert short == _owners(root)


def _count_ownership_resolves(root: Path, patch: pytest.MonkeyPatch) -> tuple[int, int]:
    """The owned items of a run, and the full resolutions that every owner lookup needs."""
    calls = 0
    original = Path.resolve

    def counted(self: Path, strict: bool = False) -> Path:
        nonlocal calls
        calls += 1
        return original(self, strict)

    patch.setattr(Path, "resolve", counted)
    state = RunState.open(root)
    owned = state.owned_item_paths()
    for item in owned:
        assert state.item_collections(item) == {root / "c", root / "d"}
    patch.undo()
    return len(owned), calls


def test_the_resolutions_of_an_ownership_pass_do_not_grow_with_the_items(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results = []
    for size in (2, 12):
        root = tmp_path.resolve() / f"n{size}"
        names = [f"c/i{index}/i{index}.json" for index in range(size)]
        _catalog(root, names, [f"../{name}" for name in names])
        results.append(_count_ownership_resolves(root, monkeypatch))

    assert [owned for owned, _ in results] == [2, 12]
    assert results[0][1] == results[1][1]


def test_invalidate_does_not_look_at_the_entries_of_other_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each write invalidates one file, so a search of all entries makes an add quadratic."""
    compared = 0
    original = Path.__eq__

    def counted(self: Path, other: object) -> bool:
        nonlocal compared
        compared += 1
        return original(self, other)

    results = []
    for size in (2, 40):
        state = RunState.open(tmp_path)
        files = [tmp_path / f"{size}-{index}" for index in range(size)]
        for file in files:
            file.write_text("x", encoding="utf-8")
            assert state.memo("text", file, Path.read_text) == "x"
        compared = 0
        monkeypatch.setattr(Path, "__eq__", counted)
        state.invalidate(files[0])
        monkeypatch.undo()
        results.append(compared)
        assert state.memo("text", files[0], lambda _path: "again") == "again"
        assert state.memo("text", files[1], lambda _path: "again") == "x"

    assert results[0] == results[1]
