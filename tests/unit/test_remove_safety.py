"""``rm`` deletes the named file, and nothing else that a user can miss."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.remove import remove_files, untracked_files
from portolan_core.constants import SIDECAR_PATTERNS

pytestmark = pytest.mark.unit

DIRECTORIES = st.sampled_from(["", "s=01/", "s=01/deep/", "s=02/", "it's [x]*/"])
NAMES = st.builds(
    str.__add__,
    st.sampled_from(["a", "b", "a.b", "notes"]),
    st.sampled_from(
        [".parquet", ".tif", ".shp", ".dbf", ".csv", ".xml", ".thumb.jpg", ".pmtiles", ".laz", ""]
    ),
)
FILES = st.sets(st.builds(str.__add__, DIRECTORIES, NAMES), min_size=1, max_size=12)


def _build(root: Path, files: set[str], items: dict[str, set[str]]) -> Path:
    """A collection with ``files``, and an item for each key of ``items`` that also names others."""
    collection = root / "c"
    (root / ".portolan").mkdir()
    (root / ".portolan" / "config.yaml").write_text("{}", encoding="utf-8")
    collection.mkdir()
    (collection / "collection.json").write_text(
        json.dumps({"type": "Collection", "id": "c", "links": [], "assets": {}}), encoding="utf-8"
    )
    for name in files:
        path = collection / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(name.encode())
    for name, others in items.items():
        path = collection / name
        hrefs = [
            path.name,
            *(Path(o).name for o in others if (collection / o).parent == path.parent),
        ]
        assets = {
            href: {"href": f"./{href}", "roles": ["metadata" if n else "data"]}
            for n, href in enumerate(dict.fromkeys(hrefs))
        }
        document = {"type": "Feature", "id": path.name, "assets": assets}
        path.with_name(f"item-{path.name}.json").write_text(json.dumps(document), encoding="utf-8")
    return collection


@given(data=st.data(), files=FILES, on_disk=st.booleans(), keep=st.booleans())
def test_rm_of_a_file_deletes_no_other_data(
    data: st.DataObject, files: set[str], on_disk: bool, keep: bool
) -> None:
    named = sorted(files)
    items = data.draw(
        st.dictionaries(st.sampled_from(named), st.sets(st.sampled_from(named)), max_size=4)
    )
    victim = data.draw(st.sampled_from(named))
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        collection = _build(root, files, items)
        target = collection / victim
        if not on_disk:
            target.unlink()
        before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file() and p.suffix != ".json"}
        documents = set(collection.rglob("item-*.json"))

        remove_files(paths=[target], catalog_root=root, keep=keep)

        stem = target.stem
        generated = {target.with_name(f"{stem}.thumb.jpg")}
        generated |= {
            target.with_name(f"{stem}{e}") for e in SIDECAR_PATTERNS.get(target.suffix, ())
        }
        lost = {path for path in before if not path.exists()}
        assert lost <= {target, *generated}
        assert (target in lost) is (on_disk and not keep)
        assert all(path.read_bytes() == before[path] for path in before.keys() - lost)
        own = target.with_name(f"item-{target.name}.json")
        assert {path for path in documents if not path.exists()} <= {own}
        if keep:
            assert lost == set()
            assert all(path.exists() for path in documents)


@given(files=FILES, link=st.sampled_from(["", "s=02/"]), inside=st.booleans())
@example({"s=01/a.parquet", "s=01/b.parquet"}, "s=02/", True)
def test_rm_of_a_symlink_touches_no_target(files: set[str], link: str, inside: bool) -> None:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        collection = _build(root, files, {})
        target = collection / sorted(files)[0]
        before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
        path = collection / f"{link}link.parquet"
        path.parent.mkdir(exist_ok=True)
        path.symlink_to(target if inside else target.parent)

        remove_files(paths=[path], catalog_root=root)

        assert not path.is_symlink()
        assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


@given(files=FILES)
def test_rm_of_a_directory_takes_what_is_below_it(files: set[str]) -> None:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        collection = _build(root, {*files, "s=01/a.parquet"}, {"s=01/a.parquet": set()})
        target = collection / "s=01"
        outside = {
            p: p.read_bytes()
            for p in root.rglob("*")
            if p.is_file() and not p.is_relative_to(target)
        }
        below = {p for p in target.rglob("*") if p.is_file()}
        untracked = set(untracked_files(target, root))

        previewed, _ = remove_files(paths=[target], catalog_root=root, dry_run=True)
        removed, _ = remove_files(paths=[target], catalog_root=root)

        assert set(previewed) == set(removed) == below
        assert not target.exists()
        assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == outside
        assert untracked == below - {target / "a.parquet", target / "item-a.parquet.json"}
