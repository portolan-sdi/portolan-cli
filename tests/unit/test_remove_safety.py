"""``rm`` deletes the named file, and nothing else that a user can miss."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.cli import cli
from portolan_cli.remove import remove_files, remove_path, untracked_files
from portolan_core.constants import SIDECAR_PATTERNS

pytestmark = pytest.mark.unit

DIRECTORIES = st.sampled_from(["", "s=01/", "s=01/deep/", "s=02/", "it's [x]/"])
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
        _write_item(collection, path.with_name(f"item-{path.name}.json"), assets)
    return collection


def _write_item(collection: Path, path: Path, assets: dict[str, Any]) -> None:
    """Write an item that the collection links to."""
    document = {"type": "Feature", "stac_version": "1.1.0", "id": path.stem, "assets": assets}
    path.write_text(json.dumps(document), encoding="utf-8")
    stac = json.loads((collection / "collection.json").read_text(encoding="utf-8"))
    href = f"./{path.relative_to(collection).as_posix()}"
    stac["links"].append({"rel": "item", "href": href})
    (collection / "collection.json").write_text(json.dumps(stac), encoding="utf-8")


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
        provider = target.with_name("provider.json")
        provider.write_text(
            json.dumps(
                {
                    "type": "Feature",
                    "stac_version": "1.1.0",
                    "id": "provider",
                    "bbox": [0, 0, 0, 0],
                    "geometry": {"type": "Point", "coordinates": [0, 0]},
                    "properties": {"datetime": "2020-01-01T00:00:00Z"},
                    "assets": {"data": {"href": target.name, "roles": ["data"]}},
                    "links": [{"rel": "collection", "href": str(collection / "collection.json")}],
                }
            ),
            encoding="utf-8",
        )
        shipped = provider.read_bytes()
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
        assert provider.read_bytes() == shipped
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
        # The collection loses the link to the item.
        del outside[collection / "collection.json"]
        below = {p for p in target.rglob("*") if p.is_file()}
        untracked = set(untracked_files(target, root))

        previewed, _ = remove_files(paths=[target], catalog_root=root, dry_run=True)
        removed, _ = remove_files(paths=[target], catalog_root=root)

        assert set(previewed) == set(removed) == below
        assert not target.exists()
        after = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
        assert b"item-a" not in after.pop(collection / "collection.json")
        assert after == outside
        assert untracked == below - {target / "a.parquet", target / "item-a.parquet.json"}


def _track(root: Path, *names: str) -> None:
    assets = {name: {"href": f"c/{name}", "sha256": "0" * 64, "size_bytes": 1} for name in names}
    version = {
        "version": "1.0.0",
        "created": "2020-01-01T00:00:00Z",
        "breaking": False,
        "assets": assets,
        "changes": list(names),
    }
    document = {"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]}
    (root / "c" / "versions.json").write_text(json.dumps(document), encoding="utf-8")


@pytest.mark.parametrize("keep", [True, False])
def test_rm_of_a_missing_file_keeps_the_sidecar_of_another(tmp_path: Path, keep: bool) -> None:
    collection = _build(tmp_path, {"a.shp", "a.tif", "a.xml"}, {"a.tif": {"a.xml"}})
    _track(tmp_path, "a.shp", "a.tif", "a.xml")
    (collection / "a.shp").unlink()

    remove_files(paths=[collection / "a.shp"], catalog_root=tmp_path, keep=keep)

    versions = json.loads((collection / "versions.json").read_text(encoding="utf-8"))
    assert set(versions["versions"][-1]["assets"]) == {"a.tif", "a.xml"}
    item = json.loads((collection / "item-a.tif.json").read_text(encoding="utf-8"))
    assert set(item["assets"]) == {"a.tif", "a.xml"}


def test_rm_of_the_root_takes_only_collections(tmp_path: Path) -> None:
    collection = _build(tmp_path, {"a.parquet", "notes"}, {"a.parquet": set()})
    names = (".git/HEAD", "scripts/build.py", "LICENSE", "tools/build.py")
    kept = [tmp_path / name for name in names]
    for path in kept:
        path.parent.mkdir(exist_ok=True)
        path.write_text("x", encoding="utf-8")
    nested = tmp_path / "tools" / "sample"
    nested.mkdir()
    (nested / "collection.json").write_text("{}", encoding="utf-8")

    result = remove_path(tmp_path, catalog_root=tmp_path, force=True)

    assert all(path.is_file() for path in kept)
    assert not collection.exists()
    assert not nested.exists()
    assert result.untracked == [collection / "notes"]


def test_a_directory_outside_the_catalog_is_not_reported(tmp_path: Path) -> None:
    root = tmp_path / "catalog"
    root.mkdir()
    _build(root, {"a.parquet"}, {})
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "x").write_text("x", encoding="utf-8")

    assert untracked_files(outside, root) == []


def test_an_item_goes_when_its_only_data_is_a_link_of_another(tmp_path: Path) -> None:
    collection = _build(tmp_path, {"a.parquet", "real"}, {"a.parquet": set()})
    (collection / "b.parquet").symlink_to(collection / "real")
    for name, hrefs in {"a": ["a", "b"], "b": ["b"]}.items():
        assets = {h: {"href": f"./{h}.parquet", "roles": ["data"]} for h in hrefs}
        _write_item(collection, collection / f"{name}.json", assets)

    remove_files(paths=[collection / "a.parquet"], catalog_root=tmp_path)

    assert not (collection / "a.json").exists()
    assert (collection / "b.json").exists()


@pytest.mark.parametrize(
    ("name", "text"),
    [("versions.json", "{"), ("versions.json", "[]"), ("collection.json", "[]")],
)
@pytest.mark.parametrize("option", ["--force", "--dry-run", None])
def test_a_broken_document_gives_no_traceback(
    tmp_path: Path, name: str, text: str, option: str | None
) -> None:
    collection = _build(tmp_path, {"a.parquet"}, {})
    (collection / name).write_text(text, encoding="utf-8")

    result = CliRunner().invoke(
        cli,
        [
            "rm",
            "--json",
            *([option] if option else []),
            "--portolan-dir",
            str(tmp_path),
            str(collection),
        ],
    )

    envelope = json.loads(result.stdout)
    if option is None:
        assert envelope["errors"][0]["type"] == "SafetyError"
