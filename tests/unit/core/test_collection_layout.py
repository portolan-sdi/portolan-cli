"""Preflight uses directory ancestry and permits updates to legacy collections."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from portolan_core.errors import NestedCollectionError
from portolan_core.stac_links import require_flat_collections

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("existing", "targets", "refused"),
    [
        ([], ["col", "col/sub", "col-other"], True),
        (["col"], ["col", "col/sub"], True),
        (["col/sub"], ["col", "col/sub"], True),
        (["col", "col/sub"], ["col", "col/sub", "col/another"], True),
        (["theme/col"], ["theme/col-other", "theme/other"], False),
        (["col", "col/sub"], ["col", "col/sub"], False),
        (["col/sub"], ["."], True),
    ],
)
def test_only_new_overlapping_collections_are_refused(
    tmp_path: Path, existing: list[str], targets: list[str], refused: bool
) -> None:
    for key in existing:
        directory = tmp_path / key
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "collection.json").write_text("{}", encoding="utf-8")
    if refused:
        with pytest.raises(NestedCollectionError, match="collection"):
            require_flat_collections(tmp_path, targets)
    else:
        require_flat_collections(tmp_path, targets)


def test_target_cannot_escape_catalog_root(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="inside the catalog root"):
        require_flat_collections(tmp_path, ["../outside"])


def test_existing_outer_collection_suggests_an_outside_location(tmp_path: Path) -> None:
    outer = tmp_path / "col"
    outer.mkdir()
    (outer / "collection.json").write_text("{}")
    with pytest.raises(NestedCollectionError, match="outside 'col'"):
        require_flat_collections(tmp_path, ["col/sub"])


def test_hidden_backup_does_not_block_collection_creation(tmp_path: Path) -> None:
    backup = tmp_path / "roads/.portolan/backup"
    backup.mkdir(parents=True)
    (backup / "collection.json").write_text("{}")
    require_flat_collections(tmp_path, ["roads"])


@pytest.mark.skipif(
    os.name == "nt" or getattr(os, "geteuid", lambda: 0)() == 0,
    reason="Requires POSIX directory permissions and an unprivileged user",
)
def test_unreadable_descendant_blocks_collection_creation(tmp_path: Path) -> None:
    child = tmp_path / "roads/unreadable"
    child.mkdir(parents=True)
    (child / "collection.json").write_text("{}")
    child.chmod(0)
    try:
        with pytest.raises(OSError, match="unreadable"):
            require_flat_collections(tmp_path, ["roads"])
    finally:
        child.chmod(0o755)


def test_organizing_catalog_is_not_a_containing_collection(tmp_path: Path) -> None:
    organizer = tmp_path / "theme"
    organizer.mkdir()
    document = organizer / "collection.json"
    document.write_text('{"type":"Catalog","links":[]}', encoding="utf-8")
    require_flat_collections(tmp_path, ["theme/roads"])

    collection = organizer / "roads"
    collection.mkdir()
    (collection / "collection.json").write_text('{"type":"Collection"}', encoding="utf-8")
    with pytest.raises(NestedCollectionError, match="becomes a catalog"):
        require_flat_collections(tmp_path, ["theme"])
