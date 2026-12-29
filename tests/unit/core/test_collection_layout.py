"""Preflight uses directory ancestry and permits updates to legacy collections."""

from __future__ import annotations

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
