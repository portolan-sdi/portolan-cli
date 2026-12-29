"""Remove items and files from a Portolan catalog."""

from __future__ import annotations

import json
import logging
import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from portolan_cli.collection_id import resolve_collection_id
from portolan_cli.discovery import get_sidecars
from portolan_cli.partitioning import item_file_count, lower_file_count
from portolan_core.json_io import write_json_atomic
from portolan_core.stac_links import ItemFile, ItemIndex, data_asset_key, local_file
from portolan_core.versions import (
    Version,
    read_versions,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

logger = logging.getLogger(__name__)


class SafetyError(Exception):
    """A removal that deletes files and has no ``force``."""


def require_force(*, keep: bool, dry_run: bool, force: bool) -> None:
    """Refuse a removal that deletes files when ``force`` is not set."""
    if not (keep or dry_run or force):
        raise SafetyError(
            "Destructive rm requires --force flag. "
            "Use --keep to preserve files, or --dry-run to preview."
        )


def _gather_removable_files(path: Path) -> list[Path]:
    """Expand a removal target into the concrete files it covers."""
    if path.is_dir():
        return [f for f in path.rglob("*") if f.is_file()]

    sidecars = get_sidecars(path) if path.exists() else []
    return [path, *sidecars]


def _resolve_collection_dir(file_path: Path, catalog_root: Path) -> Path | None:
    """Find the collection directory that owns ``file_path``."""
    root = catalog_root.resolve()
    current = file_path.resolve().parent
    while current != root:
        if (current / "collection.json").exists() or (current / "versions.json").exists():
            return current
        parent = current.parent
        if parent == current:
            # Reached the filesystem root without passing through catalog_root.
            return None
        current = parent
    return None


def _remove_one_file(
    file_path: Path,
    *,
    catalog_root: Path,
    keep: bool,
    dry_run: bool,
) -> bool:
    """Untrack (and optionally delete) a single file."""
    file_missing = not file_path.exists()

    # Refuse to delete a symlink: it may point outside the catalog.
    if file_path.is_symlink() and not keep:
        return False

    # Reject files outside the catalog before touching anything.
    try:
        coll_id = resolve_collection_id(file_path, catalog_root)
    except ValueError:
        return False

    collection_dir = _resolve_collection_dir(file_path, catalog_root) or catalog_root / coll_id
    versions_path = collection_dir / "versions.json"

    if file_missing:
        return _forget_missing_file(file_path, collection_dir, versions_path, dry_run=dry_run)
    if dry_run:
        return True

    item_dir = file_path.parent
    drops_item_dir = not keep and item_dir.is_dir() and not (item_dir / "collection.json").exists()
    # Deleting the item dir deletes every file in it, so the version that
    # untracks the file untracks them too.
    siblings = [f for f in item_dir.rglob("*") if f.is_file()] if drops_item_dir else []
    if not keep:
        gone = [file_path, *get_sidecars(file_path), *siblings]
        if drops_item_dir:
            _drop_assets(collection_dir / "collection.json", gone)
        else:
            siblings = _drop_from_documents(collection_dir, gone)[1]
    _remove_from_versions(file_path, versions_path, siblings=siblings)

    # Remove STAC item and files (unless --keep)
    if not keep:
        if drops_item_dir:
            # Item-level asset: drop the whole item/partition dir, which owns
            # item.json and every sibling asset.
            shutil.rmtree(item_dir)
        else:
            # Delete file from disk. missing_ok=True handles race conditions where
            # another process deletes the file between exists() and unlink().
            file_path.unlink(missing_ok=True)
            for sidecar in get_sidecars(file_path):
                sidecar.unlink(missing_ok=True)

    return True


def _forget_missing_file(
    file_path: Path, collection_dir: Path, versions_path: Path, *, dry_run: bool
) -> bool:
    """Drop a file that is gone from the metadata. No data file on disk is deleted."""
    gone = [file_path, *get_sidecars(file_path)]
    dropped, companions = _drop_from_documents(collection_dir, gone, dry_run=dry_run)
    if dry_run:
        return dropped or _file_is_tracked(file_path, versions_path)
    return _remove_from_versions(file_path, versions_path, siblings=companions) or dropped


def _drop_from_documents(
    collection_dir: Path, gone: list[Path], *, dry_run: bool = False
) -> tuple[bool, list[Path]]:
    """Drop ``gone`` from the collection and the items beside it, and each item with its last data.

    Returns whether an asset went, and the companion files that no document names after that.
    """
    collection_path = collection_dir / "collection.json"
    dropped = _drop_assets(collection_path, gone, dry_run=dry_run)
    kept, companions = [collection_path], set()
    index = ItemIndex(gone[0].parent)
    primary_files = {file for file, _item in index.primary_files()}
    for item in index.items.values():
        kept.append(item.path)
        if not _drop_assets(item.path, gone, dry_run=dry_run):
            continue
        dropped = True
        if not dry_run and _lost_its_data(item, primary_files):
            companions |= _asset_files(item.path)
            kept.pop().unlink()
    if companions:
        companions -= set().union(*(_asset_files(path) for path in kept))
    return dropped, sorted(companions)


def _lost_its_data(item: ItemFile, primary_files: set[Path]) -> bool:
    """Whether an item, after a drop, has no data left that is its own."""
    assets = _assets_of(item.path)
    if not assets or item.primary is None or item.primary in assets:
        return not assets
    own = {
        key: asset
        for key, asset in assets.items()
        if not primary_files & _local_files(item.path.parent, [asset])
    }
    return data_asset_key(own) is None


def _assets_of(path: Path) -> dict[str, Any]:
    """The assets of the STAC document at ``path``, or nothing without a document."""
    assets = json.loads(path.read_text(encoding="utf-8")).get("assets") if path.is_file() else None
    return assets if isinstance(assets, dict) else {}


def _asset_files(path: Path) -> set[Path]:
    """The local files that the assets of the document at ``path`` name."""
    return _local_files(path.parent, _assets_of(path).values())


def _local_files(base_dir: Path, assets: Iterable[Any]) -> set[Path]:
    """The local files that ``assets`` name. An asset without a local href names none."""
    hrefs = [asset.get("href") for asset in assets if isinstance(asset, dict)]
    return {
        local_file(base_dir, href).resolve()
        for href in hrefs
        if isinstance(href, str) and href and "://" not in href
    }


def _drop_assets(path: Path, files: list[Path], *, dry_run: bool = False) -> bool:
    """Drop each asset of the document at ``path`` that names one of ``files``. Whether any did."""
    if not path.is_file():
        return False
    data = json.loads(path.read_text(encoding="utf-8"))
    assets = data.get("assets")
    if not isinstance(assets, dict):
        return False
    gone = {file.resolve() for file in files}
    base_dir = path.parent
    kept = {
        key: asset
        for key, asset in assets.items()
        if not (
            isinstance(asset, dict)
            and isinstance(asset.get("href"), str)
            and "://" not in asset["href"]
            and gone
            & {(base_dir / asset["href"]).resolve(), local_file(base_dir, asset["href"]).resolve()}
        )
    }
    if kept != assets and not dry_run:
        data["assets"] = kept
        write_json_atomic(path, data)
    return kept != assets


def remove_files(
    *,
    paths: list[Path],
    catalog_root: Path,
    keep: bool = False,
    dry_run: bool = False,
) -> tuple[list[Path], list[Path]]:
    """Remove files from Portolan catalog tracking."""
    removed: list[Path] = []
    skipped: list[Path] = []
    owners = {_resolve_collection_dir(path, catalog_root) for path in paths}
    counts = {owner: item_file_count(owner) for owner in owners if owner and not dry_run}

    for path in paths:
        for file_path in _gather_removable_files(path):
            was_removed = _remove_one_file(
                file_path, catalog_root=catalog_root, keep=keep, dry_run=dry_run
            )
            (removed if was_removed else skipped).append(file_path)

    if removed and not dry_run:
        from portolan_cli.validation.fixers import repair_written_items

        for result in repair_written_items(catalog_root, removed, dry_run=False):
            if not result.success:
                logger.warning("%s: %s", result.file_path, result.message)
        for owner, count in counts.items():
            lower_file_count(owner, count)

    return removed, skipped


@dataclass(frozen=True)
class RemoveResult:
    """The outcome of ``portolan rm``."""

    removed: list[Path]
    skipped: list[Path]
    kept_on_disk: bool
    dry_run: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize the result as the ``rm`` envelope data."""
        return {
            "removed": [str(p) for p in self.removed],
            "skipped": [str(p) for p in self.skipped],
            "kept_on_disk": self.kept_on_disk,
            "dry_run": self.dry_run,
        }


def remove_path(
    path: Path,
    *,
    catalog_root: Path,
    keep: bool = False,
    dry_run: bool = False,
    force: bool = False,
) -> RemoveResult:
    """Remove one file or directory from the catalog."""
    require_force(keep=keep, dry_run=dry_run, force=force)
    removed, skipped = remove_files(
        paths=[path.resolve()], catalog_root=catalog_root, keep=keep, dry_run=dry_run
    )
    return RemoveResult(removed, skipped, kept_on_disk=keep, dry_run=dry_run)


def _versions_catalog_root(versions_path: Path) -> Path:
    """Resolve the catalog root that hrefs in ``versions_path`` are relative to."""
    from portolan_cli.catalog import find_catalog_root

    catalog_root = find_catalog_root(versions_path.parent)
    if catalog_root is None:
        catalog_root = versions_path.parent.parent
    return catalog_root


def _matching_asset_keys(file_path: Path, version: Version, catalog_root: Path) -> set[str]:
    """Return the asset keys in ``version`` that track ``file_path``."""
    try:
        target_href = file_path.resolve().relative_to(catalog_root.resolve()).as_posix()
    except ValueError:
        # File lives outside the catalog; nothing tracked here can match it.
        return set()

    keys = {name for name, asset in version.assets.items() if asset.href == target_href}

    if not keys and file_path.suffix and file_path.suffix != ".parquet":
        parquet_href = (
            file_path.resolve()
            .relative_to(catalog_root.resolve())
            .with_suffix(".parquet")
            .as_posix()
        )
        keys = {name for name, asset in version.assets.items() if asset.href == parquet_href}

    return keys


def _file_is_tracked(file_path: Path, versions_path: Path) -> bool:
    """Report whether ``file_path`` matches a tracked asset in ``versions_path``."""
    if not versions_path.exists():
        return False

    versions_file = read_versions(versions_path)
    if not versions_file.versions:
        return False

    catalog_root = _versions_catalog_root(versions_path)
    return bool(_matching_asset_keys(file_path, versions_file.versions[-1], catalog_root))


def _remove_from_versions(
    file_path: Path, versions_path: Path, *, siblings: Iterable[Path] = ()
) -> bool:
    """Remove a file from version tracking via the active backend."""
    if not versions_path.exists():
        return False

    versions_file = read_versions(versions_path)
    if not versions_file.versions:
        return False

    catalog_root = _versions_catalog_root(versions_path)
    latest = versions_file.versions[-1]
    removed_keys = set().union(
        *(_matching_asset_keys(path, latest, catalog_root) for path in (file_path, *siblings))
    )
    if not removed_keys:
        # File wasn't tracked, nothing to do
        return False

    from portolan_cli.version_ops import publish_version

    collection_id = versions_path.parent.relative_to(catalog_root).as_posix()

    publish_version(
        collection_id,
        assets={},
        removed=removed_keys,
        message=f"Removed {file_path.name}",
        catalog_root=catalog_root,
    )
    return True
