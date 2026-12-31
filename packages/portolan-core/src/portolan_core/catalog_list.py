"""Catalog listing with status indicators."""

from __future__ import annotations

import fnmatch
import json
import logging
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any

from portolan_core.config import get_ignored_files
from portolan_core.constants import MANAGED_FILES
from portolan_core.format_families import FORMAT_DISPLAY_NAMES, is_geojson
from portolan_core.stac_links import catalog_collections, is_organizing_catalog
from portolan_core.versions import read_versions

if TYPE_CHECKING:
    from collections.abc import Iterator

    from portolan_core.config import ConfigSource

logger = logging.getLogger(__name__)


class AssetStatus(Enum):
    """Tracking status for an asset."""

    TRACKED = "tracked"  # In versions.json, unchanged
    UNTRACKED = "untracked"  # On disk, not in versions.json
    MODIFIED = "modified"  # In versions.json, but changed
    DELETED = "deleted"  # In versions.json, but missing from disk


@dataclass
class AssetInfo:
    """Information about a single asset with its status."""

    path: str  # Relative path within item (e.g., "data.parquet")
    status: AssetStatus
    size_bytes: int | None = None
    format_name: str | None = None  # Human-readable format (e.g., "GeoParquet")

    def to_dict(self) -> dict[str, Any]:
        """Serialize the asset for the ``list`` envelope."""
        return {
            "path": self.path,
            "status": self.status.value,
            "format": self.format_name,
            "size": self.size_bytes,
        }


@dataclass
class ItemInfo:
    """Information about an item with all its assets."""

    item_id: str
    collection_id: str
    assets: list[AssetInfo] = field(default_factory=list)

    @property
    def tracked_count(self) -> int:
        """Count of tracked assets."""
        return sum(1 for a in self.assets if a.status == AssetStatus.TRACKED)

    @property
    def untracked_count(self) -> int:
        """Count of untracked assets."""
        return sum(1 for a in self.assets if a.status == AssetStatus.UNTRACKED)

    @property
    def modified_count(self) -> int:
        """Count of modified assets."""
        return sum(1 for a in self.assets if a.status == AssetStatus.MODIFIED)

    @property
    def deleted_count(self) -> int:
        """Count of deleted assets."""
        return sum(1 for a in self.assets if a.status == AssetStatus.DELETED)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the item for the ``list`` envelope."""
        return {
            "id": self.item_id,
            "tracked": self.tracked_count,
            "untracked": self.untracked_count,
            "modified": self.modified_count,
            "deleted": self.deleted_count,
            "assets": [a.to_dict() for a in self.assets],
        }


@dataclass
class CollectionInfo:
    """Information about a collection with all its items."""

    collection_id: str
    is_initialized: bool  # Has collection.json
    items: list[ItemInfo] = field(default_factory=list)
    assets: list[AssetInfo] = field(default_factory=list)

    def _count(self, status: AssetStatus) -> int:
        item_total = sum(1 for item in self.items for a in item.assets if a.status == status)
        return item_total + sum(1 for a in self.assets if a.status == status)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the collection for the ``list`` envelope."""
        return {
            "id": self.collection_id,
            "is_initialized": self.is_initialized,
            "assets": [a.to_dict() for a in self.assets],
            "items": [item.to_dict() for item in self.items],
        }


@dataclass
class CatalogListResult:
    """Result of listing catalog contents with status."""

    collections: list[CollectionInfo] = field(default_factory=list)

    @property
    def total_tracked(self) -> int:
        """Total tracked assets across all collections."""
        return sum(col._count(AssetStatus.TRACKED) for col in self.collections)

    @property
    def total_untracked(self) -> int:
        """Total untracked assets across all collections."""
        return sum(col._count(AssetStatus.UNTRACKED) for col in self.collections)

    @property
    def total_modified(self) -> int:
        """Total modified assets across all collections."""
        return sum(col._count(AssetStatus.MODIFIED) for col in self.collections)

    @property
    def total_deleted(self) -> int:
        """Total deleted assets across all collections."""
        return sum(col._count(AssetStatus.DELETED) for col in self.collections)

    def is_empty(self) -> bool:
        """Return True if there are no collections, items, or collection files."""
        return all(not col.items and not col.assets for col in self.collections)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the result as the ``list`` envelope data."""
        return {
            "collections": [col.to_dict() for col in self.collections],
            "summary": {
                "total_tracked": self.total_tracked,
                "total_untracked": self.total_untracked,
                "total_modified": self.total_modified,
                "total_deleted": self.total_deleted,
            },
        }

    def keep_only(self, keep: AssetStatus) -> None:
        """Keep only the assets with status ``keep``, then drop empty items and collections."""
        for col in self.collections:
            for item in col.items:
                item.assets = [a for a in item.assets if a.status == keep]
            col.assets = [a for a in col.assets if a.status == keep]
            col.items = [item for item in col.items if item.assets]
        self.collections = [col for col in self.collections if col.items or col.assets]


# Files that are always excluded regardless of config
_ALWAYS_IGNORED: frozenset[str] = frozenset(
    {
        ".DS_Store",
        "Thumbs.db",
        ".gitkeep",
        ".env",  # Credentials: must never be tracked or pushed
    }
)

# STAC metadata files to exclude
_STAC_METADATA_FILES: frozenset[str] = frozenset(
    {
        "item.json",
        "collection.json",
        "catalog.json",
        "versions.json",  # Portolan internal version tracking
    }
)


def _is_ignored(filename: str, item_id: str, ignored_patterns: list[str]) -> bool:
    """Check if a file should be ignored."""
    # Always ignore certain files
    if filename in _ALWAYS_IGNORED:
        return True

    # Ignore hidden files
    if filename.startswith("."):
        return True

    # Ignore STAC metadata files (by name)
    if filename in _STAC_METADATA_FILES:
        return True

    # Ignore STAC item JSON files named {item_id}.json
    # These are STAC metadata, not user data files
    if item_id and filename == f"{item_id}.json":
        return True

    # Check against ignored patterns
    return any(fnmatch.fnmatch(filename, pattern) for pattern in ignored_patterns)


def _get_format_display_name(filename: str, file_path: Path | None = None) -> str:
    """Get human-readable format name for a file."""
    ext = Path(filename).suffix.lower()

    # A .json file needs content inspection to tell GeoJSON from plain JSON.
    if ext == ".json" and file_path is not None and file_path.exists():
        if is_geojson(file_path):
            return "GeoJSON"
        return "JSON"

    if ext in FORMAT_DISPLAY_NAMES:
        return FORMAT_DISPLAY_NAMES[ext]
    if ext:
        return ext.upper().lstrip(".")
    return "Unknown"


def _by_name(path: PurePath) -> str:
    """Sort key that orders files the same way on every platform.

    A Windows ``Path`` compares without case, so sorting Paths would differ per OS.
    """
    return path.name


def _get_tracked_assets(versions_path: Path) -> set[str]:
    """Read tracked asset keys from versions.json."""
    if not versions_path.exists():
        return set()
    try:
        versions_file = read_versions(versions_path)
        if versions_file.versions:
            current_version = versions_file.versions[-1]
            return set(current_version.assets.keys())
    except (ValueError, json.JSONDecodeError):
        pass
    return set()


def _scan_files(
    directory: Path,
    key_prefix: str,
    item_id: str,
    tracked_assets: set[str],
    ignored_patterns: list[str],
    *,
    managed_directory: bool,
) -> list[AssetInfo]:
    """List the files directly in ``directory`` with their tracking status."""
    assets: list[AssetInfo] = []
    seen_keys: set[str] = set()

    try:
        for entry in sorted(directory.iterdir(), key=_by_name):
            if entry.is_dir():
                continue

            filename = entry.name
            if _is_ignored(filename, item_id, ignored_patterns):
                continue

            asset_key = f"{key_prefix}{filename}"
            # Files Portolan writes beside collection or organizer documents
            # are data only if tracked.
            if managed_directory and filename in MANAGED_FILES and asset_key not in tracked_assets:
                continue
            seen_keys.add(asset_key)

            # Simplified logic: file exists + in versions.json = TRACKED
            status = AssetStatus.TRACKED if asset_key in tracked_assets else AssetStatus.UNTRACKED

            try:
                size_bytes: int | None = entry.stat().st_size
            except OSError:
                size_bytes = None

            assets.append(
                AssetInfo(
                    path=filename,
                    status=status,
                    size_bytes=size_bytes,
                    format_name=_get_format_display_name(filename, file_path=entry),
                )
            )
    except OSError as e:
        logger.debug("Cannot scan directory %s: %s", directory, e)

    # Tracked files missing from disk. A key directly in this directory holds no
    # further "/" after the prefix.
    for asset_key in sorted(tracked_assets):
        if not asset_key.startswith(key_prefix) or asset_key in seen_keys:
            continue
        filename = asset_key[len(key_prefix) :]
        if "/" in filename:
            continue
        assets.append(
            AssetInfo(
                path=filename,
                status=AssetStatus.DELETED,
                size_bytes=None,
                format_name=_get_format_display_name(filename),
            )
        )

    return assets


def _scan_item_directory(
    item_dir: Path,
    collection_id: str,
    tracked_assets: set[str],
    ignored_patterns: list[str],
    *,
    collection_dir: Path,
    organizer: bool,
) -> ItemInfo:
    """Scan an item directory and return all files with status."""
    item_id = item_dir.relative_to(collection_dir).as_posix()
    return ItemInfo(
        item_id=item_id,
        collection_id=collection_id,
        assets=_scan_files(
            item_dir,
            f"{item_id}/",
            item_dir.name,
            tracked_assets,
            ignored_patterns,
            managed_directory=organizer,
        ),
    )


def _collection_item_directories(
    directory: Path, catalog_root: Path
) -> Iterator[tuple[Path, bool]]:
    """Find item directories, descending through organizing Catalogs only."""
    try:
        for entry in sorted(directory.iterdir(), key=_by_name):
            if not entry.is_dir() or entry.name.startswith("."):
                continue
            document = entry / "collection.json"
            if document.exists():
                if not is_organizing_catalog(document, boundary=catalog_root):
                    continue
                organizer = True
            else:
                document = entry / "catalog.json"
                organizer = document.exists() and is_organizing_catalog(
                    document, boundary=catalog_root
                )
            yield entry, organizer
            if organizer and not entry.is_symlink():
                yield from _collection_item_directories(entry, catalog_root)
    except OSError as e:
        logger.debug("Cannot scan collection directory %s: %s", directory, e)


def _scan_collection_directory(
    col_dir: Path,
    collection_id: str,
    ignored_patterns: list[str],
    *,
    catalog_root: Path,
) -> CollectionInfo:
    """Scan a collection directory and return its files and items with status."""
    document = col_dir / "collection.json"
    is_initialized = document.exists() and not is_organizing_catalog(
        document, boundary=catalog_root
    )
    tracked_assets = _get_tracked_assets(col_dir / "versions.json")

    items: list[ItemInfo] = []
    for entry, organizer in _collection_item_directories(col_dir, catalog_root):
        item_info = _scan_item_directory(
            entry,
            collection_id,
            tracked_assets,
            ignored_patterns,
            collection_dir=col_dir,
            organizer=organizer,
        )
        if item_info.assets:
            items.append(item_info)

    return CollectionInfo(
        collection_id=collection_id,
        is_initialized=is_initialized,
        items=items,
        assets=_scan_files(
            col_dir, "", "", tracked_assets, ignored_patterns, managed_directory=True
        ),
    )


def list_catalog_contents(
    catalog_root: Path,
    collection_id: str | None = None,
    *,
    tracked_only: bool = False,
    untracked_only: bool = False,
    state: ConfigSource | None = None,
) -> CatalogListResult:
    """List all contents of a catalog with tracking status."""
    # Verify catalog exists
    catalog_path = catalog_root / "catalog.json"
    if not catalog_path.exists():
        return CatalogListResult()

    ignored_patterns = get_ignored_files(catalog_root, state=state)

    ids = set(catalog_collections(catalog_root))
    try:
        ids.update(
            entry.name
            for entry in catalog_root.iterdir()
            if entry.is_dir() and not entry.name.startswith(".")
        )
    except OSError as e:
        logger.debug("Cannot scan catalog root %s: %s", catalog_root, e)

    collections: list[CollectionInfo] = []
    for col_id in sorted(ids):
        if collection_id and col_id != collection_id:
            continue

        col_info = _scan_collection_directory(
            catalog_root / col_id, col_id, ignored_patterns, catalog_root=catalog_root
        )

        # An uninitialized directory appears only when it holds item files
        if col_info.items or col_info.is_initialized:
            collections.append(col_info)

    result = CatalogListResult(collections=collections)
    if tracked_only or untracked_only:
        result.keep_only(AssetStatus.TRACKED if tracked_only else AssetStatus.UNTRACKED)
    return result
