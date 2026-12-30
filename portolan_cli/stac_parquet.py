"""STAC GeoParquet item mirrors for efficient collection queries."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass, field, replace
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING, Any, TypeGuard
from urllib.parse import unquote

from rashid_core.api import is_absolute_href

from portolan_core.checksums import file_fields, file_fields_from
from portolan_core.constants import ROLE_COLLECTION_MIRROR
from portolan_core.json_io import write_json_atomic
from portolan_core.stac_links import (
    is_stac_item,
    iter_links,
    local_file,
    owned_item_hrefs,
    published_base,
    resolve_href,
)
from portolan_core.trace import count

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet

    import pyarrow as pa

    from portolan_core.run_state import RunState

_MAX_HREFS_SHOWN = 5

# Constants
PARQUET_FILENAME = "items.parquet"
PARQUET_MEDIA_TYPE = "application/vnd.apache.parquet"


def _mirror_root(collection_path: Path) -> Path:
    """Discover the managed catalog or follow the root link of a standalone collection."""
    from portolan_cli.catalog import find_catalog_root
    from portolan_core.collection_facts import read_object

    root = find_catalog_root(collection_path)
    if root is not None:
        return root
    data = read_object(collection_path / "collection.json") or {}
    for _link, href, target in iter_links(data, collection_path, ("root",)):
        if not is_absolute_href(href):
            local = target.resolve()
            if (
                local.name == "catalog.json"
                and local.is_file()
                and collection_path.resolve().is_relative_to(local.parent)
            ):
                return local.parent
        else:
            for ancestor in collection_path.resolve().parents:
                base = published_base(ancestor)
                if base and href == base + "catalog.json":
                    return ancestor
    return collection_path.parent


def _mirror_items(collection_path: Path, root: Path) -> list[tuple[str, Path]]:
    """Every local item link, once per target, with traversal errors surfaced."""
    by_path: dict[Path, str] = {}
    for href, path in owned_item_hrefs(
        collection_path / "collection.json", within=root, strict=True
    ):
        by_path.setdefault(path, href)
    return [(href, path) for path, href in by_path.items()]


def count_items(collection_path: Path, *, catalog_root: Path | None = None) -> int:
    """Count the local item targets that the mirror would load."""
    collection_json_path = collection_path / "collection.json"
    if not collection_json_path.exists():
        raise FileNotFoundError(f"collection.json not found in {collection_path}")

    return len(_mirror_items(collection_path, catalog_root or _mirror_root(collection_path)))


def _names_local_mirror(collection_path: Path, entry: Any) -> bool:
    """Whether an asset or link names this collection's local mirror file."""
    href = entry.get("href") if isinstance(entry, dict) else None
    if not _is_relative_href(href):
        return False
    try:
        return local_file(collection_path, href) == collection_path.resolve() / PARQUET_FILENAME
    except (OSError, ValueError, RuntimeError):
        return False


def _is_local_mirror_link(collection_path: Path, link: Any) -> bool:
    """Whether a legacy items link registers the local mirror."""
    return (
        _names_local_mirror(collection_path, link)
        and link.get("type") == PARQUET_MEDIA_TYPE
        and link.get("rel") == "items"
    )


def has_mirror_asset(collection_path: Path) -> bool:
    """Check if collection.json registers the local item mirror."""
    collection_json_path = collection_path / "collection.json"
    if not collection_json_path.exists():
        return False
    data = json.loads(collection_json_path.read_text(encoding="utf-8"))
    return any(
        _names_local_mirror(collection_path, asset) for asset in data.get("assets", {}).values()
    ) or any(_is_local_mirror_link(collection_path, link) for link in data.get("links", []))


def mirror_version_keys(collection_path: Path, state: RunState) -> set[str]:
    """The latest version records that name the local item mirror."""
    target = collection_path.resolve() / PARQUET_FILENAME
    href = target.relative_to(state.catalog_root.resolve()).as_posix()
    return {
        key for key, asset in state.tracked_assets(collection_path).items() if asset.href == href
    }


def owns_mirror(collection_path: Path, state: RunState) -> bool:
    """Whether the collection registers or tracks its local mirror."""
    return has_mirror_asset(collection_path) or bool(mirror_version_keys(collection_path, state))


def require_mirror_destination(collection_path: Path, state: RunState) -> None:
    """Refuse to replace an occupied mirror destination without local ownership."""
    target = collection_path / PARQUET_FILENAME
    if target.is_symlink():
        raise ValueError(f"{target} is a symbolic link, not a local mirror destination")
    state.require_local_asset_key(target, collection_path)
    if target.exists() and not owns_mirror(collection_path, state):
        raise ValueError(f"{target} exists without a local mirror registration or version record")


def _load_item_dicts(collection_path: Path, owned: list[tuple[str, Path]]) -> list[dict[str, Any]]:
    """Load all STAC item dictionaries from a collection."""
    if not owned:
        raise ValueError(f"No items found in collection at {collection_path}")

    items = []
    missing_hrefs = []

    for href, item_path in owned:
        if item_path.exists():
            item_data = json.loads(item_path.read_text(encoding="utf-8"))
            if not is_stac_item(item_data):
                raise ValueError(f"{item_path} does not contain a STAC Item")
            items.append(item_data)
        else:
            missing_hrefs.append(href)

    # Fail fast on stale links - items.parquet must be in sync with collection.json
    if missing_hrefs:
        missing_list = ", ".join(missing_hrefs[:_MAX_HREFS_SHOWN])
        if len(missing_hrefs) > _MAX_HREFS_SHOWN:
            missing_list += f" ... and {len(missing_hrefs) - _MAX_HREFS_SHOWN} more"
        raise ValueError(
            f"collection.json at {collection_path} has stale item links. "
            f"Missing items: {missing_list}"
        )

    if not items:
        raise ValueError(f"No items found in collection at {collection_path}")

    return items


#: The run-state memo kind that carries the fingerprint of the item files from
#: the build of ``items.parquet`` to its versions.json record.
_SOURCE_FINGERPRINT = "items.parquet.source_fingerprint"


def _items_fingerprint(owned: list[tuple[str, Path]]) -> str | None:
    """Hash each item's href, size, mtime and POSIX status-change time, in link order.

    On Windows ctime is creation time, so a same-size edit with a restored mtime goes unseen.
    """
    digest = hashlib.sha256()
    for href, item_path in owned:
        try:
            st = item_path.stat()
        except FileNotFoundError:
            return None
        ctime = f"\0{st.st_ctime_ns}" if os.name == "posix" else ""
        digest.update(f"{href}\0{st.st_size}\0{st.st_mtime_ns}{ctime}\n".encode())
    return digest.hexdigest()


def _mirror_is_current(run: RunState, collection_path: Path, fingerprint: str) -> bool:
    """Whether the latest version records this mirror, built from these item files."""
    from portolan_core.versions import versions_asset_key

    output_path = collection_path / PARQUET_FILENAME
    record = run.tracked_assets(collection_path).get(
        versions_asset_key(output_path, collection_path)
    )
    href = (
        (collection_path.resolve() / PARQUET_FILENAME)
        .relative_to(run.catalog_root.resolve())
        .as_posix()
    )
    if record is None or record.source_fingerprint != fingerprint or record.href != href:
        return False
    return run.unchanged(output_path, record)


def _spatially_ordered(table: pa.Table) -> pa.Table:
    """Put the item rows in Hilbert order, which PTL-DAT-006 requires."""
    from geoparquet_io.api.table import Table

    ordered: pa.Table = Table(table, geometry_column="geometry").sort_hilbert().to_arrow()
    return ordered.replace_schema_metadata(table.schema.metadata)


def generate_items_parquet(collection_path: Path, *, state: RunState | None = None) -> Path:
    """Generate items.parquet from STAC items in a collection."""
    try:
        import stac_geoparquet.arrow
    except ImportError as e:
        raise ImportError(
            "stac-geoparquet is required for items.parquet generation. "
            "Install with: pip install stac-geoparquet"
        ) from e
    from portolan_core.run_state import RunState

    run = state if state is not None else RunState.open(_mirror_root(collection_path))
    output_path = collection_path / PARQUET_FILENAME
    require_mirror_destination(collection_path, run)
    owned = _mirror_items(collection_path, run.catalog_root)
    fingerprint = _items_fingerprint(owned)
    if fingerprint is None or not _mirror_is_current(run, collection_path, fingerprint):
        items = _load_item_dicts(collection_path, owned)
        # parse_stac_items_to_arrow returns a RecordBatchReader
        table = stac_geoparquet.arrow.parse_stac_items_to_arrow(items).read_all()
        with tempfile.TemporaryDirectory(
            prefix=".portolan-mirror-", dir=collection_path
        ) as scratch:
            temporary = Path(scratch) / PARQUET_FILENAME
            stac_geoparquet.arrow.to_parquet(_spatially_ordered(table), temporary)
            temporary.replace(output_path)
        count("items_parquet.writes")
        run.invalidate(output_path)
    run.memo(_SOURCE_FINGERPRINT, output_path, lambda _path: fingerprint)
    return output_path


_FILE_FIELDS = ("file:size", "file:checksum")


def _strip_file_fields(asset: dict[str, Any]) -> bool:
    """Drop both file fields, reporting whether either was there to drop."""
    present = [name for name in _FILE_FIELDS if name in asset]
    for name in present:
        del asset[name]
    return bool(present)


def _is_relative_href(href: object) -> TypeGuard[str]:
    """Whether an href is a relative path before and after it decodes."""
    return (
        isinstance(href, str)
        and bool(href)
        and not is_absolute_href(href)
        # A decoded colon is a file name character, not a URI scheme.
        and not unquote(href).startswith(("/", "\\"))
        and not PureWindowsPath(unquote(href)).drive
    )


def stamp_file_fields(
    asset: dict[str, Any], base_dir: Path, *, state: RunState | None = None
) -> bool:
    """Refresh ``file:size``/``file:checksum`` from the bytes the asset points at."""
    href = asset.get("href")
    if not _is_relative_href(href):
        return False

    path = resolve_href(base_dir, href)
    if not path.exists():
        return _strip_file_fields(asset)
    if not path.is_file():
        return False

    if state is None:
        fields = file_fields(path)
    else:
        fields = file_fields_from(state.checksum(path), path.stat().st_size)
    if all(asset.get(name) == value for name, value in fields.items()):
        return False
    asset.update(fields)
    return True


def _declares_file_fields(assets: Any) -> bool:
    """Whether any asset in an assets mapping carries a ``file:`` field."""
    if not isinstance(assets, dict):
        return False
    return any(
        isinstance(asset, dict) and any(key.startswith("file:") for key in asset)
        for asset in assets.values()
    )


def _items_declare_file_fields(collection_json_path: Path) -> bool:
    """Whether any item the collection owns carries a ``file:`` field on an asset."""
    for _href, item_path in owned_item_hrefs(
        collection_json_path, within=_mirror_root(collection_json_path.parent)
    ):
        try:
            item = json.loads(item_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if is_stac_item(item) and _declares_file_fields(item.get("assets")):
            return True
    return False


def sync_file_extension(
    data: dict[str, Any], assets: dict[str, Any], collection_json_path: Path
) -> bool:
    """Declare the STAC file extension while an asset uses it, withdraw it after."""
    from portolan_cli.stac import EXTENSION_URLS

    extensions = data.get("stac_extensions")
    if extensions is not None and not isinstance(extensions, list):
        # Malformed. Schema validation reports it; do not crash on .append here.
        return False

    url = EXTENSION_URLS["file"]
    in_use = _declares_file_fields(assets) or _items_declare_file_fields(collection_json_path)

    if in_use:
        if extensions is None:
            extensions = []
            data["stac_extensions"] = extensions
        if url in extensions:
            return False
        extensions.append(url)
        return True

    if extensions is None or url not in extensions:
        return False
    extensions.remove(url)
    return True


def declare_extensions_in_use(document: dict[str, Any]) -> bool:
    """Declare the file and table extensions whose fields one STAC document uses."""
    from portolan_cli.stac import EXTENSION_URLS

    holders: list[Any] = [document, document.get("properties")]
    assets = document.get("assets")
    if isinstance(assets, dict):
        holders.extend(assets.values())
    prefixes = {
        f"{name}:"
        for holder in holders
        if isinstance(holder, dict)
        for key in holder
        for name in ("file", "table")
        if key.startswith(f"{name}:")
    }
    extensions = document.get("stac_extensions")
    if not prefixes or (extensions is not None and not isinstance(extensions, list)):
        return False
    if extensions is None:
        extensions = document["stac_extensions"] = []
    missing = [EXTENSION_URLS[p[:-1]] for p in sorted(prefixes)]
    missing = [url for url in missing if url not in extensions]
    extensions.extend(missing)
    return bool(missing)


def _is_selected(asset: dict[str, Any], base_dir: Path, only: AbstractSet[Path] | None) -> bool:
    """Whether ``asset`` points at one of the resolved ``only``. All are when it is None."""
    if only is None:
        return True
    href = asset.get("href")
    if not _is_relative_href(href):
        return False
    return resolve_href(base_dir, href).resolve() in only


def restamp_collection_assets(
    collection_dir: Path, *, only: AbstractSet[Path] | None = None
) -> bool:
    """Stamp ``file:size``/``file:checksum`` on the local assets of a collection."""
    collection_json = collection_dir / "collection.json"
    if not collection_json.is_file():
        return False
    documents = [
        collection_json,
        *(
            path
            for _href, path in owned_item_hrefs(
                collection_json, within=_mirror_root(collection_dir)
            )
        ),
    ]
    if only is not None:
        only = {path.resolve() for path in only}
    changed_any = False
    for path in documents:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        assets = data.get("assets") if isinstance(data, dict) else None
        if not isinstance(assets, dict) or (path != collection_json and not is_stac_item(data)):
            continue
        selected = [
            asset
            for asset in assets.values()
            if isinstance(asset, dict) and _is_selected(asset, path.parent, only)
        ]
        if not selected:
            # A document that names no selected file is not this writer's.
            continue
        # A list, not a generator: any() would stop at the first stamp.
        stamped = [stamp_file_fields(asset, path.parent) for asset in selected]
        changed = any(stamped)
        if path == collection_json:
            changed = sync_file_extension(data, assets, collection_json) or changed
        changed = declare_extensions_in_use(data) or changed
        if changed:
            write_json_atomic(path, data)
            changed_any = True
    return changed_any


def register_mirror_asset(collection_path: Path, *, state: RunState | None = None) -> None:
    """Register the item mirror as a collection-level asset in collection.json."""
    collection_json_path = collection_path / "collection.json"
    if not collection_json_path.exists():
        raise FileNotFoundError(f"collection.json not found in {collection_path}")

    data = json.loads(collection_json_path.read_text(encoding="utf-8"))
    modified = False

    # --- Remove the legacy rel="items" link ---
    links = data.get("links", [])
    kept_links = [link for link in links if not _is_local_mirror_link(collection_path, link)]
    if len(kept_links) != len(links):
        data["links"] = kept_links
        modified = True

    # --- Register the collection-level asset ---
    # Key follows the community convention; the roles are spec-normative.
    assets = data.get("assets", {})
    matching = [asset for asset in assets.values() if _names_local_mirror(collection_path, asset)]
    if matching:
        for asset in matching:
            if asset.get("roles") != [ROLE_COLLECTION_MIRROR]:
                asset["roles"] = [ROLE_COLLECTION_MIRROR]
                modified = True
            # Refresh, do not skip: a carried-over asset describes bytes that were just rewritten.
            if stamp_file_fields(asset, collection_path, state=state):
                modified = True
    else:
        asset = {
            "href": f"./{PARQUET_FILENAME}",
            "type": PARQUET_MEDIA_TYPE,
            "title": "STAC items as GeoParquet",
            "roles": [ROLE_COLLECTION_MIRROR],
        }
        stamp_file_fields(asset, collection_path, state=state)
        asset_key = "geoparquet-items"
        suffix = 2
        while asset_key in assets:
            asset_key = f"geoparquet-items-{suffix}"
            suffix += 1
        assets[asset_key] = asset
        data["assets"] = assets
        modified = True

    if sync_file_extension(data, assets, collection_json_path):
        modified = True

    # Write back only if changes were made
    if modified:
        write_json_atomic(collection_json_path, data)


def remove_mirror_from_collection(collection_path: Path) -> bool:
    """Remove the item mirror registration from collection.json."""
    collection_json_path = collection_path / "collection.json"
    if not collection_json_path.exists():
        return False

    data = json.loads(collection_json_path.read_text(encoding="utf-8"))
    modified = False

    # Remove link
    links = data.get("links", [])
    original_link_count = len(links)
    links = [link for link in links if not _is_local_mirror_link(collection_path, link)]
    if len(links) != original_link_count:
        data["links"] = links
        modified = True

    assets = data.get("assets", {})
    for key, asset in list(assets.items()):
        if _names_local_mirror(collection_path, asset):
            del assets[key]
            modified = True
    if modified:
        sync_file_extension(data, assets, collection_json_path)
        write_json_atomic(collection_json_path, data)

    return modified


_MIRROR_MESSAGE = "Generated items.parquet for STAC GeoParquet queries"


def track_parquet_in_versions(
    collection_path: Path,
    catalog_root: Path | None = None,
    *,
    amend_latest: bool = False,
    state: RunState | None = None,
) -> None:
    """Stage items.parquet in versions.json so push detects changes."""
    from portolan_cli.version_ops import owned_run
    from portolan_core.versions import generated_asset_record, track_generated_assets

    root = catalog_root if catalog_root is not None else _mirror_root(collection_path)
    parquet_path = collection_path / PARQUET_FILENAME
    if not parquet_path.exists():
        raise FileNotFoundError(f"items.parquet not found at {parquet_path}")

    with owned_run(root, state) as run:
        run.require_local_asset_key(parquet_path, collection_path)
        digest = run.checksum(parquet_path)
        key, record = generated_asset_record(parquet_path, root, collection_path, digest)
        fingerprint: str | None = run.memo(_SOURCE_FINGERPRINT, parquet_path, lambda _path: None)
        record = replace(record, source_fingerprint=fingerprint)
        tracked = run.tracked_assets(collection_path).get(key)
        # For the same bytes, only a version that this command writes takes the
        # new mtime and fingerprint. A published version stays as it is.
        same_bytes = tracked is not None and tracked.sha256 == digest
        if same_bytes and (not amend_latest or tracked == record):
            return
        if run.backend(collection_path) != "file":
            # A plugin backend reads each .parquet asset as table data, so the
            # mirror never goes to it. The local versions.json records it now.
            track_generated_assets(
                collection_path,
                [parquet_path],
                root,
                message=_MIRROR_MESSAGE,
                amend_latest=amend_latest,
                state=run,
            )
            return
        run.stage(
            collection_path.resolve().relative_to(root.resolve()).as_posix(),
            assets={key: record},
            message=None if amend_latest else _MIRROR_MESSAGE,
            amend=amend_latest,
        )


@dataclass
class MirrorReport:
    """The outcome of one ``generate_parquet_mirrors`` run."""

    generated: list[str] = field(default_factory=list)
    failed: dict[str, Exception] = field(default_factory=dict)


def generate_parquet_mirrors(
    catalog_root: Path,
    affected_collections: set[str],
    *,
    generate_parquet: bool,
    versioned_collections: set[str] | None = None,
    state: RunState | None = None,
) -> MirrorReport:
    """Generate the item mirror for each affected item-bearing collection."""
    report = MirrorReport()
    if not affected_collections:
        return report

    from portolan_cli.version_ops import owned_run
    from portolan_core.config import coerce_bool

    with owned_run(catalog_root, state) as run:
        for coll_id in affected_collections:
            coll_path = catalog_root / coll_id
            if not (coll_path / "collection.json").exists():
                continue

            # Opt-out setting per-collection with hierarchical lookup
            enabled = run.setting("parquet.enabled", collection_dir=coll_path)
            if not (generate_parquet or coerce_bool(enabled, default=True)):
                continue
            try:
                if count_items(coll_path, catalog_root=run.catalog_root) == 0:
                    continue
                require_mirror_destination(coll_path, run)
                generate_items_parquet(coll_path, state=run)
                register_mirror_asset(coll_path, state=run)
                track_parquet_in_versions(
                    coll_path,
                    catalog_root,
                    amend_latest=coll_id in (versioned_collections or set()),
                    state=run,
                )
                report.generated.append(coll_id)
            except Exception as e:
                # Explicit --stac-geoparquet should fail the command
                if generate_parquet:
                    raise
                # The caller warns about a default-generation failure
                report.failed[coll_id] = e

    return report


def collections_with_items(catalog_root: Path) -> list[str]:
    """Find all collections that own STAC items."""
    from portolan_core.stac_links import catalog_collections

    collections: list[str] = []
    for collection_id in catalog_collections(catalog_root):
        try:
            if count_items(catalog_root / collection_id, catalog_root=catalog_root) > 0:
                collections.append(collection_id)
        except (ValueError, OSError):
            continue

    return collections


@dataclass(frozen=True)
class CollectionMirrorResult:
    """The outcome of ``portolan stac-geoparquet`` for one collection."""

    collection: str
    item_count: int = 0
    parquet_path: str = ""
    dry_run: bool = False
    error: tuple[str, str] | None = None
    error_summary: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Return the entry of this collection in the envelope ``results``."""
        return {
            "collection": self.collection,
            "item_count": self.item_count,
            "parquet_path": self.parquet_path,
            **({"dry_run": True} if self.dry_run else {}),
        }


@dataclass(frozen=True)
class StacGeoparquetResult:
    """The outcome of ``portolan stac-geoparquet``."""

    outcomes: list[CollectionMirrorResult] = field(default_factory=list)
    error: tuple[str, str] | None = None

    @property
    def results(self) -> list[CollectionMirrorResult]:
        """The collections that succeeded."""
        return [o for o in self.outcomes if o.error is None]

    @property
    def errors(self) -> list[tuple[str, str]]:
        """The failure of each collection that failed."""
        return [o.error for o in self.outcomes if o.error is not None]

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan stac-geoparquet``."""
        results = self.results
        return {
            "collections_processed": len(results),
            "results": [r.to_dict() for r in results],
            "errors": [{"type": t, "message": m} for t, m in self.errors],
        }


def _mirror_collection(
    coll_id: str, catalog_root: Path, dry_run: bool, bulk: bool
) -> CollectionMirrorResult | None:
    """Generate the mirror of one collection. Return None to skip an empty one in a bulk run."""
    from portolan_cli.version_ops import commit_run
    from portolan_core.run_state import RunState

    collection_path = catalog_root / coll_id

    def failed(error_type: str, message: str, summary: str) -> CollectionMirrorResult:
        return CollectionMirrorResult(coll_id, error=(error_type, message), error_summary=summary)

    if not (collection_path / "collection.json").exists():
        return failed(
            "CollectionNotFoundError",
            f"Collection '{coll_id}' not found at {collection_path}",
            f"Collection '{coll_id}' not found",
        )

    # Each collection failure is data, so a bulk run continues with the next one.
    try:
        item_count = count_items(collection_path, catalog_root=catalog_root)
    except Exception as e:
        return failed(
            type(e).__name__, f"{coll_id}: {e}", f"Failed to count items in '{coll_id}': {e}"
        )

    if item_count == 0:
        if bulk:
            return None
        message = f"No items found in collection '{coll_id}'"
        return failed("EmptyCollectionError", message, message)

    try:
        run = RunState.open(catalog_root)
        require_mirror_destination(collection_path, run)
        if dry_run:
            return CollectionMirrorResult(
                coll_id, item_count, str(collection_path / PARQUET_FILENAME), dry_run=True
            )
        parquet_path = generate_items_parquet(collection_path, state=run)
        register_mirror_asset(collection_path, state=run)
        track_parquet_in_versions(collection_path, catalog_root, state=run)
        commit_run(run)
    except Exception as e:
        return failed(
            type(e).__name__, f"{coll_id}: {e}", f"Failed to generate parquet for '{coll_id}': {e}"
        )
    return CollectionMirrorResult(coll_id, item_count, str(parquet_path))


def generate_stac_geoparquet(
    catalog_root: Path, collection: str | None = None, *, dry_run: bool = False
) -> StacGeoparquetResult:
    """Generate ``items.parquet`` for one collection, or for each item-bearing one."""
    from portolan_core.stac_links import catalog_collections

    targets = [collection] if collection is not None else catalog_collections(catalog_root)
    outcomes = [
        outcome
        for c in targets
        if (outcome := _mirror_collection(c, catalog_root, dry_run, collection is None)) is not None
    ]
    if not outcomes:
        return StacGeoparquetResult(
            error=("NoCollectionsError", "No collections with items found in catalog")
        )
    return StacGeoparquetResult(outcomes)
