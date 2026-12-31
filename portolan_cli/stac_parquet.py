"""STAC GeoParquet item mirrors for efficient collection queries."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
from collections import Counter
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from rashid_core.api import is_absolute_href

from portolan_core.checksums import file_fields, file_fields_from
from portolan_core.constants import ROLE_COLLECTION_MIRROR
from portolan_core.errors import InvalidStacObjectError
from portolan_core.json_io import write_json_atomic
from portolan_core.models.schema import nodata_from_json
from portolan_core.stac_links import (
    contained_asset_path,
    contained_path,
    encode_asset_hrefs,
    guide_item_hrefs,
    is_relative_asset_href,
    is_stac_item,
    iter_links,
    local_file,
    owned_item_hrefs,
    published_base,
    writable_document_target,
)
from portolan_core.trace import count

if TYPE_CHECKING:
    from collections.abc import Set as AbstractSet

    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_core.run_state import RunState

_MAX_HREFS_SHOWN = 5

# Constants
PARQUET_FILENAME = "items.parquet"
PARQUET_MEDIA_TYPE = "application/vnd.apache.parquet"
#: The most rows in one row group of items.parquet. A reader skips whole groups by their boxes.
_ROW_GROUP_ROWS = 10_000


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
    if not is_relative_asset_href(href):
        return False
    try:
        return local_file(collection_path, href) == collection_path.resolve() / PARQUET_FILENAME
    except (OSError, ValueError, RuntimeError):
        return False


def _is_local_mirror_link(collection_path: Path, link: Any) -> bool:
    """Whether a legacy items link registers the local mirror."""
    # Each item has a link, and only the last check looks at the disk.
    return (
        isinstance(link, dict)
        and link.get("rel") == "items"
        and link.get("type") == PARQUET_MEDIA_TYPE
        and _names_local_mirror(collection_path, link)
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
    if any(
        contained_path(state.catalog_root, path) is None
        for path in (collection_path / "collection.json", target)
    ):
        raise ValueError(f"{collection_path} or its mirror resolves outside the catalog")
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
            if not isinstance(item_data, dict) or not is_stac_item({**item_data, "assets": {}}):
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
        except (FileNotFoundError, NotADirectoryError):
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


def _refuse_incomplete(items: list[dict[str, Any]]) -> None:
    """Raise ValueError for items that a mirror row cannot hold, with their ids."""
    needed = ("geometry", "properties", "assets")
    broken = [item for item in items if not all(isinstance(item.get(n), dict) for n in needed)]
    if broken:
        names = ", ".join(str(item.get("id")) for item in broken[:_MAX_HREFS_SHOWN])
        raise ValueError(
            f"{len(broken)} item(s) have no geometry, properties, or assets object, "
            f"which items.parquet needs: {names}"
        )


def _set_projjson_text(item: dict[str, Any]) -> None:
    """Hold each PROJJSON as text. Its ``unit`` is a string or an object, and a column has one type."""
    for owner in (item.get("properties"), *(item.get("assets") or {}).values()):
        if isinstance(owner, dict) and isinstance(owner.get("proj:projjson"), dict):
            owner["proj:projjson"] = json.dumps(owner["proj:projjson"])


def _set_numeric_nodata(item: dict[str, Any]) -> None:
    """Make each nodata value of an item a float, because an Arrow column holds one type.

    A mirror row holds the IEEE NaN or infinity where the item JSON holds the string.
    """
    owners = [item.get("properties"), *(item.get("assets") or {}).values()]
    for owner in (owner for owner in owners if isinstance(owner, dict)):
        bands = [band for name in ("bands", "raster:bands") for band in owner.get(name) or ()]
        for holder in [owner, *(band for band in bands if isinstance(band, dict))]:
            nodata = nodata_from_json(holder.get("nodata"))
            if isinstance(nodata, (int, float)):
                holder["nodata"] = float(nodata)


def _hilbert_ordered(table: pa.Table) -> pa.Table:
    """Put the item rows in Hilbert order, which PTL-DAT-006 requires. Ties keep their order."""
    from geoparquet_io.api.table import Table

    ordered: pa.Table = Table(table, geometry_column="geometry").sort_hilbert().to_arrow()
    return ordered.replace_schema_metadata(table.schema.metadata)


def _write_rows(table: pa.Table, path: Path) -> pa.Table:
    """Write the item rows in Hilbert order, then by id, and return the rows read back."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import stac_geoparquet.arrow

    ordered = _hilbert_ordered(table.sort_by("id")).combine_chunks()
    # The writer makes one row group of each batch.
    batches = ordered.to_batches(max_chunksize=_ROW_GROUP_ROWS)
    reader = pa.RecordBatchReader.from_batches(ordered.schema, batches)
    stac_geoparquet.arrow.to_parquet(reader, path, compression="zstd")
    count("parquet.opens")
    return pq.ParquetFile(path).read()


def _has_statistics(group: pq.RowGroupMetaData) -> bool:
    """Whether the statistics of a row group tell the place of its rows."""
    columns = [group.column(index) for index in range(group.num_columns)]
    boxes = [column for column in columns if column.path_in_schema.startswith("bbox.")]
    return all(box.is_stats_set for box in boxes)


def _holds_rows(path: Path, rows: pa.Table) -> bool:
    """Whether the mirror at ``path`` holds these rows in Hilbert order, in a valid layout."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not path.is_file():
        return False
    try:
        count("parquet.opens")
        file = pq.ParquetFile(path)
        old = file.read()
    except (OSError, pa.ArrowException):
        return False
    groups = [file.metadata.row_group(index) for index in range(file.metadata.num_row_groups)]
    if not all(_has_statistics(group) for group in groups):
        return False
    # The metadata names the geometry column and its CRS. That of a field repeats it as JSON text.
    if (
        not old.schema.equals(rows.schema)
        or old.schema.metadata != rows.schema.metadata
        or not _hilbert_ordered(old)["id"].equals(old["id"])
    ):
        return False
    before, after = (table.sort_by("id").combine_chunks() for table in (old, rows))
    if not before["id"].equals(after["id"]):
        return False
    # A NaN nodata value does not equal itself, so the text of the rows decides.
    return all(
        a.equals(b) or repr(a.to_pylist()) == repr(b.to_pylist())
        for a, b in zip(before.to_batches(1000), after.to_batches(1000), strict=True)
    )


def generate_items_parquet(
    collection_path: Path,
    *,
    state: RunState | None = None,
    owned: list[tuple[str, Path]] | None = None,
) -> Path:
    """Generate items.parquet from STAC items in a collection.

    ``owned`` is its ``_mirror_items``, for a caller that already walked them.
    """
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
    if owned is None:
        owned = _mirror_items(collection_path, run.catalog_root)
    fingerprint = _items_fingerprint(owned)
    if fingerprint is None or not _mirror_is_current(run, collection_path, fingerprint):
        items = _load_item_dicts(collection_path, owned)
        _refuse_incomplete(items)
        for item in items:
            _set_numeric_nodata(item)
            _set_projjson_text(item)
        # parse_stac_items_to_arrow returns a RecordBatchReader
        table = stac_geoparquet.arrow.parse_stac_items_to_arrow(items).read_all()
        try:
            old_mode = output_path.lstat().st_mode
        except FileNotFoundError:
            old_mode = 0
        keep_mode = stat.S_ISREG(old_mode)
        with tempfile.TemporaryDirectory(
            prefix=".portolan-mirror-", dir=collection_path
        ) as scratch:
            temporary = Path(scratch) / PARQUET_FILENAME
            fd = os.open(
                temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600 if keep_mode else 0o666
            )
            os.close(fd)
            rows = _write_rows(table, temporary)
            if Counter(rows["id"].to_pylist()) != Counter(item["id"] for item in items):
                raise ValueError(f"The new {PARQUET_FILENAME} does not hold the id of each item")
            # A file with the same rows stays, so another layout alone makes no new version.
            if not _holds_rows(output_path, rows):
                if keep_mode:
                    temporary.chmod(stat.S_IMODE(old_mode))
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


def stamp_file_fields(
    asset: dict[str, Any],
    base_dir: Path,
    *,
    state: RunState | None = None,
    catalog_root: Path | None = None,
) -> bool:
    """Refresh ``file:size``/``file:checksum`` from the bytes the asset points at."""
    href = asset.get("href")
    if not is_relative_asset_href(href):
        return False

    path = contained_asset_path(
        state.catalog_root if state is not None else catalog_root or base_dir, base_dir, href
    )
    return _stamp_path(asset, path, state=state)


def _stamp_path(asset: dict[str, Any], path: Path | None, *, state: RunState | None = None) -> bool:
    """Stamp the exact asset target already selected by the caller."""
    if path is None:
        return False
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


def _has_file_fields(holder: Any) -> bool:
    """Whether a field holder uses the file extension."""
    return isinstance(holder, dict) and any(key.startswith("file:") for key in holder)


def _declares_file_fields(assets: Any) -> bool:
    """Whether any asset in an assets mapping carries a ``file:`` field."""
    if not isinstance(assets, dict):
        return False
    return any(_has_file_fields(asset) for asset in assets.values())


def _items_declare_file_fields(
    collection_json_path: Path, owned: list[tuple[str, Path]] | None = None
) -> bool:
    """Whether any item the collection owns carries a ``file:`` field."""
    for _href, item_path in (
        owned
        if owned is not None
        else owned_item_hrefs(
            collection_json_path, within=_mirror_root(collection_json_path.parent)
        )
    ):
        try:
            item = json.loads(item_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(item, dict) or (owned is None and not is_stac_item(item)):
            continue
        if (
            _has_file_fields(item)
            or _has_file_fields(item.get("properties"))
            or _declares_file_fields(item.get("assets"))
        ):
            return True
    return False


def sync_file_extension(
    data: dict[str, Any],
    assets: dict[str, Any],
    collection_json_path: Path,
    *,
    owned: list[tuple[str, Path]] | None = None,
) -> bool:
    """Declare the STAC file extension while the collection or its items use it."""
    from portolan_cli.stac import EXTENSION_URLS

    extensions = data.get("stac_extensions")
    if extensions is not None and not isinstance(extensions, list):
        # Malformed. Schema validation reports it; do not crash on .append here.
        return False

    url = EXTENSION_URLS["file"]
    in_use = (
        _has_file_fields(data)
        or _has_file_fields(data.get("properties"))
        or _declares_file_fields(assets)
        or _items_declare_file_fields(collection_json_path, owned)
    )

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


def _restamp_document(
    target: Path, paths: list[Path], root: Path, only: AbstractSet[Path] | None
) -> tuple[dict[str, Any], bool, bool] | None:
    """Read an owned writable document and stamp assets shared by all logical paths."""
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    encode_asset_hrefs(data, target.parent)
    assets = data.get("assets")
    selected = changed = False
    if isinstance(assets, dict):
        for asset in assets.values():
            if not isinstance(asset, dict):
                continue
            href = asset.get("href")
            logical_assets = (
                {contained_asset_path(root, path.parent, href, logical=True) for path in paths}
                if is_relative_asset_href(href)
                else {None}
            )
            targets = {
                contained_path(root, candidate) if candidate is not None else None
                for candidate in logical_assets
            }
            if len(targets) != 1:
                # The same JSON describes different files through its linked names.
                continue
            asset_path = next(iter(targets))
            if only is not None and asset_path not in only:
                continue
            selected = True
            changed = _stamp_path(asset, asset_path) or changed
    return data, selected, changed


def restamp_collection_assets(
    collection_dir: Path, *, only: AbstractSet[Path] | None = None, guide_root: Path | None = None
) -> bool:
    """Stamp ``file:size``/``file:checksum`` on the local assets of a collection.

    With ``guide_root``, use the same tolerant logical traversal as the guide writer.
    """
    selection = None if only is None else {path.resolve() for path in only}
    return _restamp_collection_assets(collection_dir, only=selection, guide_root=guide_root)


def _restamp_collection_assets(
    collection_dir: Path, *, only: AbstractSet[Path] | None, guide_root: Path | None
) -> bool:
    """Restamp assets using an already resolved selection of physical file paths."""
    collection_json = collection_dir / "collection.json"
    root = guide_root or _mirror_root(collection_dir)
    if contained_path(root, collection_json) is None or not collection_json.is_file():
        return False
    owned = (
        owned_item_hrefs(collection_json, within=root)
        if guide_root is None
        else guide_item_hrefs(collection_json, guide_root)
    )
    linked: dict[Path, list[Path]] = {}
    writable = set()
    for _href, path in owned:
        target = contained_path(root, path)
        if target is None:
            continue
        linked.setdefault(target, []).append(path)
        if writable_document_target(root, path) is not None:
            writable.add(target)
    changed_any = selected_item = False
    for target, paths in linked.items():
        if target not in writable:
            continue
        result = _restamp_document(target, paths, root, only)
        if result is None:
            continue
        data, selected, changed = result
        if guide_root is None and not is_stac_item(data):
            continue
        selected_item |= selected
        if selected:
            changed = declare_extensions_in_use(data) or changed
        if changed:
            write_json_atomic(target, data)
            changed_any = True
    collection_target = writable_document_target(root, collection_json)
    result = (
        _restamp_document(collection_target, [collection_json], root, only)
        if collection_target is not None
        else None
    )
    if result is not None and collection_target is not None:
        data, selected, changed = result
        if selected or selected_item:
            assets = data.get("assets")
            changed = (
                sync_file_extension(
                    data, assets if isinstance(assets, dict) else {}, collection_json, owned=owned
                )
                or changed
            )
            changed = declare_extensions_in_use(data) or changed
        if changed:
            write_json_atomic(collection_target, data)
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
                owned = _mirror_items(coll_path, run.catalog_root)
                if not owned:
                    continue
                require_mirror_destination(coll_path, run)

                generate_items_parquet(coll_path, state=run, owned=owned)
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


def collections_with_items(catalog_root: Path, *, include_invalid: bool = False) -> list[str]:
    """Find collections with items, optionally including failures for explicit mirror runs."""
    from portolan_core.stac_links import catalog_collections

    collections: list[str] = []
    for collection_id in catalog_collections(catalog_root):
        try:
            if count_items(catalog_root / collection_id, catalog_root=catalog_root) > 0:
                collections.append(collection_id)
        except (ValueError, OSError, InvalidStacObjectError):
            if include_invalid:
                collections.append(collection_id)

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
