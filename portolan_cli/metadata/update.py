"""Metadata update functions for STAC items, collections, and versions."""

from __future__ import annotations

import json
import logging
import re
from dataclasses import replace
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any

from portolan_cli.formats import RASTER, RASTER_EXTENSIONS
from portolan_core.json_io import write_json_atomic
from portolan_core.models.item import ItemModel
from portolan_core.versions import (
    Asset,
    read_versions,
    versions_asset_key,
    write_versions,
)

if TYPE_CHECKING:
    from portolan_cli.metadata.cog import COGMetadata
    from portolan_cli.preparation import PreparedItem
    from portolan_cli.raster_assets import DataFiles
    from portolan_core.config import ConfigSource
    from portolan_core.run_state import RunState

logger = logging.getLogger(__name__)

#: The band name ``extract_cog_metadata`` generates. A band called anything else
#: was named by a human, so the band refresh below keeps that name rather than
#: writing the placeholder back over it.
_GENERATED_BAND_NAME = re.compile(r"^band_\d+$")


def update_item_metadata(
    item_path: Path, file_path: Path, *, state: ConfigSource | None = None
) -> ItemModel:
    """Re-extract metadata from file and update existing STAC item."""
    # ``item`` imports the ``metadata`` package, which imports this module.
    from portolan_cli.item import _get_media_type
    from portolan_cli.raster_assets import is_data_asset, states_a_place

    # Validate both files exist
    if not file_path.exists():
        raise FileNotFoundError(f"Data file not found: {file_path}")
    if not item_path.exists():
        raise FileNotFoundError(f"Item file not found: {item_path}")

    # Load the raw item as the source of truth so nothing outside the refresh's
    # scope is dropped.
    item_data: dict[str, Any] = json.loads(item_path.read_text(encoding="utf-8"))

    # `datetime` is the acquisition time, not the file mtime; keep the item's value, or null.
    properties = item_data["properties"] = item_data.get("properties") or {}
    properties.setdefault("datetime", None)

    # Refresh the href/type of the file's asset in place, leaving any human-authored
    # title and all other assets untouched.
    assets: dict[str, Any] = item_data.get("assets") or {}
    item_data["assets"] = assets
    named = _asset_key_naming(assets, file_path)
    data_key = _find_data_asset_key(assets) or named or "data"
    key = named or data_key
    data_asset = assets.setdefault(key, {})
    # Keep the href spelling when it already names this file.
    if not _href_names(data_asset.get("href"), file_path):
        data_asset["href"] = file_path.name
    # Keep the registered media type; the local map lacks the COG profile suffix (PORTO-CORE-026).
    if not data_asset.get("type"):
        data_asset["type"] = _get_media_type(file_path)
    if key == data_key:
        data_asset.setdefault("roles", ["data"])

    # A preview or another file that is not data says nothing about the item.
    is_data = key == data_key or is_data_asset(data_asset)
    files = _data_files(item_data, item_path.parent) if is_data else None
    if file_path.suffix.lower() in RASTER_EXTENSIONS:
        raster = _raster_metadata(file_path)
        _refresh_raster_bands(data_asset, file_path, raster, state)
        # The item properties describe the first raster, which the others inherit from.
        if raster is not None and key == data_key:
            _refresh_grid(item_data, raster)
        if files is not None:
            _refresh_other_rasters(item_data, data_key, files)
    # A table has no extent, so it changes a bbox only when the item has none.
    if files is not None and (states_a_place(file_path) or not item_data.get("bbox")):
        _refresh_extent(item_data, file_path, key, files, is_first=key == data_key)

    # Atomic write, so a kill mid-write cannot leave a truncated item.json.
    write_json_atomic(item_path, item_data)

    return ItemModel.from_dict(item_data)


def _raster_metadata(file_path: Path) -> COGMetadata | None:
    """The metadata of a raster header, or None when the raster does not open."""
    # Imported here, because `portolan check` must not load rasterio early.
    import rasterio

    from portolan_cli.metadata.cog import extract_cog_metadata

    with rasterio.Env(GDAL_PAM_ENABLED="NO"):
        try:
            return extract_cog_metadata(file_path)
        except Exception:
            logger.warning("Raster metadata extraction failed for '%s'", file_path, exc_info=True)
            return None


def _refresh_grid(item_data: dict[str, Any], raster: COGMetadata) -> None:
    """Refresh the grid fields of an item, because a changed raster can have another grid."""
    from portolan_cli.stac import EXTENSION_URLS, projection_properties

    properties = item_data["properties"]
    if "raster:spatial_resolution" in properties:
        properties["raster:spatial_resolution"] = sum(raster.resolution) / 2
    fields = projection_properties(raster)
    # Portolan writes the shape beside the CRS. A CRS on its own is from a person, so it stays
    # when the raster has none.
    if fields or "proj:shape" in properties or "proj:transform" in properties:
        for name in ("code", "projjson", "bbox", "shape", "transform"):
            properties.pop(f"proj:{name}", None)
    properties.update(fields)

    url = EXTENSION_URLS["projection"]
    extensions = item_data["stac_extensions"] = item_data.get("stac_extensions") or []
    holders = [properties, *item_data["assets"].values()]
    declared = any(key.startswith("proj:") for holder in holders for key in holder)
    if declared and url not in extensions:
        extensions.append(url)
    elif not declared and url in extensions:
        extensions.remove(url)


def _data_files(item_data: dict[str, Any], item_dir: Path) -> DataFiles:
    """Read each local data file of an item."""
    from rashid_core.api import is_absolute_href

    from portolan_cli.catalog import find_catalog_root
    from portolan_cli.raster_assets import DataFiles, is_data_asset

    hrefs = {
        key: str(asset.get("href"))
        for key, asset in item_data["assets"].items()
        if is_data_asset(asset)
    }
    paths = {
        key: None if is_absolute_href(href) or not (item_dir / href).is_file() else item_dir / href
        for key, href in hrefs.items()
    }
    return DataFiles.read(paths, find_catalog_root(item_dir), None)


def _refresh_extent(
    item_data: dict[str, Any], file_path: Path, key: str, files: DataFiles, *, is_first: bool
) -> None:
    """Make the item bbox hold the changed file and the footprints of the other files."""
    from portolan_cli.item import _extract_geometry_from_file
    from portolan_cli.raster_assets import covering_bbox
    from portolan_core.bbox import bbox_geometry

    # This raises for a file with a wrong CRS, before anything is written.
    bbox, geometry = _extract_geometry_from_file(file_path)
    boxes: list[list[float] | None] = [box for other, box in files.boxes.items() if other != key]
    if key not in files.headers or files.headers[key].crs is not None:
        boxes.append(bbox)
    if files.unread - {key}:
        # The stored bbox is the only record of a file that was not read.
        boxes.append(item_data.get("bbox"))
    whole = covering_bbox(boxes)
    if whole is None and not is_first and item_data.get("bbox"):
        # No file states a CRS, so the bbox of the first one stands.
        return
    if whole is None or whole == bbox:
        item_data["bbox"], item_data["geometry"] = bbox, geometry
    elif whole != item_data.get("bbox"):
        item_data["bbox"], item_data["geometry"] = whole, bbox_geometry(whole)


def _refresh_other_rasters(item_data: dict[str, Any], data_key: str, files: DataFiles) -> None:
    """State the grid of each raster of an item that holds several files."""
    from portolan_cli.raster_assets import declare_grid_extensions, state_grids

    assets = item_data["assets"]
    state_grids(assets, item_data["properties"], files, files.headers.get(data_key))
    declared = declare_grid_extensions(item_data.get("stac_extensions"), assets.values())
    if declared:
        item_data["stac_extensions"] = declared


def _refresh_raster_bands(
    data_asset: dict[str, Any],
    file_path: Path,
    raster: COGMetadata | None,
    state: ConfigSource | None,
) -> None:
    """Refresh raster band metadata on the asset."""
    fresh = [] if raster is None else extract_raster_bands(file_path, state, raster=raster)
    if not fresh:
        logger.warning(
            "Could not re-extract bands from '%s'; keeping the recorded array",
            file_path.name,
        )
        return

    existing = data_asset.get("bands")
    if isinstance(existing, list) and len(existing) == len(fresh):
        fresh = [
            _merge_band(new, old) if isinstance(old, dict) else new
            for new, old in zip(fresh, existing, strict=True)
        ]

    data_asset["bands"] = fresh


def extract_raster_bands(
    file_path: Path,
    state: ConfigSource | None,
    scope: tuple[Path, Path] | None = None,
    raster: COGMetadata | None = None,
) -> list[dict[str, Any]]:
    """The ``bands`` array ``portolan add`` would write for this raster."""
    # Imported here: `preparation` imports this package (cycle), and `portolan check` must not load rasterio early.
    import rasterio

    from portolan_cli.preparation import (
        _add_statistics_to_properties,
        _extract_statistics_best_effort,
    )

    raster = raster or _raster_metadata(file_path)
    if raster is None:
        return []
    with rasterio.Env(GDAL_PAM_ENABLED="NO"):
        try:
            stac_properties = raster.to_stac_properties()
        except Exception:
            logger.warning("Band extraction failed for '%s'", file_path, exc_info=True)
            return []

        # Statistics are a configured enrichment, so they need the catalog whose
        # settings gate them. A raster outside any catalog gets the band shape only.
        catalog_root, collection_dir = scope or _statistics_scope(file_path)
        if catalog_root is not None:
            band_stats, parquet_stats = _extract_statistics_best_effort(
                file_path, RASTER, catalog_root, collection_path=collection_dir, state=state
            )
            # The statistics.enabled gate already ran, so the flag is always True.
            _add_statistics_to_properties(
                stac_properties, RASTER, band_stats, parquet_stats, stats_enabled=True
            )

    bands = stac_properties.get("bands")
    if not isinstance(bands, list):
        return []
    return [band for band in bands if isinstance(band, dict)]


def _statistics_scope(file_path: Path) -> tuple[Path | None, Path | None]:
    """The (catalog root, collection dir) a statistics setting resolves against."""
    from portolan_cli.catalog import find_catalog_root

    catalog_root = find_catalog_root(file_path.parent)
    if catalog_root is None:
        return None, None

    for parent in file_path.parents:
        if (parent / "collection.json").exists():
            return catalog_root, parent
        if parent == catalog_root:
            break
    return catalog_root, None


def _merge_band(fresh: dict[str, Any], existing: dict[str, Any]) -> dict[str, Any]:
    """Fresh band values over the recorded ones, keeping what pixels cannot say."""
    merged = {**existing, **fresh}

    name = existing.get("name")
    if isinstance(name, str) and name and not _GENERATED_BAND_NAME.match(name):
        merged["name"] = name

    return merged


def _tracked_asset_key(
    assets: dict[str, Asset],
    file_path: Path,
    collection_dir: Path,
) -> str | None:
    """The versions.json key that tracks ``file_path``, or None."""
    # Imported here: `detection` loads rasterio, which `portolan check` must not load early.
    from portolan_cli.metadata.detection import versions_asset_lookup_keys

    relative = versions_asset_key(file_path, collection_dir)
    for key in versions_asset_lookup_keys(file_path, collection_dir):
        if key in assets:
            return key
    for key, asset in assets.items():
        if asset.href and PurePath(asset.href).as_posix().endswith(relative):
            return key
    return None


def _href_names(href: Any, file_path: Path) -> bool:
    """Whether ``href`` already points at ``file_path``, whatever its spelling."""
    if not isinstance(href, str) or not href:
        return False
    resolved = (file_path.parent / href).resolve()
    return resolved == file_path.resolve()


def _asset_key_naming(assets: dict[str, Any], file_path: Path) -> str | None:
    """The key of the asset whose href names ``file_path``, or None."""
    for key, asset in assets.items():
        if isinstance(asset, dict) and _href_names(asset.get("href"), file_path):
            return key
    return None


def _find_data_asset_key(assets: dict[str, Any]) -> str | None:
    """The key of the first asset with the data role, or None."""
    for key, asset in assets.items():
        roles = asset.get("roles") if isinstance(asset, dict) else None
        if isinstance(roles, list) and "data" in roles:
            return key
    return None


def prepare_missing_item(
    file_path: Path, collection_path: Path, *, state: RunState | None = None
) -> tuple[Path, PreparedItem]:
    """Prepare a new STAC item for a file without metadata, as ``add`` does."""
    from portolan_cli.catalog import find_catalog_root
    from portolan_cli.preparation import prepare_item

    if not file_path.exists():
        raise FileNotFoundError(f"Data file not found: {file_path}")

    collection_json_path = collection_path / "collection.json"
    if not collection_json_path.exists():
        raise FileNotFoundError(f"collection.json not found: {collection_json_path}")

    catalog_root = find_catalog_root(collection_path) or collection_path.parent
    collection_path_id = collection_path.resolve().relative_to(catalog_root.resolve()).as_posix()
    in_collection_dir = file_path.parent.resolve() == collection_path.resolve()
    prepared = prepare_item(
        path=file_path,
        catalog_root=catalog_root,
        collection_id=collection_path_id,
        item_id=file_path.stem if in_collection_dir else None,
        state=state,
    )
    if prepared.item_json_path is None:
        raise FileNotFoundError(f"add writes no item for {file_path}; run portolan add")
    return catalog_root, prepared


def update_versions_tracking(
    file_path: Path, versions_path: Path, *, state: RunState | None = None
) -> None:
    """Refresh the file's checksum, size, and mtimes together in versions.json."""
    # Validate file exists
    if not file_path.exists():
        raise FileNotFoundError(f"Data file not found: {file_path}")

    from portolan_core.run_state import RunState

    run = state if state is not None else RunState.open(versions_path.parent.parent)

    # Read versions.json
    versions_file = read_versions(versions_path)

    # Get current version
    if not versions_file.versions:
        raise KeyError("No versions in versions.json")

    current_version = versions_file.versions[-1]

    # `add` keys an item-level asset `{item_id}/{filename}`, not the bare file name.
    collection_dir = versions_path.parent
    asset_name = _tracked_asset_key(current_version.assets, file_path, collection_dir)
    if asset_name is None:
        raise KeyError(
            f"Asset not found in versions.json: {versions_asset_key(file_path, collection_dir)}"
        )

    # A refreshed mtime certifies these bytes. Keeping the old hash or size
    # would make add/pull's stat fast path trust a false content record.
    checksum = run.checksum(file_path)
    current_stat = file_path.stat()
    current_mtime = current_stat.st_mtime

    # Refresh both mtime fields together and keep feature_count and schema_fingerprint.
    old_asset = current_version.assets[asset_name]
    updated_asset = replace(
        old_asset,
        sha256=checksum,
        size_bytes=current_stat.st_size,
        source_mtime=current_mtime,
        mtime=current_mtime,
    )

    # Create updated assets dict
    updated_assets = dict(current_version.assets)
    updated_assets[asset_name] = updated_asset

    # Create updated version
    updated_version = replace(current_version, assets=updated_assets)

    # Create updated versions list
    updated_versions = list(versions_file.versions[:-1])
    updated_versions.append(updated_version)

    # Create updated versions file
    updated_versions_file = replace(versions_file, versions=updated_versions)

    # Write updated versions.json
    write_versions(versions_path, updated_versions_file)
    run.invalidate(versions_path)
