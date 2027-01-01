"""Per-item preparation and conversion routing for the add pipeline."""

from __future__ import annotations

import contextlib
import copy
import fnmatch
import json
import logging
import shutil
from dataclasses import dataclass, field, replace
from glob import escape
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Literal, cast

import pystac
from pyarrow.types import is_null
from pyproj import CRS

from portolan_cli.collection_id import normalize_collection_id, validate_collection_id
from portolan_cli.conversion_config import (
    AUTO,
    PREDICTOR_COMPRESSIONS,
    CogSettings,
    VectorSettings,
    get_cog_settings,
    get_vector_settings,
    settings_override,
)
from portolan_cli.convert import (
    REWRITE_TEMP_INFIX,
    _produced_by,
    apply_vector_settings,
    claim_output,
    convert_with_handler,
    distinct_output_path,
    read_source,
    run_with_transient_convert_retry,
    with_provenance,
)
from portolan_cli.crs import _is_wgs84, measure_wgs84_bbox, transform_bbox_to_wgs84
from portolan_cli.formats import (
    current_run,
    in_run,
    invalidate,
    is_cloud_optimized_geotiff,
    is_geoparquet,
    remember,
)
from portolan_cli.metadata import (
    extract_band_statistics,
    extract_parquet_statistics,
    read_rewrite_fidelity,
    read_spatial_layout,
)
from portolan_cli.metadata.cog import COGMetadata
from portolan_cli.metadata.flatgeobuf import FlatGeobufMetadata, extract_flatgeobuf_metadata
from portolan_cli.metadata.geoparquet import (
    GeoParquetMetadata,
    RewriteFidelity,
    extract_geoparquet_metadata,
    geoparquet_metadata_of,
    open_footer,
)
from portolan_cli.metadata.pmtiles import PMTilesMetadata
from portolan_cli.metadata.statistics import embedded_statistics, is_lossy
from portolan_cli.metadata_yaml import (
    NodataMismatchError,
    apply_raster_nodata_defaults,
    apply_temporal_defaults,
    validate_metadata,
)
from portolan_cli.partitioning import PARTITION_COLUMNS
from portolan_cli.plugins.formats import FormatContext, extension_of, handler_for
from portolan_cli.raster_assets import (
    RASTER_SUFFIXES,
    DataFiles,
    covering_bbox,
    declare_grid_extensions,
    described_raster,
    is_data_asset,
    raster_header,
    shift_notice,
    state_grids,
)
from portolan_cli.readme import README_FILENAME
from portolan_cli.report import emit
from portolan_cli.scan.detect import is_filegdb
from portolan_cli.stac import (
    STEM_RANK_SOURCE,
    MergeStrategy,
    _declared_extensions,
    _require_wgs84,
    add_projection_extension,
    add_raster_extension,
    add_vector_extension,
    create_item,
    merge_table_columns,
    proj_code,
    projjson_of,
    stem_rank,
)
from portolan_cli.stac_io import current_extraction_io, validate_extraction_stac_destination
from portolan_cli.stac_parquet import (
    PARQUET_FILENAME,
    declare_extensions_in_use,
)
from portolan_cli.viz.pmtiles_links import PMTILES_MEDIA_TYPE, pmtiles_asset_key
from portolan_cli.viz.style import enrich_cog_assets
from portolan_core import extension_registry as _reg
from portolan_core.bbox import bbox_geometry
from portolan_core.checksums import (
    compute_checksum,
    compute_dir_checksum,
    compute_dir_size,
    file_fields_from,
)
from portolan_core.config import get_ignored_files, get_setting
from portolan_core.constants import ROLE_SOURCE, ROLE_VISUAL
from portolan_core.errors import (
    AssetKeyCollisionError,
    CRSMismatchError,
    CRSTransformError,
    InvalidBboxError,
    ItemFileTakenError,
    NoGeometryError,
    RewriteFidelityError,
)
from portolan_core.format_families import (
    RASTER,
    RASTER_EXTENSIONS,
    VECTOR,
)
from portolan_core.json_io import write_json_atomic
from portolan_core.run_state import RunState
from portolan_core.stac_links import (
    GDAL_PAM_SUFFIX,
    ItemFile,
    contained_asset_path,
    data_asset_key,
    file_href,
    href_file_name,
    href_names,
    local_file,
    local_item_path,
    owned_asset_index,
    resolve_href,
)
from portolan_core.trace import count, span
from portolan_core.versions import Asset, versions_asset_key

if TYPE_CHECKING:
    from collections.abc import Callable
    from collections.abc import Set as AbstractSet
    from datetime import datetime

    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_cli.plugins.formats import FormatHandler
    from portolan_core.config import ConfigSource

logger = logging.getLogger(__name__)

_TIME_PROPERTIES = ("datetime", "start_datetime", "end_datetime")


# Structural STAC/Portolan files, not user data. AGENTS.md is a rel="agents" link, not an asset.
IGNORED_FILES: frozenset[str] = frozenset(
    {
        "catalog.json",
        "collection.json",
        "versions.json",
        "AGENTS.md",
    }
)


# Extension-to-MIME-type mapping for asset files. Derived from the extension
# registry (the single source). Edit rows there, not this map.
_MEDIA_TYPE_MAP: dict[str, str] = _reg.field_map("media_type")


# Asset keys reserved for well-known roles, preferred over filename stems. Order sets
# collision priority: a taken key falls back to the stem.
_ROLE_KEYS: dict[str, str] = {
    "thumbnail": "thumbnail",
    "metadata": "metadata",
    "documentation": "documentation",
}


# Extension-to-role mapping from the extension registry; unknown extensions are "data".
_ROLE_MAP: dict[str, str] = _reg.field_map("role")


def _get_media_type(path: Path) -> str:
    """Determine MIME type from file extension."""
    return _MEDIA_TYPE_MAP.get(path.suffix.lower(), "application/octet-stream")


def _get_asset_role(path: Path) -> str:
    """Determine STAC asset role from file extension."""
    return _ROLE_MAP.get(path.suffix.lower(), "data")


def _is_never_an_asset(file_path: Path) -> bool:
    """Report whether a directory entry can never be a tracked asset."""
    if file_path.name.startswith("."):
        return True
    if file_path.is_symlink():
        return True
    if file_path.name.lower().endswith(GDAL_PAM_SUFFIX):
        return True
    return is_rewrite_temp(file_path)


@dataclass(frozen=True)
class _ScannedFile:
    """One file of an item directory, measured once."""

    path: Path
    checksum: str
    size: int
    media_type: str
    role: str


def ignored_by(file_path: Path, patterns: list[str]) -> str | None:
    """Return the first ``ignored_files`` pattern the file name matches, or None."""
    return next((p for p in patterns if fnmatch.fnmatch(file_path.name, p)), None)


def _foreign_collection_files(
    item_dir: Path, collection_dir: Path, item_id: str, state: RunState
) -> set[Path]:
    """Local assets registered by a nested collection or its items."""
    from portolan_core.collection_facts import read_object

    if item_dir.resolve() == collection_dir.resolve():
        return set()

    def files_of(base: Path, assets: dict[str, Any]) -> set[Path]:
        files = set()
        for asset in assets.values():
            href = asset.get("href") if isinstance(asset, dict) else None
            if not isinstance(href, str) or "://" in href:
                continue
            try:
                files.add(local_file(base, href))
            except (OSError, ValueError, RuntimeError):
                logger.warning("Invalid asset href %r in %s", href, base)
        return files

    nested = read_object(item_dir / "collection.json") or {}
    assets = nested.get("assets") if nested.get("type") == "Collection" else None
    foreign = files_of(item_dir, assets) if isinstance(assets, dict) else set()
    for item in _items_in(item_dir, state):
        if collection_dir.resolve() not in state.item_collections(item.path):
            foreign.update(files_of(item.path.parent, item.assets))
    current = ItemFile.read_stac(item_dir / f"{item_id}.json")
    if current is not None and collection_dir.resolve() in state.item_collections(current.path):
        foreign.difference_update(files_of(item_dir, current.assets))
    return foreign


def _scan_item_assets(
    item_dir: Path,
    item_id: str,
    primary_file: Path,
    collection_dir: Path,
    *,
    collection_id: str,
    exclude_paths: frozenset[Path] = frozenset(),
    conflicting_outputs: frozenset[Path] = frozenset(),
    include_paths: AbstractSet[Path] = frozenset(),
    collection_level: bool = False,
    ignored_patterns: list[str] | None = None,
    state: RunState | None = None,
    version_dir: Path | None = None,
) -> tuple[dict[str, pystac.Asset], dict[str, tuple[Path, str, int]], list[str]]:
    """Scan an item directory for all trackable assets."""
    state = state or RunState.open(collection_dir)
    resolved_dir = item_dir.resolve()
    in_collection_dir = resolved_dir == collection_dir.resolve()
    # Prune cross-item siblings only for collection-level (flat) scans. Resolve once, not per file.
    # The item JSON sits in item_dir, so an item's hrefs are bare names.
    href_prefix = "./" if collection_level else ""

    found = _items_in(item_dir, state) if in_collection_dir else []
    others = [item for item in found if collection_level or item.path.stem != item_id]
    stems = _primary_stems(others) | {primary_file.stem}
    other_items: dict[str, list[ItemFile]] = {}
    if collection_level:
        for item in others:
            for name in item.keys:
                other_items.setdefault(name, []).append(item)
    foreign = _foreign_collection_files(item_dir, collection_dir, item_id, state)
    collection_files = in_collection_dir or (item_dir / "collection.json").is_file()
    tracked = state.tracked_assets(version_dir or collection_dir)
    root = state.catalog_root.resolve()
    scanned: list[_ScannedFile] = []
    # Sorted, so the keys never depend on the filesystem listing order.
    for file_path in sorted(item_dir.iterdir()):
        if _is_never_an_asset(file_path):
            continue
        # Only exact source and output paths assigned to other batch items are excluded.
        if (
            file_path != primary_file
            and (
                resolved_dir / file_path.name in conflicting_outputs
                or (in_collection_dir and resolved_dir / file_path.name in exclude_paths)
            )
            and resolved_dir / file_path.name not in include_paths
        ):
            continue
        if file_path.name in IGNORED_FILES or state.owns_item(file_path):
            continue
        if file_path != primary_file and (
            file_path.resolve() in foreign
            or any(item.keys_of(file_path) for item in other_items.get(file_path.name, ()))
        ):
            continue
        if _owned_by(file_path, stems) not in (None, primary_file.stem):
            continue
        # The primary is the file this add publishes. The input filter already
        # accepted its source, so a pattern never drops it here.
        if file_path != primary_file and ignored_by(file_path, ignored_patterns or []):
            continue
        # The collection README is a rel="describedby" link, never an asset. The item mirror has
        # one writer, register_mirror_asset.
        if collection_files and file_path.name in (README_FILENAME, PARQUET_FILENAME):
            continue
        measured = _measure(file_path, state)
        if measured is not None:
            key = versions_asset_key(file_path, version_dir or collection_dir)
            href = file_path.resolve().relative_to(root).as_posix()
            record = tracked.get(key)
            if record is not None and record.href != href:
                raise AssetKeyCollisionError(collection_id, key, record.href, href)
            scanned.append(measured)

    stac_assets: dict[str, pystac.Asset] = {}
    for key, (scanned_file, role) in _resolve_assets(
        scanned, primary_file, collection_id=collection_id, collection_level=collection_level
    ).items():
        stac_assets[key] = pystac.Asset(
            href=f"{href_prefix}{file_href(scanned_file.path.name)}",
            media_type=scanned_file.media_type,
            roles=[role],
            # Titles come from metadata.yaml or survive from existing metadata via the merge.
            # file_fields_from, not file_fields: a FileGDB asset is a directory, measured by compute_dir_*.
            extra_fields=file_fields_from(scanned_file.checksum, scanned_file.size),
        )
    asset_files = {f.path.name: (f.path, f.checksum, f.size) for f in scanned}
    return stac_assets, asset_files, [str(f.path) for f in scanned]


def _distinct_stem(source: Path) -> str:
    """The stem of the distinct output name of ``source`` (``convert.claim_output``)."""
    return distinct_output_path(source, source.with_suffix(".parquet")).stem


def _items_in(directory: Path, state: RunState) -> list[ItemFile]:
    """The owned items in ``directory``, read once per run."""
    found = [
        state.memo("stac.item", path, ItemFile.read)
        for path in sorted(directory.glob("*.json"))
        if state.owns_item(path)
    ]
    return [item for item in found if item is not None]


def _primary_stems(items: list[ItemFile]) -> set[str]:
    """The stems of the data files of ``items``."""
    return {
        Path(name).stem
        for item in items
        for name, keys in item.keys.items()
        if item.primary in keys
    }


def _owned_by(file_path: Path, stems: set[str]) -> str | None:
    """The longest of ``stems`` that starts the name: ``a.b.tif`` belongs to ``a.b``, not to ``a``."""
    # A source belongs to the output that took its distinct name.
    if (distinct := _distinct_stem(file_path)) in stems:
        return distinct
    name = file_path.name
    prefixes = (name[:i] for i in range(len(name) - 1, 0, -1) if name[i] == ".")
    return next((prefix for prefix in prefixes if prefix in stems), None)


def _measure(file_path: Path, state: RunState | None = None) -> _ScannedFile | None:
    """Checksum and type one directory entry, or None when it is no asset."""
    if file_path.is_dir():
        # FileGDB directories are single container assets.
        if not is_filegdb(file_path):
            return None
        return _ScannedFile(
            file_path,
            state.checksum(file_path) if state is not None else compute_dir_checksum(file_path),
            compute_dir_size(file_path),
            "application/x-filegdb",
            "data",
        )
    if not file_path.is_file():
        # Sockets, devices, and the like.
        return None
    return _ScannedFile(
        file_path,
        state.checksum(file_path) if state is not None else compute_checksum(file_path),
        file_path.stat().st_size,
        _get_media_type(file_path),
        _get_asset_role(file_path),
    )


def _stem_rank(scanned_file: _ScannedFile, *, read_footer: bool) -> int:
    """Rank one content file. ``read_footer`` tells GeoParquet from a plain table."""
    return stem_rank(
        scanned_file.media_type,
        scanned_file.path.name,
        lambda: read_footer and not is_geoparquet(scanned_file.path),
    )


def _asset_group_stem(path: Path, stems: set[str]) -> str:
    """Keep a conversion source with its distinct output when present."""
    distinct = _distinct_stem(path)
    return distinct if distinct in stems else path.stem


def _resolve_assets(
    scanned: list[_ScannedFile], primary_file: Path, *, collection_id: str, collection_level: bool
) -> dict[str, tuple[_ScannedFile, str]]:
    """Give every scanned file one asset key and one role."""
    groups: dict[str, list[_ScannedFile]] = {}
    role_files: list[_ScannedFile] = []
    stems = {scanned_file.path.stem for scanned_file in scanned}
    for scanned_file in scanned:
        if scanned_file.role in _ROLE_KEYS:
            role_files.append(scanned_file)
            continue
        # A source whose output took the distinct name joins that output.
        stem = _asset_group_stem(scanned_file.path, stems)
        groups.setdefault(stem, []).append(scanned_file)

    resolved: dict[str, tuple[_ScannedFile, str]] = {}

    def claim(key: str, scanned_file: _ScannedFile, role: str) -> None:
        if key in resolved:
            key = scanned_file.path.name
        if key in resolved:
            holder = resolved[key][0].path.name
            raise AssetKeyCollisionError(collection_id, key, holder, scanned_file.path.name)
        resolved[key] = (scanned_file, role)

    # The primary's group goes first, so an item's primary gets ``data``.
    for stem in sorted(groups, key=lambda stem: stem != primary_file.stem):
        members = groups[stem]
        ranks = {f.path: _stem_rank(f, read_footer=len(members) > 1) for f in members}
        owner = min(
            (f for f in members if f.media_type != PMTILES_MEDIA_TYPE),
            default=None,
            key=lambda f: (
                not collection_level and f.path != primary_file,
                ranks[f.path],
                f.path != primary_file,
                f.path.name != f"{stem}.parquet",
                f.path.name,
            ),
        )
        converted = owner is not None and ranks[owner.path] < STEM_RANK_SOURCE
        for member in members:
            if member.media_type == PMTILES_MEDIA_TYPE:
                claim(pmtiles_asset_key(stem), member, ROLE_VISUAL)
            elif member is owner:
                is_primary = member.path == primary_file
                claim("data" if is_primary and not collection_level else stem, member, "data")
            elif converted and ranks[member.path] == STEM_RANK_SOURCE:
                claim(member.path.name, member, ROLE_SOURCE)
            else:
                claim(member.path.name, member, member.role)

    for scanned_file in role_files:
        role_key = _ROLE_KEYS[scanned_file.role]
        key = role_key if role_key not in resolved else scanned_file.path.stem
        claim(key, scanned_file, scanned_file.role)
    return resolved


@dataclass
class PreparedItem:
    """Result of prepare_item() — metadata extracted, ready for finalization."""

    item_id: str
    collection_id: str
    format_type: str | None
    bbox: list[float]
    asset_files: dict[str, tuple[Path, str, int]]
    item_json_path: Path | None  # None for collection-level vector assets
    is_collection_level_asset: bool = False
    stac_item: pystac.Item | None = None
    stac_assets: dict[str, pystac.Asset] | None = None  # For collection-level addition
    metadata: AllMetadata | None = None
    partition_metadata: dict[str, object] | None = None
    format_name: str | None = None
    # True when this run wrote the output and no file was there before. Only
    # such a file is safe to remove when a later step fails.
    created_output: bool = False
    # Versions.json source_path of each output, by output path: its source key, or its own key
    # if added as is. convert.claim_output reads it to tell a 0.8.0 output (no field) from an operator file.
    source_paths: dict[Path, str] = field(default_factory=dict)
    #: The file of the ``data`` asset in the item that this preparation replaced.
    earlier_data: Path | None = None
    #: Files of the batch that belong to other items, when the item lies in the collection directory.
    exclude_paths: frozenset[Path] = frozenset()
    conflicting_outputs: frozenset[Path] = frozenset()
    batch_files: frozenset[Path] = frozenset()
    force: bool = False
    measured_bands: list[dict[str, Any]] | None = None
    statistics_read: bool = False
    #: The versions owner when it differs from the STAC Collection.
    version_owner_id: str | None = None


def _pre_validate_geometry(path: Path) -> None:
    """Pre-validate that a file has valid geometry BEFORE any filesystem operations."""
    ext = path.suffix.lower()

    # Parquet: check GeoParquet metadata
    if ext == ".parquet":
        if not is_geoparquet(path):
            raise NoGeometryError(
                path=path.stem,
                reason="The source file may have no valid geometry.",
            )
        return

    # GeoJSON: check for features with geometry
    if ext in {".geojson", ".json"}:
        try:
            # Per RFC 7946: GeoJSON MUST be encoded as UTF-8
            with Path(path).open(encoding="utf-8") as f:
                data = json.load(f)

            # Check for features
            if data.get("type") == "FeatureCollection":
                features = data.get("features", [])
                if not features:
                    raise NoGeometryError(
                        path=path.stem,
                        reason="The source file has no features.",
                    )
                # Check that at least one feature has geometry
                has_geometry = any(f.get("geometry") is not None for f in features)
                if not has_geometry:
                    raise NoGeometryError(
                        path=path.stem,
                        reason="No features have geometry.",
                    )
            elif data.get("type") == "Feature" and data.get("geometry") is None:
                raise NoGeometryError(
                    path=path.stem,
                    reason="Feature has no geometry.",
                )
        except json.JSONDecodeError as err:
            raise ValueError(f"Invalid JSON in '{path}': {err}") from err
        return


def _cleanup_orphaned_output(output_path: Path, source_path: Path) -> None:
    """Remove a conversion output that gets no STAC record, and its GDAL sidecar."""
    if not output_path.exists() or output_path == source_path:
        return

    sidecar = output_path.with_name(output_path.name + GDAL_PAM_SUFFIX)
    try:
        output_path.unlink()
        logger.debug("Cleaned up orphaned conversion output: %s", output_path)
        # Never delete the source file.
        if sidecar.resolve() != source_path.resolve():
            sidecar.unlink(missing_ok=True)
    except OSError as cleanup_err:
        # Log but don't swallow the original error
        logger.warning("Failed to clean up orphaned file %s: %s", output_path, cleanup_err)


def _derive_item_id_and_asset_level(
    path: Path,
    collection_dir: Path,
    item_id: str | None,
) -> tuple[str, bool]:
    """Derive item ID and detect if asset is collection-level."""
    from portolan_cli.scan.detect import is_hive_partition_dir

    # If item_id is explicitly provided, treat as item-level (not collection-level)
    # This ensures --item-id creates a subdirectory structure
    if item_id is not None:
        # Validate item_id is a safe single path segment
        if not item_id or "/" in item_id or "\\" in item_id or item_id in {".", ".."}:
            raise ValueError(f"Invalid item_id '{item_id}': must be a single path segment")
        return item_id, False  # Explicit item_id = item-level structure

    # Auto-detect: collection-level if file is directly in collection directory
    is_collection_level_asset = path.parent.resolve() == collection_dir.resolve()

    # Hive partition directories in the path relative to the collection.
    try:
        relative_parts = list(path.parent.resolve().relative_to(collection_dir.resolve()).parts)
    except ValueError:
        relative_parts = []

    # Separate Hive partitions from regular directories
    hive_partitions: list[tuple[str, str]] = []  # (key, value) pairs
    non_hive_parts: list[str] = []
    for part in relative_parts:
        partition = is_hive_partition_dir(part)
        if partition is not None:
            hive_partitions.append(partition)
        else:
            non_hive_parts.append(part)

    # If path contains Hive partitions, apply special handling
    if hive_partitions:
        # A multi-level Hive path (year=2023/month=01/) needs the full relative path as item_id,
        # because path.parent.name repeats across branches.
        if len(hive_partitions) > 1 or non_hive_parts:
            # Multi-level partitions or mixed structure: use full relative path
            # e.g., year=2023/month=01/data.parquet -> item_id = "year=2023_month=01"
            item_id = "_".join(relative_parts)
        else:
            # Single-level Hive partition (most common case, e.g., kdtree):
            # Use parent directory name as item_id (existing behavior)
            item_id = path.parent.name
    elif is_collection_level_asset:
        # Item boundaries are directories: item_id is the parent directory name.
        # Collection-level assets use the file stem, to avoid collection/collection/ nesting.
        item_id = path.stem
    else:
        # Use parent directory name for item-level organization
        item_id = path.parent.name

    # Validate derived item_id
    if not item_id or "/" in item_id or "\\" in item_id or item_id in {".", ".."}:
        raise ValueError(f"Invalid item_id '{item_id}': must be a single path segment")

    return item_id, is_collection_level_asset


def _validate_collection_id(collection_id: str) -> None:
    """Validate collection ID for security and STAC compliance."""
    # First check: reject unsafe collection IDs (security check)
    # Forward slashes allowed for nested catalogs
    if (
        not collection_id
        or "\\" in collection_id
        or collection_id in {".", ".."}
        or any(part in {".", ".."} for part in collection_id.split("/"))
    ):
        raise ValueError(
            f"Invalid collection_id '{collection_id}': backslashes and. or .. segments not allowed"
        )

    # Second check: validate collection ID format per STAC spec
    is_valid, error_msg = validate_collection_id(collection_id)
    if not is_valid:
        suggestion = ""
        try:
            normalized = normalize_collection_id(collection_id)
            suggestion = f" Suggested: '{normalized}'"
        except ValueError:
            # Cannot normalize (e.g., all special characters)
            pass
        raise ValueError(f"Invalid collection ID '{collection_id}': {error_msg}.{suggestion}")


# Type alias for all supported metadata types
VectorMetadata = GeoParquetMetadata | PMTilesMetadata | FlatGeobufMetadata


AllMetadata = VectorMetadata | COGMetadata


def wgs84_bbox(metadata: AllMetadata, data_path: Path | None = None) -> list[float]:
    """Return the WGS84 bbox of a metadata object, for a STAC Item or Collection.

    Args:
        metadata: Metadata object with bbox attribute.
        data_path: Converted data file, when available, to measure the extent from instead of reprojecting the stored bbox.

    Returns:
        Bounding box as [min_x, min_y, max_x, max_y] in WGS84.
    """
    if isinstance(metadata, PMTilesMetadata):
        # PMTiles store bounds in WGS84 (4326), no transformation needed
        return list(metadata.bbox)  # type: ignore[arg-type]

    # The CRS is an EPSG/WKT string or a PROJJSON dict (GeoParquet stores a CRS with no
    # authority code as PROJJSON). pyproj reads both, so pass it through.
    crs_raw = getattr(metadata, "crs", None)
    source_crs = crs_raw if isinstance(crs_raw, (str, dict)) else None

    geometry_column = getattr(metadata, "geometry_column", None)
    if data_path is not None and geometry_column:
        measured = measure_wgs84_bbox(data_path, geometry_column, source_crs)
        if measured is not None:
            return list(measured)

    cell_size = metadata.resolution if isinstance(metadata, COGMetadata) else None
    return list(transform_bbox_to_wgs84(metadata.bbox, source_crs, cell_size=cell_size))  # type: ignore[arg-type]


def _warn_if_source_newer(source_path: Path, output_path: Path) -> None:
    """Warn if source file is newer than output (suggests --reconvert)."""
    if source_path.stat().st_mtime > output_path.stat().st_mtime:
        emit(
            "warn",
            f"Source file '{source_path.name}' is newer than converted output. "
            "Use --reconvert to re-convert from source.",
        )


def _convert_and_extract_metadata(
    path: Path,
    item_dir: Path,
    handler: FormatHandler,
    *,
    target: Path | None = None,
    catalog_root: Path | None = None,
    force: bool = False,
    reconvert: bool = False,
    state: RunState | None = None,
) -> tuple[Path, AllMetadata]:
    """Convert with the format handler and read the metadata."""
    if target is None:
        target = claim_output(path, handler.output_path(path, item_dir), state=state)
    in_place = target.resolve() == path.resolve()
    reconvert_method = getattr(handler, "reconvert", None)
    override = (
        settings_override(
            cog=get_cog_settings(catalog_root, state=state),
            vector=get_vector_settings(catalog_root, state=state),
        )
        if state is not None
        else contextlib.nullcontext()
    )

    with override:
        if force and not reconvert and target.exists():
            if not in_place:
                _warn_if_source_newer(path, target)
            output = target
            if extension_of(target) in handler.extensions:
                output = handler.convert(target, item_dir, catalog_root)
        elif reconvert and in_place and reconvert_method is not None:
            output = reconvert_method(path, catalog_root)
        else:
            output = convert_with_handler(
                handler, path, item_dir, catalog_root, target=target, state=state
            )
    # A converter that read its output put the metadata in the run memo.
    kind = f"{handler.name}.metadata"
    metadata = (
        state.memo(kind, output, handler.read_metadata)
        if state is not None
        else handler.read_metadata(output)
    )
    return output, cast("AllMetadata", metadata)


def _extract_statistics_best_effort(
    output_path: Path,
    format_type: str | None,
    catalog_root: Path,
    collection_path: Path | None = None,
    state: ConfigSource | None = None,
) -> tuple[list[Any] | None, dict[str, Any]]:
    """Extract statistics; None means the raster statistics read failed."""
    if not _setting("statistics.enabled", catalog_root, collection_path, state):
        return [], {}
    if format_type == RASTER:
        raster_mode = _setting("statistics.raster_mode", catalog_root, collection_path, state)
        mode = cast(
            "Literal['cached', 'approx', 'exact']",
            raster_mode if raster_mode in ("cached", "approx", "exact") else "approx",
        )

        def read(path: Path) -> list[Any] | None:
            try:
                return extract_band_statistics(path, mode=mode)
            except Exception:
                logger.debug("Statistics extraction failed for %s", path, exc_info=True)
                return None

        try:
            return (
                state.memo(f"cog.statistics.{mode}", output_path, read)
                if isinstance(state, RunState)
                else read(output_path),
                {},
            )
        except OSError:
            logger.debug("Statistics extraction failed for %s", output_path, exc_info=True)
            return None, {}
    try:
        return [], extract_parquet_statistics(output_path)
    except Exception:
        logger.debug("Statistics extraction failed for %s", output_path, exc_info=True)
        return [], {}


def _add_statistics_to_properties(
    stac_properties: dict[str, Any],
    format_type: str | None,
    band_stats: list[Any] | None,
    parquet_stats: dict[str, Any],
    stats_enabled: bool,
) -> None:
    """Add statistics to STAC properties in-place."""
    if not stats_enabled:
        return

    if format_type == RASTER and band_stats:
        for i, stats in enumerate(band_stats):
            index = getattr(stats, "band_index", None)
            band_index = index if isinstance(index, int) else i
            if band_index < len(stac_properties.get("bands", [])):
                stac_properties["bands"][band_index]["statistics"] = stats.to_stac_dict()
    elif format_type == VECTOR and parquet_stats:
        col_stats = {
            name: stat.to_stac_dict() for name, stat in parquet_stats.items() if stat.to_stac_dict()
        }
        if col_stats:
            stac_properties["table:column_statistics"] = col_stats


def _stored_times(previous: ItemFile | None) -> dict[str, Any]:
    """The temporal properties of the item on disk, or none when they are not a valid set."""
    if previous is None:
        return {}
    try:
        stored = previous.item["properties"]
        times = {key: stored[key] for key in _TIME_PROPERTIES if key in stored}
        # A null datetime needs both ends of the range.
        given = [key for key in times if times[key] is not None]
        required = _TIME_PROPERTIES[1:] if times["datetime"] is None else given
        parsed = {key: pystac.utils.str_to_datetime(times[key]) for key in required}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {}
    return {**{key: times[key] for key in required}, "datetime": parsed.get("datetime")}


def _data_changed(
    data_file: Path, collection_dir: Path, files: dict[str, tuple[Path, str, int]], state: RunState
) -> bool:
    """Whether a file differs from the last version that tracks it."""
    tracked = state.tracked_assets(collection_dir).get(
        versions_asset_key(data_file, collection_dir)
    )
    measured = files.get(data_file.name)
    return tracked is not None and measured is not None and tracked.sha256 != measured[1]


def _retains_primary(
    item: ItemFile | None,
    output: Path,
    source: Path,
    files: dict[str, tuple[Path, str, int]],
    state: RunState,
    batch_files: AbstractSet[Path] = frozenset(),
) -> bool:
    """Whether a different, recorded primary should keep describing the item."""
    if item is None or item.primary is None:
        return False
    named = set(item.keys_of(source)) | set(item.keys_of(output))
    if item.primary in named:
        return False
    primary = item.primary_file()
    if primary is not None and primary.parent == item.path.parent.resolve():
        return any(file.resolve() == primary for file, _, _ in files.values()) or (
            bool(named) and _retained_reference(item, primary, state, batch_files)
        )
    return bool(named)


def _retained_reference(
    item: ItemFile, file: Path, state: RunState, batch_files: AbstractSet[Path]
) -> bool:
    """Whether an eligible unscanned reference is shared or prepared in this item."""
    if (
        not file.is_file()
        or state.owns_item(file)
        or ignored_by(file, get_ignored_files(state.catalog_root, state=state))
    ):
        return False
    if file in batch_files:
        return True
    by_file, _ = state.memo(
        "owned.asset.index",
        state.catalog_root,
        lambda _: owned_asset_index(state.owned_item_paths()),
    )
    return any(other.path != item.path for other in by_file.get(file, ()))


def _unmeasured_assets(
    item: ItemFile,
    measured_keys: set[str],
    state: RunState,
    *,
    retain_primary: bool,
    batch_files: AbstractSet[Path] = frozenset(),
) -> dict[str, pystac.Asset]:
    """Keep nonlocal and shared references that the directory scan did not measure."""
    preserved: dict[str, pystac.Asset] = {}
    for key, record in item.assets.items():
        href = record.get("href") if isinstance(record, dict) else None
        if not isinstance(href, str) or not href:
            continue
        if key in measured_keys or (key == item.primary and not retain_primary):
            continue
        try:
            if (
                "://" not in href
                and local_file(item.path.parent, href).parent == item.path.parent.resolve()
            ):
                file = item.asset_file(key)
                if key != item.primary and (
                    file is None or not _retained_reference(item, file, state, batch_files)
                ):
                    continue
        except (OSError, ValueError, RuntimeError):
            logger.warning("Invalid asset href %r in %s", href, item.path)
        preserved[key] = pystac.Asset.from_dict(copy.deepcopy(record))
    return preserved


def _scan_keys(
    assets: dict[str, pystac.Asset],
    previous: ItemFile | None,
    primary_file: Path,
    collection_id: str,
    state: RunState,
    *,
    retain_primary: bool,
    batch_files: AbstractSet[Path] = frozenset(),
) -> dict[str, pystac.Asset]:
    """Reserve recorded asset keys before assigning keys to the rest of the scan."""
    if previous is None:
        return {}
    recorded = {
        key: previous.keys_of(resolve_href(primary_file.parent, asset.href))
        for key, asset in assets.items()
    }
    measured_keys = {old for keys in recorded.values() for old in keys}
    preserved = _unmeasured_assets(
        previous, measured_keys, state, retain_primary=retain_primary, batch_files=batch_files
    )
    matched: dict[str, pystac.Asset] = {}
    remaining: dict[str, pystac.Asset] = {}
    free_data_key = "data" not in preserved and (
        previous.primary == "data" or "data" not in previous.assets
    )
    for key, asset in assets.items():
        keys = recorded[key]
        if not retain_primary and key == "data" and previous.primary not in keys and free_data_key:
            keys = []
        if key != "data" and not retain_primary:
            keys = [old for old in keys if old != previous.primary]
        if keys:
            for old in keys:
                matched[old] = asset.clone()
        else:
            remaining[key] = asset
    for proposed, asset in remaining.items():
        key = proposed
        if (
            key in matched
            or key in preserved
            or (key == "data" and retain_primary and previous.primary != "data")
        ):
            key = href_file_name(asset.href)
        if key in matched or key in preserved:
            holder = (matched | preserved)[key]
            raise AssetKeyCollisionError(collection_id, key, holder.href, asset.href)
        matched[key] = asset

    primary_key = (
        previous.primary
        if retain_primary
        else next(
            (k for k, asset in matched.items() if asset.href == file_href(primary_file.name)), None
        )
    )
    assets.clear()
    if primary_key in matched:
        assets[primary_key] = matched.pop(primary_key)
    assets.update(matched)
    return preserved


def _merge_measured_asset(
    fresh: dict[str, Any],
    old: dict[str, Any],
    *,
    stats_enabled: bool | None = None,
    statistics_read: bool = False,
    prepared_output: bool = False,
) -> dict[str, Any]:
    """Keep authored fields and update the fields read from disk."""
    from portolan_cli.metadata.update import merge_raster_bands

    merged = {**old, **fresh, "href": old["href"]}
    old_roles = old.get("roles")
    fresh_roles = fresh.get("roles") or []
    if isinstance(old_roles, list) and old_roles:
        converts_to_source = "data" in old_roles and ROLE_SOURCE in fresh_roles
        promotes_source = prepared_output and old_roles == [ROLE_SOURCE] and "data" in fresh_roles
        if not (converts_to_source or promotes_source):
            merged["roles"] = old_roles
    bands = fresh.get("bands")
    if isinstance(bands, list):
        merged["bands"] = merge_raster_bands(
            bands, old.get("bands"), stats_enabled=stats_enabled, statistics_read=statistics_read
        )
    return merged


def _merge_item_properties(
    stated: dict[str, Any],
    fresh: dict[str, Any],
    metadata: AllMetadata | None,
    *,
    retain_primary: bool = False,
) -> dict[str, Any]:
    """Merge a primary's derived fields with the item's authored properties."""
    derived = stated if retain_primary else fresh
    properties = {
        **{key: value for key, value in fresh.items() if key not in _FILE_FIELDS},
        **{key: value for key, value in stated.items() if key not in _FILE_FIELDS},
        **{key: value for key, value in derived.items() if key in _FILE_FIELDS},
    }
    if retain_primary:
        return properties
    if isinstance(stated.get("table:columns"), list) and isinstance(
        metadata, (GeoParquetMetadata, FlatGeobufMetadata)
    ):
        properties["table:columns"] = merge_table_columns(
            stated["table:columns"], metadata.schema, MergeStrategy.SMART
        )
    if (
        "table:row_count" in stated
        and isinstance(metadata, (GeoParquetMetadata, FlatGeobufMetadata))
        and metadata.feature_count is not None
    ):
        properties["table:row_count"] = metadata.feature_count
    if (
        "table:primary_geometry" in stated
        and isinstance(metadata, GeoParquetMetadata)
        and metadata.geometry_column
    ):
        properties["table:primary_geometry"] = metadata.geometry_column
    return properties


def _merge_item_document(
    document: dict[str, Any],
    previous: ItemFile,
    metadata: AllMetadata | None,
    *,
    retain_primary: bool,
    stats_enabled: bool | None = None,
    statistics_read: bool = False,
    unmeasured_keys: AbstractSet[str] = frozenset(),
    output_path: Path,
) -> dict[str, Any]:
    """Replace measured fields while preserving authored document and asset metadata."""
    before = previous.item
    fresh_fields = _item_extension_fields(document)
    fresh = document["properties"]
    properties = _merge_item_properties(
        before.get("properties") or {}, fresh, metadata, retain_primary=retain_primary
    )
    if retain_primary:
        document["bbox"], document["geometry"] = before.get("bbox"), before["geometry"]
    for key in _TIME_PROPERTIES:
        properties.pop(key, None)
        if key in fresh:
            properties[key] = fresh[key]
    properties = {
        **{key: properties[key] for key in before.get("properties", {}) if key in properties},
        **properties,
    }
    assets = document["assets"]
    for key, asset in assets.items():
        if key in unmeasured_keys:
            continue
        matched = previous.keys_of(resolve_href(previous.path.parent, asset["href"]))
        old = (
            previous.assets.get(key)
            if key in matched
            else (previous.assets[matched[0]] if matched else None)
        )
        if old is not None:
            assets[key] = _merge_measured_asset(
                asset,
                old,
                stats_enabled=stats_enabled,
                statistics_read=statistics_read,
                prepared_output=href_names(previous.path.parent, asset["href"], output_path),
            )
    if retain_primary and previous.primary in assets:
        assets = {previous.primary: assets[previous.primary], **assets}
    merged = {
        **before,
        **document,
        "properties": properties,
        "assets": assets,
        "links": [
            link
            for link in before.get("links", document["links"])
            if link.get("rel") not in ("self", "root", "parent", "collection")
        ],
    }
    if retain_primary and "bbox" not in before:
        merged.pop("bbox", None)
    _reconcile_item_extensions(merged, before, fresh_fields)
    return merged


def _item_extension_fields(document: dict[str, Any]) -> dict[str, Any]:
    """Collect field names on an item, its assets, and their band arrays."""
    assets = [asset for asset in document.get("assets", {}).values() if isinstance(asset, dict)]
    return dict.fromkeys(
        [
            *document,
            *(document.get("properties") or {}),
            *(key for asset in assets for key in asset),
            *(
                key
                for asset in assets
                for band in (asset["bands"] if isinstance(asset.get("bands"), list) else [])
                if isinstance(band, dict)
                for key in band
            ),
        ]
    )


def _reconcile_item_extensions(
    document: dict[str, Any], before: dict[str, Any], fresh_fields: dict[str, Any] | None = None
) -> None:
    document["stac_extensions"] = _declared_extensions(
        list(
            dict.fromkeys(
                [*before.get("stac_extensions", ()), *document.get("stac_extensions", ())]
            )
        ),
        _item_extension_fields(before) | (fresh_fields or {}),
        _item_extension_fields(document),
        (),
    )


def _create_and_save_item(  # noqa: PLR0913 - item construction and refresh inputs
    *,
    item_id: str,
    bbox: list[float],
    item_datetime: datetime | None,
    stac_properties: dict[str, Any],
    stac_assets: dict[str, pystac.Asset],
    describe: Callable[[pystac.Item], None],
    metadata: AllMetadata,
    item_json_path: Path,
    preserved_assets: dict[str, pystac.Asset],
    data_changed: bool,
    retain_primary: bool,
    previous: ItemFile | None,
    stats_enabled: bool,
    statistics_read: bool,
    output_path: Path,
    save: bool = True,
) -> tuple[pystac.Item, Path | None, list[dict[str, Any]] | None]:
    """Create and save an item; return its previous primary and newly measured bands."""
    kept = {} if item_datetime is not None else _stored_times(previous)
    if kept and data_changed:
        times = [kept["datetime"]] if kept["datetime"] else [kept[k] for k in _TIME_PROPERTIES[1:]]
        shown = [t if isinstance(t, str) else pystac.utils.datetime_to_str(t) for t in times]
        emit(
            "info",
            f"The data of item '{item_id}' changed, and its datetime stays {' to '.join(shown)}. "
            "To set it, use --datetime",
        )
    item = create_item(
        item_id=item_id,
        bbox=bbox,
        datetime=item_datetime,
        properties=stac_properties,
        assets=stac_assets,
    )
    if kept:
        item.datetime = kept.pop("datetime")
        for key in _TIME_PROPERTIES[1:]:
            item.properties.pop(key, None)
        item.properties.update(kept)
    add_projection_extension(item, metadata)
    describe(item)
    for key, asset in preserved_assets.items():
        item.add_asset(key, asset)
    # The item carries file:* on its assets and may carry table:* statistics, so it declares those extensions.
    document = item.to_dict(include_self_link=False, transform_hrefs=False)
    measured_bands = next(
        (
            asset.get("bands")
            for asset in document["assets"].values()
            if isinstance(asset.get("bands"), list)
            and href_names(item_json_path.parent, asset.get("href"), output_path)
        ),
        None,
    )
    if save and previous is not None:
        document = _merge_item_document(
            document,
            previous,
            metadata,
            retain_primary=retain_primary,
            stats_enabled=stats_enabled,
            statistics_read=statistics_read,
            unmeasured_keys=preserved_assets.keys(),
            output_path=output_path,
        )
        for key in ("title", "description"):
            if key in stac_properties:
                document["properties"][key] = stac_properties[key]
        item = pystac.Item.from_dict(document, href=str(item_json_path), migrate=False)
    elif declare_extensions_in_use(document):
        item.stac_extensions = document["stac_extensions"]
    item.set_self_href(str(item_json_path))
    earlier_data = previous.primary_file() if save and previous is not None else None
    if save:
        item.save_object(stac_io=current_extraction_io())
    return item, earlier_data, measured_bands


def _apply_nodata_defaults_to_bands(
    stac_properties: dict[str, Any],
    metadata: COGMetadata,
    defaults: dict[str, Any],
    source_path: Path,
) -> None:
    """Apply nodata defaults from metadata.yaml to STAC band properties."""
    bands = stac_properties.get("bands", [])
    if not bands:
        return

    # Get current nodatavals from metadata extraction
    current_nodatavals = metadata.nodatavals or tuple(None for _ in range(len(bands)))

    # Apply defaults with strict checking (raises NodataMismatchError on mismatch)
    try:
        updated_nodatavals = apply_raster_nodata_defaults(
            defaults, current_nodatavals, band_count=len(bands), strict=True
        )
    except NodataMismatchError as e:
        raise NodataMismatchError(
            f"Error applying nodata defaults to '{source_path.name}': {e}"
        ) from e

    # Update bands with defaults where extraction returned None
    for i, band in enumerate(bands):
        # Only set if band doesn't already have nodata
        if (
            i < len(updated_nodatavals)
            and updated_nodatavals[i] is not None
            and band.get("nodata") is None
        ):
            band["nodata"] = updated_nodatavals[i]


def _setting(
    key: str, catalog_root: Path, collection_path: Path | None, state: ConfigSource | None
) -> Any:
    """Resolve a setting, through the run state when there is one."""
    if state is not None:
        return state.setting(key, collection_dir=collection_path)
    return get_setting(key, catalog_path=catalog_root, collection_path=collection_path)


def _stats_enabled(context: FormatContext) -> bool:
    return bool(
        _setting("statistics.enabled", context.catalog_root, context.collection_dir, context.state)
    )


def describe_raster_item(
    item: pystac.Item, output: Path, metadata: Any, context: FormatContext
) -> None:
    """Add the raster fields to a new item: render, band statistics, nodata, extension.

    The built-in COG handler calls this from ``describe_item``.

    Args:
        item: The new item.
        output: The COG.
        metadata: What ``extract_cog_metadata`` returned.
        context: Where the file sits.
    """
    # Enrich COG assets with render extension properties.
    enrich_cog_assets(item.assets, context.catalog_root, state=context.state)
    band_stats, _ = _extract_statistics_best_effort(
        output,
        RASTER,
        context.catalog_root,
        collection_path=context.collection_dir,
        state=context.state,
    )
    _add_statistics_to_properties(item.properties, RASTER, band_stats, {}, _stats_enabled(context))
    # Raster nodata defaults: applied to bands missing nodata values
    if context.defaults and isinstance(metadata, COGMetadata) and context.source is not None:
        _apply_nodata_defaults_to_bands(item.properties, metadata, context.defaults, context.source)
    href = file_href(output.name)
    asset_key = next((key for key, asset in item.assets.items() if asset.href == href), None)
    add_raster_extension(item, metadata, asset_key=asset_key)


def rank_collection_batch_assets(items: list[PreparedItem]) -> None:
    """Resolve competing stem keys and source roles across the collection's separate scans."""
    entries: list[tuple[int, str, _ScannedFile]] = []
    for index, prepared in enumerate(items):
        for key, asset in (prepared.stac_assets or {}).items():
            name = href_file_name(asset.href)
            stem = PurePosixPath(name).stem
            facts = prepared.asset_files.get(name)
            if (
                key not in (stem, name)
                or facts is None
                or asset.roles not in (["data"], [ROLE_SOURCE])
            ):
                continue
            file, checksum, size = facts
            scanned = _ScannedFile(
                file.resolve(), checksum, size, _get_media_type(file), _get_asset_role(file)
            )
            entries.append((index, key, scanned))

    stems = {scanned.path.stem for _, _, scanned in entries}
    claims: dict[str, list[tuple[int, str, _ScannedFile]]] = {}
    for index, key, scanned in entries:
        stem = _asset_group_stem(scanned.path, stems)
        claims.setdefault(stem, []).append((index, key, scanned))

    reassigned: dict[int, dict[str, tuple[str, str]]] = {}
    for stem, members in claims.items():
        files = {scanned.path: scanned for _, _, scanned in members}
        if len(files) <= 1 or not any(key == stem for _, key, _ in members):
            continue
        ranked = _resolve_assets(
            list(files.values()),
            min(files),
            collection_id=items[0].collection_id,
            collection_level=True,
        )
        keys_and_roles = {scanned.path: (key, role) for key, (scanned, role) in ranked.items()}
        for index, key, scanned in members:
            reassigned.setdefault(index, {})[key] = keys_and_roles[scanned.path]

    for index, assignments in reassigned.items():
        prepared = items[index]
        updated: dict[str, pystac.Asset] = {}
        for old_key, asset in (prepared.stac_assets or {}).items():
            if old_key in assignments:
                key, role = assignments[old_key]
                asset.roles = [role]
            else:
                key = old_key
            if key in updated:
                raise AssetKeyCollisionError(
                    prepared.collection_id, key, updated[key].href, asset.href
                )
            updated[key] = asset
        prepared.stac_assets = updated


def warn_about_longitudes(items: list[PreparedItem], state: RunState) -> None:
    """Say once per run that some web maps cut a raster with longitudes outside -180 to 180."""
    files = {
        path
        for item in items
        for path, _checksum, _size in item.asset_files.values()
        if path.suffix.lower() in RASTER_SUFFIXES
    }
    headers = {path: raster_header(path, state) for path in sorted(files)}
    notice = shift_notice({path: header for path, header in headers.items() if header is not None})
    if notice is not None:
        emit("warn", notice)


def complete_items(items: list[PreparedItem], catalog_root: Path, state: RunState) -> None:
    """Describe every file of each item, once all of its files are converted.

    ``prepare_item`` runs per file, so each file has its own copy of the item. All get one item.
    """
    groups: dict[Path, list[tuple[PreparedItem, pystac.Item]]] = {}
    for prepared in items:
        _drop_written_items(prepared, state)
        if prepared.item_json_path is not None and prepared.stac_item is not None:
            groups.setdefault(prepared.item_json_path, []).append((prepared, prepared.stac_item))
    for path, group in groups.items():
        # Workers finish in any order, and the data asset must not depend on it.
        group.sort(
            key=lambda entry: min(
                (file.resolve() for file in entry[0].source_paths), default=path.resolve()
            )
        )
        lead = _earlier_lead(group, path.stem, catalog_root, state)
        first, item = lead or _primary_preparation(group, path)
        collection_dir = catalog_root / Path(*first.collection_id.split("/"))
        version_dir = (
            state.collection_dir(first.version_owner_id)
            if first.version_owner_id
            else collection_dir
        )
        files = first.asset_files
        before = item.to_dict(include_self_link=False, transform_hrefs=False)
        if first.source_paths:
            others = group[0][0].exclude_paths
            outputs = {file.resolve() for member, _ in group for file in member.source_paths}
            outputs.update(file.resolve() for file in first.source_paths)
            group_paths = (
                outputs
                | {file for member, _ in group for file in member.batch_files}
                | {
                    (version_dir / source).resolve()
                    for member, _ in group
                    for source in member.source_paths.values()
                }
            )
            files = _rescan_assets(
                item,
                path,
                first,
                collection_dir,
                catalog_root,
                state,
                others,
                outputs,
                group_paths=group_paths,
            )
        _complete_raster_bands(item, path, group, lead, files, collection_dir, state)
        document = item.to_dict(include_self_link=False, transform_hrefs=False)
        _reconcile_item_extensions(document, before)
        item.stac_extensions = document["stac_extensions"]
        for prepared, _item in group:
            prepared.asset_files = files.copy()

        sources = _merged_sources(
            [prepared for prepared, _item in group], lead and lead[0], version_dir, state
        )
        for prepared, _item in group:
            prepared.stac_item = item
            prepared.bbox = list(item.bbox or [])
            prepared.source_paths = sources


def _primary_preparation(
    group: list[tuple[PreparedItem, pystac.Item]], path: Path
) -> tuple[PreparedItem, pystac.Item]:
    """Prefer the last preparation of the recorded primary, in conversion order."""
    first = group[0]
    primary = (
        first[0].earlier_data
        or ItemFile(
            path, first[1].to_dict(include_self_link=False, transform_hrefs=False)
        ).primary_file()
    )
    return next(
        (
            entry
            for entry in reversed(group)
            if any(file.resolve() == primary for file in entry[0].source_paths)
        ),
        first,
    )


def _complete_raster_bands(
    item: pystac.Item,
    path: Path,
    group: list[tuple[PreparedItem, pystac.Item]],
    lead: tuple[PreparedItem, pystac.Item] | None,
    files: dict[str, tuple[Path, str, int]],
    collection_dir: Path,
    state: RunState,
) -> None:
    """Assign the bands measured for each raster to the asset naming that raster."""
    from portolan_cli.metadata.update import merge_raster_bands

    recorded = {
        file.resolve(): (prepared.measured_bands, prepared.statistics_read)
        for prepared, _ in [*group, *([lead] if lead else [])]
        for file in prepared.source_paths
        if prepared.measured_bands is not None
    }
    measured = {file.resolve() for file, _, _ in files.values()}
    stats_enabled = bool(_setting("statistics.enabled", state.catalog_root, collection_dir, state))
    for asset in item.assets.values():
        if "://" in asset.href or not (
            "data" in (asset.roles or []) or "bands" in asset.extra_fields
        ):
            continue
        try:
            file = local_file(path.parent, asset.href).resolve()
        except (OSError, ValueError, RuntimeError):
            continue
        if file not in measured or file.suffix.lower() not in RASTER_EXTENSIONS:
            continue
        bands, statistics_read = recorded.get(file) or _read_bands(
            file, state.catalog_root, collection_dir, state
        )
        if bands:
            asset.extra_fields["bands"] = merge_raster_bands(
                bands,
                asset.extra_fields.get("bands"),
                stats_enabled=stats_enabled,
                statistics_read=statistics_read,
            )


def refresh_linked_items(items: list[PreparedItem], state: RunState) -> set[Path]:
    """Refresh every recorded reference and owner of the files measured by the batch."""
    prepared_objects: dict[int, list[PreparedItem]] = {}
    prepared_paths: set[Path] = set()
    measured_by_owner: dict[Path, set[Path]] = {}
    measured: dict[Path, tuple[Path, str, int]] = {}
    forced: set[Path] = set()
    for prepared in items:
        if prepared.item_json_path is not None and prepared.stac_item is not None:
            prepared_objects.setdefault(id(prepared.stac_item), []).append(prepared)
            prepared_paths.add(prepared.item_json_path.resolve())
        owner = state.collection_dir(prepared.collection_id).resolve()
        for facts in prepared.asset_files.values():
            file = facts[0].resolve()
            measured[file] = (file, facts[1], facts[2])
            measured_by_owner.setdefault(owner, set()).add(file)
            if prepared.force:
                forced.add(file)

    affected: set[Path] = set()
    cache = _LinkedOwnerCache(state, forced)
    for group in prepared_objects.values():
        first = group[0]
        if first.stac_item is None or first.item_json_path is None:
            continue
        item = ItemFile(
            first.item_json_path,
            first.stac_item.to_dict(include_self_link=False, transform_hrefs=False),
        )
        files = {
            referenced
            for key in item.assets
            if (referenced := item.asset_file(key)) is not None and referenced in measured
        }
        affected.update(
            _record_again(item, [measured[file] for file in files], group, measured_by_owner, cache)
        )

    by_file, _ = owned_asset_index(state.owned_item_paths() - prepared_paths)
    related: dict[Path, list[tuple[Path, str, int]]] = {}
    for file, facts in measured.items():
        for item in by_file.get(file, ()):
            related.setdefault(item.path, []).append(facts)
    for path, facts_list in related.items():
        found = ItemFile.read_stac(path)
        if found is not None:
            affected.update(_record_again(found, facts_list, [], measured_by_owner, cache))
    return affected


def _drop_written_items(prepared: PreparedItem, state: RunState) -> None:
    """Drop each asset that this batch replaced with an item after the scan of ``prepared``."""
    item = prepared.stac_item
    assets = (item.assets if item is not None else prepared.stac_assets) or {}
    directory = (
        prepared.item_json_path.parent
        if prepared.item_json_path is not None
        else state.collection_dir(prepared.collection_id)
    )
    for name, (file, _checksum, _size) in list(prepared.asset_files.items()):
        if state.owns_item(file):
            del prepared.asset_files[name]
            for key in [k for k, a in assets.items() if href_names(directory, a.href, file)]:
                del assets[key]


def _refresh_linked_grids(
    document: dict[str, Any], old: ItemFile, state: RunState, *, preserve_unread: bool = True
) -> None:
    """Keep the grids and union of an item with more than one data file."""
    from portolan_cli.metadata.update import _data_files, _refresh_other_rasters

    data_assets = [asset for asset in document["assets"].values() if is_data_asset(asset)]
    if len(data_assets) <= 1:
        return
    files = _data_files(document, old.path.parent, state)
    primary = data_asset_key(document["assets"]) or ""
    if files.headers:
        _refresh_other_rasters(document, primary, files)
    if document.get("geometry") is None or primary in files.unread:
        return
    boxes = list(files.boxes.values())
    if preserve_unread and files.unread and isinstance(old.item.get("bbox"), list):
        boxes.append(old.item["bbox"])
    bbox = covering_bbox(boxes)
    if bbox is not None and bbox != document.get("bbox"):
        document["bbox"], document["geometry"] = bbox, bbox_geometry(bbox)


def _record_again(
    item: ItemFile,
    measured: list[tuple[Path, str, int]],
    prepared: list[PreparedItem],
    measured_by_owner: dict[Path, set[Path]],
    cache: _LinkedOwnerCache,
) -> set[Path]:
    """Update an item's remaining references and every valid collection owner."""
    from portolan_cli.metadata.update import merge_raster_bands

    state = cache.state

    document = copy.deepcopy(item.item)
    related = [(file, checksum, size) for file, checksum, size in measured if item.keys_of(file)]
    valid, changes = _linked_owner_changes(item, related, measured_by_owner, cache)

    affected: set[Path] = set(changes)
    measured_here = {
        file.resolve() for member in prepared for file, _, _ in member.asset_files.values()
    }
    for file, checksum, size in related:
        if file not in valid:
            continue
        fields = file_fields_from(checksum, size)
        for key in item.keys_of(file):
            asset = document["assets"][key]
            changed = not fields.items() <= asset.items()
            refresh = changed or (file in cache.forced and file not in measured_here)
            if not refresh:
                continue
            asset.update(fields)
            owner = max(
                valid[file],
                key=lambda directory: (
                    file in measured_by_owner.get(directory, ()),
                    len(directory.parts),
                ),
            )
            if file.suffix.lower() in RASTER_EXTENSIONS and (
                data_asset_key({key: asset}) is not None or "bands" in asset
            ):
                bands, statistics_read = _read_bands(file, state.catalog_root, owner, state)
                if bands:
                    asset["bands"] = merge_raster_bands(
                        bands,
                        asset.get("bands"),
                        stats_enabled=bool(
                            _setting("statistics.enabled", state.catalog_root, owner, state)
                        ),
                        statistics_read=statistics_read,
                    )
            if key == item.primary and (changed or file.suffix.lower() not in RASTER_EXTENSIONS):
                _refresh_linked_primary(document, file, owner, state)

    if document != item.item:
        _refresh_linked_grids(document, item, state)
        _reconcile_item_extensions(document, item.item)
    document_changed = document != item.item
    if document_changed:
        if prepared:
            refreshed = pystac.Item.from_dict(document, href=str(item.path), migrate=False)
            for member in prepared:
                member.stac_item = refreshed
                member.bbox = list(refreshed.bbox or [])
        else:
            validate_extraction_stac_destination(item.path)
            write_json_atomic(item.path, document)
    # A prepared item can already be newer than another owner's mirror.
    if prepared or document_changed:
        affected.update(owner for owners in valid.values() for owner in owners)
    prepared_owners = {state.collection_dir(member.collection_id).resolve() for member in prepared}
    other_owners = affected - prepared_owners
    for owner_dir in other_owners | changes.keys():
        state.stage(
            owner_dir.relative_to(state.catalog_root.resolve()).as_posix(),
            assets=changes.get(owner_dir, {}),
        )
        cache.tracked[owner_dir].update(changes.get(owner_dir, {}))
    return other_owners


@dataclass
class _LinkedOwnerCache:
    """One mutable tracked snapshot and one validation per owner and file."""

    state: RunState
    forced: set[Path] = field(default_factory=set)
    tracked: dict[Path, dict[str, Asset]] = field(default_factory=dict)
    keys: dict[tuple[Path, Path], str | None] = field(default_factory=dict)

    def key(self, owner: Path, file: Path) -> str | None:
        if owner not in self.tracked:
            self.tracked[owner] = self.state.tracked_assets(owner)
        pair = owner, file
        if pair not in self.keys:
            try:
                self.keys[pair] = self.state.require_local_asset_key(
                    file, owner, tracked=self.tracked[owner]
                )
            except ValueError as err:
                logger.warning("Cannot refresh %s: %s", file, err)
                self.keys[pair] = None
        return self.keys[pair]


def _linked_owner_changes(
    item: ItemFile,
    related: list[tuple[Path, str, int]],
    measured_by_owner: dict[Path, set[Path]],
    cache: _LinkedOwnerCache,
) -> tuple[dict[Path, set[Path]], dict[Path, dict[str, Asset]]]:
    """Validate the exact version key in each owner before refreshing a linked asset."""
    valid: dict[Path, set[Path]] = {}
    changes: dict[Path, dict[str, Asset]] = {}
    for owner_dir in cache.state.item_collections(item.path):
        for file, checksum, size in related:
            key = cache.key(owner_dir, file)
            if key is None:
                continue
            valid.setdefault(file, set()).add(owner_dir)
            if file.resolve() in measured_by_owner.get(owner_dir, ()):
                continue
            record = cache.tracked[owner_dir].get(key)
            if record is not None and (record.sha256, record.size_bytes) != (checksum, size):
                changes.setdefault(owner_dir, {})[key] = replace(
                    record, sha256=checksum, size_bytes=size, mtime=file.stat().st_mtime
                )

    return valid, changes


def _refresh_linked_primary(
    document: dict[str, Any], file: Path, owner: Path, state: RunState
) -> None:
    """Refresh the linked primary's measured footprint and format properties."""
    handler = handler_for(file, state.catalog_root, state=state)
    if handler is None:
        return
    try:
        with in_run(state):
            metadata = cast(
                "AllMetadata", state.memo(f"{handler.name}.metadata", file, handler.read_metadata)
            )
        fresh = create_item(
            item_id=document["id"],
            bbox=wgs84_bbox(metadata, file),
            properties=metadata.to_stac_properties(),
        )
        add_projection_extension(fresh, metadata)
        if handler.family == RASTER:
            add_raster_extension(fresh, metadata)
        else:
            handler.describe_item(
                fresh,
                file,
                metadata,
                FormatContext(
                    catalog_root=state.catalog_root,
                    collection_dir=owner,
                    source=file,
                    defaults=state.metadata(owner).get("defaults", {}),
                    state=state,
                ),
            )
    except Exception:
        logger.warning(
            "Cannot refresh footprint of %s from %s", document["id"], file, exc_info=True
        )
        return
    document["bbox"], document["geometry"] = fresh.bbox, fresh.geometry
    stated = document["properties"]
    properties = _merge_item_properties(stated, fresh.properties, metadata)
    for key in _TIME_PROPERTIES:
        properties.pop(key, None)
        if key in stated:
            properties[key] = stated[key]
    document["properties"] = properties
    document["stac_extensions"] = list(
        dict.fromkeys([*document.get("stac_extensions", []), *fresh.stac_extensions])
    )


def describe_again(item_path: Path, data_file: Path, collection_dir: Path, state: RunState) -> bool:
    """Describe an item from another of its data files. The fields that a person wrote stay."""
    if not state.owns_item(item_path):
        return False
    root = state.catalog_root.resolve()
    before = json.loads(item_path.read_text(encoding="utf-8"))
    try:
        prepared = prepare_item(
            path=data_file,
            catalog_root=root,
            collection_id=collection_dir.relative_to(root).as_posix(),
            item_id=item_path.stem,
            describe_only=item_path,
            state=state,
        )
    except Exception:
        logger.warning("Cannot describe %s from %s", item_path, data_file, exc_info=True)
        return False
    if prepared.stac_item is None:
        return False
    after = prepared.stac_item.to_dict(include_self_link=False, transform_hrefs=False)
    # A file that no add has seen is in no version, so the item does not list it yet.
    listed = ItemFile(item_path, before)
    assets = dict(before["assets"])
    described = {}
    successor_key = data_asset_key({key: listed.assets[key] for key in listed.keys_of(data_file)})
    for asset in after["assets"].values():
        successor = href_names(data_file.parent, asset["href"], data_file)
        for old in listed.keys_of(resolve_href(data_file.parent, asset["href"])):
            if old not in assets:
                continue
            stated_asset = assets.pop(old)
            # Only one data reference becomes the primary; aliases keep their keys and roles.
            new = (
                "data"
                if successor
                and "data" not in listed.assets
                and "data" not in described
                and old == successor_key
                else old
            )
            described[new] = _merge_measured_asset(
                {**asset, **stated_asset, "roles": asset.get("roles", [])},
                stated_asset,
                prepared_output=successor and old == successor_key,
            )
    stated = before.get("properties") or {}
    properties = _merge_item_properties(stated, after["properties"], prepared.metadata)
    merged_assets = {**assets, **described}
    document = {
        **before,
        "bbox": after["bbox"],
        "geometry": after["geometry"],
        "properties": properties,
        "assets": merged_assets,
        "stac_extensions": after.get("stac_extensions", []),
    }
    _refresh_linked_grids(document, listed, state, preserve_unread=False)
    _reconcile_item_extensions(document, before, _item_extension_fields(after))
    validate_extraction_stac_destination(item_path)
    write_json_atomic(item_path, document)
    return True


# The item properties derived from the primary file.
_FILE_FIELDS = frozenset(
    {
        "proj:epsg",
        "proj:code",
        "proj:projjson",
        "proj:bbox",
        "proj:shape",
        "proj:transform",
        "table:columns",
        "table:primary_geometry",
        "table:row_count",
        "table:column_statistics",
        "vector:geometry_types",
        "raster:spatial_resolution",
        "geoparquet:geometry_type",
        "geoparquet:geometry_types",
        "geoparquet:feature_count",
        "flatgeobuf:geometry_type",
        "flatgeobuf:feature_count",
        "pmtiles:min_zoom",
        "pmtiles:max_zoom",
        "pmtiles:tile_type",
        "pmtiles:center",
        "pmtiles:layers",
    }
)


def _comes_from(output: Path, source: Path, state: RunState) -> bool:
    """Whether the file says that ``source`` made it. A source can be gone since then."""
    try:
        return bool(_produced_by(output, source, state))
    except OSError:
        return False


def _merged_sources(
    members: list[PreparedItem], lead: PreparedItem | None, version_dir: Path, state: RunState
) -> dict[Path, str]:
    """The source of each file of an item, from the copies of the item and the last version.

    A file that is its own source was added as is. The batch and the last version can say more.
    """
    tracked = state.tracked_assets(version_dir)
    sources: dict[Path, str] = {}
    for member in members:
        for file, source in member.source_paths.items():
            if file not in sources or source != versions_asset_key(file, version_dir):
                sources[file] = source
    for file, checksum, _size in members[0].asset_files.values():
        key = versions_asset_key(file, version_dir)
        recorded = tracked[key].source_path if key in tracked else None
        if not recorded or recorded == sources.get(file):
            continue
        if file not in sources or (
            sources[file] == key
            and (
                checksum == tracked[key].sha256 or _comes_from(file, version_dir / recorded, state)
            )
        ):
            sources[file] = recorded
    for file, source in (lead.source_paths if lead else {}).items():
        if source != versions_asset_key(file, version_dir):
            sources[file] = source
        sources.setdefault(file, source)
    return sources


def _earlier_lead(
    group: list[tuple[PreparedItem, pystac.Item]], stem: str, catalog_root: Path, state: RunState
) -> tuple[PreparedItem, pystac.Item] | None:
    """Prepare the earlier data file of an item when this batch holds only its other files."""
    batch = {path for prepared, _item in group for path in prepared.source_paths}
    measured = {
        file.resolve() for prepared, _ in group for file, _, _ in prepared.asset_files.values()
    }
    earlier = {
        prepared.earlier_data
        for prepared, _item in group
        if prepared.earlier_data is not None
        and prepared.item_json_path is not None
        and prepared.earlier_data.parent == prepared.item_json_path.parent
        and prepared.earlier_data in measured
        and prepared.earlier_data not in batch
    }
    ignored = get_ignored_files(catalog_root, state=state)
    first, item = group[0]
    if item.geometry is None:
        return None
    for path in sorted(p for p in earlier if not ignored_by(p, ignored)):
        try:
            handler = handler_for(path, catalog_root, state=state)
            in_place = handler is not None and handler.output_path(path, path.parent) == path
            lead = prepare_item(
                path=path,
                catalog_root=catalog_root,
                collection_id=first.collection_id,
                title=item.properties.get("title"),
                description=item.properties.get("description"),
                # The file name of an item can differ from its id.
                item_id=stem,
                item_datetime=item.datetime,
                version_owner_id=first.version_owner_id,
                exclude_sibling_paths=first.exclude_paths,
                conflicting_outputs=first.conflicting_outputs,
                batch_files=first.batch_files,
                state=state,
                describe_only=first.item_json_path if in_place else None,
            )
        except Exception:
            logger.warning("Cannot read %s again; it is no longer the data asset", path)
            logger.debug("Preparation failed", exc_info=True)
            continue
        if lead.stac_item is not None:
            lead.item_id = lead.stac_item.id = first.item_id
            lead.stac_item.datetime = item.datetime
            for key in _TIME_PROPERTIES[1:]:
                lead.stac_item.properties.pop(key, None)
                if key in item.properties:
                    lead.stac_item.properties[key] = item.properties[key]
            previous = ItemFile(
                first.item_json_path or path,
                item.to_dict(include_self_link=False, transform_hrefs=False),
            )
            document = _merge_item_document(
                lead.stac_item.to_dict(include_self_link=False, transform_hrefs=False),
                previous,
                lead.metadata,
                retain_primary=False,
                output_path=next(iter(lead.source_paths)),
                statistics_read=lead.statistics_read,
                stats_enabled=bool(
                    _setting(
                        "statistics.enabled",
                        catalog_root,
                        state.collection_dir(first.collection_id),
                        state,
                    )
                ),
            )
            lead.stac_item = pystac.Item.from_dict(
                document, href=str(first.item_json_path), migrate=False
            )
            return lead, lead.stac_item
    return None


def _rescan_assets(
    item: pystac.Item,
    item_json_path: Path,
    first: PreparedItem,
    collection_dir: Path,
    catalog_root: Path,
    state: RunState,
    exclude_paths: frozenset[Path],
    outputs: set[Path],
    *,
    group_paths: set[Path],
) -> dict[str, tuple[Path, str, int]]:
    """List and measure the files of an item again. A later file of the batch changed them."""
    item_dir = item_json_path.parent
    assets, files, _paths = _scan_item_assets(
        item_dir,
        item_json_path.stem,
        next(iter(first.source_paths)),
        collection_dir,
        collection_id=first.collection_id,
        exclude_paths=exclude_paths,
        conflicting_outputs=first.conflicting_outputs,
        include_paths=group_paths,
        ignored_patterns=get_ignored_files(catalog_root, state=state),
        state=state,
        version_dir=state.collection_dir(first.version_owner_id)
        if first.version_owner_id
        else collection_dir,
    )
    enrich_cog_assets(assets, catalog_root, state=state)
    current = ItemFile(item_json_path, item.to_dict(include_self_link=False, transform_hrefs=False))
    primary_file = next(iter(first.source_paths))
    retain_primary = _retains_primary(
        current, primary_file, primary_file, files, state, group_paths
    )
    assets.update(
        _scan_keys(
            assets,
            current,
            primary_file,
            first.collection_id,
            state,
            retain_primary=retain_primary,
            batch_files=group_paths,
        )
    )
    for key, asset in assets.items():
        known = current.assets.get(key)
        if known is not None and (
            known.get("href") == asset.href
            or key in current.keys_of(resolve_href(item_json_path.parent, asset.href))
        ):
            item.add_asset(
                key,
                pystac.Asset.from_dict(
                    _merge_measured_asset(
                        asset.to_dict(),
                        known,
                        prepared_output=current.asset_file(key) in outputs,
                    )
                ),
            )
        else:
            item.add_asset(key, asset)
    item.assets = {key: item.assets[key] for key in assets}
    if current.primary in item.assets:
        item.assets = {current.primary: item.assets[current.primary], **item.assets}
    return files


def _read_bands(
    path: Path, catalog_root: Path, collection_dir: Path, state: RunState
) -> tuple[list[dict[str, Any]], bool]:
    """Read the bands and statistics outcome of a raster not prepared in this batch."""
    from portolan_cli.metadata.update import read_raster_bands

    bands, statistics_read = read_raster_bands(path, state, scope=(catalog_root, collection_dir))
    defaults = state.metadata(collection_dir).get("defaults") or {}
    # A default that lists another number of bands does not apply to this file.
    with contextlib.suppress(NodataMismatchError):
        stated = tuple(band.get("nodata") for band in bands)
        values = apply_raster_nodata_defaults(defaults, stated, len(bands))
        for band, value in zip(bands, values, strict=True):
            if value is not None:
                band.setdefault("nodata", value)
    return bands, statistics_read


def describe_item_rasters(items: list[PreparedItem], state: RunState, catalog_root: Path) -> None:
    """Make each item describe all of its files. ``complete_items`` gives one item per path first.

    The item properties describe one raster. Each other raster states the grid fields that differ.
    """
    groups: dict[Path, list[PreparedItem]] = {}
    for prepared in items:
        if prepared.item_json_path is not None and prepared.stac_item is not None:
            groups.setdefault(prepared.item_json_path, []).append(prepared)
    for path, group in groups.items():
        item = cast("pystac.Item", group[0].stac_item)
        paths = {
            key: contained_asset_path(catalog_root, path.parent, asset.href)
            for key, asset in item.assets.items()
            if is_data_asset({"href": asset.href, "roles": asset.roles})
        }
        if len(paths) <= 1 and len(group) == 1:
            continue
        files = DataFiles.read(paths, catalog_root, state)
        fields = {key: asset.extra_fields for key, asset in item.assets.items()}
        first = described_raster(files.headers, item.properties)
        changed = state_grids(fields, item.properties, files, first)
        item.stac_extensions = declare_grid_extensions(item.stac_extensions, changed)
        primary = data_asset_key({key: asset.to_dict() for key, asset in item.assets.items()})
        if item.geometry is None or primary in files.unread:
            continue
        placed = [prepared.bbox for prepared in group if _is_placed(prepared)]
        # Without a CRS on any file, the bbox of the first file stands. The shared item holds it.
        bbox = (
            covering_bbox(
                [
                    *placed,
                    *files.boxes.values(),
                    *([item.bbox] if files.unread and item.bbox else []),
                ]
            )
            or item.bbox
            or group[0].bbox
        )
        item.bbox, item.geometry = bbox, bbox_geometry(bbox)
        for prepared in group:
            prepared.bbox = bbox


def _is_placed(prepared: PreparedItem) -> bool:
    """Whether the file of an item states its CRS. Pixel numbers can look like degrees."""
    return not (isinstance(prepared.metadata, COGMetadata) and prepared.metadata.crs is None)


def describe_vector_item(
    item: pystac.Item, output: Path, metadata: Any, context: FormatContext
) -> None:
    """Add the vector fields to a new item: column statistics and the vector extension.

    The built-in GeoParquet handler calls this from ``describe_item``.

    Args:
        item: The new item.
        output: The GeoParquet file.
        metadata: What ``extract_geoparquet_metadata`` returned.
        context: Where the file sits.
    """
    _, parquet_stats = _extract_statistics_best_effort(
        output,
        VECTOR,
        context.catalog_root,
        collection_path=context.collection_dir,
        state=context.state,
    )
    _add_statistics_to_properties(
        item.properties, VECTOR, [], parquet_stats, _stats_enabled(context)
    )
    add_vector_extension(item, metadata)


def _with_own_proj_codes(
    assets: dict[str, pystac.Asset],
    directory: Path,
    primary: Path,
    metadata: AllMetadata,
    state: RunState,
) -> dict[str, pystac.Asset]:
    """Give each data asset the CRS of its own file. The files of a collection can differ."""
    readers: dict[str, tuple[str, Callable[[Path], object]]] = {
        ".parquet": ("geoparquet.metadata", extract_geoparquet_metadata),
        ".fgb": ("flatgeobuf.metadata", extract_flatgeobuf_metadata),
    }
    for asset in assets.values():
        path = directory / href_file_name(asset.href)
        kind, read = readers.get(path.suffix.lower(), ("", None))
        if "data" not in (asset.roles or []):
            continue
        own: object = metadata if path == primary else None
        if own is None and read is not None:
            try:
                own = state.memo(kind, path, read)
            except Exception:
                # A damaged sibling must not stop this add. Its own add reports it.
                logger.debug("No CRS for %s", path, exc_info=True)
        code = proj_code(own)
        if code is not None:
            asset.extra_fields["proj:code"] = code
        elif hasattr(own, "crs") and getattr(own, "has_geo", True):
            # The projection extension gives null to a file whose CRS is unknown or has no code.
            asset.extra_fields["proj:code"] = None
            projjson = projjson_of(own.crs)
            if projjson is not None:
                asset.extra_fields["proj:projjson"] = projjson
    return assets


def _item_bbox(
    metadata: AllMetadata,
    path: Path,
    output_path: Path,
    *,
    created_output: bool,
    collection_level: bool,
) -> list[float]:
    """Return the WGS84 bbox of an item, or remove a new output and raise."""
    try:
        if not metadata.bbox:
            raise NoGeometryError(
                path=metadata.id if hasattr(metadata, "id") else path.stem,
                reason="The source file may have no valid geometry.",
            )
        bbox = wgs84_bbox(metadata, output_path)
        # Collection extents filter invalid asset bboxes when they aggregate.
        return bbox if collection_level else _require_wgs84(bbox)
    except (NoGeometryError, CRSTransformError, CRSMismatchError, InvalidBboxError):
        if created_output:
            _cleanup_orphaned_output(output_path, path)
        raise


def _item_document(
    data_file: Path,
    item_dir: Path,
    item_id: str,
    *,
    reuse: bool,
    collection_level: bool,
    collection_dir: Path,
    state: RunState,
    recorded_item: tuple[Path, str] | None = None,
) -> tuple[Path, str]:
    """The item file and id for ``data_file``: with ``reuse``, those of the item it already has."""
    path = item_dir / f"{item_id}.json"
    if recorded_item is not None:
        path, item_id = recorded_item
        if path.parent.resolve() != item_dir.resolve():
            raise ValueError(f"Cannot re-describe {path} from data in {item_dir}")
        item = ItemFile.read_stac(path)
    elif collection_level:
        return path, item_id
    elif reuse:
        item = _item_for(
            data_file,
            item_id,
            [
                item
                for item in _items_in(item_dir, state)
                if collection_dir.resolve() in state.item_collections(item.path)
            ],
        )
    else:
        item = next(
            (
                found
                for found in _items_in(item_dir, state)
                if collection_dir.resolve() in state.item_collections(found.path)
                and found.item.get("id") == item_id
            ),
            None,
        )
        if item is None and state.owns_item(path):
            raise ItemFileTakenError(path.name)
    _require_free(item.path if item is not None else path, state, collection_dir=collection_dir)
    if item is None:
        return path, item_id
    found_id = str(item.item.get("id") or item_id) if reuse and recorded_item is None else item_id
    href = _data_href(item)
    if "://" in href and not item.keys_of(data_file):
        emit("info", f"Item '{found_id}' now names {data_file.name} on disk in place of {href}")
    return item.path, found_id


def _require_free(
    path: Path, state: RunState | None = None, *, collection_dir: Path | None = None
) -> None:
    """Refuse an item destination occupied by a file the catalog does not own."""
    if (
        path.name in IGNORED_FILES
        or path.is_symlink()
        or (state is not None and local_item_path(state.catalog_root, path) is None)
    ):
        raise ItemFileTakenError(path.name)
    if not path.exists():
        return
    owners = state.item_collections(path) if state is not None else frozenset()
    if (
        not owners
        or (collection_dir is not None and collection_dir.resolve() not in owners)
        or ItemFile.read_stac(path) is None
    ):
        raise ItemFileTakenError(path.name)


def _data_href(item: ItemFile) -> str:
    href = item.assets[item.primary].get("href") if item.primary else None
    return href if isinstance(href, str) else ""


def _item_for(data_file: Path, item_id: str, items: list[ItemFile]) -> ItemFile | None:
    """The item in a directory that a data file belongs to. The only item takes a new file."""
    items = sorted(items, key=lambda item: item.path.stem not in (item_id, data_file.stem))
    named = [item for item in items if item.keys_of(data_file)]
    of_url = [
        item
        for item in items
        if "://" in _data_href(item) and item.primary in item.keys.get(data_file.name, ())
    ]
    found = [
        *(item for item in named if item.primary in item.keys_of(data_file)),
        *of_url,
        *named,
        *(item for item in items if item.path.stem == item_id),
        *(items if len(items) == 1 else ()),
    ]
    return next(iter(found), None)


def _owned_conflicts(previous: ItemFile | None, conflicts: frozenset[Path]) -> set[Path]:
    """The conflicting destinations this Item explicitly names."""
    if previous is None or not conflicts:
        return set()
    return {
        file
        for key in previous.assets
        if (file := previous.asset_file(key)) is not None and file in conflicts
    }


def prepare_item(  # noqa: PLR0913, PLR0914, PLR0915 - per-file pipeline inputs and steps
    *,
    path: Path,
    catalog_root: Path,
    collection_id: str,
    title: str | None = None,
    description: str | None = None,
    item_id: str | None = None,
    item_datetime: datetime | None = None,
    force: bool = False,
    reconvert: bool = False,
    exclude_sibling_paths: frozenset[Path] = frozenset(),
    conflicting_outputs: frozenset[Path] = frozenset(),
    describe_only: Path | None = None,
    version_owner_id: str | None = None,
    state: RunState | None = None,
    recorded_item: tuple[Path, str] | None = None,
    batch_files: AbstractSet[Path] = frozenset(),
) -> PreparedItem:
    """Prepare files for addition (convert, extract metadata, create STAC item).

    With ``describe_only``, describe the existing item in memory without conversion or writes.
    """
    # Step 1: Validate inputs
    _validate_collection_id(collection_id)

    handler = handler_for(path, catalog_root, state=state)
    if handler is None:
        raise ValueError(f"Unsupported format: {path.suffix}")

    # Every footer read of this item goes through the run memo, so the source is hashed once.
    if state is None:
        state = RunState.open(catalog_root)
    with in_run(state):
        _pre_validate_geometry(path)

    # Step 2: Set up paths
    collection_dir = catalog_root / Path(*collection_id.split("/"))
    version_dir = state.collection_dir(version_owner_id) if version_owner_id else collection_dir
    item_id_resolved, is_collection_level_asset = (
        (recorded_item[1], False)
        if recorded_item is not None and item_id is None
        else _derive_item_id_and_asset_level(path, collection_dir, item_id)
    )
    item_dir = path.parent

    # Verify item_dir is inside collection_dir (security check)
    try:
        item_dir.resolve().relative_to(collection_dir.resolve())
    except ValueError as err:
        raise ValueError(
            f"File '{path}' is not inside collection '{collection_id}'. "
            f"Expected path under '{collection_dir}'."
        ) from err

    collection_level = is_collection_level_asset and handler.asset_level == "collection"

    # Step 3: Convert and extract metadata. The output never replaces a file
    # that the source did not make (claim_output).
    if describe_only is not None:
        item_json_path = describe_only
        target = output_path = planned_output = path
        created_output = False
        with in_run(state):
            metadata = cast("AllMetadata", handler.read_metadata(path))
    else:
        state.require_local_asset_key(path, version_dir)
        planned_output = handler.output_path(path, item_dir)
        target = claim_output(path, planned_output, state=state)
        state.require_local_asset_key(target, version_dir)
        item_json_path, item_id_resolved = _item_document(
            target,
            item_dir,
            item_id_resolved,
            reuse=item_id is None and not is_collection_level_asset,
            collection_level=collection_level,
            collection_dir=collection_dir,
            state=state,
            recorded_item=recorded_item,
        )
        created_output = not target.exists()
        with in_run(state):
            output_path, metadata = _convert_and_extract_metadata(
                path,
                item_dir,
                handler,
                target=target,
                catalog_root=catalog_root,
                force=force,
                reconvert=reconvert,
                state=state,
            )
    created_output = created_output and output_path == target
    source_paths = {output_path: versions_asset_key(path, version_dir)}
    if isinstance(metadata, GeoParquetMetadata) and output_path.is_file():
        # The handler API takes no state. Give the run the footer the handler
        # read, so finalization does not read it again.
        state.memo("geoparquet.metadata", output_path, lambda _path: metadata)

    # Step 3b: Load metadata.yaml defaults (for temporal/nodata when source lacks them)
    metadata_yaml = state.metadata(collection_dir)
    defaults = metadata_yaml.get("defaults", {})

    # Validate defaults section if present (fail fast on invalid config)
    if defaults:
        defaults_errors = [
            e for e in validate_metadata({"defaults": defaults}) if "defaults" in e.lower()
        ]
        if defaults_errors:
            raise ValueError(
                "Invalid metadata.yaml defaults configuration:\n"
                + "\n".join(f" - {e}" for e in defaults_errors)
            )

    # Step 4: Extract and transform bbox
    bbox = _item_bbox(
        metadata,
        path,
        output_path,
        created_output=created_output,
        collection_level=collection_level,
    )

    # Step 5: Scan assets and compute statistics
    try:
        previous = (
            None
            if collection_level
            else (state.original_item(item_json_path) or ItemFile.read_stac(item_json_path))
        )
        exclude_paths = exclude_sibling_paths if item_id is None else frozenset()
        conflicting_outputs |= {planned_output.resolve()} - {target.resolve()}
        batch_files = frozenset(batch_files) | _owned_conflicts(previous, conflicting_outputs)
        stac_assets, asset_files, _asset_paths = _scan_item_assets(
            item_dir=item_dir,
            item_id=item_json_path.stem,
            primary_file=output_path,
            collection_dir=collection_dir,
            collection_id=collection_id,
            exclude_paths=exclude_paths,
            conflicting_outputs=conflicting_outputs,
            include_paths=batch_files | {path.resolve(), output_path.resolve()},
            collection_level=collection_level,
            ignored_patterns=get_ignored_files(catalog_root, state=state),
            state=state,
            version_dir=version_dir,
        )
        retain_primary = describe_only is None and _retains_primary(
            previous, output_path, path, asset_files, state, batch_files
        )
        preserved_assets = _scan_keys(
            stac_assets,
            previous,
            output_path,
            collection_id,
            state,
            retain_primary=retain_primary,
            batch_files=batch_files,
        )
    except AssetKeyCollisionError:
        # The add stops before any STAC or versions.json write. A file this
        # run converted goes too, so the add leaves the directory as it was.
        if created_output and output_path != path:
            output_path.unlink(missing_ok=True)
        raise

    # Step 6: build STAC properties; the handler adds its format fields when it describes the item.
    stac_properties = metadata.to_stac_properties()
    if title:
        stac_properties["title"] = title
    if description:
        stac_properties["description"] = description

    # Step 6b: Apply metadata.yaml defaults
    # Temporal defaults: applied when no --datetime flag was provided
    effective_datetime = item_datetime
    if effective_datetime is None and defaults:
        effective_datetime = apply_temporal_defaults(defaults)

    # Step 7: collection-level vector assets go straight into collection.json; others get an item.json.
    if collection_level:
        # Collection-level vector asset: no item.json
        return PreparedItem(
            item_id=item_id_resolved,
            collection_id=collection_id,
            format_type=handler.family,
            bbox=bbox,
            asset_files=asset_files,
            item_json_path=None,  # No item.json for collection-level vector
            is_collection_level_asset=True,
            stac_item=None,
            stac_assets=_with_own_proj_codes(stac_assets, item_dir, output_path, metadata, state),
            metadata=metadata,
            format_name=handler.name,
            created_output=created_output,
            source_paths=source_paths,
            version_owner_id=version_owner_id,
            force=force,
        )

    # Item-level: create STAC item and save item.json
    stats_enabled = bool(_setting("statistics.enabled", catalog_root, collection_dir, state))
    statistics_read = (
        handler.family == RASTER
        and stats_enabled
        and _extract_statistics_best_effort(
            output_path, RASTER, catalog_root, collection_dir, state
        )[0]
        is not None
    )
    item, earlier_data, measured_bands = _create_and_save_item(
        item_id=item_id_resolved,
        bbox=bbox,
        item_datetime=effective_datetime,
        stac_properties=stac_properties,
        stac_assets=stac_assets,
        describe=lambda item: handler.describe_item(
            item,
            output_path,
            metadata,
            FormatContext(
                catalog_root=catalog_root,
                collection_dir=collection_dir,
                source=path,
                defaults=defaults,
                state=state,
            ),
        ),
        metadata=metadata,
        item_json_path=item_json_path,
        preserved_assets=preserved_assets,
        data_changed=describe_only is None
        and _data_changed(output_path, version_dir, asset_files, state),
        retain_primary=retain_primary,
        previous=previous,
        stats_enabled=stats_enabled,
        statistics_read=statistics_read,
        output_path=output_path,
        save=describe_only is None,
    )

    if describe_only is None:
        state.mark_item_written(item_json_path, collection_dir)
    return PreparedItem(
        item_id=item_id_resolved,
        collection_id=collection_id,
        format_type=handler.family,
        bbox=bbox,
        asset_files=asset_files,
        item_json_path=item_json_path,
        is_collection_level_asset=is_collection_level_asset,
        stac_item=item,
        metadata=metadata,
        format_name=handler.name,
        created_output=created_output,
        source_paths=source_paths,
        earlier_data=earlier_data,
        version_owner_id=version_owner_id,
        force=force,
        measured_bands=measured_bands,
        statistics_read=statistics_read,
        # With an --item-id, the rasters of the directory are one item.
        exclude_paths=exclude_paths,
        conflicting_outputs=conflicting_outputs,
        batch_files=frozenset(batch_files),
    )


def is_rewrite_temp(path: Path) -> bool:
    """Report whether a path is the scratch file of an in-place rewrite."""
    return REWRITE_TEMP_INFIX in path.name


def _needs_spatial_rewrite(
    source: Path | pq.ParquetFile, settings: VectorSettings, *, reconvert: bool = False
) -> bool:
    """Decide whether an existing Parquet file must be rewritten on ``add``."""
    layout = read_spatial_layout(source)
    if not layout.is_geoparquet:
        return False
    if reconvert:
        return True
    if not settings.add_bbox:
        return False
    return not layout.has_bbox_covering


def convert_vector(
    source: Path,
    dest_dir: Path,
    catalog_root: Path | None = None,
    *,
    reconvert: bool = False,
    strict: bool = False,
    settings: VectorSettings | None = None,
    partition_dir: Path | None = None,
) -> Path:
    """Convert a vector file to GeoParquet.

    Args:
        source: Source vector file.
        dest_dir: Destination directory.
        catalog_root: Catalog root, for reading ``conversion.vector`` settings. None uses the built-in defaults.
        reconvert: True when the operator asked to re-convert from source, which rewrites a Parquet file whatever its footer already declares.
        strict: Raise when a Parquet rewrite fails, and do not keep the file with a warning.
        settings: Explicit vector settings. None reads them from the catalog.
        partition_dir: Directory for Hive partitions by the configured spatial index. It applies only to a non-Parquet source, when the settings set ``partition`` and a spatial index.

    Returns:
        Path to the output GeoParquet file, or ``partition_dir`` when the
        table was written as partitions.
    """
    from portolan_cli.convert import (
        only_layer,
        repair_shapefile_encoding_sidecar,
        write_partition_directory,
    )

    claim_state = (
        RunState.open(catalog_root) if catalog_root is not None and current_run() is None else None
    )
    output_path = claim_output(source, dest_dir / f"{source.stem}.parquet", state=claim_state)
    if settings is None:
        settings = get_vector_settings(catalog_root)

    # A shapefile with a missing or wrong .cpg converts with the right encoding.
    if source.suffix.lower() == ".shp":
        repair_shapefile_encoding_sidecar(source)

    # Check if already GeoParquet
    if source.suffix.lower() == ".parquet":
        same_file = source.resolve() == output_path.resolve()
        # One footer read answers both questions. The file closes before the rewrite swaps a sibling
        # over it, because an open handle blocks the replace on Windows.
        footer = open_footer(source)
        try:
            needs = footer is not None and _needs_spatial_rewrite(
                footer, settings, reconvert=reconvert
            )
            before = read_rewrite_fidelity(footer) if footer is not None and needs else None
        finally:
            if footer is not None:
                footer.close()
        if not needs:
            if not same_file:
                shutil.copy2(source, output_path)
                invalidate(output_path)
            return output_path

        reason = "re-convert requested" if reconvert else "it carries no bbox covering column"
        _announce_rewrite(source, reason)
        if same_file:
            # A single-file collection keeps its data in place: write a sibling and swap it in,
            # because geoparquet-io cannot write the file it reads.
            _rewrite_or_keep(source, settings, before, strict=strict)
        else:
            # Copy first, then rewrite the copy. Converting straight into `output_path` would skip
            # `_assert_rewrite_kept_everything`, so a `.parquet` source could lose its CRS.
            shutil.copy2(source, output_path)
            invalidate(output_path)
            _rewrite_or_keep(output_path, settings, before, strict=strict)
        return output_path

    # A non-Parquet source: convert with the geoparquet-io fluent API inside the shared retry,
    # so a transient DuckDB "Query interrupted" does not fail a bulk add.
    if not (settings.partition and settings.spatial_index != "none"):
        partition_dir = None
    resolved = settings
    layer = only_layer(source)

    def _run() -> None:
        table = apply_vector_settings(
            read_source(source, layer), resolved, partitioned=partition_dir is not None
        )
        if partition_dir is None:
            with_provenance(table, source).write(str(output_path))
        else:
            write_partition_directory(table, source, partition_dir, resolved)

    run_with_transient_convert_retry(_run, source_name=source.name)

    return output_path if partition_dir is None else partition_dir


# Above this size the rewrite is slow enough that the operator should know why `add`
# stalls and that it needs free space. The rewrite still runs.
LARGE_REWRITE_WARN_BYTES = 1024 * 1024 * 1024


def _announce_rewrite(source: Path, reason: str) -> None:
    """Tell the operator a rewrite starts, and how much work it is."""
    # The notice is user-facing and goes through the output writer (stderr in JSON mode).
    # Do not demote it to logging.info.
    from portolan_cli.utils import format_size

    size_bytes = source.stat().st_size
    size = format_size(size_bytes)
    emit("info", f"Rewriting {source.name} ({size}): {reason}")
    if size_bytes >= LARGE_REWRITE_WARN_BYTES:
        emit(
            "warn",
            f"{source.name} is {size}. The rewrite reads, sorts, and writes the "
            f"whole file, and needs {size} of free space while it runs. Set "
            f"add_bbox: false in .portolan/config.yaml to skip it.",
        )


def _rewrite_or_keep(
    source: Path, settings: VectorSettings, before: RewriteFidelity | None, *, strict: bool = False
) -> None:
    """Rewrite a GeoParquet in place, or keep it and say why the rewrite failed."""
    try:
        _rewrite_parquet_in_place(source, settings, before)
    except RewriteFidelityError as err:
        if strict:
            raise
        covered = read_spatial_layout(source).has_bbox_covering
        report = "" if covered else ". 'portolan check' will still report this file."
        emit("warn", f"Kept {source.name} as it is: it would lose {err.lost}{report}")
    except Exception as err:  # a copy is better than a failed add
        if strict:
            raise
        logger.info("Rewrite of %s failed: %s", source, err, exc_info=True)
        emit("warn", f"Kept {source.name} as it is: geoparquet-io could not rewrite it ({err})")


def _rewrite_parquet_in_place(
    source: Path, settings: VectorSettings, before: RewriteFidelity | None
) -> None:
    """Rewrite a GeoParquet file with the vector settings applied."""
    temp_path = source.with_name(f".{source.stem}{REWRITE_TEMP_INFIX}.parquet")

    def _run() -> None:
        table = apply_vector_settings(read_source(source), settings)
        table.write(str(temp_path))

    try:
        # A prior attempt can leave a memo entry after deleting its scratch
        # file. Its next incarnation may reuse the same stat key.
        invalidate(temp_path)
        run_with_transient_convert_retry(_run, source_name=source.name)
        # One footer read gives the gate and the item metadata. The footer closes before the
        # replace, because an open handle blocks it on Windows.
        footer = open_footer(temp_path)
        try:
            rewritten = footer if footer is not None else temp_path
            _assert_rewrite_kept_everything(
                source,
                rewritten,
                before,
                # A quadkey sort adds the same column as a quadkey index.
                index_columns={
                    PARTITION_COLUMNS.get(name) for name in (settings.spatial_index, settings.sort)
                },
            )
            metadata = geoparquet_metadata_of(footer) if footer is not None else None
        finally:
            if footer is not None:
                footer.close()
        _assert_rows_unchanged(source, temp_path, before)
        temp_path.replace(source)
        invalidate(source)
        if footer is not None and metadata is not None:
            remember("parquet.footer", source, footer)
            remember("geoparquet.metadata", source, metadata)
        for name, kind in before.types.items() if before is not None else ():
            # The guard lets a time zone change only to UTC.
            if (zone := getattr(kind, "tz", None)) not in (None, "UTC"):
                emit("warn", f"Column '{name}' is now in UTC. It was in {zone}.")
    finally:
        temp_path.unlink(missing_ok=True)


def _same_crs(before: Any, after: Any) -> bool:
    """Report whether two GeoParquet ``crs`` values mean the same thing."""
    if before == after:
        return True
    try:
        return bool(CRS.from_user_input(before) == CRS.from_user_input(after))
    except Exception:  # an unparsable CRS is not a proven match
        return False


def _means_wgs84(crs: Any) -> bool:
    """Report whether a GeoParquet ``crs`` value means WGS84."""
    try:
        return _is_wgs84(CRS.from_user_input(crs))
    except Exception:  # an unparsable CRS is not provably WGS84
        return False


def _keeps_instants(source: Path, name: str, before: pa.DataType, after: pa.DataType) -> bool:
    """Report whether a column with a time zone kept each instant when it became UTC in us."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if after != pa.timestamp("us", "UTC") or getattr(before, "tz", None) is None:
        return False
    count("parquet.opens")
    # Not DuckDB: it reads ns in microseconds and hides the loss.
    with pq.ParquetFile(source) as parquet:
        try:
            for batch in parquet.iter_batches(columns=[name]):
                batch.column(0).cast(after)
        except pa.ArrowInvalid:
            return False
    return True


def _assert_rewrite_kept_everything(
    source: Path,
    rewritten: Path | pq.ParquetFile,
    before: RewriteFidelity | None,
    *,
    index_columns: AbstractSet[str | None] = frozenset(),
) -> None:
    """Refuse a rewrite that would replace good data with worse data.

    Keep it: it guards a destructive rewrite against any cause, not one fixed upstream bug.
    """
    if before is None:
        return
    after = read_rewrite_fidelity(rewritten)
    if after is None:
        raise RewriteFidelityError(source.name, "the ability to be read back")

    if after.row_count != before.row_count:
        raise RewriteFidelityError(
            source.name, f"rows: {before.row_count} became {after.row_count}"
        )

    dropped = before.columns - after.columns
    if dropped:
        raise RewriteFidelityError(source.name, f"the columns {sorted(dropped)}")

    added = after.types.keys() - before.columns - index_columns
    if added:
        raise RewriteFidelityError(
            source.name, f"its schema, because the rewrite added the columns {sorted(added)}"
        )
    for name, kind in before.types.items():
        if (
            not is_null(kind)
            and after.types.get(name, kind) != kind
            and not _keeps_instants(source, name, kind, after.types[name])
        ):
            raise RewriteFidelityError(
                source.name, f"the type of the column {name}: {kind} became {after.types[name]}"
            )

    lost_keys = before.extra_keys - after.extra_keys
    if lost_keys:
        names = sorted(key.decode(errors="replace") for key in lost_keys)
        raise RewriteFidelityError(source.name, f"the schema metadata keys {names}")

    if before.crs is not None and after.crs is None and not _means_wgs84(before.crs):
        raise RewriteFidelityError(source.name, "the CRS it declared")

    # A written CRS that differs from the source is corruption. Compare the meaning, not the
    # PROJJSON text, because an equivalent CRS can serialize two ways.
    if before.crs is not None and after.crs is not None and not _same_crs(before.crs, after.crs):
        raise RewriteFidelityError(source.name, "its CRS, which the rewrite changed")

    lost = _lost_geo_fields(before, after) or _lost_field_metadata(before, after)
    if lost:
        raise RewriteFidelityError(source.name, lost)


def _assert_rows_unchanged(source: Path, rewritten: Path, before: RewriteFidelity | None) -> None:
    """Refuse a rewrite that changes a row. The digests do not depend on the row order."""
    if before is None or not before.geo_columns:
        return
    import duckdb

    # Text, because the writer changes some encodings.
    cells = {
        name: f'"{quoted}"' if name in before.geo_columns else f'"{quoted}"::VARCHAR'
        for name in before.types
        if (quoted := name.replace('"', '""'))
    }
    with duckdb.connect() as con:

        def differs(*columns: str) -> bool:
            digests = set()
            for path in (source, rewritten):
                count("parquet.opens")
                row = con.execute(
                    f"SELECT sum(hash({', '.join(columns)})) "  # noqa: S608 - quoted names
                    "FROM read_parquet(?, hive_partitioning = false)",
                    [escape(str(path))],
                ).fetchone()
                digests.add(row)
            return len(digests) > 1

        if differs(*cells.values()):
            changed = [name for name, cell in cells.items() if differs(cell)]
            lost = f"values of the columns {changed}" if changed else "the match between columns"
            raise RewriteFidelityError(source.name, lost)


def _lost_geo_fields(before: RewriteFidelity, after: RewriteFidelity) -> str | None:
    """Name a publisher field of a geometry column that the rewrite lost, or None."""
    for name, fields in (before.geo_columns or {}).items():
        kept = (after.geo_columns or {}).get(name)
        if kept is None:
            return f"the geometry column {name}"
        for key in ("edges", "epoch", "orientation"):
            if fields.get(key) != kept.get(key):
                return f"the {key} of the geometry column {name}"
        if not _crs_kept(fields, kept):
            return f"the CRS of the geometry column {name}"
    return None


def _crs_kept(before: dict[str, Any], after: dict[str, Any]) -> bool:
    """Report whether two ``geo`` column entries declare the same CRS."""
    if "crs" in before and before["crs"] is None:
        return "crs" in after and after["crs"] is None
    if "crs" not in after:
        return "crs" not in before or _means_wgs84(before["crs"])
    if after["crs"] is None:
        return False
    if "crs" not in before:
        return _means_wgs84(after["crs"])
    return _same_crs(before["crs"], after["crs"])


def _lost_field_metadata(before: RewriteFidelity, after: RewriteFidelity) -> str | None:
    """Name a column whose field metadata the rewrite lost or changed, or None."""
    for name, metadata in (before.field_metadata or {}).items():
        if (after.field_metadata or {}).get(name) != metadata:
            return f"the field metadata of the column {name}"
    return None


def convert_tabular(source: Path, dest_dir: Path, *, state: RunState | None = None) -> Path:
    """Convert tabular file to Parquet using geoparquet-io."""
    default_path = dest_dir / f"{source.stem}.parquet"
    output_path = claim_output(source, default_path, state=state)

    # If already Parquet, just copy (no conversion needed)
    if source.suffix.lower() == ".parquet":
        if source.resolve() == output_path.resolve():
            return output_path
        shutil.copy2(source, output_path)
        return output_path

    # gpio.convert() reads plain tables with geometry_column=None (gpio v1.2.0+ writes them
    # correctly). The shared retry covers a transient DuckDB "Query interrupted".
    def _run() -> None:
        table = read_source(source)
        with_provenance(table, source).write(str(output_path))

    if state is None:
        run_with_transient_convert_retry(_run, source_name=source.name)
    else:
        with in_run(state):
            run_with_transient_convert_retry(_run, source_name=source.name)

    return output_path


def convert_raster(
    source: Path,
    dest_dir: Path,
    catalog_root: Path | None = None,
    *,
    reoptimize: bool = False,
) -> Path:
    """Convert a raster to a COG. ``add`` and ``check --fix`` both use this.

    Args:
        source: Source raster file.
        dest_dir: Destination directory.
        catalog_root: Catalog root, for the COG settings. None uses the defaults.
        reoptimize: Rewrite a source that is already a COG.

    Returns:
        Path to the output COG file.
    """
    import rasterio

    from portolan_cli.convert import place_cog, read_cog, remember_cog, write_cog

    claim_state = (
        RunState.open(catalog_root) if catalog_root is not None and current_run() is None else None
    )
    output_path = claim_output(source, dest_dir / f"{source.stem}.tif", state=claim_state)
    is_cog = source.suffix.lower() in (".tif", ".tiff") and is_cloud_optimized_geotiff(source)
    if not is_cog or reoptimize:
        return write_cog(source, dest_dir, get_cog_settings(catalog_root), target=output_path)

    scratch = None
    count("raster.opens")
    with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(source) as src:
        embedded = embedded_statistics(src)
        # Read before the rewrite. It computes statistics that src then holds.
        read = read_cog(src)
        striped = _is_striped(src)
        bare = _lacks_overviews(src, striped)
        needs_pyramid = bare and striped and not is_lossy(src)
        if embedded == "missing" and not needs_pyramid:
            scratch = _embed_statistics(src, source, output_path)
    if needs_pyramid:
        settings = _lossless(get_cog_settings(catalog_root))
        return write_cog(source, dest_dir, settings, target=output_path)
    if bare:
        emit(
            "warn",
            f"{source.name} has no overviews (PTL-DAT-011). 'portolan check --fix' adds them, "
            "and rewrites the file with the configured compression.",
        )
    if scratch is not None and _warn_on_failure(source, lambda: place_cog(scratch, output_path)):
        return output_path
    if embedded == "lossy":
        emit(
            "warn",
            f"{source.name} has no band statistics in the file (PTL-DAT-009). "
            "Portolan keeps it as it is, because its tiles use lossy compression "
            "and a rewrite would re-encode them.",
        )
    if source.resolve() != output_path.resolve():
        shutil.copy2(source, output_path)
        invalidate(output_path)
    remember_cog(output_path, read)
    return output_path


#: The codecs that store each pixel exactly and that the GDAL COG driver
#: writes. The statistics rewrite keeps one. PACKBITS is lossless, but the COG
#: driver has no PACKBITS, so the rewrite writes DEFLATE.
_LOSSLESS_COG_CODECS = frozenset({"DEFLATE", "LZW", "ZSTD", "LZMA", "NONE"})

#: The PREDICTOR tag values of a GeoTIFF, as the GDAL COG driver names them.
_COG_PREDICTOR_NAMES = {"1": "NO", "2": "STANDARD", "3": "FLOATING_POINT"}


def _is_striped(src: Any) -> bool:
    """Whether a raster has no tiles. rasterio reports a raster one tile wide as striped too."""
    block_height, block_width = src.block_shapes[0]
    return bool(block_width == src.width and block_height != block_width)


def _lacks_overviews(src: Any, striped: bool) -> bool:
    """Whether a raster over one tile has no overviews, which PTL-DAT-011 rejects."""
    tile = CogSettings.tile_size if striped else max(src.block_shapes[0])
    return max(src.width, src.height) > tile and not src.overviews(1)


def _lossless(settings: CogSettings) -> CogSettings:
    """The settings for a rewrite nobody asked for: it must keep each pixel of any data type."""
    exact = PREDICTOR_COMPRESSIONS | {"RAW", "PACKBITS"}
    codec = settings.compression if settings.compression in exact else "DEFLATE"
    return replace(settings, compression=codec, quality=None, predictor=AUTO)


def _embed_statistics(src: Any, source: Path, output: Path) -> Path | None:
    """Write a lossless COG again beside ``output``, so that it carries its band statistics."""
    from portolan_cli.convert import COG_PROVENANCE_TAG, copy_to_cog, provenance_record

    structure = src.tags(ns="IMAGE_STRUCTURE")
    codec = structure.get("COMPRESSION", "NONE").upper()
    block_width = src.block_shapes[0][1]
    options: dict[str, Any] = {
        "compress": "DEFLATE",
        # Small striped TIFFs pass COG validation, but their strip width need
        # not be a legal tile size (a multiple of 16).
        "blocksize": block_width if block_width % 16 == 0 else 512,
        # Adding statistics must retain the source pyramid, including no overviews.
        "overviews": "FORCE_USE_EXISTING",
    }
    if codec in _LOSSLESS_COG_CODECS:
        options["compress"] = codec
        if structure.get("PREDICTOR") in _COG_PREDICTOR_NAMES:
            options["predictor"] = _COG_PREDICTOR_NAMES[structure["PREDICTOR"]]
    # A COG written in place is its own source, so it needs no record.
    in_place = output.resolve() == source.resolve()
    return _warn_on_failure(
        source,
        lambda: copy_to_cog(
            src,
            output,
            options,
            {} if in_place else {COG_PROVENANCE_TAG: provenance_record(source)},
        ),
    )


def _warn_on_failure(source: Path, step: Callable[[], Path]) -> Path | None:
    """Run one step of the statistics rewrite. On failure, warn and return None."""
    try:
        with span("convert.embed_statistics", file=source.name):
            return step()
    except Exception as err:  # the original file stays usable
        emit(
            "warn",
            f"{source.name} has no band statistics in the file (PTL-DAT-009), "
            f"and the rewrite that adds them failed: {err}",
        )
        return None
