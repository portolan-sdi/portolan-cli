"""Add pipeline module - manages the add/list/info/remove workflow."""

from __future__ import annotations

import contextlib
import json
import logging
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict

from portolan_cli.collection import (
    _compute_union_bbox,
    _get_metadata_yaml_bbox,
    _get_sibling_collection_bboxes,
)
from portolan_cli.collection_id import (
    infer_nested_collection_id,
    resolve_collection_id,  # noqa: F401 - re-exported
)
from portolan_cli.conversion_config import (
    VectorSettings,
    get_vector_settings,
    resolve_partition_settings,
    settings_override,
)
from portolan_cli.convert import (
    claim_output,
    convert_multilayer_file,
    distinct_output_path,
    preserve_cog_replacements,
    split_layers,
)
from portolan_cli.discovery import get_sidecars, iter_files_with_sidecars, iter_geospatial_files
from portolan_cli.finalization import (
    CompanionAsset,
    add_companion_assets,
    apply_human_metadata_to_dict,
    stage_companions,
    stage_deferred_post_add,
)

# Re-exported so finalize helpers resolve through add's namespace: tests patch
# ``portolan_cli.add.finalize_items``. The edge is one-way: finalization imports nothing from add.
from portolan_cli.finalization import (
    _asset_freshness_fields as _asset_freshness_fields,
)
from portolan_cli.finalization import (
    _ensure_partition_metadata as _ensure_partition_metadata,
)
from portolan_cli.finalization import (
    _finalize_with_backend as _finalize_with_backend,
)
from portolan_cli.finalization import (
    _fix_collection_links as _fix_collection_links,
)
from portolan_cli.finalization import (
    _get_or_create_collection as _get_or_create_collection,
)
from portolan_cli.finalization import (
    _save_collection_with_links as _save_collection_with_links,
)
from portolan_cli.finalization import (
    _update_catalog_links as _update_catalog_links,
)
from portolan_cli.finalization import (
    apply_human_metadata as apply_human_metadata,
)
from portolan_cli.finalization import (
    finalize_items as finalize_items,
)
from portolan_cli.formats import (
    in_run,
    is_geoparquet,
    is_multilayer,
    list_attribute_tables,
    list_layers,
)
from portolan_cli.hookspecs import EnrichContext
from portolan_cli.humanize import humanize_slug
from portolan_cli.plugins.formats import handler_for, is_builtin, plugin_extensions, select_handler
from portolan_cli.preparation import (
    _MEDIA_TYPE_MAP as _MEDIA_TYPE_MAP,
)
from portolan_cli.preparation import (
    _ROLE_MAP as _ROLE_MAP,
)

# Some names are used by the finalize code here, others re-exported for external.py and
# tests. The edge is one-way: preparation imports nothing from add.
from portolan_cli.preparation import (
    IGNORED_FILES as IGNORED_FILES,
)
from portolan_cli.preparation import (
    PreparedItem as PreparedItem,
)
from portolan_cli.preparation import (
    _cleanup_orphaned_output,
    _item_document,
    _validate_collection_id,
    ignored_by,
    is_rewrite_temp,
)
from portolan_cli.preparation import (
    _convert_and_extract_metadata as _convert_and_extract_metadata,
)
from portolan_cli.preparation import (
    _create_and_save_item as _create_and_save_item,
)
from portolan_cli.preparation import (
    _derive_item_id_and_asset_level as _derive_item_id_and_asset_level,
)
from portolan_cli.preparation import (
    _get_asset_role as _get_asset_role,
)
from portolan_cli.preparation import (
    _get_media_type as _get_media_type,
)
from portolan_cli.preparation import (
    _pre_validate_geometry as _pre_validate_geometry,
)
from portolan_cli.preparation import (
    _scan_item_assets as _scan_item_assets,
)
from portolan_cli.preparation import (
    _warn_if_source_newer as _warn_if_source_newer,
)
from portolan_cli.preparation import (
    convert_raster as convert_raster,
)
from portolan_cli.preparation import (
    convert_tabular as convert_tabular,
)
from portolan_cli.preparation import (
    convert_vector as convert_vector,
)
from portolan_cli.preparation import (
    prepare_item as prepare_item,
)
from portolan_cli.remove import remove_files  # noqa: F401 - re-exported
from portolan_cli.report import emit
from portolan_cli.stac import (
    MergeStrategy,
    create_collection,
    update_catalog_provenance,
)
from portolan_cli.stac_enrich import enrich_collection_file, enrich_item_file
from portolan_cli.stac_io import validate_extraction_stac_destination
from portolan_cli.stac_parquet import PARQUET_FILENAME
from portolan_cli.viz.pmtiles_links import PMTILES_SUFFIX
from portolan_core.config import get_ignored_files, load_merged_metadata
from portolan_core.constants import (
    GEOSPATIAL_EXTENSIONS,
    ROLE_SOURCE,
    TABULAR_EXTENSIONS,
)
from portolan_core.errors import (
    AssetKeyCollisionError,
    ConversionError,
    CRSMismatchError,
    CRSTransformError,
    InvalidBboxError,
    ItemFileTakenError,
    MissingLicenseError,
    NoGeometryError,
    OutputExistsError,
    PartitionCollisionError,
)
from portolan_core.format_families import RASTER_EXTENSIONS
from portolan_core.json_io import write_json_atomic
from portolan_core.licensing import LICENSE_REL, license_gap, resolve_license
from portolan_core.query import (  # noqa: F401 - reexport
    ItemInfo,
    get_item_info,
    is_current,
    list_items,
)
from portolan_core.run_state import RunState
from portolan_core.stac_links import is_collection_directory, require_flat_collections
from portolan_core.trace import span, submit
from portolan_core.versions import Asset, versions_asset_key

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from collections.abc import Set as AbstractSet
    from contextlib import AbstractContextManager
    from datetime import datetime

    import pystac

    from portolan_cli.extract.common.progress import MessageCallback
    from portolan_cli.stac_parquet import MirrorReport
    from portolan_cli.viz.pmtiles import PMTilesOutcome, PMTilesReport


logger = logging.getLogger(__name__)

# Error patterns of a parquet file without geometry (no 'geo' key): tabular, tracked as auxiliary.
_PARQUET_NO_GEOMETRY_PATTERNS: tuple[str, ...] = (
    "missing bounding box",
    "no valid geometry",
)


def _is_parquet_no_geometry_error(err: ValueError) -> bool:
    """Check if a ValueError indicates a parquet file lacks geometry."""
    err_msg = str(err).lower()
    return any(pattern in err_msg for pattern in _PARQUET_NO_GEOMETRY_PATTERNS)


def _batch_sibling_paths(
    sources: list[Path],
    catalog_root: Path,
    state: RunState | None = None,
) -> tuple[dict[Path, set[Path]], frozenset[Path]]:
    """The exact source and claimed output paths, and conflicting destinations."""
    planned: dict[Path, set[Path]] = {}
    conflicts: set[Path] = set()
    for source in sources:
        paths = planned[source] = {source.resolve()}
        try:
            layers = split_layers(source, state)
            if layers:
                outputs = [source.with_name(f"{source.stem}_{layer}.parquet") for layer in layers]
            else:
                handler = handler_for(source, catalog_root, state=state)
                outputs = [handler.output_path(source, source.parent)] if handler else []
        except Exception:
            logger.debug("Cannot plan output paths for %s", source, exc_info=True)
            continue
        for output in outputs:
            try:
                claimed = claim_output(source, output, state=state)
                paths.add(claimed.resolve())
                if claimed != output:
                    conflicts.add(output.resolve())
            except Exception:
                conflicts.update(
                    candidate.resolve()
                    for candidate in (output, distinct_output_path(source, output))
                    if candidate.exists()
                )
                logger.debug("Cannot claim planned output %s", output, exc_info=True)
    return planned, frozenset(conflicts)


@dataclass
class AddFailure:
    """Information about a failed add operation."""

    path: Path
    error: str


def _maybe_partition_large_file(
    prepared: PreparedItem,
    catalog_root: Path,
    item_datetime: datetime | None,
    skip_partitioning: bool = False,
    state: RunState | None = None,
) -> list[PreparedItem]:
    """Partition a large GeoParquet file if it exceeds the size threshold."""
    from portolan_cli.partitioning import (
        get_partition_metadata,
        partition_columns_of,
        strategy_of_column,
    )
    from portolan_cli.plugins.formats import handler_named

    if skip_partitioning:
        return [prepared]

    # The format handler owns the size partition rule.
    handler = handler_named(prepared.format_name) if prepared.format_name else None
    partition = getattr(handler, "partition", None)
    if partition is None:
        return [prepared]

    primary_parquet = next(iter(prepared.source_paths), None)
    if primary_parquet is None or primary_parquet.suffix.lower() != ".parquet":
        return [prepared]

    partition_output_dir = primary_parquet.parent
    # The handler takes no state, so the settings reach it through the override.
    override = (
        settings_override(partition=resolve_partition_settings(partition_output_dir, state))
        if state is not None
        else contextlib.nullcontext()
    )
    try:
        with override:
            partition_files: list[Path] = partition(primary_parquet, catalog_root)
    except PartitionCollisionError:
        if prepared.created_output:
            primary_parquet.unlink(missing_ok=True)
        raise
    if not partition_files:
        return [prepared]
    columns = partition_columns_of(partition_files)
    strategy = strategy_of_column(columns[0]) if columns else "kdtree"

    if prepared.item_json_path and prepared.item_json_path.exists():
        prepared.item_json_path.unlink()

    # Delete original large file (now replaced by partitions)
    if primary_parquet.exists():
        primary_parquet.unlink()

    # Create PreparedItem for each partition
    partitioned_items: list[PreparedItem] = []

    for partition_path in partition_files:
        # Create STAC item for this partition
        # item_id auto-derived from partition_path.parent.name (e.g., "kdtree_cell=0000000000")
        partition_prepared = prepare_item(
            path=partition_path,
            catalog_root=catalog_root,
            collection_id=prepared.collection_id,
            item_datetime=item_datetime,
            state=state,
        )
        partitioned_items.append(partition_prepared)

    # One item carries the partition: fields of the collection to finalization.
    partitioned_items[0].partition_metadata = get_partition_metadata(partition_output_dir, strategy)
    return partitioned_items


def add(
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
) -> ItemInfo:
    """Add files to a Portolan catalog."""
    from portolan_cli.version_ops import owned_run

    _validate_collection_id(collection_id)
    require_flat_collections(catalog_root, [collection_id])
    with owned_run(catalog_root) as state:
        records = _recorded_source_items(path, state, item_id=item_id)
        recorded = next(
            (
                item
                for item in records
                if item[1] == collection_id and (item_id is None or item_id == item[2])
            ),
            None,
        )
        if records:
            _validate_add_destinations(path, collection_id, records, state)
        # Prepare: extract metadata, convert, create STAC item
        prepared = prepare_item(
            path=path,
            catalog_root=catalog_root,
            collection_id=collection_id,
            title=title,
            description=description,
            item_id=item_id,
            item_datetime=item_datetime,
            force=force,
            reconvert=reconvert,
            state=state,
            **_recorded_preparation(recorded),
        )

        # Finalize: write collection.json and stage the version
        results = finalize_items(catalog_root, [prepared], state=state)

    # Return the single result with title/description preserved
    result = results[0]
    return ItemInfo(
        item_id=result.item_id,
        collection_id=result.collection_id,
        format_type=result.format_type,
        bbox=result.bbox,
        asset_paths=result.asset_paths,
        title=title,
        description=description,
    )


def _new_tabular_collection(
    catalog_root: Path,
    collection_id: str,
    collection_dir: Path,
    state: RunState,
) -> pystac.Collection:
    """Build the collection of standalone tabular data in memory."""
    # Priority 1: Check metadata.yaml for explicit bbox
    explicit_bbox = _get_metadata_yaml_bbox(collection_dir)
    if explicit_bbox is not None:
        bbox_source = "metadata.yaml"
        final_bbox = explicit_bbox
        sibling_count = 0
    else:
        # Priority 2: AOI inheritance from sibling geo collections
        sibling_bboxes = _get_sibling_collection_bboxes(catalog_root)
        final_bbox = _compute_union_bbox(sibling_bboxes)  # Falls back to global if empty
        sibling_count = len(sibling_bboxes)
        bbox_source = "sibling" if sibling_count > 0 else "global"
    logger.info(
        "Creating tabular collection %s with extent from %s (%d sibling collection(s))",
        collection_id,
        bbox_source,
        sibling_count,
    )

    # Human-readable title; description defaults to it.
    tabular_title = humanize_slug(collection_id)
    collection = create_collection(
        collection_id=collection_id,
        description=tabular_title,
        title=tabular_title,
        bbox=final_bbox,
    )

    # A tabular-only add never reaches finalize_items, so apply the metadata.yaml title,
    # license, providers, and provenance here.
    apply_human_metadata(collection, collection_dir, catalog_root, state)
    return collection


def _sweep_catalog(catalog_root: Path, state: RunState) -> None:
    """Run the catalog-wide conformance sweeps after a new tabular collection."""
    from portolan_cli.catalog import (
        apply_catalog_human_titles,
        ensure_link_titles,
        ensure_schema_uris,
    )
    from portolan_cli.readme import ensure_readmes
    from portolan_core.agents_md import ensure_agents_md_tree

    apply_catalog_human_titles(catalog_root, state=state)
    ensure_link_titles(catalog_root)
    ensure_agents_md_tree(catalog_root, state=state)
    ensure_schema_uris(catalog_root)
    ensure_readmes(catalog_root, state=state)
    update_catalog_provenance(catalog_root)


def add_directory(
    *,
    path: Path,
    catalog_root: Path,
    collection_id: str,
    recursive: bool = True,
    force: bool = False,
    reconvert: bool = False,
) -> list[ItemInfo]:
    """Add all geospatial files in a directory to a collection."""
    files = [
        file
        for file in iter_geospatial_files(path, recursive=recursive)
        if file.name != PARQUET_FILENAME and not is_rewrite_temp(file)
    ]
    if files:
        _require_flat_targets(catalog_root, {collection_id})

    # Skip cross-item siblings in collection-level asset scans so per-file work stays O(n).
    from portolan_cli.version_ops import owned_run

    with owned_run(catalog_root) as state:
        records = {file: _recorded_source_items(file, state) for file in files}
        if files:
            _require_flat_targets(
                catalog_root,
                {collection_id} | {owner for owners in records.values() for _, owner, _ in owners},
            )
        for file, owners in records.items():
            _validate_add_destinations(file, collection_id, owners, state)
        opts = _plan_batch(
            [(file, collection_id) for file in files],
            _PrepareOptions(
                catalog_root=catalog_root,
                item_id=None,
                item_datetime=None,
                force=force,
                reconvert=reconvert,
                skip_partitioning=True,
                state=state,
                recorded_items={file: owners for file, owners in records.items() if owners},
            ),
        )
        prepared = [_prepare_batch_item(file, collection_id, opts) for file in files]

        # Phase 2: Finalize (collection.json once, one staged version)
        return finalize_items(catalog_root=catalog_root, prepared=prepared, state=state)


# Note: SIDECAR_PATTERNS imported from portolan_core.constants


#: Skip reasons for a file that is in the catalog after the add. Every other
#: reason means the file stayed out of the catalog.
SKIP_UNCHANGED = "unchanged since the last add"
SKIP_COMPANION = "tracked as an asset next to its geospatial file, not converted"
SKIP_ITEM_MIRROR = "it is the STAC-GeoParquet item mirror"
SKIP_REWRITE_TEMP = "it is a scratch file of an interrupted rewrite"
SKIP_LONE_PMTILES = (
    "PMTiles is a visualization derivative. "
    "Add the GeoParquet it renders, and keep the tiles beside it."
)
SKIP_EXCEL = (
    "add cannot convert Excel files. Save each sheet as a CSV file and add that. A table with no "
    "geometry also needs 'tabular.enabled: true' in .portolan/config.yaml. To publish the workbook "
    "as it is, keep it beside a geospatial file and add that file, with --force if the catalog "
    "already tracks it."
)
SKIP_CHANGED_COMPANION = (
    "the catalog tracks it, and it changed. Run 'portolan check --fix' to record the new file."
)
SKIPS_THAT_TRACK = frozenset({SKIP_UNCHANGED, SKIP_COMPANION, SKIP_ITEM_MIRROR})


def _plan_add_input(
    file_path: Path, catalog_root: Path, patterns: list[str], state: RunState | None = None
) -> tuple[str | None, Path | None]:
    """Return the ignore reason and the handler's planned output, if any."""
    pattern = ignored_by(file_path, patterns)
    if pattern is not None:
        return f"it matches ignored_files pattern {pattern!r}", None
    handler = handler_for(file_path, catalog_root, state=state)
    if handler is None:
        return None, None
    output: object = handler.output_path(file_path, file_path.parent)
    if not isinstance(output, Path):
        raise ConversionError(
            f"Cannot plan output for {file_path}: expected a Path, got {type(output).__name__}"
        )
    pattern = ignored_by(output, patterns)
    if pattern is None:
        return None, output
    return f"its output {output.name} matches ignored_files pattern {pattern!r}", output


def _checked_add_plan(
    file_path: Path,
    catalog_root: Path,
    patterns: list[str],
    state: RunState | None = None,
    *,
    plans: dict[Path, tuple[str | None, Path | None]] | None = None,
) -> tuple[str | None, Path | None]:
    """Cache successful plans and translate handler failures for scan diagnostics."""
    if plans is not None:
        file_path = file_path.resolve()
        if file_path in plans:
            return plans[file_path]
    try:
        plan = _plan_add_input(file_path, catalog_root, patterns, state)
    except ConversionError:
        raise
    except Exception as error:
        raise ConversionError(f"Cannot plan output for {file_path}: {error}") from error
    if plans is not None:
        plans[file_path] = plan
    return plan


def _registered_collection_asset(path: Path, state: RunState) -> bool:
    """Whether the adjacent collection registers this exact local asset."""
    from portolan_core.collection_facts import read_object
    from portolan_core.stac_links import href_names

    manifest = path.parent / "collection.json"
    if not manifest.is_file():
        return False
    data = state.memo("owned.collection.manifest", manifest, read_object)
    assets = data.get("assets") if data is not None and data.get("type") == "Collection" else None
    return isinstance(assets, dict) and any(
        isinstance(asset, dict) and href_names(path.parent, asset.get("href"), path)
        for asset in assets.values()
    )


def _registered_collection_data(path: Path, state: RunState) -> bool:
    """Whether a geospatial collection-level asset is registered beside its collection."""
    if not _registered_collection_asset(path, state):
        return False
    handler = handler_for(path, state.catalog_root, state=state)
    return (
        handler is not None
        and handler.asset_level == "collection"
        and _hosts_companions(path, state.catalog_root, state)
    )


_RecordedItem = tuple[Path, str, str]


class _RecordedPreparation(TypedDict, total=False):
    recorded_item: tuple[Path, str]
    batch_files: set[Path]


def _recorded_preparation(
    item: _RecordedItem | None, batch_files: set[Path] | None = None
) -> _RecordedPreparation:
    if item is None:
        return {}
    options: _RecordedPreparation = {"recorded_item": (item[0], item[2])}
    if batch_files:
        options["batch_files"] = batch_files
    return options


def _recorded_items(
    path: Path, state: RunState, *, item_id: str | None = None
) -> list[_RecordedItem]:
    """Every recorded item naming a file, with an explicit target first if present."""
    from portolan_core.stac_links import owned_asset_index

    by_file, by_id = state.memo(
        "owned.asset.index",
        state.catalog_root,
        lambda _: owned_asset_index(state.owned_item_paths()),
    )
    named = [item for item in by_file.get(path.resolve(), ()) if item.keys_of(path)]
    if named and _registered_collection_data(path, state):
        named = []
    named.sort(
        key=lambda item: (
            item.path.parent != path.parent.resolve(),
            item.primary not in item.keys_of(path),
        )
    )
    if item_id and "/" not in item_id and "\\" not in item_id and item_id not in {".", ".."}:
        explicit_path = path.parent / f"{item_id}.json"
        explicit = by_id.get((path.parent.resolve(), item_id))
        if explicit is None:
            explicit = next((item for item in named if item.item.get("id") == item_id), None)
        if explicit is not None:
            named = [explicit, *(item for item in named if item.path != explicit.path)]
        elif explicit_path.exists() or explicit_path.is_symlink():
            raise ItemFileTakenError(explicit_path.name)
    return [
        (
            item.path,
            owner.relative_to(state.catalog_root.resolve()).as_posix(),
            str(item.item.get("id") or item.path.stem),
        )
        for item in named
        for owner in sorted(state.item_collections(item.path))
    ]


def _recorded_source_items(
    source: Path,
    state: RunState,
    *,
    item_id: str | None = None,
    planned_output: Path | None = None,
) -> list[_RecordedItem]:
    """Use a conversion's recorded output when the input itself is not listed."""
    recorded = _recorded_items(source, state, item_id=item_id)
    if recorded or _registered_collection_data(source, state):
        return recorded
    try:
        if is_multilayer(source):
            return []
        with in_run(state):
            if planned_output is None:
                handler = handler_for(source, state.catalog_root, state=state)
                if handler is None:
                    return []
                planned_output = handler.output_path(source, source.parent)
            output = claim_output(source, planned_output)
    except Exception:
        logger.debug("Cannot resolve an existing output for %s", source, exc_info=True)
        return []
    if output.resolve() == source.resolve() or not output.exists():
        return []
    return _recorded_items(output, state, item_id=item_id)


def _recorded_item(
    path: Path, state: RunState, *, item_id: str | None = None
) -> _RecordedItem | None:
    """The preferred recorded owner, favoring a primary asset."""
    return next(iter(_recorded_items(path, state, item_id=item_id)), None)


def _unchanged_for_add(
    file_path: Path, collection_dir: Path, state: RunState | None, *, owned: bool = False
) -> bool:
    """Check the exact asset key, allowing conversion lookup for a new file."""
    key = versions_asset_key(file_path, collection_dir)
    if state is not None and owned:
        record = state.tracked_assets(collection_dir).get(key)
        return record is not None and state.unchanged(file_path, record)
    return is_current(file_path, collection_dir / "versions.json", asset_key=key, state=state)


def _batch_companion_collections(
    files: list[tuple[Path, str, list[_RecordedItem]]], catalog_root: Path, state: RunState | None
) -> dict[Path, str]:
    """The unambiguous owner of companions beside the batch's geospatial files."""
    owners: dict[Path, set[str]] = {}
    for path, coll_id, recorded in files:
        if recorded:
            owners.setdefault(path.parent, set()).add(coll_id)
        elif _hosts_companions(path, catalog_root, state):
            handler = handler_for(path, catalog_root, state=state)
            if handler is not None:
                owners.setdefault(path.parent, set()).add(coll_id)
    return {directory: next(iter(ids)) for directory, ids in owners.items() if len(ids) == 1}


def _identify_add_candidate(
    file_path: Path,
    catalog_root: Path,
    collection_id: str | None,
    *,
    item_id: str | None,
    planned_output: Path | None,
    state: RunState | None,
    skip: Callable[[Path, str], None],
    failures: list[AddFailure] | None,
) -> tuple[Path, str, list[_RecordedItem]] | None:
    """Find the recorded item owners and the collection to use for preparation."""
    try:
        recorded = (
            _recorded_source_items(file_path, state, item_id=item_id, planned_output=planned_output)
            if state is not None
            else []
        )
    except ItemFileTakenError as err:
        if failures is None:
            skip(file_path, str(err))
        else:
            failures.append(AddFailure(file_path, str(err)))
        return None
    if collection_id is None:
        try:
            collection_id = (
                recorded[0][1]
                if recorded
                else infer_nested_collection_id(file_path, catalog_root, state=state)
            )
        except ValueError as err:
            skip(file_path, str(err))
            return None
    return file_path, collection_id, recorded


def _collect_files_for_add(  # noqa: PLR0913 - add and scan supply different optional outputs
    paths: list[Path],
    catalog_root: Path,
    collection_id: str | None,
    skipped: list[Path],
    *,
    force: bool = False,
    item_id: str | None = None,
    skip_reasons: dict[Path, str] | None = None,
    state: RunState | None = None,
    on_handler_error: Callable[[Path, ConversionError], None] | None = None,
    excluded_paths: AbstractSet[Path] = frozenset(),
    plans: dict[Path, tuple[str | None, Path | None]] | None = None,
    deferred_outputs: dict[Path, Path | None] | None = None,
    recorded_items: dict[Path, list[_RecordedItem]] | None = None,
    failures: list[AddFailure] | None = None,
    standalone_ids: dict[Path, str] | None = None,
) -> list[tuple[Path, str]]:
    """Collect and filter files for add (Phase 1), with optional per-file handler diagnostics."""
    processed_paths: set[Path] = set()
    candidates: list[tuple[Path, str, list[_RecordedItem]]] = []
    outputs: dict[Path, Path | None] = {}
    reasons = skip_reasons if skip_reasons is not None else {}

    def skip(file_path: Path, reason: str) -> None:
        skipped.append(file_path)
        reasons[file_path] = reason

    geo_extensions = GEOSPATIAL_EXTENSIONS | plugin_extensions()
    ignored_patterns = get_ignored_files(catalog_root, state=state)
    plan_input = (
        _plan_add_input if on_handler_error is None else partial(_checked_add_plan, plans=plans)
    )

    for path in paths:
        files = iter_files_with_sidecars(path) if path.is_dir() else [path, *get_sidecars(path)]

        for listed_path in files:
            # Resolve symlinks to track the real file
            file_path = listed_path.resolve() if listed_path.is_symlink() else listed_path

            if file_path in processed_paths or file_path in excluded_paths:
                continue
            processed_paths.add(file_path)

            # Skip non-geospatial files; a plugin format handler adds its extensions.
            if file_path.suffix.lower() not in geo_extensions:
                if file_path.suffix.lower() in TABULAR_EXTENSIONS:
                    skip(file_path, SKIP_EXCEL)
                continue

            try:
                # `ignored_files` in config.yaml excludes a file, with the basename rule of `portolan list`.
                ignore_reason, output = plan_input(file_path, catalog_root, ignored_patterns, state)
                if ignore_reason is not None:
                    skip(file_path, ignore_reason)
                    continue

                # Never re-ingest the item mirror: the spec reserves items.parquet in the collection root
                # (PORTO-FMT-040).
                if file_path.name == PARQUET_FILENAME:
                    skip(file_path, SKIP_ITEM_MIRROR)
                    continue

                # Never ingest the hidden scratch file of the in-place GeoParquet rewrite; a killed run
                # leaves one behind.
                if is_rewrite_temp(file_path):
                    skip(file_path, SKIP_REWRITE_TEMP)
                    continue

                candidate = _identify_add_candidate(
                    file_path,
                    catalog_root,
                    collection_id,
                    item_id=item_id,
                    planned_output=output,
                    state=state,
                    skip=skip,
                    failures=failures,
                )
                if candidate is not None:
                    candidates.append(candidate)
                    outputs[file_path] = output
            except ConversionError as error:
                if on_handler_error is None:
                    raise
                on_handler_error(file_path, error)

    files_to_process = _select_add_candidates(
        candidates,
        catalog_root,
        collection_id,
        force=force,
        explicit_item=item_id is not None,
        skip=skip,
        state=state,
        recorded_items=recorded_items,
        failures=failures,
    )
    if standalone_ids is not None:
        inferred = {path: collection_id for path, collection_id, _ in candidates}
        standalone_ids.update(
            {path: inferred[path] for path, owner in files_to_process if inferred[path] != owner}
        )
    eligible_outputs = {path: outputs[path] for path, _ in files_to_process}
    if deferred_outputs is not None:
        deferred_outputs.update(eligible_outputs)
        return files_to_process
    return _without_lone_pmtiles(files_to_process, _pmtiles_rendered(eligible_outputs), skip)


def _pmtiles_rendered(outputs: dict[Path, Path | None]) -> set[tuple[Path, str]]:
    """Find eligible planned GeoParquet outputs when PMTiles are present."""
    if not any(path.suffix.lower() == PMTILES_SUFFIX for path in outputs):
        return set()
    return {
        (output.parent, output.stem)
        for path, output in outputs.items()
        if path.suffix.lower() != PMTILES_SUFFIX
        and output is not None
        and output.suffix.lower() == ".parquet"
        and (path.suffix.lower() != ".parquet" or is_geoparquet(path))
    }


def _select_add_candidates(
    candidates: list[tuple[Path, str, list[_RecordedItem]]],
    catalog_root: Path,
    collection_id: str | None,
    *,
    force: bool,
    explicit_item: bool,
    skip: Callable[[Path, str], None],
    state: RunState | None,
    recorded_items: dict[Path, list[_RecordedItem]] | None,
    failures: list[AddFailure] | None,
) -> list[tuple[Path, str]]:
    """Resolve companion ownership and validate exact recorded version destinations."""
    files: list[tuple[Path, str]] = []
    batch_owners = (
        _batch_companion_collections(candidates, catalog_root, state)
        if collection_id is None
        else {}
    )
    for file_path, inferred_id, recorded in candidates:
        coll_id = inferred_id
        if (
            not recorded
            and collection_id is None
            and _is_tabular_candidate(file_path, catalog_root, state)
        ):
            companion_id = (
                batch_owners.get(file_path.parent)
                or (
                    _recorded_companion_collection(file_path.parent, inferred_id, state)
                    if state is not None
                    else None
                )
                or inferred_id
            )
            if companion_id != inferred_id and (
                explicit_item or _has_no_tabular_geometry(file_path)
            ):
                coll_id = companion_id
        collection_dir = catalog_root / Path(*coll_id.split("/"))
        if state is not None:
            try:
                _validate_add_destinations(file_path, coll_id, recorded, state)
            except ValueError as err:
                if failures is None:
                    skip(file_path, str(err))
                else:
                    failures.append(AddFailure(file_path, str(err)))
                continue
        if not force and _candidate_unchanged(file_path, collection_dir, state, recorded):
            skip(file_path, SKIP_UNCHANGED)
            continue
        if recorded_items is not None and recorded:
            recorded_items[file_path] = recorded
        files.append((file_path, coll_id))
    return files


def _is_tabular_candidate(path: Path, catalog_root: Path, state: RunState | None) -> bool:
    """Whether a file may defer as non-geospatial tabular data."""
    return path.suffix.lower() in TABULAR_EXTENSIONS and not _hosts_companions(
        path, catalog_root, state
    )


def _has_no_tabular_geometry(path: Path) -> bool:
    """Confirm a CSV/TSV companion with the converter's read-only geometry detector."""
    if path.suffix.lower() not in {".csv", ".tsv"}:
        return True
    from geoparquet_io.core.convert import _detect_csv_geometry_column
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection

    try:
        with contextlib.closing(get_duckdb_connection(threads=1)) as connection:
            return (
                _detect_csv_geometry_column(connection, str(path), None, None, None, None, False)
                is None
            )
    except Exception:
        logger.debug("Cannot classify %s before conversion", path, exc_info=True)
        return False


def _validate_add_destinations(
    path: Path, collection_id: str, recorded: list[_RecordedItem], state: RunState
) -> None:
    """Refuse invalid version destinations and newly capturing another collection's asset."""
    from portolan_core.stac_links import ItemFile

    destinations: list[tuple[Path | None, str]] = [
        (document, owner) for document, owner, _ in recorded
    ]
    if not any(owner == collection_id for _, owner in destinations):
        destinations.append((None, collection_id))
    for document, owner in destinations:
        directory = state.collection_dir(owner)
        state.require_local_asset_key(path, directory)
        if directory.resolve() == path.parent.resolve() or not _registered_collection_asset(
            path, state
        ):
            continue
        item = (
            state.memo("owned.item.file", document, ItemFile.read_stac)
            if document is not None
            else None
        )
        if item is None or not item.keys_of(path):
            other = path.parent.resolve().relative_to(state.catalog_root.resolve()).as_posix()
            raise ValueError(f"{path.name} already belongs to collection '{other}'")


def _candidate_unchanged(
    path: Path, collection_dir: Path, state: RunState | None, recorded: list[_RecordedItem]
) -> bool:
    from portolan_core.stac_links import ItemFile

    if not recorded or state is None:
        return _unchanged_for_add(path, collection_dir, state)
    return all(
        _unchanged_for_add(path, state.collection_dir(owner), state, owned=True)
        for _, owner, _ in recorded
    ) and all(
        (item := state.memo("owned.item.file", document, ItemFile.read_stac)) is not None
        and item.keys_of(path)
        for document, _, _ in recorded
    )


def _without_lone_pmtiles(
    files: list[tuple[Path, str]],
    rendered: set[tuple[Path, str]],
    skip: Callable[[Path, str], None],
) -> list[tuple[Path, str]]:
    """Skip each PMTiles that renders no GeoParquet."""
    if not any(path.suffix.lower() == PMTILES_SUFFIX for path, _ in files):
        return files

    kept: list[tuple[Path, str]] = []
    for file_path, coll_id in files:
        if (
            file_path.suffix.lower() == PMTILES_SUFFIX
            and (file_path.parent, file_path.stem) not in rendered
        ):
            parquet = file_path.with_suffix(".parquet")
            if not (parquet.is_file() and is_geoparquet(parquet)):
                skip(file_path, SKIP_LONE_PMTILES)
                continue
        kept.append((file_path, coll_id))
    return kept


@dataclass(frozen=True)
class _PrepareOptions:
    """Immutable per-batch inputs threaded through the phase-2 prep helpers."""

    catalog_root: Path
    item_id: str | None
    item_datetime: datetime | None
    force: bool
    reconvert: bool
    skip_partitioning: bool
    batch_exclude_paths: frozenset[Path] = frozenset()
    state: RunState | None = None
    #: The ``conversion.vector`` settings of the catalog, resolved once per batch.
    vector_settings: VectorSettings | None = None
    recorded_items: dict[Path, list[_RecordedItem]] = field(default_factory=dict)
    standalone_ids: dict[Path, str] = field(default_factory=dict)
    batch_item_files: dict[Path, set[Path]] = field(default_factory=dict)
    conflicting_outputs: frozenset[Path] = frozenset()


@dataclass
class _ProcessResult:
    """Accumulated output of phase 2 (per-item preparation)."""

    prepared_items: list[PreparedItem] = field(default_factory=list)
    failures: list[AddFailure] = field(default_factory=list)
    skips: dict[Path, str] = field(default_factory=dict)
    deferred_non_geo: list[tuple[Path, Path, str]] = field(default_factory=list)
    #: Source directory to (item document, collection id, item id).
    source_to_item_dir: dict[Path, tuple[Path, str, str]] = field(default_factory=dict)
    source_to_collection_dir: dict[Path, tuple[Path, str]] = field(default_factory=dict)


#: The errors on which prepare_item removes a new output that has no bbox.
_NO_BBOX_ERRORS = (NoGeometryError, CRSTransformError, CRSMismatchError, InvalidBboxError)


def _prepare_multilayer_file(
    file_path: Path,
    coll_id: str,
    opts: _PrepareOptions,
) -> tuple[list[PreparedItem], list[AddFailure], dict[Path, str]]:
    """Convert + prepare every layer of a multi-layer file."""
    prepared_list: list[PreparedItem] = []
    failure_list: list[AddFailure] = []
    skips: dict[Path, str] = {}
    from portolan_core.run_state import RunState

    state = opts.state or RunState.open(opts.catalog_root)
    collection_dir = state.collection_dir(coll_id)

    def validate_output(output: Path) -> None:
        state.require_local_asset_key(output, collection_dir)
        item_id, collection_level = _derive_item_id_and_asset_level(output, collection_dir, None)
        _item_document(
            output,
            output.parent,
            item_id,
            reuse=not collection_level,
            collection_level=collection_level,
            collection_dir=collection_dir,
            state=state,
        )

    try:
        # The batch resolves the vector settings once. Then convert all layers.
        vector_settings = opts.vector_settings or get_vector_settings(
            opts.catalog_root, state=state
        )
        # prepare_item sees each layer file after it exists, so it cannot tell
        # a new layer file from an old one. Record the old ones here.
        existing = set(file_path.parent.glob("*.parquet"))
        results = convert_multilayer_file(
            file_path,
            file_path.parent,
            settings=vector_settings,
            state=state,
            validate_output=validate_output,
        )

        for result in results:
            if not (result.success and result.output):
                failure_list.append(
                    AddFailure(path=file_path, error=f"Layer {result.layer}: {result.error}")
                )
                continue
            try:
                prepared = prepare_item(
                    path=result.output,
                    catalog_root=opts.catalog_root,
                    collection_id=coll_id,
                    item_id=None,  # Derive from output filename
                    item_datetime=opts.item_datetime,
                    force=opts.force,
                    reconvert=opts.reconvert,
                    exclude_sibling_paths=opts.batch_exclude_paths,
                    conflicting_outputs=opts.conflicting_outputs,
                    state=state,
                )
                prepared.created_output = result.output not in existing
                # Apply partitioning to each layer.
                prepared_list.extend(
                    _maybe_partition_large_file(
                        prepared=prepared,
                        catalog_root=opts.catalog_root,
                        item_datetime=opts.item_datetime,
                        skip_partitioning=opts.skip_partitioning,
                        state=state,
                    )
                )
            except AssetKeyCollisionError as err:
                # prepare_item keeps a layer file that existed before its scan.
                # A layer file this run wrote goes, as for a single file.
                if result.output not in existing:
                    result.output.unlink(missing_ok=True)
                skips[result.output] = err.message
            except Exception as err:
                # prepare_item cannot tell a new layer file from an old one, so a layer file this run
                # wrote goes here with no STAC record. The cleanup logs an OSError so other layers go on.
                if isinstance(err, _NO_BBOX_ERRORS) and result.output not in existing:
                    _cleanup_orphaned_output(result.output, file_path)
                failure_list.append(
                    AddFailure(path=result.output, error=f"Layer {result.layer}: {err}")
                )

        return (prepared_list, failure_list, skips)

    except Exception as err:
        return ([], [AddFailure(path=file_path, error=str(err))], {})


#: What phase 2 makes of one source file: the prepared items, the failures,
#: the deferred non-geo file, and the skips with their reasons.
_FileOutcome = tuple[
    list[PreparedItem], list[AddFailure], tuple[Path, Path, str] | None, dict[Path, str]
]


def _prepare_single_file(
    file_path: Path,
    coll_id: str,
    opts: _PrepareOptions,
) -> _FileOutcome:
    """Prepare one source file inside an ``add.file`` span."""
    with span("add.file", file=file_path.name, collection=coll_id):
        reason = f"this table of {file_path.name} has no geometry"
        tables = dict.fromkeys((file_path / t for t in list_attribute_tables(file_path)), reason)
        if tables and list_layers(file_path) is None:
            return ([], [], None, tables)
        prepared, failures, deferred, skips = _prepare_file(file_path, coll_id, opts)
        return (prepared, failures, deferred, {**skips, **tables})


def _selected_recorded_item(
    file: Path, collection_id: str, opts: _PrepareOptions
) -> _RecordedItem | None:
    return next(
        (
            item
            for item in opts.recorded_items.get(file, ())
            if item[1] == collection_id and (opts.item_id is None or opts.item_id == item[2])
        ),
        None,
    )


def _plan_batch(files: list[tuple[Path, str]], opts: _PrepareOptions) -> _PrepareOptions:
    """Reserve exact paths and recorded Item relationships before preparing the batch."""
    planned, conflicts = _batch_sibling_paths(
        [file for file, _ in files], opts.catalog_root, opts.state
    )
    batch_item_files: dict[Path, set[Path]] = {}
    for file, collection_id in files:
        recorded = _selected_recorded_item(file, collection_id, opts)
        if recorded is not None:
            batch_item_files.setdefault(recorded[0], set()).update(planned[file])
    return replace(
        opts,
        batch_exclude_paths=frozenset(file for paths in planned.values() for file in paths),
        batch_item_files=batch_item_files,
        conflicting_outputs=conflicts,
    )


def _prepare_batch_item(file: Path, collection_id: str, opts: _PrepareOptions) -> PreparedItem:
    recorded = _selected_recorded_item(file, collection_id, opts)
    return prepare_item(
        path=file,
        catalog_root=opts.catalog_root,
        collection_id=collection_id,
        item_id=opts.item_id,
        item_datetime=opts.item_datetime,
        force=opts.force,
        reconvert=opts.reconvert,
        exclude_sibling_paths=opts.batch_exclude_paths,
        conflicting_outputs=opts.conflicting_outputs,
        state=opts.state,
        **_recorded_preparation(
            recorded, opts.batch_item_files.get(recorded[0]) if recorded else None
        ),
    )


def _prepare_file(
    file_path: Path,
    coll_id: str,
    opts: _PrepareOptions,
) -> _FileOutcome:
    """Prepare one source file for finalization (phase 2, parallelizable)."""
    # Multi-layer files (GeoPackage, FileGDB) split into one item per layer.
    if split_layers(file_path, opts.state):
        prepared_list, failure_list, skips = _prepare_multilayer_file(file_path, coll_id, opts)
        return (prepared_list, failure_list, None, skips)

    try:
        if (
            opts.recorded_items.get(file_path)
            and _is_tabular_candidate(file_path, opts.catalog_root, opts.state)
            and _has_no_tabular_geometry(file_path)
        ):
            return (
                [],
                [],
                (file_path, file_path.parent, opts.standalone_ids.get(file_path, coll_id)),
                {},
            )
        prepared = _prepare_batch_item(file_path, coll_id, opts)
        # Partitioning returns several PreparedItems; otherwise [prepared].
        partitioned = _maybe_partition_large_file(
            prepared=prepared,
            catalog_root=opts.catalog_root,
            item_datetime=opts.item_datetime,
            skip_partitioning=opts.skip_partitioning,
            state=opts.state,
        )
        return (partitioned, [], None, {})

    except AssetKeyCollisionError as err:
        return ([], [], None, {file_path: err.message})

    except ValueError as err:
        if file_path.suffix.lower() in TABULAR_EXTENSIONS and (
            isinstance(err, NoGeometryError) or _is_parquet_no_geometry_error(err)
        ):
            return (
                [],
                [],
                (file_path, file_path.parent, opts.standalone_ids.get(file_path, coll_id)),
                {},
            )
        return ([], [AddFailure(path=file_path, error=str(err))], None, {})

    except Exception as err:
        return ([], [AddFailure(path=file_path, error=str(err))], None, {})


def _fold_prepared(
    result: _ProcessResult,
    outcome: _FileOutcome,
    file_path: Path,
    catalog_root: Path,
) -> None:
    """Fold the outcome of one file's preparation into the phase-2 accumulator."""
    prepared_list, failure_list, deferred, skips = outcome
    _record_prepared(result, prepared_list, file_path, catalog_root)
    result.failures.extend(failure_list)
    result.skips.update(skips)
    if deferred is not None:
        result.deferred_non_geo.append(deferred)


def _record_prepared(
    result: _ProcessResult,
    prepared_list: list[PreparedItem],
    file_path: Path,
    catalog_root: Path,
) -> None:
    """Fold one file's prepared items into the running phase-2 accumulator."""
    source_dir = file_path.parent
    for prepared in prepared_list:
        coll_id = prepared.collection_id
        collection_dir = catalog_root / Path(*coll_id.split("/"))
        result.prepared_items.append(prepared)
        if prepared.is_collection_level_asset:
            # Collection-level: map the source to the collection dir.
            result.source_to_collection_dir[source_dir] = (collection_dir, coll_id)
        # The document location is independent of --item-id.
        elif prepared.item_json_path is not None:
            result.source_to_item_dir[source_dir] = (
                prepared.item_json_path,
                coll_id,
                prepared.item_id,
            )


def _files_for_one_worker(
    files: list[tuple[Path, str]], opts: _PrepareOptions
) -> list[list[tuple[Path, str]]]:
    """Keep inputs that can write the same item together in one worker."""
    items = {
        path.parent
        for path, collection_id in files
        if opts.item_id is not None
        or path in opts.recorded_items
        or path.parent != opts.catalog_root / collection_id
    }
    groups: dict[Path, list[tuple[Path, str]]] = {}
    for path, collection_id in files:
        key = path
        if path.parent in items:
            key = path.parent
        elif path.suffix.lower() in RASTER_EXTENSIONS:
            # In the collection directory, the stem is the item ID.
            key = path.with_suffix("")
        groups.setdefault(key, []).append((path, collection_id))
    return list(groups.values())


def _prepare_files(files: list[tuple[Path, str]], opts: _PrepareOptions) -> list[_FileOutcome]:
    """Prepare files one after the other."""
    return [_prepare_single_file(path, collection_id, opts) for path, collection_id in files]


def _phase_process(
    files_to_process: list[tuple[Path, str]],
    opts: _PrepareOptions,
    *,
    workers: int,
    on_progress: Callable[[Path], None] | None,
    result: _ProcessResult | None = None,
) -> _ProcessResult:
    """Phase 2: prepare every collected file, sequentially or across workers."""
    from portolan_cli.convert import _batch_has_output_inputs

    if result is None:
        result = _ProcessResult()
    if workers > 1 and _batch_has_output_inputs(
        [path for path, _ in files_to_process], opts.catalog_root, opts.state
    ):
        workers = 1

    if workers == 1:
        # Sequential execution (original behavior)
        for file_path, coll_id in files_to_process:
            if on_progress is not None:
                on_progress(file_path)
            _fold_prepared(
                result,
                _prepare_single_file(file_path, coll_id, opts),
                file_path,
                opts.catalog_root,
            )
        return result

    # Parallel execution with ThreadPoolExecutor
    from concurrent.futures import ThreadPoolExecutor, as_completed

    logger.info("Using %d parallel workers for %d files", workers, len(files_to_process))

    with ThreadPoolExecutor(max_workers=workers) as executor:
        future_to_file = {
            submit(executor, _prepare_files, files, opts): files
            for files in _files_for_one_worker(files_to_process, opts)
        }
        # Process results as they complete (main thread)
        for future in as_completed(future_to_file):
            for (file_path, _coll_id), outcome in zip(
                future_to_file[future], future.result(), strict=True
            ):
                # The main thread calls this, so the CLI reporter needs no lock.
                if on_progress is not None:
                    on_progress(file_path)
                _fold_prepared(result, outcome, file_path, opts.catalog_root)

    return result


def _prepare_batch(
    files: list[tuple[Path, str]],
    opts: _PrepareOptions,
    targets: set[str],
    *,
    workers: int,
    on_progress: Callable[[Path], None] | None,
) -> _ProcessResult:
    """Resolve possible late conflicts before preparing independent catalog branches."""
    root = opts.catalog_root.resolve()
    candidates = {opts.standalone_ids.get(path, key) for path, key in files} | targets
    uncertain = candidates - targets
    result = _ProcessResult()
    if uncertain:
        try:
            require_flat_collections(root, candidates)
        except (ValueError, OSError):
            # Prepare uncertain sources with their hosts, before independent targets.
            sources = {
                path.parent
                for path, key in files
                if opts.standalone_ids.get(path, key) in uncertain
                and not is_collection_directory(
                    root / opts.standalone_ids.get(path, key), boundary=root
                )
            }
            first = [(path, key) for path, key in files if path.parent in sources]
            files = [(path, key) for path, key in files if path.parent not in sources]
            state = opts.state or RunState.open(root)
            independent = _collection_targets(
                files,
                opts.catalog_root,
                state,
                reuse=opts.force and not opts.reconvert,
                recorded_items=opts.recorded_items,
                standalone_ids=opts.standalone_ids,
            )
            with preserve_cog_replacements():
                result = _phase_process(first, opts, workers=workers, on_progress=on_progress)
                _require_prepared_flat(
                    result,
                    opts.catalog_root,
                    state,
                    independent=independent,
                    recorded_items=opts.recorded_items,
                )
    return _phase_process(files, opts, workers=workers, on_progress=on_progress, result=result)


def _collection_license_on_disk(collection_json_path: Path) -> tuple[str | None, bool]:
    """Read the license and license-link state off a collection.json already on disk."""
    try:
        data = json.loads(collection_json_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None, False

    if not isinstance(data, dict):
        return None, False

    license_id = data.get("license")
    links = data.get("links")
    has_link = isinstance(links, list) and any(
        isinstance(link, dict) and link.get("rel") == LICENSE_REL for link in links
    )
    return (license_id if isinstance(license_id, str) else None), has_link


def _require_licenses(
    catalog_root: Path, collection_ids: set[str], state: RunState | None = None
) -> None:
    """Stop the add when a target collection would end up with no usable license."""
    for coll_id in sorted(collection_ids):
        collection_dir = catalog_root / Path(*coll_id.split("/"))
        on_disk_license, on_disk_link = _collection_license_on_disk(
            collection_dir / "collection.json"
        )
        metadata = (
            state.metadata(collection_dir)
            if state is not None
            else load_merged_metadata(collection_dir, catalog_root)
        )
        declared = resolve_license(metadata)

        license_id = declared.license_id if declared is not None else on_disk_license
        has_license_link = on_disk_link or (
            declared is not None and declared.license_url is not None
        )

        gap = license_gap(license_id, has_license_link=has_license_link)
        if gap is not None:
            raise MissingLicenseError(f"collection '{coll_id}'", gap)


def add_files(  # noqa: PLR0913 - each add option is a keyword argument
    *,
    paths: list[Path],
    catalog_root: Path,
    collection_id: str | None = None,
    item_id: str | None = None,
    item_datetime: datetime | None = None,
    on_progress: Callable[[Path], None] | None = None,
    workers: int = 1,
    force: bool = False,
    reconvert: bool = False,
    skip_partitioning: bool = False,
    merge_strategy: MergeStrategy = MergeStrategy.SMART,
    skip_reasons: dict[Path, str] | None = None,
    state: RunState | None = None,
) -> tuple[list[ItemInfo], list[Path], list[AddFailure]]:
    """Add files to a Portolan catalog."""
    from portolan_cli.catalog import create_intermediate_catalogs
    from portolan_cli.version_ops import owned_run

    # Every footer read of the run goes through the run memo (formats.in_run).
    with owned_run(catalog_root, state) as run_state, in_run(run_state):
        skipped: list[Path] = []

        # Phase 1: Collect + filter the files to process (fast, no GDAL).
        with span("add.collect") as stage:
            reasons = skip_reasons if skip_reasons is not None else {}
            recorded_items: dict[Path, list[_RecordedItem]] = {}
            standalone_ids: dict[Path, str] = {}
            collection_failures: list[AddFailure] = []
            files_to_process = _collect_files_for_add(
                paths,
                catalog_root,
                collection_id,
                skipped,
                force=force,
                item_id=item_id,
                skip_reasons=reasons,
                state=run_state,
                recorded_items=recorded_items,
                failures=collection_failures,
                standalone_ids=standalone_ids,
            )
            stage.set(files=len(files_to_process), skipped=len(skipped))
        if not files_to_process:
            return [], skipped, collection_failures

        targets = _collection_targets(
            files_to_process,
            catalog_root,
            run_state,
            reuse=force and not reconvert,
            recorded_items=recorded_items,
            standalone_ids=standalone_ids,
        )
        _require_flat_targets(catalog_root, targets)
        # Phase 1.5: refuse the add before any GDAL work if a target collection would lack a license.
        with span("add.licenses"):
            _require_licenses(
                catalog_root,
                {coll_id for _, coll_id in files_to_process}
                | {owner for records in recorded_items.values() for _, owner, _ in records},
                run_state,
            )

        opts = _plan_batch(
            files_to_process,
            _PrepareOptions(
                catalog_root=catalog_root,
                item_id=item_id,
                item_datetime=item_datetime,
                force=force,
                reconvert=reconvert,
                skip_partitioning=skip_partitioning,
                state=run_state,
                vector_settings=get_vector_settings(catalog_root, state=run_state),
                recorded_items=recorded_items,
                standalone_ids=standalone_ids,
            ),
        )

        # Phase 2: prepare each file (GDAL work), accumulating prepared items.
        with span("add.process", files=len(files_to_process), workers=workers) as stage:
            proc = _prepare_batch(
                files_to_process,
                opts,
                targets,
                workers=workers,
                on_progress=on_progress,
            )
            stage.set(prepared=len(proc.prepared_items), failures=len(proc.failures))
        failures = [*collection_failures, *proc.failures]
        for path, reason in proc.skips.items():
            skipped.append(path)
            reasons[path] = reason
        # Phase 2.5: plan the deferred non-geo files, so that a collection that
        # finalize writes takes its companions in the same write.
        plan = _plan_deferred(
            proc, catalog_root, failures, run_state, recorded_items=recorded_items
        )
        for coll_id in sorted({p.collection_id for p in proc.prepared_items}):
            create_intermediate_catalogs(coll_id, catalog_root)

        # Phase 2.6: finalize writes each collection once.
        with span("add.finalize", items=len(proc.prepared_items)):
            added: list[ItemInfo] = finalize_items(
                catalog_root,
                proc.prepared_items,
                merge_strategy,
                state=run_state,
                companions=plan.companions,
            )

        # Phase 3: write the deferred files that finalize did not write.
        touched_items: list[tuple[str, str, Path]] = []
        with span("add.deferred_non_geo", files=len(proc.deferred_non_geo)):
            affected_collections = _write_deferred(
                plan,
                {p.collection_id for p in proc.prepared_items},
                catalog_root,
                added=added,
                skipped=skipped,
                merge_strategy=merge_strategy,
                touched_items=touched_items,
                skip_reasons=reasons,
                state=run_state,
            )

        # Phase 4: run the enrichment hooks on the documents phase 3 changed.
        with span("add.enrich", items=len(touched_items)):
            _enrich_deferred_documents(catalog_root, affected_collections, touched_items)

        # Phase 3 tracks a non-geospatial file next to a geo file as an asset and
        # lists it as skipped, because it is not converted.
        for path in skipped:
            reasons.setdefault(path, SKIP_COMPANION)
        return added, skipped, failures


@dataclass(frozen=True)
class AddOutcome:
    """The result of one ``portolan add`` run (:func:`run_add`)."""

    added: list[ItemInfo]
    skipped: list[tuple[Path, str]]
    failures: list[AddFailure]
    mirrors: MirrorReport
    pmtiles: PMTilesReport

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of ``portolan add``."""
        return {
            "added": [
                {
                    "item_id": ds.item_id,
                    "collection_id": ds.collection_id,
                    "format_type": ds.format_type or "unknown",
                    "bbox": ds.bbox,
                }
                for ds in self.added
            ],
            "skipped": [{"path": str(p), "reason": reason} for p, reason in self.skipped],
            "failures": [{"path": str(f.path), "error": f.error} for f in self.failures],
        }


def _classify_tracked_workbooks(
    skipped: list[Path], skip_reasons: dict[Path, str], state: RunState
) -> dict[Path, set[str]]:
    """Recognize tracked Excel companions and identify the collections that actually own them."""
    tracked_owners: dict[Path, set[str]] = {}
    root = state.catalog_root.resolve()
    for path in skipped:
        if skip_reasons.get(path) != SKIP_EXCEL:
            continue
        owners = state.tracked_local_owners(path)
        if owners:
            same = all(state.unchanged(path, asset) for _, _, asset in owners)
            skip_reasons[path] = SKIP_COMPANION if same else SKIP_CHANGED_COMPANION
            tracked_owners[path] = {owner.relative_to(root).as_posix() for owner, _, _ in owners}
    return tracked_owners


def _collections_to_refresh(
    added: list[ItemInfo],
    skips: list[tuple[Path, str]],
    catalog_root: Path,
    state: RunState | None = None,
    *,
    tracked_owners: dict[Path, set[str]] | None = None,
) -> tuple[set[str], set[str]]:
    """Warn about each file that stayed out of the catalog, and find the collections to refresh."""
    from portolan_cli.remove import _resolve_collection_dir

    versioned = {a.collection_id for a in added if a.collection_id}
    affected = set(versioned)
    for p, reason in skips:
        if reason not in SKIPS_THAT_TRACK:
            emit("warn", f"Skipping {p.name}: {reason}")
            continue
        if tracked_owners is not None and p in tracked_owners:
            affected.update(tracked_owners[p])
            continue
        # A nested collection id spans several path segments.
        recorded = _recorded_item(p, state) if state is not None and p.parent.is_dir() else None
        if recorded is not None:
            affected.add(recorded[1])
        elif (collection_dir := _resolve_collection_dir(p, catalog_root)) is not None:
            affected.add(collection_dir.relative_to(catalog_root.resolve()).as_posix())
    return affected, versioned


def run_add(  # noqa: PLR0913 - each add option is a keyword argument
    paths: list[Path],
    catalog_root: Path,
    *,
    item_id: str | None = None,
    item_datetime: datetime | None = None,
    workers: int = 1,
    generate_parquet: bool = False,
    generate_pmtiles: bool = False,
    force_pmtiles: bool = False,
    generate_thumbnails: bool | None = None,
    force_thumbnails: bool = False,
    force: bool = False,
    reconvert: bool = False,
    merge_strategy: str = "smart",
    skip_partitioning: bool = False,
    on_progress: Callable[[Path], None] | None = None,
    adding: AbstractContextManager[object] | None = None,
    on_message: MessageCallback | None = None,
    on_step: Callable[[MirrorReport | PMTilesOutcome], None] | None = None,
    state: RunState | None = None,
) -> AddOutcome:
    """Run the whole ``portolan add`` workflow: add the files, then the side-steps."""
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnails
    from portolan_cli.report import reporting
    from portolan_cli.stac import MergeStrategy
    from portolan_cli.stac_parquet import generate_parquet_mirrors
    from portolan_cli.version_ops import commit_run
    from portolan_cli.viz import pmtiles
    from portolan_core import trace
    from portolan_core.run_state import RunState

    if state is None:
        state = RunState.open(catalog_root)
    with reporting(on_message):
        skip_reasons: dict[Path, str] = {}
        with adding or contextlib.nullcontext():
            added, skipped, failures = add_files(
                paths=paths,
                catalog_root=catalog_root,
                collection_id=None,
                item_id=item_id,
                item_datetime=item_datetime,
                on_progress=on_progress,
                workers=workers,
                force=force,
                reconvert=reconvert,
                skip_partitioning=skip_partitioning,
                merge_strategy=MergeStrategy(merge_strategy),
                skip_reasons=skip_reasons,
                state=state,
            )
        # add_files gives every skip a reason. A path without one reads as unchanged.
        tracked_owners = _classify_tracked_workbooks(skipped, skip_reasons, state)
        skips = [(p, skip_reasons.get(p, SKIP_UNCHANGED)) for p in skipped]
        affected, versioned = _collections_to_refresh(
            added, skips, catalog_root, state, tracked_owners=tracked_owners
        )

        try:
            with trace.span("add.mirrors"):
                mirrors = generate_parquet_mirrors(
                    catalog_root,
                    # An add can change an item that belongs to another collection.
                    affected | state.staged().keys(),
                    generate_parquet=generate_parquet,
                    versioned_collections=versioned,
                    state=state,
                )
            if on_step is not None:
                on_step(mirrors)
            with trace.span("add.pmtiles"):
                tiles = pmtiles.generate_or_suggest_pmtiles(
                    catalog_root,
                    affected,
                    generate_pmtiles=generate_pmtiles,
                    force=force_pmtiles,
                    state=state,
                    on_outcome=on_step,
                )
            if tiles.failure is None:
                ensure_collection_thumbnails(
                    catalog_root,
                    affected,
                    generate=generate_thumbnails,
                    force=force_thumbnails,
                    versioned_collections=versioned,
                    state=state,
                )
        finally:
            if not failures or affected or state.staged():
                commit_run(state)
    return AddOutcome(added, skips, failures, mirrors, tiles)


def _enrich_deferred_documents(
    catalog_root: Path,
    affected_collections: set[Path],
    touched_items: list[tuple[str, str, Path]],
) -> None:
    """Run the enrichment hooks on the items and collections phase 3 changed."""
    for coll_id, item_id, item_path in dict.fromkeys(touched_items):
        if item_path.exists():
            enrich_item_file(
                item_path,
                EnrichContext(
                    catalog_root=catalog_root,
                    collection_id=coll_id,
                    document_path=item_path,
                    item_id=item_id,
                ),
            )
    for collection_dir in sorted(affected_collections):
        collection_path = collection_dir / "collection.json"
        if collection_path.exists():
            enrich_collection_file(
                collection_path,
                EnrichContext(
                    catalog_root=catalog_root,
                    collection_id=collection_dir.relative_to(catalog_root).as_posix(),
                    document_path=collection_path,
                ),
            )


def _collection_aoi_bbox(collection_dir: Path) -> list[float]:
    """Read a tabular collection's area-of-interest bbox from collection.json."""
    collection_json = collection_dir / "collection.json"
    if collection_json.exists():
        with Path(collection_json).open(encoding="utf-8") as f:
            bboxes = json.load(f).get("extent", {}).get("spatial", {}).get("bbox", [])
        if bboxes and isinstance(bboxes[0], list):
            return [float(v) for v in bboxes[0]]
    return [-180.0, -90.0, 180.0, 90.0]


#: Tracked files that make a directory a home for companions. A tabular file
#: counts only when it is GeoParquet. Tiles render data and own no companion.
_COMPANION_HOST_EXTENSIONS = GEOSPATIAL_EXTENSIONS - TABULAR_EXTENSIONS - {PMTILES_SUFFIX}


def _hosts_companions(path: Path, catalog_root: Path, state: RunState | None) -> bool:
    """Report whether a tracked file is geospatial data that companions attach to."""
    suffix = path.suffix.lower()
    if not path.exists():
        return False
    selected = select_handler(path, catalog_root, state=state)
    if selected is None:
        return False
    if suffix == ".parquet":
        return path.is_file() and is_geoparquet(path)
    return suffix in _COMPANION_HOST_EXTENSIONS or not is_builtin(selected[0])


def _recorded_geo_target(
    source_dir: Path, requested_id: str, state: RunState
) -> tuple[Path, str, str | None] | None:
    """Find an unambiguous owner of tracked geospatial files beside the companion."""
    root = state.catalog_root.resolve()
    source_dir = source_dir.resolve()
    candidates = dict.fromkeys(
        (state.collection_dir(requested_id).resolve(), *source_dir.parents, source_dir)
    )
    targets: set[tuple[Path, str, str | None]] = set()
    for collection_dir in candidates:
        if collection_dir == root or not collection_dir.is_relative_to(root):
            continue
        if not (collection_dir / "versions.json").is_file():
            continue
        coll_id = collection_dir.relative_to(root).as_posix()
        try:
            assets = state.tracked_assets(collection_dir)
        except (ValueError, TypeError, AttributeError) as error:
            raise ValueError(f"{collection_dir / 'versions.json'}: {error}") from error
        for asset in assets.values():
            host = root / asset.href
            if (
                host.name == PARQUET_FILENAME
                or host.parent.resolve() != source_dir
                or not host.resolve().is_relative_to(collection_dir)
                or not _hosts_companions(host, state.catalog_root, state)
            ):
                continue
            items = [item for item in _recorded_items(host, state) if item[1] == coll_id]
            targets.update(items)
            if not items and collection_dir == source_dir:
                targets.add((collection_dir, coll_id, None))
    if len(targets) == 1:
        return next(iter(targets))
    owners = {owner for _, owner, _ in targets}
    if len(owners) == 1 and source_dir == state.collection_dir(next(iter(owners))).resolve():
        return source_dir, next(iter(owners)), None
    return None


def _recorded_companion_collection(
    source_dir: Path, requested_id: str, state: RunState
) -> str | None:
    target = _recorded_geo_target(source_dir, requested_id, state)
    return target[1] if target is not None else None


def _map_recorded_geo_dirs(
    deferred_non_geo: list[tuple[Path, Path, str]],
    source_to_item_dir: dict[Path, tuple[Path, str, str]],
    source_to_collection_dir: dict[Path, tuple[Path, str]],
    state: RunState,
) -> None:
    """Map each companion directory with an unambiguous tracked geospatial host."""
    for _file, source_dir, requested_id in deferred_non_geo:
        if source_dir in source_to_item_dir or source_dir in source_to_collection_dir:
            continue
        target = _recorded_geo_target(source_dir, requested_id, state)
        if target is not None:
            path, coll_id, item_id = target
            if item_id is None:
                source_to_collection_dir[source_dir] = (path, coll_id)
            else:
                source_to_item_dir[source_dir] = (path, coll_id, item_id)


def _require_flat_targets(catalog_root: Path, targets: set[str]) -> None:
    """Validate actual collection IDs before checking the prospective layout."""
    for collection_id in sorted(targets):
        _validate_collection_id(collection_id)
    require_flat_collections(catalog_root, targets)


def _collection_targets(
    files: list[tuple[Path, str]],
    catalog_root: Path,
    state: RunState,
    *,
    reuse: bool = False,
    recorded_items: dict[Path, list[_RecordedItem]] | None = None,
    standalone_ids: dict[Path, str] | None = None,
) -> set[str]:
    """Find the collection targets, excluding tables with a geospatial host."""
    geo = [(path, key) for path, key in files if _hosts_companions(path, catalog_root, state)]
    hosts = {path.parent for path, _ in geo}
    recorded_items = recorded_items or {}
    standalone_ids = standalone_ids or {}
    targets = (
        {key for _, key in geo}
        | {key for path, key in files if path.suffix.lower() not in TABULAR_EXTENSIONS}
        | {owner for path, _ in files for _, owner, _ in recorded_items.get(path, ())}
    )
    tables = [
        (path, path.parent, standalone_ids.get(path, key))
        for path, key in files
        if standalone_ids.get(path, key) not in targets
        and not recorded_items.get(path)
        and not is_collection_directory(
            catalog_root / standalone_ids.get(path, key), boundary=catalog_root
        )
    ]
    items: dict[Path, tuple[Path, str, str]] = {}
    collections: dict[Path, tuple[Path, str]] = {}
    missing_hosts = [entry for entry in tables if entry[1] not in hosts]
    _map_recorded_geo_dirs(missing_hosts, items, collections, state)
    targets.update(owner for _, owner, _ in items.values())
    targets.update(owner for _, owner in collections.values())
    hosts.update(items, collections)
    assigned_ids = dict(files)
    for path, directory, standalone_id in tables:
        assigned_id = assigned_ids[path]
        standalone_enabled = directory not in hosts and state.setting(
            "tabular.enabled", collection_dir=catalog_root / standalone_id
        )
        if assigned_id == standalone_id and standalone_enabled:
            targets.add(standalone_id)
        elif _csv_has_geometry(path, reuse=reuse):
            targets.add(assigned_id)
        elif standalone_enabled:
            targets.add(standalone_id)
    return targets


def _csv_has_geometry(path: Path, *, reuse: bool = False) -> bool:
    """Use the converter's read-only geometry probe for ambiguous companion tables."""
    if path.suffix.lower() not in {".csv", ".tsv"}:
        return False
    from duckdb import Error
    from geoparquet_io.core.convert import _detect_csv_geometry_column
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection

    if reuse:
        with contextlib.suppress(OutputExistsError):
            target = claim_output(path, path.with_suffix(".parquet"))
            if target.is_file():
                return is_geoparquet(target)
    with contextlib.suppress(Error), get_duckdb_connection() as connection:
        return bool(
            _detect_csv_geometry_column(connection, str(path), None, None, None, None, False)
        )
    return False


@dataclass
class _DeferredPlan:
    """Where each deferred file without geometry goes (phase 3)."""

    item_companions: list[tuple[Path, tuple[Path, str, str]]] = field(default_factory=list)
    companions: dict[str, list[CompanionAsset]] = field(default_factory=dict)
    tabular: set[str] = field(default_factory=set)
    tabular_added: dict[str, list[tuple[Path, list[str]]]] = field(default_factory=dict)
    companion_files: list[Path] = field(default_factory=list)


def _require_prepared_flat(
    proc: _ProcessResult,
    catalog_root: Path,
    state: RunState,
    *,
    independent: set[str] | None = None,
    recorded_items: dict[Path, list[_RecordedItem]] | None = None,
) -> None:
    """Resolve recorded hosts and check the actual and still-planned targets."""
    recorded_items = recorded_items or {}
    deferred = [entry for entry in proc.deferred_non_geo if not recorded_items.get(entry[0])]
    _map_recorded_geo_dirs(
        deferred,
        proc.source_to_item_dir,
        proc.source_to_collection_dir,
        state,
    )
    targets = {p.collection_id for p in proc.prepared_items} | {
        owner
        for path, _, _ in proc.deferred_non_geo
        for _, owner, _ in recorded_items.get(path, ())
    }
    targets.update(
        proc.source_to_item_dir[directory][1]
        for _, directory, _ in deferred
        if directory in proc.source_to_item_dir
    )
    targets.update(
        proc.source_to_collection_dir[directory][1]
        for _, directory, _ in deferred
        if directory in proc.source_to_collection_dir
    )
    targets.update(
        key
        for _, directory, key in deferred
        if directory not in proc.source_to_item_dir
        and directory not in proc.source_to_collection_dir
        and state.setting("tabular.enabled", collection_dir=catalog_root / key)
    )
    _require_flat_targets(catalog_root, targets | (independent or set()))


def _plan_deferred(
    proc: _ProcessResult,
    catalog_root: Path,
    failures: list[AddFailure],
    state: RunState,
    *,
    recorded_items: dict[Path, list[_RecordedItem]],
) -> _DeferredPlan:
    """Decide where each deferred file goes, before any collection is written."""
    plan = _DeferredPlan()
    _require_prepared_flat(proc, catalog_root, state, recorded_items=recorded_items)
    source_to_item_dir = proc.source_to_item_dir
    source_to_collection_dir = proc.source_to_collection_dir
    deferred = []
    for file_path, source_dir, coll_id in proc.deferred_non_geo:
        recorded = recorded_items.get(file_path, [])
        if recorded:
            plan.item_companions.extend((file_path, item) for item in recorded)
        else:
            deferred.append((file_path, source_dir, coll_id))
    for file_path, source_dir, coll_id in deferred:
        try:
            if source_dir in source_to_item_dir:
                item = source_to_item_dir[source_dir]
                _validate_add_destinations(file_path, item[1], [], state)
                plan.item_companions.append((file_path, item))
            elif source_dir in source_to_collection_dir:
                _, owner_id = source_to_collection_dir[source_dir]
                _validate_add_destinations(file_path, owner_id, [], state)
                logger.info("Tracking %s as a collection-level companion asset", file_path)
                plan.companions.setdefault(owner_id, []).append(CompanionAsset(file_path))
                plan.companion_files.append(file_path)
            else:
                _plan_tabular(plan, file_path, coll_id, catalog_root, failures, state)
        except Exception as err:
            # Record the failure and continue.
            failures.append(AddFailure(path=file_path, error=str(err)))
    return plan


def _plan_tabular(
    plan: _DeferredPlan,
    file_path: Path,
    coll_id: str,
    catalog_root: Path,
    failures: list[AddFailure],
    state: RunState,
) -> None:
    """Plan a file with no geo file beside it as standalone tabular data."""
    collection_dir = catalog_root / Path(*coll_id.split("/"))
    if not state.setting("tabular.enabled", collection_dir=collection_dir):
        failures.append(
            AddFailure(
                path=file_path,
                error=(
                    f"Tabular data support is disabled. "
                    f"File '{file_path.name}' has no geometry and no companion "
                    f"geospatial file in the same directory. "
                    f"To track standalone tabular data as collection-level assets, "
                    f"set 'tabular.enabled: true' in .portolan/config.yaml"
                ),
            )
        )
        return
    state.require_local_asset_key(file_path, collection_dir)
    if not (collection_dir / "collection.json").exists():
        # Phase 3 reads this file. Fail here, before any collection is written.
        _get_metadata_yaml_bbox(collection_dir)
    convert = state.setting("tabular.convert", collection_dir=collection_dir)
    if convert and file_path.suffix.lower() != ".parquet":
        # Convert CSV/TSV to Parquet via gpio and track both files. The plan takes the
        # collection only after the conversion, so a failed one writes nothing.
        asset_path = convert_tabular(file_path, collection_dir, state=state)
        new = [CompanionAsset(asset_path), CompanionAsset(file_path, ROLE_SOURCE)]
        names = [asset_path.name, file_path.name]
    else:
        asset_path = file_path
        new = [CompanionAsset(file_path)]
        names = [file_path.name]
    plan.companions.setdefault(coll_id, []).extend(new)
    plan.tabular.add(coll_id)
    logger.info("Tracking %s as standalone tabular collection-level asset", asset_path)
    plan.tabular_added.setdefault(coll_id, []).append((asset_path, names))


def _write_deferred(
    plan: _DeferredPlan,
    finalized: set[str],
    catalog_root: Path,
    *,
    added: list[ItemInfo],
    skipped: list[Path],
    merge_strategy: MergeStrategy,
    touched_items: list[tuple[str, str, Path]],
    skip_reasons: dict[Path, str],
    state: RunState,
) -> set[Path]:
    """Write the deferred files that ``finalize_items`` did not write (phase 3)."""
    affected: set[Path] = set()
    for file_path, item in plan.item_companions:
        try:
            _track_companion_in_item(file_path, item, catalog_root, touched_items, state)
        except AssetKeyCollisionError as err:
            skip_reasons[file_path] = err.message
        else:
            affected.add(catalog_root / item[1])
        if file_path not in skipped:
            skipped.append(file_path)

    created = False
    for coll_id, companions in plan.companions.items():
        collection_dir = catalog_root / Path(*coll_id.split("/"))
        if coll_id not in finalized:
            created |= _write_companion_collection(
                catalog_root, coll_id, companions, merge_strategy, coll_id in plan.tabular, state
            )
            stage_companions(state, coll_id, [c.path for c in companions])
        affected.add(collection_dir)
    if created:
        _sweep_catalog(catalog_root, state)
    elif affected:
        # A tabular collection takes its providers from metadata.yaml, so it can turn the catalog
        # into a mirror; the root then needs its sync time (PTL-PRO-003).
        update_catalog_provenance(catalog_root)

    staged = state.staged()
    item_ids: dict[str, dict[Path, str]] = {}
    for owner, item_id, item_path in touched_items:
        # Key on the directory of the item file, so a --item-id item matches too.
        item_ids.setdefault(owner, {})[item_path.parent] = item_id
    for directory in sorted(affected):
        coll_id = directory.relative_to(catalog_root).as_posix()
        change = staged.get(coll_id)
        if coll_id not in finalized and change is not None:
            stage_deferred_post_add(state, coll_id, change.assets, item_ids.get(coll_id, {}))

    skipped.extend(plan.companion_files)
    for coll_id, assets in plan.tabular_added.items():
        collection_dir = catalog_root / Path(*coll_id.split("/"))
        added.extend(
            ItemInfo(
                item_id=asset_path.stem,
                collection_id=coll_id,
                format_type=None,
                bbox=_collection_aoi_bbox(collection_dir),
                asset_paths=names,
            )
            for asset_path, names in assets
        )
    return affected


def _write_companion_collection(
    catalog_root: Path,
    coll_id: str,
    companions: list[CompanionAsset],
    merge_strategy: MergeStrategy,
    create: bool,
    state: RunState,
) -> bool:
    """Write the companions of one collection in one ``collection.json`` write."""
    collection_dir = catalog_root / Path(*coll_id.split("/"))
    collection_json_path = collection_dir / "collection.json"
    if collection_json_path.exists():
        data = json.loads(collection_json_path.read_text(encoding="utf-8"))
        # metadata.yaml applies here too, so `add --force` carries an edited title, license, or
        # providers into STAC.
        apply_human_metadata_to_dict(data, collection_dir, catalog_root, state)
        add_companion_assets(data, collection_dir, companions, merge_strategy, state)
        validate_extraction_stac_destination(collection_json_path)
        write_json_atomic(collection_json_path, data)
        return False
    if not create:
        logger.warning("collection.json not found: %s", collection_json_path)
        return False
    collection = _new_tabular_collection(catalog_root, coll_id, collection_dir, state)
    collection_dir.mkdir(parents=True, exist_ok=True)
    from portolan_cli.catalog import create_intermediate_catalogs

    create_intermediate_catalogs(coll_id, catalog_root)

    def finish(data: dict[str, Any]) -> None:
        add_companion_assets(data, collection_dir, companions, merge_strategy, state)

    _save_collection_with_links(
        collection, collection_dir, catalog_root, coll_id, finish, state=state
    )
    return True


def _track_companion_in_item(
    file_path: Path,
    item: tuple[Path, str, str],
    catalog_root: Path,
    touched_items: list[tuple[str, str, Path]] | None,
    state: RunState,
) -> None:
    """Add a local non-geospatial file to its recorded item."""
    item_path, coll_id, item_id = item
    collection_dir = state.collection_dir(coll_id)
    state.require_local_asset_key(file_path, collection_dir)
    logger.info(
        "Tracking %s as non-geospatial %s asset (no conversion): %s",
        file_path,
        file_path.suffix.upper().lstrip("."),
        file_path.name,
    )
    _update_item_with_asset(
        catalog_root=catalog_root,
        collection_id=coll_id,
        item_id=item_id,
        state=state,
        item_json_path=item_path,
        companion_path=file_path,
    )
    if touched_items is not None:
        touched_items.append((coll_id, item_id, item_path))


def _update_item_with_asset(
    catalog_root: Path,
    collection_id: str,
    item_id: str,
    state: RunState,
    *,
    item_json_path: Path | None = None,
    companion_path: Path | None = None,
) -> None:
    """Update a STAC item's companion assets."""
    collection_dir = catalog_root / collection_id
    item_json_path = item_json_path or collection_dir / item_id / f"{item_id}.json"
    item_dir = item_json_path.parent

    from portolan_core.stac_links import ItemFile

    item = (
        ItemFile.read_stac(item_json_path)
        if collection_dir.resolve() in state.item_collections(item_json_path)
        else None
    )
    if item is None:
        logger.warning("Owned item JSON not found: %s", item_json_path)
        return
    if companion_path is None:
        logger.warning("No primary or companion file supplied for %s", item_json_path)
        return
    from portolan_cli.stac_parquet import declare_extensions_in_use
    from portolan_core.checksums import file_fields_from

    state.require_local_asset_key(companion_path, collection_dir)
    digest = state.checksum(companion_path)
    size = companion_path.stat().st_size
    keys = item.keys_of(companion_path)
    if not keys:
        key = companion_path.stem
        if key in item.assets:
            key = companion_path.name
        if key in item.assets:
            raise AssetKeyCollisionError(
                collection_id, key, str(item.assets[key].get("href")), companion_path.name
            )
        from portolan_cli.utils import relative_href

        item.assets[key] = {
            "href": relative_href(item_dir.resolve(), companion_path.resolve()),
            "type": _get_media_type(companion_path),
            "roles": [_get_asset_role(companion_path)],
        }
        keys = [key]
    for key in keys:
        item.assets[key].update(file_fields_from(digest, size))
    declare_extensions_in_use(item.item)
    validate_extraction_stac_destination(item_json_path)
    write_json_atomic(item_json_path, item.item)
    _stage_item_companion_files(state, collection_id, [(companion_path, digest, size)])


def _stage_item_companion_files(
    state: RunState, collection_id: str, files: Iterable[tuple[Path, str, int]]
) -> None:
    """Stage item companion changes without dropping conversion provenance."""
    collection_dir = state.collection_dir(collection_id)
    tracked = state.tracked_assets(collection_dir)
    refreshed: dict[str, Asset] = {}
    for path, checksum, size in files:
        key = state.require_local_asset_key(path, collection_dir)
        href = f"{collection_id}/{key}"
        # A directory rescan refreshes bytes, not conversion ownership or the freshness baseline;
        # losing source_path makes claim_output refuse the next reconversion.
        previous = tracked.get(key, Asset(sha256=checksum, size_bytes=size, href=href))
        refreshed[key] = replace(
            previous, sha256=checksum, size_bytes=size, href=href, mtime=path.stat().st_mtime
        )
    state.stage(collection_id, minor=True, assets=refreshed)
