"""Batch finalization for the add pipeline: STAC-write + backend coordination."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, replace
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import pystac
from pystac.layout import AsIsLayoutStrategy

from portolan_cli.hookspecs import EnrichContext
from portolan_cli.humanize import humanize_slug
from portolan_cli.metadata import extract_geoparquet_metadata
from portolan_cli.metadata.geoparquet import GeoParquetMetadata
from portolan_cli.raster_assets import RASTER_SUFFIXES, raster_header, states_a_place
from portolan_cli.report import emit
from portolan_cli.stac import (
    DEFAULT_LICENSE,
    PROVISIONAL_END_DATETIME,
    PROVISIONAL_START_DATETIME,
    CollectionMember,
    MergeStrategy,
    add_asset_to_collection,
    add_collection_properties_from_metadata,
    add_geoparquet_facts,
    add_item_to_collection,
    add_partition_metadata_to_collection,
    add_table_extension,
    aggregate_table_metadata,
    apply_collection_fields,
    apply_collection_fields_to_dict,
    apply_human_license,
    apply_human_providers,
    apply_human_titles,
    apply_provenance,
    build_stac_extensions,
    create_collection,
    declare_file_extension,
    derive_collection_fields,
    geometry_type_list,
    holds_other_vectors,
    is_hand_written_column,
    merge_table_columns,
    summarize_tables,
    update_catalog_provenance,
)
from portolan_cli.stac_enrich import enrich_collection_file, enrich_item_file
from portolan_cli.stac_io import (
    LocalStacIO,
    current_extraction_io,
    iter_object_links,
    validate_extraction_stac_destination,
)
from portolan_cli.utils import href_root, relative_href
from portolan_core.bbox import to_2d_bbox
from portolan_core.collection_facts import read_object
from portolan_core.config import load_merged_metadata, load_own_metadata
from portolan_core.errors import InvalidStacObjectError
from portolan_core.json_io import write_json_atomic
from portolan_core.query import ItemInfo
from portolan_core.stac_links import (
    ItemFile,
    contained_asset_path,
    contained_path,
    encode_asset_hrefs,
    file_href,
    in_link_order,
    is_glob_href,
    is_stac_item,
    iter_links,
    local_file,
    local_item_path,
    owned_item_hrefs,
    owned_item_links,
    published_base,
    resolve_href,
)
from portolan_core.versions import (
    Asset,
    versions_asset_key,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    from portolan_cli.backends.protocol import PostAddItemContext
    from portolan_cli.plugins.formats import FormatContext
    from portolan_cli.preparation import PreparedItem
    from portolan_core.run_state import RunState

logger = logging.getLogger(__name__)


def _deduplicate_collection_item_links(collection: pystac.Collection) -> None:
    """De-duplicate item links in a PySTAC collection."""
    seen_item_ids: set[str] = set()
    unique_links: list[pystac.Link] = []
    for link in collection.links:
        if link.rel == "item":
            # For item links, de-duplicate by target item's ID
            target = link.target
            if isinstance(target, pystac.Item):
                item_id_key = target.id
            else:
                # If target is a string (href), use it directly
                item_id_key = str(target) if target else ""
            if item_id_key in seen_item_ids:
                continue
            seen_item_ids.add(item_id_key)
        unique_links.append(link)
    collection.links = unique_links


def relative_root_href(catalog_root: PurePath, collection_dir: PurePath) -> str:
    """The href from ``collection_dir`` to the root ``catalog.json``, in POSIX."""
    return relative_href(collection_dir, PurePath(catalog_root) / "catalog.json")


def _set_structural_link(
    links: list[dict[str, Any]],
    rel: str,
    href: str,
    media_type: str = "application/json",
) -> None:
    """Point ``rel`` at ``href``, adding the link when it is absent."""
    for link in links:
        if link.get("rel") == rel:
            link.pop("title", None)
            link["href"] = href
            link["type"] = media_type
            return
    links.append({"rel": rel, "href": href, "type": media_type})


def _encode_tree_links(document: dict[str, Any], base: Path, *, uri_owner: bool = False) -> None:
    """Encode local object links from PySTAC's URI or filesystem representation."""
    for link, href in iter_object_links(document):
        if urlparse(href).scheme == "file":
            target = LocalStacIO().local_path(href)
            if target is not None:
                link["href"] = file_href(relative_href(base, target))
        elif (
            "://" not in href
            and (not uri_owner or Path(href).is_absolute())
            and (base / href).is_file()
        ):
            path = Path(href)
            link["href"] = file_href(relative_href(base, path) if path.is_absolute() else href)


def _set_collection_links(
    collection_data: dict[str, Any],
    catalog_root: Path,
    collection_dir: Path,
) -> None:
    """Fix the root and parent links and drop duplicate item links, in memory."""
    links: list[dict[str, Any]] = collection_data.setdefault("links", [])

    _set_structural_link(links, "root", relative_root_href(catalog_root, collection_dir))
    _set_structural_link(
        links, "parent", relative_href(collection_dir, collection_dir.parent / "catalog.json")
    )

    # Deduplicate item links (can occur when add is called multiple times)
    seen_item_hrefs: set[str] = set()
    deduped_links: list[dict[str, Any]] = []
    for link in collection_data.get("links", []):
        if link.get("rel") == "item":
            href = link.get("href", "")
            if href in seen_item_hrefs:
                continue
            seen_item_hrefs.add(href)
        deduped_links.append(link)
    collection_data["links"] = in_link_order(deduped_links)


def _fix_collection_links(
    collection_json_path: Path,
    catalog_root: Path,
    collection_dir: Path,
) -> None:
    """Apply :func:`_set_collection_links` to a ``collection.json`` on disk."""
    if not collection_json_path.exists():
        return

    collection_data = json.loads(collection_json_path.read_text(encoding="utf-8"))
    _encode_tree_links(collection_data, collection_dir)
    _set_collection_links(collection_data, catalog_root, collection_dir)
    validate_extraction_stac_destination(collection_json_path)
    write_json_atomic(collection_json_path, collection_data)


def _fix_item_links(
    collection_json_path: Path,
    catalog_root: Path,
    collection_dir: Path,
) -> None:
    """Repoint the structural links of every item this collection owns."""
    collection_path = local_item_path(catalog_root, collection_dir / collection_json_path.name)
    if collection_path is None:
        return
    root = catalog_root.resolve()
    # Read the same incoming links as ownership discovery, including organizing catalogs.
    seen: set[Path] = set()
    for _href, item_path, parent in owned_item_links(collection_path, within=root):
        if item_path in seen:
            continue
        seen.add(item_path)
        item = ItemFile.read_stac(item_path)
        if item is None:
            continue
        item_data = item.item
        item_dir = item_path.parent
        item_links: list[dict[str, Any]] = item_data.setdefault("links", [])

        _set_structural_link(
            item_links, "root", file_href(relative_href(item_dir, root / "catalog.json"))
        )
        _set_structural_link(item_links, "parent", file_href(relative_href(item_dir, parent)))
        _set_structural_link(
            item_links, "collection", file_href(relative_href(item_dir, collection_path))
        )
        item_data["links"] = in_link_order(item_links)
        validate_extraction_stac_destination(item_path)
        write_json_atomic(item_path, item_data)


def _update_catalog_links(catalog_root: Path, collection_id: str) -> None:
    """Ensure the catalog tree has a child link down to this collection."""
    from portolan_cli.catalog import update_catalog_links_for_nested

    update_catalog_links_for_nested(catalog_root, collection_id)


def _load_collection(path: Path) -> pystac.Collection:
    """Read a ``collection.json`` whose links PySTAC can follow."""
    return pystac.Collection.from_file(str(path), stac_io=LocalStacIO())


class _HoldCollectionIO(LocalStacIO):
    """Write each item that PySTAC saves, and hold the collection dict."""

    def __init__(self, collection_json_path: Path, state: RunState) -> None:
        super().__init__()
        self._target = collection_json_path.resolve()
        self._state = state
        self.held: dict[str, Any] | None = None

    def save_json(self, dest: Any, json_dict: dict[str, Any], *args: Any, **kwargs: Any) -> None:
        href = dest.get_absolute_href() if isinstance(dest, pystac.Link) else str(dest)
        if href is None:
            return
        local = self.local_path(href)
        path = local_item_path(self._state.catalog_root, local) if local is not None else None
        if path == self._target and json_dict.get("type") == "Collection":
            _encode_tree_links(json_dict, path.parent, uri_owner=urlparse(href).scheme == "file")
            self.held = json_dict
            return
        if (
            path is None
            or self._target.parent not in self._state.item_collections(path)
            or not is_stac_item(json_dict)
        ):
            return
        _encode_tree_links(json_dict, path.parent, uri_owner=urlparse(href).scheme == "file")
        super().save_json(dest, json_dict, *args, **kwargs)


def _declare_conformance_links(
    collection_data: dict[str, Any], collection_dir: Path, *, readme_link: bool
) -> None:
    """Add the profile schema URI and the AGENTS.md and README.md links in memory."""
    from portolan_cli.readme import _ensure_readme_link
    from portolan_cli.stac import ensure_portolan_schema_uri
    from portolan_core.agents_md import (
        agents_link_is_wellformed,
        build_agents_link,
        find_agents_link,
    )

    ensure_portolan_schema_uri(collection_data)
    links = collection_data.setdefault("links", [])
    link = find_agents_link(links)
    if link is None:
        links.append(build_agents_link())
    elif not agents_link_is_wellformed(link):
        link.update(build_agents_link())
    if readme_link:
        _ensure_readme_link(collection_dir, collection_data)


def _deduplicate_owned_links(data: dict[str, Any], collection_path: Path, root: Path) -> None:
    """Keep incoming links via organizing catalogs, and one direct link per local target."""
    root = root.resolve()
    collection_path = collection_path.resolve()
    prior = owned_item_links(collection_path, within=root)
    direct = {path for _href, path, parent in prior if parent == collection_path}
    through_catalog = {path for _href, path, parent in prior if parent != collection_path}
    seen = through_catalog - direct
    duplicate: set[int] = set()
    for link, _href, target in iter_links(
        data, collection_path.parent, ("item",), within=root, published_base=published_base(root)
    ):
        if target in seen:
            duplicate.add(id(link))
        seen.add(target)
    if duplicate:
        data["links"] = [link for link in data["links"] if id(link) not in duplicate]


def _save_collection_with_links(
    collection: pystac.Collection,
    collection_dir: Path,
    catalog_root: Path,
    collection_id: str,
    finish: Callable[[dict[str, Any]], None] | None = None,
    *,
    readme_link: bool = True,
    state: RunState | None = None,
) -> None:
    """Write ``collection.json`` once, with its links and conformance links."""
    collection_json_path = collection_dir / "collection.json"
    if collection._stac_io is None and (io := current_extraction_io()) is not None:
        collection._stac_io = io
    _deduplicate_collection_item_links(collection)
    collection.set_self_href(str(collection_json_path))
    collection.normalize_hrefs(
        href_root(collection_dir), strategy=AsIsLayoutStrategy(), skip_unresolved=True
    )
    from portolan_core.run_state import RunState

    stac_io = _HoldCollectionIO(collection_json_path, state or RunState.open(catalog_root))
    collection.save(catalog_type=pystac.CatalogType.SELF_CONTAINED, stac_io=stac_io)
    data = stac_io.held
    if data is None:
        raise RuntimeError(f"PySTAC did not save {collection_json_path}")

    _set_collection_links(data, catalog_root, collection_dir)
    _deduplicate_owned_links(data, collection_json_path, catalog_root)
    if finish is not None:
        finish(data)
    _declare_conformance_links(data, collection_dir, readme_link=readme_link)
    validate_extraction_stac_destination(collection_json_path)
    write_json_atomic(collection_json_path, data)

    _fix_item_links(collection_json_path, catalog_root, collection_dir)
    _update_catalog_links(catalog_root, collection_id)

    from portolan_core.agents_md import ensure_agents_md

    ensure_agents_md(collection_json_path, catalog_root=catalog_root, state=state)


# Roles of collection-level assets that describe the collection itself, not data.
_NON_MEMBER_ROLES = frozenset({"collection-mirror", "stac-items", "source"})


def _item_member(item: pystac.Item) -> CollectionMember:
    """The bbox, times, and properties of one item."""
    props = item.properties
    provisional = (
        props.get("start_datetime") == PROVISIONAL_START_DATETIME
        and props.get("end_datetime") == PROVISIONAL_END_DATETIME
    )
    start = end = item.datetime
    if start is None and not provisional:
        start = item.common_metadata.start_datetime
        end = item.common_metadata.end_datetime
    return CollectionMember(
        bbox=list(item.bbox) if item.bbox is not None else None,
        start=start,
        end=end,
        properties=props,
        asset_properties=[
            {
                name: asset.extra_fields[name]
                for name in ("proj:code", "raster:spatial_resolution")
                if name in asset.extra_fields
            }
            for asset in item.assets.values()
        ],
        extensions=tuple(
            dict.fromkeys(
                [
                    *item.stac_extensions,
                    *build_stac_extensions(
                        dict.fromkeys(
                            [
                                *props,
                                *item.extra_fields,
                                *(
                                    key
                                    for asset in item.assets.values()
                                    for key in asset.extra_fields
                                ),
                            ]
                        )
                    ),
                ]
            )
        ),
    )


def _asset_member_path(
    collection_dir: Path, asset: pystac.Asset, catalog_root: Path
) -> Path | None:
    """The local file a collection-level data asset names, or None."""
    roles = set(asset.roles or [])
    if "data" not in roles or roles & _NON_MEMBER_ROLES:
        return None
    href = asset.href
    path = (
        contained_path(catalog_root, Path(href))
        if Path(href).is_absolute()
        else contained_asset_path(catalog_root, collection_dir, href)
    )
    return path if path is not None and (not is_glob_href(href) or path.is_file()) else None


#: Where the west part of a crossing extent starts, and where its east part ends.
_ANTIMERIDIAN = [-180, 180]


def _is_unread(path: Path, state: RunState | None) -> bool:
    """Whether a file without a readable box states a place that its reader cannot tell."""
    if not path.exists():
        return states_a_place(path)
    if path.suffix.lower() in RASTER_SUFFIXES:
        return raster_header(path, state) is None
    if path.suffix.lower() == ".parquet":
        return _parquet_metadata(path, state) is None
    return states_a_place(path)


def _stored_bbox(collection: pystac.Collection) -> list[float]:
    """The box of the stored extent. West is above east when the extent crosses the antimeridian."""
    envelope, *parts = [to_2d_bbox(box) for box in collection.extent.spatial.bboxes]
    match sorted(parts):
        case [west, east] if west[2] < east[0] and [west[0], east[2]] == _ANTIMERIDIAN:
            return [east[0], envelope[1], west[2], envelope[3]]
    return envelope


def _read_wgs84_bbox(
    path: Path, catalog_root: Path | None, state: RunState | None = None
) -> list[float] | None:
    """The WGS84 footprint of a data file, measured the way ``add`` measures it."""
    from portolan_cli.plugins.formats import handler_for
    from portolan_cli.preparation import wgs84_bbox

    def _load(file_path: Path) -> list[float] | None:
        handler = handler_for(file_path, catalog_root, state=state)
        if handler is None:
            return None
        metadata = handler.read_metadata(file_path)
        if not getattr(metadata, "bbox", None):
            return None
        return wgs84_bbox(metadata, file_path)  # type: ignore[arg-type]

    try:
        return state.memo("wgs84_bbox", path, _load) if state is not None else _load(path)
    except Exception:  # an unreadable file contributes no footprint
        logger.debug("Cannot read the footprint of %s", path, exc_info=True)
        return None


def _linked_items(collection: pystac.Collection, catalog_root: Path) -> list[pystac.Item]:
    """The collection's local members, including items newly prepared in memory."""
    members: dict[Path, pystac.Item] = {}
    href = collection.get_self_href()
    if href is not None:
        for _href, path in owned_item_hrefs(Path(href), within=catalog_root, strict=True):
            item = ItemFile.read_stac(path)
            if item is None:
                raise ValueError(f"Cannot read STAC Item {path}")
            try:
                members[path] = pystac.Item.from_dict(item.item, href=str(path))
            except (*_UNREADABLE, ValueError, OSError) as exc:
                raise ValueError(f"Cannot read STAC Item {path}: {exc}") from exc
    for link in collection.get_item_links():
        if isinstance(link.target, pystac.Item):
            item_href = link.target.get_self_href()
            target_path = LocalStacIO().local_path(item_href) if item_href is not None else None
            local = local_item_path(catalog_root, target_path) if target_path is not None else None
            if local is not None:
                members[local] = link.target
    return list(members.values())


def collection_members(
    collection: pystac.Collection,
    collection_dir: Path,
    *,
    catalog_root: Path | None = None,
    known_bboxes: dict[str, list[float]] | None = None,
    state: RunState | None = None,
    items: Iterable[pystac.Item] | None = None,
) -> list[CollectionMember]:
    """Every item and collection-level data asset of a collection, from disk."""
    known = known_bboxes or {}
    members = [
        _item_member(item)
        for item in (
            _linked_items(collection, catalog_root or collection_dir.parent)
            if items is None
            else items
        )
    ]
    unread = False
    for asset in collection.assets.values():
        path = _asset_member_path(collection_dir, asset, catalog_root or collection_dir)
        if path is None:
            continue
        bbox = known.get(str(path.resolve()))
        if bbox is None:
            bbox = _read_wgs84_bbox(path, catalog_root, state)
        unread = unread or (bbox is None and _is_unread(path, state))
        members.append(CollectionMember(bbox=bbox))
    if unread and collection.extent.spatial.bboxes:
        # The stored extent covers the members that this machine cannot read.
        logger.warning("%s keeps its extent, because some files are not here", collection_dir)
        members.append(CollectionMember(bbox=_stored_bbox(collection)))
    return members


def derive_and_apply_fields(
    collection: pystac.Collection,
    collection_dir: Path,
    *,
    catalog_root: Path | None = None,
    known_bboxes: dict[str, list[float]] | None = None,
    state: RunState | None = None,
) -> None:
    """Replace the derived fields of an in-memory collection from its members."""
    try:
        items = _linked_items(collection, catalog_root or collection_dir.parent)
    except (ValueError, OSError, InvalidStacObjectError) as exc:
        logger.warning("%s keeps its extent and summaries: %s", collection_dir, exc)
        return
    declare_file_extension(collection, items=items)
    members = collection_members(
        collection,
        collection_dir,
        catalog_root=catalog_root,
        known_bboxes=known_bboxes,
        state=state,
        items=items,
    )
    own = (
        state.metadata(collection_dir, inherit=False)
        if state is not None
        else load_own_metadata(collection_dir)
    )
    apply_collection_fields(collection, derive_collection_fields(members, own))


#: What pystac raises for a document that is not a valid STAC object.
_UNREADABLE = (pystac.STACError, pystac.STACTypeError, KeyError, TypeError, AttributeError)


def refresh_collection_fields(
    catalog_root: Path, collection_dir: Path, *, state: RunState | None = None
) -> bool:
    """Derive the fields of a saved collection again, after its members changed."""
    path = collection_dir / "collection.json"
    if contained_path(catalog_root, path) is None or not path.is_file():
        return False
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        collection = _load_collection(path)
    except (*_UNREADABLE, ValueError, OSError, InvalidStacObjectError):
        # Not a collection pystac can read: nothing to derive, and check
        # reports the file itself.
        logger.warning("Cannot read %s; its extent is not derived", path)
        return False
    items = _linked_items(collection, catalog_root)
    members = collection_members(
        collection, collection_dir, catalog_root=catalog_root, state=state, items=items
    )
    own = (
        state.metadata(collection_dir, inherit=False)
        if state is not None
        else load_own_metadata(collection_dir)
    )
    fields = derive_collection_fields(members, own)
    before = json.dumps(data, sort_keys=True)
    apply_collection_fields_to_dict(data, fields)
    if json.dumps(data, sort_keys=True) == before:
        return False
    validate_extraction_stac_destination(path)
    write_json_atomic(path, data)
    return True


def _batch_bboxes(items: list[PreparedItem]) -> dict[str, list[float]]:
    """The bbox ``add`` measured for each collection-level data file of the batch."""
    known: dict[str, list[float]] = {}
    for p in items:
        if not p.is_collection_level_asset:
            continue
        for file_path, _checksum, _size in p.asset_files.values():
            if file_path.stem == p.item_id:
                known[str(file_path.resolve())] = list(p.bbox)
    return known


def _get_or_create_collection(
    catalog_root: Path,
    collection_id: str,
    initial_bbox: list[float],
) -> pystac.Collection:
    """Load existing collection or create new one."""
    # STAC at root level, handle nested paths
    collection_path = catalog_root / Path(*collection_id.split("/")) / "collection.json"

    if collection_path.exists():
        return _load_collection(collection_path)

    # New collection: derive a human-readable title from the id.
    title = humanize_slug(collection_id)
    collection = create_collection(
        collection_id=collection_id,
        description=title,
        title=title,
        bbox=initial_bbox,
    )
    collection._stac_io = current_extraction_io()
    return collection


def apply_human_metadata(
    collection: pystac.Collection,
    collection_dir: Path,
    catalog_root: Path,
    state: RunState | None = None,
) -> None:
    """Write human-authored metadata onto a collection, own value over inherited."""
    if state is not None:
        own = state.metadata(collection_dir, inherit=False)
        merged = state.metadata(collection_dir)
    else:
        own = load_own_metadata(collection_dir)
        merged = load_merged_metadata(collection_dir, catalog_root)

    # Title and description: only the collection's own declaration applies. An
    # ancestor title names the catalog, not this collection, so it never inherits.
    apply_human_titles(collection, own)

    # License: the own declaration wins. An inherited license fills only a
    # collection that still carries the placeholder default license.
    if "license" in own or collection.license == DEFAULT_LICENSE:
        apply_human_license(collection, merged)
    else:
        # Preserve the existing license, but let the collection's own license_url
        # still resolve its link.
        apply_human_license(collection, own)

    if "providers" in merged or "contact" in own or not collection.providers:
        apply_human_providers(collection, merged)

    # Provenance derives from the providers now on the collection and the source
    # link the merged metadata declares.
    apply_provenance(collection, merged)


# The collection.json keys apply_human_metadata writes.
_HUMAN_METADATA_KEYS = ("title", "description", "license", "providers", "links", "updated")


def apply_human_metadata_to_dict(
    data: dict[str, Any],
    collection_dir: Path,
    catalog_root: Path,
    state: RunState | None = None,
) -> None:
    """Apply :func:`apply_human_metadata` to a parsed ``collection.json`` in place."""
    collection = pystac.Collection.from_dict(data, migrate=False)
    apply_human_metadata(collection, collection_dir, catalog_root, state)
    applied = collection.to_dict(include_self_link=False, transform_hrefs=False)
    for key in _HUMAN_METADATA_KEYS:
        if key in applied:
            data[key] = applied[key]
        else:
            data.pop(key, None)


def _preflight_asset_keys(
    catalog_root: Path,
    by_collection: dict[str, list[PreparedItem]],
    merge_strategy: MergeStrategy,
) -> None:
    """Refuse the batch before any write when an asset key collides."""
    for collection_id, items in by_collection.items():
        level_items = [p for p in items if p.is_collection_level_asset and p.stac_assets]
        if not level_items:
            continue
        collection = _get_or_create_collection(catalog_root, collection_id, level_items[0].bbox)
        for p in level_items:
            for asset_key, asset in (p.stac_assets or {}).items():
                add_asset_to_collection(
                    collection, asset_key, asset.clone(), merge_strategy=merge_strategy
                )


def _add_prepared_items_to_collection(
    collection: pystac.Collection,
    items: list[PreparedItem],
    merge_strategy: MergeStrategy = MergeStrategy.SMART,
) -> None:
    """Add prepared items or collection-level assets to a collection."""
    for p in items:
        if p.is_collection_level_asset and p.stac_assets is not None:
            # Collection-level asset: add directly to collection.assets
            for asset_key, asset in p.stac_assets.items():
                add_asset_to_collection(collection, asset_key, asset, merge_strategy=merge_strategy)
            # Add format-specific properties (proj:code, pmtiles:*, flatgeobuf:*)
            if p.metadata is not None:
                # prepare_item already gave each asset the CRS of its own file.
                add_collection_properties_from_metadata(collection, p.metadata, asset_keys=())
        elif p.stac_item is not None:
            # Item-level: add item link to collection
            add_item_to_collection(collection, p.stac_item)


def _drop_item_documents(
    collection: pystac.Collection, collection_dir: Path, collection_id: str, state: RunState
) -> None:
    """Drop the assets that an older release made from the item of another collection."""
    by_href: dict[str, set[str]] = {}
    for name, record in state.tracked_assets(collection_dir).items():
        by_href.setdefault(record.href, set()).add(name)
    for key, asset in list(collection.assets.items()):
        if "://" in asset.href:
            continue
        path = local_file(collection_dir, asset.href)
        if state.owns_item(path):
            del collection.assets[key]
            href = path.resolve().relative_to(state.catalog_root.resolve()).as_posix()
            removed = by_href.get(href)
            if removed:
                state.stage(collection_id, removed=removed)


def _collect_parquet_metadata_from_disk(
    collection_dir: Path,
    collection: pystac.Collection,
    state: RunState | None = None,
) -> list[GeoParquetMetadata]:
    """Scan collection directory and extract metadata from tracked parquet assets."""
    # Build set of tracked asset hrefs (normalized without ./ prefix)
    tracked_hrefs: set[str] = set()
    for asset in collection.assets.values():
        roles = asset.roles or []
        if "collection-mirror" in roles or "stac-items" in roles:
            continue
        if asset.href:
            tracked_hrefs.add(asset.href.removeprefix("./"))

    metadata_list: list[GeoParquetMetadata] = []

    root = collection_dir.resolve()
    for href in sorted(tracked_hrefs):
        parquet_file = resolve_href(collection_dir, href)
        if "*" in href or parquet_file.suffix.lower() != ".parquet":
            continue
        try:
            inside = parquet_file.resolve().relative_to(root)
        except ValueError:
            continue
        if ".portolan" in inside.parts or not parquet_file.is_file():
            continue

        meta = _parquet_metadata(parquet_file, state)
        if meta is not None:
            metadata_list.append(meta)

    return metadata_list


def _parquet_metadata(path: Path, state: RunState | None) -> GeoParquetMetadata | None:
    """The metadata of a Parquet file, or None when it is absent or does not read."""
    if not path.is_file():
        return None
    try:
        return extract_geoparquet_metadata(path, state=state)
    except Exception as e:
        # Log but don't fail - file might be corrupted or not a valid parquet
        logger.warning("Could not read metadata from %s: %s", path, e)
        return None


def _warn_about_stale_assets(
    collection: pystac.Collection,
    collection_dir: Path,
) -> list[str]:
    """Check for assets that reference missing files and return warnings."""
    warnings: list[str] = []

    for key, asset in collection.assets.items():
        # A file pattern names no single file.
        if not asset.href or is_glob_href(asset.href):
            continue

        if not resolve_href(collection_dir, asset.href).exists():
            warnings.append(f"Asset '{key}' references missing file: {asset.href}")

    return warnings


def _ensure_partition_metadata(
    collection: pystac.Collection,
    collection_dir: Path,
    items: list[PreparedItem],
) -> list[str]:
    """Add partition metadata to collection from items or auto-detection."""
    from portolan_cli.partitioning import (
        count_partitions,
        detect_partitioning,
        validate_partition_schemas,
    )

    warnings: list[str] = []

    # First, check if any items have explicit partition metadata
    for p in items:
        if p.partition_metadata is not None:
            fields = count_partitions(p.partition_metadata, collection_dir)
            add_partition_metadata_to_collection(collection, fields)
            # Validate schema consistency for partitioned data
            validation = validate_partition_schemas(collection_dir)
            if not validation.is_consistent and validation.partition_count > 0:
                warnings.append(
                    f"Schema inconsistency in partitioned data: {validation.error_message}"
                )
            return warnings  # Only one partition metadata per collection

    # No explicit metadata - try auto-detection for pre-existing Hive partitions
    detected = detect_partitioning(collection_dir)
    if detected:
        detected = count_partitions(detected, collection_dir)
        add_partition_metadata_to_collection(collection, detected)
        logger.debug("Auto-detected Hive partitions in %s: %s", collection_dir, detected)

        # Validate schema consistency for auto-detected partitions
        validation = validate_partition_schemas(collection_dir)
        if not validation.is_consistent and validation.partition_count > 0:
            warnings.append(f"Schema inconsistency in partitioned data: {validation.error_message}")

    return warnings


_FRESHNESS_CHECKABLE_SUFFIXES = frozenset({".parquet", ".tif", ".tiff"})


def _asset_freshness_fields(
    file_path: Path,
    *,
    is_collection_level: bool,
    state: RunState | None = None,
) -> tuple[float | None, int | None, str | None]:
    """Compute (source_mtime, feature_count, schema_fingerprint) for tracking."""
    if not is_collection_level:
        return (None, None, None)
    if file_path.suffix.lower() not in _FRESHNESS_CHECKABLE_SUFFIXES:
        return (None, None, None)

    from portolan_cli.metadata.detection import get_current_metadata

    try:
        current = get_current_metadata(file_path, state=state)
        return (
            file_path.stat().st_mtime,
            current.current_feature_count,
            current.current_schema_fingerprint,
        )
    except (ValueError, OSError):
        logger.debug("Could not extract freshness heuristics for %s", file_path, exc_info=True)
        return (None, None, None)


def _stage_items(
    state: RunState,
    collection_id: str,
    collection_dir: Path,
    items: list[PreparedItem],
) -> None:
    """Stage the assets of prepared items at their respective versions owners."""
    by_owner: dict[str, dict[str, Asset]] = {}
    for p in items:
        owner_id = p.version_owner_id or collection_id
        version_dir = state.collection_dir(owner_id) if p.version_owner_id else collection_dir
        assets = by_owner.setdefault(owner_id, {})
        for file_path, file_checksum, file_size in p.asset_files.values():
            asset_key = versions_asset_key(file_path, version_dir)
            source_mtime, feature_count, schema_fingerprint = _asset_freshness_fields(
                file_path, is_collection_level=p.is_collection_level_asset, state=state
            )
            # Use pre-computed file_size (handles directories like FileGDB correctly)
            assets[asset_key] = Asset(
                sha256=file_checksum,
                size_bytes=file_size,
                href=f"{owner_id}/{asset_key}",
                mtime=file_path.stat().st_mtime,
                source_mtime=source_mtime,
                source_path=p.source_paths.get(file_path),
                feature_count=feature_count,
                schema_fingerprint=schema_fingerprint,
            )
    for owner_id, assets in by_owner.items():
        state.stage(owner_id, assets=assets)


def _finalize_with_backend(
    catalog_root: Path,
    collection_id: str,
    collection_dir: Path,
    collection: object,
    items: list[PreparedItem],
    active_backend: str,
    state: RunState,
    companions: tuple[Path, ...] = (),
) -> None:
    """Run backend versioning and post-add hooks for a non-file backend."""
    from portolan_cli.backends.protocol import PostAddItemContext

    _stage_items(state, collection_id, collection_dir, items)
    if companions:
        stage_companions(state, collection_id, list(companions))

    by_owner: dict[str, list[PostAddItemContext]] = {}
    for p in items:
        owner_id = p.version_owner_id or collection_id
        by_owner.setdefault(owner_id, []).append(
            PostAddItemContext(
                item_id=p.item_id,
                item_dir=p.item_json_path.parent if p.item_json_path else collection_dir,
                asset_files=p.asset_files,
            )
        )
    for owner_id, contexts in by_owner.items():
        backend = (
            active_backend
            if owner_id == collection_id
            else state.backend(state.collection_dir(owner_id))
        )
        if backend != "file":
            _stage_backend_hook(
                catalog_root,
                state,
                collection_id,
                collection,
                contexts,
                backend,
                version_owner_id=owner_id,
            )


def _stage_backend_hook(
    catalog_root: Path,
    state: RunState,
    collection_id: str,
    collection: object,
    items: list[PostAddItemContext],
    active_backend: str,
    *,
    version_owner_id: str | None = None,
) -> None:
    """Attach the Collection's post-add context to its versions owner's pending publish."""
    from portolan_cli.backends import get_backend
    from portolan_cli.backends.protocol import PostAddContext

    collection_dir = state.collection_dir(collection_id)
    backend = get_backend(active_backend, catalog_root=catalog_root)
    first = items[0]
    context = PostAddContext(
        catalog_root=catalog_root,
        collection_id=collection_id,
        collection_dir=collection_dir,
        collection=collection,
        item_id=first["item_id"],
        item_dir=first["item_dir"],
        asset_files=first["asset_files"],
        items=items,
        remote=state.setting("remote", collection_dir=collection_dir),
    )

    def post_add() -> None:
        try:
            backend.on_post_add(context)
        except Exception:
            # The version is already published. Optional backend enrichment
            # must not turn a successful publish into retryable staged work.
            logger.warning(
                "Backend on_post_add hook failed for collection '%s'. "
                "Version was published but post-add actions may be incomplete.",
                collection_id,
                exc_info=True,
            )

    state.stage(version_owner_id or collection_id, on_publish=post_add)


def stage_deferred_post_add(
    state: RunState,
    collection_id: str,
    assets: Mapping[str, Asset],
    item_ids: Mapping[Path, str],
) -> None:
    """Register the plugin hook when an add changed only deferred assets."""
    from portolan_cli.backends.protocol import PostAddItemContext

    directory = state.collection_dir(collection_id)
    backend = state.backend(directory)
    if backend == "file":
        return
    groups: dict[Path, dict[str, tuple[Path, str, int]]] = {}
    for asset in assets.values():
        path = state.catalog_root / asset.href
        groups.setdefault(path.parent, {})[path.name] = (path, asset.sha256, asset.size_bytes)
    _stage_backend_hook(
        state.catalog_root,
        state,
        collection_id,
        _load_collection(directory / "collection.json"),
        [
            PostAddItemContext(
                item_id=item_ids.get(parent, next(iter(files.values()))[0].stem),
                item_dir=parent,
                asset_files=files,
            )
            for parent, files in sorted(groups.items())
        ],
        backend,
    )


def _publish_collection_version(
    catalog_root: Path,
    collection_id: str,
    collection_dir: Path,
    collection: pystac.Collection,
    items: list[PreparedItem],
    state: RunState,
    companions: tuple[Path, ...] = (),
) -> None:
    """Route the collection's version snapshot to the active backend."""
    active_backend = state.backend(collection_dir)
    if active_backend != "file" or any(p.version_owner_id for p in items):
        _finalize_with_backend(
            catalog_root=catalog_root,
            collection_id=collection_id,
            collection_dir=collection_dir,
            collection=collection,
            items=items,
            active_backend=active_backend,
            state=state,
            companions=companions,
        )
    else:
        _stage_items(state, collection_id, collection_dir, items)
        if companions:
            stage_companions(state, collection_id, list(companions))


@dataclass(frozen=True)
class CompanionAsset:
    """A collection-level file without geometry that ``add`` tracks as an asset."""

    path: Path
    role: str | None = None


def _companion_key(assets: dict[str, Any], path: Path) -> str:
    """The asset key of a companion: its stem, or its name when another file has the stem."""
    key = path.stem
    if key in assets and assets[key].get("href", "") != f"./{file_href(path.name)}":
        return path.name
    return key


def add_companion_assets(
    collection_data: dict[str, Any],
    collection_dir: Path,
    companions: list[CompanionAsset],
    merge_strategy: MergeStrategy,
    state: RunState,
) -> None:
    """Put each companion in the collection dict, with its table fields."""
    from portolan_cli.metadata.tabular import extract_tabular_metadata
    from portolan_cli.preparation import _get_asset_role, _get_media_type
    from portolan_cli.stac import document_tabular_table, set_temporal_extent
    from portolan_cli.stac_parquet import sync_file_extension
    from portolan_core.checksums import file_fields_from

    assets = collection_data.setdefault("assets", {})
    encode_asset_hrefs(collection_data, collection_dir)
    for companion in companions:
        path = companion.path
        key = _companion_key(assets, path)
        assets[key] = {
            "href": f"./{file_href(path.name)}",
            "type": _get_media_type(path),
            "roles": [companion.role or _get_asset_role(path)],
            **file_fields_from(state.checksum(path), path.stat().st_size),
        }
        metadata = extract_tabular_metadata(path)
        if metadata is None:
            continue
        document_tabular_table(
            collection_data,
            key,
            metadata,
            merge_strategy,
            first_parquet=not _holds_parquet(collection_dir),
        )
        if metadata.temporal_interval is not None:
            set_temporal_extent(collection_data, metadata.temporal_interval)
    sync_file_extension(collection_data, assets, collection_dir / "collection.json")


def stage_companions(state: RunState, collection_id: str, paths: list[Path]) -> None:
    """Stage the version records of companion files, with the checksums of the run."""
    from portolan_core.versions import generated_asset_record

    collection_dir = state.collection_dir(collection_id)
    records = dict(
        generated_asset_record(path, state.catalog_root, collection_dir, state.checksum(path))
        for path in paths
    )
    state.stage(collection_id, assets=records, minor=True)


def stage_rewritten(
    state: RunState, paths: Iterable[Path], *, collection_dir: Path | None = None
) -> list[Path]:
    """Stage rewritten tracked files in their recorded owners, and return the staged paths."""
    root = state.catalog_root.resolve()
    staged: list[Path] = []
    for path in paths:
        if collection_dir is None:
            owners = state.tracked_local_owners(path)
        else:
            tracked = state.tracked_local_asset(path, collection_dir)
            owners = [(collection_dir.resolve(), *tracked)] if tracked is not None else []
        if not owners:
            continue
        state.invalidate(path)
        stat = path.stat()
        checksum = state.checksum(path)
        for directory, key, previous in owners:
            _, feature_count, fingerprint = _asset_freshness_fields(
                path, is_collection_level=path.parent.resolve() == directory, state=state
            )
            record = replace(
                previous,
                sha256=checksum,
                size_bytes=stat.st_size,
                mtime=stat.st_mtime,
                source_mtime=None if previous.source_mtime is None else stat.st_mtime,
            )
            if fingerprint is not None:
                record = replace(
                    record, feature_count=feature_count, schema_fingerprint=fingerprint
                )
            state.stage(directory.relative_to(root).as_posix(), assets={key: record})
        staged.append(path)
    return staged


def _emit_stale_asset_warnings(
    collection: pystac.Collection,
    collection_dir: Path,
) -> None:
    """Warn about assets referencing missing files."""
    stale_warnings = _warn_about_stale_assets(collection, collection_dir)
    if not stale_warnings:
        return

    emit(
        "warn",
        f"{len(stale_warnings)} asset(s) reference missing files "
        "(run `portolan check --fix` to clean up)",
    )
    for warning_msg in stale_warnings:
        logger.debug(warning_msg)


def _describe_collection(
    collection: pystac.Collection,
    catalog_root: Path,
    collection_dir: Path,
    items: list[PreparedItem],
    merge_strategy: MergeStrategy,
    state: RunState | None = None,
) -> None:
    """Let each format handler in this batch add its collection fields."""
    from portolan_cli.plugins.formats import FormatContext, handler_named

    by_handler: dict[str, list[Any]] = {}
    for prepared in items:
        if prepared.format_name and prepared.metadata is not None:
            by_handler.setdefault(prepared.format_name, []).append(prepared.metadata)
    context = FormatContext(
        catalog_root=catalog_root,
        collection_dir=collection_dir,
        merge_strategy=merge_strategy,
        state=state,
    )
    for name, metadata in by_handler.items():
        handler = handler_named(name)
        if handler is not None:
            handler.describe_collection(collection, metadata, context)


#: The facts with one value. ``table:columns`` has an entry per column.
_PARQUET_FACTS = (
    "table:row_count",
    "table:primary_geometry",
    "geoparquet:feature_count",
    "geoparquet:geometry_type",
    "geoparquet:geometry_types",
)


#: The roles of ``items.parquet``, which holds items and no data.
_MIRROR_ROLES = {"collection-mirror", "stac-items"}


def _holds_parquet(collection_dir: Path) -> bool:
    """Whether the saved collection has a Parquet asset, before this run changes it."""
    assets = (read_object(collection_dir / "collection.json") or {}).get("assets")
    return isinstance(assets, dict) and any(
        isinstance(asset, dict)
        and str(asset.get("href")).lower().endswith(".parquet")
        and not _MIRROR_ROLES & set(asset.get("roles") or [])
        for asset in assets.values()
    )


def _parquet_hrefs(collection: pystac.Collection) -> frozenset[str]:
    """The href of each Parquet data file of a collection."""
    return frozenset(
        asset.href.removeprefix("./")
        for asset in collection.assets.values()
        if asset.href.lower().endswith(".parquet")
        and not _MIRROR_ROLES & set(asset.roles or [])
        and ("://" not in asset.href or "data" in (asset.roles or []))
    )


def _recorded_counts(
    paths: dict[str, Path], collection_dir: Path, state: RunState | None
) -> dict[str, int]:
    """The feature count that versions.json records for each file, by the href of the file."""
    tracked = state.tracked_assets(collection_dir) if state is not None else {}
    records = {h: tracked.get(versions_asset_key(p, collection_dir)) for h, p in paths.items()}
    return {h: r.feature_count for h, r in records.items() if r and r.feature_count is not None}


def _absent_parquet_metadata(
    collection_dir: Path,
    collection: pystac.Collection,
    state: RunState | None,
) -> list[GeoParquetMetadata]:
    """The recorded facts of the files that are absent or do not open, so the totals cover them."""
    paths = {
        href: resolve_href(collection_dir, href)
        for href in sorted(_parquet_hrefs(collection))
        if not is_glob_href(href) and "://" not in href
    }
    found = {href: _parquet_metadata(path, state) for href, path in paths.items()}
    if None in found.values():
        # A file outside the collection has no part in its totals.
        found = {h: meta for h, meta in found.items() if contained_path(collection_dir, paths[h])}
    absent = {href for href, meta in found.items() if meta is None}
    if not absent:
        return []
    # The collection in memory already states the facts of the last file only.
    stored = read_object(collection_dir / "collection.json") or {}
    earlier = {str(a.get("href")).removeprefix("./") for a in stored.get("assets", {}).values()}
    present = {href: meta for href, meta in found.items() if meta is not None and href in earlier}
    recorded = _recorded_counts(
        {h: paths[h] for h in absent | present.keys()}, collection_dir, state
    )
    counts = {href: meta.feature_count for href, meta in present.items()} | recorded
    rows, total = sum(counts.get(href, 0) for href in absent), stored.get("table:row_count") or 0
    needed = set(absent)
    if not absent <= counts.keys():
        rows = max(total - sum(counts[href] for href in present), rows)
    features, total_features = rows, stored.get("geoparquet:feature_count")
    if total_features is None:
        total_features = total if "table:primary_geometry" in stored else 0
    if total_features != total:
        # Unequal totals show a plain table, and no record tells the kind of an absent file.
        places = {href for href, meta in present.items() if meta.has_geo}
        needed |= places
        spatial = sum(counts[href] for href in places)
        features = min(max(total_features - spatial, 0), rows)
    if not needed <= recorded.keys():
        logger.warning(
            "The counts of %s are an estimate. A file is not here, and versions.json has no count.",
            collection_dir,
        )
    columns = stored.get("table:columns") or []
    absent_facts = GeoParquetMetadata(
        bbox=None,
        crs=None,
        geometry_type=stored.get("geoparquet:geometry_types")
        or geometry_type_list(stored.get("geoparquet:geometry_type"))
        or None,
        geometry_column=stored.get("table:primary_geometry"),
        feature_count=features,
        schema={c["name"]: c["type"] for c in columns if {"name", "type"} <= c.keys()},
    )
    return [absent_facts, replace(absent_facts, feature_count=rows - features, has_geo=False)]


def aggregate_table_extension(
    collection: pystac.Collection, metadata: list[Any], context: FormatContext
) -> None:
    """Aggregate table:* metadata from tracked parquet on disk.

    Args:
        collection: The collection in memory.
        metadata: What the handler read from each new file.
        context: Where the collection sits, and the merge strategy.
    """
    if not any(isinstance(m, GeoParquetMetadata) for m in metadata):
        return
    from portolan_core.run_state import RunState

    # FormatContext types its state as a config source for plugins. The run
    # passes a RunState, whose memo holds the footers.
    state = context.state if isinstance(context.state, RunState) else None
    all_parquet_metadata = _collect_parquet_metadata_from_disk(
        context.collection_dir, collection, state
    )
    if all_parquet_metadata:
        all_parquet_metadata += _absent_parquet_metadata(context.collection_dir, collection, state)
        aggregated = aggregate_table_metadata(all_parquet_metadata)
        add_table_extension(
            collection,
            aggregated,
            merge_strategy=context.merge_strategy,
            first_parquet=not _holds_parquet(context.collection_dir),
        )
        add_geoparquet_facts(collection, all_parquet_metadata)


@dataclass(frozen=True)
class ParquetFacts:
    """The collection fields that Portolan writes for the Parquet files of a collection."""

    files: frozenset[str]
    fields: dict[str, Any]
    #: False when a file is absent or unreadable, so ``fields`` does not cover it.
    complete: bool


def read_parquet_facts(collection_dir: Path) -> ParquetFacts | None:
    """Derive the facts from the files, or None when Portolan does not derive them here."""
    path = collection_dir / "collection.json"
    if not path.is_file():
        return None
    try:
        collection = pystac.Collection.from_file(str(path))
    except _UNREADABLE as exc:
        raise ValueError(f"{path} is not a STAC collection: {exc}") from exc
    # A partition field or pattern stands for files that this function does not read.
    if any(key.startswith("partition:") for key in collection.extra_fields) or any(
        "*" in asset.href for asset in collection.assets.values()
    ):
        return None
    files = _parquet_hrefs(collection)
    metadata = _collect_parquet_metadata_from_disk(collection_dir, collection)
    complete = len(metadata) >= len(files)
    if not any(m.has_geo for m in metadata):
        # Beside spatial files, a plain table holds its columns on its own asset.
        for key in [k for k, a in collection.assets.items() if "table:columns" in a.extra_fields]:
            del collection.assets[key]
        metadata = _collect_parquet_metadata_from_disk(collection_dir, collection)
    fresh = pystac.Collection("fresh", "", collection.extent)
    if metadata:
        add_table_extension(fresh, summarize_tables(metadata))
        add_geoparquet_facts(fresh, metadata)
    return ParquetFacts(files, fresh.extra_fields, complete)


def refresh_table_facts(collection_dir: Path, before: ParquetFacts) -> bool:
    """Update the facts of a collection that lost a Parquet file. Other fields stay."""
    after = read_parquet_facts(collection_dir)
    if after is None or after.files == before.files:
        return False
    path = collection_dir / "collection.json"
    if not after.complete:
        logger.warning("%s keeps its counts, because some files are not here", path)
        return False
    data = json.loads(path.read_text(encoding="utf-8"))
    updated = dict(data)
    for key in _PARQUET_FACTS:
        # Each add of a Parquet file writes the row count. Only a spatial file writes the others.
        if key == "table:row_count" or key in before.fields or not before.complete:
            updated.pop(key, None)
        if key in after.fields:
            updated[key] = after.fields[key]
    columns = _remaining_columns(data, before, after)
    if columns:
        updated["table:columns"] = columns
    elif columns is not None:
        updated.pop("table:columns", None)
    if updated == data:
        return False
    validate_extraction_stac_destination(path)
    write_json_atomic(path, updated)
    return True


def _remaining_columns(
    data: dict[str, Any], before: ParquetFacts, after: ParquetFacts
) -> list[Any] | None:
    """The columns of the remaining files, then those that no removed file explains."""
    existing = data.get("table:columns", [])
    if not isinstance(existing, list):
        return None
    removed = {column["name"] for column in before.fields.get("table:columns", [])}
    schema = {column["name"]: column["type"] for column in after.fields.get("table:columns", [])}
    mixed = holds_other_vectors(data.get("assets"))

    def stays(column: Any) -> bool:
        if not isinstance(column, dict) or "name" not in column:
            return True
        if column["name"] in schema or (before.complete and column["name"] not in removed):
            return column["name"] not in schema
        return is_hand_written_column(column) and (mixed or not before.complete)

    return [
        *merge_table_columns(existing, schema, MergeStrategy.SMART),
        *(column for column in existing if stays(column)),
    ]


def _emit_partition_warnings(
    collection: pystac.Collection,
    collection_dir: Path,
    items: list[PreparedItem],
) -> None:
    """Add partition metadata and surface any schema warnings."""
    partition_warnings = _ensure_partition_metadata(collection, collection_dir, items)
    if not partition_warnings:
        return

    for warning_msg in partition_warnings:
        emit("warn", warning_msg)


def _enrich_saved_documents(
    catalog_root: Path,
    collection_id: str,
    collection_dir: Path,
    items: list[PreparedItem],
) -> None:
    """Run the item hook on each prepared item file, then the collection hook."""
    for prepared in items:
        item_path = prepared.item_json_path
        if item_path is not None and item_path.exists():
            enrich_item_file(
                item_path,
                EnrichContext(
                    catalog_root=catalog_root,
                    collection_id=collection_id,
                    document_path=item_path,
                    item_id=prepared.item_id,
                ),
            )
    collection_path = collection_dir / "collection.json"
    enrich_collection_file(
        collection_path,
        EnrichContext(
            catalog_root=catalog_root,
            collection_id=collection_id,
            document_path=collection_path,
        ),
    )


def _finalize_collection(
    catalog_root: Path,
    collection_id: str,
    items: list[PreparedItem],
    merge_strategy: MergeStrategy,
    state: RunState,
    companions: list[CompanionAsset] | None = None,
) -> list[ItemInfo]:
    """Assemble and persist a single collection from its prepared items."""
    from portolan_cli.partitioning import configured_remote, reference_partitions

    collection_dir = catalog_root / Path(*collection_id.split("/"))

    # Get or create collection, then add all items at once
    first_item = items[0]
    collection = _get_or_create_collection(
        catalog_root=catalog_root,
        collection_id=collection_id,
        initial_bbox=first_item.bbox,
    )

    apply_human_metadata(collection, collection_dir, catalog_root, state)

    from portolan_cli.preparation import describe_item_rasters

    describe_item_rasters(items, state, catalog_root)
    _drop_item_documents(collection, collection_dir, collection_id, state)
    # Add items or collection-level assets to collection (in memory)
    _add_prepared_items_to_collection(collection, items, merge_strategy)

    # Check for stale assets (reference missing files)
    _emit_stale_asset_warnings(collection, collection_dir)

    # Add table extension if any items are GeoParquet format
    _describe_collection(collection, catalog_root, collection_dir, items, merge_strategy, state)

    # Add partition extension if any items have partition metadata
    _emit_partition_warnings(collection, collection_dir, items)

    # Extent, summaries, and the extensions the summaries use come from the
    # members, never from the stored values.
    derive_and_apply_fields(
        collection,
        collection_dir,
        catalog_root=catalog_root,
        known_bboxes=_batch_bboxes(items),
        state=state,
    )

    # Save collection.json ONCE for all items in this collection
    def finish(data: dict[str, Any]) -> None:
        remote = configured_remote(catalog_root, collection_dir, state=state)
        reference = reference_partitions(data, collection_dir, collection_id, remote)
        for line in reference.messages():
            emit("info", line)
        if companions:
            add_companion_assets(data, collection_dir, companions, merge_strategy, state)

    _save_collection_with_links(
        collection, collection_dir, catalog_root, collection_id, finish, state=state
    )

    # Run the enrichment hooks on the saved files. A backend may upload the
    # STAC JSON when it publishes, so the hooks run first.
    _enrich_saved_documents(catalog_root, collection_id, collection_dir, items)

    # Route version snapshot to the active backend (plugin or file)
    _publish_collection_version(
        catalog_root,
        collection_id,
        collection_dir,
        collection,
        items,
        state,
        tuple(c.path for c in companions or ()),
    )

    # Build results
    return [
        ItemInfo(
            item_id=p.item_id,
            collection_id=p.collection_id,
            format_type=p.format_type,
            bbox=p.bbox,
            asset_paths=[str(path) for (path, _checksum, _size) in p.asset_files.values()],
        )
        for p in items
    ]


def finalize_items(
    catalog_root: Path,
    prepared: list[PreparedItem],
    merge_strategy: MergeStrategy = MergeStrategy.SMART,
    *,
    state: RunState | None = None,
    companions: Mapping[str, list[CompanionAsset]] | None = None,
) -> list[ItemInfo]:
    """Finalize prepared items by writing versions.json and collection.json."""
    if not prepared:
        return []

    from portolan_cli.version_ops import owned_run

    with owned_run(catalog_root, state) as run:
        return _finalize_batch(catalog_root, prepared, merge_strategy, run, companions or {})


def _finalize_batch(
    catalog_root: Path,
    prepared: list[PreparedItem],
    merge_strategy: MergeStrategy,
    state: RunState,
    companions: Mapping[str, list[CompanionAsset]],
) -> list[ItemInfo]:
    """Write the collections of ``prepared`` and stage their versions."""
    # Group by collection for efficient batch writes
    from collections import defaultdict

    by_collection: dict[str, list[PreparedItem]] = defaultdict(list)
    for p in prepared:
        by_collection[p.collection_id].append(p)
        if p.item_json_path is not None:
            state.mark_item_written(p.item_json_path, state.collection_dir(p.collection_id))

    from portolan_cli.preparation import (
        complete_items,
        rank_collection_batch_assets,
        refresh_linked_items,
    )

    for items in by_collection.values():
        rank_collection_batch_assets(items)
    _preflight_asset_keys(catalog_root, by_collection, merge_strategy)

    for items in by_collection.values():
        complete_items(items, catalog_root, state)
    affected = refresh_linked_items(prepared, state)

    results: list[ItemInfo] = []
    for collection_id, items in by_collection.items():
        results.extend(
            _finalize_collection(
                catalog_root,
                collection_id,
                items,
                merge_strategy,
                state,
                companions.get(collection_id),
            )
        )

    from portolan_cli.preparation import warn_about_longitudes

    warn_about_longitudes(prepared, state)
    for directory in sorted(affected):
        try:
            refresh_collection_fields(catalog_root, directory, state=state)
        except (ValueError, OSError, InvalidStacObjectError) as exc:
            logger.warning("Cannot refresh collection fields of %s: %s", directory, exc)

    from portolan_cli.catalog import (
        apply_catalog_human_titles,
        ensure_link_titles,
        ensure_schema_uris,
    )

    apply_catalog_human_titles(catalog_root, state=state)

    ensure_link_titles(catalog_root)

    # Every catalog and collection declares the profile schema URI and links AGENTS.md and README.md.
    from portolan_cli.readme import ensure_readmes
    from portolan_core.agents_md import ensure_agents_md_tree

    ensure_schema_uris(catalog_root)
    ensure_agents_md_tree(catalog_root, state=state)
    ensure_readmes(catalog_root, state=state)

    # A catalog whose collections are all mirrors carries the sync time. It needs the whole tree.
    update_catalog_provenance(catalog_root)

    return results
