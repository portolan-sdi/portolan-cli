"""The fixers `portolan check --fix` dispatches on."""

from __future__ import annotations

import importlib
import json
import logging
import math
import os
import posixpath
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from functools import cached_property, partial
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

from rashid_core.api import (
    STRUCTURAL_RELS,
    CatalogGraph,
    Node,
    expected_links,
    has_cog,
    is_absolute_href,
    links_of,
    roles_of,
)

from portolan_cli.metadata.fix import FixAction, FixReport, FixResult, skipped_outside_paths
from portolan_cli.report import emit
from portolan_cli.validation.remediation import remediation_of
from portolan_core.errors import InvalidStacObjectError
from portolan_core.stac_links import (
    carry_link_fields,
    collection_ancestor,
    contained_asset_path,
    contained_path,
    file_href,
    in_link_order,
    is_organizing_catalog,
    is_stac_item,
    iter_links,
    iter_stac_objects,
)

if TYPE_CHECKING:
    from portolan_cli.metadata.cog import COGMetadata
    from portolan_cli.raster_assets import DataFiles
    from portolan_core.run_state import RunState


#: A fixer sweeps ``catalog_root``. ``dry_run`` means report but do not write.
#: The run state is the one of the command, or None outside ``check --fix``.
class Fixer(Protocol):
    """A fixer sweeps ``catalog_root``. A call without a state opens its own run."""

    def __call__(
        self, root: Path, dry_run: bool, state: RunState | None = None, /
    ) -> list[FixResult]:
        """Repair the catalog and report each change."""


@dataclass(frozen=True)
class FixerRun:
    """What one ``apply_fixers`` sweep asked for, what it achieved, and why not."""

    report: FixReport
    selected: list[str] = field(default_factory=list)
    applied: list[str] = field(default_factory=list)
    skip_reasons: dict[str, list[str]] = field(default_factory=dict)


logger = logging.getLogger(__name__)

_STYLE_MEDIA_TYPE = "application/vnd.mapbox.style+json"
_PARQUET_MEDIA_TYPE = "application/vnd.apache.parquet"
_MIRROR_ROLE = "collection-mirror"
_MIRROR_FILENAME = "items.parquet"
#: STAC also allows the nine numbers of a 3x3 matrix. The first six are the same.
_AFFINE_LEN = 6
_BBOX_LEN = 4
_CELL_SIZE = "raster:spatial_resolution"


# --- shared plumbing ---


_HELD: tuple[Literal["item"], Literal["collection"]] = ("item", "collection")


class _Graph(CatalogGraph):
    """A catalog tree where items belong to the collection of a directory that also has a catalog.

    rashid gives such items to the catalog, so their collection would lose the links.
    """

    public_url: str | None = None

    @cached_property
    def _native_nodes(self) -> dict[Path, Node]:
        """Index node paths using the filesystem's case comparison."""
        return {Path(path): node for path, node in self.nodes.items()}

    def resolve_structural_link(self, node: Node, href: str) -> tuple[bool, Node | None]:
        root = self.root
        native_href = Path(href.replace("\\", "/"))
        if native_href.is_absolute() and native_href.is_relative_to(self.root_path):
            relative = native_href.relative_to(self.root_path).as_posix()
            path = self.local_path(root, relative) if root else None
            return True, self._native_nodes.get(Path(path)) if path is not None else None
        local, target = super().resolve_structural_link(node, href)
        if target is not None or not is_absolute_href(href) or root is None:
            return local, target
        for base in (self.published_base(), self.public_url):
            if not base:
                continue
            prefix = base.removesuffix("/catalog.json").rstrip("/") + "/"
            if href.startswith(prefix):
                local = True
                target = self.resolve_link(root, href[len(prefix) :])
                if target is not None and self.language_root_of(target) is self.language_root_of(
                    node
                ):
                    return True, target
        return local, None

    def parent_of(self, node: Node) -> Node | None:
        parent = super().parent_of(node)
        if node.kind == "collection" or (node.kind == "catalog" and not self._organizes(node)):
            return parent
        above = parent
        while above is not None and above.kind == "catalog":
            beside = self.nodes.get(above.path.with_name("collection.json"))
            if beside is not None:
                return beside
            if self._organizes(above):
                return parent
            # This catalog also holds a collection, so no link of the collection above leads here.
            above = super().parent_of(above)
        return parent

    def _organizes(self, catalog: Node) -> bool:
        """Whether a catalog holds items and no collection, so that it is part of a collection."""
        above_items, above_collections = self._holders
        directory = catalog.path.parent
        return directory in above_items and directory not in above_collections

    @cached_property
    def _holders(self) -> tuple[set[PurePosixPath], set[PurePosixPath]]:
        """The directories that hold an item, and those that hold a collection, at any depth."""
        items, collections = (
            {directory for node in self.iter(kind) for directory in node.path.parents}
            for kind in _HELD
        )
        return items, collections


def _graph(root: Path, owned_items: frozenset[Path] | None = None) -> _Graph:
    """Load the catalog tree, restricting item repairs when requested."""
    if owned_items is None:
        graph = cast("_Graph", _Graph.load(root))
        graph.nodes = {
            path: node
            for path, node in graph.nodes.items()
            if contained_path(root, node.abs_path) is not None
        }
        return graph
    root = root.resolve()
    documents = {
        path.relative_to(root).as_posix(): data
        for path, data in iter_stac_objects(root)
        if not path.is_symlink()
    }
    for path in owned_items:
        if (
            path.is_file()
            and path.resolve() == path
            and path.is_relative_to(root)
            and (data := _reload(path)) is not None
            and is_stac_item(data)
        ):
            documents[path.relative_to(root).as_posix()] = data
    return cast("_Graph", _Graph.from_documents(root, documents))


def _write_node(node: Node, *, dry_run: bool) -> None:
    from portolan_core.json_io import write_json_atomic

    if dry_run:
        return
    write_json_atomic(node.abs_path, node.data)


def _reload(path: Path) -> dict[str, Any] | None:
    """Re-read a STAC object a repair rewrote behind the graph's back."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _updated(node: Node, message: str) -> FixResult:
    return FixResult(
        file_path=node.abs_path,
        action=FixAction.UPDATED,
        success=True,
        message=message,
    )


def _skipped(path: Path, message: str) -> FixResult:
    return FixResult(path, FixAction.SKIPPED, True, message)


def _assets_of(node: Node) -> dict[str, dict[str, Any]]:
    assets = node.data.get("assets")
    if not isinstance(assets, dict):
        return {}
    return {key: value for key, value in assets.items() if isinstance(value, dict)}


def _local_asset_path(node: Node, asset: dict[str, Any], root: Path) -> Path | None:
    """The file an asset href points at, or None when it is not a local file."""
    href = asset.get("href")
    if not isinstance(href, str) or not href:
        return None
    candidate = contained_asset_path(root, node.abs_path.parent, href)
    return candidate if candidate is not None and candidate.is_file() else None


# --- links: PTL-LNK-001..006 ---


#: The links that a container has to what it holds, with the media type of each.
_CONTAINED = {"child": "application/json", "item": "application/geo+json"}


def _rebuilt_rels() -> frozenset[str]:
    """The rels the rebuild re-emits itself, so stale copies are dropped first."""
    return frozenset(STRUCTURAL_RELS) | {"self"}


def _rebuild_links(node: Node, graph: CatalogGraph) -> list[dict[str, Any]]:
    """The structural links of ``node``, with its existing external links."""
    made: list[dict[str, Any]] = []
    for expected in expected_links(graph, node):
        rel, target = expected.rel, expected.target
        link: dict[str, Any] = {"rel": rel, "href": expected.href, "type": expected.type}
        if rel in ("child", "item"):
            # An item holds its title under properties, a catalog at the top.
            properties = target.data.get("properties")
            own = properties if rel == "item" and isinstance(properties, dict) else target.data
            title = own.get("title") or target.id
            if isinstance(title, str) and title:
                link["title"] = title
        made.append(link)
    existing = links_of(node)
    made = carry_link_fields(
        node.path, made, existing, resolve=partial(_target, graph, node), preserve_requests=True
    )
    return _in_the_old_order(made, existing, node, graph)


def _in_the_old_order(
    made: list[dict[str, Any]], existing: list[dict[str, Any]], node: Node, graph: CatalogGraph
) -> list[dict[str, Any]]:
    """Retain surviving links in their old order and insert missing structural links."""
    pending = {(link["rel"], _target(graph, node, link["href"])): link for link in made}
    ordered = []
    for link in existing:
        rel, href = link.get("rel"), link.get("href")
        if rel not in _rebuilt_rels():
            ordered.append(link)
        elif rel == "self" or not isinstance(href, str):
            continue
        elif rel in _CONTAINED and not graph.resolve_structural_link(node, href)[0]:
            ordered.append({**link, "type": _CONTAINED[rel]})
        elif (known := pending.pop((rel, _target(graph, node, href)), None)) is not None:
            ordered.append(known)
    for rel in ("root", "parent", "collection", "child", "item"):
        missing = [link for link in pending.values() if link["rel"] == rel]
        if missing:
            index = next(
                (
                    i
                    for i, old in enumerate(ordered)
                    if in_link_order([old, missing[0]])[0] is missing[0]
                ),
                len(ordered),
            )
            if rel in _CONTAINED:
                index = max(
                    (i + 1 for i, old in enumerate(ordered) if old.get("rel") in _CONTAINED),
                    default=index,
                )
            ordered[index:index] = missing
    return ordered


def _target(graph: CatalogGraph, node: Node, href: str) -> PurePosixPath | None:
    """The node that a structural href of ``node`` names, also through the published base."""
    target = graph.resolve_structural_link(node, href)[1]
    return target.path if target is not None else None


def _fix_links(
    root: Path, dry_run: bool, state: RunState | None = None, *, public_url: str | None = None
) -> list[FixResult]:
    """Drop self links, backfill and repoint the structural block, relativize hrefs."""
    results: list[FixResult] = []
    from portolan_cli.validation.config import load_public_url

    graph = _graph(root)
    graph.public_url = public_url or load_public_url(root, state=state)
    # The root self link names the published base, so every match runs before a write drops it.
    self_references = _absolute_self_reference_assets(graph)
    plans = [
        (node, _rebuild_links(node, graph)) for node in graph.iter("catalog", "collection", "item")
    ]
    plans.sort(key=lambda plan: plan[0].kind != "item")
    changed_items: set[Path] = set()
    for node, rebuilt in plans:
        if node.abs_path.is_symlink():
            continue
        asset_changed = False
        for key, asset in _assets_of(node).items():
            if (str(node.path), key) in self_references:
                asset["href"] = _relative_self_href(node, asset["href"])
                asset_changed = True
        if node.kind == "collection" and _refresh_dependent_item_fields(
            node, root, changed_items, dry_run=dry_run
        ):
            asset_changed = True
        if (
            not asset_changed
            and rebuilt == links_of(node)
            and isinstance(node.data.get("links"), list)
        ):
            continue
        node.data["links"] = rebuilt
        _write_node(node, dry_run=dry_run)
        if node.kind == "item":
            changed_items.add(node.abs_path)
        message = (
            "Rebuilt structural links and refreshed asset metadata"
            if asset_changed
            else "Rebuilt the structural links from the file tree"
        )
        results.append(_updated(node, message))
    return results


def _prune_removed_links(
    root: Path,
    dry_run: bool,
    _state: RunState | None = None,
    *,
    owned_items: frozenset[Path],
    removed: Iterable[Path],
) -> list[FixResult]:
    """Drop structural links to documents rm deleted, preserving existing relationships."""
    root = root.resolve()
    gone = {
        path.resolve()
        for path in removed
        if path.suffix == ".json" and not path.exists() and not path.is_symlink()
    }
    if not gone:
        return []
    graph = _graph(root, owned_items)
    published_base = graph.published_base()
    results: list[FixResult] = []
    for node in graph.iter("catalog", "collection", "item"):
        stale = {
            id(link)
            for link, _href, target in iter_links(
                node.data,
                node.abs_path.parent,
                STRUCTURAL_RELS,
                within=root,
                published_base=published_base,
            )
            if target in gone
        }
        if stale:
            node.data["links"] = [link for link in node.data["links"] if id(link) not in stale]
            _write_node(node, dry_run=dry_run)
            results.append(_updated(node, "Removed links to deleted documents"))
    return results


# --- bbox: PTL-BBX-001 ---


def _extent_bboxes(node: Node) -> list[Any] | None:
    extent = node.data.get("extent")
    if not isinstance(extent, dict):
        return None
    spatial = extent.get("spatial")
    if not isinstance(spatial, dict):
        return None
    boxes = spatial.get("bbox")
    return boxes if isinstance(boxes, list) else None


def _looks_valid(box: Any) -> bool:
    from portolan_core.bbox import is_valid_bbox, snap_to_wgs84_range, to_2d_bbox

    if not isinstance(box, list) or len(box) not in (4, 6):
        return False
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in box):
        return False
    flat = to_2d_bbox(box)
    if not is_valid_bbox(flat):
        return False
    # A coordinate just past the bound passes is_valid_bbox once snapped, but the stored extent keeps the raw value.
    return snap_to_wgs84_range(flat) == flat


def _child_bboxes(node: Node, graph: CatalogGraph) -> list[list[float]]:
    """Every bbox contained by ``node``, from items directly and collections' extents."""
    from portolan_core.bbox import to_2d_bbox

    found: list[list[float]] = []
    for child in graph.children_of(node):
        if child.kind == "catalog":
            found.extend(_child_bboxes(child, graph))
            continue
        candidates: list[Any] = (
            [child.data.get("bbox")] if child.kind == "item" else (_extent_bboxes(child) or [])
        )
        found.extend(to_2d_bbox(box) for box in candidates if _looks_valid(box))
    return found


#: Asset suffix -> the extractor whose metadata object ``wgs84_bbox``
#: understands. Anything absent from this map has no readable footprint, so the
#: bbox fixer skips it rather than inventing one.
_BBOX_EXTRACTORS: dict[str, tuple[str, str]] = {
    ".parquet": ("portolan_cli.metadata.geoparquet", "extract_geoparquet_metadata"),
    ".tif": ("portolan_cli.metadata.cog", "extract_cog_metadata"),
    ".tiff": ("portolan_cli.metadata.cog", "extract_cog_metadata"),
    ".fgb": ("portolan_cli.metadata.flatgeobuf", "extract_flatgeobuf_metadata"),
    ".pmtiles": ("portolan_cli.metadata.pmtiles", "extract_pmtiles_metadata"),
}


def _wgs84_bbox_from_asset(node: Node, asset: dict[str, Any], root: Path) -> list[float] | None:
    """The asset's own footprint in WGS84, or None when it cannot be read."""
    path = _local_asset_path(node, asset, root)
    if path is None:
        return None
    entry = _BBOX_EXTRACTORS.get(path.suffix.lower())
    if entry is None:
        return None
    from portolan_cli.preparation import wgs84_bbox

    module_name, attribute = entry
    try:
        extract = getattr(importlib.import_module(module_name), attribute)
        return wgs84_bbox(extract(path))
    except Exception:  # any extractor failure is an honest skip
        return None


def _asset_bboxes(node: Node, root: Path) -> list[list[float]]:
    """Every readable footprint among ``node``'s own local assets."""
    found = []
    for asset in _assets_of(node).values():
        box = _wgs84_bbox_from_asset(node, asset, root)
        if box is not None:
            found.append(box)
    return found


_BBOX_SKIP_MESSAGE = (
    "Cannot recompute the bbox: nothing readable to derive it from; "
    "re-run `portolan add` so the bbox comes from the data"
)


def _fix_item_bbox(
    node: Node, root: Path, *, dry_run: bool, state: RunState | None
) -> FixResult | None:
    """Recompute one item's bbox (and, if absent, its geometry) from its assets."""
    from portolan_cli.raster_assets import covering_bbox
    from portolan_core.bbox import bbox_geometry

    declared = "bbox" in node.data
    if declared and _looks_valid(node.data["bbox"]):
        return None
    files = _data_files(node, root, state)
    union = covering_bbox(files.boxes.values())
    if union is None and files.headers and not files.unread:
        # No file states a CRS, so the first one gives the bbox, as for `add`.
        first = _wgs84_bbox_from_asset(node, _assets_of(node)[next(iter(files.headers))], root)
        union = covering_bbox([first])
    if union is None:
        # An item with no bbox key at all is another rule's finding; only a
        # declared-but-broken bbox is this fixer's to report.
        return _skipped(node.abs_path, _BBOX_SKIP_MESSAGE) if declared else None
    node.data["bbox"] = union
    if not isinstance(node.data.get("geometry"), dict):
        node.data["geometry"] = bbox_geometry(union)
    _write_node(node, dry_run=dry_run)
    return _updated(node, "Recomputed the bbox from the item's own assets")


def _fix_container_bbox(node: Node, graph: CatalogGraph, *, dry_run: bool) -> FixResult | None:
    """Recompute a catalog/collection extent from its children, else its own assets."""
    boxes = _extent_bboxes(node)
    if boxes is None or all(_looks_valid(box) for box in boxes):
        return None
    from portolan_cli.stac import build_spatial_extent
    from portolan_core.errors import InvalidBboxError

    # Items were repaired first and graph nodes are shared, so the bboxes written above are visible here.
    try:
        extent = build_spatial_extent(
            _child_bboxes(node, graph) or _asset_bboxes(node, graph.root_path)
        )
    except InvalidBboxError:
        return _skipped(node.abs_path, _BBOX_SKIP_MESSAGE)
    node.data["extent"]["spatial"]["bbox"] = extent.bboxes
    _write_node(node, dry_run=dry_run)
    return _updated(node, "Recomputed the spatial extent from contained bboxes")


def _fix_bbox(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Recompute broken bboxes: items from their assets, containers from children."""
    graph = _graph(root)
    results = [
        result
        for node in graph.iter("item")
        if (result := _fix_item_bbox(node, root, dry_run=dry_run, state=state)) is not None
    ]
    results.extend(
        result
        for node in graph.iter("catalog", "collection")
        if (result := _fix_container_bbox(node, graph, dry_run=dry_run)) is not None
    )
    return results


# --- facts of a file header: no rashid rule, so check --fix runs these on every catalog ---


def _is_raster(asset: dict[str, Any]) -> bool:
    href = str(asset.get("href"))
    # urlsplit raises on a malformed URL, and one bad href must not stop the repair.
    name = href.partition("?")[0].partition("#")[0] if is_absolute_href(href) else href
    return name.lower().endswith((".tif", ".tiff"))


def _data_files(node: Node, root: Path, state: RunState | None) -> DataFiles:
    """Read each local data file of an item."""
    from portolan_cli.raster_assets import DataFiles, is_data_asset

    paths = {
        key: _local_asset_path(node, asset, root)
        for key, asset in _assets_of(node).items()
        if is_data_asset(asset)
    }
    return DataFiles.read(paths, root, state)


def _same_numbers(stored: object, expected: Sequence[float]) -> bool:
    return (
        isinstance(stored, list)
        and len(stored) == len(expected)
        and all(
            isinstance(value, (int, float))
            and math.isclose(value, other, rel_tol=1e-9, abs_tol=1e-12)
            for value, other in zip(stored, expected, strict=True)
        )
    )


def _repair_code(holder: dict[str, Any]) -> str | None:
    """Replace a WKT string under ``proj:code`` with the code of that CRS, or with its PROJJSON."""
    from portolan_cli.stac import projection_properties

    stored = holder.get("proj:code")
    if not isinstance(stored, str) or "[" not in stored:
        return None
    fields = projection_properties(SimpleNamespace(crs=stored))
    if fields.keys() == {"proj:code"} and fields["proj:code"] is None:
        # The text is no CRS that this machine can read.
        return None
    holder.pop("proj:projjson", None)
    holder.update(fields)
    if fields["proj:code"] is None:
        return "proj:projjson holds the CRS, because no code names it"
    return "proj:code is a code, not WKT"


def _repair_transform(properties: dict[str, Any], header: COGMetadata) -> str | None:
    """Put a transform that is in GDAL order into STAC order."""
    if header.transform is None:
        return None
    a, b, c, d, e, f = header.transform
    if not _same_numbers(properties.get("proj:transform"), (c, a, b, f, d, e)):
        return None
    properties["proj:transform"] = [a, b, c, d, e, f]
    return "proj:transform is in STAC order"


def _repair_cell_size(properties: dict[str, Any], header: COGMetadata) -> str | None:
    """Replace a cell size that ignores the rotation of the raster."""
    from portolan_cli.raster_assets import unrotated_cell_size

    stored, true_size = properties.get(_CELL_SIZE), sum(header.resolution) / 2
    if not _same_numbers([stored], [unrotated_cell_size(header)]) or _same_numbers(
        [stored], [true_size]
    ):
        return None
    properties[_CELL_SIZE] = true_size
    return "raster:spatial_resolution is the length of a pixel side"


def _repair_native_bbox(properties: dict[str, Any], header: COGMetadata) -> str | None:
    """Sort the ``proj:bbox`` of a raster whose rows or columns run the other way."""
    west, south, east, north = header.bbox
    stored = properties.get("proj:bbox")
    if _same_numbers(stored, header.bbox) or not any(
        _same_numbers(stored, box)
        for box in ((west, north, east, south), (east, south, west, north), (east, north, west, south))
    ):  # fmt: skip
        return None
    properties["proj:bbox"] = list(header.bbox)
    return "proj:bbox is sorted"


def _null_nodata_bands(asset: dict[str, Any]) -> list[tuple[int, dict[str, Any]]]:
    """The bands with a null nodata, which STAC does not allow, and their positions."""
    bands = asset.get("bands")
    return [
        (index, band)
        for index, band in enumerate(bands if isinstance(bands, list) else [])
        if isinstance(band, dict) and "nodata" in band and band["nodata"] is None
    ]


def _repair_nodata(asset: dict[str, Any], header: COGMetadata) -> str | None:
    """Replace each null nodata with the value in the raster header, when it has one."""
    recorded = header.to_stac_properties()["bands"]
    if not isinstance(asset.get("bands"), list) or len(asset["bands"]) != len(recorded):
        return None
    repaired = [
        (band, recorded[index]["nodata"])
        for index, band in _null_nodata_bands(asset)
        if recorded[index].get("nodata") is not None
    ]
    for band, nodata in repaired:
        band["nodata"] = nodata
    return "nodata comes from the raster header" if repaired else None


def _grid_is_plain(properties: dict[str, Any]) -> bool:
    """Whether the grid fields are right for any raster: STAC order, no rotation, a sorted bbox."""
    stored, box = properties.get("proj:transform"), properties.get("proj:bbox")
    if isinstance(box, list) and len(box) == _BBOX_LEN and _same_numbers(box, box):
        west, south, east, north = box
        if west > east or south > north:
            return False
    if not isinstance(stored, list) or len(stored) < _AFFINE_LEN:
        return _CELL_SIZE not in properties
    a, b, _, d, e, _ = stored[:_AFFINE_LEN]
    return bool(a and e) and b == 0 and d == 0


def _add_asset_grids(node: Node, first: COGMetadata, files: DataFiles) -> str | None:
    """Give each raster its own grid where it differs from the item. A stated grid stays."""
    from portolan_cli.raster_assets import GRID_FIELDS, declare_grid_extensions, state_grids

    assets = {
        key: asset
        for key, asset in _assets_of(node).items()
        if not any(name in asset for name in GRID_FIELDS)
    }
    added = state_grids(assets, node.data["properties"], files, first)
    if not added:
        return None
    node.data["stac_extensions"] = declare_grid_extensions(node.data.get("stac_extensions"), added)
    return "each raster states its own grid"


def _cover_every_file(node: Node, first: COGMetadata, files: DataFiles) -> str | None:
    """Widen a bbox that holds only the raster that the item describes, or that lost a whole turn."""
    from portolan_cli.raster_assets import (
        covering_bbox,
        is_about,
        is_box_of,
        is_same_fact,
        lost_a_turn,
        raster_footprint,
    )
    from portolan_core.bbox import bbox_geometry

    stored, footprint = node.data.get("bbox"), raster_footprint(first)
    if footprint is None or not isinstance(stored, list):
        return None
    if not is_about(stored, footprint) and not lost_a_turn(stored, first, footprint):
        return None
    # The stored bbox is the only record of a file that was not read.
    bbox = covering_bbox([*files.boxes.values(), *([stored] if files.unread else [])])
    if bbox is None or is_same_fact(covering_bbox([stored, bbox]), stored):
        return None
    # Two releases can compute one raster a little differently. Another file can add a small part.
    if is_about(stored, bbox) and is_same_fact(bbox, footprint):
        return None
    # A geometry that is not the box of the bbox is from a person.
    if not is_box_of(node.data.get("geometry"), stored):
        return None
    node.data["bbox"], node.data["geometry"] = bbox, bbox_geometry(bbox)
    return "the bbox holds every data file"


def _cut_geometry(node: Node) -> list[str]:
    """Cut the box of a bbox that crosses the antimeridian, when it runs around the globe."""
    from portolan_cli.raster_assets import is_box_of
    from portolan_core.bbox import (
        BBOX_2D_LEN,
        bbox_geometry,
        get_bbox_validation_reason,
        is_antimeridian_crossing,
    )

    bbox = node.data.get("bbox")
    if (
        not isinstance(bbox, list)
        or len(bbox) != BBOX_2D_LEN
        or not all(isinstance(value, (int, float)) for value in bbox)
        or get_bbox_validation_reason(bbox) is not None
        or not is_antimeridian_crossing(bbox)
    ):
        return []
    cut = bbox_geometry(bbox)
    if node.data.get("geometry") == cut or not is_box_of(node.data.get("geometry"), bbox):
        return []
    node.data["geometry"] = cut
    return ["the geometry is cut at the antimeridian"]


def _repair_raster_item(node: Node, root: Path, state: RunState | None) -> tuple[list[str], bool]:
    """Repair the raster facts of an item in place: the changes, and whether each was checked."""
    from portolan_cli.raster_assets import described_raster, raster_header

    properties = node.data.get("properties")
    if not isinstance(properties, dict):
        return [], True
    assets = _assets_of(node)
    changes = [_repair_code(holder) for holder in (properties, *assets.values())]
    checked = True
    for asset in assets.values():
        if not _is_raster(asset) or not _null_nodata_bands(asset):
            continue
        path = _local_asset_path(node, asset, root)
        header = None if path is None else raster_header(path, state)
        checked = checked and header is not None
        changes.append(None if header is None else _repair_nodata(asset, header))

    if any(name in properties for name in ("proj:transform", "proj:bbox", _CELL_SIZE)):
        files = _data_files(node, root, state)
        changes += [_repair_transform(properties, header) for header in files.headers.values()]
        first = described_raster(files.headers, properties)
        if first is not None:
            changes += [
                _repair_cell_size(properties, first),
                _repair_native_bbox(properties, first),
                _add_asset_grids(node, first, files),
                _cover_every_file(node, first, files),
            ]
        is_read = bool(files.headers) and not any(
            _is_raster(assets[key]) for key in files.unread - files.headers.keys()
        )
        checked = checked and (_grid_is_plain(properties) or is_read or first is not None)
    return list(dict.fromkeys(change for change in changes if change)), checked


def _repair_geometry_type(node: Node) -> list[str]:
    """Give a list of geometry types its own key. A collection holds the fields at its top level."""
    from portolan_cli.stac import one_geometry_type_key

    holder = node.data if node.kind == "collection" else node.data.get("properties")
    if not isinstance(holder, dict):
        return []
    repaired = one_geometry_type_key(holder)
    if repaired == holder:
        return []
    holder.clear()
    holder.update(repaired)
    return ["the geometry types are under the key for their number"]


def repair_header_facts(
    root: Path, dry_run: bool, state: RunState | None = None
) -> list[FixResult]:
    """Correct the file facts that Portolan recorded wrongly. A value it did not write stays."""
    results: list[FixResult] = []
    unchecked = 0
    graph = _graph(root)
    for node in graph.iter("item", "collection"):
        changes = _repair_geometry_type(node)
        if node.kind == "item":
            raster_changes, checked = _repair_raster_item(node, root, state)
            changes += raster_changes + _cut_geometry(node)
            unchecked += not checked
        if changes:
            _write_node(node, dry_run=dry_run)
            fixed = _updated(node, "Corrected: " + "; ".join(changes))
            results.append(replace(fixed, corrections=tuple(changes)))
    if unchecked:
        items = "1 item has" if unchecked == 1 else f"{unchecked} items have"
        emit(
            "warn",
            f"{items} raster metadata that was not checked, "
            "because the raster is not in the catalog tree or does not open.",
        )
    return results


# --- assets: PTL-AST-001 ---


#: What ``preparation._get_media_type`` returns when the extension is unknown.
#: Writing it would silence PTL-AST-001 with a value that says nothing, so an
#: asset that would receive it is reported instead.
_OCTET_STREAM = "application/octet-stream"


def _backfill_asset(asset: dict[str, Any], href: str) -> bool | None:
    """Type and role one asset. True if changed, False if already fine, None if unknown."""
    from portolan_cli.preparation import _get_asset_role, _get_media_type

    suffix = Path(href)
    needs_type = not isinstance(asset.get("type"), str) or not str(asset["type"]).strip()
    needs_roles = not roles_of(asset)
    if not needs_type and not needs_roles:
        return False
    if needs_type and _get_media_type(suffix) == _OCTET_STREAM:
        return None
    if needs_type:
        asset["type"] = _get_media_type(suffix)
    if needs_roles:
        asset["roles"] = [_get_asset_role(suffix)]
    return True


def _fix_assets(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Backfill asset media type and roles from the extension registry."""
    results: list[FixResult] = []
    for node in _graph(root).iter("collection", "item"):
        changed = False
        unknown: list[str] = []
        for key, asset in _assets_of(node).items():
            href = asset.get("href")
            if not isinstance(href, str) or not href:
                continue
            outcome = _backfill_asset(asset, href)
            if outcome is None:
                unknown.append(key)
            changed = changed or bool(outcome)
        if changed:
            _write_node(node, dry_run=dry_run)
            results.append(_updated(node, "Backfilled asset media types and roles"))
        if unknown:
            results.append(
                _skipped(
                    node.abs_path,
                    f"Cannot type {', '.join(sorted(unknown))}: the extension is not in the "
                    "extension registry; set the asset type by hand or convert the file",
                )
            )
    return results


# --- media_type: PTL-DAT-003 ---

#: The magic bytes of each format the data pass sniffs, and the media type they imply.
_MAGIC_MEDIA_TYPES: tuple[tuple[bytes, str], ...] = (
    (b"PAR1", _PARQUET_MEDIA_TYPE),
    (b"II*\x00", "image/tiff; application=geotiff"),
    (b"MM\x00*", "image/tiff; application=geotiff"),
    (b"PMTiles", "application/vnd.pmtiles"),
    (b"\x89PNG\r\n\x1a\n", "image/png"),
    (b"\xff\xd8\xff", "image/jpeg"),
)


def _kind(media_type: str) -> str:
    """The format a media type names, so that equivalent spellings compare equal."""
    lowered = media_type.lower()
    family = next((name for name in ("parquet", "pmtiles") if name in lowered), None)
    return family or lowered.split(";")[0].strip().replace("image/jpg", "image/jpeg")


def _sniffed_media_type(path: Path) -> str | None:
    """The media type the file's magic bytes imply, preferring the extension's spelling."""
    from portolan_cli.formats import is_cloud_optimized_geotiff
    from portolan_cli.preparation import _get_media_type

    with path.open("rb") as handle:
        head = handle.read(8)
    sniffed = next((kind for magic, kind in _MAGIC_MEDIA_TYPES if head.startswith(magic)), None)
    if sniffed is None:
        return None
    if _kind(sniffed) == "image/tiff":
        cog = "image/tiff; application=geotiff; profile=cloud-optimized"
        return cog if is_cloud_optimized_geotiff(path) else sniffed
    by_extension = _get_media_type(path)
    return by_extension if _kind(by_extension) == _kind(sniffed) else sniffed


def _fix_media_types(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Declare the media type that each local asset's bytes carry."""
    known = {_kind(media_type) for _, media_type in _MAGIC_MEDIA_TYPES}
    results: list[FixResult] = []
    for node in _graph(root).iter("collection", "item"):
        changed = False
        for asset in _assets_of(node).values():
            declared = asset.get("type")
            path = _local_asset_path(node, asset, root)
            if path is None or not isinstance(declared, str) or _kind(declared) not in known:
                continue
            try:
                sniffed = _sniffed_media_type(path)
            except OSError as exc:
                logger.warning("Cannot read %s to type it: %s", path.name, exc)
                continue
            if sniffed is not None and _kind(sniffed) != _kind(declared):
                asset["type"] = sniffed
                changed = True
        if changed:
            _write_node(node, dry_run=dry_run)
            results.append(_updated(node, "Typed the assets from their bytes"))
    return results


# --- checksum: PTL-AST-003/004, PTL-DAT-001/002 ---


def _absolute_location(href: str, *, base: str | None = None) -> tuple[str, str, str, str] | None:
    """Compare known absolute locations without treating distinct requests as one file."""
    try:
        parsed = urlsplit(urljoin(base, href) if base is not None else href)
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    authority = parsed.netloc.lower()
    if port is not None and port == {"http": 80, "https": 443}.get(scheme):
        authority = authority.rsplit(":", 1)[0]
    decoded = unquote(parsed.path)
    path = parsed.path
    if scheme == "file":
        path = posixpath.normpath(decoded)
    elif not parsed.query and "%2f" not in path.lower():
        key = decoded.lstrip("/")
        if key and all(segment not in ("", ".", "..") for segment in key.split("/")):
            path = key
    return scheme, authority, path, parsed.query


def _native_self_path(node: Node, href: str) -> bool:
    return os.path.normcase(os.path.normpath(href)) == os.path.normcase(str(node.abs_path))


def _absolute_self_reference_assets(graph: CatalogGraph) -> set[tuple[str, str]]:
    """Identify absolute self-references using only the documents in the supplied graph."""
    result: set[tuple[str, str]] = set()
    bases = {base for base in (graph.published_base(), graph.base_url) if base}
    for node in graph.iter("item", "collection"):
        assets = [
            (key, href)
            for key, asset in _assets_of(node).items()
            if isinstance(href := asset.get("href"), str) and is_absolute_href(href)
        ]
        if not assets:
            continue
        locations = [node.abs_path.as_uri()]
        locations.extend(
            href
            for link in links_of(node)
            if link.get("rel") == "self"
            and isinstance(href := link.get("href"), str)
            and is_absolute_href(href)
        )
        locations.extend(f"{base.rstrip('/')}/{graph.href_path(node)}" for base in bases)
        known = [
            (href, location)
            for href in locations
            if (location := _absolute_location(href)) is not None
        ]
        for key, href in assets:
            if _native_self_path(node, href) or any(
                _absolute_location(href, base=location_href) == location
                for location_href, location in known
            ):
                result.add((str(node.path), key))
    return result


def _relative_self_href(node: Node, href: str) -> str:
    """Keep the identity of a self-reference when a repair drops its absolute location."""
    relative = "./" + file_href(node.path.name)
    if _native_self_path(node, href):
        return relative
    parsed = urlsplit(href)
    return urlunsplit(("", "", relative, parsed.query, parsed.fragment))


def _refresh_dependent_item_fields(
    node: Node, root: Path, changed_items: set[Path], *, dry_run: bool
) -> bool:
    """Refresh existing file fields of assets that point to an Item just rewritten."""
    from portolan_core.checksums import file_fields

    changed = False
    if not changed_items:
        return changed
    for asset in _assets_of(node).values():
        names = [name for name in ("file:size", "file:checksum") if name in asset]
        if not names or (path := _local_asset_path(node, asset, root)) is None:
            continue
        target = path.resolve() if path.is_symlink() else path
        if target not in changed_items:
            continue
        if dry_run:
            changed = True
            continue
        fields = file_fields(path)
        for name in names:
            if asset[name] != fields[name] or type(asset[name]) is not type(fields[name]):
                asset[name] = fields[name]
                changed = True
    return changed


def _fix_checksums(
    root: Path,
    dry_run: bool,
    _state: RunState | None = None,
    *,
    owned_items: frozenset[Path] | None = None,
) -> list[FixResult]:
    """Reconcile file:size and file:checksum with the local asset targets."""
    from portolan_core.checksums import file_fields

    results: list[FixResult] = []
    graph = _graph(root, owned_items)
    self_references = _absolute_self_reference_assets(graph)
    # A collection can list an item as an asset, so each item gets its final bytes first.
    for node in (*graph.iter("item"), *graph.iter("collection")):
        if node.abs_path.is_symlink():
            continue
        changed = False
        for key, asset in _assets_of(node).items():
            href = asset.get("href")
            self_reference = (str(node.path), key) in self_references or (
                isinstance(href, str) and graph.local_path(node, href) == node.path
            )
            path = None if self_reference else _local_asset_path(node, asset, root)
            alias = path is not None and (
                path == node.abs_path or (path.is_symlink() and path.resolve() == node.abs_path)
            )
            if self_reference or alias:
                # The links repair can drop the absolute self link that established this identity.
                if self_reference and isinstance(href, str) and is_absolute_href(href):
                    asset["href"] = _relative_self_href(node, href)
                    changed = True
                for name in ("file:size", "file:checksum"):
                    if name in asset:
                        del asset[name]
                        changed = True
                if alias:
                    reason = f"Asset {href} points to its containing STAC document; use a direct self-reference."
                    results.append(
                        FixResult(node.abs_path, FixAction.SKIPPED, True, reason, reason=reason)
                    )
                continue
            if path is None:
                continue
            for name, value in file_fields(path).items():
                if asset.get(name) != value or (
                    name == "file:size" and type(asset.get(name)) is not int
                ):
                    asset[name] = value
                    changed = True
        if changed:
            _write_node(node, dry_run=dry_run)
            results.append(_updated(node, "Updated file:size and file:checksum for the assets"))
    return results


# --- styles: PTL-VIZ-005 ---


def _provides_pmtiles(node: Node) -> bool:
    for asset in _assets_of(node).values():
        href = asset.get("href")
        if asset.get("type") == "application/vnd.pmtiles" or (
            isinstance(href, str) and href.endswith(".pmtiles")
        ):
            return True
    return any(link.get("rel") == "pmtiles" for link in links_of(node))


def _fix_styles(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Type a PMTiles collection's style assets as MapLibre GL styles."""
    results: list[FixResult] = []
    for node in _graph(root).iter("collection"):
        if not _provides_pmtiles(node):
            continue
        changed = False
        for asset in _assets_of(node).values():
            if "style" in roles_of(asset) and asset.get("type") != _STYLE_MEDIA_TYPE:
                asset["type"] = _STYLE_MEDIA_TYPE
                changed = True
        if changed:
            _write_node(node, dry_run=dry_run)
            results.append(_updated(node, f"Typed the style assets {_STYLE_MEDIA_TYPE}"))
    return results


# --- thumbnail: PTL-VIZ-001 ---

#: rashid's _THUMBNAIL_TYPES. A thumbnail asset typed anything else fails
#: PTL-VIZ-001 just as surely as a missing one.
_THUMBNAIL_MEDIA_TYPES = {"image/png", "image/jpeg", "image/webp"}
_THUMBNAIL_TYPE_BY_SUFFIX = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
}


def _retype_thumbnails(node: Node, dry_run: bool) -> FixResult | None:
    """Re-derive a mistyped thumbnail's media type from the file it points at."""
    changed = False
    for asset in _assets_of(node).values():
        if "thumbnail" not in roles_of(asset):
            continue
        if asset.get("type") in _THUMBNAIL_MEDIA_TYPES:
            continue
        href = asset.get("href")
        if not isinstance(href, str):
            continue
        correct = _THUMBNAIL_TYPE_BY_SUFFIX.get(Path(href).suffix.lower())
        if correct is None:
            # Points at something that is not an image; retyping would lie.
            continue
        asset["type"] = correct
        changed = True
    if not changed:
        return None
    _write_node(node, dry_run=dry_run)
    return _updated(node, "Retyped the thumbnail asset from the file it points at")


def _fix_thumbnail(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Give every geospatial collection a correctly typed thumbnail asset."""
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    results: list[FixResult] = []
    for node in _graph(root).iter("collection"):
        retyped = _retype_thumbnails(node, dry_run)
        if retyped is not None:
            results.append(retyped)
            continue
        if any("thumbnail" in roles_of(asset) for asset in _assets_of(node).values()):
            continue
        collection_dir = node.abs_path.parent
        if dry_run:
            # Ask the orchestrator: a tabular or undrawable collection declines, and a dry run must say so.
            if would_generate_thumbnail(collection_dir, root, state=state):
                results.append(_skipped(node.abs_path, "Would generate a collection thumbnail"))
            continue
        thumbnail = ensure_collection_thumbnail(collection_dir, root, state=state)
        if thumbnail is not None:
            results.append(_updated(node, f"Generated the collection thumbnail {thumbnail.name}"))
    return results


# --- item_mirror: PTL-MIR-001/002 ---


def _mirror_assets(node: Node) -> list[dict[str, Any]]:
    found = []
    for asset in _assets_of(node).values():
        href = asset.get("href")
        by_href = isinstance(href, str) and href.rsplit("/", 1)[-1] == _MIRROR_FILENAME
        if _MIRROR_ROLE in roles_of(asset) or by_href:
            found.append(asset)
    return found


def _register_mirror(node: Node) -> bool:
    """Give every mirror asset the role and media type the spec names."""
    changed = False
    for asset in _mirror_assets(node):
        roles = roles_of(asset)
        if _MIRROR_ROLE not in roles:
            asset["roles"] = [*roles, _MIRROR_ROLE]
            changed = True
        if asset.get("type") != _PARQUET_MEDIA_TYPE:
            asset["type"] = _PARQUET_MEDIA_TYPE
            changed = True
    return changed


def _has_cog_items(node: Node, graph: CatalogGraph) -> bool:
    """Whether ``node`` has scene items carrying COGs, exactly as rashid scopes it."""
    return any(has_cog(item) for item in graph.items_of(node))


def _write_mirror(collection_dir: Path, root: Path, state: RunState | None) -> None:
    """Write items.parquet, register it, and record its bytes in versions.json."""
    from portolan_cli.stac_parquet import (
        generate_items_parquet,
        register_mirror_asset,
        require_mirror_destination,
        track_parquet_in_versions,
    )
    from portolan_cli.version_ops import owned_run

    for name in ("collection.json", _MIRROR_FILENAME, "versions.json"):
        path = collection_dir / name
        if contained_path(root, path) is None:
            raise ValueError(f"{path} resolves outside the catalog")
    with owned_run(root, state) as run:
        require_mirror_destination(collection_dir, run)
        generate_items_parquet(collection_dir, state=run)
        register_mirror_asset(collection_dir, state=run)
        if (collection_dir / "versions.json").exists():
            track_parquet_in_versions(collection_dir, root, state=run)


def _failed_mirror(path: Path, collection_dir: Path, root: Path, exc: Exception) -> FixResult:
    """Say which mirror refresh failed, and why."""
    mirror = collection_dir / _MIRROR_FILENAME
    if mirror.is_relative_to(root):
        mirror = mirror.relative_to(root)
    return FixResult(
        path,
        FixAction.SKIPPED,
        True,
        f"Cannot write the mirror: {exc}",
        reason=f"{mirror.as_posix()} could not be refreshed: {exc}",
    )


def _generate_mirror(node: Node, root: Path, *, dry_run: bool, state: RunState | None) -> FixResult:
    """Write items.parquet for a scene collection and register it."""
    collection_dir = node.abs_path.parent
    from portolan_cli.stac_parquet import require_mirror_destination
    from portolan_core.run_state import RunState

    try:
        if dry_run:
            require_mirror_destination(collection_dir, state or RunState.open(root))
            return FixResult(
                node.abs_path,
                FixAction.CREATED,
                True,
                "Would generate items.parquet and register the mirror",
            )
        _write_mirror(collection_dir, root, state)
    except (ImportError, ValueError, OSError, InvalidStacObjectError) as exc:
        return _failed_mirror(node.abs_path, collection_dir, root, exc)
    return FixResult(node.abs_path, FixAction.CREATED, True, "Generated the items.parquet mirror")


def _fix_item_mirror(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Publish and register the stac-geoparquet item mirror."""
    results: list[FixResult] = []
    graph = _graph(root)
    for node in graph.iter("collection"):
        if _mirror_assets(node):
            if _register_mirror(node):
                _write_node(node, dry_run=dry_run)
                results.append(_updated(node, "Registered items.parquet as the collection mirror"))
            continue
        if _has_cog_items(node, graph):
            results.append(_generate_mirror(node, root, dry_run=dry_run, state=state))
    return results


# --- partition: PTL-PRT-001/002, PTL-AST-012 ---


def _is_partitioned(node: Node) -> bool:
    """Whether the collection claims partitions, by field, extension, or a glob asset."""
    from portolan_cli.partitioning import detect_partitioning, is_partitioned
    from portolan_core.constants import PARTITION_EXTENSION_URI
    from portolan_core.stac_links import is_glob_href

    extensions = node.data.get("stac_extensions")
    if is_partitioned(node.data) or (
        isinstance(extensions, list) and PARTITION_EXTENSION_URI in extensions
    ):
        return True
    assets = node.data.get("assets")
    has_glob = any(
        is_glob_href(str(asset.get("href")))
        for asset in (assets.values() if isinstance(assets, dict) else ())
        if isinstance(asset, dict)
    )
    return has_glob and detect_partitioning(node.abs_path.parent) is not None


def _populate_partition_fields(node: Node) -> bool:
    """Fill each missing partition: field that the Hive layout on disk shows."""
    from portolan_cli.partitioning import detect_partitioning
    from portolan_core.constants import PARTITION_EXTENSION_URI

    changed = False
    detected = detect_partitioning(node.abs_path.parent) or {}
    for name in ("partition:scheme", "partition:keys"):
        if not node.data.get(name) and detected.get(name):
            node.data[name] = detected[name]
            changed = True
    extensions = node.data.setdefault("stac_extensions", [])
    if isinstance(extensions, list) and PARTITION_EXTENSION_URI not in extensions:
        extensions.append(PARTITION_EXTENSION_URI)
        changed = True
    return changed


def _fix_partition(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Populate the partition: fields, and drop a glob asset that repeats them."""
    from portolan_cli.catalog import find_catalog_root
    from portolan_cli.partitioning import (
        authored_glob,
        configured_remote,
        has_listable_glob,
        reference_partitions,
    )
    from portolan_cli.report import emit

    # A check can start in a sub-catalog. The remote holds the tree of the managed root.
    publish_root = find_catalog_root(root) or root.resolve()
    results: list[FixResult] = []
    for node in _graph(root).iter("collection"):
        if not _is_partitioned(node):
            continue
        collection_dir = node.abs_path.parent.resolve()
        changed = _populate_partition_fields(node)
        reference = reference_partitions(
            node.data,
            collection_dir,
            collection_dir.relative_to(publish_root.resolve()).as_posix(),
            configured_remote(publish_root, collection_dir),
        )
        notes = reference.messages(dry_run=dry_run)
        for note in notes:
            emit("info", note)
        if changed or reference.changed:
            _write_node(node, dry_run=dry_run)
            message = "Aligned the partition reference with the disk layout"
            results.append(_updated(node, ". ".join([message, *notes])))
        elif notes:
            results.append(_skipped(node.abs_path, ". ".join(notes)))
        if not (node.data.get("partition:scheme") and node.data.get("partition:keys")):
            results.append(
                _skipped(
                    node.abs_path,
                    "Cannot read the partition layout: no Parquet file in key=value directories",
                )
            )
        if not has_listable_glob(node.data):
            authored = authored_glob(node.data)
            results.append(
                _skipped(
                    node.abs_path,
                    f"Clients cannot list partition:glob {authored}: replace it with a bucket URL, "
                    "or delete the field and run this again"
                    if authored
                    else "partition:glob needs a bucket URL: set PORTOLAN_REMOTE and run this again, "
                    "or run `portolan push`, which writes it to the published copy",
                )
            )
    return results


# --- conformance, required files, and the existing repairers ---


def _fix_schema_uri(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Declare the versioned Portolan profile URI on catalogs and collections."""
    from portolan_cli.catalog import ensure_schema_uris
    from portolan_cli.stac import ensure_portolan_schema_uri

    results = [
        _updated(node, "Declared the Portolan schema URI")
        for node in _graph(root).iter("catalog", "collection")
        if ensure_portolan_schema_uri(dict(node.data))
    ]
    if results and not dry_run:
        ensure_schema_uris(root)
    return results


#: (rel-presence predicate, filename) pairs for the two required sibling docs.
_Gap = Callable[[Path, Path, dict[str, Any]], bool]


def _readme_gap(root: Path, stac_path: Path, data: dict[str, Any]) -> bool:
    """True when README.md is absent or its rel='describedby' link is unfit."""
    from portolan_cli.readme import README_FILENAME, readme_link_gap

    return not (stac_path.parent / README_FILENAME).exists() or readme_link_gap(
        root, stac_path, data
    )


def _agents_gap(root: Path, stac_path: Path, data: dict[str, Any]) -> bool:
    """True when AGENTS.md is absent or its rel='agents' link is unfit."""
    from portolan_core.agents_md import AGENTS_MD_FILENAME, agents_link_gap

    return not (stac_path.parent / AGENTS_MD_FILENAME).exists() or agents_link_gap(
        root, stac_path, data
    )


def _fix_markdown_requirement(
    root: Path,
    dry_run: bool,
    *,
    gap: _Gap,
    repair: Callable[[Path], Any],
    message: str,
) -> list[FixResult]:
    """Scaffold a required sibling markdown file and its link, and say so honestly."""
    gapped = sorted(
        path
        for path, data in iter_stac_objects(root.resolve())
        if data.get("type") in ("Catalog", "Collection") and gap(root, path, data)
    )
    if not gapped or dry_run:
        return [FixResult(path, FixAction.UPDATED, True, message) for path in gapped]
    repair(root)
    results = []
    for path in gapped:
        data = _reload(path) if contained_path(root, path) is not None else None
        if data is None or gap(root, path, data):
            results.append(
                _skipped(path, f"{message}, but the link still does not conform; fix it by hand")
            )
        else:
            results.append(FixResult(path, FixAction.UPDATED, True, message))
    return results


def _fix_readme(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Scaffold README.md and its rel='describedby' link."""
    from portolan_cli.readme import ensure_readmes

    return _fix_markdown_requirement(
        root,
        dry_run,
        gap=_readme_gap,
        repair=lambda directory: ensure_readmes(directory, state=state),
        message="Scaffolded README.md and its rel='describedby' link",
    )


def _fix_agents(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Scaffold AGENTS.md and its rel='agents' link."""
    from portolan_core.agents_md import ensure_agents_md_tree

    return _fix_markdown_requirement(
        root,
        dry_run,
        gap=_agents_gap,
        repair=lambda directory: ensure_agents_md_tree(directory, state=state),
        message="Scaffolded AGENTS.md and its rel='agents' link",
    )


def _fix_required_files(
    root: Path, dry_run: bool, state: RunState | None = None
) -> list[FixResult]:
    """Every catalog and collection directory carries README.md and AGENTS.md."""
    return [*_fix_agents(root, dry_run, state), *_fix_readme(root, dry_run, state)]


def _fix_titles(root: Path, dry_run: bool, state: RunState | None = None) -> list[FixResult]:
    """Derive titles and descriptions, and backfill child/item link titles."""
    from portolan_cli.metadata.fix import repair_titles_and_links

    return repair_titles_and_links(root, dry_run=dry_run, state=state)


def _fix_pmtiles(root: Path, dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Register the rel='pmtiles' web-map-links link on PMTiles collections."""
    from portolan_cli.metadata.fix import repair_pmtiles_links

    return repair_pmtiles_links(root, dry_run=dry_run)


def _fix_convert(root: Path, _dry_run: bool, _state: RunState | None = None) -> list[FixResult]:
    """Inert: the geo-asset pass converts, and rewrites the files that these findings name.

    ``--metadata --fix`` must not rewrite asset bytes, so this reports the hand-off.
    """
    return [
        _skipped(
            root,
            "Conversion runs in the geo-asset pass; re-run `portolan check --fix` "
            "without --metadata",
        )
    ]


#: Fixer key -> implementation. Iteration order is execution order: structure
#: before content, so the link rebuild lands before the title backfill that
#: reads it, and conversion runs last because it rewrites the bytes every
#: earlier fixer described.
FIXERS: dict[str, Fixer] = {
    "schema_uri": _fix_schema_uri,
    "required_files": _fix_required_files,
    "agents": _fix_agents,
    "readme": _fix_readme,
    "links": _fix_links,
    "titles": _fix_titles,
    "assets": _fix_assets,
    "media_type": _fix_media_types,
    "bbox": _fix_bbox,
    "partition": _fix_partition,
    "item_mirror": _fix_item_mirror,
    "styles": _fix_styles,
    "thumbnail": _fix_thumbnail,
    "pmtiles": _fix_pmtiles,
    "checksum": _fix_checksums,
    "convert": _fix_convert,
}


#: Fixers that already run other registered fixers. The registry keeps every key
#: (a rule may name a member on its own), but selecting a composite must not also
#: select its members, or PTL-FIL-001/-002/-003 firing together would run the
#: README and AGENTS.md repairs twice over the same tree.
_COMPOSED_OF: dict[str, tuple[str, ...]] = {"required_files": ("agents", "readme")}


#: Repairs that must follow any pass that writes an item JSON.
#: Both are idempotent whole-catalog sweeps, so a second pass is safe.
POST_ITEM_WRITE_FIXERS: tuple[str, ...] = ("links", "checksum")


def _collection_dir_of(path: Path, root: Path) -> Path | None:
    """The nearest collection ancestor, traversing organizing Catalogs."""
    resolved = contained_path(root, path)
    if resolved is None:
        return None
    return collection_ancestor(resolved.parent, boundary=root)


def _retire_mirror(collection: Path, root: Path, state: RunState | None) -> None:
    """Remove an empty collection's obsolete mirror and version record."""
    from portolan_cli.stac_parquet import (
        has_mirror_asset,
        mirror_version_keys,
        remove_mirror_from_collection,
        require_mirror_destination,
    )
    from portolan_cli.version_ops import owned_run

    with owned_run(root, state) as run:
        target = collection / _MIRROR_FILENAME
        removed = mirror_version_keys(collection, run)
        if not removed and not has_mirror_asset(collection):
            return
        require_mirror_destination(collection, run)
        if removed:
            if run.backend(collection) == "file":
                run.stage(collection.relative_to(root.resolve()).as_posix(), removed=removed)
            else:
                from portolan_core.versions import add_version, next_version, write_versions

                versions = run.versions(collection, include_staged=False)
                updated = add_version(
                    versions,
                    version=next_version(versions),
                    assets={},
                    breaking=False,
                    removed=removed,
                    message="Retired empty items.parquet",
                )
                versions_path = collection / "versions.json"
                write_versions(versions_path, updated)
                run.invalidate(versions_path)
        remove_mirror_from_collection(collection)
        target.unlink(missing_ok=True)
        run.invalidate(target)


def _refresh_mirrors(
    root: Path,
    collections: Iterable[Path],
    *,
    dry_run: bool,
    state: RunState | None,
    report_failure: bool = False,
) -> list[FixResult]:
    """Refresh existing mirrors and retire those with no remaining owned items."""
    from portolan_cli.stac_parquet import count_items, owns_mirror, require_mirror_destination
    from portolan_core.run_state import RunState

    run = state or RunState.open(root)
    results: list[FixResult] = []
    for collection in sorted(collections):
        target = collection / _MIRROR_FILENAME
        if not (collection / "collection.json").is_file():
            continue
        try:
            if not owns_mirror(collection, run):
                continue
            if dry_run:
                require_mirror_destination(collection, run)
                results.append(
                    FixResult(
                        target, FixAction.UPDATED, True, "Would refresh the items.parquet mirror"
                    )
                )
                continue
            if count_items(collection, catalog_root=root):
                _write_mirror(collection, root, state)
                message = "Refreshed the items.parquet mirror"
            else:
                _retire_mirror(collection, root, state)
                message = "Retired the empty items.parquet mirror"
        except (ImportError, ValueError, OSError, InvalidStacObjectError) as exc:
            failed = _failed_mirror(target, collection, root, exc)
            failed.success = not report_failure
            results.append(failed)
            continue
        results.append(FixResult(target, FixAction.UPDATED, True, message))
    return results


def repair_written_items(
    root: Path,
    changed: Iterable[Path],
    *,
    dry_run: bool,
    state: RunState | None = None,
    public_url: str | None = None,
    owned_items: frozenset[Path] | None = None,
    collections: set[Path] | None = None,
    mirror_exclusions: set[Path] | None = None,
) -> list[FixResult]:
    """Bring items a freshness pass just wrote up to the same standard as the rest."""
    inside = []
    outside = []
    for path in changed:
        if contained_path(root, path) is None:
            outside.append(path)
        else:
            inside.append(path)
    fixers = (
        FIXERS
        if owned_items is None
        else {
            "links": partial(_prune_removed_links, owned_items=owned_items, removed=inside),
            "checksum": partial(_fix_checksums, owned_items=owned_items),
        }
    )
    results: list[FixResult] = []
    if outside:
        results.append(skipped_outside_paths(root, outside))
    if not inside:
        return results
    for key in POST_ITEM_WRITE_FIXERS:
        try:
            results.extend(
                _fix_links(root, dry_run, state, public_url=public_url)
                if key == "links" and public_url and owned_items is None
                else fixers[key](root, dry_run, state)
            )
        except Exception as exc:  # one bad fixer must not strand the rest
            results.append(
                FixResult(root, FixAction.SKIPPED, False, f"Fixer '{key}' failed: {exc}")
            )
    if collections is None:
        collections = {
            collection
            for path in inside
            if (collection := _collection_dir_of(path, root)) is not None
        }
    collections = {
        collection
        for collection in collections
        if not is_organizing_catalog(collection / "collection.json", boundary=root)
    }
    results.extend(_refresh_collection_fields(root, collections, dry_run=dry_run, state=state))
    results.extend(
        _refresh_mirrors(
            root,
            collections - (mirror_exclusions or set()),
            dry_run=dry_run,
            state=state,
            report_failure=owned_items is not None,
        )
    )
    return results


def record_replaced_files(
    state: RunState, *, dry_run: bool, scope: Path | None = None
) -> list[FixResult]:
    """Record the new bytes of each tracked file that ``add`` does not process, such as a thumbnail.

    A changed source waits for ``add``. ``scope`` limits the work to one file or directory.
    """
    from portolan_cli.derived_assets import source_for_add
    from portolan_cli.finalization import stage_rewritten
    from portolan_core.run_state import stat_matches
    from portolan_core.stac_links import catalog_collections, local_item_path, versioned_collections

    root = state.catalog_root
    within = (scope or root).resolve()
    results: list[FixResult] = []
    for collection in sorted(set(catalog_collections(root)) | set(versioned_collections(root))):
        directory = state.collection_dir(collection)
        try:
            if local_item_path(root, directory / "versions.json") is None:
                continue
            assets = state.tracked_assets(directory)
            replaced = [
                path
                for key, asset in assets.items()
                if (path := root / asset.href).is_file()
                and path.resolve().is_relative_to(within)
                and state.tracked_local_asset(path, directory, tracked=assets) == (key, asset)
                and not stat_matches(path.stat(), asset.mtime, asset.size_bytes)
                and source_for_add(root, asset.href) is None
                and state.checksum(path) != asset.sha256
            ]
            if not dry_run:
                replaced = stage_rewritten(state, replaced, collection_dir=directory)
        except (OSError, ValueError) as exc:
            path = directory / "versions.json"
            results.append(FixResult(path, FixAction.SKIPPED, False, f"Cannot read assets: {exc}"))
            continue
        results.extend(
            FixResult(path, FixAction.UPDATED, True, "Recorded the new size and checksum")
            for path in replaced
        )
    return results


def _refresh_collection_fields(
    root: Path, collections: Iterable[Path], *, dry_run: bool, state: RunState | None
) -> list[FixResult]:
    """Derive the extent and summaries again for each collection whose items changed."""
    from portolan_cli.finalization import refresh_collection_fields

    results: list[FixResult] = []
    for collection in sorted(collections):
        target = collection / "collection.json"
        if dry_run:
            continue
        try:
            changed_file = refresh_collection_fields(root, collection, state=state)
        except (ValueError, OSError, InvalidStacObjectError) as exc:
            results.append(
                FixResult(target, FixAction.SKIPPED, True, f"Cannot derive the extent: {exc}")
            )
            continue
        if changed_file:
            results.append(
                FixResult(target, FixAction.UPDATED, True, "Derived the extent from the items")
            )
    return results


def auto_fixer_keys(findings: Iterable[Any]) -> list[str]:
    """The distinct fixer keys the findings call for, in execution order."""
    wanted = set()
    for finding in findings:
        fixer = remediation_of(finding).fixer
        if fixer in FIXERS:
            wanted.add(fixer)
    for composite, members in _COMPOSED_OF.items():
        if composite in wanted:
            wanted.difference_update(members)
    return [key for key in FIXERS if key in wanted]


def apply_fixers(
    root: Path,
    findings: Iterable[Any],
    *,
    dry_run: bool,
    skip: Sequence[str] | set[str] = (),
    state: RunState | None = None,
    public_url: str | None = None,
) -> FixerRun:
    """Run every fixer the AUTO findings call for, once each, over ``root``."""
    selected = [key for key in auto_fixer_keys(findings) if key not in skip]
    results: list[FixResult] = []
    applied: list[str] = []
    skip_reasons: dict[str, list[str]] = {}
    for key in selected:
        try:
            outcome = (
                _fix_links(root, dry_run, state, public_url=public_url)
                if key == "links" and public_url
                else FIXERS[key](root, dry_run, state)
            )
        except Exception as exc:  # one bad fixer must not strand the rest
            outcome = [FixResult(root, FixAction.SKIPPED, False, f"Fixer '{key}' failed: {exc}")]
        results.extend(outcome)
        if any(result.action in (FixAction.CREATED, FixAction.UPDATED) for result in outcome):
            applied.append(key)
            continue
        messages = list(dict.fromkeys(result.message for result in outcome if result.message))
        if messages:
            skip_reasons[key] = messages
    return FixerRun(
        report=FixReport(results=results),
        selected=selected,
        applied=applied,
        skip_reasons=skip_reasons,
    )
