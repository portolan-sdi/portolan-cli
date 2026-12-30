"""The grid and the footprint of an item that holds several rasters."""

from __future__ import annotations

import logging
import math
import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from portolan_cli.crs import has_longitudes_outside_180, shortest_range, transform_bbox_to_wgs84
from portolan_cli.formats import CLOUD_NATIVE_EXTENSIONS, RASTER_EXTENSIONS, parquet_footer
from portolan_core.bbox import (
    LON_MAX,
    LON_MIN,
    bbox_geometry,
    compute_bbox_union,
    filter_valid_bboxes,
    is_antimeridian_crossing,
    to_2d_bbox,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from portolan_cli.metadata.cog import COGMetadata
    from portolan_core.run_state import RunState

logger = logging.getLogger(__name__)

_TURN = 360.0

RASTER_SUFFIXES = (".tif", ".tiff")
_PARQUET_SUFFIXES = (".parquet", ".geoparquet")

#: A transform has six values, or the nine of a 3x3 matrix.
_AFFINE_LEN = 6
_MATRIX_LEN = 9

#: The fields that place a raster. An asset inherits each one from its item.
GRID_FIELDS = (
    "proj:code",
    "proj:projjson",
    "proj:bbox",
    "proj:shape",
    "proj:transform",
    "raster:spatial_resolution",
)


def is_data_asset(asset: object) -> bool:
    """Whether an asset is a data file of its item. Without roles, it has the role that ``add`` gives."""
    if not isinstance(asset, dict):
        return False
    roles, href = asset.get("roles"), asset.get("href")
    if roles:
        return isinstance(roles, list) and "data" in roles
    from portolan_cli.preparation import _get_asset_role

    return isinstance(href, str) and _get_asset_role(Path(href)) == "data"


def states_a_place(path: Path) -> bool:
    """Whether a file states where it is. True for a file that does not open."""
    if path.suffix.lower() not in _PARQUET_SUFFIXES:
        return path.suffix.lower() in RASTER_EXTENSIONS | CLOUD_NATIVE_EXTENSIONS
    try:
        return b"geo" in (parquet_footer(path).metadata.metadata or {})
    except Exception:  # the reader that needs the file reports the error
        logger.debug("Cannot read the extent of %s", path, exc_info=True)
        return True


@dataclass(frozen=True)
class DataFiles:
    """What the data files of an item state, by asset key."""

    headers: dict[str, COGMetadata]
    boxes: dict[str, list[float]]
    unread: frozenset[str]
    count: int

    @classmethod
    def read(
        cls, paths: Mapping[str, Path | None], catalog_root: Path | None, state: RunState | None
    ) -> DataFiles:
        """Read each file. The path of a file that is not here is None."""
        from portolan_cli.finalization import _read_wgs84_bbox

        headers: dict[str, COGMetadata] = {}
        boxes: dict[str, list[float]] = {}
        unread = set()
        for key, path in paths.items():
            if path is None:
                unread.add(key)
            elif path.suffix.lower() in RASTER_SUFFIXES:
                header = raster_header(path, state)
                if header is None:
                    unread.add(key)
                    continue
                headers[key] = header
                if (box := raster_footprint(header)) is not None:
                    boxes[key] = box
                elif header.crs is not None:
                    unread.add(key)
            elif (box := _read_wgs84_bbox(path, catalog_root, state)) is not None:
                boxes[key] = box
            elif states_a_place(path):
                unread.add(key)
        return cls(headers, boxes, frozenset(unread), len(paths))


def raster_header(path: Path, state: RunState | None) -> COGMetadata | None:
    """The header of a raster, or None for a raster that does not open."""
    from portolan_cli.metadata.cog import extract_cog_metadata

    try:
        if state is not None:
            return state.memo("cog.metadata", path, extract_cog_metadata)
        return extract_cog_metadata(path)
    except Exception:  # the add or the check of that raster reports it
        logger.debug("No raster header for %s", path, exc_info=True)
        return None


def is_same_fact(stored: object, fresh: object) -> bool:
    """Whether a stored grid value is the value of a header. A transform can be a 3x3 matrix."""
    if isinstance(stored, list) and isinstance(fresh, list):
        if len(stored) == _MATRIX_LEN and stored[_AFFINE_LEN:] == [0, 0, 1]:
            stored = stored[:_AFFINE_LEN]
        return len(stored) == len(fresh) and all(map(is_same_fact, stored, fresh))
    if isinstance(stored, (int, float)) and isinstance(fresh, (int, float)):
        return math.isclose(stored, fresh, rel_tol=1e-9, abs_tol=1e-12)
    return stored == fresh


def item_grid(header: COGMetadata) -> dict[str, Any]:
    """The grid fields that ``add`` writes on an item for its first raster."""
    from portolan_cli.stac import projection_properties

    return projection_properties(header) | {"raster:spatial_resolution": sum(header.resolution) / 2}


def unrotated_cell_size(header: COGMetadata) -> float:
    """The cell size as older releases wrote it, without the rotation of the raster."""
    if header.transform is None:
        return sum(header.resolution) / 2
    return (abs(header.transform[0]) + abs(header.transform[4])) / 2


def described_raster(
    headers: Mapping[str, COGMetadata], properties: Mapping[str, Any]
) -> COGMetadata | None:
    """The raster that the grid fields of an item describe, or None when they fit none."""
    transform = properties.get("proj:transform")
    size = properties.get("raster:spatial_resolution")

    def fits(header: COGMetadata, grid: Mapping[str, Any]) -> bool:
        if transform is not None:
            return is_same_fact(transform, grid.get("proj:transform"))
        sizes = (grid["raster:spatial_resolution"], unrotated_cell_size(header))
        return any(is_same_fact(size, value) for value in sizes)

    grids = [(header, item_grid(header)) for header in headers.values()]
    # Rasters can share a transform or a cell size, so the one that agrees on most fields wins.
    ranked = [
        (sum(is_same_fact(properties.get(name), grid.get(name)) for name in GRID_FIELDS), header)
        for header, grid in grids
        if fits(header, grid)
    ]
    return max(ranked, key=lambda pair: pair[0])[1] if ranked else None


def state_grids(
    assets: Mapping[str, dict[str, Any]],
    properties: Mapping[str, Any],
    files: DataFiles,
    first: COGMetadata | None,
) -> list[dict[str, Any]]:
    """State the grid of each data raster where it differs from the item. Return the changed assets.

    ``first`` is the raster that the item describes, or None when it describes no raster.
    """
    # An item value that is not in that header is from a person, and it holds for each asset.
    machine = {} if first is None else item_grid(first)
    names = [
        name
        for name in GRID_FIELDS
        if first is None or is_same_fact(properties.get(name), machine.get(name))
    ]
    return [
        assets[key]
        for key, header in files.headers.items()
        if key in assets and files.count > 1 and _state_grid(assets[key], properties, header, names)
    ]


def _state_grid(
    asset: dict[str, Any], properties: Mapping[str, Any], header: COGMetadata, names: list[str]
) -> bool:
    fresh = item_grid(header)
    if header.crs is None:
        fresh |= {
            "proj:bbox": list(header.bbox),
            "proj:shape": [header.height, header.width],
            **({"proj:transform": list(header.transform)} if header.transform else {}),
        }
    # Without a null, a raster would inherit a CRS that it does not have.
    fresh = dict.fromkeys(("proj:code", "proj:projjson")) | fresh
    before = {name: asset.pop(name) for name in GRID_FIELDS if name in asset}
    own = {
        name: fresh[name]
        for name in GRID_FIELDS
        if (name in names or name in before)
        and name in fresh
        and not is_same_fact(properties.get(name), fresh[name])
    }
    asset.update(own)
    return own != before


def declare_grid_extensions(extensions: object, assets: Iterable[Mapping[str, Any]]) -> list[str]:
    """The extensions of an item, with those of the grid fields that ``assets`` state."""
    from portolan_cli.stac import EXTENSION_URLS

    declared = list(extensions) if isinstance(extensions, list) else []
    prefixes = {key.partition(":")[0] for asset in assets for key in asset}
    for prefix, name in (("proj", "projection"), ("raster", "raster")):
        if prefix in prefixes and EXTENSION_URLS[name] not in declared:
            declared.append(EXTENSION_URLS[name])
    return declared


def raster_footprint(header: COGMetadata) -> list[float] | None:
    """The WGS84 bbox of a raster, or None when it has no CRS or its CRS gives none."""
    if header.crs is None:
        # The numbers can be pixels. A guess that they are degrees must not widen a bbox.
        return None
    try:
        return list(transform_bbox_to_wgs84(header.bbox, header.crs, cell_size=header.resolution))
    except Exception as exc:  # the raster's own add or check reports the CRS
        logger.debug("No footprint for a raster: %s", exc)
        return None


def covering_bbox(boxes: Iterable[Sequence[float] | None]) -> list[float] | None:
    """The bbox that holds each of ``boxes``. West > east when one of them crosses ±180."""
    import numpy as np

    valid = [to_2d_bbox(box) for box in filter_valid_bboxes([list(b) for b in boxes if b]).valid]
    if not any(is_antimeridian_crossing(box) for box in valid):
        return compute_bbox_union(valid).bbox
    wests, souths, easts, norths = np.array(valid).T
    widths = np.where(easts < wests, easts - wests + 360.0, easts - wests)
    west, east = shortest_range(np.mod(wests, 360.0), widths)
    return [west, float(souths.min()), east, float(norths.max())]


def shift_notice(rasters: Mapping[Path, COGMetadata]) -> str | None:
    """What a run says about rasters with longitudes outside -180 to 180. None when it has none."""
    past = {
        path: header
        for path, header in rasters.items()
        if has_longitudes_outside_180(header.bbox, header.crs, header.resolution)
    }
    if not past:
        return None
    path, header = next(iter(past.items()))
    count = "1 raster has" if len(past) == 1 else f"{len(past)} rasters have"
    return (
        f"{count} longitudes outside -180 to 180, for example {path.name}. Portolan keeps the "
        "pixels and records the bbox from -180 to 180. Some web maps, such as those on rio-tiler, "
        f"draw only the part inside that range. {_shift_advice(path, header)}"
    )


def _shown(path: Path) -> str:
    """The path that a command in the working directory needs."""
    return (path.relative_to(Path.cwd()) if path.is_relative_to(Path.cwd()) else path).as_posix()


def _turn_command(header: COGMetadata, turns: float, names: list[str]) -> str:
    """The command that moves a grid by whole turns and keeps the order of its rows."""
    west, south, east, north = header.bbox
    rows_run_north = header.transform is not None and header.transform[4] > 0
    top, bottom = (south, north) if rows_run_north else (north, south)
    edges = " ".join(f"{value:.12g}" for value in (west - turns, top, east - turns, bottom))
    return f"gdal_translate -a_ullr {edges} {shlex.join(names)}"


def _shift_advice(path: Path, header: COGMetadata) -> str:
    """The command that writes a copy between -180 and 180, and whether the copy is exact."""
    west, south, east, north = header.bbox
    cell = header.resolution[0]
    result = "Each value stays the same."
    turns = _TURN * ((west - LON_MIN + 1e-6) // _TURN)
    commands = []
    source, target = _shown(path), _shown(path.with_stem(f"{path.stem}-shifted"))
    is_inside = east - turns <= LON_MAX + 1e-6
    if turns and east > LON_MAX + _TURN + 1e-6:
        # gdalwarp moves a longitude by one turn only, and it drops the rest without an error.
        moved = target if is_inside else _shown(path.with_stem(f"{path.stem}-moved"))
        commands.append(_turn_command(header, turns, [source, moved]))
        source, west, east, turns = moved, west - turns, east - turns, 0.0
        if is_inside:
            return f"To shift a copy, run: {commands[0]} ({result})"
    if is_inside:
        west, east = west - turns, east - turns
    elif east - west >= _TURN - 1e-6:
        # Move by whole cells, so that no value changes place inside its cell.
        shift = math.ceil((west - LON_MIN) / cell - 1e-3) * cell
        if east - west >= _TURN + cell / 2:
            result = "Each value stays the same, but the first and last meridian become one."
        west, east = west - shift, east - shift
    else:
        cells = (LON_MAX - (west - turns)) / cell
        if not math.isclose(cells, round(cells), abs_tol=1e-3):
            result = "180 degrees is inside a cell, so values move by up to half a cell."
        if header.nodata is None:
            result += " Empty cells become 0, because the file has no nodata value."
        west, east = LON_MIN, LON_MAX
    extent = " ".join(f"{value:.12g}" for value in (west, south, east, north))
    commands.append(f"gdalwarp -te {extent} {shlex.join([source, target])}")
    return f"To shift a copy, run: {' && '.join(commands)} ({result})"


def is_box_of(geometry: object, bbox: Sequence[float]) -> bool:
    """Whether a geometry is the box of ``bbox``. Older releases drew it clockwise and did not cut it."""
    if not isinstance(geometry, dict):
        return False
    if geometry == bbox_geometry(bbox):
        return True
    rings = geometry.get("coordinates")
    west, south, east, north = bbox
    corners = [[west, south], [east, south], [east, north], [west, north]]
    return (
        geometry.get("type") == "Polygon"
        and isinstance(rings, list)
        and len(rings) == 1
        and rings[0] in ([*corners, corners[0]], [corners[0], *corners[:0:-1], corners[0]])
    )


def lost_a_turn(box: Sequence[Any], header: COGMetadata, footprint: Sequence[float]) -> bool:
    """Whether a bbox is what older releases wrote for a grid of the whole globe: 0 to 0 for 0 to 360."""
    if list(footprint[::2]) != [LON_MIN, LON_MAX]:
        return False
    if not is_about([LON_MIN, *box[1:2], LON_MAX, *box[3:]], footprint):
        return False
    # A grid with an extra cell kept the width of that cell.
    rest = header.bbox[2] - header.bbox[0] - _TURN
    west, east = box[0], box[2]
    is_numeric = isinstance(west, (int, float)) and isinstance(east, (int, float))
    return is_numeric and math.isclose(math.remainder(east - west - rest, _TURN), 0.0, abs_tol=1e-3)


def is_about(box: object, other: Sequence[float]) -> bool:
    """Whether two bboxes agree within 1% of their size, as two releases can compute them."""
    west, south, east, north = other
    slack = 1e-6 + 0.01 * max(abs(east - west), abs(north - south))
    return (
        isinstance(box, list)
        and len(box) == len(other)
        and all(
            isinstance(value, (int, float)) and math.isclose(value, expected, abs_tol=slack)
            for value, expected in zip(box, other, strict=True)
        )
    )
