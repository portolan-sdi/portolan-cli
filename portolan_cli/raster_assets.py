"""The grid and the footprint of an item that holds several rasters."""

from __future__ import annotations

import logging
import math
import shlex
from typing import TYPE_CHECKING, Any

from portolan_cli.crs import has_longitudes_past_180, shortest_range, transform_bbox_to_wgs84
from portolan_core.bbox import (
    LON_MAX,
    LON_MIN,
    compute_bbox_union,
    crossing_bbox_geometry,
    filter_valid_bboxes,
    is_antimeridian_crossing,
    to_2d_bbox,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from pathlib import Path

    from portolan_cli.metadata.cog import COGMetadata

logger = logging.getLogger(__name__)

_TURN = 360.0

RASTER_SUFFIXES = (".tif", ".tiff")

#: The fields that place a raster. An asset inherits each one from its item.
GRID_FIELDS = (
    "proj:code",
    "proj:projjson",
    "proj:bbox",
    "proj:shape",
    "proj:transform",
    "raster:spatial_resolution",
)


def has_own_grid(asset: Mapping[str, Any]) -> bool:
    """Whether an asset states a grid field of its own."""
    return any(name in asset for name in GRID_FIELDS)


def set_asset_grid(
    asset: dict[str, Any], properties: Mapping[str, Any], header: COGMetadata
) -> bool:
    """State on an asset each grid field that differs from its item. Report a change."""
    from portolan_cli.stac import projection_properties

    fields = projection_properties(header) or {
        # Without a null, the raster would inherit a CRS that it does not have.
        "proj:code": None,
        "proj:bbox": list(header.bbox),
        "proj:shape": [header.height, header.width],
        **({"proj:transform": list(header.transform)} if header.transform else {}),
    }
    fields["raster:spatial_resolution"] = sum(header.resolution) / 2
    before = {name: asset.pop(name) for name in GRID_FIELDS if name in asset}
    own = {name: value for name, value in fields.items() if properties.get(name) != value}
    asset.update(own)
    return own != before


def declare_grid_extensions(extensions: list[str], assets: Iterable[Mapping[str, Any]]) -> None:
    """Declare the extension of each grid field that an asset states."""
    from portolan_cli.stac import EXTENSION_URLS

    prefixes = {key.partition(":")[0] for asset in assets for key in asset}
    for prefix, name in (("proj", "projection"), ("raster", "raster")):
        if prefix in prefixes and EXTENSION_URLS[name] not in extensions:
            extensions.append(EXTENSION_URLS[name])


def raster_footprint(header: COGMetadata) -> list[float] | None:
    """The WGS84 bbox of a raster, or None when its CRS gives none."""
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
    """What a run says about rasters with longitudes past 180 degrees. None when it has none."""
    past = {
        path: header
        for path, header in rasters.items()
        if has_longitudes_past_180(header.bbox, header.crs)
    }
    if not past:
        return None
    path, header = next(iter(past.items()))
    count = "1 raster has" if len(past) == 1 else f"{len(past)} rasters have"
    return (
        f"{count} longitudes past 180 degrees, for example {path.name}. Portolan keeps the pixels "
        "and records the bbox from -180 to 180. Some web maps, such as those on rio-tiler, draw "
        f"only the part below 180 degrees. {_shift_advice(path, header)}"
    )


def _shift_advice(path: Path, header: COGMetadata) -> str:
    """The command that writes a copy between -180 and 180, and whether the copy is exact."""
    west, south, east, north = header.bbox
    cell = header.resolution[0]
    result = "Each value stays the same."
    if west >= LON_MAX:
        west, east = west - _TURN, east - _TURN
    elif east - west >= _TURN - 1e-6:
        # Move by whole cells, so that no value changes place inside its cell.
        moved = math.ceil((west - LON_MIN) / cell - 1e-3) * cell
        if east - west >= _TURN + cell / 2:
            result = "Each value stays the same, but the first and last meridian become one."
        west, east = west - moved, east - moved
    else:
        cells = (LON_MAX - west) / cell
        if not math.isclose(cells, round(cells), abs_tol=1e-3):
            result = "180 degrees is inside a cell, so values move by up to half a cell."
        if header.nodata is None:
            result += " Empty cells become 0, because the file has no nodata value."
        west, east = LON_MIN, LON_MAX
    extent = " ".join(f"{value:.12g}" for value in (west, south, east, north))
    names = shlex.join([path.name, f"{path.stem}-shifted{path.suffix}"])
    command = f"gdalwarp -te {extent} {names}"
    return f"To shift a copy, run: {command} ({result})"


def is_box_of(geometry: object, bbox: Sequence[float]) -> bool:
    """Whether a geometry is the box of ``bbox``, cut at the antimeridian or not."""
    if not isinstance(geometry, dict):
        return False
    if is_antimeridian_crossing(list(bbox)) and geometry == crossing_bbox_geometry(bbox):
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
