"""CRS transformation utilities."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import lru_cache
from typing import TYPE_CHECKING, Any

from pyproj import CRS, Transformer
from pyproj.exceptions import CRSError

from portolan_core.errors import CRSMismatchError, CRSTransformError
from portolan_core.trace import count

if TYPE_CHECKING:
    from pathlib import Path
from portolan_core.bbox import (
    LAT_MAX,
    LAT_MIN,
    LON_MAX,
    LON_MIN,
    MAX_SANE_COORD,
    WGS84_EDGE_TOLERANCE,
    snap_to_wgs84_range,
)

_WGS84_EPSG = 4326

logger = logging.getLogger(__name__)


@dataclass
class CRSMismatchWarning:
    """Warning about CRS mismatch between declared CRS and actual coordinates."""

    declared_crs: str
    likely_actual_crs: str
    message: str
    bbox: tuple[float, float, float, float]


# WGS84 CRS (cached for reuse)
WGS84 = CRS.from_epsg(4326)

# Points per edge of a bbox. A segment of 30 km bows by less than 0.001 degrees.
EDGE_SAMPLE_POINTS = 300

# A global grid may hold one extra cell at an edge and be half a cell off (pixel-centre registration).
_GRID_OVERSHOOT_CELLS = 1.5

# A larger cell is in metres or feet, so its size is no tolerance in degrees.
_MAX_CELL_DEGREES = 5.0

# Grid lines per axis that sample a bbox which leaves the domain of its projection.
_DOMAIN_SAMPLES = 65

# Halving steps that find the domain edge between two samples: 2**-30 of the spacing.
_DOMAIN_EDGE_STEPS = 30

# A round trip further off than this share of the bbox means the point is outside the domain.
_ROUND_TRIP_SHARE = 1e-3

# The least round trip tolerance, in CRS units. PROJ itself is off by up to 2 mm.
_ROUND_TRIP_FLOOR = 1e-2

# PROJ iterates to a Mollweide pole, which spreads the meridians of one point by about 100 metres.
_POLE_POINT_SPREAD = 1000.0

# The length of one degree of latitude, about.
_METRES_PER_DEGREE = 111_000.0

# A segment that turns further than this in degrees went the short way over the antimeridian.
_HALF_TURN = 180.0

_FULL_TURN = 2 * _HALF_TURN

# A bbox at least this wide in degrees holds every meridian of its CRS.
_WHOLE_TURN = _FULL_TURN - WGS84_EDGE_TOLERANCE


def describe_crs(crs: str | dict[str, Any] | None) -> str:
    """Return a short label for a CRS, for use in a message."""
    if crs is None:
        return "no CRS"
    if isinstance(crs, dict):
        name = crs.get("name")
        if isinstance(name, str) and name:
            return name
        return "a PROJJSON CRS"
    return str(crs)


def transform_bbox_to_wgs84(
    bbox: tuple[float, float, float, float],
    source_crs: str | dict[str, Any] | None,
    *,
    allow_guess: bool = False,
    cell_size: tuple[float, float] | None = None,
) -> tuple[float, float, float, float]:
    """Transform bbox from source CRS to WGS84 with antimeridian handling.

    ``cell_size`` is the raster pixel size. A global grid in degrees may pass ±180 or ±90 by that much.
    """
    # Validate input bbox for inf/nan
    import math

    if not all(math.isfinite(c) for c in bbox):
        raise ValueError(f"Input bbox contains non-finite values (inf/nan): {bbox}")

    if source_crs is None:
        # No CRS means assume WGS84, but out-of-range coordinates disprove it: fail fast.
        return _wgs84_range(bbox, "no CRS (assumed WGS84)", cell_size, allow_guess)

    label = describe_crs(source_crs)

    # An unreadable CRS or failed transform must not pass the bbox off as WGS84.
    try:
        src_crs = CRS.from_user_input(source_crs)
    except (CRSError, TypeError) as e:
        # CRS.from_user_input can raise TypeError for invalid input types
        raise CRSTransformError(label, str(e)) from e

    # Check if already WGS84
    if _is_wgs84(src_crs):
        return _wgs84_range(bbox, label, cell_size, allow_guess)

    # Check for CRS mismatch BEFORE attempting transformation
    # This catches the common bug where data is WGS84 but labeled as a projected CRS
    mismatch = validate_bbox_crs(bbox, source_crs)
    if mismatch:
        if allow_guess:
            logger.warning(
                "CRS mismatch detected: %s declares %s but coordinates %s appear to be WGS84. "
                "Returning bbox unchanged (treating as WGS84).",
                label,
                label,
                bbox,
            )
            return bbox
        raise CRSMismatchError(
            source_crs=label,
            bbox=bbox,
            likely_actual_crs=mismatch.likely_actual_crs,
        )

    # The longitudes of a rotated-pole grid are not from Greenwich, so any turn is valid.
    if _is_in_degrees(src_crs) and not src_crs.is_derived:
        bbox = _snapped_degrees(bbox, cell_size)
        if not _is_on_the_globe(bbox, _overshoot(cell_size)[0]):
            _reject_non_wgs84_magnitudes(bbox, label, allow_guess)
        else:
            bbox = _from_180(bbox)

    # Transform bbox to WGS84 polygon and compute RFC 7946 compliant bbox
    try:
        return _snapped(_transform_and_compute_bbox(bbox, src_crs))
    except Exception as e:
        # Catch transformation errors (e.g., coordinates outside projection bounds)
        raise CRSTransformError(label, str(e)) from e


def _is_in_degrees(crs: CRS) -> bool:
    return bool(crs.is_geographic and crs.axis_info[0].unit_name == "degree")


def _overshoot(cell_size: tuple[float, float] | None) -> tuple[float, float]:
    """How far in degrees a grid of the whole globe can pass its limits, in x and in y."""
    exact = WGS84_EDGE_TOLERANCE
    if cell_size is None or not all(0 < cell <= _MAX_CELL_DEGREES for cell in cell_size):
        return (exact, exact)
    lon, lat = (max(exact, _GRID_OVERSHOOT_CELLS * cell) for cell in cell_size)
    return (lon, lat)


def _is_on_the_globe(bbox: tuple[float, float, float, float], overshoot: float) -> bool:
    """Whether a bbox in degrees can be on the globe: at most one turn, from -360 to 720."""
    west, south, east, north = bbox
    return (
        LAT_MIN <= south <= LAT_MAX
        and LAT_MIN <= north <= LAT_MAX
        and west >= -_FULL_TURN - overshoot
        and east <= 2 * _FULL_TURN + overshoot
        and 0 <= east - west <= _FULL_TURN + overshoot
    )


def _snapped_degrees(
    bbox: tuple[float, float, float, float], cell_size: tuple[float, float] | None
) -> tuple[float, float, float, float]:
    """Pull a grid of the globe onto its limits. A whole turn runs from -180 to 180."""
    west, east = bbox[0], bbox[2]
    snapped = _snapped(bbox, _edge_tolerance(bbox, cell_size))
    whole = (west, snapped[1], east, snapped[3])
    if east - west >= _WHOLE_TURN and _is_on_the_globe(whole, _overshoot(cell_size)[0]):
        return (LON_MIN, snapped[1], LON_MAX, snapped[3])
    return snapped


def _from_180(bbox: tuple[float, float, float, float]) -> tuple[float, float, float, float]:
    """Move a bbox by whole turns, so that it starts between -180 and 180."""
    west, south, east, north = bbox
    if west >= LON_MIN and east <= LON_MAX:
        return bbox
    moved = _FULL_TURN * ((west - LON_MIN + WGS84_EDGE_TOLERANCE) // _FULL_TURN)
    return (max(west - moved, LON_MIN), south, east - moved, north)


def _wgs84_range(
    bbox: tuple[float, float, float, float],
    declared: str,
    cell_size: tuple[float, float] | None,
    allow_guess: bool,
) -> tuple[float, float, float, float]:
    """Bring a bbox in WGS84 degrees into ±180 and ±90. West > east crosses the antimeridian."""
    bbox = _snapped_degrees(bbox, cell_size)
    if not _is_on_the_globe(bbox, _overshoot(cell_size)[0]):
        _reject_non_wgs84_magnitudes(bbox, declared, allow_guess)
        return bbox
    west, south, east, north = _from_180(bbox)
    return (west, south, _snap_east(east), north)


def _snap_east(east: float) -> float:
    """Wrap an east edge past 180 degrees, but not one that a rounding error put there."""
    if east > LON_MAX + WGS84_EDGE_TOLERANCE:
        return east - _FULL_TURN
    return min(east, LON_MAX)


def has_longitudes_outside_180(
    bbox: tuple[float, float, float, float],
    crs: str | dict[str, Any] | None,
    cell_size: tuple[float, float],
) -> bool:
    """Whether a raster holds longitudes below -180 or above 180, as a 0 to 360 grid does."""
    west, east, exact = bbox[0], bbox[2], WGS84_EDGE_TOLERANCE
    # A grid of the whole globe can pass its limits by a part of a cell.
    slack = _overshoot(cell_size)[0] if east - west >= _WHOLE_TURN else exact
    is_past_east = west > LON_MIN + exact and east > LON_MAX + exact
    if not is_past_east and west >= LON_MIN - slack:
        return False
    try:
        parsed = WGS84 if crs is None else CRS.from_user_input(crs)
    except (CRSError, TypeError):
        return False
    return _is_in_degrees(parsed) and not parsed.is_derived


def _edge_tolerance(
    bbox: tuple[float, float, float, float], cell_size: tuple[float, float] | None
) -> tuple[float, float]:
    """How far in degrees a bbox may pass a WGS84 bound: about one cell, for a global grid."""
    exact = WGS84_EDGE_TOLERANCE
    lon, lat = _overshoot(cell_size)
    west, south, east, north = bbox
    # A local grid past a bound holds data there or has the wrong CRS, so it gets no tolerance.
    all_lon = abs(west - LON_MIN) <= lon and abs(east - LON_MAX) <= lon
    all_lat = abs(south - LAT_MIN) <= lat and abs(north - LAT_MAX) <= lat
    whole_turn = abs(east - west - _FULL_TURN) <= lon
    return (lon if all_lon else exact, lat if all_lon or whole_turn or all_lat else exact)


def _snapped(
    bbox: tuple[float, float, float, float],
    tolerance: tuple[float, float] = (WGS84_EDGE_TOLERANCE, WGS84_EDGE_TOLERANCE),
) -> tuple[float, float, float, float]:
    """Pull a coordinate just past a WGS84 bound back onto it."""
    west, south, east, north = snap_to_wgs84_range(list(bbox), tolerance)
    return (west, south, east, north)


def _reject_non_wgs84_magnitudes(
    bbox: tuple[float, float, float, float],
    declared: str,
    allow_guess: bool,
) -> None:
    """Fail fast when a snapped bbox treated as WGS84 is outside lon/lat range."""
    if is_likely_wgs84_bbox(bbox):
        return
    # Infinite sentinels are not projected coordinates; leave them to invalid-bbox filtering.
    if any(abs(c) > MAX_SANE_COORD for c in bbox):
        return
    if allow_guess:
        logger.warning(
            "Bbox %s treated as WGS84 (%s) but coordinates exceed lon/lat range; "
            "passing through unchanged.",
            bbox,
            declared,
        )
        return
    raise CRSMismatchError(
        source_crs=declared,
        bbox=bbox,
        likely_actual_crs="a projected CRS (values exceed lon/lat range)",
    )


def _is_wgs84(crs: CRS) -> bool:
    """Check if a CRS is WGS84 (EPSG:4326 or CRS84)."""
    epsg = crs.to_epsg()
    if epsg == _WGS84_EPSG:
        return True

    # Check for CRS84 by name (pyproj recognizes it)
    crs_name = crs.name.lower() if crs.name else ""
    # Verify it's actually a geographic CRS (not just a name match)
    if ("crs84" in crs_name or "wgs 84" in crs_name or "wgs84" in crs_name) and crs.is_geographic:
        return True

    # Also check by comparing CRS objects (handles WKT inputs)
    return crs.equals(WGS84)


def _transform_and_compute_bbox(
    bbox: tuple[float, float, float, float],
    src_crs: CRS,
) -> tuple[float, float, float, float]:
    """Transform bbox and compute RFC 7946 compliant WGS84 bbox."""
    import numpy as np

    # Create transformer (always_xy ensures lon/lat order)
    transformer = Transformer.from_crs(src_crs, WGS84, always_xy=True)

    poles = _pole_points(transformer, bbox, src_crs.is_geographic)
    places = [place for _pole, _is_inside, place in poles]
    ring = _edge_points(bbox, places)
    start, end = ring, np.roll(ring, -1, axis=1)

    domain = _ProjectionDomain.of(src_crs, max(bbox[2] - bbox[0], bbox[3] - bbox[1]))
    if domain is not None and not domain.contains(ring[0], ring[1]).all():
        start, end = _segments_in_domain(bbox, domain, places)

    # The rows are the start and end of each segment.
    lon, lat = transformer.transform(np.stack([start[0], end[0]]), np.stack([start[1], end[1]]))
    if not (np.isfinite(lon).all() and np.isfinite(lat).all()):
        raise ValueError(f"part of {bbox} has no longitude and latitude")
    if np.abs(lat).max() > LAT_MAX + WGS84_EDGE_TOLERANCE:
        raise ValueError(f"part of {bbox} lies past a pole")
    # Between two geographic CRSes, the transform can keep a longitude past ±180.
    wrapped = np.mod(lon + _HALF_TURN, _FULL_TURN) - _HALF_TURN
    lon = np.where(np.abs(lon) > LON_MAX, wrapped, lon)

    south, north = float(lat.min()), float(lat.max())
    holds_a_pole = False
    for pole, is_inside, _place in poles:
        if is_inside:
            holds_a_pole = True
            south, north = min(south, pole), max(north, pole)
        # A pole has no longitude of its own, so it takes the one at the other end.
        at_pole = np.abs(lat - pole) <= WGS84_EDGE_TOLERANCE
        lon = np.where(at_pole, lon[::-1], lon)
        if not at_pole.all():
            # A segment with both ends at a pole has no longitude at all.
            lon, lat = lon[:, ~at_pole.all(axis=0)], lat[:, ~at_pole.all(axis=0)]
    # Every meridian meets at a pole.
    west, east = (LON_MIN, LON_MAX) if holds_a_pole else _longitude_range(lon[0], lon[1])
    return (west, south, east, north)


def _axes(
    bbox: tuple[float, float, float, float], samples: int, poles: list[tuple[float, float]]
) -> tuple[Any, Any]:
    """Sample x and y over ``bbox``, and at the values that are closest to each pole."""
    import numpy as np

    xs, ys = (
        np.unique(np.clip([*np.linspace(low, high, samples), *(p[i] for p in poles)], low, high))
        for i, (low, high) in enumerate(((bbox[0], bbox[2]), (bbox[1], bbox[3])))
    )
    return xs, ys


def _edge_points(bbox: tuple[float, float, float, float], poles: list[tuple[float, float]]) -> Any:
    """Points along the four edges, counterclockwise, each corner once."""
    import numpy as np

    xs, ys = _axes(bbox, EDGE_SAMPLE_POINTS, poles)
    ring = np.stack(
        [
            np.concatenate([xs, np.full_like(ys, xs[-1]), xs[::-1], np.full_like(ys, xs[0])]),
            np.concatenate([np.full_like(xs, ys[0]), ys, np.full_like(xs, ys[-1]), ys[::-1]]),
        ]
    )
    repeated = (ring == np.roll(ring, 1, axis=1)).all(axis=0)
    # Every point repeats when the bbox is a point.
    return ring[:, :1] if repeated.all() else ring[:, ~repeated]


@dataclass(frozen=True)
class _ProjectionDomain:
    """The points that a projection maps to the globe and back to themselves."""

    transformer: Transformer
    tolerance: float
    repeats: bool

    @classmethod
    def of(cls, crs: CRS, extent: float) -> _ProjectionDomain | None:
        """The domain of a projected CRS, for a bbox ``extent`` wide. None for any other CRS."""
        projection = _projection_of(crs)
        return (
            None
            if projection is None
            else cls(
                projection[0], max(_ROUND_TRIP_FLOOR, _ROUND_TRIP_SHARE * extent), projection[1]
            )
        )

    def contains(self, xs: Any, ys: Any) -> Any:
        """Flag each point that is in the domain."""
        import numpy as np

        xs, ys = np.asarray(xs, dtype=float), np.asarray(ys, dtype=float)
        lon, lat = self.transformer.transform(xs, ys)
        back_x, back_y = self.transformer.transform(lon, lat, direction="INVERSE")
        finite = np.isfinite(back_x) & np.isfinite(back_y) & np.isfinite(lon) & np.isfinite(lat)
        with np.errstate(invalid="ignore"):
            same_y = finite & (np.abs(back_y - ys) <= self.tolerance)
            return same_y & (self.repeats | (np.abs(back_x - xs) <= self.tolerance))


@lru_cache(maxsize=32)
def _projection_of(crs: CRS) -> tuple[Transformer, bool] | None:
    """The transformer to a projected CRS's own datum, and whether the CRS repeats the globe."""
    projected = crs.source_crs if crs.is_bound and crs.source_crs is not None else crs
    geodetic = projected.geodetic_crs
    if not projected.is_projected or geodetic is None:
        return None
    # Not WGS84, because PROJ can pick another datum shift for the way back.
    transformer = Transformer.from_crs(projected, geodetic, always_xy=True)
    return transformer, _repeats_the_globe(transformer)


def _repeats_the_globe(transformer: Transformer) -> bool:
    """Whether a projection is cylindrical: each parallel is as wide as the equator."""
    import numpy as np

    lon = np.linspace(LON_MIN, LON_MAX, 73)
    widths = []
    for parallel in (0.0, 45.0):
        x, _ = transformer.transform(lon, np.full_like(lon, parallel), direction="INVERSE")
        if not np.isfinite(x).all():
            return False
        widths.append(float(np.ptp(x)))
    return abs(widths[0] - widths[1]) <= 1e-6 * widths[0]


def _segments_in_domain(
    bbox: tuple[float, float, float, float],
    domain: _ProjectionDomain,
    poles: list[tuple[float, float]],
) -> tuple[Any, Any]:
    """Segments over the part of ``bbox`` that lies in the domain of its projection."""
    import numpy as np

    grid = np.stack(np.meshgrid(*_axes(bbox, _DOMAIN_SAMPLES, poles)))
    inside = domain.contains(grid[0], grid[1])
    if not inside.any():
        raise ValueError(f"every point of {bbox} is outside the domain of the projection")
    return _segments_inside(grid, inside, domain)


def _pole_points(
    transformer: Transformer, bbox: tuple[float, float, float, float], in_degrees: bool
) -> list[tuple[float, bool, tuple[float, float]]]:
    """Each pole that a CRS draws as a point, whether ``bbox`` holds it, and the point."""
    import numpy as np

    lon = np.array([-90.0, 0.0, 90.0, 180.0])
    found = []
    limit = _POLE_POINT_SPREAD / _METRES_PER_DEGREE if in_degrees else _POLE_POINT_SPREAD
    for pole in (LAT_MIN, LAT_MAX):
        x, y = transformer.transform(lon, np.full_like(lon, pole), direction="INVERSE")
        if in_degrees:
            # One pole can come back as both -180 and 180.
            x = x[0] + np.mod(x - x[0] + _HALF_TURN, _FULL_TURN) - _HALF_TURN
            # A rotated grid can count its longitudes from 0 to 360.
            x += _FULL_TURN * np.round(((bbox[0] + bbox[2]) / 2 - x.mean()) / _FULL_TURN)
        finite = np.isfinite(x).all() and np.isfinite(y).all()
        if finite and max(np.ptp(x), np.ptp(y)) < limit:
            place = (float(x.mean()), float(y.mean()))
            found.append((pole, _holds_pole(bbox, x, place[1], in_degrees), place))
    return found


def _holds_pole(
    bbox: tuple[float, float, float, float], xs: Any, y: float, in_degrees: bool
) -> bool:
    """Whether a pole drawn at ``xs`` and ``y`` is inside ``bbox``, clear of its side edges."""
    minx, miny, maxx, maxy = bbox
    x, spread = float(xs.mean()), float(xs.max() - xs.min())
    if in_degrees and maxx - minx >= _WHOLE_TURN:
        return miny < y < maxy
    return minx + spread < x < maxx - spread and miny < y < maxy


def _segments_inside(grid: Any, inside: Any, domain: _ProjectionDomain) -> tuple[Any, Any]:
    """Join each pair of neighbour samples, cut at the domain edge when one is outside."""
    import numpy as np

    whole, cut = [], []
    for near, far in ((np.s_[:, :-1], np.s_[:, 1:]), (np.s_[:-1, :], np.s_[1:, :])):
        both = inside[near] & inside[far]
        whole.append((grid[:, *near][:, both], grid[:, *far][:, both]))
        for a, b in ((near, far), (far, near)):
            leaves = inside[a] & ~inside[b]
            cut.append((grid[:, *a][:, leaves], grid[:, *b][:, leaves]))
    start, outer = (np.concatenate(side, axis=1) for side in zip(*cut, strict=True))
    end = start
    for _ in range(_DOMAIN_EDGE_STEPS):
        middle = (end + outer) / 2
        held = domain.contains(middle[0], middle[1])
        end, outer = np.where(held, middle, end), np.where(held, outer, middle)
    whole.append((start, end))
    first, last = (np.concatenate(side, axis=1) for side in zip(*whole, strict=True))
    return first, last


def _longitude_range(start: Any, end: Any) -> tuple[float, float]:
    """The shortest west-to-east range that holds every segment. West > east crosses ±180."""
    import numpy as np

    if (np.abs(end - start) <= _HALF_TURN).all():
        # No segment crosses ±180.
        west = float(min(start.min(), end.min()))
        east = float(max(start.max(), end.max()))
    else:
        turn = np.mod(end - start + _HALF_TURN, _FULL_TURN) - _HALF_TURN
        lows = np.mod(np.where(turn < 0, end, start), _FULL_TURN)
        west, east = shortest_range(lows, np.abs(turn))
    # The transform and the bisection stop a rounding error away from the antimeridian.
    if abs(west - LON_MIN) <= WGS84_EDGE_TOLERANCE:
        west = LON_MIN
    if abs(east - LON_MAX) <= WGS84_EDGE_TOLERANCE:
        east = LON_MAX
    return (west, east)


def shortest_range(lows: Any, widths: Any) -> tuple[float, float]:
    """The shortest west-to-east range over spans that start at ``lows``, from 0 to 360."""
    import numpy as np

    order = np.argsort(lows)
    lows, highs = lows[order], (lows + widths)[order]
    # The last span can pass 360 and cover the first ones again.
    reach = np.maximum.accumulate(np.maximum(highs, highs.max() - _FULL_TURN))
    gaps = np.append(lows[1:], lows[0] + _FULL_TURN) - reach
    widest = int(gaps.argmax())
    if gaps[widest] <= WGS84_EDGE_TOLERANCE:
        return (LON_MIN, LON_MAX)
    west, east = float(lows[(widest + 1) % lows.size]), float(reach[widest])
    if west >= LON_MAX - WGS84_EDGE_TOLERANCE:
        west -= _FULL_TURN
    if east > LON_MAX + WGS84_EDGE_TOLERANCE:
        east -= _FULL_TURN
    return (west, east)


def validate_bbox_crs(
    bbox: tuple[float, float, float, float],
    crs: str | dict[str, Any] | None,
) -> CRSMismatchWarning | None:
    """Validate that bbox coordinates match declared CRS."""
    # No CRS declared = assumed WGS84, no validation needed
    if crs is None:
        return None

    # Check if CRS is WGS84 or another geographic CRS (no mismatch possible)
    try:
        parsed_crs = CRS.from_user_input(crs)
        if _is_wgs84(parsed_crs):
            return None
        # Geographic CRSes like ETRS89 (EPSG:4258) naturally have coordinates
        # in the same lon/lat range as WGS84 — not a mismatch.
        if parsed_crs.is_geographic:
            return None
    except (CRSError, TypeError):
        # Invalid CRS, can't validate
        return None

    # CRS is projected - check if coordinates look like WGS84
    if is_likely_wgs84_bbox(bbox):
        label = describe_crs(crs)
        return CRSMismatchWarning(
            declared_crs=label,
            likely_actual_crs="EPSG:4326",
            message=(
                f"CRS mismatch detected: file declares {label} but coordinates "
                f"({bbox[0]:.2f}, {bbox[1]:.2f}, {bbox[2]:.2f}, {bbox[3]:.2f}) "
                "appear to be WGS84 (EPSG:4326). This often happens when ArcGIS "
                "services return WGS84 data but declare the original projection."
            ),
            bbox=bbox,
        )

    # No mismatch detected
    return None


def is_likely_wgs84_bbox(bbox: tuple[float, float, float, float]) -> bool:
    """Detect if bbox coordinates look like WGS84 (lon/lat)."""
    minx, miny, maxx, maxy = bbox

    # Check latitude bounds (y coordinates must be -90 to 90)
    if not (LAT_MIN <= miny <= LAT_MAX and LAT_MIN <= maxy <= LAT_MAX):
        return False

    # Check longitude bounds (x coordinates must be -180 to 180)
    # Note: for antimeridian crossing, minx > maxx is valid
    return LON_MIN <= minx <= LON_MAX and LON_MIN <= maxx <= LON_MAX


@dataclass
class _MeasuredBounds:
    """Running WGS84 bounds, with longitude tracked in two frames."""

    minx: float = float("inf")
    miny: float = float("inf")
    maxx: float = float("-inf")
    maxy: float = float("-inf")
    min_shifted: float = float("inf")
    max_shifted: float = float("-inf")

    def update(self, lon: Any, lat: Any, *, np: Any) -> None:
        self.minx, self.maxx = min(self.minx, float(lon.min())), max(self.maxx, float(lon.max()))
        self.miny, self.maxy = min(self.miny, float(lat.min())), max(self.maxy, float(lat.max()))
        shifted = np.where(lon < 0.0, lon + 360.0, lon)
        self.min_shifted = min(self.min_shifted, float(shifted.min()))
        self.max_shifted = max(self.max_shifted, float(shifted.max()))

    def is_finite(self, math: Any) -> bool:
        return all(math.isfinite(v) for v in (self.minx, self.miny, self.maxx, self.maxy))

    def plain_span(self) -> float:
        return self.maxx - self.minx

    def shifted_span(self) -> float:
        return self.max_shifted - self.min_shifted


def measure_wgs84_bbox(
    data_path: Path,
    geometry_column: str,
    source_crs: str | dict[str, Any] | None,
) -> tuple[float, float, float, float] | None:
    """Measure a GeoParquet's WGS84 extent from its geometry, not its bbox."""
    if not source_crs:
        return None
    try:
        src = CRS.from_user_input(source_crs)
    except (CRSError, TypeError):
        logger.debug("Cannot measure bbox: unresolvable CRS %s", describe_crs(source_crs))
        return None
    if _is_wgs84(src):
        return None  # stored coordinates are already WGS84; nothing to measure

    files = sorted(data_path.rglob("*.parquet")) if data_path.is_dir() else [data_path]
    if not files:
        return None

    bounds = _stream_wgs84_bounds(files, geometry_column, src, data_path)
    if bounds is None:
        return None
    return _snapped(_bbox_from_bounds(bounds))


def _stream_wgs84_bounds(
    files: list[Path],
    geometry_column: str,
    src: CRS,
    data_path: Path,
) -> _MeasuredBounds | None:
    """Accumulate WGS84 bounds over the geometry column, one row group at a time."""
    try:
        import math

        import numpy as np
        import pyarrow.parquet as pq
        import shapely
    except ImportError:  # pragma: no cover - shapely/pyarrow are core deps
        logger.debug("Cannot measure bbox: pyarrow/shapely unavailable")
        return None

    bounds = _MeasuredBounds()
    try:
        # Inside the guard: pyproj raises here when it can build no pipeline
        # between the two CRSs, and that must fall back, not escape.
        transformer = Transformer.from_crs(src, WGS84, always_xy=True)
        for file in files:
            count("parquet.opens")
            parquet = pq.ParquetFile(file)
            if geometry_column not in parquet.schema_arrow.names:
                return None
            for batch in parquet.iter_batches(columns=[geometry_column]):
                wkb = [value for value in batch.column(0).to_pylist() if value is not None]
                if not wkb:
                    continue
                coords = shapely.get_coordinates(shapely.from_wkb(wkb))
                if coords.size == 0:
                    continue
                lon, lat = transformer.transform(coords[:, 0], coords[:, 1])
                # Points pyproj cannot transform come back as infinity; drop them
                # rather than let one poison the whole extent.
                finite = np.isfinite(lon) & np.isfinite(lat)
                if not finite.any():
                    continue
                bounds.update(lon[finite], lat[finite], np=np)
    except Exception as exc:  # measurement is best-effort
        logger.debug("Cannot measure bbox from %s: %s", data_path, exc)
        return None

    return bounds if bounds.is_finite(math) else None


def _bbox_from_bounds(bounds: _MeasuredBounds) -> tuple[float, float, float, float]:
    """Resolve accumulated bounds to a bbox, honouring an antimeridian crossing."""
    if bounds.shifted_span() < bounds.plain_span():
        west = bounds.min_shifted - 360.0 if bounds.min_shifted >= LON_MAX else bounds.min_shifted
        east = bounds.max_shifted - 360.0 if bounds.max_shifted > LON_MAX else bounds.max_shifted
        return (west, bounds.miny, east, bounds.maxy)
    return (bounds.minx, bounds.miny, bounds.maxx, bounds.maxy)
