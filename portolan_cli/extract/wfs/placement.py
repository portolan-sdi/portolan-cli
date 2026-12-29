"""Check that a WFS download lies where the server says that the layer lies."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pyproj import CRS, Transformer

from portolan_cli.crs import transform_bbox_to_wgs84
from portolan_cli.extract.common.retry import PermanentError
from portolan_core.errors import CRSMismatchError, CRSTransformError
from portolan_core.trace import count

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from portolan_cli.extract.wfs.discovery import LayerInfo

Box = tuple[float, float, float, float]

_CRS84 = "OGC:CRS84"
# Share of the data extent, per axis, that a box holds.
_CLEAR_FIT = 0.9
_POOR_FIT = 0.5
# A default CRS with a wider area of use says nothing about the layer.
_REGIONAL_WIDTH = 90.0


class MisplacedLayerError(PermanentError):
    """The coordinates or the CRS of a download do not agree with the request."""


class MisreadBboxError(MisplacedLayerError):
    """The server did not apply the bbox of the request."""


class IgnoredCrsError(MisplacedLayerError):
    """The server offers the requested CRS, but its response is in another one."""


@dataclass(frozen=True)
class Placement:
    """The CRS and the extent that a data file publishes."""

    crs: CRS
    bounds: Box | None

    @property
    def label(self) -> str:
        """The CRS as ``AUTHORITY:CODE``, or its name."""
        return crs_label(self.crs)

    @classmethod
    def read(cls, path: Path) -> Placement:
        """Read the CRS from the GeoParquet footer and the extent from the bbox column."""
        import duckdb
        import pyarrow.parquet as pq

        count("parquet.opens")
        schema = pq.read_schema(path)
        geo = json.loads((schema.metadata or {}).get(b"geo", b"{}"))
        column = geo.get("columns", {}).get(geo.get("primary_column", "geometry"), {})
        crs = CRS.from_user_input(column.get("crs") or _CRS84)
        if "bbox" not in schema.names:
            return cls(crs, None)
        count("parquet.opens")
        with duckdb.connect() as con:
            row = con.execute(
                "SELECT min(bbox.xmin), min(bbox.ymin), max(bbox.xmax), max(bbox.ymax) "
                "FROM read_parquet(?)",
                [str(path)],
            ).fetchone()
        bounds = None if row is None or row[0] is None else (row[0], row[1], row[2], row[3])
        return cls(crs, bounds)


def crs_label(crs: CRS) -> str:
    """Return ``AUTHORITY:CODE`` for a CRS, or its name."""
    authority = crs.to_authority()
    return ":".join(authority) if authority else str(crs.name)


def same_crs(first: CRS, second: CRS) -> bool:
    """Compare two CRSs in x,y order, so EPSG:4326 and OGC:CRS84 are the same."""
    return bool(first.equals(second, ignore_axis_order=True)) or (
        {crs_label(first), crs_label(second)} == {"EPSG:4326", _CRS84}
    )


def parse_crs(text: str) -> CRS | None:
    """Parse a CRS name in any form that geoparquet-io reads, or return None."""
    from geoparquet_io.core.wfs import _request_pyproj_crs

    found: CRS | None = _request_pyproj_crs(text)
    return found


def transform_box(box: Box, source: CRS, target: CRS) -> Box:
    """Transform an x,y box, with points along its edges."""
    if same_crs(source, target):
        return box
    transformer = Transformer.from_crs(source, target, always_xy=True)
    west, south, east, north = transformer.transform_bounds(*box)
    return (west, south, east, north)


def _to_wgs84(bounds: Box, crs: CRS) -> Box:
    """Transform bounds to lon,lat, also when they are a point or a few meters wide."""
    try:
        return transform_bbox_to_wgs84(bounds, crs.to_json_dict())
    except CRSTransformError:
        # The shared transform builds a polygon, which a tiny box does not give.
        box = transform_box(bounds, crs, CRS.from_epsg(4326))
        if not all(map(math.isfinite, box)):
            raise
        return box


def _axis_fit(low: float, high: float, box_low: float, box_high: float) -> float:
    """Return the share of ``low..high`` inside the box, with a margin for rounded bounds."""
    margin = 0.001 + (box_high - box_low) / 100
    box_low, box_high = box_low - margin, box_high + margin
    if high <= low:
        return float(box_low <= low <= box_high)
    return max(0.0, min(high, box_high) - max(low, box_low)) / (high - low)


def fit(data: Box, box: Box) -> float:
    """Return the smaller share of the two axes of ``data`` that ``box`` holds."""
    return min(
        _axis_fit(data[0], data[2], box[0], box[2]), _axis_fit(data[1], data[3], box[1], box[3])
    )


def _witnesses(info: LayerInfo) -> list[Box]:
    """Return the lon,lat boxes that tell where the layer lies."""
    boxes = []
    if info.bbox and info.bbox[0] < info.bbox[2] and info.bbox[1] < info.bbox[3]:
        boxes.append(info.bbox)
    default = parse_crs(info.crs_list[0]) if info.crs_list else None
    area = default.area_of_use if default else None
    if area and 0 < area.east - area.west < _REGIONAL_WIDTH:
        boxes.append((area.west, area.south, area.east, area.north))
    return boxes


def check_placement(
    info: LayerInfo,
    requested: CRS | None,
    found: Placement,
    declared: Callable[[], str | None],
) -> tuple[str, str | None]:
    """Compare the published CRS and extent with the server's own. Raise when they disagree.

    Return the outcome and a warning. Without a match, only a requested or ``declared`` CRS passes.
    """
    if found.bounds is None:
        return "unverified", None
    relabelled = requested is not None and not same_crs(requested, found.crs)
    asked = crs_label(requested) if requested else "no CRS"
    try:
        data = _to_wgs84(found.bounds, found.crs)
    except (CRSMismatchError, CRSTransformError) as err:
        raise MisplacedLayerError(
            f"Layer {info.name} came back with coordinates that do not fit its CRS. "
            f"The request asked for {asked}. {err}"
        ) from err
    witnesses = _witnesses(info)
    turned = (data[1], data[0], data[3], data[2])
    fits = [box for box in witnesses if fit(data, box) >= _POOR_FIT]
    # A box that also holds the swapped data, such as the whole world, proves nothing.
    if any(fit(turned, box) < _CLEAR_FIT for box in fits):
        return "verified", None
    if any(fit(turned, box) >= _CLEAR_FIT for box in witnesses if box not in fits):
        raise MisplacedLayerError(
            f"Layer {info.name} came back with latitude and longitude swapped. Its extent is "
            f"{_text(data)}, and the server places the layer in {_text(witnesses[0])}. "
            "Try --wfs-version 1.0.0, or --output-crs with a projected CRS of the layer."
        )
    stated = parse_crs(declared() or "") if relabelled else found.crs
    confirmed = stated is not None and same_crs(stated, found.crs)
    if not confirmed and witnesses and not fits:
        raise MisplacedLayerError(
            f"Layer {info.name} was requested in {asked} and came back in {found.label}, which "
            f"puts it at {_text(data)}, but the server places it in {_text(witnesses[0])}. "
            "Pass --output-crs with a CRS of the layer: "
            f"{', '.join(info.crs_list[:5]) or 'none listed'}."
        )
    if not confirmed:
        raise MisplacedLayerError(
            f"Layer {info.name} was requested in {asked}, and its coordinates look like "
            f"{found.label}. The server declares no CRS and no extent that confirms it."
        )
    if fits:
        return "unverified", (
            f"The known extent {_text(fits[0])} of the layer also holds the data with "
            f"latitude and longitude swapped, so the position {_text(data)} is not verified."
        )
    if info.bbox is None or info.bbox not in witnesses:
        return "unverified", None
    # An advertised extent can be stale, so on its own it does not stop a layer.
    return "outside_extent", (
        f"Rows of the layer reach outside the extent that the server advertises. The data is in "
        f"{_text(data)}, and the server advertises {_text(info.bbox)}. The server can have a "
        "wrong extent or single misplaced rows."
    )


def rows_outside(path: Path, box: Box, margin: float) -> int:
    """Count the rows more than ``margin`` box sizes away from ``box``, in the file's CRS."""
    import duckdb

    west, south, east, north = box
    crosses = west > east  # the antimeridian
    size = max(east - west + (360 if crosses else 0), north - south)
    # The bbox column holds 32-bit floats.
    edge = max(abs(value) for value in box) * 1e-6 + size * margin
    beside = "bbox.xmin > ? AND bbox.xmax < ?" if crosses else "bbox.xmin > ? OR bbox.xmax < ?"
    count("parquet.opens")
    with duckdb.connect() as con:
        row = con.execute(
            f"SELECT count(*) FROM read_parquet(?) "  # noqa: S608 - fixed text
            f"WHERE ({beside}) OR bbox.ymin > ? OR bbox.ymax < ?",
            [str(path), east + edge, west - edge, north + edge, south - edge],
        ).fetchone()
    return int(row[0]) if row else 0


def _text(box: Box) -> str:
    return "(" + ", ".join(f"{value:.4g}" for value in box) + ")"


def reproject_file(path: Path, target: CRS) -> None:
    """Reproject a GeoParquet file in place with geoparquet-io."""
    import geoparquet_io as gpio

    from portolan_cli.conversion_config import VectorSettings
    from portolan_cli.convert import apply_vector_settings

    table: Any = gpio.read(str(path)).reproject(crs_label(target))
    apply_vector_settings(table, VectorSettings()).write(str(path))
