"""ImageServer extraction orchestrator."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re
import time
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar, cast
from urllib.parse import urlencode

import httpx
import rasterio
from rio_cogeo.cogeo import cog_translate
from rio_cogeo.profiles import cog_profiles

from portolan_cli.conversion_config import (
    CogSettings,
    get_cog_settings,
    overview_levels,
    resolve_cog_settings,
)
from portolan_cli.extract.arcgis.imageserver.discovery import discover_imageserver
from portolan_cli.extract.arcgis.imageserver.report import (
    ImageServerExtractionReport,
    TileResult,
    build_imageserver_report,
    save_imageserver_report,
)
from portolan_cli.extract.arcgis.imageserver.resume import (
    ImageServerResumeState,
    TileGrid,
    load_resume_state,
    save_resume_state,
    should_process_tile,
)
from portolan_cli.extract.arcgis.imageserver.tilecache import (
    DEFAULT_CACHE_CONCURRENCY,
    LevelOfDetail,
    TileCacheError,
    TileCacheInfo,
    TileCacheRateLimitError,
    compute_cache_tile_grid,
    ensure_cache_readable,
    fetch_cache_tile,
    probe_block_empty,
    select_probe_lod,
)
from portolan_cli.extract.arcgis.imageserver.tiling import TileSpec, compute_tile_grid
from portolan_cli.extract.common.orchestrator_base import (
    validate_extraction_catalog,
    validate_extraction_destinations,
    validate_extraction_json_candidates,
    validate_extraction_state,
)
from portolan_cli.extract.common.progress import emit_message
from portolan_cli.extract.common.retry import PERMANENT_NOTE, permanent_status
from portolan_cli.extract.common.urls import redact_credentials
from portolan_cli.extract.redacted_logging import redacted_logs
from portolan_cli.input_hardening import relative_write_path, validate_collection_id
from portolan_cli.metadata_seeding import seed_metadata_yaml
from portolan_core.licensing import (
    ResolvedLicense,
    license_url_from_text,
    resolve_harvest_license,
)
from portolan_core.stac_links import require_flat_collections

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Iterable

    from portolan_cli.extract.arcgis.imageserver.discovery import ImageServerMetadata
    from portolan_cli.extract.common.progress import MessageCallback
    from portolan_core.run_state import RunState
from http import HTTPStatus

from portolan_core.bbox import LAT_MAX, LAT_MIN, LON_MAX, LON_MIN
from portolan_core.trace import count

_TIFF_MAGIC_LEN = 4


@dataclass
class TileProgress:
    """Progress callback data for tile extraction."""

    tile_index: int
    total_tiles: int
    tile_id: str
    status: str


logger = logging.getLogger(__name__)

P = ParamSpec("P")
T = TypeVar("T")

# TIFF magic bytes for validation
TIFF_MAGIC_LE = b"II\x2a\x00"  # Little-endian TIFF
TIFF_MAGIC_BE = b"MM\x00\x2a"  # Big-endian TIFF
BIGTIFF_MAGIC_LE = b"II\x2b\x00"  # Little-endian BigTIFF
BIGTIFF_MAGIC_BE = b"MM\x00\x2b"  # Big-endian BigTIFF

# Rate limiting defaults
DEFAULT_RATE_LIMIT_DELAY = 0.1  # 100ms between requests per concurrent slot
RATE_LIMIT_429_INITIAL_DELAY = 5.0  # Initial delay on 429 response
RATE_LIMIT_429_MAX_DELAY = 120.0  # Max delay on repeated 429s

# Resume state batching
RESUME_SAVE_INTERVAL = 10  # Save resume state every N tiles

# Cache tile requests above which a tile cache run reports its own cost.
CACHE_REQUEST_WARNING_THRESHOLD = 10_000


class ImageServerExtractionError(Exception):
    """Error during ImageServer extraction."""

    arcgis_code: int | None = None


def _pool_limits(in_flight: int) -> httpx.Limits:
    """Build connection pool limits that match the request concurrency."""
    return httpx.Limits(max_connections=in_flight, max_keepalive_connections=in_flight)


class RateLimitError(ImageServerExtractionError):
    """Server rate limit exceeded (HTTP 429)."""

    def __init__(self, retry_after: float | None = None) -> None:
        self.retry_after = retry_after
        super().__init__(f"Rate limited (retry after {retry_after}s)")


@dataclass
class ExtractionConfig:
    """Configuration for ImageServer extraction."""

    tile_size: int = 4096
    cog_settings: CogSettings = field(default_factory=CogSettings)
    max_retries: int = 3
    dry_run: bool = False
    raw: bool = False
    timeout: float = 120.0
    max_concurrent: int = 4
    rate_limit_delay: float = DEFAULT_RATE_LIMIT_DELAY
    catalog_id: str | None = None
    coarse_scan: bool = False

    # Legacy compatibility: accept compression directly
    compression: str | None = None

    def __post_init__(self) -> None:
        """Handle legacy compression parameter."""
        if self.compression is not None and self.cog_settings.compression == "DEFLATE":
            # Legacy compression overrides default, not explicit cog_settings
            object.__setattr__(
                self,
                "cog_settings",
                CogSettings(
                    compression=self.compression.upper(),
                    quality=self.cog_settings.quality,
                    tile_size=self.cog_settings.tile_size,
                    predictor=self.cog_settings.predictor,
                    resampling=self.cog_settings.resampling,
                ),
            )


@dataclass
class ExtractionResult:
    """Result of an ImageServer extraction."""

    output_dir: Path
    tiles_downloaded: int
    tiles_skipped: int
    tiles_failed: int = 0
    tiles_empty: int = 0
    total_bytes: int = 0
    catalog_initialized: bool = False
    report: ImageServerExtractionReport | None = None


def _validate_tiff(data: bytes) -> bool:
    """Validate that data is a valid TIFF file."""
    if len(data) < _TIFF_MAGIC_LEN:
        return False

    header = data[:4]
    return header in (TIFF_MAGIC_LE, TIFF_MAGIC_BE, BIGTIFF_MAGIC_LE, BIGTIFF_MAGIC_BE)


def _build_export_url(service_url: str, tile: TileSpec) -> str:
    """Build exportImage URL for a tile."""
    base_url = service_url.rstrip("/")
    minx, miny, maxx, maxy = tile.bbox

    params = {
        "bbox": f"{minx},{miny},{maxx},{maxy}",
        "size": f"{tile.width_px},{tile.height_px}",
        "format": "tiff",
        "f": "image",
    }

    return f"{base_url}/exportImage?{urlencode(params)}"


# Longest response body excerpt that a tile error message quotes.
_ERROR_BODY_EXCERPT_CHARS = 200

# How much of a response body the excerpt reads. An HTML error page carries
# its title after the doctype, the head, and a style block.
_ERROR_BODY_SCAN_CHARS = 4000

#: Title of an HTML error page, which names the failure. The rest of the page
#: is boilerplate.
_HTML_TITLE_PATTERN = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def _arcgis_error(content: bytes) -> dict[str, Any] | None:
    """Return the ``error`` object of an ArcGIS JSON error body, or None."""
    if not content.lstrip().startswith(b"{"):
        return None
    try:
        error_data = json.loads(content.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(error_data, dict) or "error" not in error_data:
        return None
    arcgis_error = error_data["error"]
    if not isinstance(arcgis_error, dict):
        return {"message": str(arcgis_error)}
    return cast("dict[str, Any]", arcgis_error)


def _describe_arcgis_error(
    tile: TileSpec,
    status_code: int,
    content: bytes,
    export_url: str,
) -> str | None:
    """Describe an ArcGIS JSON error body, or return None if it is not one."""
    arcgis_error = _arcgis_error(content)
    if arcgis_error is None:
        return None
    code = arcgis_error.get("code", status_code)
    message = str(arcgis_error.get("message", "Unknown error")).rstrip(".")
    details_raw = arcgis_error.get("details") or []
    if isinstance(details_raw, str):
        details_raw = [details_raw]
    details = [str(d).strip() for d in details_raw if str(d).strip()]

    msg = f"ArcGIS error for tile {tile.get_id()}: HTTP {status_code} [{code}] {message}."
    if details:
        msg += f" Details: {'; '.join(details)}"
        if not msg.endswith("."):
            msg += "."
    return f"{msg} Request: {export_url}"


def _describe_http_error(
    tile: TileSpec,
    status_code: int,
    content: bytes,
    export_url: str,
) -> str:
    """Build the error message for a non-2xx exportImage response."""
    arcgis_msg = _describe_arcgis_error(tile, status_code, content, export_url)
    if arcgis_msg is not None:
        return arcgis_msg

    excerpt = _body_excerpt(content)
    if not excerpt:
        return (
            f"Tile download failed ({tile.get_id()}): HTTP {status_code} "
            f"(empty response body). Request: {export_url}"
        )
    return (
        f"Tile download failed ({tile.get_id()}): HTTP {status_code}. "
        f"Response: {excerpt}. Request: {export_url}"
    )


def _body_excerpt(content: bytes) -> str:
    """Quote the part of an error body that tells the user something."""
    text = content[:_ERROR_BODY_SCAN_CHARS].decode("utf-8", errors="replace").strip()
    if not text:
        return ""
    if text.lstrip().lower().startswith(("<!doctype", "<html")):
        match = _HTML_TITLE_PATTERN.search(text)
        if match is None:
            return "an HTML error page"
        title = " ".join(match.group(1).split())
        return f"an HTML error page titled '{title}'" if title else "an HTML error page"
    return " ".join(text.split())[:_ERROR_BODY_EXCERPT_CHARS]


def _describe_non_tiff_body(
    tile: TileSpec,
    status_code: int,
    content: bytes,
    export_url: str,
) -> str:
    """Build the error message for a 2xx response that is not a TIFF."""
    # HTML error page
    if content.startswith((b"<!", b"<html")):
        return (
            f"Server returned HTML instead of TIFF for tile {tile.get_id()}. Request: {export_url}"
        )
    # ArcGIS JSON error, sent with HTTP 200 for request errors
    arcgis_msg = _describe_arcgis_error(tile, status_code, content, export_url)
    if arcgis_msg is not None:
        return arcgis_msg
    # Other JSON
    if content.startswith(b"{"):
        try:
            json.loads(content.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            pass
        else:
            excerpt = content[:_ERROR_BODY_EXCERPT_CHARS].decode("utf-8", errors="replace")
            return f"Unexpected JSON response for tile {tile.get_id()}: {excerpt}"
    return f"Invalid TIFF data for tile {tile.get_id()} (bad magic bytes)"


async def download_tile(
    url: str,
    tile: TileSpec,
    output_path: Path,
    client: httpx.AsyncClient,
) -> int:
    """Download a single tile via exportImage API."""
    export_url = _build_export_url(url, tile)

    try:
        response = await client.get(export_url)

        # Handle rate limiting (429)
        if response.status_code == HTTPStatus.TOO_MANY_REQUESTS:
            retry_after = response.headers.get("Retry-After")
            retry_seconds = float(retry_after) if retry_after else None
            raise RateLimitError(retry_after=retry_seconds)

        response.raise_for_status()

        # Validate that response is actually a TIFF
        content = response.content
        if not _validate_tiff(content):
            error = ImageServerExtractionError(
                redact_credentials(
                    _describe_non_tiff_body(tile, response.status_code, content, export_url)
                )
            )
            code = (_arcgis_error(content) or {}).get("code")
            error.arcgis_code = code if isinstance(code, int) else None
            raise error

        # Ensure parent directory exists
        output_path.parent.mkdir(parents=True, exist_ok=True)

        # Write to disk
        output_path.write_bytes(content)
        return len(content)

    except httpx.HTTPStatusError as e:
        msg = _describe_http_error(tile, e.response.status_code, e.response.content, export_url)
        raise ImageServerExtractionError(redact_credentials(msg)) from None
    except httpx.TimeoutException:
        msg = f"Tile download timeout ({tile.get_id()}). Request: {export_url}"
        raise ImageServerExtractionError(redact_credentials(msg)) from None
    except httpx.RequestError as e:
        msg = f"Tile download failed ({tile.get_id()}): {e}. Request: {export_url}"
        raise ImageServerExtractionError(redact_credentials(msg)) from None
    except OSError as e:
        msg = f"Failed to write tile ({tile.get_id()}): {e}"
        raise ImageServerExtractionError(msg) from e


#: The GTiff creation option that carries ``conversion.cog.quality`` for each
#: lossy codec.
_GTIFF_QUALITY_OPTION = {"JPEG": "jpeg_quality", "WEBP": "webp_level"}


async def _convert_to_cog(
    input_path: Path,
    output_path: Path,
    cog_settings: CogSettings,
    add_mask: bool = False,
) -> None:
    """Convert a TIFF to COG format using settings from config."""
    loop = asyncio.get_event_loop()

    def _do_convert() -> None:
        # Fill in any "auto" field from the downloaded tile
        count("raster.opens")
        with rasterio.open(input_path) as src:
            settings = resolve_cog_settings(cog_settings, src)
            levels = overview_levels(src.width, src.height, settings.tile_size)

        # Get base profile and customize with our settings
        profile = cog_profiles.get(settings.compression.lower())  # type: ignore[no-untyped-call]

        # Apply predictor (for lossless compression)
        if settings.compression.upper() not in ("JPEG", "WEBP"):
            profile["predictor"] = settings.predictor

        # The GTiff driver has no QUALITY option. Each lossy codec has its own.
        option = _GTIFF_QUALITY_OPTION.get(settings.compression.upper())
        if settings.quality is not None and option is not None:
            profile[option] = settings.quality

        # Apply tile size
        profile["blockxsize"] = settings.tile_size
        profile["blockysize"] = settings.tile_size

        cog_translate(
            str(input_path),
            str(output_path),
            profile,
            overview_level=levels,
            # CogSettings.resampling is validated at config load time
            overview_resampling=settings.resampling,  # type: ignore[arg-type]
            add_mask=add_mask,
            quiet=True,
        )

    await loop.run_in_executor(None, _do_convert)


def _is_likely_wgs84(bbox: tuple[float, float, float, float]) -> bool:
    """Detect if bbox coordinates appear to be in WGS84 (EPSG:4326)."""
    minx, miny, maxx, maxy = bbox
    return (
        LON_MIN <= minx <= LON_MAX
        and LON_MIN <= maxx <= LON_MAX
        and LAT_MIN <= miny <= LAT_MAX
        and LAT_MIN <= maxy <= LAT_MAX
    )


def _reproject_bbox(
    bbox: tuple[float, float, float, float],
    from_crs: str,
    to_crs: str,
) -> tuple[float, float, float, float]:
    """Reproject a bounding box between coordinate reference systems."""
    from pyproj import CRS, Transformer

    try:
        transformer = Transformer.from_crs(
            CRS.from_string(from_crs),
            CRS.from_string(to_crs),
            always_xy=True,  # Ensure x=lon, y=lat order
        )
        minx, miny, maxx, maxy = bbox
        # Transform corners
        new_minx, new_miny = transformer.transform(minx, miny)
        new_maxx, new_maxy = transformer.transform(maxx, maxy)
        return (new_minx, new_miny, new_maxx, new_maxy)
    except Exception as e:
        raise ValueError(f"Failed to reproject bbox from {from_crs} to {to_crs}: {e}") from e


def reproject_bbox_if_needed(
    bbox: tuple[float, float, float, float],
    service_crs: str,
    bbox_crs: str | None = None,
) -> tuple[float, float, float, float]:
    """Auto-detect WGS84 bbox and reproject to service CRS if needed."""
    # If explicit bbox_crs provided, use it directly (no heuristics)
    if bbox_crs is not None:
        bbox_crs_upper = bbox_crs.upper()
        service_crs_upper = service_crs.upper()
        # Normalize CRS:84 to EPSG:4326 for comparison
        if bbox_crs_upper == "CRS:84":
            bbox_crs_upper = "EPSG:4326"
        if service_crs_upper == "CRS:84":
            service_crs_upper = "EPSG:4326"
        if bbox_crs_upper == service_crs_upper:
            return bbox
        logger.info(
            "Reprojecting bbox from %s to service CRS %s.",
            bbox_crs,
            service_crs,
        )
        return _reproject_bbox(bbox, bbox_crs, service_crs)

    # If service is already WGS84, no reprojection needed
    service_crs_upper = service_crs.upper()
    if service_crs_upper in ("EPSG:4326", "CRS:84"):
        return bbox

    # Check if bbox appears to be WGS84 (heuristic auto-detection)
    if _is_likely_wgs84(bbox):
        logger.info(
            "Bbox appears to be WGS84 (coordinates in -180/180, -90/90 range). "
            "Reprojecting to service CRS %s. Use --bbox-crs to override.",
            service_crs,
        )
        return _reproject_bbox(bbox, "EPSG:4326", service_crs)

    # Bbox doesn't look like WGS84, assume it's already in service CRS
    return bbox


def _intersect_bbox(
    bbox: tuple[float, float, float, float],
    extent: dict[str, float],
) -> dict[str, float] | None:
    """Intersect user bbox with service extent."""
    intersect_xmin = max(bbox[0], extent["xmin"])
    intersect_ymin = max(bbox[1], extent["ymin"])
    intersect_xmax = min(bbox[2], extent["xmax"])
    intersect_ymax = min(bbox[3], extent["ymax"])

    # Check if intersection is valid (non-empty)
    if intersect_xmin >= intersect_xmax or intersect_ymin >= intersect_ymax:
        return None

    return {
        "xmin": intersect_xmin,
        "ymin": intersect_ymin,
        "xmax": intersect_xmax,
        "ymax": intersect_ymax,
    }


def _save_resume_state(state: ImageServerResumeState, path: Path) -> None:
    """Save resume state atomically."""
    save_resume_state(state, path)


def _create_empty_result(output_dir: Path) -> ExtractionResult:
    """Create an empty ExtractionResult for early returns."""
    return ExtractionResult(
        output_dir=output_dir,
        tiles_downloaded=0,
        tiles_skipped=0,
        tiles_failed=0,
        total_bytes=0,
        catalog_initialized=False,
    )


@dataclass
class _ProcessingStats:
    """Mutable container for tile processing statistics."""

    tiles_downloaded: int = 0
    tiles_failed: int = 0
    tiles_empty: int = 0
    total_bytes: int = 0
    tiles_since_last_save: int = 0
    tile_results: list[TileResult] = field(default_factory=list)


@dataclass
class _TileProcessResult:
    """Result of processing a single tile."""

    tile: TileSpec
    success: bool
    bytes_downloaded: int
    duration_seconds: float
    error_msg: str | None
    attempts: int
    empty: bool = False


@dataclass(frozen=True)
class _TilePlan:
    """Tiles to extract, and the source they come from."""

    tiles: list[TileSpec]
    cache: TileCacheInfo | None = None
    lod: LevelOfDetail | None = None


def _extent_in_cache_crs(
    metadata: ImageServerMetadata,
    extent: dict[str, Any],
    cache: TileCacheInfo,
) -> tuple[dict[str, Any], float]:
    """Convert an extent and the service pixel size to the cache CRS."""
    service_sr = metadata.full_extent.get("spatialReference") or {}
    if not (service_sr.get("latestWkid") or service_sr.get("wkid")):
        # get_crs_string() would guess EPSG:4326. Assume the cache CRS instead.
        return extent, metadata.pixel_size_x
    service_crs = metadata.get_crs_string()
    try:
        cache_crs = cache.crs_string()
    except TileCacheError as e:
        raise ImageServerExtractionError(str(e)) from e
    if service_crs == cache_crs:
        return extent, metadata.pixel_size_x

    from pyproj import CRS, Transformer

    try:
        transformer = Transformer.from_crs(
            CRS.from_string(service_crs), CRS.from_string(cache_crs), always_xy=True
        )
        xmin, ymin, xmax, ymax = transformer.transform_bounds(
            extent["xmin"], extent["ymin"], extent["xmax"], extent["ymax"], densify_pts=21
        )
    except Exception as e:
        raise ImageServerExtractionError(
            f"Cannot reproject the service extent from {service_crs} to the cache CRS "
            f"{cache_crs}: {e}"
        ) from e

    source_width = extent["xmax"] - extent["xmin"]
    pixel_size = metadata.pixel_size_x
    if source_width > 0 and pixel_size > 0:
        pixel_size = pixel_size * (xmax - xmin) / source_width
    return {"xmin": xmin, "ymin": ymin, "xmax": xmax, "ymax": ymax}, pixel_size


def _plan_tiles(
    metadata: ImageServerMetadata,
    extent: dict[str, Any],
    config: ExtractionConfig,
    *,
    on_message: MessageCallback | None = None,
) -> _TilePlan:
    """Choose the tile source and compute the tile grid."""
    if metadata.export_image_supported:
        tiles = list(
            compute_tile_grid(
                extent=extent,
                pixel_size_x=metadata.pixel_size_x,
                pixel_size_y=metadata.pixel_size_y,
                tile_size=config.tile_size,
            )
        )
        return _TilePlan(tiles=tiles)

    cache = metadata.tile_cache
    if cache is None:
        raise ImageServerExtractionError(
            f"Service '{metadata.name}' reports the TilesOnly capability, so it "
            "rejects exportImage. It also publishes no tileInfo block, so Portolan "
            "has no way to read it."
        )

    try:
        ensure_cache_readable(cache)
    except TileCacheError as e:
        raise ImageServerExtractionError(str(e)) from e

    extent, pixel_size = _extent_in_cache_crs(metadata, extent, cache)
    lod = cache.select_lod(pixel_size)
    emit_message(
        on_message,
        "info",
        f"Service serves only cached tiles. Reading level {lod.level} "
        f"({lod.resolution:g} units per pixel) from the {cache.tile_format} cache.",
    )
    tiles = list(compute_cache_tile_grid(extent, cache, lod, tile_size=config.tile_size))
    return _TilePlan(tiles=tiles, cache=cache, lod=lod)


def _warn_on_cache_request_count(
    tiles: list[TileSpec],
    cache: TileCacheInfo,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Report how many cache requests the run still costs."""
    requests = sum(
        math.ceil(tile.width_px / cache.tile_width) * math.ceil(tile.height_px / cache.tile_height)
        for tile in tiles
    )
    if requests < CACHE_REQUEST_WARNING_THRESHOLD:
        return
    emit_message(
        on_message,
        "warn",
        f"This run reads {requests:,} cache tiles. Use --bbox to name a smaller "
        "area, or --max-concurrent to run more requests at the same time.",
    )


async def _download_one_tile(
    tile: TileSpec,
    url: str,
    raw_path: Path,
    client: httpx.AsyncClient,
    plan: _TilePlan,
) -> tuple[int, bool]:
    """Write one raw GeoTIFF, from exportImage or from the tile cache."""
    if plan.cache is None or plan.lod is None:
        downloaded = await download_tile(
            url=url,
            tile=tile,
            output_path=raw_path,
            client=client,
        )
        return downloaded, False

    try:
        result = await fetch_cache_tile(
            url,
            tile,
            raw_path,
            client,
            plan.cache,
            plan.lod,
            plan.cache.crs_string(),
        )
    except TileCacheRateLimitError as e:
        # The retry loop backs off on this one, rather than spending an attempt.
        raise RateLimitError(retry_after=e.retry_after) from e
    except TileCacheError as e:
        raise ImageServerExtractionError(str(e)) from e
    return result.bytes_downloaded, result.empty


async def _wait_for_slot(
    slot_id: str,
    rate_limit_delay: float,
    rate_limit_lock: asyncio.Lock,
    last_request_time: dict[str, float],
) -> None:
    """Sleep until the slot is clear of the minimum delay since its last request."""
    async with rate_limit_lock:
        now = time.monotonic()
        last_time = last_request_time.get(slot_id, 0)
        wait_time = max(0, rate_limit_delay - (now - last_time))
        if wait_time > 0:
            await asyncio.sleep(wait_time)
        last_request_time[slot_id] = time.monotonic()


def _validate_tile_destinations(
    output_dir: Path, collection_name: str, tiles: list[TileSpec]
) -> None:
    """Check both tile files and their containing directory before downloading data."""
    paths: list[Path] = []
    for tile in tiles:
        tile_id = tile.get_id()
        directory = Path(collection_name) / tile_id
        paths.extend((directory / f"{tile_id}_raw.tif", directory / f"{tile_id}.tif"))
    validate_extraction_destinations(output_dir, paths)


def _validate_tile_preparation(
    root: Path,
    data: Path,
    collection_id: str,
    state: RunState,
    *,
    item_id: str | None = None,
    recorded_item: tuple[Path, str] | None = None,
) -> Path | None:
    """Check the input, conversion candidates, and item document that preparation selects."""
    from portolan_cli.convert import claim_output
    from portolan_cli.discovery import get_sidecars
    from portolan_cli.plugins.formats import handler_for
    from portolan_cli.preparation import _derive_item_id_and_asset_level, _item_document
    from portolan_cli.viz.thumbnail import thumbnail_path_for

    def validate(path: Path) -> None:
        validate_extraction_destinations(root, [relative_write_path(root, path)])

    validate(data)
    for sidecar in get_sidecars(data):
        validate(sidecar)
    handler = handler_for(data, root, state=state)
    if handler is None:
        return None
    collection_dir = root / collection_id
    derived, flat = (
        (recorded_item[1], False)
        if recorded_item is not None and item_id is None
        else _derive_item_id_and_asset_level(data, collection_dir, item_id)
    )
    collection_level = flat and handler.asset_level == "collection"
    validate_extraction_json_candidates(root, data.parent.relative_to(root))
    target = claim_output(
        data, handler.output_path(data, data.parent), state=state, validate_candidate=validate
    )
    state.require_local_asset_key(data, collection_dir)
    state.require_local_asset_key(target, collection_dir)
    item, _ = _item_document(
        target,
        data.parent,
        derived,
        reuse=item_id is None and not flat,
        collection_level=collection_level,
        collection_dir=collection_dir,
        state=state,
        recorded_item=recorded_item,
    )
    validate(thumbnail_path_for(target))
    if collection_level:
        return None
    validate_extraction_destinations(root, [item.relative_to(root)], stac=True)
    return item


def _validate_earlier_tile_data(root: Path, item_path: Path) -> Path | None:
    """Check the recorded primary's actual path before the earlier-data preparation."""
    from portolan_core.stac_links import ItemFile, resolve_href

    item = ItemFile.read_stac(item_path)
    if item is None or item.primary is None:
        return None
    href = item.assets[item.primary].get("href")
    if not isinstance(href, str) or not href or "://" in href:
        return None
    literal = item_path.parent / href
    candidate = (
        literal
        if literal.exists() or literal.is_symlink()
        else resolve_href(item_path.parent, href)
    )
    if not candidate.exists() and not candidate.is_symlink():
        return None
    validate_extraction_destinations(root, [relative_write_path(root, candidate)])
    return item.primary_file()


def _validate_catalog_tile_items(output_dir: Path, paths: Iterable[Path]) -> None:
    """Use add's input expansion, output ownership and item selection before extracting tiles."""
    from portolan_cli.add import AddFailure, _collect_files_for_add, _RecordedItem
    from portolan_cli.discovery import get_sidecars
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.preparation import ignored_by
    from portolan_core.config import get_ignored_files
    from portolan_core.errors import ItemFileTakenError, OutputExistsError
    from portolan_core.run_state import RunState

    root = output_dir.resolve()
    files = list(dict.fromkeys(paths))
    validate_extraction_destinations(root, files)
    data_paths = [root / path for path in files]
    sidecars = {path.relative_to(root) for data in data_paths for path in get_sidecars(data)}
    validate_extraction_destinations(root, sorted(sidecars))
    # Ownership discovery also reads existing collection documents.
    validate_extraction_catalog(root, ())
    state = RunState.open(root)
    recorded: dict[Path, list[_RecordedItem]] = {}
    failures: list[AddFailure] = []
    candidates = _collect_files_for_add(
        data_paths,
        root,
        None,
        [],
        force=True,
        state=state,
        recorded_items=recorded,
        failures=failures,
    )
    if failures:
        raise InputValidationError(failures[0].error)
    collections = {collection_id for _, collection_id in candidates} | {
        owner for entries in recorded.values() for _, owner, _ in entries
    }
    for collection_id in collections:
        validate_collection_id(collection_id)
    validate_extraction_catalog(root, (Path(key) for key in collections))
    require_flat_collections(root, collections)

    ignored = get_ignored_files(root, state=state)
    for data, collection_id in candidates:
        recorded_item = next(
            (
                (path, item_id)
                for path, owner, item_id in recorded.get(data, ())
                if owner == collection_id
            ),
            None,
        )
        item = _validate_tile_preparation(
            root, data, collection_id, state, recorded_item=recorded_item
        )
        if item is None:
            continue
        earlier = _validate_earlier_tile_data(root, item)
        if (
            earlier is not None
            and earlier.is_file()
            and earlier != data
            and not ignored_by(earlier, ignored)
        ):
            with contextlib.suppress(ItemFileTakenError, OutputExistsError):
                _validate_tile_preparation(root, earlier, collection_id, state, item_id=item.stem)


def _validate_extraction_tiles(
    output_dir: Path, collection_name: str, tiles: list[TileSpec], *, raw: bool
) -> None:
    """Check tile destinations and catalog item documents before the fetch phase."""
    _validate_tile_destinations(output_dir, collection_name, tiles)
    if raw:
        return
    existing = (output_dir / collection_name).glob("*/*.tif")
    _validate_catalog_tile_items(
        output_dir,
        [Path(collection_name) / tile.get_id() / f"{tile.get_id()}.tif" for tile in tiles]
        + [path.relative_to(output_dir) for path in existing],
    )


async def _process_tile(  # noqa: PLR0915, PLR0917 - one ordered sequence over every ImageServer option
    tile: TileSpec,
    url: str,
    output_dir: Path,
    config: ExtractionConfig,
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    rate_limit_lock: asyncio.Lock,
    last_request_time: dict[str, float],
    collection_name: str = "tiles",
    plan: _TilePlan | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> _TileProcessResult:
    """Process a single tile: download and convert to COG."""
    if plan is None:
        plan = _TilePlan(tiles=[tile])
    start_time = time.monotonic()
    error_msg: str | None = None
    attempts_made = 0

    async with semaphore:
        slot_id = str(id(asyncio.current_task()))
        # STAC layout: collection/tile_X_Y/tile_X_Y.tif
        tile_id = tile.get_id()
        _validate_tile_destinations(output_dir, collection_name, [tile])
        item_dir = output_dir / collection_name / tile_id
        item_dir.mkdir(parents=True, exist_ok=True)
        raw_path = item_dir / f"{tile_id}_raw.tif"
        cog_path = item_dir / f"{tile_id}.tif"

        rate_limit_delay = config.rate_limit_delay
        bytes_downloaded = 0

        try:
            for attempt in range(1, config.max_retries + 1):
                attempts_made = attempt
                try:
                    # Rate limiting: ensure minimum delay between requests
                    await _wait_for_slot(
                        slot_id, rate_limit_delay, rate_limit_lock, last_request_time
                    )

                    # Download raw tile
                    bytes_downloaded, is_empty = await _download_one_tile(
                        tile=tile,
                        url=url,
                        raw_path=raw_path,
                        client=client,
                        plan=plan,
                    )

                    # An empty tile holds no valid pixel, so it gets no COG.
                    # The item directory would be empty, so remove it too.
                    if is_empty:
                        _remove_empty_item_dir(item_dir)
                        return _TileProcessResult(
                            tile=tile,
                            success=True,
                            bytes_downloaded=bytes_downloaded,
                            duration_seconds=time.monotonic() - start_time,
                            error_msg=None,
                            attempts=attempts_made,
                            empty=True,
                        )

                    # Convert to COG using config settings
                    await _convert_to_cog(
                        raw_path,
                        cog_path,
                        config.cog_settings,
                        add_mask=plan.cache is not None,
                    )

                    # Remove raw file after successful conversion
                    if raw_path.exists():
                        raw_path.unlink()

                    duration = time.monotonic() - start_time
                    return _TileProcessResult(
                        tile=tile,
                        success=True,
                        bytes_downloaded=bytes_downloaded,
                        duration_seconds=duration,
                        error_msg=None,
                        attempts=attempts_made,
                    )

                except RateLimitError as e:
                    # Handle 429 with exponential backoff
                    delay = e.retry_after or (RATE_LIMIT_429_INITIAL_DELAY * (2 ** (attempt - 1)))
                    delay = min(delay, RATE_LIMIT_429_MAX_DELAY)
                    emit_message(
                        on_message,
                        "warn",
                        f"Rate limited on tile {tile.get_id()}, waiting {delay:.1f}s",
                    )
                    await asyncio.sleep(delay)
                    # Increase rate limit delay for future requests
                    rate_limit_delay = min(rate_limit_delay * 2, 2.0)
                    error_msg = str(e)

                except ImageServerExtractionError as e:
                    error_msg = str(e)
                    status = permanent_status(e)
                    if status is not None:
                        # HTTP 401, 403, 404, or a token error: the same rule as a layer.
                        error_msg = f"{e} The server answered {status}. {PERMANENT_NOTE}"
                        logger.error("Tile %s failed: %s", tile.get_id(), error_msg)
                        return _TileProcessResult(
                            tile=tile,
                            success=False,
                            bytes_downloaded=0,
                            duration_seconds=time.monotonic() - start_time,
                            error_msg=error_msg,
                            attempts=attempts_made,
                        )
                    if attempt < config.max_retries:
                        logger.warning(
                            "Tile %s failed (attempt %d/%d): %s",
                            tile.get_id(),
                            attempt,
                            config.max_retries,
                            e,
                        )
                        await asyncio.sleep(2**attempt)  # Exponential backoff
                    else:
                        logger.error(
                            "Tile %s failed after %d attempts: %s",
                            tile.get_id(),
                            config.max_retries,
                            e,
                        )
                        duration = time.monotonic() - start_time
                        return _TileProcessResult(
                            tile=tile,
                            success=False,
                            bytes_downloaded=0,
                            duration_seconds=duration,
                            error_msg=error_msg,
                            attempts=attempts_made,
                        )

                except Exception as e:
                    error_msg = str(e)
                    logger.error("Unexpected error processing tile %s: %s", tile.get_id(), e)
                    duration = time.monotonic() - start_time
                    return _TileProcessResult(
                        tile=tile,
                        success=False,
                        bytes_downloaded=0,
                        duration_seconds=duration,
                        error_msg=error_msg,
                        attempts=attempts_made,
                    )

            # All retries exhausted
            duration = time.monotonic() - start_time
            return _TileProcessResult(
                tile=tile,
                success=False,
                bytes_downloaded=0,
                duration_seconds=duration,
                error_msg=error_msg or "Max retries exceeded",
                attempts=attempts_made,
            )

        finally:
            # Clean up raw file on any exit (success or failure)
            if raw_path.exists():
                # Best effort cleanup.
                with contextlib.suppress(OSError):
                    raw_path.unlink()


def _remove_empty_item_dir(item_dir: Path) -> None:
    """Remove the item directory of a tile that holds no data."""
    # Best effort: a non-empty directory stays.
    with contextlib.suppress(OSError):
        item_dir.rmdir()


def _setup_extraction_dirs(output_dir: Path, collection_name: str = "tiles") -> tuple[Path, Path]:
    """Create extraction output directories."""
    output_dir.mkdir(parents=True, exist_ok=True)
    collection_dir = output_dir / collection_name
    collection_dir.mkdir(exist_ok=True)
    portolan_dir = output_dir / ".portolan"
    portolan_dir.mkdir(exist_ok=True)
    return collection_dir, portolan_dir


def _load_effective_config(
    config: ExtractionConfig,
    output_dir: Path,
    *,
    on_message: MessageCallback | None = None,
) -> ExtractionConfig:
    """Load COG settings from config.yaml if not explicitly provided."""
    if config.cog_settings != CogSettings():
        return config  # Explicit settings take precedence

    try:
        catalog_cog_settings = get_cog_settings(output_dir)
        if catalog_cog_settings != CogSettings():
            emit_message(
                on_message,
                "info",
                f"Using COG settings from config: {catalog_cog_settings.compression}",
            )
            # replace() keeps every other option, such as raw and catalog_id.
            return replace(config, cog_settings=catalog_cog_settings)
    except Exception as e:
        logger.debug("Could not load COG settings from config: %s", e)

    return config


def _seed_metadata_from_report(
    output_dir: Path,
    report: ImageServerExtractionReport,
    resolved_license: ResolvedLicense | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Seed metadata.yaml from extraction report."""
    extracted = report.metadata_extracted.to_extracted()

    metadata_path = output_dir / ".portolan" / "metadata.yaml"
    if seed_metadata_yaml(extracted, metadata_path, license_override=resolved_license):
        emit_message(on_message, "info", f"Seeded metadata.yaml from {extracted.source_type}")


def _auto_init_catalog(
    output_dir: Path,
    service_name: str | None = None,
    collection_name: str = "tiles",
    catalog_id: str | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> bool:
    """Initialize a Portolan catalog and add extracted COG files."""
    from portolan_cli.add import SKIPS_THAT_TRACK
    from portolan_cli.catalog import CatalogState, detect_state, init_catalog
    from portolan_cli.extract.common.orchestrator_base import add_extracted_files
    from portolan_cli.stac_io import extraction_stac_io

    # Get list of extracted COG files (nested in item directories)
    output_dir = output_dir.resolve()
    validate_collection_id(collection_name)
    collection_dir = output_dir / collection_name
    validate_extraction_destinations(output_dir, [Path(collection_name)], directory=True)
    cog_files = list(collection_dir.glob("*/*.tif"))

    if not cog_files:
        return False  # Nothing to add

    validate_extraction_catalog(output_dir, [Path(collection_name)])
    _validate_catalog_tile_items(output_dir, (path.relative_to(output_dir) for path in cog_files))

    # An existing catalog gets the rasters added. It already has a license for the add gate.
    if detect_state(output_dir) is not CatalogState.MANAGED:
        # license_id=None, because metadata.yaml is already seeded from --license or licenseInfo.
        # Print what init_catalog had to guess, the way `init` does.
        with extraction_stac_io(output_dir):
            _, init_warnings = init_catalog(
                output_dir, catalog_id=catalog_id, title=service_name, license_id=None
            )
        for message in init_warnings:
            emit_message(on_message, "warn", message)
    elif catalog_id is not None:
        # The catalog already exists and keeps the id it was created with. Say so,
        # rather than accept the flag and change nothing.
        emit_message(
            on_message,
            "warn",
            f"Ignored --id '{catalog_id}'. {output_dir} is already a Portolan "
            "catalog and keeps the id it was created with.",
        )

    # Add all COG files - this creates items per raster
    reasons: dict[Path, str] = {}
    added = add_extracted_files(cog_files, output_dir, skip_reasons=reasons)
    tracked = {Path(path) for item in added for path in item.asset_paths}
    return any(path in tracked or reasons.get(path) in SKIPS_THAT_TRACK for path in cog_files)


async def _extract_all_tiles(  # noqa: PLR0917 - one ordered sequence over every ImageServer option
    tiles: list[TileSpec],
    url: str,
    output_dir: Path,
    config: ExtractionConfig,
    resume_state: ImageServerResumeState,
    resume_path: Path,
    on_progress: Callable[[TileProgress], None] | None = None,
    collection_name: str = "tiles",
    plan: _TilePlan | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> _ProcessingStats:
    """Extract all tiles with concurrency control."""
    semaphore = asyncio.Semaphore(config.max_concurrent)
    rate_limit_lock = asyncio.Lock()
    last_request_time: dict[str, float] = {}
    stats = _ProcessingStats()

    # The tile cache path runs DEFAULT_CACHE_CONCURRENCY requests inside every
    # output tile, so the pool must hold that many connections open.
    per_tile = DEFAULT_CACHE_CONCURRENCY if plan is not None and plan.cache else 1
    limits = _pool_limits(config.max_concurrent * per_tile)

    async with httpx.AsyncClient(timeout=config.timeout, limits=limits) as client:
        tasks = [
            _process_tile(
                tile=tile,
                url=url,
                output_dir=output_dir,
                config=config,
                client=client,
                semaphore=semaphore,
                rate_limit_lock=rate_limit_lock,
                last_request_time=last_request_time,
                collection_name=collection_name,
                plan=plan,
                on_message=on_message,
            )
            for tile in tiles
        ]

        for i, coro in enumerate(asyncio.as_completed(tasks)):
            result = await coro
            _update_stats_and_state(
                tile=result.tile,
                succeeded=result.success,
                empty=result.empty,
                bytes_downloaded=result.bytes_downloaded,
                stats=stats,
                resume_state=resume_state,
                index=i,
                total=len(tiles),
                duration=result.duration_seconds,
                error_msg=result.error_msg,
                attempts=result.attempts,
                on_progress=on_progress,
                collection_name=collection_name,
                on_message=on_message,
            )

            # Batch resume state saves
            stats.tiles_since_last_save += 1
            if stats.tiles_since_last_save >= RESUME_SAVE_INTERVAL or not result.success:
                _save_resume_state(resume_state, resume_path)
                stats.tiles_since_last_save = 0

    return stats


def _record_empty_tile(
    tile: TileSpec,
    stats: _ProcessingStats,
    resume_state: ImageServerResumeState,
    index: int,
    total: int,
    duration: float,
    attempts: int,
    on_progress: Callable[[TileProgress], None] | None,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Record a tile that holds no valid pixel."""
    tile_id = tile.get_id()
    stats.tiles_empty += 1
    resume_state.succeeded_tiles.add((tile.x, tile.y))
    stats.tile_results.append(
        TileResult(
            tile_id=tile_id,
            status="empty",
            size_bytes=None,
            duration_seconds=duration,
            output_path=None,
            error=None,
            attempts=attempts,
        )
    )
    emit_message(on_message, "detail", f"Tile {tile_id}: no data [{index + 1}/{total}]")
    if on_progress:
        on_progress(
            TileProgress(
                tile_index=index,
                total_tiles=total,
                tile_id=tile_id,
                status="empty",
            )
        )


def _update_stats_and_state(  # noqa: PLR0913, PLR0917 - one ordered sequence over every ImageServer option
    tile: TileSpec,
    succeeded: bool,
    bytes_downloaded: int,
    stats: _ProcessingStats,
    resume_state: ImageServerResumeState,
    index: int,
    total: int,
    duration: float,
    error_msg: str | None,
    attempts: int,
    on_progress: Callable[[TileProgress], None] | None = None,
    collection_name: str = "tiles",
    empty: bool = False,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Update statistics, resume state, and tile results after processing a tile."""
    tile_id = tile.get_id()

    if empty:
        _record_empty_tile(
            tile,
            stats,
            resume_state,
            index,
            total,
            duration,
            attempts,
            on_progress,
            on_message=on_message,
        )
        return

    if succeeded:
        stats.tiles_downloaded += 1
        stats.total_bytes += bytes_downloaded
        resume_state.succeeded_tiles.add((tile.x, tile.y))

        # Compute relative output path (tile_id already includes "tile_" prefix)
        output_path = f"{collection_name}/{tile_id}/{tile_id}.tif"

        stats.tile_results.append(
            TileResult(
                tile_id=tile_id,
                status="success",
                size_bytes=bytes_downloaded,
                duration_seconds=duration,
                output_path=output_path,
                error=None,
                attempts=attempts,
            )
        )

        emit_message(
            on_message,
            "detail",
            f"Tile {tile_id}: {bytes_downloaded:,} bytes [{index + 1}/{total}]",
        )

        if on_progress:
            on_progress(
                TileProgress(
                    tile_index=index,
                    total_tiles=total,
                    tile_id=tile_id,
                    status="success",
                )
            )
    else:
        stats.tiles_failed += 1
        resume_state.failed_tiles.add((tile.x, tile.y))

        stats.tile_results.append(
            TileResult(
                tile_id=tile_id,
                status="failed",
                size_bytes=None,
                duration_seconds=duration,
                output_path=None,
                error=error_msg,
                attempts=attempts,
            )
        )

        failure_line = f"Tile {tile_id}: failed [{index + 1}/{total}]"
        if error_msg:
            failure_line += f": {error_msg}"
        emit_message(on_message, "error", failure_line)

        if on_progress:
            on_progress(
                TileProgress(
                    tile_index=index,
                    total_tiles=total,
                    tile_id=tile_id,
                    status="failed",
                )
            )


def _validate_collection_name(name: str) -> str:
    """Validate and sanitize collection name to prevent path traversal."""
    # Extract just the base name (strips any path separators or .. components)
    sanitized = Path(name).name

    # Reject empty names or names that are just dots
    if not sanitized or sanitized in (".", ".."):
        raise ValueError(
            f"Invalid collection name: '{name}'. "
            "Collection name cannot be empty or contain path traversal sequences."
        )

    # Reject names with problematic characters for cross-platform compatibility
    invalid_chars = '<>:"|?*'
    for char in invalid_chars:
        if char in sanitized:
            raise ValueError(
                f"Invalid collection name: '{name}'. "
                f"Collection name cannot contain: {invalid_chars}"
            )

    return sanitized


async def _scan_for_empty_blocks(
    url: str,
    tiles: list[TileSpec],
    plan: _TilePlan,
    config: ExtractionConfig,
    *,
    on_message: MessageCallback | None = None,
) -> tuple[list[TileSpec], list[TileSpec]]:
    """Split output tiles into the ones to read and the ones with no data."""
    cache, read_lod = plan.cache, plan.lod
    if cache is None or read_lod is None or not config.coarse_scan:
        return tiles, []

    block_px = max((tile.width_px for tile in tiles), default=0)
    probe_lod = select_probe_lod(cache, read_lod, block_px)
    if probe_lod is None:
        return tiles, []

    emit_message(
        on_message,
        "info",
        f"Scanning level {probe_lod.level} to find the blocks that hold data ({len(tiles)} blocks)",
    )
    in_flight = config.max_concurrent * DEFAULT_CACHE_CONCURRENCY
    semaphore = asyncio.Semaphore(in_flight)

    async def _probe(tile: TileSpec, client: httpx.AsyncClient) -> bool:
        async with semaphore:
            return await probe_block_empty(url, tile, client, cache, probe_lod)

    async with httpx.AsyncClient(timeout=config.timeout, limits=_pool_limits(in_flight)) as client:
        verdicts = await asyncio.gather(*(_probe(tile, client) for tile in tiles))

    keep = [tile for tile, is_empty in zip(tiles, verdicts, strict=True) if not is_empty]
    empty = [tile for tile, is_empty in zip(tiles, verdicts, strict=True) if is_empty]
    if empty:
        emit_message(
            on_message,
            "info",
            f"Skipped {len(empty)} blocks that hold no data at level {probe_lod.level}. "
            "Pass --no-coarse-scan to read every cache tile.",
        )
    return keep, empty


def _record_coarse_empty_tiles(
    tiles: list[TileSpec],
    stats: _ProcessingStats,
    resume_state: ImageServerResumeState,
) -> None:
    """Record the blocks the coarse scan called empty."""
    for tile in tiles:
        stats.tiles_empty += 1
        resume_state.coarse_empty_tiles.add((tile.x, tile.y))
        stats.tile_results.append(
            TileResult(
                tile_id=tile.get_id(),
                status="empty",
                size_bytes=None,
                duration_seconds=None,
                output_path=None,
                error=None,
                attempts=0,
            )
        )


def _clamp_tile_size(
    config: ExtractionConfig,
    metadata: ImageServerMetadata,
    *,
    on_message: MessageCallback | None = None,
) -> ExtractionConfig:
    """Clamp the tile size to the exportImage limits of the service."""
    max_tile_size = min(metadata.max_image_width, metadata.max_image_height)
    if not metadata.export_image_supported or config.tile_size <= max_tile_size:
        return config
    emit_message(
        on_message,
        "warn",
        f"Requested tile size ({config.tile_size}px) exceeds service limit "
        f"({max_tile_size}px). Auto-adjusting to {max_tile_size}px.",
    )
    # Use dataclasses.replace to preserve all fields (including compression)
    return replace(config, tile_size=max_tile_size)


def _report_tile_counts(
    stats: _ProcessingStats,
    report_path: Path,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Report the downloaded, empty, and failed tile counts of a run."""
    emit_message(
        on_message,
        "success",
        f"Extracted {stats.tiles_downloaded} tiles ({stats.total_bytes:,} bytes)",
    )
    if stats.tiles_empty > 0:
        emit_message(on_message, "info", f"Skipped {stats.tiles_empty} tiles that hold no data")
    if stats.tiles_failed > 0:
        emit_message(on_message, "error", f"Failed: {stats.tiles_failed} tiles")
    emit_message(on_message, "info", f"Report: {report_path}")


def _with_redacted_logs(
    function: Callable[P, Coroutine[Any, Any, T]],
) -> Callable[P, Coroutine[Any, Any, T]]:
    """Mask the credentials of the service URL in each log record of the run."""

    @wraps(function)
    async def run(*args: P.args, **kwargs: P.kwargs) -> T:
        with redacted_logs(str(args[0] if args else kwargs["url"])):
            return await function(*args, **kwargs)

    return run


@_with_redacted_logs
async def extract_imageserver(  # noqa: PLR0914, PLR0915, PLR0917 - one ordered sequence over every ImageServer option
    url: str,
    output_dir: Path,
    config: ExtractionConfig | None = None,
    resume: bool = False,
    bbox: tuple[float, float, float, float] | None = None,
    on_progress: Callable[[TileProgress], None] | None = None,
    collection_name: str | None = None,
    bbox_crs: str | None = None,
    license_id: str | None = None,
    license_url: str | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> ExtractionResult:
    """Extract raster tiles from ImageServer to COG files."""
    output_dir = output_dir.resolve()
    if config is None:
        config = ExtractionConfig()

    # Default collection name to 'tiles' if not provided, then validate
    if collection_name is None:
        collection_name = "tiles"
    else:
        collection_name = _validate_collection_name(collection_name)

    validate_extraction_destinations(output_dir, [Path(collection_name)], directory=True)
    validate_extraction_state(
        output_dir, "imageserver-resume.json", "extraction-report.json", "metadata.yaml"
    )
    if not config.raw:
        validate_collection_id(collection_name)
        validate_extraction_catalog(output_dir, [Path(collection_name)])
        require_flat_collections(output_dir, [collection_name])
    start_time = time.monotonic()

    # Setup
    _, portolan_dir = _setup_extraction_dirs(output_dir, collection_name)
    config = _load_effective_config(config, output_dir, on_message=on_message)

    # Discover service
    emit_message(on_message, "info", f"Discovering ImageServer: {redact_credentials(url)}")
    metadata = await discover_imageserver(url, timeout=config.timeout)
    emit_message(
        on_message,
        "info",
        f"Service: {metadata.name} ({metadata.pixel_type}, {metadata.band_count} bands)",
    )

    config = _clamp_tile_size(config, metadata, on_message=on_message)

    # Get service CRS for bbox reprojection
    service_crs = metadata.get_crs_string()

    # Compute tiles
    extent = metadata.full_extent
    if bbox:
        # Reproject bbox to service CRS if needed (auto-detect or explicit via bbox_crs)
        bbox = reproject_bbox_if_needed(bbox, service_crs, bbox_crs=bbox_crs)
        intersected = _intersect_bbox(bbox, extent)
        if intersected is None:
            emit_message(
                on_message,
                "info",
                "User bbox does not intersect service extent - no tiles to extract",
            )
            return _create_empty_result(output_dir)
        extent = intersected

    plan = _plan_tiles(metadata, extent, config, on_message=on_message)
    tiles = plan.tiles
    emit_message(on_message, "info", f"Computed {len(tiles)} tiles to extract")
    _validate_extraction_tiles(output_dir, collection_name, tiles, raw=config.raw)

    if not tiles:
        emit_message(
            on_message, "success", "No tiles to extract (bbox may not intersect service extent)"
        )
        return _create_empty_result(output_dir)

    if config.dry_run:
        emit_message(on_message, "info", f"[DRY RUN] Would extract {len(tiles)} tiles")
        return _create_empty_result(output_dir)

    # Resolve the license before any download. Raw mode writes no catalog, so it needs none.
    resolved_license = (
        None
        if config.raw
        else resolve_harvest_license(
            cli_license=license_id,
            cli_license_url=license_url,
            harvested_license_url=license_url_from_text(metadata.license_info),
        )
    )

    # Resume state
    resume_path = portolan_dir / "imageserver-resume.json"
    grid = TileGrid(
        tile_size=config.tile_size,
        extent=(extent["xmin"], extent["ymin"], extent["xmax"], extent["ymax"]),
    )
    resume_state = _load_or_create_resume_state(
        resume, resume_path, url, grid, on_message=on_message
    )

    # Split before the coarse scan, because resume_state changes during extraction.
    # A tile that a previous run completed stays "skipped", and the scan never probes it.
    pending_tiles, skipped_tile_specs, known_empty_tiles = _split_tiles_for_resume(
        tiles, resume_state, config
    )
    tiles_skipped = len(skipped_tile_specs)
    if tiles_skipped > 0:
        emit_message(on_message, "info", f"Skipping {tiles_skipped} already-completed tiles")
    if known_empty_tiles:
        emit_message(
            on_message,
            "info",
            f"Skipping {len(known_empty_tiles)} blocks that an earlier coarse scan "
            "called empty. Pass --no-coarse-scan to read them again.",
        )

    # Ask a coarse cache level which blocks hold data, before reading any of
    # them at full resolution.
    tiles_to_process, coarse_empty = await _scan_for_empty_blocks(
        url, pending_tiles, plan, config, on_message=on_message
    )
    if plan.cache is not None:
        _warn_on_cache_request_count(tiles_to_process, plan.cache, on_message=on_message)

    # Extract tiles (COG files only, no STAC metadata)
    stats = await _extract_all_tiles(
        tiles_to_process,
        url,
        output_dir,
        config,
        resume_state,
        resume_path,
        on_progress=on_progress,
        collection_name=collection_name,
        plan=plan,
        on_message=on_message,
    )
    _record_coarse_empty_tiles(coarse_empty + known_empty_tiles, stats, resume_state)
    _save_resume_state(resume_state, resume_path)

    # Add skipped tiles to results (computed BEFORE extraction)
    for tile in skipped_tile_specs:
        tile_id = tile.get_id()
        stats.tile_results.append(
            TileResult(
                tile_id=tile_id,
                status="skipped",
                size_bytes=None,
                duration_seconds=None,
                output_path=f"{collection_name}/{tile_id}/{tile_id}.tif",
                error=None,
                attempts=0,
            )
        )

    total_duration = time.monotonic() - start_time

    # Build and save extraction report
    report = build_imageserver_report(
        url=url,
        metadata=metadata,
        tile_results=stats.tile_results,
        total_duration=total_duration,
    )
    report_path = portolan_dir / "extraction-report.json"
    save_imageserver_report(report, report_path)

    # Seed metadata.yaml from extracted service metadata
    _seed_metadata_from_report(output_dir, report, resolved_license, on_message=on_message)

    _report_tile_counts(stats, report_path, on_message=on_message)

    # Auto-init catalog using Portolan API (unless raw mode)
    catalog_initialized = False
    if not config.raw:
        emit_message(on_message, "info", "Initializing Portolan catalog...")
        catalog_initialized = _auto_init_catalog(
            output_dir, metadata.name, collection_name, config.catalog_id, on_message=on_message
        )
        if catalog_initialized:
            emit_message(on_message, "success", "Catalog initialized with STAC metadata")
        else:
            emit_message(on_message, "warn", "No COG files were tracked in the catalog")

    return ExtractionResult(
        output_dir=output_dir,
        tiles_downloaded=stats.tiles_downloaded,
        tiles_skipped=tiles_skipped,
        tiles_failed=stats.tiles_failed,
        tiles_empty=stats.tiles_empty,
        total_bytes=stats.total_bytes,
        catalog_initialized=catalog_initialized,
        report=report,
    )


def _split_tiles_for_resume(
    tiles: list[TileSpec],
    resume_state: ImageServerResumeState,
    config: ExtractionConfig,
) -> tuple[list[TileSpec], list[TileSpec], list[TileSpec]]:
    """Sort the planned tiles into the three groups a resumed run needs."""
    pending: list[TileSpec] = []
    skipped: list[TileSpec] = []
    known_empty: list[TileSpec] = []
    for tile in tiles:
        if should_process_tile(tile.x, tile.y, resume_state, coarse_scan=config.coarse_scan):
            pending.append(tile)
        elif (tile.x, tile.y) in resume_state.succeeded_tiles:
            skipped.append(tile)
        else:
            known_empty.append(tile)
    return pending, skipped, known_empty


def _grid_change_reason(saved: TileGrid, current: TileGrid) -> str:
    """Say what changed between the saved tile grid and this one."""
    if saved.tile_size != current.tile_size:
        return (
            f"The saved run used --tile-size {saved.tile_size}, and this run uses "
            f"--tile-size {current.tile_size}."
        )
    return "The saved run covered another area than this run does."


def _load_or_create_resume_state(
    resume: bool,
    resume_path: Path,
    url: str,
    grid: TileGrid,
    *,
    on_message: MessageCallback | None = None,
) -> ImageServerResumeState:
    """Load existing resume state or create new one."""
    if resume:
        state = load_resume_state(resume_path)
        if state and state.grid is not None and not state.grid.matches(grid):
            emit_message(
                on_message,
                "warn",
                f"{_grid_change_reason(state.grid, grid)} The tile grids differ, so "
                "this run reads every tile again.",
            )
            state = None
        if state:
            emit_message(
                on_message, "info", f"Resuming: {len(state.succeeded_tiles)} tiles already complete"
            )
            state.grid = grid
            return state

    return ImageServerResumeState(
        succeeded_tiles=set(),
        failed_tiles=set(),
        service_url=url,
        started_at=datetime.now(UTC),
        grid=grid,
    )
