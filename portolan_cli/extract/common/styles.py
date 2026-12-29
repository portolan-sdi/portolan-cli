"""Style and legend extraction orchestration for remote services."""

from __future__ import annotations

import json
import re
from codecs import BOM_UTF16_BE, BOM_UTF16_LE
from dataclasses import dataclass
from datetime import date, datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, urlparse, urlunparse

import httpx

from portolan_cli.extract.common.converters.esri import convert_esri_renderer
from portolan_cli.extract.common.converters.sld import (
    SLDConverterError,
    convert_sld,
)
from portolan_cli.extract.common.urls import (
    WFS_REQUEST_PARAMS,
    merge_query,
    redact_credentials,
)
from portolan_cli.extract.redacted_logging import redacting_logger
from portolan_cli.utils import CREDENTIAL_QUERY_PARAMS, mask_credentials
from portolan_core.json_io import write_json_atomic

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

logger = redacting_logger(__name__)

# An element of a WMS or an OWS error, with or without a namespace prefix.
_ERROR_PAGE = re.compile(r"<(?:[\w.-]+:)?(?:Service)?Exception(?:Report)?[\s/>]")


class StyleExtractionError(Exception):
    """Error during style extraction from remote service."""


@dataclass
class ExtractedStyle:
    """Result of style extraction."""

    path: Path | None  # None when nothing in the source style can be drawn
    name: str
    source_format: str
    warnings: list[str]


@dataclass
class ExtractedLegend:
    """Result of legend extraction."""

    path: Path
    name: str
    media_type: str
    width: int | None = None
    height: int | None = None


def _wfs_url_to_wms_path(wfs_url: str) -> tuple[str, str]:
    """Convert WFS URL to WMS path."""
    parsed = urlparse(wfs_url)

    # Try to detect if this is a GeoServer URL and adjust path
    # GeoServer pattern: .../geoserver/wfs -> .../geoserver/wms
    path = parsed.path
    if "/wfs" in path.lower():
        path = path.replace("/wfs", "/wms").replace("/WFS", "/wms")
    elif "/ows" in path.lower():
        path = path.replace("/ows", "/wms").replace("/OWS", "/wms")

    return f"{parsed.scheme}://{parsed.netloc}", path


def _reject_credential_bearing_http_url(url: str) -> None:
    """Refuse to fetch a non-HTTPS URL that carries a credential."""
    parsed = urlparse(url)
    if parsed.scheme == "https":
        return

    query_param_names = {name.lower() for name, _ in parse_qsl(parsed.query)}
    leaked = query_param_names & CREDENTIAL_QUERY_PARAMS
    if leaked:
        raise StyleExtractionError(
            f"Refusing to send credential-bearing query parameter(s) "
            f"{sorted(leaked)} over a non-HTTPS URL "
            f"({redact_credentials(url)}). Use an https:// endpoint."
        )


def _credential_redirect_guard(url: str) -> Callable[[httpx.Request], None]:
    """Build an httpx request hook that checks every hop, redirects included.

    If the initial URL carries a credential, any non-HTTPS hop is rejected.
    """
    carries_credential = False
    try:
        # Probe as plain HTTP so the credential check runs regardless of scheme.
        _reject_credential_bearing_http_url(urlunparse(urlparse(url)._replace(scheme="http")))
    except StyleExtractionError:
        carries_credential = True

    def hook(request: httpx.Request) -> None:
        if carries_credential and request.url.scheme != "https":
            raise StyleExtractionError(
                "Refusing to send a credential-bearing request to a non-HTTPS URL "
                f"({redact_credentials(str(request.url))})."
            )

    return hook


def _guarded_get(url: str, timeout: float) -> httpx.Response:
    """GET a URL, following redirects with the credential redirect guard applied."""
    with httpx.Client(
        timeout=timeout,
        follow_redirects=True,
        event_hooks={"request": [_credential_redirect_guard(url)]},
    ) as client:
        response = client.get(url)
        response.raise_for_status()
        return response


def _build_wms_getstyles_url(wfs_url: str, layer_name: str) -> str:
    """Build WMS GetStyles URL from WFS endpoint."""
    parsed = urlparse(wfs_url)
    _, path = _wfs_url_to_wms_path(wfs_url)

    # Build GetStyles parameters
    params = {
        "service": "WMS",
        "version": "1.1.1",
        "request": "GetStyles",
        "layers": layer_name,
    }

    # An API key survives. WFS request parameters go.
    return merge_query(urlunparse(parsed._replace(path=path)), params, drop=WFS_REQUEST_PARAMS)


def _build_wms_getlegendgraphic_url(wfs_url: str, layer_name: str) -> str:
    """Build WMS GetLegendGraphic URL from WFS endpoint."""
    parsed = urlparse(wfs_url)
    _, path = _wfs_url_to_wms_path(wfs_url)

    # Build GetLegendGraphic parameters
    params = {
        "service": "WMS",
        "version": "1.1.1",
        "request": "GetLegendGraphic",
        "layer": layer_name,
        "format": "image/png",
    }

    # An API key survives. WFS request parameters go.
    return merge_query(urlunparse(parsed._replace(path=path)), params, drop=WFS_REQUEST_PARAMS)


def _fetch_wms_style(url: str, timeout: float = 30.0) -> bytes:
    """Fetch SLD XML from WMS GetStyles request."""
    _reject_credential_bearing_http_url(url)

    try:
        response = _guarded_get(url, timeout)
        content_type = response.headers.get("content-type", "")

        # A server can send an error page as XML, so look for the error first.
        if _ERROR_PAGE.search(response.text):
            # An error page can quote the request URL with its key.
            raise StyleExtractionError(
                redact_credentials(f"WMS GetStyles returned error: {response.text[:200]}")
            )

        # The bytes keep the encoding that the XML declares.
        if "xml" in content_type or response.text.strip().startswith("<?xml"):
            return response.content

        raise StyleExtractionError(f"Unexpected content type from WMS GetStyles: {content_type}")

    except httpx.HTTPStatusError as e:
        raise StyleExtractionError(
            f"WMS GetStyles request failed: HTTP {e.response.status_code}"
        ) from e
    except httpx.RequestError as e:
        raise StyleExtractionError(redact_credentials(f"WMS GetStyles request failed: {e}")) from e


def _write_style_file(
    style_dict: dict[str, Any],
    collection_path: Path,
    name: str,
    warnings: list[str],
) -> Path:
    """Write a style to the styles directory, with the list of what the conversion lost."""
    if warnings:
        # MapLibre ignores the root ``metadata`` of a style.
        style_dict = {**style_dict, "metadata": {"portolan:conversion_warnings": warnings}}
    styles_dir = collection_path / "styles"
    styles_dir.mkdir(parents=True, exist_ok=True)

    style_path = styles_dir / f"{name}.json"
    write_json_atomic(style_path, style_dict)

    return style_path


def _write_source_sld(sld_xml: bytes, collection_path: Path, name: str) -> bytes:
    """Keep the publisher's SLD beside the converted style, and return it without credentials."""
    sld_path = collection_path / "styles" / f"{name}.sld"
    sld_path.parent.mkdir(parents=True, exist_ok=True)
    # These codecs keep a byte order mark as a character. Without one, the first character is "<".
    marks = {BOM_UTF16_LE: "utf-16-le", BOM_UTF16_BE: "utf-16-be"}
    marks |= {"<".encode(codec): codec for codec in marks.values()}
    encoding = marks.get(sld_xml[:2], "utf-8")
    # A byte that is not UTF-8 comes back as it was, in a file of any other encoding.
    text = mask_credentials(sld_xml.decode(encoding, "surrogateescape"))
    kept = text.encode(encoding, "surrogateescape")
    sld_path.write_bytes(kept)
    return kept


def _read_schema(collection_path: Path) -> tuple[dict[str, type], set[str]]:
    """Return the column types and the kinds of geometry of the extracted data, when known."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_core.trace import count

    data_file = next(iter(sorted(collection_path.glob("*.parquet"))), None)
    if data_file is None:
        return {}, set()
    count("parquet.opens")

    def python_type(kind: pa.DataType) -> type:
        if pa.types.is_dictionary(kind):
            kind = kind.value_type
        if pa.types.is_string(kind) or pa.types.is_large_string(kind):
            return str
        if pa.types.is_integer(kind):
            return int
        if pa.types.is_floating(kind) or pa.types.is_decimal(kind):
            return float
        if pa.types.is_timestamp(kind):
            return datetime
        if pa.types.is_date(kind):
            return date
        return bool if pa.types.is_boolean(kind) else object

    schema = pq.read_schema(data_file)
    geo = json.loads((schema.metadata or {}).get(b"geo", b"{}"))
    column = geo.get("columns", {}).get(geo.get("primary_column"), {})
    # Such as ``MultiPolygon Z``.
    kinds = {kind.split()[0].removeprefix("Multi") for kind in column.get("geometry_types", [])}
    return {field.name: python_type(field.type) for field in schema}, kinds


def extract_wms_style(
    wfs_url: str,
    layer_name: str,
    collection_path: Path,
    *,
    source_layer: str | None = None,
    style_name: str = "default",
    timeout: float = 30.0,
) -> ExtractedStyle | None:
    """Convert the WMS GetStyles SLD of a layer to a MapLibre style, and keep the SLD.

    Returns None when the service gives no SLD.
    """
    # Build source layer name
    if source_layer is None:
        # Strip workspace prefix like "geonode:"
        source_layer = layer_name.rsplit(":", maxsplit=1)[-1] if ":" in layer_name else layer_name

    # Build WMS URL
    wms_url = _build_wms_getstyles_url(wfs_url, layer_name)
    logger.debug("Fetching WMS style from: %s", redact_credentials(wms_url))

    try:
        sld_xml = _fetch_wms_style(wms_url, timeout=timeout)
    except StyleExtractionError as e:
        logger.warning("Could not fetch WMS style for %s: %s", layer_name, e)
        return None

    # The style and its warnings quote the SLD, so they come from the copy without credentials.
    sld_xml = _write_source_sld(sld_xml, collection_path, style_name)
    columns, geometries = _read_schema(collection_path)
    try:
        style, warnings = convert_sld(
            sld_xml, source_layer, columns=columns, geometries=geometries, return_warnings=True
        )
    except SLDConverterError as e:
        logger.warning("Could not convert SLD for %s: %s", layer_name, e)
        return ExtractedStyle(None, style_name, "sld", [f"The style is not converted: {e}"])

    for warning in warnings:
        logger.warning("SLD conversion warning for %s: %s", layer_name, warning)

    style_path = _write_style_file(style, collection_path, style_name, warnings)
    logger.info("Wrote style to %s", style_path)

    return ExtractedStyle(
        path=style_path,
        name=style_name,
        source_format="sld",
        warnings=warnings,
    )


def extract_esri_style(
    layer_json: dict[str, Any],
    collection_path: Path,
    *,
    source_layer: str | None = None,
    style_name: str = "default",
) -> ExtractedStyle | None:
    """Convert the ESRI renderer of a layer to a Mapbox GL JSON style file."""
    # Extract renderer from drawingInfo
    drawing_info = layer_json.get("drawingInfo", {})
    renderer = drawing_info.get("renderer")

    if not renderer:
        logger.debug("No renderer found in ESRI layer JSON")
        return None

    # Get source layer name
    if source_layer is None:
        source_layer = layer_json.get("name", "data")

    # Convert to Mapbox GL
    try:
        style, warnings = convert_esri_renderer(renderer, source_layer, return_warnings=True)
    except Exception as e:
        logger.warning("Could not convert ESRI renderer: %s", e)
        return None

    for warning in warnings:
        logger.warning("ESRI conversion warning: %s", warning)

    # Write style file
    style_path = _write_style_file(style, collection_path, style_name, warnings)
    logger.info("Wrote style to %s", style_path)

    return ExtractedStyle(
        path=style_path,
        name=style_name,
        source_format="esri",
        warnings=warnings,
    )


# Legend extraction


def _fetch_wms_legend(url: str, timeout: float = 30.0) -> bytes | None:
    """Fetch legend image bytes from WMS GetLegendGraphic request."""
    try:
        _reject_credential_bearing_http_url(url)

        response = _guarded_get(url, timeout)
        content_type = response.headers.get("content-type", "")

        # Check for image/png response
        if "image/png" in content_type:
            return response.content

        # Some servers return image without proper content-type
        # Check for PNG magic bytes
        if response.content.startswith(b"\x89PNG"):
            return response.content

        logger.warning("Unexpected content type from WMS GetLegendGraphic: %s", content_type)
        return None

    except httpx.HTTPStatusError as e:
        logger.warning("WMS GetLegendGraphic request failed: HTTP %s", e.response.status_code)
        return None
    except httpx.RequestError as e:
        logger.warning("WMS GetLegendGraphic request failed: %s", redact_credentials(str(e)))
        return None
    except StyleExtractionError as e:
        logger.warning("%s", e)
        return None


def _write_legend_file(
    legend_bytes: bytes,
    collection_path: Path,
    name: str,
) -> Path:
    """Write legend PNG to collection's legends directory."""
    legends_dir = collection_path / "legends"
    legends_dir.mkdir(parents=True, exist_ok=True)

    legend_path = legends_dir / f"{name}.png"
    legend_path.write_bytes(legend_bytes)

    return legend_path


def extract_wms_legend(
    wfs_url: str,
    layer_name: str,
    collection_path: Path,
    *,
    legend_name: str = "source",
    timeout: float = 30.0,
) -> ExtractedLegend | None:
    """Extract legend from WMS GetLegendGraphic and save to legends/ directory."""
    # Build WMS GetLegendGraphic URL
    legend_url = _build_wms_getlegendgraphic_url(wfs_url, layer_name)
    logger.debug("Fetching WMS legend from: %s", redact_credentials(legend_url))

    # Fetch legend image
    legend_bytes = _fetch_wms_legend(legend_url, timeout=timeout)
    if legend_bytes is None:
        logger.warning("Could not fetch WMS legend for %s", layer_name)
        return None

    # Write legend file
    legend_path = _write_legend_file(legend_bytes, collection_path, legend_name)
    logger.info("Wrote legend to %s", legend_path)

    return ExtractedLegend(
        path=legend_path,
        name=legend_name,
        media_type="image/png",
    )
