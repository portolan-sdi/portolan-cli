"""WFS extraction through the shared LayerSource driver."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from portolan_cli.extract.common.completeness import (
    check_rows,
    has_column,
    shared_id_warnings,
)
from portolan_cli.extract.common.orchestrator_base import parquet_row_count
from portolan_cli.extract.common.report import MetadataExtracted
from portolan_cli.extract.common.retry import PermanentError
from portolan_cli.extract.common.source import (
    Discovery,
    EmptyLayerError,
    LayerFetch,
    LayerMetadata,
    LayerRef,
    LayerSourceOptions,
    SourceLink,
    run_layer_extraction,
)
from portolan_cli.extract.common.styles import extract_wms_legend, extract_wms_style
from portolan_cli.extract.common.urls import merge_query, redact_credentials
from portolan_cli.extract.wfs.discovery import LayerInfo, WFSDiscoveryResult, discover_layers
from portolan_cli.extract.wfs.metadata import public_keywords
from portolan_cli.extract.wfs.placement import (
    Box,
    IgnoredCrsError,
    MisreadBboxError,
    Placement,
    check_placement,
    crs_label,
    parse_crs,
    reproject_file,
    rows_outside,
    same_crs,
    transform_box,
)
from portolan_cli.extract.wfs.query import WFSQuery, negotiate_crs
from portolan_cli.input_hardening import InputValidationError
from portolan_core.errors import PortolanError
from portolan_core.licensing import license_url_from_text

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.progress import (
        LayerProgressCallback,
        MessageCallback,
    )
    from portolan_cli.extract.common.report import ExtractionReport
    from portolan_cli.extract.csw.models import ISOMetadata
    from portolan_cli.extract.wfs.metadata import WFSMetadata

logger = logging.getLogger(__name__)

_ROW_OPTIONS = (
    "--sort-by sets the order of the pages, --page-size their size, and --limit the rows. "
    "--bbox reads one area, and --exclude-layers leaves the layer out."
)
_PART_OPTIONS = (
    "--bbox reads one area. Extract the layer in parts that each have fewer rows than that, "
    "or use --exclude-layers to leave it out."
)
_FORMAT_ERRORS = ("outputformat", "failed to parse", "expected a feature collection")


@dataclass
class ExtractionOptions:
    """Options for WFS extraction."""

    workers: int = 1
    retries: int = 3
    timeout: float = 300.0  # 5 minutes per layer (gpio has 10min internal timeout)
    resume: bool = False
    raw: bool = False
    dry_run: bool = False
    no_styles: bool = False
    wfs_version: str = "auto"
    output_crs: str | None = None
    bbox: tuple[float, float, float, float] | None = None
    limit: int | None = None
    page_size: int = 100000
    auto_tile: bool = True
    sort_by: str | None = None
    allow_incomplete: bool = False
    license: str | None = None
    license_url: str | None = None
    catalog_id: str | None = None


class UnreadableFormatError(PortolanError):
    """Raised when the server and geoparquet-io share no output format.

    Error code: PRTLN-EXT005
    """

    code = "PRTLN-EXT005"


@dataclass(frozen=True)
class WFSLayer:
    """What ``fetch`` and the metadata methods need for one WFS layer."""

    info: LayerInfo
    version: str


class WFSLayerSource:
    """A WFS endpoint as a ``LayerSource``."""

    name = "wfs"
    summary = "OGC Web Feature Service layers."

    def __init__(self, options: ExtractionOptions | None = None) -> None:
        self.options = options or ExtractionOptions()
        # Smaller pages for the next attempt at a layer whose request timed out.
        self._page_sizes: dict[str, int] = {}
        # Layers that the server does not send in the output CRS that it offers.
        self._ignored_crs: set[str] = set()
        # Layers with too few rows in an earlier attempt. A second one settles it.
        self._short: set[str] = set()

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:  # noqa: ARG002 - LayerSource signature
        """Negotiate the version, list the layers, and read the service metadata."""
        output_crs = self.options.output_crs
        target = parse_crs(output_crs) if output_crs else None
        if output_crs and (target is None or not target.to_authority()):
            raise InputValidationError(
                f"The output CRS {output_crs!r} is not a known CRS. Use a code such as EPSG:4326."
            )
        version = _negotiate_version(source, self.options.wfs_version)
        logger.debug("Using WFS version: %s", version)
        if self.options.sort_by and version == "1.0.0":
            logger.warning("WFS 1.0.0 has no sort order, so --sort-by has no effect.")
        return self.discovery_from(source, discover_layers(source, version=version), version)

    def discovery_from(
        self,
        source: str,
        found: WFSDiscoveryResult,
        version: str,
    ) -> Discovery:
        """Turn a GetCapabilities result into the driver's ``Discovery``."""
        metadata = _build_metadata(source, found)
        # The service of many layers describes itself. Only the report keeps that text.
        single = len(found.layers) == 1
        title, description = _derive_catalog_titles(found) if single else (None, None)
        seed = replace(
            _report_metadata_to_wfs_metadata(metadata),
            service_abstract=description,
            keywords=public_keywords(found.keywords, [found.layers[0].name]) if single else None,
        )
        # GetCapabilities carries the licence in Fees and AccessConstraints.
        license_text = "; ".join(part for part in (found.fees, found.access_constraints) if part)
        return Discovery(
            source_url=source,
            layers=[
                LayerRef(
                    id=layer.id,
                    name=layer.name,
                    data=WFSLayer(layer, version),
                    source_identity=(source, layer.typename),
                    source_options={
                        "limit": self.options.limit,
                        "bbox": list(self.options.bbox) if self.options.bbox else None,
                        "output_crs": self.options.output_crs,
                        "sort_by": self.options.sort_by,
                        "wfs_version": version,
                        "page_size": self.options.page_size,
                        "auto_tile": self.options.auto_tile,
                    },
                )
                for layer in found.layers
            ],
            metadata=metadata,
            catalog_seed=seed.to_extracted(),
            license_url=license_url_from_text(license_text),
            catalog_title=title,
            catalog_description=description,
            root_metadata=(title, description) if title or description else None,
        )

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> LayerFetch:
        """Write the layer, and check its rows, its CRS, and its location."""
        if layer.name not in self._ignored_crs:
            query = self._query(source, layer.data, self.options.output_crs)
            try:
                return self._fetch(query, layer, dest)
            except IgnoredCrsError as err:
                self._ignored_crs.add(layer.name)
                logger.warning("Layer %s: %s", layer.name, redact_credentials(str(err)))
        # In the default CRS the file keeps its true label, which the checks need.
        return self._fetch(self._query(source, layer.data, None), layer, dest)

    def _fetch(self, query: WFSQuery, layer: LayerRef, dest: Path) -> LayerFetch:
        """Download one query, and try the other forms of its bbox when no row fits."""
        try:
            return self._download(query, layer, dest)
        except (EmptyLayerError, MisreadBboxError):
            # A server can read the bbox in an axis order that its label does not say.
            for other in query.other_bbox_forms():
                try:
                    return self._download(other, layer, dest)
                except (EmptyLayerError, MisreadBboxError):
                    continue
                except Exception as err:
                    # Only a server that rejects this form, and counts no rows, has none to give.
                    if not _is_rejection(err) or other.count():
                        raise
                    shown = redact_credentials(str(err))
                    logger.debug("No rows with bbox %s: %s", other.bbox_parameter(), shown)
            raise

    def _download(self, query: WFSQuery, layer: LayerRef, dest: Path) -> LayerFetch:
        """Write the rows of one query, and compare them with the server's count."""
        wfs_layer: WFSLayer = layer.data
        before = query.count()
        sent = query.bbox_parameter()
        if sent:
            logger.info("Layer %s: sending bbox %s", layer.name, sent)
        try:
            rows = self._convert(query, dest)
        except EmptyLayerError:
            rows = 0
        except Exception as err:
            if _is_timeout(err):
                self._shrink_pages(query, before)
            raise
        if not rows and not before:
            where = f"matches the bbox {sent}" if sent else "came back"
            raise EmptyLayerError(f"No feature of {layer.name} {where}.")
        repeated, proven = query.repeated(dest, rows) if rows else (0, True)
        next_row = (
            query.next_row(dest, rows)
            if rows >= (before or 1) and not (repeated and proven)
            else None
        )
        after = query.count()
        check, incomplete = check_rows(
            layer.name,
            before=before,
            after=after,
            returned=rows,
            repeated=repeated,
            proven=proven,
            limit=query.limit,
            next_row=next_row,
            retry_short=self._first_short(layer.name, rows, before),
            options=_PART_OPTIONS if next_row == "found" else _ROW_OPTIONS,
        )
        warnings = list(check.warnings)
        if not repeated and has_column(dest, "gml_id"):
            warnings += shared_id_warnings(dest, "gml_id")
        placed = self._place(query, wfs_layer.info, dest)
        if placed["placement"] == "outside_extent":
            warnings.append(str(placed.pop("placement_detail")))
        request = {"wfs_version": wfs_layer.version, **placed}
        return LayerFetch(rows, check, request, tuple(warnings), incomplete)

    def _first_short(self, name: str, rows: int, count: int | None) -> bool:
        """Tell if this is the first download of the layer with fewer rows than the count."""
        first = name not in self._short
        if count and rows < count:
            self._short.add(name)
        return first

    def _place(self, query: WFSQuery, info: LayerInfo, dest: Path) -> dict[str, str | None]:
        """Check the CRS and the location, and return them for the report."""
        output_crs = self.options.output_crs
        target = parse_crs(output_crs) if output_crs else None
        requested = parse_crs(query.crs)
        found = Placement.read(dest)
        outcome, detail = check_placement(info, requested, found, query.declared_crs)
        if query.bbox and requested and found.bounds:
            self._check_bbox(query, dest, transform_box(query.bbox, requested, found.crs))
        returned = found.label
        if target is not None and not same_crs(target, found.crs):
            logger.warning(
                "The server does not send layer %s in %s. Reprojecting it from %s.",
                info.name,
                output_crs,
                found.label,
            )
            # gpio ignores an output CRS that the layer does not offer.
            # https://github.com/geoparquet/geoparquet-io/issues/1540
            reproject_file(dest, target)
            found = Placement.read(dest)
        facts: dict[str, str | None] = {
            "requested_crs": crs_label(requested) if requested else query.crs,
            "returned_crs": returned,
            "published_crs": found.label,
            "axis_order": "xy",
            "placement": outcome,
        }
        if query.bbox:
            facts["bbox"] = query.bbox_parameter()
        if query.sort_by:
            facts["sort_by"] = query.sort_by
        # The bbox check fails swapped rows, so a wide extent needs no notice then.
        if detail and (outcome == "outside_extent" or not query.bbox):
            facts["placement_detail"] = detail
        return facts

    @staticmethod
    def _check_bbox(query: WFSQuery, dest: Path, box: Box) -> None:
        """Fail when the server did not apply the bbox to the rows that it sent."""
        outside = rows_outside(dest, box, 0.0)
        # A server can apply the box in the native CRS of the layer, which turns and widens it.
        # Rows near the box are fine when others lie in it. The second axis order has no excuse.
        if query.axis_order == "auto" and outside < parquet_row_count(dest):
            outside = rows_outside(dest, box, 1.0)
        if outside:
            raise MisreadBboxError(
                f"{outside:,} rows of {query.typename} lie outside the bbox. "
                f"The server ignored or misread {query.bbox_parameter()}."
            )

    def _query(self, source: str, layer: WFSLayer, output_crs: str | None) -> WFSQuery:
        """Build the query with the request CRS that geoparquet-io picks for the layer."""
        options = self.options
        typename = layer.info.typename
        crs = negotiate_crs(layer.info.crs_list, output_crs)
        bbox, requested = options.bbox, parse_crs(crs)
        target = parse_crs(options.output_crs) if options.output_crs else None
        if bbox and requested and target:
            # The user gives the bbox in the output CRS, which the layer need not offer.
            bbox = transform_box(bbox, target, requested)
        return WFSQuery(
            source=source,
            typename=typename,
            version=layer.version,
            crs=crs,
            bbox=bbox,
            limit=options.limit,
            page_size=self._page_sizes.get(typename, options.page_size),
            advertised_formats=tuple(layer.info.output_formats),
            output_crs=output_crs if requested and target and same_crs(requested, target) else None,
            sort_by=options.sort_by if layer.version != "1.0.0" else None,
        )

    def _shrink_pages(self, query: WFSQuery, rows: int | None) -> None:
        """Ask for a quarter of the rows per request in the next attempt."""
        sizes = (query.page_size, rows, query.limit)
        smaller = max(min(size for size in sizes if size) // 4, 1)
        self._page_sizes[query.typename] = smaller
        logger.warning(
            "The request for %s timed out. The next attempt asks for %d rows per page.",
            query.typename,
            smaller,
        )

    def _convert(self, query: WFSQuery, dest: Path) -> int:
        """Write the layer with geoparquet-io's ``convert_wfs_to_geoparquet``."""
        from geoparquet_io.core.wfs import convert_wfs_to_geoparquet

        options = self.options
        try:
            convert_wfs_to_geoparquet(
                service_url=query.source,
                typename=query.typename,
                output_file=str(dest),
                version=query.version,
                bbox=query.bbox,
                axis_order=query.axis_order,
                output_crs=query.output_crs,
                strict_crs=query.output_crs is not None,
                limit=query.limit,
                page_size=query.page_size,
                auto_tile=options.auto_tile,
                sort_by=query.sort_by,
                overwrite=True,  # Resume decides what to fetch again
            )
        except Exception as err:
            if _is_empty_layer_error(str(err)):
                raise EmptyLayerError(str(err)) from err
            if "ignored srsName" in str(err) or str(err).startswith("Coordinate mismatch"):
                raise IgnoredCrsError(str(err)) from err
            if "srsname" in str(err).lower():
                # https://github.com/geoparquet/geoparquet-io/issues/1539
                raise PermanentError(
                    f"{err} geoparquet-io sends srsName as a URN, and some servers accept only "
                    "the EPSG: form. Try --wfs-version 1.0.0, which sends no srsName."
                ) from err
            if "valid UTF-8" in str(err):
                raise PermanentError(
                    f"The response for layer {query.typename} is not valid UTF-8, and "
                    f"geoparquet-io reads only UTF-8. {err}"
                ) from err
            if _is_format_error(str(err)):
                asked = query.requested_format() or "the server's default format"
                offered = ", ".join(query.advertised_formats) or "none"
                raise UnreadableFormatError(
                    f"{err} Requested output format: {asked}. Advertised formats: {offered}."
                ) from err
            raise
        return parquet_row_count(dest)

    def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata:
        """Prefer the layer's ISO 19139 record. Fall back to GetCapabilities."""
        info: LayerInfo = layer.data.info
        layer_url = self._layer_url(source, info.name)
        iso = _try_fetch_iso_metadata(info.metadata_urls)
        if iso is not None and iso.has_useful_metadata():
            record = replace(
                iso.to_extracted_metadata(layer_url),
                processing_notes=f"Extracted from WFS layer: {info.name}. "
                f"Metadata from ISO 19139 record: {iso.file_identifier}",
            )
            return LayerMetadata(
                title=iso.title,
                description=iso.abstract,
                record=record,
                record_label="ISO metadata",
            )
        return LayerMetadata(
            title=info.title,
            description=info.abstract,
            keywords=public_keywords(info.keywords, [info.name]),
            source_url=layer_url,
        )

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> list[str]:
        """Write the WMS style and legend of the layer. Return what the style lost."""
        if self.options.no_styles:
            return []
        style = extract_wms_style(
            wfs_url=source,
            layer_name=layer.name,
            collection_path=collection_dir,
            source_layer=collection_dir.name,
        )
        if style:
            logger.debug("Extracted style for %s: %s", layer.name, style.path)
        warnings = list(style.warnings) if style else []
        try:
            legend = extract_wms_legend(
                wfs_url=source, layer_name=layer.name, collection_path=collection_dir
            )
        except OSError as error:
            return [*warnings, f"The legend is not written: {error}"]
        if legend:
            logger.debug("Extracted legend for %s: %s", layer.name, legend.path)
        return warnings

    def source_link(self, source: str, layer: LayerRef) -> SourceLink:
        """Link to a GetFeature request for the layer."""
        return SourceLink(
            href=self._layer_url(source, layer.name), title=f"Source WFS layer: {layer.name}"
        )

    @staticmethod
    def _layer_url(source: str, typename: str) -> str:
        return merge_query(
            source, {"service": "WFS", "request": "GetFeature", "typename": typename}
        )


def driver_options(
    options: ExtractionOptions,
    layer_filter: list[str] | None,
    layer_exclude: list[str] | None,
) -> LayerSourceOptions:
    """Map WFS options to the driver's options.

    ``timeout`` is the per-layer deadline of a parallel run.
    """
    return LayerSourceOptions(
        layer_filter=layer_filter,
        layer_exclude=layer_exclude,
        resume=options.resume,
        dry_run=options.dry_run,
        raw=options.raw,
        retries=options.retries,
        workers=options.workers,
        layer_timeout=options.timeout,
        catalog_id=options.catalog_id,
        license=options.license,
        license_url=options.license_url,
        allow_incomplete=options.allow_incomplete,
    )


def extract_wfs_catalog(
    url: str,
    output_dir: Path,
    *,
    layer_filter: list[str] | None = None,
    layer_exclude: list[str] | None = None,
    options: ExtractionOptions | None = None,
    on_progress: LayerProgressCallback | None = None,
    on_message: MessageCallback | None = None,
) -> ExtractionReport:
    """Extract layers from a WFS service to a Portolan catalog."""
    options = options or ExtractionOptions()
    report = run_layer_extraction(
        WFSLayerSource(options),
        url,
        output_dir,
        driver_options(options, layer_filter, layer_exclude),
        on_progress=on_progress,
        on_message=on_message,
    )
    wide = sum("placement_detail" in (layer.request or {}) for layer in report.layers)
    if wide:
        logger.warning(
            "The position of %d %s is not verified, because the known extent is so wide that it "
            "also holds the data with latitude and longitude swapped. The report has the details.",
            wide,
            "layer" if wide == 1 else "layers",
        )
    return report


def _build_metadata(url: str, discovery_result: WFSDiscoveryResult | None) -> MetadataExtracted:
    """Build MetadataExtracted from discovery result."""
    if not discovery_result:
        return MetadataExtracted(
            source_url=url,
            description=None,
            attribution=None,
            keywords=None,
            producer=None,
            processing_notes=None,
            known_issues=None,
            license_info_raw=None,
        )

    processing_notes = None
    if discovery_result.service_title:
        processing_notes = f"WFS service: {discovery_result.service_title}"

    return MetadataExtracted(
        source_url=url,
        description=discovery_result.service_abstract,
        attribution=discovery_result.provider,
        keywords=discovery_result.keywords,
        # GetCapabilities names a point of contact, never an author.
        producer=None,
        processing_notes=processing_notes,
        known_issues=None,
        license_info_raw=discovery_result.access_constraints,
    )


def _is_timeout(error: BaseException) -> bool:
    """Check for a request that the server or a gateway gave up on."""
    text = str(error).lower()
    return "http 504" in text or "error 504" in text or "timeout" in text or "timed out" in text


def _is_rejection(error: Exception) -> bool:
    """Check for a request that the server refuses, by HTTP status or by an error document."""
    refused = re.search(r"HTTP (error )?4(?!08|29)\d\d", str(error))
    return refused is not None or isinstance(error, UnreadableFormatError)


def _is_format_error(message: str) -> bool:
    """Check for a response that geoparquet-io cannot read, or an outputFormat rejection."""
    text = message.lower()
    return any(part in text for part in _FORMAT_ERRORS)


def _is_empty_layer_error(error_msg: str | None) -> bool:
    """Check if an error message indicates an empty WFS layer."""
    if not error_msg:
        return False
    # gpio has no EmptyLayerError yet: https://github.com/geoparquet/geoparquet-io/issues/448
    return "No features returned" in error_msg


def _negotiate_version(url: str, wfs_version: str) -> str:
    """Negotiate WFS version with the server."""
    if wfs_version != "auto":
        return wfs_version

    try:
        from geoparquet_io.core.wfs import negotiate_wfs_version

        version, _ = negotiate_wfs_version(url, preferred_version="auto")
        return str(version)
    except ImportError:
        # Fallback if gpio doesn't have negotiate_wfs_version
        return "1.1.0"
    except Exception as e:
        logger.warning("Version negotiation failed, using 1.1.0: %s", redact_credentials(str(e)))
        return "1.1.0"


def _derive_catalog_titles(
    discovery_result: WFSDiscoveryResult | None,
) -> tuple[str | None, str | None]:
    """Derive filtered catalog title/description from the WFS discovery result."""
    from portolan_cli.extract.wfs.metadata import is_boilerplate_description
    from portolan_cli.stac import is_technical_name

    service_title = discovery_result.service_title if discovery_result else None
    service_description = discovery_result.service_abstract if discovery_result else None

    def _should_filter(text: str | None) -> bool:
        return is_technical_name(text) or is_boilerplate_description(text)

    filtered_title = None if _should_filter(service_title) else service_title
    filtered_description = None if _should_filter(service_description) else service_description
    return filtered_title, filtered_description


def _report_metadata_to_wfs_metadata(
    report_metadata: MetadataExtracted,
) -> WFSMetadata:
    """Convert report MetadataExtracted back to WFSMetadata."""
    from portolan_cli.extract.wfs.metadata import WFSMetadata

    return WFSMetadata(
        source_url=report_metadata.source_url,
        service_abstract=report_metadata.description,
        provider_name=report_metadata.attribution,
        keywords=report_metadata.keywords,
        access_constraints=report_metadata.license_info_raw,
    )


def _try_fetch_iso_metadata(
    metadata_urls: list[dict[str, Any]] | None,
) -> ISOMetadata | None:
    """Try to fetch ISO 19139 metadata from MetadataURLs."""
    if not metadata_urls:
        return None

    from portolan_cli.extract.csw import fetch_metadata_for_layer

    return fetch_metadata_for_layer(metadata_urls, timeout=30.0)
