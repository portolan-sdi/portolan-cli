"""WFS extraction through the shared LayerSource driver."""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from portolan_cli.extract.common.completeness import check_rows, has_column, repeated_rows
from portolan_cli.extract.common.orchestrator_base import parquet_row_count
from portolan_cli.extract.common.report import MetadataExtracted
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
from portolan_core.licensing import license_url_from_text

if TYPE_CHECKING:
    from pathlib import Path

    import pyarrow as pa

    from portolan_cli.extract.common.progress import (
        LayerProgressCallback,
        MessageCallback,
    )
    from portolan_cli.extract.common.report import ExtractionReport
    from portolan_cli.extract.csw.models import ISOMetadata
    from portolan_cli.extract.wfs.metadata import WFSMetadata

logger = logging.getLogger(__name__)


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
    license: str | None = None
    license_url: str | None = None
    catalog_id: str | None = None


@dataclass(frozen=True)
class WFSLayer:
    """What ``fetch`` and the metadata methods need for one WFS layer."""

    info: LayerInfo
    version: str


def _unstable_id(feature_id: object) -> bool:
    """Check for a missing id, or one that GeoServer makes up per request (``layer.fid-1a_2b``)."""
    return not feature_id or ".fid-" in f".{feature_id}"


@dataclass(frozen=True)
class WFSQuery:
    """The one set of predicates that the count and the download of a layer share."""

    source: str
    typename: str
    version: str
    crs: str
    bbox: tuple[float, float, float, float] | None
    page_size: int

    @classmethod
    def of(cls, source: str, layer: WFSLayer, options: ExtractionOptions) -> WFSQuery:
        """Build the query with the request CRS that geoparquet-io picks for the layer."""
        from geoparquet_io.core.wfs import _negotiate_crs

        offered = layer.info.crs_list
        advertised = SimpleNamespace(crs_list=offered, default_crs=offered[0] if offered else None)
        crs = _negotiate_crs(advertised, options.output_crs)
        return cls(source, layer.info.typename, layer.version, crs, options.bbox, options.page_size)

    def count(self) -> int | None:
        """Return the server's row count, or None. WFS 2.0.0 first, as geoparquet-io does."""
        from geoparquet_io.core.wfs import _get_feature_count

        for version in dict.fromkeys(("2.0.0", self.version)):
            if version == "1.0.0":  # It has no resultType=hits.
                continue
            found = _get_feature_count(
                self.source,
                self.typename,
                version,
                bbox=self.bbox,
                crs=self.crs,
                warn_on_failure=False,
            )
            if found is not None:
                return int(found)
        return None

    def repeated(self, path: Path, rows: int) -> tuple[int, bool]:
        """Count the repeated rows of a download, and tell if the feature ids prove it."""
        import pyarrow.parquet as pq

        if has_column(path, "gml_id"):
            return repeated_rows(path, "gml_id"), True
        equal = repeated_rows(path)
        if not equal:
            return 0, True
        # GeoJSON output has no feature id. Two source rows can be equal, so read the ids.
        try:
            again = self._with_ids(rows)
        except Exception as err:  # gpio cannot read features that have no id
            logger.debug("No feature ids for %s: %s", self.typename, redact_credentials(str(err)))
            return equal, False
        ids = again.column("_wfs_fid") if "_wfs_fid" in again.column_names else None
        if ids is None or again.num_rows != rows or any(_unstable_id(i) for i in ids.to_pylist()):
            return equal, False
        plain = path.with_name(f"{path.stem}.ids.parquet")
        try:
            pq.write_table(again, plain)
            repeated = repeated_rows(plain, "_wfs_fid")
            pq.write_table(again.drop_columns(["_wfs_fid"]), plain)
            # A clean second read does not clear a first read with more equal rows.
            return repeated or max(equal - repeated_rows(plain), 0), True
        finally:
            plain.unlink(missing_ok=True)

    def _with_ids(self, rows: int) -> pa.Table:
        """Read the layer again with the request of the download, and keep the feature ids."""
        from geoparquet_io.core.wfs import (
            _detect_best_output_format,
            fetch_all_features_duckdb,
            get_layer_info,
        )

        info = get_layer_info(self.source, self.typename, self.version)
        table: pa.Table = fetch_all_features_duckdb(
            self.source,
            self.typename,
            self.version,
            bbox=self.bbox,
            crs=self.crs,
            page_size=self.page_size,
            extract_fid=True,
            sort_by=info.sortable_attribute if self.version != "1.0.0" else None,
            total_count=rows,
            output_format=_detect_best_output_format(info.available_formats),
        )
        return table


class WFSLayerSource:
    """A WFS endpoint as a ``LayerSource``."""

    name = "wfs"
    summary = "OGC Web Feature Service layers."

    def __init__(self, options: ExtractionOptions | None = None) -> None:
        self.options = options or ExtractionOptions()
        # Smaller pages for the next attempt at a layer whose request timed out.
        self._page_sizes: dict[str, int] = {}

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:  # noqa: ARG002 - LayerSource signature
        """Negotiate the version, list the layers, and read the service metadata."""
        version = _negotiate_version(source, self.options.wfs_version)
        logger.debug("Using WFS version: %s", version)
        return self.discovery_from(source, discover_layers(source, version=version), version)

    def discovery_from(
        self,
        source: str,
        found: WFSDiscoveryResult,
        version: str,
    ) -> Discovery:
        """Turn a GetCapabilities result into the driver's ``Discovery``."""
        metadata = _build_metadata(source, found)
        title, description = _derive_catalog_titles(found)
        # GetCapabilities carries the licence in Fees and AccessConstraints.
        license_text = "; ".join(part for part in (found.fees, found.access_constraints) if part)
        return Discovery(
            source_url=source,
            layers=[
                LayerRef(id=layer.id, name=layer.name, data=WFSLayer(layer, version))
                for layer in found.layers
            ],
            metadata=metadata,
            catalog_seed=_report_metadata_to_wfs_metadata(metadata).to_extracted(),
            license_url=license_url_from_text(license_text),
            catalog_title=title,
            catalog_description=description,
            root_metadata=(title, description),
        )

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> LayerFetch:
        """Write the layer, and compare the rows with the server's count."""
        wfs_layer: WFSLayer = layer.data
        limit = self.options.limit
        query = WFSQuery.of(source, wfs_layer, self.options)
        before = query.count()
        try:
            rows = self._convert(source, wfs_layer, dest)
        except EmptyLayerError:
            if not before:
                raise
            rows = 0
        except Exception as err:
            if _is_timeout(err):
                self._shrink_pages(wfs_layer.info.typename, before)
            raise
        after = query.count()
        repeated, proven = query.repeated(dest, rows) if rows else (0, True)
        check = check_rows(
            layer.name,
            before=before,
            after=after,
            returned=rows,
            repeated=repeated,
            proven=proven,
            limit=limit,
        )
        return LayerFetch(rows, check, {"wfs_version": wfs_layer.version}, check.warnings)

    def _shrink_pages(self, typename: str, rows: int | None) -> None:
        """Ask for a quarter of the rows per request in the next attempt."""
        current = self._page_sizes.get(typename, self.options.page_size)
        smaller = max(min(current, rows or current) // 4, 1)
        self._page_sizes[typename] = smaller
        logger.warning(
            "The request for %s timed out. The next attempt asks for %d rows per page.",
            typename,
            smaller,
        )

    def _convert(self, source: str, wfs_layer: WFSLayer, dest: Path) -> int:
        """Write the layer with geoparquet-io's ``convert_wfs_to_geoparquet``."""
        from geoparquet_io.core.wfs import convert_wfs_to_geoparquet

        options = self.options
        try:
            convert_wfs_to_geoparquet(
                service_url=source,
                typename=wfs_layer.info.typename,
                output_file=str(dest),
                version=wfs_layer.version,
                bbox=options.bbox,
                output_crs=options.output_crs,
                limit=options.limit,
                page_size=self._page_sizes.get(wfs_layer.info.typename, options.page_size),
                auto_tile=options.auto_tile,
                overwrite=True,  # Resume decides what to fetch again
            )
        except Exception as err:
            if _is_empty_layer_error(str(err)):
                raise EmptyLayerError(str(err)) from err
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
            keywords=info.keywords,
            source_url=layer_url,
        )

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        """Write the WMS style and legend of the layer."""
        if self.options.no_styles:
            return
        style = extract_wms_style(
            wfs_url=source,
            layer_name=layer.name,
            collection_path=collection_dir,
            source_layer=collection_dir.name,
        )
        if style:
            logger.debug("Extracted style for %s: %s", layer.name, style.path)
        legend = extract_wms_legend(
            wfs_url=source, layer_name=layer.name, collection_path=collection_dir
        )
        if legend:
            logger.debug("Extracted legend for %s: %s", layer.name, legend.path)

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
    return run_layer_extraction(
        WFSLayerSource(options),
        url,
        output_dir,
        driver_options(options, layer_filter, layer_exclude),
        on_progress=on_progress,
        on_message=on_message,
    )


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
