"""Carto extraction through the shared LayerSource driver."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from portolan_cli.extract.carto.discovery import (
    CartoDiscoveryError,
    CartoDiscoveryResult,
    CartoTableInfo,
    discover_carto_tables,
    quote_table_identifier,
    table_has_geometry,
    tables_from_names,
)
from portolan_cli.extract.common.orchestrator_base import parquet_row_count
from portolan_cli.extract.common.report import MetadataExtracted
from portolan_cli.extract.common.source import (
    Discovery,
    LayerMetadata,
    LayerRef,
    LayerSourceOptions,
    SourceLink,
    assign_paths,
    filter_refs,
    run_layer_extraction,
    slugify,
)
from portolan_cli.extract.redacted_logging import redacted_logs

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.progress import (
        LayerProgressCallback,
        MessageCallback,
    )
    from portolan_cli.extract.common.report import ExtractionReport

logger = logging.getLogger(__name__)

_GLOB_CHARS = ("*", "?", "[")

_NON_SPATIAL_NOTE = (
    "Non-spatial table (no geometry column); will be extracted as plain Parquet "
    "into a tabular collection."
)


@dataclass
class ExtractionOptions:
    """Options for Carto extraction."""

    workers: int = 1
    retries: int = 3
    timeout: float = 120.0
    resume: bool = False
    raw: bool = False
    dry_run: bool = False
    where: str | None = None
    bbox: tuple[float, float, float, float] | None = None
    limit: int | None = None
    include_cols: str | None = None
    exclude_cols: str | None = None
    # repr=False: an options repr reaches tracebacks and logs.
    api_key: str | None = field(default=None, repr=False)
    license: str | None = None
    license_url: str | None = None
    catalog_id: str | None = None


def _build_table_query_url(sql_api_url: str, table_name: str) -> str:
    """Build a SQL API URL that selects a table (used as a provenance via-link)."""
    query = f"SELECT * FROM {quote_table_identifier(table_name)}"  # noqa: S608 - the identifier is quoted
    return f"{sql_api_url}?{urlencode({'q': query})}"


def _discover_tables(
    url: str,
    layer_filter: list[str] | None,
    options: ExtractionOptions,
) -> CartoDiscoveryResult:
    """Enumerate account tables, falling back to explicit names if enumeration fails."""
    try:
        return discover_carto_tables(url, api_key=options.api_key, timeout=options.timeout)
    except CartoDiscoveryError:
        literal = [p for p in (layer_filter or []) if not any(c in p for c in _GLOB_CHARS)]
        if not literal:
            raise
        logger.warning(
            "Carto table enumeration failed; falling back to explicit tables: %s", literal
        )
        return tables_from_names(url, literal, api_key=options.api_key, timeout=options.timeout)


def _build_metadata(source_url: str, account_name: str | None) -> MetadataExtracted:
    """Build the harvested-metadata block for the report."""
    attribution = f"Carto account: {account_name}" if account_name else None
    return MetadataExtracted(
        source_url=source_url,
        description=None,
        attribution=attribution,
        keywords=None,
        producer=None,
        processing_notes=None,
        known_issues=None,
        license_info_raw=None,
    )


class CartoLayerSource:
    """A Carto SQL API account as a ``LayerSource``. Each table is a layer."""

    name = "carto"
    summary = "Carto SQL API tables."

    def __init__(self, options: ExtractionOptions | None = None) -> None:
        self.options = options or ExtractionOptions()

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        """List and filter the tables, then probe the kept ones for geometry."""
        found = _discover_tables(source, options.layer_filter, self.options)
        sql_api_url = found.service_url
        # A table ID is a list position, which another table can change. The name is stable.
        slugs = [slugify(table.name) for table in found.tables]
        paths = assign_paths([(s, t.name) for s, t in zip(slugs, found.tables, strict=True)])
        refs = filter_refs(
            [
                LayerRef(
                    id=table.id,
                    name=table.name,
                    path=path,
                    plain_path=slug,
                    data=table,
                    source_identity=(sql_api_url, table.name),
                )
                for table, slug, path in zip(found.tables, slugs, paths, strict=True)
            ],
            options.layer_filter,
            options.layer_exclude,
        )
        layers = []
        for ref in refs:
            table: CartoTableInfo = ref.data
            table.has_geometry = table_has_geometry(
                sql_api_url, table.name, api_key=self.options.api_key, timeout=self.options.timeout
            )
            notes = () if table.has_geometry else (_NON_SPATIAL_NOTE,)
            layers.append(
                replace(
                    ref,
                    notes=notes,
                    source_options={
                        "limit": self.options.limit,
                        "bbox": list(self.options.bbox) if self.options.bbox else None,
                        "where": self.options.where,
                        "include_cols": self.options.include_cols,
                        "exclude_cols": self.options.exclude_cols,
                        "geometry": table.has_geometry,
                    },
                )
            )
        return self.discovery_from(found, layers)

    @staticmethod
    def discovery_from(found: CartoDiscoveryResult, layers: list[LayerRef]) -> Discovery:
        """Build the driver's ``Discovery`` for a Carto account."""
        from portolan_cli.extract.carto.metadata import extract_carto_metadata

        sql_api_url = found.service_url
        return Discovery(
            source_url=sql_api_url,
            layers=layers,
            metadata=_build_metadata(sql_api_url, found.account_name),
            catalog_seed=extract_carto_metadata(sql_api_url, found.account_name).to_extracted(),
            catalog_title=found.account_name,
            filtered=True,
        )

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
        """Write the table with geoparquet-io's ``convert_carto_to_geoparquet``."""
        from geoparquet_io.core import carto as gpio_carto

        table: CartoTableInfo = layer.data
        options = self.options
        gpio_carto.convert_carto_to_geoparquet(
            url=source,
            table_name=table.name,
            output_file=str(dest),
            where=options.where,
            bbox=options.bbox if table.has_geometry else None,
            limit=options.limit,
            include_cols=options.include_cols,
            exclude_cols=options.exclude_cols,
            api_key=options.api_key,
            timeout=options.timeout,
            overwrite=True,
            geometry=table.has_geometry,
        )
        return parquet_row_count(dest)

    def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata:
        """Seed table provenance. Carto has no per-table description."""
        return LayerMetadata(source_url=_build_table_query_url(source, layer.name))

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        """Carto publishes no styles."""

    def source_link(self, source: str, layer: LayerRef) -> SourceLink:
        """Link to a SQL API query that selects the table."""
        return SourceLink(
            href=_build_table_query_url(source, layer.name),
            title=f"Source Carto table: {layer.name}",
        )


def extract_carto_catalog(
    url: str,
    output_dir: Path,
    *,
    layer_filter: list[str] | None = None,
    layer_exclude: list[str] | None = None,
    options: ExtractionOptions | None = None,
    on_progress: LayerProgressCallback | None = None,
    on_message: MessageCallback | None = None,
) -> ExtractionReport:
    """Extract tables from a Carto account into a Portolan catalog."""
    options = options or ExtractionOptions()
    # gpio enforces the per-table timeout, so the driver sets no deadline.
    driver = LayerSourceOptions(
        layer_filter=layer_filter,
        layer_exclude=layer_exclude,
        resume=options.resume,
        dry_run=options.dry_run,
        raw=options.raw,
        retries=options.retries,
        workers=options.workers,
        catalog_id=options.catalog_id,
        license=options.license,
        license_url=options.license_url,
    )
    with redacted_logs(url, options.api_key):
        return run_layer_extraction(
            CartoLayerSource(options),
            url,
            output_dir,
            driver,
            on_progress=on_progress,
            on_message=on_message,
        )
