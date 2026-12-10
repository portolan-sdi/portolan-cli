"""The public API for Portolan plugins.

A plugin imports from this module and from ``portolan_cli.hookspecs``, and
from nothing else in ``portolan_cli``. Both follow semantic versioning. A
change that removes a name or breaks its signature needs a major release.

Each name loads from its module when a plugin reads it, so ``import
portolan_cli.api`` loads no Click and no geospatial library. A plugin can import
it at module level. Every read resolves the source module again, as a
function-level import does, so a test that patches the source module reaches
the plugin.

Groups:

- Hooks: ``hookimpl``, ``EnrichContext``.
- Format handlers: ``FormatHandler``, ``FormatMetadata``, ``FormatContext``.
- Versioning backends: ``VersioningBackend``, ``DriftReport``,
  ``SchemaFingerprint``, ``PostAddContext``, ``PostAddItemContext``,
  ``Version``, ``Asset``, ``SchemaInfo``, ``parse_version``, ``get_backend``,
  ``compute_checksum``.
- Catalogs: ``find_catalog_root``, ``get_setting``, ``write_json_atomic``.
- Extractors: ``Extractor``, ``ExtractionReport``.
- Layer sources: ``LayerSource``, ``Discovery``, ``LayerRef``,
  ``LayerMetadata``, ``SourceLink``, ``LayerSourceOptions``,
  ``EmptyLayerError``, ``ExtractedMetadata``, ``run_layer_extraction``,
  ``extractor_from``.
- Remote storage: ``upload_file``, ``download_file``, ``delete_file``,
  ``PullResult``, ``S3Settings``, ``resolve_s3_settings``.
- Retries: ``RetryConfig``, ``retry_with_backoff``, ``is_transient_status``.
  A backend that talks to a catalog server over HTTP retries with the same
  rule the extractors apply.
- Terminal output: ``success``, ``info``, ``warn``, ``error``, ``detail``.
- JSON output for commands: ``success_envelope``, ``error_envelope``,
  ``ErrorDetail``. A command writes ``envelope.to_json()`` to stdout.
- Published strings: ``sanitize_published_string`` drops credentials and
  local paths from a value before it goes into a published file.
- Warnings: ``PluginWarning``.
- Timings: ``span``. A stage wrapped in it shows in ``--timings`` output.
- Format handler helpers: the converters, metadata readers, describe and
  inspect helpers, thumbnails, validation, and partitioning that the built-in
  format handlers in ``portolan_cli.formats_builtin`` use. A plugin handler
  for a similar format can use them too.
- STAC builders: ``create_item``, ``create_collection``,
  ``add_projection_extension``, ``add_vector_extension``,
  ``add_raster_extension``, ``add_table_extension``, ``wgs84_bbox``. They
  build pystac objects with no catalog folder.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from portolan_cli.lazy_exports import lazy_exports

if TYPE_CHECKING:
    from portolan_cli.backends import get_backend
    from portolan_cli.backends.protocol import (
        DriftReport,
        PostAddContext,
        PostAddItemContext,
        SchemaFingerprint,
        VersioningBackend,
    )
    from portolan_cli.catalog import find_catalog_root
    from portolan_cli.convert import (
        validate_cog,
        validate_geoparquet,
        write_raster_thumbnail,
    )
    from portolan_cli.extract.common.report import ExtractionReport
    from portolan_cli.extract.common.retry import (
        RetryConfig,
        is_transient_status,
        retry_with_backoff,
    )
    from portolan_cli.extract.common.source import (
        Discovery,
        EmptyLayerError,
        LayerMetadata,
        LayerRef,
        LayerSource,
        LayerSourceOptions,
        SourceLink,
        extractor_from,
        run_layer_extraction,
    )
    from portolan_cli.extract.common.urls import sanitize_published_string
    from portolan_cli.finalization import aggregate_table_extension
    from portolan_cli.formats import is_geoparquet
    from portolan_cli.hookspecs import EnrichContext, hookimpl
    from portolan_cli.inspect import FileInfo, inspect_cog, inspect_geoparquet
    from portolan_cli.json_output import ErrorDetail, error_envelope, success_envelope
    from portolan_cli.metadata.cog import extract_cog_metadata
    from portolan_cli.metadata.flatgeobuf import extract_flatgeobuf_metadata
    from portolan_cli.metadata.geoparquet import extract_geoparquet_metadata
    from portolan_cli.metadata.pmtiles import extract_pmtiles_metadata
    from portolan_cli.metadata_extraction import ExtractedMetadata
    from portolan_cli.output import detail, error, info, success, warn
    from portolan_cli.partitioning import partition_vector_file
    from portolan_cli.plugins.extractors import Extractor
    from portolan_cli.plugins.formats import FormatContext, FormatHandler, FormatMetadata
    from portolan_cli.plugins.manager import PluginWarning
    from portolan_cli.preparation import (
        convert_raster,
        convert_vector,
        describe_raster_item,
        describe_vector_item,
        wgs84_bbox,
    )
    from portolan_cli.stac import (
        add_projection_extension,
        add_raster_extension,
        add_table_extension,
        add_vector_extension,
        create_collection,
        create_item,
    )
    from portolan_cli.sync.download import download_file
    from portolan_cli.sync.pull import PullResult
    from portolan_cli.sync.upload import S3Settings, delete_file, resolve_s3_settings, upload_file
    from portolan_core.checksums import compute_checksum
    from portolan_core.config import get_setting
    from portolan_core.errors import InvalidOutputError
    from portolan_core.format_families import RASTER_EXTENSIONS, VECTOR_EXTENSIONS, is_geojson
    from portolan_core.json_io import write_json_atomic
    from portolan_core.trace import span
    from portolan_core.versions import Asset, SchemaInfo, Version, parse_version

__all__ = [
    "RASTER_EXTENSIONS",
    "VECTOR_EXTENSIONS",
    "Asset",
    "Discovery",
    "DriftReport",
    "EmptyLayerError",
    "EnrichContext",
    "ErrorDetail",
    "ExtractedMetadata",
    "ExtractionReport",
    "Extractor",
    "FileInfo",
    "FormatContext",
    "FormatHandler",
    "FormatMetadata",
    "InvalidOutputError",
    "LayerMetadata",
    "LayerRef",
    "LayerSource",
    "LayerSourceOptions",
    "PluginWarning",
    "PostAddContext",
    "PostAddItemContext",
    "PullResult",
    "RetryConfig",
    "S3Settings",
    "SchemaFingerprint",
    "SchemaInfo",
    "SourceLink",
    "Version",
    "VersioningBackend",
    "add_projection_extension",
    "add_raster_extension",
    "add_table_extension",
    "add_vector_extension",
    "aggregate_table_extension",
    "compute_checksum",
    "convert_raster",
    "convert_vector",
    "create_collection",
    "create_item",
    "delete_file",
    "describe_raster_item",
    "describe_vector_item",
    "detail",
    "download_file",
    "error",
    "error_envelope",
    "extract_cog_metadata",
    "extract_flatgeobuf_metadata",
    "extract_geoparquet_metadata",
    "extract_pmtiles_metadata",
    "extractor_from",
    "find_catalog_root",
    "get_backend",
    "get_setting",
    "hookimpl",
    "info",
    "inspect_cog",
    "inspect_geoparquet",
    "is_geojson",
    "is_geoparquet",
    "is_transient_status",
    "parse_version",
    "partition_vector_file",
    "resolve_s3_settings",
    "retry_with_backoff",
    "run_layer_extraction",
    "sanitize_published_string",
    "span",
    "success",
    "success_envelope",
    "upload_file",
    "validate_cog",
    "validate_geoparquet",
    "warn",
    "wgs84_bbox",
    "write_json_atomic",
    "write_raster_thumbnail",
]

_EXPORTS = {
    "Asset": "portolan_core.versions",
    "Discovery": "portolan_cli.extract.common.source",
    "DriftReport": "portolan_cli.backends.protocol",
    "EmptyLayerError": "portolan_cli.extract.common.source",
    "EnrichContext": "portolan_cli.hookspecs",
    "ErrorDetail": "portolan_cli.json_output",
    "ExtractedMetadata": "portolan_cli.metadata_extraction",
    "ExtractionReport": "portolan_cli.extract.common.report",
    "Extractor": "portolan_cli.plugins.extractors",
    "FileInfo": "portolan_cli.inspect",
    "FormatContext": "portolan_cli.plugins.formats",
    "FormatHandler": "portolan_cli.plugins.formats",
    "FormatMetadata": "portolan_cli.plugins.formats",
    "InvalidOutputError": "portolan_core.errors",
    "LayerMetadata": "portolan_cli.extract.common.source",
    "LayerRef": "portolan_cli.extract.common.source",
    "LayerSource": "portolan_cli.extract.common.source",
    "LayerSourceOptions": "portolan_cli.extract.common.source",
    "PluginWarning": "portolan_cli.plugins.manager",
    "PostAddContext": "portolan_cli.backends.protocol",
    "PostAddItemContext": "portolan_cli.backends.protocol",
    "PullResult": "portolan_cli.sync.pull",
    "RASTER_EXTENSIONS": "portolan_core.format_families",
    "RetryConfig": "portolan_cli.extract.common.retry",
    "S3Settings": "portolan_cli.sync.upload",
    "SchemaFingerprint": "portolan_cli.backends.protocol",
    "SchemaInfo": "portolan_core.versions",
    "SourceLink": "portolan_cli.extract.common.source",
    "VECTOR_EXTENSIONS": "portolan_core.format_families",
    "Version": "portolan_core.versions",
    "VersioningBackend": "portolan_cli.backends.protocol",
    "add_projection_extension": "portolan_cli.stac",
    "add_raster_extension": "portolan_cli.stac",
    "add_table_extension": "portolan_cli.stac",
    "add_vector_extension": "portolan_cli.stac",
    "aggregate_table_extension": "portolan_cli.finalization",
    "compute_checksum": "portolan_core.checksums",
    "convert_raster": "portolan_cli.preparation",
    "convert_vector": "portolan_cli.preparation",
    "create_collection": "portolan_cli.stac",
    "create_item": "portolan_cli.stac",
    "delete_file": "portolan_cli.sync.upload",
    "describe_raster_item": "portolan_cli.preparation",
    "describe_vector_item": "portolan_cli.preparation",
    "detail": "portolan_cli.output",
    "download_file": "portolan_cli.sync.download",
    "error": "portolan_cli.output",
    "error_envelope": "portolan_cli.json_output",
    "extract_cog_metadata": "portolan_cli.metadata.cog",
    "extract_flatgeobuf_metadata": "portolan_cli.metadata.flatgeobuf",
    "extract_geoparquet_metadata": "portolan_cli.metadata.geoparquet",
    "extract_pmtiles_metadata": "portolan_cli.metadata.pmtiles",
    "extractor_from": "portolan_cli.extract.common.source",
    "find_catalog_root": "portolan_cli.catalog",
    "get_backend": "portolan_cli.backends",
    "get_setting": "portolan_core.config",
    "hookimpl": "portolan_cli.hookspecs",
    "info": "portolan_cli.output",
    "inspect_cog": "portolan_cli.inspect",
    "inspect_geoparquet": "portolan_cli.inspect",
    "is_geojson": "portolan_core.format_families",
    "is_geoparquet": "portolan_cli.formats",
    "is_transient_status": "portolan_cli.extract.common.retry",
    "parse_version": "portolan_core.versions",
    "partition_vector_file": "portolan_cli.partitioning",
    "resolve_s3_settings": "portolan_cli.sync.upload",
    "retry_with_backoff": "portolan_cli.extract.common.retry",
    "run_layer_extraction": "portolan_cli.extract.common.source",
    "sanitize_published_string": "portolan_cli.extract.common.urls",
    "span": "portolan_core.trace",
    "success": "portolan_cli.output",
    "success_envelope": "portolan_cli.json_output",
    "upload_file": "portolan_cli.sync.upload",
    "validate_cog": "portolan_cli.convert",
    "validate_geoparquet": "portolan_cli.convert",
    "warn": "portolan_cli.output",
    "wgs84_bbox": "portolan_cli.preparation",
    "write_json_atomic": "portolan_core.json_io",
    "write_raster_thumbnail": "portolan_cli.convert",
}


__getattr__, __dir__ = lazy_exports(__name__, _EXPORTS, __all__, globals(), cache=False)
