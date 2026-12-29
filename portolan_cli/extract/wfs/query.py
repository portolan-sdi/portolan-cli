"""The one GetFeature query that the count and the download of a WFS layer share."""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from portolan_cli.extract.common.completeness import has_column, repeated_rows
from portolan_cli.extract.common.urls import redact_credentials

if TYPE_CHECKING:
    from pathlib import Path

    import pyarrow as pa

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WFSQuery:
    """The layer, the predicates, and the paging of one download."""

    source: str
    typename: str
    version: str
    crs: str
    bbox: tuple[float, float, float, float] | None  # x,y in ``crs``
    limit: int | None
    page_size: int
    axis_order: str = "auto"
    advertised_formats: tuple[str, ...] = ()
    sort_by: str | None = None

    def requested_format(self) -> str | None:
        """Return the outputFormat that geoparquet-io picks. None takes the server's default."""
        from geoparquet_io.core.wfs import _detect_best_output_format

        # geoparquet-io does not read the format list of WFS 1.0.0 capabilities.
        known = [] if self.version == "1.0.0" else list(self.advertised_formats)
        found: str | None = _detect_best_output_format(known)
        return found

    def bbox_parameter(self) -> str | None:
        """Return the bbox as the request sends it, with its CRS label."""
        from geoparquet_io.core.wfs import _build_bbox_param

        if self.bbox is None:
            return None
        return str(_build_bbox_param(self.bbox, self.crs, self.version, self.axis_order))

    def other_bbox_forms(self) -> list[WFSQuery]:
        """Return the query with each other axis order or label that the bbox can have."""
        if self.bbox is None or self.version == "1.0.0":
            return []
        others = [replace(self, axis_order=order) for order in ("latlon", "xy")]
        return [query for query in others if query.bbox_parameter() != self.bbox_parameter()]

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
                axis_order=self.axis_order,
                warn_on_failure=False,
            )
            if found is not None:
                return int(found)
        return None

    def repeated(self, path: Path, rows: int) -> tuple[int, bool]:
        """Count the repeated rows of a download, and tell if the feature ids prove it."""
        import pyarrow.parquet as pq

        if has_column(path, "gml_id"):
            if _stable(pq.read_table(path, columns=["gml_id"]).column("gml_id")):
                return repeated_rows(path, "gml_id"), True
            equal = repeated_rows(path, ignore="gml_id")
            return equal, equal == 0
        equal = repeated_rows(path)
        if not equal:
            return 0, True
        # GeoJSON output has no feature id. Two source rows can be equal, so read the ids.
        try:
            again = self._with_ids(rows)
        except Exception as err:  # gpio cannot read features that have no id
            logger.debug("No feature ids for %s: %s", self.typename, redact_credentials(str(err)))
            return equal, False
        # GML with no gml:id at all gives no id column.
        has_ids = "_wfs_fid" in again.column_names
        if not has_ids or again.num_rows != rows or not _stable(again.column("_wfs_fid")):
            return equal, False
        plain = path.with_name(f"{path.stem}.ids.parquet")
        try:
            pq.write_table(again, plain)
            # A clean second read does not clear a first read with more equal rows.
            fewer = equal - repeated_rows(plain, ignore="_wfs_fid")
            return repeated_rows(plain, "_wfs_fid") or max(fewer, 0), True
        finally:
            plain.unlink(missing_ok=True)

    def declared_crs(self) -> str | None:
        """Read one feature, and return the CRS that the response declares."""
        from geoparquet_io.core.wfs import _read_server_crs

        try:
            sample = replace(self, limit=1)._with_ids(1)
        except Exception as err:  # the CRS is only a fact for the report
            logger.debug("No CRS sample for %s: %s", self.typename, redact_credentials(str(err)))
            return None
        declared: str | None = _read_server_crs(sample)
        return declared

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
            max_features=self.limit,
            bbox=self.bbox,
            crs=self.crs,
            page_size=self.page_size,
            axis_order=self.axis_order,
            extract_fid=True,
            sort_by=self.sort_by or (None if self.version == "1.0.0" else info.sortable_attribute),
            total_count=rows,
            output_format=_detect_best_output_format(info.available_formats),
        )
        return table


def negotiate_crs(offered: list[str], output_crs: str | None) -> str:
    """Return the request CRS that geoparquet-io picks from the CRSs of a layer."""
    from geoparquet_io.core.wfs import _negotiate_crs

    advertised = SimpleNamespace(crs_list=offered, default_crs=offered[0] if offered else None)
    return str(_negotiate_crs(advertised, output_crs))


def _stable(ids: pa.ChunkedArray[Any]) -> bool:
    """Check that each row has an id, and that GeoServer did not make it up (``.fid-1a_2b``)."""
    return all(value and ".fid-" not in f".{value}" for value in ids.to_pylist())
