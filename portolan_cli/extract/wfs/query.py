"""The one GetFeature query that the count and the download of a WFS layer share."""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from portolan_cli.extract.common.completeness import NextRow, has_column, holds, repeated_rows
from portolan_cli.extract.common.urls import redact_credentials
from portolan_core.trace import count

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
    output_crs: str | None = None  # set when the layer offers it, so ``crs`` is the same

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
        """Return the server's row count. None when no version gives one above 0."""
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
            if found:  # Some servers answer 0 in place of "unknown".
                return int(found)
        return None

    def repeated(self, path: Path, rows: int) -> tuple[int, bool]:
        """Count the repeated rows of a download, and tell if the feature ids prove it."""
        import pyarrow.parquet as pq

        if has_column(path, "gml_id"):
            count("parquet.opens")
            if _stable(pq.read_table(path, columns=["gml_id"]).column("gml_id")):
                return repeated_rows(path), True
            equal = repeated_rows(path, ignore="gml_id")
            return equal, equal == 0
        equal = repeated_rows(path)
        if not equal:
            return 0, True
        # GeoJSON output has no feature id. Two source rows can be equal, so read the ids.
        try:
            again = self._read(rows, ids=True)
        except Exception as err:
            # gpio cannot read features that have no id: https://github.com/geoparquet/geoparquet-io/issues/1538
            logger.debug("No feature ids for %s: %s", self.typename, redact_credentials(str(err)))
            return equal, False
        # GML with no gml:id at all gives no id column.
        has_ids = "_wfs_fid" in again.column_names
        if not has_ids or again.num_rows != rows or not _stable(again.column("_wfs_fid")):
            return equal, False
        plain = path.with_name(f"{path.stem}.ids.parquet")
        try:
            pq.write_table(again, plain)
            # Equal rows that a clean second read does not have come from a repeated page.
            fewer = equal - repeated_rows(plain, ignore="_wfs_fid")
            return repeated_rows(plain) or max(fewer, 0), True
        finally:
            plain.unlink(missing_ok=True)

    def next_row(self, path: Path, rows: int, *, extra: bool) -> NextRow | None:
        """Ask for the row after the last one. A server can limit its rows and its count alike.

        ``extra`` means more rows than the count. Without it, only a round number is suspicious.
        """
        from geoparquet_io.core.wfs import _build_wfs_url, _fetch_wfs_page

        if rows == self.limit or self.version == "1.0.0" or (rows % 10 and not extra):
            return None
        output = self.requested_format()

        def row_at(start: int, sort_by: str | None) -> pa.Table:
            url = _build_wfs_url(
                self.source,
                self.typename,
                self.version,
                max_features=1,
                start_index=start,
                bbox=self.bbox,
                crs=self.crs,
                axis_order=self.axis_order,
                sort_by=sort_by,
                output_format=output,
            )
            page: pa.Table = _fetch_wfs_page(url, max_retries=1, output_format=output)
            return page

        def ask(sort_by: str | None) -> NextRow:
            try:
                found = row_at(rows, sort_by)
            except Exception as err:  # a server with no paging gives no answer
                logger.debug("No row after %d: %s", rows, redact_credentials(str(err)))
                return "no_answer"
            if not found.num_rows:
                return "none"
            shape = found.column("geometry")[0].as_py()
            # A server that ignores startIndex sends its first row, which gpio can have repaired.
            if shape is None:
                return "unclear"
            held = holds(path, "geometry", shape)
            try:
                first = row_at(0, sort_by).column("geometry")[0].as_py()
            except Exception:
                if held:
                    return "unclear"
                raise
            if shape == first:
                return "no_answer"
            # In another order, a row of the download can stand for a missing one.
            return "unclear" if held else "found"

        # geoparquet-io sorts a download only when it reads pages, and does not say if it did.
        unsorted = ask(None)
        if unsorted in {"none", "found"}:
            return unsorted
        attribute = self._sort_attribute()
        if attribute is None:
            return "unclear"
        in_order = ask(attribute)
        return "unclear" if in_order == "no_answer" and unsorted == "unclear" else in_order

    def _sort_attribute(self) -> str | None:
        """Return the attribute that geoparquet-io sorts pages by. None when it is unknown."""
        from geoparquet_io.core.wfs import get_layer_info

        if self.sort_by:
            return self.sort_by
        try:
            info = get_layer_info(self.source, self.typename, self.version)
        except Exception as err:
            logger.debug("No order for %s: %s", self.typename, redact_credentials(str(err)))
            return None
        found: str | None = info.sortable_attribute
        return found

    def declared_crs(self) -> str | None:
        """Read one feature, and return the CRS that the response declares."""
        from geoparquet_io.core.wfs import _read_server_crs

        sample = replace(self, limit=1)._read(1, ids=False)
        declared: str | None = _read_server_crs(sample)
        return declared

    def _read(self, rows: int, *, ids: bool) -> pa.Table:
        """Read the layer again with the request of the download, with the feature ids or not."""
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
            extract_fid=ids,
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
