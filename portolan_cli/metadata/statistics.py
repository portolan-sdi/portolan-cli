"""Statistics extraction module for raster bands and parquet columns."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq
import rasterio
from rasterio import Statistics as RasterioStats

from portolan_core.trace import count


def _serialize_stat_value(value: Any) -> Any:
    """Convert a statistic value to JSON-serializable form."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


@dataclass
class BandStatistics:
    """Statistics for a single raster band."""

    minimum: float
    maximum: float
    mean: float
    stddev: float
    valid_percent: float | None = None
    band_index: int | None = None  # Zero-based index, including gaps in cached reads.

    def to_stac_dict(self) -> dict[str, float]:
        """Format for STAC bands[].statistics.

        Returns only the core STAC statistics fields (no valid_percent).
        """
        return {
            "minimum": self.minimum,
            "maximum": self.maximum,
            "mean": self.mean,
            "stddev": self.stddev,
        }


@dataclass
class ColumnStatistics:
    """Statistics for a Parquet column."""

    name: str
    min_value: Any | None = None
    max_value: Any | None = None
    null_count: int = 0

    def to_stac_dict(self) -> dict[str, Any]:
        """Format for STAC table:columns[].statistics."""
        result: dict[str, Any] = {}
        if self.min_value is not None:
            result["minimum"] = _serialize_stat_value(self.min_value)
        if self.max_value is not None:
            result["maximum"] = _serialize_stat_value(self.max_value)
        if self.null_count > 0:
            result["null_count"] = self.null_count
        return result


def extract_band_statistics(
    path: Path,
    *,
    mode: Literal["cached", "approx", "exact"] = "approx",
) -> list[BandStatistics]:
    """Extract band statistics from a COG/raster file."""
    count("raster.opens")
    # PAM off: GDAL would write a .aux.xml sidecar next to the COG.
    with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(path) as src:
        return band_statistics_of(src, mode=mode)


def band_statistics_of(
    src: Any, *, mode: Literal["cached", "approx", "exact"] = "approx"
) -> list[BandStatistics]:
    """Read the band statistics of an open dataset. See :func:`extract_band_statistics`."""
    results: list[BandStatistics] = []
    computed_stats: list[RasterioStats] | None = None  # Lazy-computed via stats()

    for band_idx in range(1, src.count + 1):
        # Try cached stats first (GDAL metadata tags) - but not if exact mode requested
        tags = src.tags(bidx=band_idx)
        if mode != "exact" and "STATISTICS_MINIMUM" in tags:
            results.append(
                BandStatistics(
                    minimum=float(tags["STATISTICS_MINIMUM"]),
                    maximum=float(tags["STATISTICS_MAXIMUM"]),
                    mean=float(tags["STATISTICS_MEAN"]),
                    stddev=float(tags["STATISTICS_STDDEV"]),
                    valid_percent=float(tags.get("STATISTICS_VALID_PERCENT", 100)),
                    band_index=band_idx - 1,
                )
            )
            continue

        if mode == "cached":
            continue  # No cached stats and cached-only mode, skip this band

        # Compute using GDAL's stats() (rasterio 2.0+ compatible)
        # Lazy-compute once for all bands that need it
        if computed_stats is None:
            computed_stats = src.stats(approx=(mode == "approx"))

        stat = computed_stats[band_idx - 1]  # stats() returns 0-indexed list
        results.append(
            BandStatistics(
                minimum=_as_gdal_stores(stat.min),
                maximum=_as_gdal_stores(stat.max),
                mean=_as_gdal_stores(stat.mean),
                stddev=_as_gdal_stores(stat.std),
                band_index=band_idx - 1,
            )
        )

    return results


#: The band tags that PTL-DAT-009 and PTL-DAT-010 read from a COG.
EMBEDDED_STATISTICS_TAGS = frozenset(
    {
        "STATISTICS_MINIMUM",
        "STATISTICS_MAXIMUM",
        "STATISTICS_MEAN",
        "STATISTICS_STDDEV",
        "STATISTICS_VALID_PERCENT",
    }
)


def _has_statistics(tags: dict[str, str]) -> bool:
    """Report whether band tags hold every statistic the band can have."""
    return set(tags) >= EMBEDDED_STATISTICS_TAGS or tags.get("STATISTICS_VALID_PERCENT") == "0"


def embedded_statistics(source: Path | Any) -> Literal["present", "missing", "lossy"]:
    """Report whether a COG carries its band statistics in the file itself."""
    if not isinstance(source, Path):
        return _embedded_statistics_of(source)
    count("raster.opens")
    with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(source) as src:
        return _embedded_statistics_of(src)


def _embedded_statistics_of(src: Any) -> Literal["present", "missing", "lossy"]:
    if all(_has_statistics(src.tags(bidx=band)) for band in src.indexes):
        return "present"
    return "lossy" if is_lossy(src) else "missing"


def is_lossy(src: Any) -> bool:
    """Whether an open raster uses lossy compression, which a rewrite would apply again."""
    structure = src.tags(ns="IMAGE_STRUCTURE")
    lossy = structure.get("COMPRESSION_REVERSIBILITY", "").upper() == "LOSSY"
    return lossy or "JPEG" in structure.get("COMPRESSION", "").upper()


def _as_gdal_stores(value: float) -> float:
    """Round a computed statistic to the 14 significant digits GDAL stores."""
    return float(f"{value:.14g}")


def _is_stats_compatible_type(field: Any) -> bool:
    """Check if a PyArrow field type supports meaningful statistics."""
    import pyarrow as pa

    data_type = field.type
    while isinstance(data_type, (pa.BaseExtensionType, pa.DictionaryType)):
        data_type = (
            data_type.storage_type
            if isinstance(data_type, pa.BaseExtensionType)
            else data_type.value_type
        )
    if hasattr(pa.types, "is_binary_view") and pa.types.is_binary_view(data_type):
        return False
    # Types that don't support meaningful min/max statistics
    incompatible_types = (
        pa.types.is_binary,
        pa.types.is_large_binary,
        pa.types.is_fixed_size_binary,
        pa.types.is_struct,
        pa.types.is_list,
        pa.types.is_large_list,
        pa.types.is_map,
        pa.types.is_nested,
    )

    return not any(check(data_type) for check in incompatible_types)


def extract_parquet_statistics(path: Path) -> dict[str, ColumnStatistics]:
    """Extract column statistics from Parquet file metadata."""
    count("parquet.opens")
    pf = pq.ParquetFile(path)
    schema = pf.schema_arrow
    num_row_groups = pf.metadata.num_row_groups

    stats: dict[str, ColumnStatistics] = {}

    for col_idx, field in enumerate(schema):
        col_name = field.name

        # Skip binary/geometry columns - no meaningful statistics
        if not _is_stats_compatible_type(field):
            continue

        global_min = None
        global_max = None
        total_nulls = 0

        for rg_idx in range(num_row_groups):
            rg = pf.metadata.row_group(rg_idx)
            col_chunk = rg.column(col_idx)
            col_stats = col_chunk.statistics

            if col_stats is not None and col_stats.has_min_max:
                if global_min is None or col_stats.min < global_min:
                    global_min = col_stats.min
                if global_max is None or col_stats.max > global_max:
                    global_max = col_stats.max
                # A writer can leave the null count out of a row group.
                total_nulls += col_stats.null_count or 0

        stats[col_name] = ColumnStatistics(
            name=col_name,
            min_value=global_min,
            max_value=global_max,
            null_count=total_nulls,
        )

    return stats
