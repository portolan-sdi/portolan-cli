"""Scale-gate constants of parquet: Parquet, raster, and vector opens, DuckDB connections. See gates.py."""

from __future__ import annotations

# fmt: off
EXPECTED: dict[tuple[str, str], tuple[int, int]] = {
    ("add-large-vector", "duckdb.connects"): (0, 4),  # convert:apply_vector_settings x2, preparation:_run x1
    ("add-large-vector", "parquet.opens"): (0, 7),  # convert:read_source x3, formats:_read_footer x2
    ("add-many-collections", "duckdb.connects"): (12, 0),  # convert:apply_vector_settings x12, preparation:_run x6
    ("add-many-collections", "parquet.opens"): (21, 0),  # convert:read_source x18, formats:_read_footer x12
    ("add-many-collections-thumbs", "duckdb.connects"): (8, 0),  # convert:apply_vector_settings x8, preparation:_run x4
    ("add-many-collections-thumbs", "parquet.opens"): (16, 0),  # convert:read_source x12, formats:_read_footer x8
    ("add-one-collection", "duckdb.connects"): (12, 0),  # convert:apply_vector_settings x12, preparation:_run x6
    ("add-one-collection", "parquet.opens"): (21, 0),  # convert:read_source x18, formats:_read_footer x12
    ("add-rasters", "duckdb.connects"): (0, 1),  # stac_parquet:_hilbert_ordered x1
    ("add-rasters", "parquet.opens"): (0, 1),  # stac_parquet:_write_rows x1
    ("add-rasters", "raster.opens"): (15, 0),  # preparation:convert_raster x6, convert:copy_to_cog x6
    ("add-with-companions", "duckdb.connects"): (18, 0),  # preparation:_run x12, convert:apply_vector_settings x12
    ("add-with-companions", "parquet.opens"): (24, 0),  # formats:_read_footer x18, convert:read_source x18
    ("check-fix-geo-assets", "duckdb.connects"): (15, 0),  # preparation:_run x18, convert:apply_vector_settings x12
    ("check-fix-geo-assets", "parquet.opens"): (3, 0),  # formats:_read_footer x6
    ("check-fix-missing-rasters", "raster.opens"): (3, 0),  # preparation:convert_raster x6
}
# fmt: on
