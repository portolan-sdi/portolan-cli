"""Tests for GeoParquet metadata extraction."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from portolan_cli.formats import is_geoparquet
from portolan_cli.metadata.geoparquet import (
    GeoParquetMetadata,
    extract_geoparquet_metadata,
    read_spatial_layout,
)


class TestExtractGeoParquetMetadata:
    """Tests for extract_geoparquet_metadata()."""

    @pytest.mark.unit
    def test_returns_geoparquet_metadata(self, valid_points_parquet: Path) -> None:
        """Should return GeoParquetMetadata dataclass."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert isinstance(metadata, GeoParquetMetadata)

    @pytest.mark.unit
    def test_extracts_bbox(self, valid_points_parquet: Path) -> None:
        """Should extract bounding box as (minx, miny, maxx, maxy)."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert metadata.bbox is not None
        assert len(metadata.bbox) == 4
        minx, miny, maxx, maxy = metadata.bbox
        assert minx <= maxx
        assert miny <= maxy

    @pytest.mark.unit
    def test_extracts_crs(self, valid_points_parquet: Path) -> None:
        """Should extract CRS as EPSG code or WKT."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        # The fixture has no CRS in the geo metadata, so accept None or a CRS string.
        assert metadata.crs is None or isinstance(metadata.crs, (str, dict))

    @pytest.mark.unit
    def test_extracts_geometry_type(self, valid_points_parquet: Path) -> None:
        """Should extract geometry type."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert metadata.geometry_type is not None
        # Verify it's a valid geometry type (Point, Polygon, LineString, etc.)
        valid_types = (
            "Point",
            "MultiPoint",
            "Polygon",
            "MultiPolygon",
            "LineString",
            "MultiLineString",
        )
        assert any(t in metadata.geometry_type for t in valid_types)

    @pytest.mark.unit
    def test_extracts_feature_count(self, valid_points_parquet: Path) -> None:
        """Should extract feature count."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert metadata.feature_count is not None
        assert metadata.feature_count > 0

    @pytest.mark.unit
    def test_extracts_schema(self, valid_points_parquet: Path) -> None:
        """Should extract column schema."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert metadata.schema is not None
        assert isinstance(metadata.schema, dict)
        # Should have at least geometry column
        assert len(metadata.schema) > 0

    @pytest.mark.unit
    def test_extracts_geometry_column_name(self, valid_points_parquet: Path) -> None:
        """Should identify the geometry column name."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        assert metadata.geometry_column == "geometry"

    @pytest.mark.unit
    def test_raises_for_nonexistent_file(self, tmp_path: Path) -> None:
        """Should raise FileNotFoundError for missing file."""
        with pytest.raises(FileNotFoundError):
            extract_geoparquet_metadata(tmp_path / "missing.parquet")

    @pytest.mark.unit
    def test_raises_for_non_geoparquet(self, tmp_path: Path) -> None:
        """Should raise ValueError for non-GeoParquet file."""
        fake_file = tmp_path / "fake.parquet"
        fake_file.write_bytes(b"not a parquet file")

        with pytest.raises((ValueError, Exception)):  # pyarrow may raise different errors
            extract_geoparquet_metadata(fake_file)


class TestGeoParquetMetadata:
    """Tests for GeoParquetMetadata dataclass."""

    @pytest.mark.unit
    def test_to_stac_properties(self, valid_points_parquet: Path) -> None:
        """to_stac_properties() returns STAC-compatible dict."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        props = metadata.to_stac_properties()

        assert isinstance(props, dict)
        # Should have standard STAC item properties structure

    @pytest.mark.unit
    def test_to_dict(self, valid_points_parquet: Path) -> None:
        """to_dict() returns complete metadata dict."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        d = metadata.to_dict()

        assert "bbox" in d
        assert "crs" in d
        assert "geometry_type" in d
        assert "feature_count" in d

    @pytest.mark.unit
    def test_to_stac_properties_includes_feature_count(self, valid_points_parquet: Path) -> None:
        """to_stac_properties() includes feature_count."""
        metadata = extract_geoparquet_metadata(valid_points_parquet)
        props = metadata.to_stac_properties()
        assert "geoparquet:feature_count" in props

    @pytest.mark.unit
    def test_to_stac_properties_with_zero_features(self) -> None:
        """to_stac_properties() correctly handles zero features."""
        # Create metadata with zero features
        metadata = GeoParquetMetadata(
            bbox=None,
            crs=None,
            geometry_type=["Point"],
            geometry_column="geometry",
            feature_count=0,
            schema={},
        )
        props = metadata.to_stac_properties()
        # feature_count should be included even when 0
        assert "geoparquet:feature_count" in props
        assert props["geoparquet:feature_count"] == 0

    @pytest.mark.unit
    def test_to_stac_properties_without_geometry_type(self) -> None:
        """to_stac_properties() handles missing geometry_type."""
        metadata = GeoParquetMetadata(
            bbox=None,
            crs=None,
            geometry_type=None,
            geometry_column="geometry",
            feature_count=10,
            schema={},
        )
        props = metadata.to_stac_properties()
        # geometry_type should not be included if None
        assert "geoparquet:geometry_type" not in props

    @pytest.mark.unit
    def test_to_stac_properties_includes_proj_epsg_from_epsg_string(self) -> None:
        """to_stac_properties derives proj:epsg from an EPSG-string CRS."""
        metadata = GeoParquetMetadata(
            bbox=None,
            crs="EPSG:4258",
            geometry_type=["Polygon"],
            geometry_column="standardized_location",
            feature_count=5,
            schema={},
        )
        props = metadata.to_stac_properties()
        # The collection proj:epsg must reflect the file's real CRS, not 3857.
        assert props["proj:epsg"] == 4258

    @pytest.mark.unit
    def test_to_stac_properties_includes_proj_epsg_from_projected_crs(self) -> None:
        """to_stac_properties derives proj:epsg from a projected CRS."""
        metadata = GeoParquetMetadata(
            bbox=None,
            crs="EPSG:28992",
            geometry_type=["Polygon"],
            geometry_column="geom",
            feature_count=5,
            schema={},
        )
        props = metadata.to_stac_properties()
        assert props["proj:epsg"] == 28992

    @pytest.mark.unit
    def test_to_stac_properties_includes_proj_epsg_from_projjson(self) -> None:
        """to_stac_properties derives proj:epsg from a PROJJSON dict CRS."""
        metadata = GeoParquetMetadata(
            bbox=None,
            crs={"type": "GeographicCRS", "id": {"authority": "EPSG", "code": 4258}},
            geometry_type=["Polygon"],
            geometry_column="geometry",
            feature_count=5,
            schema={},
        )
        props = metadata.to_stac_properties()
        assert props["proj:epsg"] == 4258

    @pytest.mark.unit
    def test_to_stac_properties_omits_proj_epsg_when_crs_none(self) -> None:
        """to_stac_properties() omits proj:epsg when CRS is unknown."""
        metadata = GeoParquetMetadata(
            bbox=None,
            crs=None,
            geometry_type=["Point"],
            geometry_column="geometry",
            feature_count=5,
            schema={},
        )
        props = metadata.to_stac_properties()
        assert "proj:epsg" not in props


class TestProjectedCRS:
    """Tests for projected CRS extraction from GeoParquet."""

    @pytest.mark.unit
    def test_extracts_projected_crs(self, projected_parquet: Path) -> None:
        """Should extract projected CRS (EPSG:32631 UTM Zone 31N) from GeoParquet."""
        metadata = extract_geoparquet_metadata(projected_parquet)
        # The fixture is Open Buildings data projected to UTM Zone 31N
        assert metadata.crs is not None
        assert metadata.crs == "EPSG:32631"

    @pytest.mark.unit
    def test_projected_file_has_valid_bbox(self, projected_parquet: Path) -> None:
        """Projected GeoParquet should have valid bbox in projected coordinates."""
        metadata = extract_geoparquet_metadata(projected_parquet)
        assert metadata.bbox is not None
        minx, miny, maxx, maxy = metadata.bbox
        # Bbox is in UTM Zone 31N (meters), not lat/lon degrees
        # UTM Zone 31N covers ~0°E to 6°E, values should be in hundreds of thousands
        assert minx < maxx
        assert miny < maxy
        # UTM coordinates are typically in the hundreds of thousands (meters)
        assert abs(minx) > 100 or abs(maxx) > 100  # Not lat/lon degrees

    @pytest.mark.unit
    def test_projected_file_feature_count(self, projected_parquet: Path) -> None:
        """Projected GeoParquet should have valid feature count."""
        metadata = extract_geoparquet_metadata(projected_parquet)
        assert metadata.feature_count is not None
        assert metadata.feature_count > 0


class TestGeoParquetMetadataEdgeCases:
    """Tests for edge cases in geoparquet metadata parsing."""

    @pytest.mark.unit
    def test_parquet_without_geo_metadata(self, tmp_path: Path) -> None:
        """Regular Parquet (non-GeoParquet) returns metadata with None geo fields."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create a regular parquet file (no geo metadata)
        table = pa.table({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
        path = tmp_path / "regular.parquet"
        pq.write_table(table, path)

        metadata = extract_geoparquet_metadata(path)
        # Should return metadata with None for geo-specific fields
        assert metadata.bbox is None
        assert metadata.crs is None
        assert metadata.geometry_type is None
        assert metadata.feature_count == 3

    @pytest.mark.unit
    def test_parquet_with_invalid_geo_json(self, tmp_path: Path) -> None:
        """Parquet with invalid geo JSON returns empty geo metadata."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create a parquet file with malformed geo metadata
        table = pa.table({"col1": [1, 2, 3]})
        path = tmp_path / "bad_geo.parquet"

        # Write with bad geo metadata
        schema_with_meta = table.schema.with_metadata({b"geo": b"not valid json"})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        # Should handle gracefully
        assert metadata.bbox is None
        assert metadata.crs is None

    @pytest.mark.unit
    def test_parquet_with_non_dict_geo_json(self, tmp_path: Path) -> None:
        """Parquet with non-dict geo JSON returns empty geo metadata."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create a parquet file with valid JSON but not a dict
        table = pa.table({"col1": [1, 2, 3]})
        path = tmp_path / "array_geo.parquet"

        # Write with array geo metadata (not a dict)
        schema_with_meta = table.schema.with_metadata({b"geo": b'["not", "a", "dict"]'})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        # Should handle gracefully
        assert metadata.bbox is None

    @pytest.mark.unit
    def test_extract_crs_from_projjson_with_epsg(self, tmp_path: Path) -> None:
        """Extracts EPSG code from PROJJSON CRS."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create geo metadata with PROJJSON CRS containing EPSG code
        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "crs": {"type": "GeographicCRS", "id": {"authority": "EPSG", "code": 4326}},
                }
            },
        }

        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "epsg_crs.parquet"

        schema_with_meta = table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        assert metadata.crs == "EPSG:4326"

    @pytest.mark.unit
    def test_extract_crs_keeps_the_projjson_authority(self, tmp_path: Path) -> None:
        """A PROJJSON id with the OGC authority reads as OGC:CRS84, not EPSG:CRS84."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "crs": {"type": "GeographicCRS", "id": {"authority": "OGC", "code": "CRS84"}},
                }
            },
        }
        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "crs84.parquet"
        pq.write_table(
            table.cast(table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})), path
        )

        assert extract_geoparquet_metadata(path).crs == "OGC:CRS84"

    @pytest.mark.unit
    def test_extract_crs_keeps_a_projjson_with_a_custom_authority(self, tmp_path: Path) -> None:
        """pyproj cannot resolve MYORG:1, so the full PROJJSON stays and still reprojects."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyproj import CRS

        from portolan_cli.preparation import wgs84_bbox

        projjson = CRS("EPSG:32610").to_json_dict()
        projjson["id"] = {"authority": "MYORG", "code": 1}
        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "crs": projjson,
                    "bbox": [500000.0, 4000000.0, 510000.0, 4010000.0],
                }
            },
        }
        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "myorg.parquet"
        pq.write_table(
            table.cast(table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})), path
        )

        metadata = extract_geoparquet_metadata(path)

        assert metadata.crs == projjson
        assert metadata.to_stac_properties().get("proj:epsg") == 32610
        assert wgs84_bbox(metadata) == pytest.approx([-123.0, 36.14, -122.89, 36.23], abs=0.01)

    @pytest.mark.unit
    def test_extract_crs_from_projjson_without_epsg(self, tmp_path: Path) -> None:
        """Returns full PROJJSON when no EPSG code available."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create geo metadata with PROJJSON CRS but no EPSG
        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "crs": {"type": "CustomCRS", "name": "Custom"},  # No 'id' field
                }
            },
        }

        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "custom_crs.parquet"

        schema_with_meta = table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        # Should return the full CRS dict since no EPSG code
        assert isinstance(metadata.crs, dict)

    @pytest.mark.unit
    def test_extract_bbox_short_array(self, tmp_path: Path) -> None:
        """Handles bbox array shorter than 4 elements."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create geo metadata with short bbox
        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {"geometry": {"encoding": "WKB", "bbox": [0, 0]}},  # Only 2 elements
        }

        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "short_bbox.parquet"

        schema_with_meta = table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        # Should return None for invalid bbox
        assert metadata.bbox is None

    @pytest.mark.unit
    def test_extract_bbox_3d_drops_z(self, tmp_path: Path) -> None:
        """Reduces a 6-element 3D bbox to 2D, keeping indices 0, 1, 3, 4."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        # An EPSG:25830 LineString Z layer. A 3D column bbox is ordered
        # [minx, miny, minz, maxx, maxy, maxz].
        geo_meta = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "bbox": [432354.7795, 4464047.5647, 0.0, 453777.9097, 4492718.5693, 0.0],
                }
            },
        }

        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "bbox_3d.parquet"

        schema_with_meta = table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        assert metadata.bbox == (432354.7795, 4464047.5647, 453777.9097, 4492718.5693)

    @pytest.mark.unit
    def test_extract_geometry_type_fallback(self, tmp_path: Path) -> None:
        """Falls back to geometry_type field when geometry_types is empty."""
        import json

        import pyarrow as pa
        import pyarrow.parquet as pq

        # Create geo metadata with geometry_type (old style) instead of geometry_types
        geo_meta = {
            "version": "1.0.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_type": "Polygon",  # Old style field
                    # No geometry_types field
                }
            },
        }

        table = pa.table({"geometry": [b"\x00"] * 3})
        path = tmp_path / "old_geom_type.parquet"

        schema_with_meta = table.schema.with_metadata({b"geo": json.dumps(geo_meta).encode()})
        table_with_meta = table.cast(schema_with_meta)
        pq.write_table(table_with_meta, path)

        metadata = extract_geoparquet_metadata(path)
        assert metadata.geometry_type == ["Polygon"]


class TestCoveringColumnDetection:
    """Tests for the covering column and is_geoparquet."""

    @pytest.mark.unit
    def test_fixture_without_covering_column(self, valid_points_parquet: Path) -> None:
        """The committed fixture carries no covering column."""
        assert is_geoparquet(valid_points_parquet) is True
        assert read_spatial_layout(valid_points_parquet).has_bbox_covering is False

    @pytest.mark.unit
    def test_rewritten_file_carries_the_column(self, tmp_path: Path) -> None:
        """A file written through geoparquet-io's add_bbox() reports True."""
        import geoparquet_io as gpio

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        output = tmp_path / "out.parquet"
        gpio.convert(str(source / "points.parquet")).add_bbox().write(str(output))

        assert read_spatial_layout(output).has_bbox_covering is True

    @pytest.mark.unit
    def test_tabular_parquet_is_not_geoparquet(self, tmp_path: Path) -> None:
        """A Parquet file with no `geo` key is tabular data, not a spatial table."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = tmp_path / "census.parquet"
        pq.write_table(pa.table({"tract": ["001"], "population": [5000]}), path)

        assert is_geoparquet(path) is False
        assert read_spatial_layout(path).has_bbox_covering is False

    @pytest.mark.unit
    def test_unreadable_file_is_not_conformant(self, tmp_path: Path) -> None:
        """An unreadable file answers False rather than raising."""
        path = tmp_path / "broken.parquet"
        path.write_bytes(b"not a parquet file")

        assert is_geoparquet(path) is False
        assert read_spatial_layout(path).has_bbox_covering is False

    @pytest.mark.unit
    def test_covering_naming_a_column_that_is_gone(self, tmp_path: Path) -> None:
        """A covering entry that names a dropped column buys a reader nothing."""
        import json

        import pyarrow.parquet as pq

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        path = tmp_path / "lying.parquet"
        table = pq.read_table(source / "points.parquet")
        metadata = dict(table.schema.metadata or {})
        geo = json.loads(metadata[b"geo"].decode("utf-8"))
        geo["columns"][geo["primary_column"]]["covering"] = {
            "bbox": {
                "xmin": ["bbox", "xmin"],
                "ymin": ["bbox", "ymin"],
                "xmax": ["bbox", "xmax"],
                "ymax": ["bbox", "ymax"],
            }
        }
        metadata[b"geo"] = json.dumps(geo).encode("utf-8")
        pq.write_table(table.replace_schema_metadata(metadata), path)

        assert read_spatial_layout(path).has_bbox_covering is False


class TestReadSpatialLayout:
    """One footer read answers both spatial-layout questions."""

    @pytest.mark.unit
    def test_a_geoparquet_without_the_column(self, tmp_path: Path) -> None:
        """The file is GeoParquet, and it has no covering column."""
        from portolan_cli.metadata import read_spatial_layout

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        layout = read_spatial_layout(source / "points.parquet")

        assert layout.is_geoparquet is True
        assert layout.has_bbox_covering is False

    @pytest.mark.unit
    def test_a_geoparquet_with_the_column(self, tmp_path: Path) -> None:
        """Both answers are True after `add_bbox`."""
        import geoparquet_io as gpio

        from portolan_cli.metadata import read_spatial_layout

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        path = tmp_path / "covered.parquet"
        gpio.convert(str(source / "points.parquet")).add_bbox().write(str(path))

        layout = read_spatial_layout(path)

        assert layout.is_geoparquet is True
        assert layout.has_bbox_covering is True

    @pytest.mark.unit
    def test_tabular_parquet(self, tmp_path: Path) -> None:
        """A file with no `geo` key is not GeoParquet."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.metadata import read_spatial_layout

        path = tmp_path / "census.parquet"
        pq.write_table(pa.table({"tract": ["001"], "population": [1]}), path)

        layout = read_spatial_layout(path)

        assert layout.is_geoparquet is False
        assert layout.has_bbox_covering is False

    @pytest.mark.unit
    def test_an_unreadable_file(self, tmp_path: Path) -> None:
        """A file that cannot be opened is not a conformant one."""
        from portolan_cli.metadata import read_spatial_layout

        path = tmp_path / "broken.parquet"
        path.write_bytes(b"not a parquet file")

        layout = read_spatial_layout(path)

        assert layout.is_geoparquet is False
        assert layout.has_bbox_covering is False

    @pytest.mark.unit
    def test_is_geoparquet_agrees_with_it(self, tmp_path: Path) -> None:
        """`is_geoparquet` and the layout read the same footer."""
        from portolan_cli.metadata import read_spatial_layout

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        path = source / "points.parquet"

        assert is_geoparquet(path) is read_spatial_layout(path).is_geoparquet


class TestRewriteFidelityExtraKeys:
    """The rewrite gate reads the schema keys a rewrite must keep."""

    @pytest.mark.unit
    def test_it_returns_publisher_keys(self, tmp_path: Path) -> None:
        """Every key the writer does not own counts."""
        import pyarrow.parquet as pq

        from portolan_cli.metadata import read_rewrite_fidelity

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        path = tmp_path / "tagged.parquet"
        table = pq.read_table(source / "points.parquet")
        metadata = dict(table.schema.metadata or {})
        metadata[b"pandas"] = b"{}"
        metadata[b"publisher:provenance"] = b"cadastre"
        pq.write_table(table.replace_schema_metadata(metadata), path)

        fidelity = read_rewrite_fidelity(path)

        assert fidelity is not None
        # gpio drops `pandas` on purpose (gpio#1268), so the gate ignores it.
        assert fidelity.extra_keys == frozenset({b"publisher:provenance"})

    @pytest.mark.unit
    def test_it_excludes_geo(self) -> None:
        """The writer owns `geo`, so a fresh value is no loss."""
        from portolan_cli.metadata import read_rewrite_fidelity

        source = Path(__file__).resolve().parents[1] / "fixtures" / "vector" / "valid"
        fidelity = read_rewrite_fidelity(source / "points.parquet")

        assert fidelity is not None
        assert b"geo" not in fidelity.extra_keys


def _write_declared_types(path: Path, geometry_types: list[str]) -> Path:
    """Write a mixed Point/LineString table with ``geometry_types``."""
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq
    import shapely

    geoms = [shapely.Point(0, 0), shapely.LineString([(0, 0), (1, 1)])]
    table = pa.table({"geometry": [g.wkb for g in geoms]})
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": geometry_types}},
    }
    pq.write_table(table.replace_schema_metadata({b"geo": json.dumps(geo).encode()}), path)
    return path


class TestGeometryTypes:
    """Every declared geometry type reaches the metadata."""

    @pytest.mark.unit
    def test_mixed_types_keep_the_whole_list(self, tmp_path: Path) -> None:
        path = _write_declared_types(tmp_path / "mixed.parquet", ["Point", "LineString"])

        metadata = extract_geoparquet_metadata(path)

        assert metadata.geometry_type == ["Point", "LineString"]
        props = metadata.to_stac_properties()
        assert props["geoparquet:geometry_types"] == ["LineString", "Point"]
        assert "geoparquet:geometry_type" not in props

    @pytest.mark.unit
    def test_duplicates_drop_and_order_stays(self, tmp_path: Path) -> None:
        path = _write_declared_types(
            tmp_path / "dup.parquet", ["LineString", "MultiLineString", "LineString"]
        )

        assert extract_geoparquet_metadata(path).geometry_type == [
            "LineString",
            "MultiLineString",
        ]

    @pytest.mark.unit
    def test_an_empty_list_is_unknown(self, tmp_path: Path) -> None:
        """GeoParquet: an empty ``geometry_types`` means the types are unknown."""
        path = _write_declared_types(tmp_path / "unknown.parquet", [])

        metadata = extract_geoparquet_metadata(path)

        assert metadata.geometry_type is None
        assert "geoparquet:geometry_type" not in metadata.to_stac_properties()

    @pytest.mark.unit
    def test_info_json_lists_every_type(self, tmp_path: Path) -> None:
        from portolan_cli.inspect import inspect_file

        path = _write_declared_types(tmp_path / "mixed.parquet", ["Point", "LineString"])

        assert inspect_file(path).to_dict()["geometry_type"] == ["Point", "LineString"]

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("declared", "drawn"),
        [
            (["Point", "MultiPolygon"], "MultiPolygon"),
            (["Point", "LineString"], "LineString"),
            (["MultiPoint", "Point"], "MultiPoint"),
        ],
    )
    def test_the_default_style_draws_the_highest_dimension(
        self, declared: list[str], drawn: str
    ) -> None:
        from portolan_cli.viz.pmtiles import _style_geometry_type

        assert _style_geometry_type(declared) == drawn


@pytest.mark.parametrize(
    ("declared", "crs", "code"),
    [
        ({}, "OGC:CRS84", "OGC:CRS84"),
        ({"crs": None}, None, None),
        ({"crs": {"id": {"authority": "EPSG", "code": 32631}}}, "EPSG:32631", "EPSG:32631"),
    ],
)
@pytest.mark.unit
def test_an_absent_crs_is_recorded_and_a_null_crs_is_not(
    tmp_path: Path, declared: dict[str, object], crs: str | None, code: str | None
) -> None:
    """GeoParquet gives an absent ``crs`` and a null one different meanings."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pystac

    from portolan_cli.stac import add_collection_properties_from_metadata
    from portolan_core.collection_facts import spatial_lines

    column = {"encoding": "WKB", "geometry_types": ["Point"], **declared}
    geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": column}}
    table = pa.table({"geometry": pa.array([b""])})
    path = tmp_path / "a.parquet"
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), path)
    collection = pystac.Collection.from_dict(
        {
            "type": "Collection",
            "stac_version": "1.1.0",
            "id": "c",
            "description": "d",
            "license": "other",
            "links": [],
            "extent": {
                "spatial": {"bbox": [[0, 0, 1, 1]]},
                "temporal": {"interval": [[None, None]]},
            },
        }
    )
    collection.add_asset("data", pystac.Asset("./a.parquet", roles=["data"]))

    metadata = extract_geoparquet_metadata(path)
    add_collection_properties_from_metadata(collection, metadata)

    assert metadata.crs == crs
    assert collection.assets["data"].extra_fields.get("proj:code") == code
    stac = {**collection.to_dict(include_self_link=False), "table:primary_geometry": "geometry"}
    assert f"- **Native CRS**: {code or 'not stated'}" in spatial_lines(stac)


@pytest.mark.unit
def test_two_names_of_wgs84_are_not_a_crs_mismatch(recwarn: pytest.WarningsRecorder) -> None:
    """A file without a ``crs`` key and one that declares EPSG:4326 agree."""
    from types import SimpleNamespace

    from portolan_cli.stac import _warn_on_mismatches

    _warn_on_mismatches([SimpleNamespace(crs="OGC:CRS84"), SimpleNamespace(crs="EPSG:4326")])
    assert not recwarn.list

    _warn_on_mismatches([SimpleNamespace(crs="OGC:CRS84"), SimpleNamespace(crs="EPSG:32631")])
    assert "CRS mismatch" in str(recwarn.pop(UserWarning).message)
