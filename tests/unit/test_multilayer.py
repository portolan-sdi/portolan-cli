"""Unit tests for multi-layer format support."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures" / "multilayer"


class TestLayerEnumeration:
    """Tests for detecting layers in multi-layer files."""

    @pytest.mark.unit
    def test_geopackage_lists_all_layers(self) -> None:
        """GeoPackage with 3 layers returns all layer names."""
        from portolan_cli.formats import list_layers

        gpkg_path = FIXTURES_DIR / "multilayer.gpkg"
        layers = list_layers(gpkg_path)

        assert layers is not None
        assert len(layers) == 3
        assert set(layers) == {"points", "lines", "polygons"}

    @pytest.mark.unit
    def test_filegdb_lists_all_layers(self) -> None:
        """FileGDB with 4 layers (in feature datasets) returns all layer names."""
        from portolan_cli.formats import list_layers

        gdb_path = FIXTURES_DIR / "featuredataset.gdb"
        layers = list_layers(gdb_path)

        assert layers is not None
        assert len(layers) == 4
        assert set(layers) == {"standalone", "fd1_lyr1", "fd1_lyr2", "fd2_lyr"}

    @pytest.mark.unit
    def test_a_single_layer_format_lists_no_layer(self) -> None:
        from portolan_cli.formats import list_layers

        geojson_path = (
            Path(__file__).parent.parent / "fixtures" / "vector" / "valid" / "points.geojson"
        )
        assert list_layers(geojson_path) is None

    @pytest.mark.unit
    def test_list_layers_nonexistent_file_raises(self) -> None:
        """list_layers raises FileNotFoundError for missing file."""
        from portolan_cli.formats import list_layers

        with pytest.raises(FileNotFoundError):
            list_layers(Path("/nonexistent/file.gpkg"))


class TestMultiLayerDetection:
    """Tests for detecting if a file has multiple layers."""

    @pytest.mark.unit
    def test_geopackage_is_multilayer(self) -> None:
        """GeoPackage with 3 layers is detected as multi-layer."""
        from portolan_cli.formats import is_multilayer

        gpkg_path = FIXTURES_DIR / "multilayer.gpkg"
        assert is_multilayer(gpkg_path) is True

    @pytest.mark.unit
    def test_filegdb_is_multilayer(self) -> None:
        """FileGDB with 4 layers is detected as multi-layer."""
        from portolan_cli.formats import is_multilayer

        gdb_path = FIXTURES_DIR / "featuredataset.gdb"
        assert is_multilayer(gdb_path) is True

    @pytest.mark.unit
    def test_geojson_is_not_multilayer(self) -> None:
        """Single-layer GeoJSON is not detected as multi-layer."""
        from portolan_cli.formats import is_multilayer

        geojson_path = (
            Path(__file__).parent.parent / "fixtures" / "vector" / "valid" / "points.geojson"
        )
        assert is_multilayer(geojson_path) is False


class TestMultiLayerConversion:
    """Tests for converting multi-layer files."""

    @pytest.mark.unit
    @pytest.mark.skipif(
        sys.platform == "darwin",
        reason="Flaky segfault in geoparquet-io on macOS, see geoparquet/geoparquet-io#322",
    )
    @pytest.mark.parametrize(
        ("source", "content"),
        [
            (
                "multilayer.gpkg",
                {
                    "points": (3, ["Point"]),
                    "lines": (2, ["LineString"]),
                    "polygons": (2, ["Polygon"]),
                },
            ),
            (
                "featuredataset.gdb",
                dict.fromkeys(["standalone", "fd1_lyr1", "fd1_lyr2", "fd2_lyr"], (0, [])),
            ),
        ],
    )
    def test_each_layer_converts_to_its_own_file(
        self, tmp_path: Path, source: str, content: dict[str, tuple[int, list[str]]]
    ) -> None:
        import pyarrow.parquet as pq

        from portolan_cli.convert import convert_multilayer_file
        from portolan_cli.formats import read_geo_metadata

        results = convert_multilayer_file(FIXTURES_DIR / source, output_dir=tmp_path)

        stem = Path(source).stem
        assert sorted((r.layer, r.success, r.output) for r in results) == sorted(
            (layer, True, tmp_path / f"{stem}_{layer}.parquet") for layer in content
        )
        for layer, expected in content.items():
            path = tmp_path / f"{stem}_{layer}.parquet"
            geo = (read_geo_metadata(path) or {})["columns"]["geometry"]
            assert (pq.read_metadata(path).num_rows, geo["geometry_types"]) == expected

    @pytest.mark.unit
    def test_a_foreign_layer_file_stays(self, tmp_path: Path) -> None:
        """A file with the name of a layer output is not the layer's to replace."""
        import shutil

        from portolan_cli.convert import convert_multilayer_file

        gpkg_path = tmp_path / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_path)
        foreign = tmp_path / "multilayer_points.parquet"
        foreign.write_bytes(b"operator data")

        results = {r.layer: r for r in convert_multilayer_file(gpkg_path, output_dir=tmp_path)}

        assert foreign.read_bytes() == b"operator data"
        assert results["points"].success is True
        assert results["points"].output == tmp_path / "multilayer_points-gpkg.parquet"
        assert results["lines"].output == tmp_path / "multilayer_lines.parquet"


class TestGpkgNonSpatialLayers:
    """The layer listing excludes non-spatial tables."""

    def _gpkg_with_layer_styles(self, tmp_path: Path) -> Path:
        """Copy the multilayer fixture and register a QGIS layer_styles table."""
        import shutil
        import sqlite3

        gpkg = tmp_path / "styled.gpkg"
        shutil.copy2(FIXTURES_DIR / "multilayer.gpkg", gpkg)
        con = sqlite3.connect(gpkg)
        con.execute("CREATE TABLE layer_styles (id INTEGER PRIMARY KEY, styleQML TEXT)")
        con.execute(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier)"
            " VALUES ('layer_styles', 'attributes', 'layer_styles')"
        )
        con.commit()
        con.close()
        return gpkg

    @pytest.mark.unit
    def test_layer_styles_excluded(self, tmp_path: Path) -> None:
        from portolan_cli.formats import list_layers

        gpkg = self._gpkg_with_layer_styles(tmp_path)
        layers = list_layers(gpkg)

        assert layers is not None
        assert "layer_styles" not in layers
        expected = list_layers(FIXTURES_DIR / "multilayer.gpkg")
        assert expected is not None
        assert sorted(layers) == sorted(expected)

    @pytest.mark.unit
    def test_an_unreadable_file_lists_no_layer(self, tmp_path: Path) -> None:
        from portolan_cli.formats import list_layers

        not_gpkg = tmp_path / "plain.gpkg"
        not_gpkg.write_text("not a sqlite file")
        assert list_layers(not_gpkg) is None
