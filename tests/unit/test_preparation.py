"""Unit tests for the preparation module."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, patch

import pytest

from portolan_cli.plugins.builtin.formats import COG, FLATGEOBUF, GEOPARQUET, PMTILES
from portolan_cli.preparation import (
    _add_statistics_to_properties,
    _convert_and_extract_metadata,
    _extract_statistics_best_effort,
    _get_asset_role,
    _scan_item_assets,
    _validate_collection_id,
    wgs84_bbox,
)
from portolan_core.errors import AssetKeyCollisionError
from portolan_core.stac_links import data_asset_key

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.unit


class TestConvertAndExtractRouting:
    """_convert_and_extract_metadata routes by format + extension."""

    def test_pmtiles_copied_and_extracted_as_cloud_native(self, tmp_path: Path) -> None:
        """.pmtiles is copied as-is (no GeoParquet conversion) and metadata read."""
        source = tmp_path / "tiles.pmtiles"
        source.write_bytes(b"pmtiles-bytes")
        item_dir = tmp_path / "item"
        item_dir.mkdir()
        sentinel = MagicMock(name="pmtiles-metadata")

        with patch("portolan_cli.api.extract_pmtiles_metadata", return_value=sentinel) as extract:
            output_path, metadata = _convert_and_extract_metadata(source, item_dir, PMTILES)

        assert output_path == item_dir / "tiles.pmtiles"
        assert output_path.read_bytes() == b"pmtiles-bytes"  # copied verbatim
        assert metadata is sentinel
        extract.assert_called_once_with(output_path)

    def test_flatgeobuf_routes_to_flatgeobuf_extractor(self, tmp_path: Path) -> None:
        """.fgb is treated as cloud-native and uses the FlatGeobuf extractor."""
        source = tmp_path / "roads.fgb"
        source.write_bytes(b"fgb-bytes")
        item_dir = tmp_path / "item"
        item_dir.mkdir()
        sentinel = MagicMock(name="fgb-metadata")

        with patch(
            "portolan_cli.api.extract_flatgeobuf_metadata", return_value=sentinel
        ) as extract:
            output_path, metadata = _convert_and_extract_metadata(source, item_dir, FLATGEOBUF)

        assert output_path == item_dir / "roads.fgb"
        assert metadata is sentinel
        extract.assert_called_once_with(output_path)

    def test_generic_vector_converts_to_geoparquet(self, tmp_path: Path) -> None:
        """Non-cloud-native vectors go through convert_vector -> GeoParquet."""
        source = tmp_path / "cities.geojson"
        source.write_text("{}")
        item_dir = tmp_path / "item"
        item_dir.mkdir()
        converted = item_dir / "cities.parquet"
        meta = MagicMock(name="gpq-metadata")

        with (
            patch("portolan_cli.api.convert_vector", return_value=converted) as convert,
            patch("portolan_cli.api.extract_geoparquet_metadata", return_value=meta) as extract,
        ):
            output_path, metadata = _convert_and_extract_metadata(source, item_dir, GEOPARQUET)

        assert output_path == converted
        assert metadata is meta
        convert.assert_called_once_with(source, item_dir, None)
        extract.assert_called_once_with(converted)

    def test_raster_converts_to_cog(self, tmp_path: Path) -> None:
        """Rasters route through convert_raster -> COG."""
        source = tmp_path / "dem.tif"
        source.write_bytes(b"tif")
        item_dir = tmp_path / "item"
        item_dir.mkdir()
        converted = item_dir / "dem.tif"
        meta = MagicMock(name="cog-metadata")

        with (
            patch("portolan_cli.api.convert_raster", return_value=converted) as convert,
            patch("portolan_cli.api.extract_cog_metadata", return_value=meta) as extract,
            patch("portolan_cli.api.validate_cog", return_value=None),
            patch("portolan_cli.api.write_raster_thumbnail"),
        ):
            output_path, metadata = _convert_and_extract_metadata(source, item_dir, COG)

        assert output_path == converted
        assert metadata is meta
        convert.assert_called_once_with(source, item_dir, None)
        extract.assert_called_once_with(converted)


class TestStatisticsShaping:
    """_extract_statistics_best_effort + _add_statistics_to_properties."""

    def test_disabled_stats_returns_empty(self, tmp_path: Path) -> None:
        with patch("portolan_cli.preparation.get_setting", return_value=False):
            band_stats, parquet_stats = _extract_statistics_best_effort(
                tmp_path / "x.parquet", "vector", tmp_path
            )
        assert band_stats == []
        assert parquet_stats == {}

    def test_extraction_failure_is_swallowed(self, tmp_path: Path) -> None:
        """A failing extractor yields empty stats, never propagates (best-effort)."""
        with (
            patch("portolan_cli.preparation.get_setting", return_value=True),
            patch(
                "portolan_cli.preparation.extract_parquet_statistics",
                side_effect=RuntimeError("boom"),
            ),
        ):
            band_stats, parquet_stats = _extract_statistics_best_effort(
                tmp_path / "x.parquet", "vector", tmp_path
            )
        assert band_stats == []
        assert parquet_stats == {}

    def test_raster_band_stats_attached_to_bands(self) -> None:
        props: dict = {"bands": [{"data_type": "uint8"}, {"data_type": "uint8"}]}
        stat0 = MagicMock()
        stat0.to_stac_dict.return_value = {"minimum": 0, "maximum": 255}
        stat1 = MagicMock()
        stat1.to_stac_dict.return_value = {"minimum": 1, "maximum": 200}

        _add_statistics_to_properties(props, "raster", [stat0, stat1], {}, stats_enabled=True)

        assert props["bands"][0]["statistics"] == {"minimum": 0, "maximum": 255}
        assert props["bands"][1]["statistics"] == {"minimum": 1, "maximum": 200}

    def test_vector_column_stats_attached(self) -> None:
        props: dict = {}
        stat = MagicMock()
        stat.to_stac_dict.return_value = {"min": 0, "max": 9}

        _add_statistics_to_properties(props, "vector", [], {"pop": stat}, stats_enabled=True)

        assert props["table:column_statistics"] == {"pop": {"min": 0, "max": 9}}

    def test_disabled_flag_skips_mutation(self) -> None:
        props: dict = {"bands": [{"data_type": "uint8"}]}
        stat = MagicMock()
        stat.to_stac_dict.return_value = {"minimum": 0}

        _add_statistics_to_properties(props, "raster", [stat], {}, stats_enabled=False)

        assert "statistics" not in props["bands"][0]


_GEOPARQUET_FIXTURE = Path(__file__).parents[1] / "fixtures" / "vector" / "valid" / "points.parquet"


def _write(directory: Path, *names: str) -> None:
    """Write each named file. ``table*.parquet`` is plain Parquet, any other
    ``.parquet`` is GeoParquet, and every other name holds a few bytes."""
    import shutil

    import pyarrow as pa
    import pyarrow.parquet as pq

    directory.mkdir(parents=True, exist_ok=True)
    for name in names:
        path = directory / name
        if path.suffix.lower() != ".parquet":
            path.write_bytes(name.encode())
        elif name.startswith("table"):
            pq.write_table(pa.table({"a": [1]}), path)
        else:
            shutil.copy(_GEOPARQUET_FIXTURE, path)


def _scan(directory: Path, primary: str, *, collection_level: bool = True) -> dict[str, Any]:
    """Scan ``directory`` and return ``{key: (href, roles)}``."""
    assets, _, _ = _scan_item_assets(
        item_dir=directory,
        item_id=Path(primary).stem,
        primary_file=directory / primary,
        collection_dir=directory if collection_level else directory.parent,
        collection_id="land",
        collection_level=collection_level,
    )
    return {key: (asset.href, asset.roles) for key, asset in assets.items()}


class TestStemGroupResolver:
    """One resolver gives every scanned file its key and role."""

    @pytest.mark.parametrize("primary", ["points.parquet", "points.geojson"])
    def test_converted_geoparquet_is_data_and_its_source_is_source(
        self, tmp_path: Path, primary: str
    ) -> None:
        """The source GeoJSON was registered with the data role."""
        _write(tmp_path, "points.parquet", "points.geojson")

        assert _scan(tmp_path, primary) == {
            "points": ("./points.parquet", ["data"]),
            "points.geojson": ("./points.geojson", ["source"]),
        }

    def test_shapefile_and_its_sidecars_are_sources(self, tmp_path: Path) -> None:
        _write(tmp_path, "roads.parquet", "roads.shp", "roads.dbf", "roads.shx", "roads.prj")

        assert _scan(tmp_path, "roads.parquet") == {
            "roads": ("./roads.parquet", ["data"]),
            "roads.dbf": ("./roads.dbf", ["source"]),
            "roads.prj": ("./roads.prj", ["source"]),
            "roads.shp": ("./roads.shp", ["source"]),
            "roads.shx": ("./roads.shx", ["source"]),
        }

    def test_csv_beside_its_plain_parquet_is_the_source(self, tmp_path: Path) -> None:
        """The spec keeps a converted CSV as the source of the Parquet table."""
        _write(tmp_path, "table-prices.parquet", "table-prices.csv")

        assert _scan(tmp_path, "table-prices.parquet") == {
            "table-prices": ("./table-prices.parquet", ["data"]),
            "table-prices.csv": ("./table-prices.csv", ["source"]),
        }

    @pytest.mark.parametrize("primary", ["zoning.parquet", "zoning.pmtiles"])
    def test_pmtiles_beside_geoparquet_is_the_visual_derivative(
        self, tmp_path: Path, primary: str
    ) -> None:
        """The PMTiles never takes the data key or role."""
        _write(tmp_path, "zoning.parquet", "zoning.pmtiles")

        assert _scan(tmp_path, primary) == {
            "zoning": ("./zoning.parquet", ["data"]),
            "zoning-tiles": ("./zoning.pmtiles", ["visual"]),
        }

    def test_other_stem_companions_get_the_keys_of_their_own_item(self, tmp_path: Path) -> None:
        _write(tmp_path, "a.parquet", "a.pmtiles", "b.parquet")

        assert _scan(tmp_path, "b.parquet") == {
            "a": ("./a.parquet", ["data"]),
            "a-tiles": ("./a.pmtiles", ["visual"]),
            "b": ("./b.parquet", ["data"]),
        }

    def test_a_pmtiles_beside_a_plain_table_is_still_the_visual(self, tmp_path: Path) -> None:
        """core.md "Roles": the PMTiles is ``visual``, never ``data``."""
        _write(tmp_path, "table.pmtiles", "table.parquet")

        assert _scan(tmp_path, "table.pmtiles") == {
            "table": ("./table.parquet", ["data"]),
            "table-tiles": ("./table.pmtiles", ["visual"]),
        }

    @pytest.mark.parametrize("primary", ["roads.fgb", "roads.pmtiles"])
    def test_flatgeobuf_owns_the_stem_over_pmtiles(self, tmp_path: Path, primary: str) -> None:
        _write(tmp_path, "roads.fgb", "roads.pmtiles")

        assert _scan(tmp_path, primary) == {
            "roads": ("./roads.fgb", ["data"]),
            "roads-tiles": ("./roads.pmtiles", ["visual"]),
        }

    def test_two_parquet_files_of_one_stem_give_the_stem_to_the_primary(
        self, tmp_path: Path
    ) -> None:
        """An uppercase ``.PARQUET`` source converts to a same-stem output."""
        probe = tmp_path / "probe"
        probe.write_bytes(b"")
        case_insensitive = (tmp_path / "PROBE").exists()
        probe.unlink()
        if case_insensitive:
            pytest.skip("a case-insensitive filesystem holds one file for both names")
        _write(tmp_path, "a1.parquet", "a1.PARQUET")

        assert _scan(tmp_path, "a1.parquet") == {
            "a1": ("./a1.parquet", ["data"]),
            "a1.PARQUET": ("./a1.PARQUET", ["data"]),
        }

    def test_a_same_rank_tie_without_the_primary_goes_to_the_parquet_name(
        self, tmp_path: Path
    ) -> None:
        """The name order alone would give the stem to ``a1.PARQUET``."""
        probe = tmp_path / "probe"
        probe.write_bytes(b"")
        case_insensitive = (tmp_path / "PROBE").exists()
        probe.unlink()
        if case_insensitive:
            pytest.skip("a case-insensitive filesystem holds one file for both names")
        _write(tmp_path, "a1.parquet", "a1.PARQUET", "b.parquet")

        assert _scan(tmp_path, "b.parquet") == {
            "a1": ("./a1.parquet", ["data"]),
            "a1.PARQUET": ("./a1.PARQUET", ["data"]),
            "b": ("./b.parquet", ["data"]),
        }

    def test_a_file_beside_an_owner_that_is_not_cloud_native_keeps_its_role(
        self, tmp_path: Path
    ) -> None:
        """A GeoPackage kept as it is converts nothing, so its CSV is no source."""
        _write(tmp_path, "roads.gpkg", "roads.csv")

        assert _scan(tmp_path, "roads.gpkg") == {
            "roads": ("./roads.gpkg", ["data"]),
            "roads.csv": ("./roads.csv", ["data"]),
        }

    def test_the_item_primary_keeps_data_over_a_file_whose_stem_is_data(
        self, tmp_path: Path
    ) -> None:
        """The primary group goes first, though ``data`` sorts before ``scene``."""
        item_dir = tmp_path / "scene"
        _write(item_dir, "scene.tif", "data.csv")

        assert _scan(item_dir, "scene.tif", collection_level=False) == {
            "data": ("scene.tif", ["data"]),
            "data.csv": ("data.csv", ["data"]),
        }

    def test_role_files_never_own_the_stem(self, tmp_path: Path) -> None:
        _write(tmp_path, "roads.parquet", "roads.md", "roads.txt")

        assert _scan(tmp_path, "roads.parquet") == {
            "roads": ("./roads.parquet", ["data"]),
            "documentation": ("./roads.md", ["documentation"]),
            "roads.txt": ("./roads.txt", ["documentation"]),
        }

    def test_a_lone_pmtiles_is_the_visual(self, tmp_path: Path) -> None:
        """The scan of another stem sees tiles that render no GeoParquet yet."""
        _write(tmp_path, "basemap.pmtiles", "roads.parquet")

        assert _scan(tmp_path, "roads.parquet") == {
            "basemap-tiles": ("./basemap.pmtiles", ["visual"]),
            "roads": ("./roads.parquet", ["data"]),
        }

    def test_extension_role_of_a_lone_file_is_the_role_the_scan_gives(self, tmp_path: Path) -> None:
        """``check --fix`` backfills a missing role from the extension alone.

        It must give a PMTiles the role a fresh ``add`` gives it.
        """
        _write(tmp_path, "basemap.pmtiles")

        _href, roles = _scan(tmp_path, "basemap.pmtiles")["basemap-tiles"]
        assert [_get_asset_role(tmp_path / "basemap.pmtiles")] == roles

    def test_the_item_mirror_is_never_a_scanned_asset(self, tmp_path: Path) -> None:
        _write(tmp_path, "roads.parquet", "items.parquet")

        assert _scan(tmp_path, "roads.parquet") == {"roads": ("./roads.parquet", ["data"])}

    def test_a_gdal_statistics_sidecar_is_never_an_asset(self, tmp_path: Path) -> None:
        """GDAL writes ``.aux.xml`` after the first scan, so a rebuild differed."""
        item_dir = tmp_path / "scene"
        _write(item_dir, "scene.tif", "scene.tif.aux.xml")

        assert _scan(item_dir, "scene.tif", collection_level=False) == {
            "data": ("scene.tif", ["data"]),
        }

    def test_item_level_primary_is_data_and_its_source_is_source(self, tmp_path: Path) -> None:
        item_dir = tmp_path / "scene"
        _write(item_dir, "scene.tif", "scene.jp2", "scene.thumb.jpg")

        assert _scan(item_dir, "scene.tif", collection_level=False) == {
            "data": ("scene.tif", ["data"]),
            "scene.jp2": ("scene.jp2", ["source"]),
            "thumbnail": ("scene.thumb.jpg", ["thumbnail"]),
        }

    @pytest.mark.parametrize(
        ("level", "names", "primary", "key", "holder", "loser"),
        [
            # The item primary takes ``data``. The file ``data`` then wants the
            # stem key and its filename, and both are ``data``.
            ("item", ("scene.tif", "data"), "scene.tif", "data", "scene.tif", "data"),
            # The PMTiles takes ``zoning-tiles``. The file ``zoning-tiles`` then
            # wants the stem key and its filename, and both are ``zoning-tiles``.
            (
                "collection",
                ("zoning.parquet", "zoning.pmtiles", "zoning-tiles"),
                "zoning.parquet",
                "zoning-tiles",
                "zoning.pmtiles",
                "zoning-tiles",
            ),
        ],
    )
    def test_two_files_under_one_key_raise_the_collision(
        self,
        tmp_path: Path,
        level: str,
        names: tuple[str, ...],
        primary: str,
        key: str,
        holder: str,
        loser: str,
    ) -> None:
        """The second file replaced the first in the asset dict, with no error.

        versions.json then tracked both files and the STAC document held one.
        """
        directory = tmp_path / "scene" if level == "item" else tmp_path
        _write(directory, *names)

        with pytest.raises(AssetKeyCollisionError) as excinfo:
            _scan(directory, primary, collection_level=level == "collection")

        assert excinfo.value.context == {
            "collection_id": "land",
            "asset_key": key,
            "existing_href": holder,
            "new_href": loser,
        }


class TestValidateCollectionId:
    """_validate_collection_id security + STAC-compliance checks."""

    def test_valid_nested_id_passes(self) -> None:
        _validate_collection_id("boundaries/districts")  # no raise

    @pytest.mark.parametrize("bad", ["", "..", "a\\b", "a/../b"])
    def test_rejects_unsafe_ids(self, bad: str) -> None:
        with pytest.raises(ValueError, match=r"Invalid collection"):
            _validate_collection_id(bad)


class TestScanItemAssetsSymlinks:
    """_scan_item_assets rejects symlinks before is_dir()/is_file() branching."""

    def test_symlinked_filegdb_directory_is_not_tracked(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "roads"
        collection_dir.mkdir()
        primary = collection_dir / "roads.parquet"
        primary.write_bytes(b"parquet")

        # A real FileGDB lives outside the item; a symlink to it sits inside.
        real_gdb = tmp_path / "external" / "roads.gdb"
        real_gdb.mkdir(parents=True)
        (real_gdb / "a00000001.gdbtable").write_bytes(b"gdbtable")
        (collection_dir / "linked.gdb").symlink_to(real_gdb, target_is_directory=True)

        stac_assets, asset_files, _ = _scan_item_assets(
            item_dir=collection_dir,
            item_id="roads",
            primary_file=primary,
            collection_dir=collection_dir,
            collection_id="land",
        )

        assert "linked.gdb" not in asset_files
        assert all("linked.gdb" not in a.href for a in stac_assets.values())
        # The genuine primary file is still tracked.
        assert "roads.parquet" in asset_files


class TestExtractBboxWgs84:
    """wgs84_bbox CRS handling."""

    def test_projjson_dict_crs_is_passed_through(self) -> None:
        projjson = {"type": "ProjectedCRS", "name": "POSGAR 94 / Argentina 5"}
        meta = MagicMock()
        meta.crs = projjson
        meta.bbox = (5677585.0, 6132182.0, 5686964.0, 6140159.0)
        meta.geometry_column = None
        with patch(
            "portolan_cli.preparation.transform_bbox_to_wgs84",
            return_value=(-58.06, -34.94, -57.95, -34.87),
        ) as transform:
            result = wgs84_bbox(meta)
        assert result == [-58.06, -34.94, -57.95, -34.87]
        transform.assert_called_once_with(meta.bbox, projjson, cell_size=None)

    def test_string_crs_transformed(self) -> None:
        meta = MagicMock()
        meta.crs = "EPSG:3857"
        meta.bbox = (0.0, 0.0, 1.0, 1.0)
        with patch(
            "portolan_cli.preparation.transform_bbox_to_wgs84",
            return_value=(-1.0, -1.0, 2.0, 2.0),
        ) as transform:
            result = wgs84_bbox(meta)
        assert result == [-1.0, -1.0, 2.0, 2.0]
        transform.assert_called_once_with(meta.bbox, "EPSG:3857", cell_size=None)


class TestConvertVectorRetriesTransientInterrupt:
    """The add pipeline's ``convert_vector`` retries a transient DuckDB interrupt."""

    def test_convert_vector_retries_then_succeeds(self, tmp_path: Path) -> None:
        import geoparquet_io as gpio

        from portolan_cli.preparation import convert_vector

        class InterruptException(Exception):
            pass

        class _FakeTable:
            def add_bbox(self) -> _FakeTable:
                return self

            def sort_hilbert(self) -> _FakeTable:
                return self

            def write(self, path: str) -> None:
                Path(path).write_text("parquet-bytes", encoding="utf-8")

        calls = {"n": 0}

        def fake_convert(src: str) -> _FakeTable:
            calls["n"] += 1
            if calls["n"] == 1:
                raise InterruptException("Query interrupted")
            return _FakeTable()

        with patch.object(gpio, "convert", fake_convert):
            out = convert_vector(tmp_path / "in.geojson", tmp_path)

        assert calls["n"] == 2, "should retry exactly once after the transient interrupt"
        assert out == tmp_path / "in.parquet"
        assert out.exists()

    def test_convert_vector_does_not_retry_non_transient(self, tmp_path: Path) -> None:
        import geoparquet_io as gpio

        from portolan_cli.preparation import convert_vector

        calls = {"n": 0}

        def fake_convert(src: str) -> None:
            calls["n"] += 1
            raise ValueError("No CRS found")

        with (
            patch.object(gpio, "convert", fake_convert),
            pytest.raises(ValueError, match="No CRS found"),
        ):
            convert_vector(tmp_path / "in.geojson", tmp_path)

        assert calls["n"] == 1

    def test_convert_tabular_retries_then_succeeds(self, tmp_path: Path) -> None:
        import geoparquet_io as gpio

        from portolan_cli.preparation import convert_tabular

        class InterruptException(Exception):
            pass

        class _FakeTable:
            geometry_column = None

            def write(self, path: str) -> None:
                Path(path).write_text("parquet-bytes", encoding="utf-8")

        calls = {"n": 0}

        def fake_convert(src: str) -> _FakeTable:
            calls["n"] += 1
            if calls["n"] == 1:
                raise InterruptException("Query interrupted")
            return _FakeTable()

        with patch.object(gpio, "convert", fake_convert):
            out = convert_tabular(tmp_path / "in.csv", tmp_path)

        assert calls["n"] == 2, "should retry exactly once after the transient interrupt"
        assert out == tmp_path / "in.parquet"
        assert out.exists()


class TestConvertTabularKeepsAForeignFile:
    """``convert_tabular`` never writes over a Parquet file that its source did not make."""

    @pytest.mark.unit
    def test_a_foreign_parquet_stays_and_the_output_takes_a_distinct_name(
        self, tmp_path: Path
    ) -> None:
        import pyarrow.parquet as pq

        from portolan_cli.preparation import convert_tabular

        (tmp_path / "t.csv").write_text("id\n1\n")
        foreign = tmp_path / "t.parquet"
        foreign.write_bytes(b"operator data")

        first = convert_tabular(tmp_path / "t.csv", tmp_path)
        (tmp_path / "t.csv").write_text("id\n1\n2\n")
        second = convert_tabular(tmp_path / "t.csv", tmp_path)

        assert foreign.read_bytes() == b"operator data"
        assert first == second == tmp_path / "t-csv.parquet"
        assert pq.read_metadata(second).num_rows == 2

    @pytest.mark.unit
    def test_the_output_names_its_source(self, tmp_path: Path) -> None:
        import json

        import pyarrow.parquet as pq

        from portolan_cli.convert import PROVENANCE_KEY
        from portolan_cli.preparation import convert_tabular
        from portolan_core.checksums import compute_checksum

        (tmp_path / "t.csv").write_text("id\n1\n")

        out = convert_tabular(tmp_path / "t.csv", tmp_path)

        file_metadata = pq.read_metadata(out).metadata
        assert file_metadata is not None
        recorded = file_metadata[PROVENANCE_KEY.encode()]
        assert json.loads(recorded) == {
            "base": "absolute",
            "path": (tmp_path / "t.csv").resolve().as_posix(),
            "sha256": compute_checksum(tmp_path / "t.csv"),
        }


class TestIsRewriteTemp:
    """`add` must recognize the scratch file of an in-place rewrite."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "name",
        [
            ".roads.portolan-rewrite.parquet",
            "roads.portolan-rewrite.parquet",
            ".roads.portolan-rewrite.parquet.meta",
        ],
    )
    def test_it_recognizes_the_marker(self, name: str) -> None:
        """The hidden name, an older visible one, and the metadata pass."""
        from portolan_cli.preparation import is_rewrite_temp

        assert is_rewrite_temp(Path(name)) is True

    @pytest.mark.unit
    @pytest.mark.parametrize("name", ["roads.parquet", "portolan.parquet", "rewrite.parquet"])
    def test_it_leaves_real_data_alone(self, name: str) -> None:
        """A name that merely resembles the marker is still data."""
        from portolan_cli.preparation import is_rewrite_temp

        assert is_rewrite_temp(Path(name)) is False


class TestForceRule:
    """`add --force` keeps an existing output, for every format handler."""

    @staticmethod
    def _keep(target: Path, layout: object) -> MagicMock:
        from portolan_cli.preparation import _convert_and_extract_metadata

        # The handler reads the footer of the fake file through this open file.
        with (
            patch("portolan_cli.preparation.open_footer", return_value=MagicMock()),
            patch("portolan_cli.preparation.read_spatial_layout", return_value=layout),
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=None),
            patch("portolan_cli.preparation._rewrite_parquet_in_place") as rewrite,
            patch("portolan_cli.api.is_geoparquet", return_value=False),
            patch("portolan_cli.api.extract_geoparquet_metadata"),
        ):
            _convert_and_extract_metadata(target, target.parent, GEOPARQUET, force=True)
        return rewrite

    @pytest.mark.unit
    def test_geoparquet_without_covering_column_is_rewritten(self, tmp_path: Path) -> None:
        from portolan_cli.metadata import SpatialLayout

        target = tmp_path / "roads.parquet"
        target.write_bytes(b"PAR1")

        rewrite = self._keep(target, SpatialLayout(is_geoparquet=True, has_bbox_covering=False))

        rewrite.assert_called_once()

    @pytest.mark.unit
    def test_conforming_geoparquet_is_left_alone(self, tmp_path: Path) -> None:
        from portolan_cli.metadata import SpatialLayout

        target = tmp_path / "roads.parquet"
        target.write_bytes(b"PAR1")

        rewrite = self._keep(target, SpatialLayout(is_geoparquet=True, has_bbox_covering=True))

        rewrite.assert_not_called()

    @pytest.mark.unit
    def test_plugin_output_is_kept_without_converting(self, tmp_path: Path) -> None:
        """A plugin's own output is not a format it reads, so --force keeps it as it is."""
        from dataclasses import dataclass

        from portolan_cli.preparation import _convert_and_extract_metadata
        from tests.unit.plugins.stub_handler import StubHandler

        @dataclass
        class _Xyz(StubHandler):
            def output_path(self, source: Path, output_dir: Path) -> Path:
                return output_dir / f"{source.stem}.parquet"

            def convert(self, source: Path, output_dir: Path, catalog_root: Path | None) -> Path:
                raise AssertionError("convert must not run")

        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.convert import PROVENANCE_KEY, provenance_record

        source = tmp_path / "survey.xyz"
        source.write_text("1 2 3\n", encoding="utf-8")
        # The plugin names its source in the footer, so the file is its output.
        record = provenance_record(source)
        pq.write_table(
            pa.table({"a": [1]}).replace_schema_metadata({PROVENANCE_KEY: record}),
            tmp_path / "survey.parquet",
        )

        output, _ = _convert_and_extract_metadata(
            source, tmp_path, _Xyz("xyz", frozenset({".xyz"})), force=True
        )

        assert output == tmp_path / "survey.parquet"


class TestAssertRewriteKeptEverything:
    """The swap gate compares the source and the rewritten file."""

    @pytest.mark.unit
    def test_it_accepts_a_faithful_rewrite(self, tmp_path: Path) -> None:
        """Same rows, same columns, same CRS."""
        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything

        before = RewriteFidelity(row_count=10, crs={"id": 1}, columns=frozenset({"geometry"}))
        after = RewriteFidelity(
            row_count=10, crs={"id": 1}, columns=frozenset({"geometry", "bbox"})
        )

        with patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_it_refuses_a_lost_crs(self, tmp_path: Path) -> None:
        """A projected CRS that vanishes relabels every coordinate."""
        from pyproj import CRS

        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything
        from portolan_core.errors import RewriteFidelityError

        projected = CRS.from_epsg(3857).to_json_dict()
        before = RewriteFidelity(row_count=10, crs=projected, columns=frozenset({"geometry"}))
        after = RewriteFidelity(row_count=10, crs=None, columns=frozenset({"geometry", "bbox"}))

        with (
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after),
            pytest.raises(RewriteFidelityError, match="CRS"),
        ):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_it_refuses_an_unparsable_lost_crs(self, tmp_path: Path) -> None:
        """A CRS pyproj cannot read is not provably WGS84, so the gate holds."""
        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything
        from portolan_core.errors import RewriteFidelityError

        before = RewriteFidelity(row_count=10, crs={"id": 1}, columns=frozenset({"geometry"}))
        after = RewriteFidelity(row_count=10, crs=None, columns=frozenset({"geometry", "bbox"}))

        with (
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after),
            pytest.raises(RewriteFidelityError, match="CRS"),
        ):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    @pytest.mark.parametrize("epsg", [4326, "OGC:CRS84"])
    def test_a_dropped_wgs84_crs_is_not_a_loss(self, tmp_path: Path, epsg: object) -> None:
        from pyproj import CRS

        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything

        wgs84 = CRS.from_user_input(epsg if isinstance(epsg, str) else 4326).to_json_dict()
        before = RewriteFidelity(row_count=10, crs=wgs84, columns=frozenset({"geometry"}))
        after = RewriteFidelity(row_count=10, crs=None, columns=frozenset({"geometry", "bbox"}))

        with patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_it_refuses_a_changed_row_count(self, tmp_path: Path) -> None:
        """A rewrite that drops rows destroys data."""
        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything
        from portolan_core.errors import RewriteFidelityError

        before = RewriteFidelity(row_count=10, crs=None, columns=frozenset({"geometry"}))
        after = RewriteFidelity(row_count=9, crs=None, columns=frozenset({"geometry"}))

        with (
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after),
            pytest.raises(RewriteFidelityError, match="rows"),
        ):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_it_refuses_a_dropped_column(self, tmp_path: Path) -> None:
        """An attribute column must survive. A new one may appear."""
        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything
        from portolan_core.errors import RewriteFidelityError

        before = RewriteFidelity(row_count=1, crs=None, columns=frozenset({"geometry", "name"}))
        after = RewriteFidelity(row_count=1, crs=None, columns=frozenset({"geometry", "bbox"}))

        with (
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after),
            pytest.raises(RewriteFidelityError, match="name"),
        ):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_it_refuses_a_dropped_schema_key(self, tmp_path: Path) -> None:
        """A publisher key on the operator's file must survive the rewrite."""
        from portolan_cli.metadata import RewriteFidelity
        from portolan_cli.preparation import _assert_rewrite_kept_everything
        from portolan_core.errors import RewriteFidelityError

        columns = frozenset({"geometry"})
        before = RewriteFidelity(1, None, columns, extra_keys=frozenset({b"source"}))
        after = RewriteFidelity(1, None, columns, extra_keys=frozenset())

        with (
            patch("portolan_cli.preparation.read_rewrite_fidelity", return_value=after),
            pytest.raises(RewriteFidelityError, match="schema metadata keys \\['source'\\]"),
        ):
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", before)

    @pytest.mark.unit
    def test_an_unreadable_source_skips_the_gate(self, tmp_path: Path) -> None:
        """With nothing to compare against, the gate cannot judge."""
        from portolan_cli.preparation import _assert_rewrite_kept_everything

        with patch("portolan_cli.preparation.read_rewrite_fidelity") as read:
            _assert_rewrite_kept_everything(tmp_path / "a.parquet", tmp_path / "b.parquet", None)

        read.assert_not_called()


class TestTheGateSeesWhatTheRewriteDrops:
    """geoparquet-io 1.7.0 drops some publisher metadata that the old gate did not read."""

    @staticmethod
    def _geoparquet(path: Path, case: str) -> Path:
        import json

        import geopandas
        import pyarrow as pa
        import pyarrow.parquet as pq
        from shapely.geometry import Point

        frame = geopandas.GeoDataFrame(
            {"a": [1, 2, 3]}, geometry=[Point(0, 0), Point(1, 1), Point(2, 2)], crs=3857
        )
        frame["g2"] = geopandas.GeoSeries([Point(0, 0)] * 3).to_wkb()
        frame.to_parquet(path)
        table = pq.read_table(path)
        metadata = dict(table.schema.metadata or {})
        geo = json.loads(metadata[b"geo"])
        if case == "epoch":
            geo["columns"]["geometry"]["epoch"] = 2015.5
        elif case == "orientation":
            geo["columns"]["geometry"]["orientation"] = "counterclockwise"
        elif case == "undefined-crs":
            # An explicit null names an undefined CRS. No key means OGC:CRS84.
            geo["columns"]["g2"] = {"encoding": "WKB", "geometry_types": [], "crs": None}
        metadata[b"geo"] = json.dumps(geo).encode()
        fields = [
            field.with_metadata({b"description": b"count"})
            if case == "field-metadata" and field.name == "a"
            else field
            for field in table.schema
        ]
        # The pyarrow stub types the metadata as an invariant dict of bytes or str.
        schema_metadata = cast("dict[bytes | str, bytes | str]", metadata)
        pq.write_table(table.cast(pa.schema(fields, metadata=schema_metadata)), path)
        return path

    @pytest.mark.unit
    @pytest.mark.parametrize("case", ["epoch", "orientation", "field-metadata"])
    def test_the_file_is_kept(self, tmp_path: Path, case: str) -> None:
        from portolan_cli.preparation import convert_vector
        from portolan_cli.report import reporting

        source = self._geoparquet(tmp_path / "f.parquet", case)
        before = source.read_bytes()

        lines: list[tuple[str, str]] = []
        with reporting(lambda level, message: lines.append((level, message))):
            convert_vector(source, tmp_path)

        assert source.read_bytes() == before
        assert [level for level, m in lines if m.startswith("Kept f.parquet as it is")] == ["warn"]

    @pytest.mark.unit
    def test_a_file_with_nothing_to_lose_is_rewritten(self, tmp_path: Path) -> None:
        import pyarrow.parquet as pq

        from portolan_cli.preparation import convert_vector

        source = self._geoparquet(tmp_path / "f.parquet", "plain")

        convert_vector(source, tmp_path)

        assert "bbox" in pq.read_schema(source).names

    @pytest.mark.unit
    def test_a_rewrite_keeps_an_undefined_crs(self, tmp_path: Path) -> None:
        import json

        import pyarrow.parquet as pq

        from portolan_cli.preparation import convert_vector

        source = self._geoparquet(tmp_path / "f.parquet", "undefined-crs")

        convert_vector(source, tmp_path)

        metadata = pq.read_metadata(source).metadata or {}
        columns = json.loads(metadata[b"geo"])["columns"]
        assert "covering" in columns["geometry"]
        assert columns["g2"]["crs"] is None


class TestTheGateRefusesAnUnfaithfulRewrite:
    """A wrong table from the converter leaves the operator's file as it is."""

    @staticmethod
    def _rewrite(tmp_path: Path, change: Callable[[Any], Any]) -> tuple[bool, str]:
        """Rewrite a file from a changed table. Return whether it kept its bytes, and the reason."""
        import geopandas
        import geoparquet_io as gpio
        from shapely.geometry import Point

        from portolan_cli.preparation import convert_vector
        from portolan_core.errors import RewriteFidelityError

        # A row check that reads id from the path would see no change of id.
        source = tmp_path / "id=1" / "a.parquet"
        source.parent.mkdir()
        frame = {"id": [1, 2], "geometry": [Point(0, 0), Point(1, 1)]}
        geopandas.GeoDataFrame(frame, crs=4326).to_parquet(source)
        before = source.read_bytes()
        table = gpio.read(str(source))
        table = type(table)(change(table.to_arrow()), geometry_column="geometry")
        with (
            patch("geoparquet_io.read", return_value=table),
            patch("geoparquet_io.convert", return_value=table),
            pytest.raises(RewriteFidelityError) as caught,
        ):
            convert_vector(source, source.parent, strict=True)
        return source.read_bytes() == before, caught.value.lost

    @pytest.mark.unit
    def test_it_refuses_a_changed_type(self, tmp_path: Path) -> None:
        import pyarrow as pa

        def change(table: Any) -> Any:
            return table.set_column(0, "id", table["id"].cast(pa.string()))

        assert self._rewrite(tmp_path, change) == (
            True,
            "the type of the column id: int64 became string",
        )

    @pytest.mark.unit
    def test_it_refuses_an_added_column(self, tmp_path: Path) -> None:
        def change(table: Any) -> Any:
            return table.append_column("gid", table["id"])

        assert self._rewrite(tmp_path, change) == (
            True,
            "its schema, because the rewrite added the columns ['gid']",
        )

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("column", "values", "lost"),
        [
            ("geometry", ["POINT (0 0.5)", "POINT (1 1)"], "values of the columns ['geometry']"),
            ("geometry", [None, "POINT (1 1)"], "values of the columns ['geometry']"),
            ("geometry", ["POINT (1 1)", "POINT (0 0)"], "the match between columns"),
            ("id", [1, 3], "values of the columns ['id']"),
        ],
        ids=["other-shape", "null-shape", "swapped-shapes", "other-value"],
    )
    def test_it_refuses_a_changed_row(
        self, tmp_path: Path, column: str, values: list[Any], lost: str
    ) -> None:
        import pyarrow as pa
        import shapely

        def change(table: Any) -> Any:
            cells = values if column == "id" else shapely.to_wkb(shapely.from_wkt(values)).tolist()
            index = table.schema.get_field_index(column)
            kind = pa.int64() if column == "id" else pa.binary()
            return table.set_column(index, column, pa.array(cells, kind))

        assert self._rewrite(tmp_path, change) == (True, lost)

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("option", "index"),
        [("spatial_index", name) for name in ("h3", "s2", "quadkey", "a5", "kdtree")]
        + [("sort", "quadkey")],
    )
    def test_the_configured_index_column_is_no_change(
        self, tmp_path: Path, option: str, index: str
    ) -> None:
        import geopandas
        import pyarrow.parquet as pq
        from shapely.geometry import Point

        from portolan_cli.conversion_config import VectorSettings
        from portolan_cli.partitioning import PARTITION_COLUMNS
        from portolan_cli.preparation import convert_vector

        source = tmp_path / "a.parquet"
        points = [Point(i / 100, i / 100) for i in range(200)]
        geopandas.GeoDataFrame({"id": range(200)}, geometry=points, crs=4326).to_parquet(source)
        settings = VectorSettings(resolution=5, **cast("dict[str, Any]", {option: index}))

        convert_vector(source, tmp_path, settings=settings, strict=True)

        expected = {"id", "geometry", "bbox", PARTITION_COLUMNS[index]}
        assert set(pq.read_schema(source).names) == expected

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("kind", "values", "rewritten"),
        [
            ("dictionary<values=string, indices=int32>", ["a", "b"], True),
            ("large_string", ["a", "b"], True),
            ("large_list<large_string>", [["a"], []], True),
            ("struct<x: large_string>", [{"x": "a"}, {"x": "b"}], True),
            ("null", [None, None], True),
            ("time32[ms]", [1, 2], True),
            ("timestamp[ms, tz=UTC]", [1, 2], True),
            ("timestamp[ns, tz=UTC]", [1000, -2000, None], True),
            ("timestamp[ns, tz=UTC]", [1000, 2001, None], False),
            ("timestamp[us, tz=Europe/Paris]", [1, 2], True),
            ("timestamp[ns, tz=Europe/Paris]", [1000, -2000, None], True),
            ("timestamp[ns, tz=Europe/Paris]", [1000, 2001, None], False),
            ("duration[us]", [1, 2], False),
        ],
    )
    def test_a_rewrite_never_changes_what_a_column_holds(
        self, tmp_path: Path, kind: str, values: list[Any], rewritten: bool
    ) -> None:
        import geopandas
        import pyarrow as pa
        import pyarrow.parquet as pq
        from shapely.geometry import Point

        from portolan_cli.preparation import convert_vector

        types: dict[str, Any] = {
            "dictionary<values=string, indices=int32>": pa.dictionary(pa.int32(), pa.string()),
            "large_string": pa.large_string(),
            "large_list<large_string>": pa.large_list(pa.large_string()),
            "struct<x: large_string>": pa.struct([("x", pa.large_string())]),
            "null": pa.null(),
            "time32[ms]": pa.time32("ms"),
            "timestamp[ms, tz=UTC]": pa.timestamp("ms", "UTC"),
            "timestamp[ns, tz=UTC]": pa.timestamp("ns", "UTC"),
            "timestamp[us, tz=Europe/Paris]": pa.timestamp("us", "Europe/Paris"),
            "timestamp[ns, tz=Europe/Paris]": pa.timestamp("ns", "Europe/Paris"),
            "duration[us]": pa.duration("us"),
        }
        source = tmp_path / "a.parquet"
        points = [Point(i, i) for i in range(len(values))]
        geopandas.GeoDataFrame(geometry=points, crs=4326).to_parquet(source)
        table = pq.read_table(source).append_column("v", pa.array(values, types[kind]))
        pq.write_table(table, source)
        before = source.read_bytes()
        held = table["v"].to_pylist()

        convert_vector(source, tmp_path)

        assert (source.read_bytes() != before) is rewritten
        assert pq.read_table(source)["v"].to_pylist() == held


class TestTheRewrittenFooterIsReadOnce:
    """The rewrite gate reads the footer of the new file. The metadata read reuses it."""

    @pytest.mark.unit
    def test_an_in_place_rewrite_opens_each_file_twice(self, tmp_path: Path) -> None:
        import geopandas
        from click.testing import CliRunner
        from shapely.geometry import Point

        from portolan_cli.cli import cli
        from portolan_cli.metadata.geoparquet import extract_geoparquet_metadata
        from portolan_cli.preparation import prepare_item
        from portolan_core import trace
        from portolan_core.run_state import RunState

        init = CliRunner().invoke(cli, ["init", str(tmp_path), "--auto", "--license", "CC-BY-4.0"])
        assert init.exit_code == 0, init.output
        (tmp_path / "c1").mkdir()
        source = tmp_path / "c1" / "c1.parquet"
        geopandas.GeoDataFrame(
            {"a": [1, 2]}, geometry=[Point(0, 0), Point(1, 1)], crs=4326
        ).to_parquet(source)
        state = RunState.open(tmp_path)

        with trace.tracing():
            prepared = prepare_item(
                path=source, catalog_root=tmp_path, collection_id="c1", state=state
            )
            # Finalization reads the footer again through the run memo.
            metadata = extract_geoparquet_metadata(source, state=state)
            opens = trace.counters()["parquet.opens"]

        assert prepared.created_output is False
        assert "bbox" in metadata.schema
        # One footer of each file, and one read of each file for its rows.
        assert opens == 4


class TestRasterAddCountsGdalReads:
    """Count Python and GDAL reads, including the VRT's second source open."""

    @staticmethod
    def _opens(catalog: Path, source: Path) -> int:
        from click.testing import CliRunner

        from portolan_cli.cli import cli
        from portolan_cli.metadata.cog import extract_cog_metadata
        from portolan_cli.preparation import prepare_item
        from portolan_core import trace
        from portolan_core.run_state import RunState

        init = CliRunner().invoke(cli, ["init", str(catalog), "--auto", "--license", "CC-BY-4.0"])
        assert init.exit_code == 0, init.output
        state = RunState.open(catalog)
        with trace.tracing():
            prepared = prepare_item(
                path=source, catalog_root=catalog, collection_id="scenes", state=state
            )
            # Finalization reads the item metadata again through the run memo.
            state.memo("cog.metadata", source.with_suffix(".tif"), extract_cog_metadata)
            opens: int = trace.counters()["raster.opens"]
        assert prepared.item_json_path is not None
        assert "STATISTICS_MEAN" in TestAnAddedCogCarriesItsStatistics._tags(
            source.with_suffix(".tif")
        )
        return opens

    @pytest.mark.unit
    def test_a_gtiff_add_counts_the_vrt_and_its_source(self, tmp_path: Path) -> None:
        import numpy as np
        import rasterio
        from rasterio.transform import from_origin

        source = tmp_path / "scenes" / "s1" / "s1.tiff"
        source.parent.mkdir(parents=True)
        with rasterio.open(
            source, "w", driver="GTiff", width=600, height=600, count=1, dtype="uint8",
            crs="EPSG:4326", transform=from_origin(0, 1, 0.001, 0.001),
        ) as dst:  # fmt: skip
            dst.write(np.arange(600 * 600, dtype="uint32").reshape(1, 600, 600) % 251)

        # The source, the VRT and its source, two overview scratch opens,
        # the new COG, and the thumbnail read.
        assert self._opens(tmp_path, source) == 7

    @pytest.mark.unit
    def test_a_cog_with_no_statistics_counts_the_vrt_and_its_source(
        self, tmp_path: Path, fixtures_dir: Path
    ) -> None:
        import shutil

        source = tmp_path / "scenes" / "s1" / "s1.tif"
        source.parent.mkdir(parents=True)
        shutil.copy(fixtures_dir / "raster" / "valid" / "rgb.tif", source)

        # The source, the VRT and its source, the rewritten COG, and the thumbnail read.
        assert self._opens(tmp_path, source) == 5


class TestRewriteOrKeep:
    """A failed rewrite keeps the file. It never fails the whole `add`."""

    @staticmethod
    def _kept(tmp_path: Path, error: Exception) -> list[tuple[str, str]]:
        """Run ``_rewrite_or_keep`` with a rewrite that raises ``error``, and return its lines."""
        from portolan_cli.conversion_config import VectorSettings
        from portolan_cli.preparation import _rewrite_or_keep
        from portolan_cli.report import reporting

        source = tmp_path / "roads.parquet"
        source.write_bytes(b"PAR1")
        lines: list[tuple[str, str]] = []
        with (
            patch("portolan_cli.preparation._rewrite_parquet_in_place", side_effect=error),
            reporting(lambda level, message: lines.append((level, message))),
        ):
            _rewrite_or_keep(source, VectorSettings(), None)
        assert source.read_bytes() == b"PAR1"
        return lines

    @pytest.mark.unit
    def test_a_fidelity_failure_keeps_the_file(self, tmp_path: Path) -> None:
        """The operator reads what the rewrite would have lost."""
        from portolan_core.errors import RewriteFidelityError

        error = RewriteFidelityError("roads.parquet", "the CRS it declared")

        assert self._kept(tmp_path, error) == [
            (
                "warn",
                "Kept roads.parquet as it is: it would lose the CRS it declared. "
                "'portolan check' will still report this file.",
            )
        ]

    @pytest.mark.unit
    def test_any_other_failure_also_keeps_the_file(self, tmp_path: Path) -> None:
        """A malformed geometry must not turn `add` into a failure."""
        error = RuntimeError("Invalid Input Error: Skipping beyond end of binary data")

        assert self._kept(tmp_path, error) == [
            (
                "warn",
                (
                    "Kept roads.parquet as it is: geoparquet-io could not rewrite it "
                    "(Invalid Input Error: Skipping beyond end of binary data)"
                ),
            )
        ]


class TestAnAddedCogCarriesItsStatistics:
    """``convert_raster`` embeds band statistics in a COG that has none."""

    @staticmethod
    def _tags(path: Path) -> dict[str, str]:
        import rasterio

        with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(path) as src:
            tags: dict[str, str] = src.tags(1)
        return tags

    @staticmethod
    def _spy_rewrite(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
        """Record each COG that the statistics rewrite gets."""
        from portolan_cli import preparation

        calls: list[Path] = []
        real = preparation._embed_statistics

        def spy(src: Any, source: Path, output: Path) -> Path | None:
            calls.append(source)
            return real(src, source, output)

        monkeypatch.setattr(preparation, "_embed_statistics", spy)
        return calls

    @pytest.mark.parametrize("width", [1, 17, 500])
    def test_small_striped_cog_gets_statistics_during_preparation(
        self, tmp_path: Path, width: int, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A valid small striped COG needs a legal tile size for its statistics rewrite."""
        import numpy as np
        import rasterio
        from rasterio.transform import from_origin

        from portolan_cli.catalog import init_catalog
        from portolan_cli.convert import validate_cog
        from portolan_cli.metadata.statistics import embedded_statistics
        from portolan_cli.preparation import prepare_item

        init_catalog(tmp_path, license_id="CC0-1.0")
        source = tmp_path / "scenes" / "s1" / "s1.tif"
        source.parent.mkdir(parents=True)
        pixels = np.arange(7 * width, dtype="uint16").reshape(1, 7, width)
        with rasterio.open(
            source, "w", driver="GTiff", width=width, height=7, count=1, dtype="uint16",
            crs="EPSG:32618", transform=from_origin(100, 200, 3, 4),
        ) as dst:  # fmt: skip
            dst.write(pixels)
        assert validate_cog(source) is None
        assert embedded_statistics(source) == "missing"

        prepared = prepare_item(path=source, catalog_root=tmp_path, collection_id="scenes")

        assert prepared.item_json_path is not None
        assert embedded_statistics(source) == "present"
        assert validate_cog(source) is None
        with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(source) as cog:
            np.testing.assert_array_equal(cog.read(), pixels)
            assert float(cog.tags(1)["STATISTICS_MEAN"]) == pytest.approx(pixels.mean())
            assert cog.overviews(1) == []
            assert cog.block_shapes == [(512, 512)]
        captured = capsys.readouterr()
        assert "rewrite that adds them failed" not in captured.out + captured.err
        assert list(tmp_path.rglob("*.aux.xml")) == []

    @pytest.mark.unit
    def test_a_lossless_cog_gets_its_statistics_once(
        self, tmp_path: Path, fixtures_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import shutil

        from portolan_cli.preparation import convert_raster

        cog = tmp_path / "rgb.tif"
        shutil.copy(fixtures_dir / "raster" / "valid" / "rgb.tif", cog)
        assert "STATISTICS_MEAN" not in self._tags(cog)
        calls = self._spy_rewrite(monkeypatch)

        convert_raster(cog, tmp_path)
        first = cog.read_bytes()
        convert_raster(cog, tmp_path)

        assert calls == [cog]
        assert cog.read_bytes() == first
        tags = self._tags(cog)
        assert {"STATISTICS_MINIMUM", "STATISTICS_MAXIMUM", "STATISTICS_MEAN"} <= set(tags)
        assert {"STATISTICS_STDDEV", "STATISTICS_VALID_PERCENT"} <= set(tags)
        assert sorted(p.name for p in tmp_path.rglob("*.aux.xml")) == []

    @pytest.mark.unit
    def test_a_cog_converted_to_another_directory_keeps_its_source(
        self, tmp_path: Path, fixtures_dir: Path
    ) -> None:
        """The statistics go into the output. The source in another directory stays as it is."""
        import shutil

        from portolan_cli.preparation import convert_raster

        (tmp_path / "in").mkdir()
        (tmp_path / "out").mkdir()
        cog = tmp_path / "in" / "rgb.tif"
        shutil.copy(fixtures_dir / "raster" / "valid" / "rgb.tif", cog)
        before = cog.read_bytes()

        output = convert_raster(cog, tmp_path / "out")

        assert cog.read_bytes() == before
        assert output == tmp_path / "out" / "rgb.tif"
        assert "STATISTICS_MEAN" in self._tags(output)
        assert sorted(p.name for p in tmp_path.rglob(".*")) == []

    @pytest.mark.unit
    def test_a_lossy_cog_stays_and_the_add_says_why(
        self,
        tmp_path: Path,
        fixtures_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from portolan_cli.report import reporting

        """GDAL re-encodes JPEG and WEBP tiles on every copy, so a rewrite loses quality."""
        from rio_cogeo.cogeo import cog_translate
        from rio_cogeo.profiles import cog_profiles

        from portolan_cli.preparation import convert_raster

        cog = tmp_path / "photo.tif"
        cog_translate(
            str(fixtures_dir / "raster" / "valid" / "rgb.tif"),
            str(cog),
            cog_profiles.get("jpeg"),
            quiet=True,
        )
        before = cog.read_bytes()
        calls = self._spy_rewrite(monkeypatch)

        lines: list[tuple[str, str]] = []
        with reporting(lambda level, message: lines.append((level, message))):
            convert_raster(cog, tmp_path)

        assert calls == []
        assert cog.read_bytes() == before
        assert lines == [
            (
                "warn",
                (
                    "photo.tif has no band statistics in the file (PTL-DAT-009). "
                    "Portolan keeps it as it is, because its tiles use lossy compression "
                    "and a rewrite would re-encode them."
                ),
            )
        ]

    @pytest.mark.unit
    def test_a_lossy_codec_setting_keeps_the_pixels_of_a_lossless_cog(
        self, tmp_path: Path, fixtures_dir: Path
    ) -> None:
        """The rewrite only adds statistics. It must not re-encode the pixels with JPEG."""
        import shutil

        import numpy as np
        import rasterio

        from portolan_cli.conversion_config import CogSettings, settings_override
        from portolan_cli.preparation import convert_raster

        cog = tmp_path / "rgb.tif"
        shutil.copy(fixtures_dir / "raster" / "valid" / "rgb.tif", cog)
        with rasterio.open(cog) as src:
            before = src.read()

        with settings_override(cog=CogSettings(compression="JPEG", quality=50)):
            convert_raster(cog, tmp_path)

        with rasterio.open(cog) as src:
            assert np.array_equal(src.read(), before)
            assert "JPEG" not in src.tags(ns="IMAGE_STRUCTURE").get("COMPRESSION", "")
        assert "STATISTICS_MEAN" in self._tags(cog)

    @pytest.mark.unit
    def test_a_cog_with_an_empty_band_is_rewritten_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A band with no valid pixel has no statistics to embed. One rewrite is enough."""
        import rasterio
        from rasterio.shutil import copy

        from portolan_cli.preparation import convert_raster

        source = _two_bands_one_empty(tmp_path / "src.tif")
        cog = tmp_path / "scene.tif"
        # The GDAL COG driver keeps the empty band. rio-cogeo writes 1 into it.
        with rasterio.Env(GDAL_PAM_ENABLED="NO"):
            copy(source, cog, driver="COG", compress="DEFLATE")
        source.unlink()
        calls = self._spy_rewrite(monkeypatch)

        convert_raster(cog, tmp_path)
        first = cog.read_bytes()
        convert_raster(cog, tmp_path)

        assert calls == [cog]
        assert cog.read_bytes() == first


class TestTheStatisticsRewriteKeepsEveryPixel:
    """The rewrite adds statistics to a COG the operator made. It changes no pixel."""

    @pytest.mark.unit
    def test_a_nodata_pixel_of_one_band_stays_nodata(self, tmp_path: Path) -> None:
        import numpy as np
        import rasterio
        from rasterio.shutil import copy
        from rasterio.transform import from_origin

        from portolan_cli.preparation import convert_raster

        data = np.full((3, 64, 64), 50, "uint8")
        data[0, :8, :] = 0
        source = tmp_path / "src.tif"
        with rasterio.open(
            source, "w", driver="GTiff", width=64, height=64, count=3, dtype="uint8",
            crs="EPSG:4326", transform=from_origin(0, 1, 0.01, 0.01), nodata=0,
        ) as dst:  # fmt: skip
            dst.write(data)
        cog = tmp_path / "scene.tif"
        with rasterio.Env(GDAL_PAM_ENABLED="NO"):
            copy(source, cog, driver="COG", compress="DEFLATE")
        source.unlink()

        convert_raster(cog, tmp_path)

        with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(cog) as out:
            assert np.array_equal(out.read(), data)
            assert "STATISTICS_MEAN" in out.tags(1)


def _two_bands_one_empty(path: Path) -> Path:
    """Write a striped GTiff whose band 1 is all nodata and band 2 holds 7."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    data = np.zeros((2, 64, 64), "uint8")
    data[1] = 7
    with rasterio.open(
        path, "w", driver="GTiff", width=64, height=64, count=2, dtype="uint8",
        crs="EPSG:4326", transform=from_origin(0, 1, 0.01, 0.01), nodata=0,
    ) as dst:  # fmt: skip
        dst.write(data)
    return path


class TestBandStatisticsWriteNoSidecar:
    """Reading band statistics leaves no ``.aux.xml`` beside the COG."""

    @pytest.mark.unit
    def test_computed_statistics_leave_no_sidecar(self, tmp_path: Path, fixtures_dir: Path) -> None:
        import shutil

        from portolan_cli.metadata.statistics import extract_band_statistics

        cog = tmp_path / "rgb.tif"
        shutil.copy(fixtures_dir / "raster" / "valid" / "rgb.tif", cog)

        stats = extract_band_statistics(cog, mode="approx")

        assert len(stats) == 3
        assert sorted(p.name for p in tmp_path.iterdir()) == ["rgb.tif"]


@pytest.mark.unit
def test_a_scan_keeps_an_unlinked_json_with_a_batch_sibling_name(tmp_path: Path) -> None:
    _write(tmp_path, "a.parquet", "b.parquet")
    (tmp_path / "a.json").write_text('{"type": "Fea', encoding="utf-8")

    _assets, files, _paths = _scan_item_assets(
        item_dir=tmp_path,
        item_id="b",
        primary_file=tmp_path / "b.parquet",
        collection_dir=tmp_path,
        collection_id="land",
        exclude_paths=frozenset({tmp_path / "a.parquet", tmp_path / "b.parquet"}),
    )

    assert set(files) == {"a.json", "b.parquet"}


@pytest.mark.unit
def test_a_role_that_is_no_list_makes_no_data_asset() -> None:
    assets = {"meta": {"roles": "metadata"}, "other": {"roles": 1}}
    assert data_asset_key(assets) is None
    assert data_asset_key({**assets, "data": {"href": "./a.tif"}}) == "data"
