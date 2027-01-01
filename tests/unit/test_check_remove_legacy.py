"""Unit tests for --remove-legacy flag in check command."""

from __future__ import annotations

import os
import shutil
import tempfile
from collections import Counter
from pathlib import Path
from unittest.mock import MagicMock, patch

import geopandas
import numpy as np
import pytest
import rasterio
from hypothesis import example, given
from hypothesis import strategies as st
from rasterio.transform import from_origin

from portolan_cli.convert import ConversionReport, ConversionResult, ConversionStatus
from portolan_cli.scan.check import (
    check_directory,
    get_legacy_files_to_remove,
    remove_legacy_files,
)

# One pair of a source and its conversion, because a fake file proves nothing.
VALID = Path(__file__).parents[1] / "fixtures" / "vector" / "valid"


def _write_source(source: Path) -> None:
    """Write the rows of ``points.parquet`` in a format that keeps each value."""
    geopandas.read_file(VALID / "points.geojson").to_file(source)


# Fixtures


@pytest.fixture
def shapefile_with_sidecars(tmp_path: Path) -> Path:
    """Create a shapefile with common sidecar files."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    # Primary .shp file
    shp = data_dir / "test.shp"
    shp.write_bytes(b"fake shapefile data")

    # Required sidecars
    (data_dir / "test.dbf").write_bytes(b"fake dbf")
    (data_dir / "test.shx").write_bytes(b"fake shx")

    # Optional sidecars
    (data_dir / "test.prj").write_text("GEOGCS[...]")
    (data_dir / "test.cpg").write_text("UTF-8")

    return shp


@pytest.fixture
def shapefile_with_all_sidecars(tmp_path: Path) -> Path:
    """Create a shapefile with ALL possible sidecar files including XML metadata."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    # Primary .shp file
    shp = data_dir / "test.shp"
    shp.write_bytes(b"fake shapefile data")

    # Required sidecars
    (data_dir / "test.dbf").write_bytes(b"fake dbf")
    (data_dir / "test.shx").write_bytes(b"fake shx")

    # Optional sidecars
    (data_dir / "test.prj").write_text("GEOGCS[...]")
    (data_dir / "test.cpg").write_text("UTF-8")
    (data_dir / "test.sbn").write_bytes(b"fake sbn")
    (data_dir / "test.sbx").write_bytes(b"fake sbx")
    (data_dir / "test.qix").write_bytes(b"fake qix")

    # XML metadata sidecars (ArcGIS/ESRI)
    (data_dir / "test.xml").write_text("<metadata>test</metadata>")
    (data_dir / "test.shp.xml").write_text("<metadata>shapefile</metadata>")

    return shp


@pytest.fixture
def filegdb_directory(tmp_path: Path) -> Path:
    """Create a FileGDB directory structure."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    gdb = data_dir / "dataset.gdb"
    gdb.mkdir()

    # FileGDB internal files
    (gdb / "a00000001.gdbtable").write_bytes(b"fake gdbtable")
    (gdb / "a00000001.gdbtablx").write_bytes(b"fake gdbtablx")
    (gdb / "gdb").write_bytes(b"fake gdb marker")

    return gdb


@pytest.fixture
def geojson_file(tmp_path: Path) -> Path:
    """Create a simple GeoJSON file."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    geojson = data_dir / "points.geojson"
    geojson.write_text('{"type": "FeatureCollection", "features": []}')

    return geojson


@pytest.fixture
def converted_parquet(tmp_path: Path) -> Path:
    """Create a converted GeoParquet file (simulating successful conversion)."""
    data_dir = tmp_path / "data"
    data_dir.mkdir(exist_ok=True)

    parquet = data_dir / "points.parquet"
    parquet.write_bytes(b"PAR1fake parquet data")

    return parquet


# Tests: get_legacy_files_to_remove


@pytest.mark.unit
class TestGetLegacyFilesToRemove:
    """Tests for identifying which legacy files should be removed."""

    def test_returns_source_file_for_successful_conversion(
        self,
        tmp_path: Path,
    ) -> None:
        """Should return the source file when conversion succeeded."""
        # Create source and output files
        source = tmp_path / "data.fgb"
        _write_source(source)
        output = tmp_path / "data.parquet"
        shutil.copy(VALID / "points.parquet", output)

        result = ConversionResult(
            source=source,
            output=output,
            format_from="GeoJSON",
            format_to="GeoParquet",
            status=ConversionStatus.SUCCESS,
            error=None,
            duration_ms=100,
        )
        report = ConversionReport(results=[result])

        files_to_remove = get_legacy_files_to_remove(report)

        assert source in files_to_remove
        assert len(files_to_remove) == 1

    def test_returns_empty_for_failed_conversion(
        self,
        tmp_path: Path,
    ) -> None:
        """Should not return files when conversion failed."""
        source = tmp_path / "bad.geojson"
        source.write_text("{}")

        result = ConversionResult(
            source=source,
            output=None,
            format_from="GeoJSON",
            format_to="GeoParquet",
            status=ConversionStatus.FAILED,
            error="Conversion failed",
            duration_ms=50,
        )
        report = ConversionReport(results=[result])

        files_to_remove = get_legacy_files_to_remove(report)

        assert len(files_to_remove) == 0

    def test_returns_empty_for_skipped_conversion(
        self,
        tmp_path: Path,
    ) -> None:
        """Should not return files when conversion was skipped."""
        source = tmp_path / "data.parquet"
        source.write_bytes(b"already parquet")

        result = ConversionResult(
            source=source,
            output=source,
            format_from="GeoParquet",
            format_to="GeoParquet",
            status=ConversionStatus.SKIPPED,
            error=None,
            duration_ms=0,
        )
        report = ConversionReport(results=[result])

        files_to_remove = get_legacy_files_to_remove(report)

        assert len(files_to_remove) == 0

    def test_returns_empty_when_output_missing(
        self,
        tmp_path: Path,
    ) -> None:
        """Should not return files if output doesn't exist (safety check)."""
        source = tmp_path / "data.geojson"
        source.write_text("{}")
        output = tmp_path / "data.parquet"  # Does NOT exist

        result = ConversionResult(
            source=source,
            output=output,
            format_from="GeoJSON",
            format_to="GeoParquet",
            status=ConversionStatus.SUCCESS,
            error=None,
            duration_ms=100,
        )
        report = ConversionReport(results=[result])

        files_to_remove = get_legacy_files_to_remove(report)

        # Should NOT include source since output doesn't exist
        assert len(files_to_remove) == 0

    def test_multiple_conversions_mixed_results(
        self,
        tmp_path: Path,
    ) -> None:
        """Should only return sources from successful conversions."""
        # Successful conversion
        source1 = tmp_path / "good.fgb"
        _write_source(source1)
        output1 = tmp_path / "good.parquet"
        shutil.copy(VALID / "points.parquet", output1)

        # Failed conversion
        source2 = tmp_path / "bad.geojson"
        source2.write_text("{}")

        results = [
            ConversionResult(
                source=source1,
                output=output1,
                format_from="GeoJSON",
                format_to="GeoParquet",
                status=ConversionStatus.SUCCESS,
                error=None,
                duration_ms=100,
            ),
            ConversionResult(
                source=source2,
                output=None,
                format_from="GeoJSON",
                format_to="GeoParquet",
                status=ConversionStatus.FAILED,
                error="Failed",
                duration_ms=50,
            ),
        ]
        report = ConversionReport(results=results)

        files_to_remove = get_legacy_files_to_remove(report)

        assert source1 in files_to_remove
        assert source2 not in files_to_remove
        assert len(files_to_remove) == 1


@pytest.mark.unit
def test_a_source_with_unreadable_layers_stays(
    filegdb_directory: Path, converted_parquet: Path
) -> None:
    """GDAL lists no layer here, so nothing proves that the output holds all of them."""
    result = ConversionResult(
        source=filegdb_directory,
        output=converted_parquet,
        format_from="FileGDB",
        format_to="GeoParquet",
        status=ConversionStatus.SUCCESS,
        error=None,
        duration_ms=0,
    )

    assert get_legacy_files_to_remove(ConversionReport(results=[result])) == []


@pytest.mark.unit
def test_a_source_that_a_plugin_converts_stays(tmp_path: Path) -> None:
    """A plugin can claim a built-in extension, and its output can lack a column."""
    source = tmp_path / "a.fgb"
    _write_source(source)
    result = ConversionResult(
        source=source,
        output=VALID / "points.parquet",
        format_from="GeoJSON",
        format_to="GeoParquet",
        status=ConversionStatus.SUCCESS,
        error=None,
        duration_ms=0,
    )
    report = ConversionReport(results=[result])

    assert get_legacy_files_to_remove(report) == [source]
    with patch("portolan_cli.plugins.formats.select_handler", return_value=("other", None)):
        assert get_legacy_files_to_remove(report) == []


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "reason"),
    [
        ("a.fgb", "the output has other rows or shapes"),
        ("a.plugin", "Portolan cannot compare the output of a plugin with it"),
    ],
)
def test_a_source_that_nothing_proves_replaced_stays(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, name: str, reason: str
) -> None:
    source = tmp_path / name
    points = geopandas.read_file(VALID / "points.geojson")
    # GDAL reads a FlatGeobuf under any name, so only the rule for plugins keeps that file.
    rows = points[1:] if name == "a.fgb" else points
    rows.to_file(source, driver="FlatGeobuf")
    result = ConversionResult(
        source=source,
        output=VALID / "points.parquet",
        format_from="any",
        format_to="GeoParquet",
        status=ConversionStatus.SUCCESS,
        error=None,
        duration_ms=0,
    )

    assert get_legacy_files_to_remove(ConversionReport(results=[result])) == []
    assert f"Kept {name}: {reason}" in caplog.text


@pytest.mark.unit
@pytest.mark.parametrize(("bands", "size", "goes"), [(1, 32, True), (1, 16, False), (2, 32, False)])
def test_a_raster_goes_only_when_the_output_has_each_band_and_each_pixel(
    tmp_path: Path, bands: int, size: int, *, goes: bool
) -> None:
    """The output has one band of 32 x 32 pixels, or a part of the source."""
    source, output = tmp_path / "a.tiff", tmp_path / "a.tif"
    grid = {"driver": "GTiff", "dtype": "uint8", "crs": "EPSG:4326"}
    place = from_origin(0, 1, 0.01, 0.01)
    for path, count, width in ((source, bands, 32), (output, 1, size)):
        with rasterio.open(
            path, "w", count=count, width=width, height=width, transform=place, **grid
        ) as image:
            image.write(np.ones((count, width, width), "uint8"))
    result = ConversionResult(
        source=source,
        output=output,
        format_from="GeoTIFF",
        format_to="COG",
        status=ConversionStatus.SUCCESS,
        error=None,
        duration_ms=0,
    )

    assert get_legacy_files_to_remove(ConversionReport(results=[result])) == [source] * goes


@pytest.mark.unit
@pytest.mark.parametrize("moved", [False, True])
def test_a_source_stays_when_only_its_last_shape_differs(tmp_path: Path, *, moved: bool) -> None:
    """The rows fill more than one batch of 65,536 rows."""
    source, output = tmp_path / "a.fgb", tmp_path / "a.parquet"
    places = np.arange(65_600.0)
    frame = geopandas.GeoDataFrame(geometry=geopandas.points_from_xy(places, places), crs=3857)
    frame.to_file(source, SPATIAL_INDEX="NO")
    places[-1] += moved
    frame.set_geometry(geopandas.points_from_xy(places, places), crs=3857).to_parquet(output)
    result = ConversionResult(
        source=source,
        output=output,
        format_from="FlatGeobuf",
        format_to="GeoParquet",
        status=ConversionStatus.SUCCESS,
        error=None,
        duration_ms=0,
    )

    kept = get_legacy_files_to_remove(ConversionReport(results=[result])) == []

    assert kept == moved


# Tests: remove_legacy_files


@pytest.mark.unit
class TestRemoveLegacyFiles:
    """Tests for the file removal logic."""

    def test_removes_single_file(
        self,
        geojson_file: Path,
    ) -> None:
        """Should remove a single file."""
        assert geojson_file.exists()

        removed, errors = remove_legacy_files([geojson_file])

        assert not geojson_file.exists()
        assert geojson_file in removed
        assert len(errors) == 0

    def test_removes_shapefile_with_sidecars(
        self,
        shapefile_with_sidecars: Path,
    ) -> None:
        """Should remove shapefile and all its sidecars."""
        shp = shapefile_with_sidecars
        parent = shp.parent

        # Verify sidecars exist
        assert (parent / "test.dbf").exists()
        assert (parent / "test.shx").exists()
        assert (parent / "test.prj").exists()
        assert (parent / "test.cpg").exists()

        removed, errors = remove_legacy_files([shp])

        # All files should be gone
        assert not shp.exists()
        assert not (parent / "test.dbf").exists()
        assert not (parent / "test.shx").exists()
        assert not (parent / "test.prj").exists()
        assert not (parent / "test.cpg").exists()

        # Primary file should be in removed list
        assert shp in removed
        assert len(errors) == 0

    def test_removes_shapefile_with_xml_sidecars(
        self,
        shapefile_with_all_sidecars: Path,
    ) -> None:
        """Should remove shapefile with ALL sidecars including XML metadata files."""
        shp = shapefile_with_all_sidecars
        parent = shp.parent

        # All expected sidecars (including XML metadata)
        sidecars = [
            "test.dbf",
            "test.shx",
            "test.prj",
            "test.cpg",
            "test.sbn",
            "test.sbx",
            "test.qix",
            "test.xml",
            "test.shp.xml",
        ]

        # Verify all sidecars exist before removal
        for sidecar in sidecars:
            assert (parent / sidecar).exists(), f"{sidecar} should exist before removal"

        removed, errors = remove_legacy_files([shp])

        # Primary file should be gone
        assert not shp.exists()

        # Only the XML metadata stays, because no output holds it.
        for sidecar in sidecars:
            assert (parent / sidecar).exists() == sidecar.endswith(".xml"), sidecar

        # Primary file should be in removed list
        assert shp in removed
        assert len(errors) == 0

    def test_removes_filegdb_directory(
        self,
        filegdb_directory: Path,
    ) -> None:
        """Should remove entire FileGDB directory."""
        gdb = filegdb_directory

        assert gdb.exists()
        assert gdb.is_dir()

        removed, errors = remove_legacy_files([gdb])

        assert not gdb.exists()
        assert gdb in removed
        assert len(errors) == 0

    def test_handles_missing_file_gracefully(
        self,
        tmp_path: Path,
    ) -> None:
        """Should not error if file already deleted."""
        nonexistent = tmp_path / "ghost.geojson"

        removed, errors = remove_legacy_files([nonexistent])

        # Should succeed (idempotent)
        assert len(errors) == 0
        # File wasn't actually removed (didn't exist)
        assert nonexistent not in removed

    def test_handles_permission_error(
        self,
        tmp_path: Path,
    ) -> None:
        """Should report error if file can't be deleted."""
        test_file = tmp_path / "protected.geojson"
        test_file.write_text("{}")

        # Mock unlink to raise PermissionError
        with patch.object(Path, "unlink", side_effect=PermissionError("Access denied")):
            removed, errors = remove_legacy_files([test_file])

        assert test_file not in removed
        assert len(errors) == 1
        assert test_file in errors

    def test_removes_multiple_files(
        self,
        tmp_path: Path,
    ) -> None:
        """Should remove multiple files in one call."""
        file1 = tmp_path / "a.geojson"
        file2 = tmp_path / "b.geojson"
        file1.write_text("{}")
        file2.write_text("{}")

        removed, errors = remove_legacy_files([file1, file2])

        assert not file1.exists()
        assert not file2.exists()
        assert file1 in removed
        assert file2 in removed
        assert len(errors) == 0


# Tests: check_directory with remove_legacy flag


@pytest.mark.unit
class TestCheckDirectoryRemoveLegacy:
    """Tests for check_directory with remove_legacy=True."""

    def test_remove_legacy_requires_fix(
        self,
        tmp_path: Path,
    ) -> None:
        """Should raise error if remove_legacy=True but fix=False."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        (data_dir / "test.geojson").write_text("{}")

        with pytest.raises(ValueError, match="remove_legacy requires fix=True"):
            check_directory(data_dir, fix=False, remove_legacy=True)

    def test_remove_legacy_ignored_in_dry_run(
        self,
        tmp_path: Path,
    ) -> None:
        """Should not delete files when dry_run=True."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        geojson = data_dir / "test.geojson"
        geojson.write_text('{"type": "FeatureCollection", "features": []}')

        # Mock conversion to avoid actual file operations
        with patch("portolan_cli.scan.check.convert_directory") as mock_convert:
            mock_convert.return_value = ConversionReport(results=[])

            check_directory(data_dir, fix=True, dry_run=True, remove_legacy=True)

        # File should still exist (dry run)
        assert geojson.exists()

    @patch("portolan_cli.scan.check.remove_legacy_files")
    @patch("portolan_cli.scan.check.convert_directory")
    def test_remove_legacy_called_after_conversion(
        self,
        mock_convert: MagicMock,
        mock_remove: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Should call remove_legacy_files after successful conversions."""
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        source = data_dir / "test.fgb"
        _write_source(source)
        output = data_dir / "test.parquet"
        shutil.copy(VALID / "points.parquet", output)

        mock_convert.return_value = ConversionReport(
            results=[
                ConversionResult(
                    source=source,
                    output=output,
                    format_from="GeoJSON",
                    format_to="GeoParquet",
                    status=ConversionStatus.SUCCESS,
                    error=None,
                    duration_ms=100,
                )
            ]
        )
        mock_remove.return_value = ([source], {})

        check_directory(data_dir, fix=True, remove_legacy=True)

        mock_remove.assert_called_once()
        # Verify the source file was passed to remove
        call_args = mock_remove.call_args[0][0]
        assert source in call_args


# Tests: Hypothesis-based property tests


@pytest.mark.unit
class TestRemoveLegacyHypothesis:
    """Property-based tests for remove_legacy logic."""

    @given(
        runs=st.lists(
            st.tuples(
                st.sampled_from("abc"),
                st.sampled_from("abc"),
                st.sampled_from(["same", "relative", "symlink", "hard link"]),
                st.sampled_from([ConversionStatus.SUCCESS, ConversionStatus.INVALID]),
            ),
            max_size=4,
        )
    )
    @example(runs=[("a", "a", "same", ConversionStatus.SUCCESS)])
    @example(runs=[("a", "a", "symlink", ConversionStatus.SUCCESS)])
    @example(
        runs=[
            ("a", "b", "same", ConversionStatus.SUCCESS),
            ("b", "c", "same", ConversionStatus.SUCCESS),
        ]
    )
    def test_no_output_of_the_run_is_deleted(
        self, runs: list[tuple[str, str, str, ConversionStatus]]
    ) -> None:
        """A source goes only when it is no output, and no other source has its output."""
        with tempfile.TemporaryDirectory() as scratch:
            directory = Path(scratch)
            for name in "abc":
                (directory / name).write_text(name)
            results = []
            for index, (source, output, kind, status) in enumerate(runs):
                target = directory / output
                alias = directory / f"alias{index}"
                if kind == "relative":
                    target = directory / ".." / directory.name / output
                elif kind != "same":
                    try:
                        (os.symlink if kind == "symlink" else os.link)(target, alias)
                        target = alias
                    except OSError:  # Windows refuses a symbolic link without the privilege
                        pass
                results.append(
                    ConversionResult(
                        source=directory / source,
                        output=target,
                        format_from="any",
                        format_to="any",
                        status=status,
                        error=None,
                        duration_ms=0,
                    )
                )
            report = ConversionReport(results=results)

            with patch("portolan_cli.scan.check._reason_to_keep", return_value=None):
                remove_legacy_files(get_legacy_files_to_remove(report))

            outputs = Counter(output for _, output, _, _ in runs)
            gone = {
                source
                for source, output, _, status in runs
                if status is ConversionStatus.SUCCESS and outputs[output] == 1
            }
            assert {name for name in "abc" if (directory / name).exists()} == (
                set("abc") - (gone - set(outputs))
            )
