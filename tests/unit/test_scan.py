"""Unit tests for the scan module."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from collections.abc import Callable

# Fixture path helper
FIXTURES_DIR = Path(__file__).parent.parent / "fixtures" / "scan"


@pytest.fixture
def fixtures_dir() -> Path:
    """Return the path to scan test fixtures."""
    return FIXTURES_DIR


# Foundational - Data Classes & Enums


@pytest.mark.unit
class TestEnums:
    """Tests for the Severity and IssueType enums and the format family names."""

    def test_severity_has_error_warning_info(self) -> None:
        """Severity enum has ERROR, WARNING, INFO values."""
        from portolan_cli.scan.core import Severity

        assert Severity.ERROR.value == "error"
        assert Severity.WARNING.value == "warning"
        assert Severity.INFO.value == "info"

    def test_issue_type_has_all_types(self) -> None:
        """IssueType enum has all 22 issue types."""
        from portolan_cli.scan.core import IssueType

        # All expected issue type values
        expected_values = {
            "incomplete_shapefile",
            "zero_byte_file",
            "symlink_loop",
            "broken_symlink",
            "permission_denied",
            "invalid_characters",
            "multiple_primaries",
            "long_path",
            "duplicate_basename",
            "mixed_formats",
            "format_handler",
            "filegdb_detected",
            "hive_partition",
            "existing_catalog",
            "dual_format",
            "windows_reserved_name",
            "path_too_long",
            "mixed_flat_multiitem",
            "nested_collection",
            "orphan_sidecar",
            "invalid_collection_id",
            "multiple_geo_primaries",
        }
        actual_values = {t.value for t in IssueType}
        assert actual_values == expected_values, f"Missing: {expected_values - actual_values}"
        assert len(IssueType) == 22

    def test_format_families_have_their_json_names(self) -> None:
        """Scan JSON output writes the built-in families as "vector" and "raster"."""
        from portolan_core.format_families import RASTER, VECTOR

        assert (VECTOR, RASTER) == ("vector", "raster")


@pytest.mark.unit
class TestOverviewExtensions:
    """Tests for OVERVIEW_EXTENSIONS constant."""

    def test_pmtiles_not_in_overview_extensions(self) -> None:
        from portolan_cli.scan.core import OVERVIEW_EXTENSIONS

        assert ".pmtiles" not in OVERVIEW_EXTENSIONS

    def test_pmtiles_scanned_as_ready_file(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import ScanOptions, scan_directory

        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()
        item_dir = collection_dir / "my-item"
        item_dir.mkdir()
        tiles = item_dir / "data.pmtiles"
        tiles.write_bytes(b"\x00" * 16)  # Minimal non-empty content

        result = scan_directory(tmp_path, ScanOptions())

        ready_paths = [f.path for f in result.ready]
        skipped_paths = [s.path for s in result.skipped if hasattr(s, "path")]
        assert tiles in ready_paths, f".pmtiles was not in ready files. Skipped: {skipped_paths}"
        assert tiles not in skipped_paths, ".pmtiles should not be in skipped files"


@pytest.mark.unit
class TestScanOptions:
    """Tests for ScanOptions dataclass."""

    def test_default_values(self) -> None:
        """ScanOptions has correct default values."""
        from portolan_cli.scan.core import ScanOptions

        opts = ScanOptions()
        # Original defaults
        assert opts.recursive is True
        assert opts.max_depth is None
        assert opts.include_hidden is False
        assert opts.follow_symlinks is False
        # NEW defaults
        assert opts.show_all is False
        assert opts.verbose is False
        assert opts.allow_existing_catalogs is False
        assert opts.fix is False
        assert opts.unsafe_fix is False
        assert opts.dry_run is False
        assert opts.suggest_collections is False

    def test_custom_values(self) -> None:
        """ScanOptions accepts custom values."""
        from portolan_cli.scan.core import ScanOptions

        opts = ScanOptions(
            recursive=False,
            max_depth=3,
            include_hidden=True,
            follow_symlinks=True,
        )
        assert opts.recursive is False
        assert opts.max_depth == 3
        assert opts.include_hidden is True
        assert opts.follow_symlinks is True

    def test_new_options(self) -> None:
        """ScanOptions accepts new option values."""
        from portolan_cli.scan.core import ScanOptions

        opts = ScanOptions(
            show_all=True,
            verbose=True,
            allow_existing_catalogs=True,
            fix=True,
            unsafe_fix=True,  # Valid because fix=True
            dry_run=True,
            suggest_collections=True,
        )
        assert opts.show_all is True
        assert opts.verbose is True
        assert opts.allow_existing_catalogs is True
        assert opts.fix is True
        assert opts.unsafe_fix is True
        assert opts.dry_run is True
        assert opts.suggest_collections is True

    def test_unsafe_fix_requires_fix(self) -> None:
        """ScanOptions raises ValueError if unsafe_fix=True but fix=False."""
        from portolan_cli.scan.core import ScanOptions

        with pytest.raises(ValueError, match="--unsafe-fix requires --fix"):
            ScanOptions(unsafe_fix=True, fix=False)

    def test_is_frozen(self) -> None:
        """ScanOptions is immutable (frozen dataclass)."""
        from portolan_cli.scan.core import ScanOptions

        opts = ScanOptions()
        with pytest.raises(AttributeError):
            opts.recursive = False  # type: ignore[misc]


@pytest.mark.unit
class TestScannedFile:
    """Tests for ScannedFile dataclass."""

    def test_creation(self, tmp_path: Path) -> None:
        """ScannedFile can be created with required fields."""
        from portolan_cli.scan.core import ScannedFile

        sf = ScannedFile(
            path=tmp_path / "data.parquet",
            relative_path="data.parquet",
            extension=".parquet",
            format_type="vector",
            size_bytes=1024,
        )
        assert sf.path == tmp_path / "data.parquet"
        assert sf.relative_path == "data.parquet"
        assert sf.extension == ".parquet"
        assert sf.format_type == "vector"
        assert sf.size_bytes == 1024

    def test_basename_property(self, tmp_path: Path) -> None:
        """ScannedFile.basename returns filename without directory."""
        from portolan_cli.scan.core import ScannedFile

        sf = ScannedFile(
            path=tmp_path / "subdir" / "data.parquet",
            relative_path="subdir/data.parquet",
            extension=".parquet",
            format_type="vector",
            size_bytes=1024,
        )
        assert sf.basename == "data.parquet"

    def test_is_frozen(self, tmp_path: Path) -> None:
        """ScannedFile is immutable (frozen dataclass)."""
        from portolan_cli.scan.core import ScannedFile

        sf = ScannedFile(
            path=tmp_path / "data.parquet",
            relative_path="data.parquet",
            extension=".parquet",
            format_type="vector",
            size_bytes=1024,
        )
        with pytest.raises(AttributeError):
            sf.size_bytes = 2048  # type: ignore[misc]


@pytest.mark.unit
class TestScanIssue:
    """Tests for ScanIssue dataclass."""

    def test_creation(self, tmp_path: Path) -> None:
        """ScanIssue can be created with required fields."""
        from portolan_cli.scan.core import IssueType, ScanIssue, Severity

        issue = ScanIssue(
            path=tmp_path / "bad.shp",
            relative_path="bad.shp",
            issue_type=IssueType.INCOMPLETE_SHAPEFILE,
            severity=Severity.ERROR,
            message="Missing required sidecar: .dbf",
        )
        assert issue.path == tmp_path / "bad.shp"
        assert issue.issue_type == IssueType.INCOMPLETE_SHAPEFILE
        assert issue.severity == Severity.ERROR
        assert issue.suggestion is None

    def test_with_suggestion(self, tmp_path: Path) -> None:
        """ScanIssue can include optional suggestion."""
        from portolan_cli.scan.core import IssueType, ScanIssue, Severity

        issue = ScanIssue(
            path=tmp_path / "data (copy).parquet",
            relative_path="data (copy).parquet",
            issue_type=IssueType.INVALID_CHARACTERS,
            severity=Severity.WARNING,
            message="Filename contains spaces and parentheses",
            suggestion="Rename to data_copy.parquet",
        )
        assert issue.suggestion == "Rename to data_copy.parquet"

    def test_is_frozen(self, tmp_path: Path) -> None:
        """ScanIssue is immutable (frozen dataclass)."""
        from portolan_cli.scan.core import IssueType, ScanIssue, Severity

        issue = ScanIssue(
            path=tmp_path / "bad.shp",
            relative_path="bad.shp",
            issue_type=IssueType.INCOMPLETE_SHAPEFILE,
            severity=Severity.ERROR,
            message="Test",
        )
        with pytest.raises(AttributeError):
            issue.message = "Changed"  # type: ignore[misc]


@pytest.mark.unit
class TestScanResult:
    """Tests for ScanResult dataclass."""

    def test_creation(self, tmp_path: Path) -> None:
        """ScanResult can be created with required fields."""
        from portolan_cli.scan.core import ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[],
            skipped=[],
            directories_scanned=1,
        )
        assert result.root == tmp_path
        assert result.ready == []
        assert result.issues == []
        assert result.skipped == []
        assert result.directories_scanned == 1

    def test_has_errors_property_false(self, tmp_path: Path) -> None:
        """ScanResult.has_errors is False when no ERROR issues."""
        from portolan_cli.scan.core import IssueType, ScanIssue, ScanResult, Severity

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[
                ScanIssue(
                    path=tmp_path / "a.parquet",
                    relative_path="a.parquet",
                    issue_type=IssueType.INVALID_CHARACTERS,
                    severity=Severity.WARNING,
                    message="Test",
                )
            ],
            skipped=[],
            directories_scanned=1,
        )
        assert result.has_errors is False

    def test_has_errors_property_true(self, tmp_path: Path) -> None:
        """ScanResult.has_errors is True when ERROR issues exist."""
        from portolan_cli.scan.core import IssueType, ScanIssue, ScanResult, Severity

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[
                ScanIssue(
                    path=tmp_path / "bad.shp",
                    relative_path="bad.shp",
                    issue_type=IssueType.INCOMPLETE_SHAPEFILE,
                    severity=Severity.ERROR,
                    message="Test",
                )
            ],
            skipped=[],
            directories_scanned=1,
        )
        assert result.has_errors is True

    def test_error_count_property(self, tmp_path: Path) -> None:
        """ScanResult.error_count returns count of ERROR issues."""
        from portolan_cli.scan.core import IssueType, ScanIssue, ScanResult, Severity

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[
                ScanIssue(
                    path=tmp_path / "a.shp",
                    relative_path="a.shp",
                    issue_type=IssueType.INCOMPLETE_SHAPEFILE,
                    severity=Severity.ERROR,
                    message="Test",
                ),
                ScanIssue(
                    path=tmp_path / "b.parquet",
                    relative_path="b.parquet",
                    issue_type=IssueType.ZERO_BYTE_FILE,
                    severity=Severity.ERROR,
                    message="Test",
                ),
                ScanIssue(
                    path=tmp_path / "c.parquet",
                    relative_path="c.parquet",
                    issue_type=IssueType.INVALID_CHARACTERS,
                    severity=Severity.WARNING,
                    message="Test",
                ),
            ],
            skipped=[],
            directories_scanned=1,
        )
        assert result.error_count == 2

    def test_warning_count_property(self, tmp_path: Path) -> None:
        """ScanResult.warning_count returns count of WARNING issues."""
        from portolan_cli.scan.core import IssueType, ScanIssue, ScanResult, Severity

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[
                ScanIssue(
                    path=tmp_path / "a.parquet",
                    relative_path="a.parquet",
                    issue_type=IssueType.INVALID_CHARACTERS,
                    severity=Severity.WARNING,
                    message="Test",
                ),
                ScanIssue(
                    path=tmp_path / "b.parquet",
                    relative_path="b.parquet",
                    issue_type=IssueType.LONG_PATH,
                    severity=Severity.WARNING,
                    message="Test",
                ),
            ],
            skipped=[],
            directories_scanned=1,
        )
        assert result.warning_count == 2

    def test_info_count_property(self, tmp_path: Path) -> None:
        """ScanResult.info_count returns count of INFO issues."""
        from portolan_cli.scan.core import IssueType, ScanIssue, ScanResult, Severity

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[
                ScanIssue(
                    path=tmp_path,
                    relative_path=".",
                    issue_type=IssueType.DUPLICATE_BASENAME,
                    severity=Severity.INFO,
                    message="Test",
                ),
            ],
            skipped=[],
            directories_scanned=1,
        )
        assert result.info_count == 1

    def test_classification_summary_empty(self, tmp_path: Path) -> None:
        """ScanResult.classification_summary returns empty dict for empty result."""
        from portolan_cli.scan.core import ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[],
            skipped=[],
            directories_scanned=1,
        )
        summary = result.classification_summary
        # Empty result has geo_asset=0
        assert summary.get("geo_asset", 0) == 0

    def test_classification_summary_counts_ready_as_geo_asset(self, tmp_path: Path) -> None:
        """ScanResult.classification_summary counts ready files as geo_asset."""
        from portolan_cli.scan.core import ScannedFile, ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[
                ScannedFile(
                    path=tmp_path / "a.geojson",
                    relative_path="a.geojson",
                    extension=".geojson",
                    format_type="vector",
                    size_bytes=100,
                ),
                ScannedFile(
                    path=tmp_path / "b.geojson",
                    relative_path="b.geojson",
                    extension=".geojson",
                    format_type="vector",
                    size_bytes=200,
                ),
            ],
            issues=[],
            skipped=[],
            directories_scanned=1,
        )
        summary = result.classification_summary
        assert summary["geo_asset"] == 2

    def test_classification_summary_counts_skipped_by_category(self, tmp_path: Path) -> None:
        """ScanResult.classification_summary counts skipped files by category."""
        from portolan_cli.scan.classify import (
            FileCategory,
            SkippedFile,
            SkipReasonType,
        )
        from portolan_cli.scan.core import ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[],
            skipped=[
                SkippedFile(
                    path=tmp_path / "a.csv",
                    relative_path="a.csv",
                    category=FileCategory.TABULAR_DATA,
                    reason_type=SkipReasonType.NOT_GEOSPATIAL,
                    reason_message="CSV is tabular data",
                ),
                SkippedFile(
                    path=tmp_path / "b.md",
                    relative_path="b.md",
                    category=FileCategory.DOCUMENTATION,
                    reason_type=SkipReasonType.NOT_GEOSPATIAL,
                    reason_message="Markdown is documentation",
                ),
                SkippedFile(
                    path=tmp_path / "c.csv",
                    relative_path="c.csv",
                    category=FileCategory.TABULAR_DATA,
                    reason_type=SkipReasonType.NOT_GEOSPATIAL,
                    reason_message="CSV is tabular data",
                ),
            ],
            directories_scanned=1,
        )
        summary = result.classification_summary
        assert summary["tabular_data"] == 2
        assert summary["documentation"] == 1

    def test_classification_summary_handles_legacy_paths(self, tmp_path: Path) -> None:
        """ScanResult.classification_summary handles legacy Path objects in skipped."""
        from portolan_cli.scan.core import ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[],
            skipped=[
                tmp_path / "unknown.xyz",  # Legacy Path object
            ],
            directories_scanned=1,
        )
        summary = result.classification_summary
        # Legacy paths are counted as unknown
        assert summary["unknown"] == 1

    def test_to_dict_returns_json_serializable(self, tmp_path: Path) -> None:
        """ScanResult.to_dict returns JSON-serializable dictionary."""
        from portolan_cli.scan.core import (
            IssueType,
            ScanIssue,
            ScannedFile,
            ScanResult,
            Severity,
        )

        result = ScanResult(
            root=tmp_path,
            ready=[
                ScannedFile(
                    path=tmp_path / "data.parquet",
                    relative_path="data.parquet",
                    extension=".parquet",
                    format_type="vector",
                    size_bytes=1024,
                )
            ],
            issues=[
                ScanIssue(
                    path=tmp_path / "bad.shp",
                    relative_path="bad.shp",
                    issue_type=IssueType.INCOMPLETE_SHAPEFILE,
                    severity=Severity.ERROR,
                    message="Missing .dbf",
                    suggestion="Add the .dbf file",
                )
            ],
            skipped=[tmp_path / "data.csv"],
            directories_scanned=5,
        )

        d: dict[str, Any] = result.to_dict()

        # Should be JSON serializable
        json_str = json.dumps(d)
        assert isinstance(json_str, str)

        # Check structure
        assert d["root"] == str(tmp_path)
        assert d["summary"]["directories_scanned"] == 5
        assert d["summary"]["ready_count"] == 1
        assert d["summary"]["issue_count"] == 1
        assert d["summary"]["skipped_count"] == 1

        assert len(d["ready"]) == 1
        assert d["ready"][0]["extension"] == ".parquet"
        assert d["ready"][0]["format_type"] == "vector"

        assert len(d["issues"]) == 1
        assert d["issues"][0]["type"] == "incomplete_shapefile"
        assert d["issues"][0]["severity"] == "error"
        assert d["issues"][0]["suggestion"] == "Add the .dbf file"

    def test_to_dict_includes_proposed_fixes(self, tmp_path: Path) -> None:
        """ScanResult.to_dict includes proposed_fixes when present."""
        from portolan_cli.scan.core import (
            IssueType,
            ScanIssue,
            ScannedFile,
            ScanResult,
            Severity,
        )
        from portolan_cli.scan.fix import FixCategory, ProposedFix

        issue = ScanIssue(
            path=tmp_path / "bad name.geojson",
            relative_path="bad name.geojson",
            issue_type=IssueType.INVALID_CHARACTERS,
            severity=Severity.WARNING,
            message="Contains spaces",
        )

        fix = ProposedFix(
            issue=issue,
            category=FixCategory.SAFE,
            action="rename",
            details={"old": "bad name.geojson", "new": "bad_name.geojson"},
            preview="bad name.geojson -> bad_name.geojson",
        )

        result = ScanResult(
            root=tmp_path,
            ready=[
                ScannedFile(
                    path=tmp_path / "data.parquet",
                    relative_path="data.parquet",
                    extension=".parquet",
                    format_type="vector",
                    size_bytes=1024,
                )
            ],
            issues=[issue],
            skipped=[],
            directories_scanned=1,
            proposed_fixes=[fix],
        )

        d: dict[str, Any] = result.to_dict()

        # Should include proposed_fixes
        assert "proposed_fixes" in d
        assert len(d["proposed_fixes"]) == 1
        assert d["proposed_fixes"][0]["category"] == "safe"
        assert d["proposed_fixes"][0]["action"] == "rename"

    def test_to_dict_includes_applied_fixes(self, tmp_path: Path) -> None:
        """ScanResult.to_dict includes applied_fixes when present."""
        from portolan_cli.scan.core import (
            IssueType,
            ScanIssue,
            ScannedFile,
            ScanResult,
            Severity,
        )
        from portolan_cli.scan.fix import FixCategory, ProposedFix

        issue = ScanIssue(
            path=tmp_path / "bad name.geojson",
            relative_path="bad name.geojson",
            issue_type=IssueType.INVALID_CHARACTERS,
            severity=Severity.WARNING,
            message="Contains spaces",
        )

        applied = ProposedFix(
            issue=issue,
            category=FixCategory.SAFE,
            action="rename",
            details={"old": "bad name.geojson", "new": "bad_name.geojson"},
            preview="bad name.geojson -> bad_name.geojson",
        )

        result = ScanResult(
            root=tmp_path,
            ready=[
                ScannedFile(
                    path=tmp_path / "data.parquet",
                    relative_path="data.parquet",
                    extension=".parquet",
                    format_type="vector",
                    size_bytes=1024,
                )
            ],
            issues=[],  # Issue resolved
            skipped=[],
            directories_scanned=1,
            applied_fixes=[applied],
        )

        d: dict[str, Any] = result.to_dict()

        # Should include applied_fixes
        assert "applied_fixes" in d
        assert len(d["applied_fixes"]) == 1
        assert d["applied_fixes"][0]["category"] == "safe"
        assert d["applied_fixes"][0]["preview"] == "bad name.geojson -> bad_name.geojson"

    def test_to_dict_excludes_empty_fixes(self, tmp_path: Path) -> None:
        """ScanResult.to_dict excludes proposed_fixes/applied_fixes when empty."""
        from portolan_cli.scan.core import ScanResult

        result = ScanResult(
            root=tmp_path,
            ready=[],
            issues=[],
            skipped=[],
            directories_scanned=1,
        )

        d: dict[str, Any] = result.to_dict()

        # Should NOT include proposed_fixes or applied_fixes when empty
        assert "proposed_fixes" not in d
        assert "applied_fixes" not in d


@pytest.mark.unit
class TestScanResultIsRelativeTo:
    """Tests for ScanResult._is_relative_to helper method."""

    def test_is_relative_to_true(self, tmp_path: Path) -> None:
        """_is_relative_to returns True for child paths."""
        from portolan_cli.scan.core import ScanResult

        child = tmp_path / "subdir" / "file.txt"
        result = ScanResult._is_relative_to(child, tmp_path)
        assert result is True

    def test_is_relative_to_false(self, tmp_path: Path) -> None:
        """_is_relative_to returns False for unrelated paths."""
        from portolan_cli.scan.core import ScanResult

        other = Path("/completely/different/path")
        result = ScanResult._is_relative_to(other, tmp_path)
        assert result is False

    def test_is_relative_to_same_path(self, tmp_path: Path) -> None:
        """_is_relative_to returns True when path equals base."""
        from portolan_cli.scan.core import ScanResult

        result = ScanResult._is_relative_to(tmp_path, tmp_path)
        assert result is True


# User Story 1 - Basic Directory Scan


@pytest.mark.unit
class TestBasicScan:
    """Tests for basic directory scanning (US1)."""

    def test_scan_nonexistent_path_raises_file_not_found(self) -> None:
        """scan_directory raises FileNotFoundError for non-existent path."""
        from portolan_cli.scan.core import scan_directory

        with pytest.raises(FileNotFoundError):
            scan_directory(Path("/nonexistent/path/that/does/not/exist"))

    def test_scan_file_raises_not_a_directory(self, tmp_path: Path) -> None:
        """scan_directory raises NotADirectoryError when given a file."""
        from portolan_cli.scan.core import scan_directory

        test_file = tmp_path / "test.txt"
        test_file.write_text("content")

        with pytest.raises(NotADirectoryError):
            scan_directory(test_file)

    def test_scan_clean_flat_returns_three_files(self, fixtures_dir: Path) -> None:
        from portolan_cli.scan.core import IssueType, scan_directory

        result = scan_directory(fixtures_dir / "clean_flat")

        assert len(result.ready) == 3
        assert result.error_count == 0
        # Multiple primaries warning is expected: 3 files in same directory
        assert result.warning_count == 1
        assert any(i.issue_type == IssueType.MULTIPLE_PRIMARIES for i in result.issues)

    def test_scan_unsupported_returns_correct_counts(self, fixtures_dir: Path) -> None:
        """scan_directory on unsupported fixture returns correct ready/skipped."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "unsupported")

        # Should have 1 supported file (argentina.geojson)
        assert len(result.ready) == 1
        # Should have 2 skipped files (metadata.csv, project.mxd)
        assert len(result.skipped) == 2

    def test_scan_detects_vector_format(self, fixtures_dir: Path) -> None:
        """scan_directory correctly identifies vector formats."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "clean_flat")

        # All files in clean_flat are vector (parquet, geojson)
        for f in result.ready:
            assert f.format_type == "vector"

    def test_scan_detects_raster_format(self, fixtures_dir: Path) -> None:
        """scan_directory correctly identifies raster formats."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "mixed_formats")

        formats = {f.extension: f.format_type for f in result.ready}
        assert formats.get(".tif") == "raster" or formats.get(".tiff") == "raster"

    def test_scan_complete_shapefile_counts_as_one(self, fixtures_dir: Path) -> None:
        """scan_directory on complete_shapefile counts .shp as one file, sidecars skipped."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "complete_shapefile")

        # Should have 1 ready file (the .shp)
        assert len(result.ready) == 1
        assert result.ready[0].extension == ".shp"
        # Sidecars should be skipped (not in ready)
        assert len(result.skipped) >= 3  # .dbf, .shx, .prj


# User Story 2 - Issue Detection


@pytest.mark.unit
class TestIssueDetection:
    """Tests for issue detection (US2)."""

    def test_detect_incomplete_shapefile(self, fixtures_dir: Path) -> None:
        """scan_directory detects incomplete shapefile (missing .dbf)."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        result = scan_directory(fixtures_dir / "incomplete_shapefile")

        # Should have an error for incomplete shapefile
        incomplete_issues = [
            i for i in result.issues if i.issue_type == IssueType.INCOMPLETE_SHAPEFILE
        ]
        assert len(incomplete_issues) >= 1
        assert incomplete_issues[0].severity == Severity.ERROR

    def test_detect_zero_byte_file(self, tmp_path: Path) -> None:
        """scan_directory detects zero-byte files."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create a zero-byte geospatial file
        zero_file = tmp_path / "empty.geojson"
        zero_file.touch()

        result = scan_directory(tmp_path)

        zero_issues = [i for i in result.issues if i.issue_type == IssueType.ZERO_BYTE_FILE]
        assert len(zero_issues) == 1
        assert zero_issues[0].severity == Severity.ERROR

    def test_detect_invalid_characters(self, fixtures_dir: Path) -> None:
        """scan_directory detects invalid characters in filenames."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        result = scan_directory(fixtures_dir / "invalid_chars")

        invalid_issues = [i for i in result.issues if i.issue_type == IssueType.INVALID_CHARACTERS]
        assert len(invalid_issues) >= 1
        assert invalid_issues[0].severity == Severity.WARNING

    def test_detect_multiple_primaries(self, fixtures_dir: Path) -> None:
        """scan_directory detects multiple primary assets in same directory."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        result = scan_directory(fixtures_dir / "multiple_primaries")

        multi_issues = [i for i in result.issues if i.issue_type == IssueType.MULTIPLE_PRIMARIES]
        assert len(multi_issues) >= 1
        assert multi_issues[0].severity == Severity.WARNING

    def test_multiple_primaries_suggestion_no_bundle_flag(self, fixtures_dir: Path) -> None:
        """Multiple primaries suggestion should not mention --bundle flag."""
        from portolan_cli.scan.core import IssueType, scan_directory

        result = scan_directory(fixtures_dir / "multiple_primaries")

        multi_issues = [i for i in result.issues if i.issue_type == IssueType.MULTIPLE_PRIMARIES]
        assert len(multi_issues) >= 1
        assert multi_issues[0].suggestion is not None
        assert "--bundle" not in multi_issues[0].suggestion
        assert "Split into separate directories" in multi_issues[0].suggestion
        assert "separate item" in multi_issues[0].suggestion

    def test_detect_long_path(self, tmp_path: Path) -> None:
        """scan_directory detects very long paths (200+ chars)."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create a deeply nested path to exceed 200 chars (use .geojson since .parquet needs metadata)
        long_name = "a" * 50
        nested = tmp_path / long_name / long_name / long_name / long_name / "data.geojson"
        nested.parent.mkdir(parents=True)
        nested.write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        long_issues = [i for i in result.issues if i.issue_type == IssueType.LONG_PATH]
        assert len(long_issues) >= 1
        assert long_issues[0].severity == Severity.WARNING

    def test_sibling_directories_same_filename_no_warning(self, fixtures_dir: Path) -> None:
        from portolan_cli.scan.core import IssueType, scan_directory

        result = scan_directory(fixtures_dir / "duplicate_basenames")

        dup_issues = [i for i in result.issues if i.issue_type == IssueType.DUPLICATE_BASENAME]
        # Should be empty - files are in different directories (dir_a, dir_b)
        assert len(dup_issues) == 0

    def test_detect_duplicate_basenames_same_directory(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create two files with same basename (case-insensitive) in SAME directory
        (tmp_path / "data.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "DATA.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        # Skip on case-insensitive filesystems where we can't create both files
        if not (tmp_path / "DATA.geojson").exists() or not (tmp_path / "data.geojson").exists():
            pytest.skip("Case-insensitive filesystem: cannot create files differing only by case")

        # Verify we actually have two distinct files
        files_in_dir = list(tmp_path.iterdir())
        if len(files_in_dir) < 2:
            pytest.skip("Case-insensitive filesystem: files were merged")

        result = scan_directory(tmp_path)

        dup_issues = [i for i in result.issues if i.issue_type == IssueType.DUPLICATE_BASENAME]
        assert len(dup_issues) >= 1
        assert dup_issues[0].severity == Severity.INFO

    def test_detect_mixed_formats(self, fixtures_dir: Path) -> None:
        """scan_directory detects mixed raster/vector in same directory."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        result = scan_directory(fixtures_dir / "mixed_formats")

        mixed_issues = [i for i in result.issues if i.issue_type == IssueType.MIXED_FORMATS]
        assert len(mixed_issues) >= 1
        assert mixed_issues[0].severity == Severity.INFO


@pytest.mark.unit
class TestStructureValidation:
    """Tests for structure validation (US3) - structural issues in directories."""

    def test_orphan_sidecar_detected(self, tmp_path: Path) -> None:
        """Sidecar files without a primary (.shp) are flagged as orphan."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create sidecar files without matching .shp
        (tmp_path / "orphan.dbf").write_bytes(b"\x00" * 100)
        (tmp_path / "orphan.shx").write_bytes(b"\x00" * 100)
        # No orphan.shp exists!

        result = scan_directory(tmp_path)

        orphan_issues = [i for i in result.issues if i.issue_type == IssueType.ORPHAN_SIDECAR]
        # Should detect orphan sidecars
        assert len(orphan_issues) >= 1
        assert orphan_issues[0].severity == Severity.WARNING

    def test_multiple_primaries_detected(self, tmp_path: Path) -> None:
        """Multiple primary assets in one directory are flagged."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create multiple geospatial files in same directory
        (tmp_path / "dataset1.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "dataset2.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "dataset3.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        multi_issues = [i for i in result.issues if i.issue_type == IssueType.MULTIPLE_PRIMARIES]
        assert len(multi_issues) >= 1
        assert multi_issues[0].severity == Severity.WARNING
        # Message should indicate the count
        assert "3" in multi_issues[0].message

    def test_incomplete_shapefile_detected(self, tmp_path: Path) -> None:
        """Shapefile missing required sidecars (.dbf, .shx) is flagged as incomplete."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create a .shp file without required sidecars
        (tmp_path / "incomplete.shp").write_bytes(b"\x00" * 100)
        # Only add optional sidecar, not required ones
        (tmp_path / "incomplete.prj").write_text("GEOGCS[...]")
        # Missing: .dbf and .shx (required)

        result = scan_directory(tmp_path)

        incomplete_issues = [
            i for i in result.issues if i.issue_type == IssueType.INCOMPLETE_SHAPEFILE
        ]
        assert len(incomplete_issues) >= 1
        assert incomplete_issues[0].severity == Severity.ERROR
        # Message should mention missing sidecars
        assert ".dbf" in incomplete_issues[0].message or ".shx" in incomplete_issues[0].message

    def test_mixed_formats_detected(self, tmp_path: Path) -> None:
        """Mixed raster/vector in same directory is flagged."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create both vector and raster files in same directory
        (tmp_path / "vector.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "raster.tif").write_bytes(b"II*\x00" + b"\x00" * 100)  # Minimal TIFF header

        result = scan_directory(tmp_path)

        mixed_issues = [i for i in result.issues if i.issue_type == IssueType.MIXED_FORMATS]
        assert len(mixed_issues) >= 1
        assert mixed_issues[0].severity == Severity.INFO

    def test_mixed_flat_multiitem_detected(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create files at root level
        (tmp_path / "root_data.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        # Create files in subdirectory
        subdir = tmp_path / "subdir"
        subdir.mkdir()
        (subdir / "nested_data.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        mixed_structure_issues = [
            i for i in result.issues if i.issue_type == IssueType.MIXED_FLAT_MULTIITEM
        ]
        assert len(mixed_structure_issues) >= 1
        assert mixed_structure_issues[0].severity == Severity.WARNING


# User Story 9 - Windows Reserved Names


@pytest.mark.unit
class TestWindowsReservedNames:
    """Tests for Windows reserved name detection (US9)."""

    def test_con_geojson_detected(self, tmp_path: Path) -> None:
        """Windows reserved name CON.geojson is flagged."""
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        (tmp_path / "CON.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        reserved_issues = [
            i for i in result.issues if i.issue_type == IssueType.WINDOWS_RESERVED_NAME
        ]
        assert len(reserved_issues) >= 1
        assert reserved_issues[0].severity == Severity.WARNING

    def test_prn_parquet_detected(self, tmp_path: Path) -> None:
        """Windows reserved name PRN.parquet is flagged."""
        from portolan_cli.scan.core import IssueType, scan_directory

        (tmp_path / "PRN.parquet").write_bytes(b"\x00" * 100)

        result = scan_directory(tmp_path)

        reserved_issues = [
            i for i in result.issues if i.issue_type == IssueType.WINDOWS_RESERVED_NAME
        ]
        assert len(reserved_issues) >= 1

    def test_nul_data_not_flagged(self, tmp_path: Path) -> None:
        """File containing reserved name (nul_data.parquet) is NOT flagged."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # "nul_data" contains "nul" but is not exactly a reserved name
        (tmp_path / "nul_data.parquet").write_bytes(b"\x00" * 100)

        result = scan_directory(tmp_path)

        reserved_issues = [
            i for i in result.issues if i.issue_type == IssueType.WINDOWS_RESERVED_NAME
        ]
        assert len(reserved_issues) == 0

    def test_aux_directory_detected(self, tmp_path: Path) -> None:
        """Windows reserved name AUX as directory is flagged."""
        from portolan_cli.scan.core import IssueType, scan_directory

        aux_dir = tmp_path / "AUX"
        aux_dir.mkdir()
        (aux_dir / "data.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        reserved_issues = [
            i for i in result.issues if i.issue_type == IssueType.WINDOWS_RESERVED_NAME
        ]
        # Files inside a reserved-name directory should be flagged
        assert len(reserved_issues) >= 1


# User Story 3 - JSON Output


@pytest.mark.unit
class TestJsonOutput:
    """Tests for JSON output (US3)."""

    def test_to_dict_has_required_fields(self, fixtures_dir: Path) -> None:
        """ScanResult.to_dict contains all required fields."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "clean_flat")
        d: dict[str, Any] = result.to_dict()

        assert "root" in d
        assert "summary" in d
        assert "ready" in d
        assert "issues" in d
        assert "skipped" in d

        assert "directories_scanned" in d["summary"]
        assert "ready_count" in d["summary"]
        assert "issue_count" in d["summary"]
        assert "skipped_count" in d["summary"]

    def test_to_dict_issues_have_required_fields(self, fixtures_dir: Path) -> None:
        """Each issue in to_dict has required fields."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "incomplete_shapefile")
        d: dict[str, Any] = result.to_dict()

        for issue in d["issues"]:
            assert "path" in issue
            assert "relative_path" in issue
            assert "type" in issue
            assert "severity" in issue
            assert "message" in issue


# User Story 4 - Depth Control


@pytest.mark.unit
class TestDepthControl:
    """Tests for recursive depth control (US4)."""

    def test_no_recursive_scans_only_immediate(self, fixtures_dir: Path) -> None:
        """--no-recursive scans only immediate directory."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        opts = ScanOptions(recursive=False)
        result = scan_directory(fixtures_dir / "nested", opts)

        # All files of the nested fixture are in subdirectories, so a non-recursive
        # scan finds 0 files.
        assert result.directories_scanned == 1

    def test_max_depth_zero_scans_only_target(self, fixtures_dir: Path) -> None:
        """--max-depth=0 scans only the target directory."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        opts = ScanOptions(max_depth=0)
        result = scan_directory(fixtures_dir / "nested", opts)

        # Same as non-recursive
        assert result.directories_scanned == 1

    def test_max_depth_limits_recursion(self, fixtures_dir: Path) -> None:
        """--max-depth=N limits recursion to N levels."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        # nested/ structure: nested/census/2020/boundaries.geojson (depth 3 from nested/)
        opts = ScanOptions(max_depth=1)
        result = scan_directory(fixtures_dir / "nested", opts)

        # At depth 1, we can see census/ and imagery/ but not their contents
        # Files are at depth 2+, so no files should be found
        assert len(result.ready) == 0

    def test_full_recursion_finds_all_files(self, fixtures_dir: Path) -> None:
        """Default recursion finds all files in nested structure."""
        from portolan_cli.scan.core import scan_directory

        result = scan_directory(fixtures_dir / "nested")

        # Should find all 3 files: census/2020/boundaries.geojson, census/2022/boundaries.geojson, imagery/2024/flood_depth.tif
        assert len(result.ready) == 3


# User Story 5 - Hidden and Symlink Handling


@pytest.mark.unit
class TestHiddenAndSymlinks:
    """Tests for hidden file and symlink handling (US5)."""

    def test_hidden_files_skipped_by_default(self, tmp_path: Path) -> None:
        """Hidden files are skipped by default."""
        from portolan_cli.scan.core import scan_directory

        # Create hidden and visible files (use .geojson since .parquet needs geo metadata)
        (tmp_path / ".hidden.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "visible.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        # Only visible file should be found
        assert len(result.ready) == 1
        assert result.ready[0].basename == "visible.geojson"

    def test_include_hidden_includes_hidden_files(self, tmp_path: Path) -> None:
        """--include-hidden includes hidden files."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        # Create hidden and visible files (use .geojson since .parquet needs geo metadata)
        (tmp_path / ".hidden.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        (tmp_path / "visible.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        opts = ScanOptions(include_hidden=True)
        result = scan_directory(tmp_path, opts)

        # Both files should be found
        assert len(result.ready) == 2

    def test_symlinks_skipped_by_default(self, tmp_path: Path) -> None:
        """Symlinks are skipped by default."""
        from portolan_cli.scan.core import scan_directory

        # Create a real file and a symlink (use .geojson since .parquet needs geo metadata)
        real_file = tmp_path / "real.geojson"
        real_file.write_text('{"type": "FeatureCollection", "features": []}')
        symlink = tmp_path / "link.geojson"
        symlink.symlink_to(real_file)

        result = scan_directory(tmp_path)

        # Only the real file should be found
        assert len(result.ready) == 1
        assert result.ready[0].basename == "real.geojson"

    def test_follow_symlinks_includes_symlinks(self, tmp_path: Path) -> None:
        """--follow-symlinks includes symlinked files."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        # Create a real file and a symlink (use .geojson since .parquet needs geo metadata)
        real_file = tmp_path / "real.geojson"
        real_file.write_text('{"type": "FeatureCollection", "features": []}')
        symlink = tmp_path / "link.geojson"
        symlink.symlink_to(real_file)

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # Both should be found (or just the resolved one, depending on implementation)
        assert len(result.ready) >= 1

    def test_symlink_loop_detected(self, tmp_path: Path) -> None:
        """Symlink loops are detected and reported as errors."""
        from portolan_cli.scan.core import IssueType, ScanOptions, Severity, scan_directory

        # Create a symlink loop: dir_a -> dir_b -> dir_a
        dir_a = tmp_path / "dir_a"
        dir_b = tmp_path / "dir_b"
        dir_a.mkdir()
        dir_b.symlink_to(dir_a)
        (dir_a / "link_to_b").symlink_to(dir_b)

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # Should detect the loop and report as error
        loop_issues = [i for i in result.issues if i.issue_type == IssueType.SYMLINK_LOOP]
        assert len(loop_issues) >= 1
        assert loop_issues[0].severity == Severity.ERROR


# GeoParquet vs Regular Parquet Detection


@pytest.mark.unit
class TestGeoParquetDetection:
    """Tests for distinguishing GeoParquet from regular Parquet files."""

    def test_geoparquet_file_is_primary_asset(self, tmp_path: Path) -> None:
        """GeoParquet files (with 'geo' metadata) are recognized as primary assets."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.scan.core import scan_directory

        # Create a minimal GeoParquet file with geo metadata
        table = pa.table({"name": ["test"], "value": [1]})
        geo_metadata = b'{"version": "1.0.0", "primary_column": "geometry", "columns": {}}'
        existing_meta = table.schema.metadata or {}
        new_meta = {**existing_meta, b"geo": geo_metadata}
        table = table.replace_schema_metadata(new_meta)

        parquet_path = tmp_path / "data.parquet"
        pq.write_table(table, parquet_path)

        result = scan_directory(tmp_path)

        # Should be recognized as a ready file
        assert len(result.ready) == 1
        assert result.ready[0].extension == ".parquet"
        assert result.ready[0].format_type == "vector"

    def test_regular_parquet_file_is_skipped(self, tmp_path: Path) -> None:
        """Regular Parquet files (without 'geo' metadata) are skipped."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.scan.classify import SkippedFile
        from portolan_cli.scan.core import scan_directory

        # Create a regular Parquet file without geo metadata
        table = pa.table({"name": ["test"], "value": [1]})
        parquet_path = tmp_path / "census-data.parquet"
        pq.write_table(table, parquet_path)

        result = scan_directory(tmp_path)

        # Should NOT be in ready files
        assert len(result.ready) == 0
        # Should be in skipped files
        assert len(result.skipped) == 1
        assert isinstance(result.skipped[0], SkippedFile)
        assert result.skipped[0].path.name == "census-data.parquet"

    def test_mixed_parquet_types_only_geoparquet_ready(self, tmp_path: Path) -> None:
        """Directory with both GeoParquet and regular Parquet only has GeoParquet ready."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.scan.core import scan_directory

        # Create GeoParquet file
        geo_table = pa.table({"name": ["test"]})
        geo_metadata = b'{"version": "1.0.0", "primary_column": "geometry", "columns": {}}'
        geo_table = geo_table.replace_schema_metadata({b"geo": geo_metadata})
        pq.write_table(geo_table, tmp_path / "radios.parquet")

        # Create regular Parquet files
        regular_table = pa.table({"census_id": [1], "population": [1000]})
        pq.write_table(regular_table, tmp_path / "census-data.parquet")
        pq.write_table(regular_table, tmp_path / "metadata.parquet")

        result = scan_directory(tmp_path)

        # Only the GeoParquet should be ready
        assert len(result.ready) == 1
        assert result.ready[0].basename == "radios.parquet"
        # The other two should be skipped
        assert len(result.skipped) == 2


# PMTiles as Overview Format


@pytest.mark.unit
class TestOverviewFormats:
    """Tests for overview/derivative format handling."""

    def test_pmtiles_files_are_accepted_as_primary_assets(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import scan_directory

        # Create a PMTiles file (just needs to exist for extension detection)
        pmtiles_path = tmp_path / "data.pmtiles"
        pmtiles_path.write_bytes(b"fake pmtiles content")

        result = scan_directory(tmp_path)

        # Should be in ready files (primary asset, not skipped)
        assert len(result.ready) == 1
        assert result.ready[0].path.name == "data.pmtiles"
        # Should NOT be in skipped files
        assert len(result.skipped) == 0

    def test_pmtiles_counts_as_primary_alongside_geoparquet(self, tmp_path: Path) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        from portolan_cli.scan.core import IssueType, scan_directory

        # Create one GeoParquet and one PMTiles in same directory
        geo_table = pa.table({"name": ["test"]})
        geo_metadata = b'{"version": "1.0.0", "primary_column": "geometry", "columns": {}}'
        geo_table = geo_table.replace_schema_metadata({b"geo": geo_metadata})
        pq.write_table(geo_table, tmp_path / "radios.parquet")

        (tmp_path / "data.pmtiles").write_bytes(b"fake pmtiles")

        result = scan_directory(tmp_path)

        # Both are primary assets now
        assert len(result.ready) == 2
        # Multiple primaries warning is expected
        multi_issues = [i for i in result.issues if i.issue_type == IssueType.MULTIPLE_PRIMARIES]
        assert len(multi_issues) == 1


# Permission and Symlink Edge Cases


@pytest.mark.unit
@pytest.mark.skipif(sys.platform == "win32", reason="Permission tests not supported on Windows")
class TestPermissionEdgeCases:
    """Tests for permission error handling during scan."""

    def test_scan_no_execute_directory_emits_warning(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import IssueType, Severity, scan_directory

        # Create a subdirectory with a file, then remove execute permission
        subdir = tmp_path / "no_exec"
        subdir.mkdir()
        (subdir / "data.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        Path(subdir).chmod(0o644)  # Read/write but no execute

        try:
            result = scan_directory(tmp_path)

            # Should have a permission denied issue
            # Note: On Linux, os.scandir succeeds but stat() fails on individual files
            perm_issues = [i for i in result.issues if i.issue_type == IssueType.PERMISSION_DENIED]
            assert len(perm_issues) >= 1
            assert perm_issues[0].severity == Severity.WARNING
            # Path contains either the directory or file path
            assert "no_exec" in str(perm_issues[0].path)
        finally:
            Path(subdir).chmod(0o755)


@pytest.mark.unit
@pytest.mark.skipif(sys.platform == "win32", reason="Symlink tests not supported on Windows")
class TestBrokenSymlinkEdgeCases:
    """Tests for broken symlink handling during scan."""

    def test_scan_broken_symlink_emits_warning(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import IssueType, ScanOptions, Severity, scan_directory

        # Create a broken symlink (pointing to non-existent target)
        broken = tmp_path / "broken.geojson"
        broken.symlink_to(tmp_path / "nonexistent.geojson")

        # Also create a valid file so the directory isn't empty
        valid = tmp_path / "valid.geojson"
        valid.write_text('{"type": "FeatureCollection", "features": []}')

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # Should have 1 ready file (the valid one)
        assert len(result.ready) == 1

        # Should have a broken symlink issue
        broken_issues = [i for i in result.issues if i.issue_type == IssueType.BROKEN_SYMLINK]
        assert len(broken_issues) == 1
        assert broken_issues[0].severity == Severity.WARNING
        assert "broken.geojson" in str(broken_issues[0].path)

    def test_scan_broken_symlink_continues_scanning(self, tmp_path: Path) -> None:
        """Scan continues processing after encountering broken symlink."""
        from portolan_cli.scan.core import IssueType, ScanOptions, scan_directory

        # Create broken symlink between valid files
        (tmp_path / "first.geojson").write_text('{"type": "FeatureCollection", "features": []}')
        broken = tmp_path / "middle.geojson"
        broken.symlink_to(tmp_path / "ghost.geojson")
        (tmp_path / "last.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # Should find both valid files
        assert len(result.ready) == 2
        basenames = {f.basename for f in result.ready}
        assert "first.geojson" in basenames
        assert "last.geojson" in basenames

        # Should also report the broken symlink
        broken_issues = [i for i in result.issues if i.issue_type == IssueType.BROKEN_SYMLINK]
        assert len(broken_issues) == 1

    def test_scan_valid_symlink_followed(self, tmp_path: Path) -> None:
        """Valid symlinks are processed when follow_symlinks=True.

        This is existing behavior - ensure it's preserved.
        """
        from portolan_cli.scan.core import ScanOptions, scan_directory

        # Create a real file and a valid symlink
        real = tmp_path / "real.geojson"
        real.write_text('{"type": "FeatureCollection", "features": []}')
        link = tmp_path / "link.geojson"
        link.symlink_to(real)

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # Both should be found
        assert len(result.ready) == 2

    def test_scan_symlink_not_followed_by_default(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import scan_directory

        real = tmp_path / "real.geojson"
        real.write_text('{"type": "FeatureCollection", "features": []}')
        link = tmp_path / "link.geojson"
        link.symlink_to(real)

        result = scan_directory(tmp_path)

        # Only the real file should be found
        assert len(result.ready) == 1
        assert result.ready[0].basename == "real.geojson"

    def test_scan_broken_symlink_ignored_when_not_following(self, tmp_path: Path) -> None:
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create a broken symlink
        broken = tmp_path / "broken.geojson"
        broken.symlink_to(tmp_path / "nonexistent.geojson")

        # Create a valid file
        valid = tmp_path / "valid.geojson"
        valid.write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)  # Default: follow_symlinks=False

        # Should have 1 ready file (the valid one)
        assert len(result.ready) == 1

        # Should NOT have a broken symlink issue (we're not following symlinks)
        broken_issues = [i for i in result.issues if i.issue_type == IssueType.BROKEN_SYMLINK]
        assert len(broken_issues) == 0

    def test_scan_broken_symlink_shows_target_in_message(self, tmp_path: Path) -> None:
        """Broken symlink warning message includes the target path."""
        from portolan_cli.scan.core import IssueType, ScanOptions, scan_directory

        broken = tmp_path / "broken.geojson"
        target = tmp_path / "ghost_target.geojson"
        broken.symlink_to(target)

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        broken_issues = [i for i in result.issues if i.issue_type == IssueType.BROKEN_SYMLINK]
        assert len(broken_issues) == 1
        # Message should mention it's broken/dangling
        assert (
            "broken" in broken_issues[0].message.lower()
            or "dangling" in broken_issues[0].message.lower()
        )

    def test_scan_symlink_chain_resolved(self, tmp_path: Path) -> None:
        """Deep symlink chains are followed correctly."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        # Create a chain: link_a -> link_b -> link_c -> actual.geojson
        actual = tmp_path / "actual.geojson"
        actual.write_text('{"type": "FeatureCollection", "features": []}')

        link_c = tmp_path / "link_c.geojson"
        link_c.symlink_to(actual)

        link_b = tmp_path / "link_b.geojson"
        link_b.symlink_to(link_c)

        link_a = tmp_path / "link_a.geojson"
        link_a.symlink_to(link_b)

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)

        # All four should be found (including the chain)
        assert len(result.ready) == 4

    def test_scan_broken_symlink_in_report(self, tmp_path: Path) -> None:
        """Broken symlink issues appear in the final scan report."""
        from portolan_cli.scan.core import ScanOptions, scan_directory

        broken = tmp_path / "broken.geojson"
        broken.symlink_to(tmp_path / "nonexistent.geojson")

        opts = ScanOptions(follow_symlinks=True)
        result = scan_directory(tmp_path, opts)
        report: dict[str, Any] = result.to_dict()

        # Should have issues in the report
        assert report["summary"]["issue_count"] >= 1
        broken_issues = [i for i in report["issues"] if i["type"] == "broken_symlink"]
        assert len(broken_issues) == 1


@pytest.mark.unit
class TestCollectionIdValidation:
    """Tests for collection ID validation during scan."""

    def test_scan_detects_invalid_collection_id_uppercase(self, tmp_path: Path) -> None:
        """Scan should detect uppercase in collection directory names."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create directory structure: MyCollection/data.geojson
        collection_dir = tmp_path / "MyCollection"
        collection_dir.mkdir()
        (collection_dir / "data.geojson").write_text(
            '{"type": "FeatureCollection", "features": []}'
        )

        result = scan_directory(tmp_path)

        # Should find the issue
        collection_id_issues = [
            i for i in result.issues if i.issue_type == IssueType.INVALID_COLLECTION_ID
        ]
        assert len(collection_id_issues) == 1
        assert "uppercase" in collection_id_issues[0].message.lower()
        suggestion = collection_id_issues[0].suggestion
        assert suggestion is not None
        assert "mycollection" in suggestion.lower()

    def test_scan_detects_invalid_collection_id_spaces(self, tmp_path: Path) -> None:
        """Scan should detect spaces in collection directory names."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create directory structure: "My Data"/data.geojson
        collection_dir = tmp_path / "My Data"
        collection_dir.mkdir()
        (collection_dir / "data.geojson").write_text(
            '{"type": "FeatureCollection", "features": []}'
        )

        result = scan_directory(tmp_path)

        collection_id_issues = [
            i for i in result.issues if i.issue_type == IssueType.INVALID_COLLECTION_ID
        ]
        assert len(collection_id_issues) == 1
        assert "space" in collection_id_issues[0].message.lower()

    def test_scan_allows_collection_id_starting_with_number(self, tmp_path: Path) -> None:
        """Scan should NOT flag collection IDs starting with numbers."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create directory structure: 2020-census/data.geojson
        # Numeric starts are valid for year-based organization
        collection_dir = tmp_path / "2020-census"
        collection_dir.mkdir()
        (collection_dir / "data.geojson").write_text(
            '{"type": "FeatureCollection", "features": []}'
        )

        result = scan_directory(tmp_path)

        collection_id_issues = [
            i for i in result.issues if i.issue_type == IssueType.INVALID_COLLECTION_ID
        ]
        # Numbers at start are now valid - no issues expected
        assert len(collection_id_issues) == 0

    def test_scan_valid_collection_id_no_issue(self, tmp_path: Path) -> None:
        """Scan should not flag valid collection IDs."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create directory structure: census-2020/data.geojson
        collection_dir = tmp_path / "census-2020"
        collection_dir.mkdir()
        (collection_dir / "data.geojson").write_text(
            '{"type": "FeatureCollection", "features": []}'
        )

        result = scan_directory(tmp_path)

        collection_id_issues = [
            i for i in result.issues if i.issue_type == IssueType.INVALID_COLLECTION_ID
        ]
        assert len(collection_id_issues) == 0

    def test_scan_root_level_files_no_collection_check(self, tmp_path: Path) -> None:
        """Files at root level should not trigger collection ID check."""
        from portolan_cli.scan.core import IssueType, scan_directory

        # Create file directly at root (no collection subdirectory)
        (tmp_path / "data.geojson").write_text('{"type": "FeatureCollection", "features": []}')

        result = scan_directory(tmp_path)

        collection_id_issues = [
            i for i in result.issues if i.issue_type == IssueType.INVALID_COLLECTION_ID
        ]
        assert len(collection_id_issues) == 0


@pytest.mark.unit
def test_nested_collection_scan_is_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import scan_directory
    from portolan_core.run_state import RunState

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    for directory in ("col", "col/sub"):
        path = tmp_path / directory / "data.geojson"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")

    def snapshot() -> dict[Path, tuple[int, bytes | None]]:
        return {
            path.relative_to(tmp_path): (
                path.stat().st_mtime_ns,
                path.read_bytes() if path.is_file() else None,
            )
            for path in tmp_path.rglob("*")
        }

    def refused(*_args: object, **_kwargs: object) -> None:
        pytest.fail("Scan must not hash or convert data")

    monkeypatch.setattr(RunState, "checksum", refused)
    monkeypatch.setattr("portolan_core.checksums.compute_checksum", refused)
    monkeypatch.setattr("portolan_cli.add.prepare_item", refused)
    monkeypatch.setattr("portolan_cli.add.convert_tabular", refused)
    monkeypatch.setattr("geoparquet_io.convert", refused)
    before = snapshot()
    result = scan_directory(tmp_path)
    assert any(issue.issue_type.value == "nested_collection" for issue in result.issues)
    assert snapshot() == before


@pytest.mark.unit
@pytest.mark.parametrize("extension", [".geojson", ".csv"])
def test_scan_detects_nesting_through_file_symlink(tmp_path: Path, extension: str) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, ScanOptions, scan_directory

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    outer = tmp_path / "col" / "data.geojson"
    inner = outer.parent / "sub" / f"data{extension}"
    for path in (outer, inner):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            "lat,lon\n1,2\n"
            if path.suffix == ".csv"
            else '{"type":"FeatureCollection","features":[]}',
            encoding="utf-8",
        )
    alias = tmp_path / "alias" / inner.name
    alias.parent.mkdir()
    alias.symlink_to(inner)
    result = scan_directory(tmp_path, ScanOptions(max_depth=1, follow_symlinks=True))
    assert any(issue.issue_type == IssueType.NESTED_COLLECTION for issue in result.issues)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("metadata_path", "metadata"),
    [
        ("col/versions.json", "invalid JSON"),
        ("col/versions.json", '{"spec_version":"1.0.0","current_version":null,"versions":null}'),
        ("col/sub/.portolan/config.yaml", "tabular: ["),
    ],
)
def test_scan_malformed_metadata_preserves_findings(
    tmp_path: Path, metadata_path: str, metadata: str
) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import scan_directory

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    table = tmp_path / "col/sub/data.csv"
    table.parent.mkdir(parents=True)
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    (tmp_path / "col/collection.json").write_text("{}", encoding="utf-8")
    document = tmp_path / metadata_path
    document.parent.mkdir(parents=True, exist_ok=True)
    document.write_text(metadata, encoding="utf-8")
    other = tmp_path / "other/data.geojson"
    other.parent.mkdir()
    other.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")
    inner = other.parent / "sub/data.geojson"
    inner.parent.mkdir()
    inner.write_text(other.read_text(), encoding="utf-8")
    result = scan_directory(tmp_path)
    assert {file.path for file in result.ready} == {other, inner}
    assert any(
        str(document) in issue.message and "Cannot check collection nesting" in issue.message
        for issue in result.issues
    )
    assert any(
        "'other/sub'" in issue.message and "'other'" in issue.message for issue in result.issues
    )


@pytest.mark.unit
@pytest.mark.parametrize("same_directory", [False, True])
def test_scan_missing_csv_handler_preserves_independent_nesting(
    tmp_path: Path, same_directory: bool
) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "conversion.handlers.csv", "missing-handler")
    table = tmp_path / ("other/data.csv" if same_directory else "col/sub/data.csv")
    table.parent.mkdir(parents=True)
    table.write_text("name,value\nA,1\n", encoding="utf-8")
    if not same_directory:
        (tmp_path / "col/collection.json").write_text("{}", encoding="utf-8")
    other = tmp_path / "other/data.geojson"
    inner = other.parent / "sub/data.geojson"
    inner.parent.mkdir(parents=True)
    for path in (other, inner):
        path.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")
    result = scan_directory(tmp_path)
    assert {file.path for file in result.ready} == {other, inner}
    assert any(
        "'other/sub'" in issue.message and "'other'" in issue.message for issue in result.issues
    )
    assert any(
        issue.path == table
        and issue.issue_type == IssueType.FORMAT_HANDLER
        and "missing-handler" in issue.message
        for issue in result.issues
    )


@pytest.mark.unit
def test_scan_flat_catalog_reports_missing_geojson_pin(tmp_path: Path) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "conversion.handlers.geojson", "missing-handler")
    data = tmp_path / "col/data.geojson"
    data.parent.mkdir()
    data.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")
    result = scan_directory(tmp_path)
    assert not result.ready
    assert any(
        issue.path == data
        and issue.issue_type == IssueType.FORMAT_HANDLER
        and "missing-handler" in issue.message
        for issue in result.issues
    )


@pytest.mark.unit
@pytest.mark.parametrize("prefix", ["", "region/"])
def test_scan_traversal_error_preserves_independent_nesting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    from os import walk as original_walk

    from portolan_cli.scan.core import scan_directory
    from portolan_core import stac_links

    for directory in ("blocked", "other", "other/sub"):
        source = tmp_path / f"{prefix}{directory}" / "data.geojson"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text('{"type":"FeatureCollection","features":[]}', encoding="utf-8")

    def walk(path: Path, *, onerror: Callable[[OSError], None]) -> Any:
        if path == tmp_path / f"{prefix}blocked":
            onerror(PermissionError(f"Cannot read {path}"))
        return original_walk(path, onerror=onerror)

    monkeypatch.setattr(stac_links, "walk", walk)
    result = scan_directory(tmp_path)
    assert any("Cannot read" in issue.message for issue in result.issues)
    assert any(
        f"'{prefix}other/sub'" in issue.message and f"'{prefix}other'" in issue.message
        for issue in result.issues
    )


@pytest.mark.unit
def test_scan_below_non_object_collection_document(tmp_path: Path) -> None:
    from portolan_cli.scan.core import IssueType, scan_directory

    source = tmp_path / "col/sub/data.geojson"
    source.parent.mkdir(parents=True)
    source.write_text('{"type":"FeatureCollection","features":[]}')
    (tmp_path / "col/collection.json").write_text("[]")
    assert any(
        issue.issue_type == IssueType.NESTED_COLLECTION for issue in scan_directory(tmp_path).issues
    )


@pytest.mark.unit
def test_scan_missing_shapefile_handler_does_not_report_orphan(tmp_path: Path) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.scan.core import IssueType, scan_directory
    from portolan_core.config import set_setting

    init_catalog(tmp_path, license_id="CC-BY-4.0")
    set_setting(tmp_path, "conversion.handlers.shp", "missing-handler")
    col = tmp_path / "roads"
    col.mkdir()
    for suffix in ("shp", "dbf", "shx"):
        (col / f"roads.{suffix}").write_bytes(b"data")
    result = scan_directory(tmp_path)
    assert [(issue.path, issue.issue_type) for issue in result.issues] == [
        (col / "roads.shp", IssueType.FORMAT_HANDLER)
    ]


@pytest.mark.unit
@pytest.mark.parametrize("setting", ["disabled", "environment", "scoped", "legacy", "manifest"])
def test_plain_parquet_nesting_skips_planning_only_when_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setting: str
) -> None:
    from unittest.mock import patch

    import pyarrow as pa
    import pyarrow.parquet as pq

    from portolan_cli.scan import core

    monkeypatch.delenv("PORTOLAN_TABULAR_ENABLED", raising=False)
    for directory in (tmp_path / "col", tmp_path / "col/sub"):
        directory.mkdir()
        pq.write_table(pa.table({"id": [1]}), directory / "data.parquet")
    if setting == "environment":
        monkeypatch.setenv("PORTOLAN_TABULAR_ENABLED", "true")
    elif setting in {"scoped", "legacy"}:
        config = tmp_path / ("col/.portolan" if setting == "scoped" else ".portolan")
        config.mkdir()
        content = "tabular:\n  enabled: true\n"
        if setting == "legacy":
            content = "collections:\n  col:\n    tabular:\n      enabled: true\n"
        (config / "config.yaml").write_text(content, encoding="utf-8")
    elif setting == "manifest":
        (tmp_path / "col/versions.json").write_text("invalid JSON", encoding="utf-8")

    with patch.object(
        core, "_scan_collection_targets", wraps=core._scan_collection_targets
    ) as plan:
        result = core.scan_directory(tmp_path)
    assert len(result.skipped) >= 2
    nested = [
        issue for issue in result.issues if issue.issue_type == core.IssueType.NESTED_COLLECTION
    ]
    if setting == "disabled":
        plan.assert_not_called()
        assert not nested
    else:
        plan.assert_called_once()
        assert nested
        if setting == "manifest":
            assert any("versions.json" in issue.message for issue in nested)
        else:
            assert any(
                "'col/sub'" in issue.message and "'col'" in issue.message for issue in nested
            )
