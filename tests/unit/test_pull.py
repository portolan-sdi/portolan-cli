"""Unit tests for pull module."""

from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

from tests.unit.conftest import no_document_refresh

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.usefixtures(no_document_refresh.__name__)

# Test Fixtures


def _initial_version_entry() -> dict[str, Any]:
    """Return the 1.0.0 versions.json entry for test-collection/data.parquet."""
    return {
        "version": "1.0.0",
        "created": "2024-01-15T10:00:00Z",
        "breaking": False,
        "message": "Initial version",
        "assets": {
            "data.parquet": {
                "sha256": "abc123",
                "size_bytes": 1000,
                "href": "test-collection/data.parquet",
            }
        },
        "changes": ["data.parquet"],
    }


def _initial_versions_data() -> dict[str, Any]:
    """Return a versions.json document that holds only the 1.0.0 entry."""
    return {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [_initial_version_entry()],
    }


def _data_version(version: str, *, day: int, sha256: str, size_bytes: int) -> Any:
    from portolan_core.versions import Asset, Version

    return Version(
        version=version,
        created=datetime(2024, 1, day, tzinfo=UTC),
        breaking=False,
        assets={"data.parquet": Asset(sha256=sha256, size_bytes=size_bytes, href="data.parquet")},
        changes=["data.parquet"],
    )


def _make_item_file(tmp_path: Path) -> tuple[Path, Path, Path]:
    """Write catalog/test/data/data.parquet. Return the catalog, collection, and file paths."""
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()
    collection_dir = catalog_root / "test"
    collection_dir.mkdir(parents=True)
    item_dir = collection_dir / "data"
    item_dir.mkdir(parents=True)
    data_file = item_dir / "data.parquet"
    data_file.write_bytes(b"x" * 1000)
    return catalog_root, collection_dir, data_file


def _write_one_asset_versions(collection_dir: Path, asset: dict[str, Any]) -> None:
    """Write a 1.0.0 versions.json that tracks one data.parquet asset."""
    versions_data = {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:00:00Z",
                "breaking": False,
                "message": "Test",
                "assets": {"data.parquet": asset},
                "changes": ["data.parquet"],
            }
        ],
    }
    (collection_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))


@contextmanager
def _patched_pull_io(
    remote_versions_data: dict[str, Any],
    *,
    download_result: tuple[set[str], int],
    checksum: str,
) -> Iterator[None]:
    """Patch the remote fetch, the asset download, and the checksum with fixed results."""
    from portolan_core.versions import _parse_versions_file

    with (
        patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
        patch("portolan_cli.sync.pull._download_assets_async") as mock_download,
        patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum,
    ):
        mock_fetch.return_value = _parse_versions_file(remote_versions_data)
        mock_download.return_value = download_result
        mock_checksum.return_value = checksum
        yield


@pytest.fixture
def catalog_with_versions(tmp_path: Path) -> Path:
    """Create a catalog with a versions.json file.

    Collections and versions.json live at root level.
    """
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()

    # Create catalog.json at root
    catalog_data = {
        "type": "Catalog",
        "id": "test-catalog",
        "stac_version": "1.0.0",
        "description": "Test catalog",
        "links": [],
    }
    (catalog_root / "catalog.json").write_text(json.dumps(catalog_data, indent=2))

    # Create .portolan directory for internal state
    portolan_dir = catalog_root / ".portolan"
    portolan_dir.mkdir(parents=True)

    # Create collection directory at root
    collection_dir = catalog_root / "test-collection"
    collection_dir.mkdir(parents=True)

    # Create versions.json in collection directory
    # Note: href is relative to catalog_root, not collection_dir
    versions_data = _initial_versions_data()
    (collection_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))

    # Create the actual data file in collection
    data_file = collection_dir / "data.parquet"
    data_file.write_bytes(b"x" * 1000)

    return catalog_root


@pytest.fixture
def remote_versions_data() -> dict[str, Any]:
    """Remote versions.json with a newer version.

    Note: hrefs are relative to catalog_root, not collection directory.
    """
    return {
        "spec_version": "1.0.0",
        "current_version": "1.1.0",
        "versions": [
            _initial_version_entry(),
            {
                "version": "1.1.0",
                "created": "2024-01-20T10:00:00Z",
                "breaking": False,
                "message": "Updated data",
                "assets": {
                    "data.parquet": {
                        "sha256": "def456",
                        "size_bytes": 2000,
                        "href": "test-collection/data.parquet",
                    }
                },
                "changes": ["data.parquet"],
            },
        ],
    }


# Malformed Fixtures for Error Path Testing


@pytest.fixture
def catalog_with_versions_malformed(tmp_path: Path) -> Path:
    """Create a catalog with malformed versions.json (missing "versions" key)."""
    catalog_root = tmp_path / "catalog_malformed"
    catalog_root.mkdir()

    portolan_dir = catalog_root / "test-collection"
    portolan_dir.mkdir(parents=True)

    # Missing "versions" key
    malformed_data = {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        # No "versions" list
    }
    (portolan_dir / "versions.json").write_text(json.dumps(malformed_data, indent=2))

    return catalog_root


@pytest.fixture
def catalog_with_non_string_current_version(tmp_path: Path) -> Path:
    """Create a catalog with wrong type for current_version (int instead of string)."""
    catalog_root = tmp_path / "catalog_wrong_type"
    catalog_root.mkdir()

    portolan_dir = catalog_root / "test-collection"
    portolan_dir.mkdir(parents=True)

    # current_version is int instead of string
    malformed_data = {
        "spec_version": "1.0.0",
        "current_version": 100,  # Wrong type - should be string
        "versions": [],
    }
    (portolan_dir / "versions.json").write_text(json.dumps(malformed_data, indent=2))

    return catalog_root


@pytest.fixture
def remote_versions_data_malformed() -> dict[str, Any]:
    """Remote versions.json missing "current_version"."""
    return {
        "spec_version": "1.0.0",
        # Missing "current_version"
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:00:00Z",
                "breaking": False,
                "assets": {},
                "changes": [],
            }
        ],
    }


@pytest.fixture
def remote_versions_data_wrong_asset_types() -> dict[str, Any]:
    """Remote versions.json with wrong asset types (string instead of dict)."""
    return {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:00:00Z",
                "breaking": False,
                "assets": {
                    "data.parquet": "not-a-dict",  # Wrong type - should be dict
                },
                "changes": ["data.parquet"],
            }
        ],
    }


# PullResult Tests


class TestPullResult:
    """Tests for PullResult dataclass."""

    @pytest.mark.unit
    def test_pull_result_success(self) -> None:
        """PullResult should track successful pulls."""
        from portolan_cli.sync.pull import PullResult

        result = PullResult(
            success=True,
            files_downloaded=3,
            files_skipped=1,
            local_version="1.0.0",
            remote_version="1.1.0",
            uncommitted_changes=[],
        )

        assert result.success is True
        assert result.files_downloaded == 3
        assert result.files_skipped == 1
        assert result.local_version == "1.0.0"
        assert result.remote_version == "1.1.0"
        assert result.uncommitted_changes == []

    @pytest.mark.unit
    def test_pull_result_with_uncommitted_changes(self) -> None:
        """PullResult should track uncommitted changes that blocked pull."""
        from portolan_cli.sync.pull import PullResult

        result = PullResult(
            success=False,
            files_downloaded=0,
            files_skipped=0,
            local_version="1.0.0",
            remote_version="1.1.0",
            uncommitted_changes=["data.parquet", "other.parquet"],
        )

        assert result.success is False
        assert result.uncommitted_changes == ["data.parquet", "other.parquet"]

    @pytest.mark.unit
    def test_pull_result_already_up_to_date(self) -> None:
        """PullResult should indicate when already up to date."""
        from portolan_cli.sync.pull import PullResult

        result = PullResult(
            success=True,
            files_downloaded=0,
            files_skipped=0,
            local_version="1.1.0",
            remote_version="1.1.0",
            uncommitted_changes=[],
            up_to_date=True,
        )

        assert result.success is True
        assert result.up_to_date is True


# Uncommitted Change Detection Tests


class TestUncommittedChangeDetection:
    """Tests for detecting uncommitted local changes."""

    @pytest.mark.unit
    def test_detect_modified_file(self, catalog_with_versions: Path) -> None:
        """Should detect when local file differs from versions.json checksum."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Modify the local file (different content = different checksum)
        data_file = catalog_with_versions / "test-collection" / "data.parquet"
        data_file.write_bytes(b"modified content")

        changes = detect_uncommitted_changes(
            catalog_root=catalog_with_versions,
            collection="test-collection",
        )

        assert "data.parquet" in changes

    @pytest.mark.unit
    def test_no_changes_when_file_matches(self, catalog_with_versions: Path) -> None:
        """Should return empty list when files match versions.json."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # The fixture creates matching file, but we need correct checksum
        # For this test, mock the checksum comparison
        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            mock_checksum.return_value = "abc123"  # Matches versions.json

            changes = detect_uncommitted_changes(
                catalog_root=catalog_with_versions,
                collection="test-collection",
            )

        assert changes == []

    @pytest.mark.unit
    def test_mtime_fast_path_skips_checksum(self, tmp_path: Path) -> None:
        """Should skip checksum when mtime and size match (fast path)."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Create file first to get its mtime (at collection/item/filename)
        catalog_root, collection_dir, data_file = _make_item_file(tmp_path)
        stat = data_file.stat()

        # Create versions.json with matching mtime and size
        # hrefs are catalog-root-relative: collection/item/filename
        _write_one_asset_versions(
            collection_dir,
            {
                "sha256": "abc123",
                "size_bytes": 1000,
                "href": "test/data/data.parquet",
                "mtime": stat.st_mtime,
            },
        )

        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            changes = detect_uncommitted_changes(
                catalog_root=catalog_root,
                collection="test",
            )

        # Checksum should NOT be computed when mtime matches (fast path)
        mock_checksum.assert_not_called()
        assert changes == []

    @pytest.mark.unit
    def test_mtime_mismatch_triggers_checksum(self, tmp_path: Path) -> None:
        """Should compute checksum when mtime differs from recorded value."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Create file at collection/item/filename
        catalog_root, collection_dir, _ = _make_item_file(tmp_path)

        # Create versions.json with different mtime
        # hrefs are catalog-root-relative: collection/item/filename
        _write_one_asset_versions(
            collection_dir,
            {
                "sha256": "abc123",
                "size_bytes": 1000,
                "href": "test/data/data.parquet",
                "mtime": 0.0,  # Different mtime
            },
        )

        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            mock_checksum.return_value = "abc123"  # Same checksum

            changes = detect_uncommitted_changes(
                catalog_root=catalog_root,
                collection="test",
            )

        # Checksum SHOULD be computed when mtime differs
        mock_checksum.assert_called_once()
        assert changes == []

    @pytest.mark.unit
    def test_size_mismatch_triggers_checksum(self, tmp_path: Path) -> None:
        """Should compute checksum when size differs from recorded value."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Create file at collection/item/filename
        catalog_root, collection_dir, data_file = _make_item_file(tmp_path)
        stat = data_file.stat()

        # Create versions.json with matching mtime but different size
        # hrefs are catalog-root-relative: collection/item/filename
        _write_one_asset_versions(
            collection_dir,
            {
                "sha256": "abc123",
                "size_bytes": 500,  # Different size
                "href": "test/data/data.parquet",
                "mtime": stat.st_mtime,
            },
        )

        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            mock_checksum.return_value = "different_checksum"

            changes = detect_uncommitted_changes(
                catalog_root=catalog_root,
                collection="test",
            )

        # Checksum SHOULD be computed when size differs
        mock_checksum.assert_called_once()
        assert "data.parquet" in changes

    @pytest.mark.unit
    def test_no_mtime_recorded_falls_to_checksum(self, tmp_path: Path) -> None:
        """Should compute checksum when mtime is not recorded in versions.json."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Create file at collection/item/filename
        catalog_root, collection_dir, _ = _make_item_file(tmp_path)

        # Create versions.json WITHOUT mtime
        # hrefs are catalog-root-relative: collection/item/filename
        _write_one_asset_versions(
            collection_dir,
            {
                "sha256": "abc123",
                "size_bytes": 1000,
                "href": "test/data/data.parquet",
                # No mtime field
            },
        )

        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            mock_checksum.return_value = "abc123"  # Matches

            changes = detect_uncommitted_changes(
                catalog_root=catalog_root,
                collection="test",
            )

        # Checksum SHOULD be computed when no mtime recorded
        mock_checksum.assert_called_once()
        assert changes == []

    @pytest.mark.unit
    def test_returns_empty_for_no_versions_file(self, tmp_path: Path) -> None:
        """Should return empty list when versions.json doesn't exist."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()

        # No .portolan directory

        changes = detect_uncommitted_changes(
            catalog_root=catalog_root,
            collection="test",
        )

        assert changes == []

    @pytest.mark.unit
    def test_returns_empty_for_empty_versions(self, tmp_path: Path) -> None:
        """Should return empty list when versions.json has no versions."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()

        portolan_dir = catalog_root / "test"
        portolan_dir.mkdir(parents=True)

        # Create versions.json with empty versions list
        versions_data: dict[str, Any] = {
            "spec_version": "1.0.0",
            "current_version": None,
            "versions": [],
        }
        (portolan_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))

        changes = detect_uncommitted_changes(
            catalog_root=catalog_root,
            collection="test",
        )

        assert changes == []

    @pytest.mark.unit
    def test_detect_missing_file(self, catalog_with_versions: Path) -> None:
        """Should detect when expected file is missing."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Delete the data file
        data_file = catalog_with_versions / "test-collection" / "data.parquet"
        data_file.unlink()

        changes = detect_uncommitted_changes(
            catalog_root=catalog_with_versions,
            collection="test-collection",
        )

        assert "data.parquet" in changes

    @pytest.mark.unit
    def test_detect_new_untracked_file(self, catalog_with_versions: Path) -> None:
        """Should detect new files not in versions.json (like git status)."""
        from portolan_cli.sync.pull import detect_uncommitted_changes

        # Create a new file not tracked in versions.json
        new_file = catalog_with_versions / "new_data.parquet"
        new_file.write_bytes(b"new content")

        # Mock checksum for existing file to match
        with patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum:
            mock_checksum.return_value = "abc123"

            changes = detect_uncommitted_changes(
                catalog_root=catalog_with_versions,
                collection="test-collection",
            )

        # New untracked files don't block pull (they won't be overwritten)
        # Only tracked files that differ matter
        assert "new_data.parquet" not in changes


# Version Diffing Tests


class TestVersionDiffing:
    """Tests for diffing local vs remote versions."""

    @pytest.mark.unit
    def test_diff_versions_newer_remote(self) -> None:
        """Should identify files changed between local and remote versions."""
        from portolan_cli.sync.pull import diff_versions
        from portolan_core.versions import VersionsFile

        local_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[_data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000)],
        )

        remote_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.1.0",
            versions=[
                _data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000),
                _data_version("1.1.0", day=20, sha256="def456", size_bytes=2000),
            ],
        )

        diff = diff_versions(local_versions, remote_versions)

        assert diff.local_version == "1.0.0"
        assert diff.remote_version == "1.1.0"
        assert "data.parquet" in diff.files_to_download
        assert diff.is_behind is True

    @pytest.mark.unit
    def test_diff_versions_up_to_date(self) -> None:
        """Should indicate no changes when versions match."""
        from portolan_cli.sync.pull import diff_versions
        from portolan_core.versions import VersionsFile

        versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[_data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000)],
        )

        diff = diff_versions(versions, versions)

        assert diff.is_behind is False
        assert diff.files_to_download == []

    @pytest.mark.unit
    def test_diff_versions_no_local_versions(self) -> None:
        """Should download all files when local has no versions."""
        from portolan_cli.sync.pull import diff_versions
        from portolan_core.versions import Asset, Version, VersionsFile

        local_versions = VersionsFile(
            spec_version="1.0.0",
            current_version=None,
            versions=[],
        )

        remote_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[
                Version(
                    version="1.0.0",
                    created=datetime(2024, 1, 15, tzinfo=UTC),
                    breaking=False,
                    assets={
                        "data.parquet": Asset(
                            sha256="abc123", size_bytes=1000, href="data.parquet"
                        ),
                        "metadata.json": Asset(
                            sha256="xyz789", size_bytes=500, href="metadata.json"
                        ),
                    },
                    changes=["data.parquet", "metadata.json"],
                )
            ],
        )

        diff = diff_versions(local_versions, remote_versions)

        assert diff.is_behind is True
        assert set(diff.files_to_download) == {"data.parquet", "metadata.json"}


# Pull Operation Tests


class TestPullOperation:
    """Tests for the main pull function."""

    @pytest.mark.unit
    def test_pull_refuses_with_uncommitted_changes(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        """Pull should refuse when local has uncommitted changes."""
        from portolan_cli.sync.pull import pull

        # Modify local file to create uncommitted change
        data_file = catalog_with_versions / "test-collection" / "data.parquet"
        data_file.write_bytes(b"modified content - uncommitted")

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            from portolan_core.versions import _parse_versions_file

            mock_fetch.return_value = _parse_versions_file(remote_versions_data)

            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

        assert result.success is False
        assert len(result.uncommitted_changes) > 0
        assert "data.parquet" in result.uncommitted_changes

    @pytest.mark.unit
    def test_pull_force_overwrites_uncommitted(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        """Pull --force should overwrite uncommitted changes."""
        from portolan_cli.sync.pull import pull

        # Modify local file
        data_file = catalog_with_versions / "test-collection" / "data.parquet"
        data_file.write_bytes(b"modified content - will be overwritten")

        with (
            patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
            patch("portolan_cli.sync.pull._download_assets_async") as mock_download,
        ):
            from portolan_core.versions import _parse_versions_file

            mock_fetch.return_value = _parse_versions_file(remote_versions_data)
            mock_download.return_value = ({"data.parquet"}, 0)

            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                force=True,
            )

        assert result.success is True
        mock_download.assert_called_once()

    @pytest.mark.unit
    def test_pull_dry_run_no_downloads(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        from portolan_cli.sync.pull import pull

        with (
            patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
            patch("portolan_cli.sync.pull._download_assets_async") as mock_download,
        ):
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                dry_run=True,
            )

        # dry-run must not call either network function
        mock_fetch.assert_not_called()
        mock_download.assert_not_called()
        assert result.success is True
        assert result.files_downloaded == 0

    @pytest.mark.unit
    def test_pull_already_up_to_date(self, catalog_with_versions: Path) -> None:
        """Pull should indicate when already up to date."""
        from portolan_cli.sync.pull import pull

        # Use same version as local (href is relative to catalog_root)
        same_versions_data = _initial_versions_data()

        with (
            patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
            patch("portolan_cli.sync.pull.compute_checksum") as mock_checksum,
        ):
            from portolan_core.versions import _parse_versions_file

            mock_fetch.return_value = _parse_versions_file(same_versions_data)
            mock_checksum.return_value = "abc123"

            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

        assert result.success is True
        assert result.up_to_date is True
        assert result.files_downloaded == 0

    @pytest.mark.unit
    def test_pull_updates_local_versions_json(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        """Pull should update local versions.json after successful download."""
        from portolan_cli.sync.pull import pull

        with _patched_pull_io(
            remote_versions_data, download_result=({"data.parquet"}, 0), checksum="abc123"
        ):
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

        assert result.success is True

        # Verify local versions.json was updated (: at collection root)
        versions_path = catalog_with_versions / "test-collection" / "versions.json"
        updated_versions = json.loads(versions_path.read_text())
        assert updated_versions["current_version"] == "1.1.0"


# Remote Fetch Tests


class TestRemoteFetch:
    """Tests for fetching remote versions.json."""

    @pytest.mark.unit
    def test_fetch_remote_versions_s3(self) -> None:
        """Should fetch versions.json from S3."""
        from portolan_cli.sync.pull import fetch_remote_versions

        remote_data = {
            "spec_version": "1.0.0",
            "current_version": "1.0.0",
            "versions": [],
        }

        with patch("portolan_cli.sync.pull.download_file") as mock_download:
            # Simulate download writing the file
            def write_versions(source: str, destination: Path, **kwargs) -> MagicMock:
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_text(json.dumps(remote_data), encoding="utf-8")
                result = MagicMock()
                result.success = True
                return result

            mock_download.side_effect = write_versions

            result = fetch_remote_versions(
                remote_url="s3://bucket/catalog",
                collection="test-collection",
            )

        assert result.spec_version == "1.0.0"
        assert result.current_version == "1.0.0"

    @pytest.mark.unit
    def test_fetch_remote_versions_not_found(self) -> None:
        """Should raise error when remote versions.json doesn't exist."""
        from portolan_cli.sync.pull import PullError, fetch_remote_versions

        with patch("portolan_cli.sync.pull.download_file") as mock_download:
            mock_result = MagicMock()
            mock_result.success = False
            mock_result.errors = [(Path("versions.json"), FileNotFoundError("Not found"))]
            mock_download.return_value = mock_result

            with pytest.raises(PullError, match=r"versions.json"):
                fetch_remote_versions(
                    remote_url="s3://bucket/catalog",
                    collection="test-collection",
                )


# Edge Cases and Error Handling


class TestErrorHandling:
    """Tests for error handling in pull operations."""

    @pytest.mark.unit
    def test_pull_handles_download_failure(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        """Pull should handle download failures gracefully."""
        from portolan_cli.sync.pull import pull

        # 0 downloaded, 1 failed
        with _patched_pull_io(remote_versions_data, download_result=(set(), 1), checksum="abc123"):
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

        assert result.success is False

    @pytest.mark.unit
    def test_pull_invalid_remote_url(self, catalog_with_versions: Path) -> None:
        """Pull should reject invalid remote URLs."""
        from portolan_cli.sync.pull import pull

        with pytest.raises(ValueError, match="URL"):
            pull(
                remote_url="invalid://url",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

    @pytest.mark.unit
    def test_pull_missing_local_catalog(self, tmp_path: Path) -> None:
        """Pull should handle missing local catalog gracefully."""
        from portolan_cli.sync.pull import pull

        # Empty directory - no .portolan
        empty_dir = tmp_path / "empty"
        empty_dir.mkdir()

        with (
            patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
            patch("portolan_cli.sync.pull._download_assets_async") as mock_download,
        ):
            from portolan_core.versions import VersionsFile

            mock_fetch.return_value = VersionsFile(
                spec_version="1.0.0",
                current_version="1.0.0",
                versions=[],
            )
            mock_download.return_value = (set(), 0)

            # Should work - creates local structure
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=empty_dir,
                collection="test-collection",
            )

        assert result.success is True


# Security Tests - Path Traversal


def _pull_writer(path: Path) -> Any:
    from portolan_cli.sync.pull import _PullWriter
    from portolan_cli.sync.remote_record import RemoteRecord

    return _PullWriter(path, "s3://bucket/catalog", RemoteRecord(path, "s3://bucket/catalog"))


@pytest.mark.unit
@pytest.mark.parametrize(
    ("href", "message"),
    [
        ("../../../etc/passwd", "path traversal"),
        ("/etc/passwd", "Absolute href"),
    ],
)
def test_writer_refuses_unsafe_paths(tmp_path: Path, href: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _pull_writer(tmp_path).write(href, b"remote")
    assert not list(tmp_path.iterdir())


@pytest.mark.unit
def test_safe_path_refuses_posix_absolute_href_on_windows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pathlib import PureWindowsPath

    from portolan_cli.sync import pull_plan

    monkeypatch.setattr(pull_plan, "Path", PureWindowsPath)
    with pytest.raises(ValueError, match="Absolute href"):
        pull_plan.safe_path(tmp_path, "/etc/passwd")


@pytest.mark.unit
def test_writer_accepts_safe_nested_paths(tmp_path: Path) -> None:
    _pull_writer(tmp_path).write("data/subdir/file.parquet", b"remote")
    assert (tmp_path / "data/subdir/file.parquet").read_bytes() == b"remote"


@pytest.mark.unit
def test_writer_refuses_same_type_structural_alias(tmp_path: Path) -> None:
    target = tmp_path / "other" / "catalog.json"
    target.parent.mkdir()
    target.write_bytes(b'{"type":"Catalog","id":"other"}')
    (tmp_path / "catalog.json").symlink_to(target)
    with pytest.raises(ValueError, match=r"catalog\.json"):
        _pull_writer(tmp_path).write("catalog.json", b'{"type":"Catalog","id":"root"}', "Catalog")
    assert target.read_bytes() == b'{"type":"Catalog","id":"other"}'


@pytest.mark.unit
@pytest.mark.parametrize("body", [b'{"type":"Feature"}', b'{"collections":[]}'])
def test_writer_refuses_invalid_root_index(tmp_path: Path, body: bytes) -> None:
    target = tmp_path / "versions.json"
    target.write_bytes(b'{"collections":{}}')
    with pytest.raises(ValueError, match=r"versions\.json"):
        _pull_writer(tmp_path).write("versions.json", body, "versions")
    assert target.read_bytes() == b'{"collections":{}}'


# Data Integrity Tests - Local Ahead Detection


class TestLocalAheadDetection:
    """Tests for detecting when local is ahead of remote (data loss prevention)."""

    @pytest.mark.unit
    def test_diff_versions_detects_local_ahead(self) -> None:
        """Should detect when local has versions not in remote."""
        from portolan_cli.sync.pull import diff_versions
        from portolan_core.versions import VersionsFile

        # Local has v1.0.0 and v1.1.0
        local_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.1.0",
            versions=[
                _data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000),
                _data_version("1.1.0", day=20, sha256="def456", size_bytes=2000),
            ],
        )

        # Remote only has v1.0.0
        remote_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[
                _data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000),
            ],
        )

        diff = diff_versions(local_versions, remote_versions)

        # Local is ahead - should NOT download (would lose local changes)
        assert diff.is_local_ahead is True
        assert diff.is_behind is False

    @pytest.mark.unit
    def test_diff_versions_detects_diverged(self) -> None:
        """Should detect when local and remote have diverged."""
        from portolan_cli.sync.pull import diff_versions
        from portolan_core.versions import VersionsFile

        # Local has v1.0.0 and v1.1.0-local
        local_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.1.0",
            versions=[
                _data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000),
                _data_version("1.1.0", day=20, sha256="local456", size_bytes=2000),
            ],
        )

        # Remote has v1.0.0 and v1.0.1-remote (different branch)
        remote_versions = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.1",
            versions=[
                _data_version("1.0.0", day=15, sha256="abc123", size_bytes=1000),
                _data_version("1.0.1", day=18, sha256="remote789", size_bytes=1500),
            ],
        )

        diff = diff_versions(local_versions, remote_versions)

        # Both have unique versions - diverged
        assert diff.is_diverged is True


# Progress Reporting Tests


@pytest.mark.unit
def test_download_plan_shows_progress() -> None:
    from portolan_cli.sync.pull import _report_pull_plan

    lines: list[tuple[str, str]] = []
    _report_pull_plan(
        "s3://bucket/catalog",
        ["file1.parquet"],
        ["file2.parquet"],
        2,
        lambda level, message: lines.append((level, message)),
    )
    assert lines == [
        ("info", "Pulling 1 updated file(s) + 1 missing file(s)"),
        ("info", "Using concurrency: 2"),
        ("detail", " file1.parquet"),
        ("detail", " file2.parquet"),
    ]


# Error Path Tests with Malformed Data


# Sync State Conflict Tests


class TestSyncStateConflicts:
    """Tests for _check_sync_state_conflicts function."""

    @pytest.mark.unit
    def test_check_sync_state_returns_none_when_force(self) -> None:
        """_check_sync_state_conflicts should return None when force=True."""
        from portolan_cli.sync.pull import VersionDiff, _check_sync_state_conflicts

        diff = VersionDiff(
            local_version="1.1.0",
            remote_version="1.0.0",
            is_behind=False,
            files_to_download=[],
            is_local_ahead=True,
            local_only_versions=["1.1.0"],
        )

        result = _check_sync_state_conflicts(diff, force=True)

        assert result is None

    @pytest.mark.unit
    def test_check_sync_state_fails_when_local_ahead(self) -> None:
        """_check_sync_state_conflicts should fail when local is ahead of remote."""
        from portolan_cli.sync.pull import VersionDiff, _check_sync_state_conflicts

        diff = VersionDiff(
            local_version="1.1.0",
            remote_version="1.0.0",
            is_behind=False,
            files_to_download=[],
            is_local_ahead=True,
            local_only_versions=["1.1.0"],
        )

        result = _check_sync_state_conflicts(diff, force=False)

        assert result is not None
        assert result.success is False
        assert "1.1.0" in result.uncommitted_changes

    @pytest.mark.unit
    def test_check_sync_state_fails_when_diverged(self) -> None:
        """_check_sync_state_conflicts should fail when local and remote diverged."""
        from portolan_cli.sync.pull import VersionDiff, _check_sync_state_conflicts

        diff = VersionDiff(
            local_version="1.1.0",
            remote_version="1.0.1",
            is_behind=False,
            files_to_download=[],
            is_diverged=True,
            local_only_versions=["1.1.0"],
            remote_only_versions=["1.0.1"],
        )

        result = _check_sync_state_conflicts(diff, force=False)

        assert result is not None
        assert result.success is False

    @pytest.mark.unit
    def test_check_sync_state_returns_none_when_ok(self) -> None:
        """_check_sync_state_conflicts should return None when no conflicts."""
        from portolan_cli.sync.pull import VersionDiff, _check_sync_state_conflicts

        diff = VersionDiff(
            local_version="1.0.0",
            remote_version="1.1.0",
            is_behind=True,
            files_to_download=["data.parquet"],
            is_local_ahead=False,
            is_diverged=False,
        )

        result = _check_sync_state_conflicts(diff, force=False)

        assert result is None


# Uncommitted Conflicts Tests


class TestUncommittedConflicts:
    """Tests for _check_uncommitted_conflicts function."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("force", "key", "conflict"),
        [
            (True, "data.parquet", False),
            (False, "data.parquet", True),
            (False, "other.parquet", False),
        ],
    )
    def test_check_uncommitted_conflicts(
        self, catalog_with_versions: Path, force: bool, key: str, conflict: bool
    ) -> None:
        from portolan_cli.sync.pull import VersionDiff, _check_uncommitted_conflicts

        (catalog_with_versions / "test-collection/data.parquet").write_bytes(b"modified content")
        diff = VersionDiff(
            local_version="1.0.0",
            remote_version="1.1.0",
            is_behind=True,
            files_to_download=[key],
            remote_assets={key: {"href": f"test-collection/{key}", "sha256": "remote"}},
        )
        result = _check_uncommitted_conflicts(
            catalog_with_versions, "test-collection", diff, force=force
        )
        if conflict:
            assert result is not None
            assert not result.success
            assert result.uncommitted_changes == ["data.parquet"]
        else:
            assert result is None


# Download Assets Tests


@pytest.mark.unit
async def test_download_assets_counts_missing_metadata_and_failed_objects(tmp_path: Path) -> None:
    import obstore
    from obstore.store import MemoryStore

    from portolan_cli.sync.pull import _download_assets_async

    store = MemoryStore()
    obstore.put(store, "catalog/existing.parquet", b"data")
    digest = hashlib.sha256(b"data").hexdigest()
    assets: dict[str, dict[str, str | int]] = {
        "existing.parquet": {"href": "existing.parquet", "sha256": digest, "size_bytes": 4},
        "absent.parquet": {"href": "absent.parquet", "sha256": digest, "size_bytes": 4},
    }
    downloaded, failed = await _download_assets_async(
        store,
        "catalog",
        _pull_writer(tmp_path),
        ["existing.parquet", "absent.parquet", "missing-metadata.parquet"],
        assets,
    )
    assert downloaded == {"existing.parquet"}
    assert failed == 2
    assert (tmp_path / "existing.parquet").read_bytes() == b"data"
    assert not (tmp_path / "absent.parquet").exists()


# Path Validation Tests (Additional)


class TestValidateSafePathEdgeCases:
    """Additional edge case tests for _validate_safe_path."""

    @pytest.mark.unit
    def test_validate_safe_path_windows_absolute_drive(self, tmp_path: Path) -> None:
        """_validate_safe_path should reject Windows absolute paths."""
        from portolan_cli.sync.pull_plan import safe_path as _validate_safe_path

        with pytest.raises(ValueError, match=r"[Aa]bsolute|escapes"):
            _validate_safe_path(tmp_path, "C:\\Windows\\System32")

    @pytest.mark.unit
    def test_validate_safe_path_normalized_traversal(self, tmp_path: Path) -> None:
        """_validate_safe_path should reject normalized traversal attempts."""
        from portolan_cli.sync.pull_plan import safe_path as _validate_safe_path

        # Try to escape using multiple traversal sequences
        with pytest.raises(ValueError, match=r"path traversal|escapes"):
            _validate_safe_path(tmp_path, "subdir/../../etc/passwd")

    @pytest.mark.unit
    @pytest.mark.parametrize("href", [".env", ".ENV", "col/.Env.local", ".Portolan/x", "a/.GIT/b"])
    def test_validate_safe_path_refuses_control_files_in_any_case(
        self, tmp_path: Path, href: str
    ) -> None:
        """A disk that ignores case opens .ENV as .env."""
        from portolan_cli.sync.pull import UnpublishedPathError
        from portolan_cli.sync.pull_plan import safe_path as _validate_safe_path

        with pytest.raises(UnpublishedPathError):
            _validate_safe_path(tmp_path, href)


# Fetch Remote Versions Error Handling


class TestFetchRemoteVersionsErrors:
    """Tests for error handling in fetch_remote_versions."""

    @pytest.mark.unit
    def test_fetch_remote_versions_download_error(self) -> None:
        """fetch_remote_versions should raise PullError on download failure."""
        from portolan_cli.sync.pull import PullError, fetch_remote_versions

        with patch("portolan_cli.sync.pull.download_file") as mock_download:
            mock_result = MagicMock()
            mock_result.success = False
            mock_result.errors = [("file", Exception("Network error"))]
            mock_download.return_value = mock_result

            with pytest.raises(PullError, match=r"versions.json"):
                fetch_remote_versions(
                    remote_url="s3://bucket/catalog",
                    collection="test",
                )


# Pull Function Error Handling


class TestPullFunctionErrors:
    """Tests for error handling in main pull function."""

    @pytest.mark.unit
    def test_pull_returns_failure_on_fetch_error(self, catalog_with_versions: Path) -> None:
        """Pull should return failure result when remote fetch fails."""
        from portolan_cli.sync.pull import PullError, pull

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            mock_fetch.side_effect = PullError("Network timeout")

            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
            )

        assert result.success is False
        assert result.remote_version is None


class TestMalformedDataHandling:
    """Tests for error handling with malformed versions.json data."""

    @pytest.mark.unit
    def test_parse_versions_missing_current_version(
        self, remote_versions_data_malformed: dict[str, Any]
    ) -> None:
        """_parse_versions_file should raise ValueError when current_version missing."""
        from portolan_core.versions import _parse_versions_file

        with pytest.raises(ValueError, match="missing field"):
            _parse_versions_file(remote_versions_data_malformed)

    @pytest.mark.unit
    def test_parse_versions_wrong_asset_types(
        self, remote_versions_data_wrong_asset_types: dict[str, Any]
    ) -> None:
        """_parse_versions_file should raise when assets have wrong types."""
        from portolan_core.versions import _parse_versions_file

        with pytest.raises((ValueError, TypeError, AttributeError)):
            _parse_versions_file(remote_versions_data_wrong_asset_types)

    @pytest.mark.unit
    def test_pull_with_malformed_local_versions(
        self, catalog_with_versions_malformed: Path
    ) -> None:
        """Pull should handle catalog with malformed local versions.json."""
        from portolan_cli.sync.pull import pull
        from portolan_core.versions import VersionsFile

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            # Remote is valid
            mock_fetch.return_value = VersionsFile(
                spec_version="1.0.0",
                current_version="1.0.0",
                versions=[],
            )

            # The local versions.json has no "versions" key.
            error: Exception | None = None
            try:
                result = pull(
                    remote_url="s3://bucket/catalog",
                    local_root=catalog_with_versions_malformed,
                    collection="test-collection",
                )
                # If it succeeds (e.g., treats empty local as fresh pull), that's OK
                assert result is not None
            except (ValueError, KeyError) as e:
                error = e
            # If it fails due to malformed local, that's also valid behavior
            if error is not None:
                assert "versions" in str(error).lower() or "missing" in str(error).lower()

    @pytest.mark.unit
    def test_pull_with_wrong_current_version_type(
        self, catalog_with_non_string_current_version: Path
    ) -> None:
        """Pull should handle catalog with wrong type for current_version."""
        from portolan_cli.sync.pull import pull
        from portolan_core.versions import VersionsFile

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            mock_fetch.return_value = VersionsFile(
                spec_version="1.0.0",
                current_version="1.0.0",
                versions=[],
            )

            # Local has current_version as int instead of string
            # The code should either handle this gracefully or raise a clear error
            error: Exception | None = None
            try:
                result = pull(
                    remote_url="s3://bucket/catalog",
                    local_root=catalog_with_non_string_current_version,
                    collection="test-collection",
                )
                # If it succeeds, result should be valid
                assert result is not None
            except (ValueError, TypeError) as e:
                error = e
            # If it fails, error should be informative
            if error is not None:
                assert str(error)  # Error message should not be empty

    @pytest.mark.unit
    def test_fetch_remote_malformed_response(self, tmp_path: Path) -> None:
        """fetch_remote_versions should raise when remote returns malformed data."""
        from portolan_cli.sync.pull import PullError, fetch_remote_versions

        malformed_json = '{"spec_version": "1.0.0"}'  # Missing current_version and versions

        with patch("portolan_cli.sync.pull.download_file") as mock_download:

            def write_malformed(source: str, destination: Path, **kwargs) -> MagicMock:
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_text(malformed_json, encoding="utf-8")
                result = MagicMock()
                result.success = True
                return result

            mock_download.side_effect = write_malformed

            with pytest.raises((PullError, ValueError)):
                fetch_remote_versions(
                    remote_url="s3://bucket/catalog",
                    collection="test-collection",
                )


# Dry-Run Network Isolation Tests


class TestDryRunNetworkIsolation:
    """Tests that dry-run mode never makes network calls."""

    @pytest.mark.unit
    def test_pull_dry_run_never_calls_fetch_remote_versions(
        self, catalog_with_versions: Path
    ) -> None:
        from portolan_cli.sync.pull import pull

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                dry_run=True,
            )

        # The network call must never happen
        mock_fetch.assert_not_called()
        assert result.success is True

    @pytest.mark.unit
    def test_pull_dry_run_returns_simulated_result(self, catalog_with_versions: Path) -> None:
        """pull(dry_run=True) should return a valid PullResult showing 'would pull'."""
        from portolan_cli.sync.pull import pull

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                dry_run=True,
            )

        mock_fetch.assert_not_called()
        # Result must be a valid PullResult with dry_run=True
        assert result.success is True
        assert result.files_downloaded == 0  # dry-run never downloads
        assert result.dry_run is True  # H1: result must indicate dry-run mode
        assert result.remote_version is None  # dry-run cannot check remote

    @pytest.mark.unit
    def test_pull_dry_run_does_not_write_versions_json(self, catalog_with_versions: Path) -> None:
        """pull(dry_run=True) must not modify local versions.json."""
        from portolan_cli.sync.pull import pull

        versions_path = catalog_with_versions / "test-collection" / "versions.json"
        original_mtime = versions_path.stat().st_mtime

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async"):
            pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                dry_run=True,
            )

        # versions.json must be untouched
        assert versions_path.stat().st_mtime == original_mtime

    @pytest.mark.unit
    def test_pull_non_dry_run_still_calls_fetch_remote_versions(
        self, catalog_with_versions: Path, remote_versions_data: dict
    ) -> None:
        """Non-dry-run pull must still call fetch_remote_versions (sanity check)."""
        from portolan_cli.sync.pull import pull
        from portolan_core.versions import _parse_versions_file

        with (
            patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch,
            patch("portolan_cli.sync.pull._download_assets_async") as mock_download,
        ):
            mock_fetch.return_value = _parse_versions_file(remote_versions_data)
            mock_download.return_value = ({"data.parquet"}, 0)

            pull(
                remote_url="s3://bucket/catalog",
                local_root=catalog_with_versions,
                collection="test-collection",
                dry_run=False,
            )

        # Regular pull MUST make the network call
        mock_fetch.assert_called_once()

    @pytest.mark.unit
    def test_pull_dry_run_on_fresh_catalog_without_versions_json(
        self, fresh_catalog_no_versions: Path
    ) -> None:
        from portolan_cli.sync.pull import pull

        with patch("portolan_cli.sync.pull._fetch_remote_versions_async") as mock_fetch:
            result = pull(
                remote_url="s3://bucket/catalog",
                local_root=fresh_catalog_no_versions,
                collection="test-collection",
                dry_run=True,
            )

        # Network function must NOT be called in dry-run
        mock_fetch.assert_not_called()

        # Result should be valid with sensible defaults
        assert result.success is True
        assert result.dry_run is True
        assert result.local_version is None  # no versions.json = no local version
        assert result.remote_version is None  # dry-run = no remote check
        assert result.files_downloaded == 0


class TestPopulateMissingFileSizes:
    """Tests for _populate_missing_file_sizes."""

    @pytest.mark.unit
    def test_populate_missing_file_sizes_collection_assets(self, tmp_path: Path) -> None:
        """_populate_missing_file_sizes updates collection.json assets."""
        import asyncio
        import json

        from portolan_cli.sync.pull import _populate_missing_file_sizes

        # Create collection.json with assets missing file:size
        collection_dir = tmp_path / "test-collection"
        collection_dir.mkdir()
        collection_data = {
            "type": "Collection",
            "id": "test-collection",
            "assets": {
                "data": {
                    "href": "./data.parquet",
                    "type": "application/vnd.apache.parquet",
                },
                "has_size": {
                    "href": "./other.parquet",
                    "type": "application/vnd.apache.parquet",
                    "file:size": 500,
                },
            },
        }
        (collection_dir / "collection.json").write_text(json.dumps(collection_data))

        async def mock_get_size(url: str, timeout: float = 30.0) -> int | None:
            if "data.parquet" in url:
                return 12345
            return None

        with patch("portolan_cli.sync.pull.get_remote_file_size_async", mock_get_size):
            count = asyncio.run(
                _populate_missing_file_sizes(
                    local_root=tmp_path,
                    collection="test-collection",
                    remote_url="https://example.com/catalog",
                )
            )

        assert count == 1

        # Check file was updated
        updated = json.loads((collection_dir / "collection.json").read_text())
        assert updated["assets"]["data"]["file:size"] == 12345
        assert updated["assets"]["has_size"]["file:size"] == 500  # unchanged

    @pytest.mark.unit
    def test_populate_missing_file_sizes_item_assets(self, tmp_path: Path) -> None:
        """_populate_missing_file_sizes updates item.json assets."""
        import asyncio
        import json

        from portolan_cli.sync.pull import _populate_missing_file_sizes

        # Create collection with an item
        collection_dir = tmp_path / "test-collection"
        collection_dir.mkdir()
        (collection_dir / "collection.json").write_text(
            json.dumps({"type": "Collection", "id": "test", "assets": {}})
        )

        item_dir = collection_dir / "item1"
        item_dir.mkdir()
        item_data = {
            "type": "Feature",
            "id": "item1",
            "assets": {
                "data": {
                    "href": "data.tif",
                    "type": "image/tiff",
                },
            },
        }
        (item_dir / "item1.json").write_text(json.dumps(item_data))

        async def mock_get_size(url: str, timeout: float = 30.0) -> int | None:
            if "data.tif" in url:
                return 9999
            return None

        with patch("portolan_cli.sync.pull.get_remote_file_size_async", mock_get_size):
            count = asyncio.run(
                _populate_missing_file_sizes(
                    local_root=tmp_path,
                    collection="test-collection",
                    remote_url="https://example.com/catalog",
                )
            )

        assert count == 1

        # Check item file was updated
        updated = json.loads((item_dir / "item1.json").read_text())
        assert updated["assets"]["data"]["file:size"] == 9999

    @pytest.mark.unit
    def test_populate_missing_file_sizes_no_collection(self, tmp_path: Path) -> None:
        """_populate_missing_file_sizes returns 0 when collection.json missing."""
        import asyncio

        from portolan_cli.sync.pull import _populate_missing_file_sizes

        count = asyncio.run(
            _populate_missing_file_sizes(
                local_root=tmp_path,
                collection="nonexistent",
                remote_url="https://example.com/catalog",
            )
        )

        assert count == 0


class TestResolveAssetUrl:
    """Tests for _resolve_asset_url helper function."""

    @pytest.mark.unit
    def test_absolute_url_returned_unchanged(self) -> None:
        """Absolute URLs are returned as-is."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("https://example.com/file.parquet", "https://host/cat", "coll")
            == "https://example.com/file.parquet"
        )

    @pytest.mark.unit
    def test_relative_dot_slash_with_rel_path(self) -> None:
        """./href is resolved relative to base_url/rel_path."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("./data.parquet", "https://host/cat", "coll")
            == "https://host/cat/coll/data.parquet"
        )

    @pytest.mark.unit
    def test_relative_dot_slash_empty_rel_path(self) -> None:
        """./href with empty rel_path resolves to base_url/href."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("./data.parquet", "https://host/cat", "")
            == "https://host/cat/data.parquet"
        )

    @pytest.mark.unit
    def test_parent_path_with_nested_rel_path(self) -> None:
        """../href navigates up one level from rel_path."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("../shared/data.parquet", "https://host/cat", "coll/item")
            == "https://host/cat/coll/shared/data.parquet"
        )

    @pytest.mark.unit
    def test_parent_path_with_single_segment_rel_path(self) -> None:
        """../href with single-segment rel_path resolves to base_url."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("../data.parquet", "https://host/cat", "coll")
            == "https://host/cat/data.parquet"
        )

    @pytest.mark.unit
    def test_parent_path_empty_rel_path(self) -> None:
        """../href with empty rel_path still resolves (edge case)."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("../data.parquet", "https://host/cat", "")
            == "https://host/cat/data.parquet"
        )

    @pytest.mark.unit
    def test_bare_filename_with_rel_path(self) -> None:
        """Bare filename is resolved relative to base_url/rel_path."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("data.parquet", "https://host/cat", "coll")
            == "https://host/cat/coll/data.parquet"
        )

    @pytest.mark.unit
    def test_bare_filename_empty_rel_path(self) -> None:
        """Bare filename with empty rel_path resolves to base_url/filename."""
        from portolan_cli.sync.pull import _resolve_asset_url

        assert (
            _resolve_asset_url("data.parquet", "https://host/cat", "")
            == "https://host/cat/data.parquet"
        )


@pytest.mark.unit
def test_walk_of_the_documents_requests_no_glob(tmp_path: Path) -> None:
    """The bucket has no object of that name, and Windows cannot open such a path."""
    from portolan_cli.sync.pull import _walk_documents

    document = {
        "type": "Collection",
        "assets": {"data": {"href": "./part=*/*.parquet"}, "map": {"href": "./map.png"}},
    }
    (tmp_path / "roads").mkdir()
    (tmp_path / "roads" / "collection.json").write_text(json.dumps(document), encoding="utf-8")
    asked: list[str] = []

    async def fetch(rel: str, stac_type: str | None) -> bool:
        asked.append(rel)
        return True

    asyncio.run(
        _walk_documents(
            _pull_writer(tmp_path), ["roads/collection.json"], fetch, lambda files: files
        )
    )

    assert "roads/map.png" in asked
    assert not [rel for rel in asked if "*" in rel]
