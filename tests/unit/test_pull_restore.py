"""Unit tests for pull --restore functionality."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import obstore
import pytest
from obstore.store import MemoryStore

from tests.unit.conftest import no_document_refresh

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.usefixtures(no_document_refresh.__name__)

# Test Fixtures


@pytest.fixture
def catalog_with_matching_versions(tmp_path: Path) -> Path:
    """Create a catalog where local and remote versions match."""
    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()

    # Create catalog.json
    catalog_data = {
        "type": "Catalog",
        "id": "test-catalog",
        "stac_version": "1.0.0",
        "description": "Test catalog",
        "links": [],
    }
    (catalog_root / "catalog.json").write_text(json.dumps(catalog_data, indent=2))

    # Create .portolan directory
    portolan_dir = catalog_root / ".portolan"
    portolan_dir.mkdir(parents=True)

    # Create collection directory
    collection_dir = catalog_root / "test-collection"
    collection_dir.mkdir(parents=True)

    # Create versions.json with version 1.0.0
    versions_data = {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:00:00Z",
                "breaking": False,
                "message": "Initial version",
                "assets": {
                    "data.parquet": {
                        "sha256": "abc123def456",
                        "size_bytes": 1000,
                        "href": "test-collection/data.parquet",
                    },
                    "metadata.json": {
                        "sha256": "meta789xyz",
                        "size_bytes": 500,
                        "href": "test-collection/metadata.json",
                    },
                },
                "changes": ["data.parquet", "metadata.json"],
            }
        ],
    }
    (collection_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))

    # Create the actual data files (they exist initially)
    (collection_dir / "data.parquet").write_bytes(b"x" * 1000)
    (collection_dir / "metadata.json").write_text('{"test": true}')

    return catalog_root


@pytest.fixture
def matching_remote_versions() -> dict[str, Any]:
    """Remote versions.json that matches local exactly (same version 1.0.0)."""
    return {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:00:00Z",
                "breaking": False,
                "message": "Initial version",
                "assets": {
                    "data.parquet": {
                        "sha256": "abc123def456",
                        "size_bytes": 1000,
                        "href": "test-collection/data.parquet",
                    },
                    "metadata.json": {
                        "sha256": "meta789xyz",
                        "size_bytes": 500,
                        "href": "test-collection/metadata.json",
                    },
                },
                "changes": ["data.parquet", "metadata.json"],
            }
        ],
    }


# Tests for find_missing_files


class TestFindMissingFiles:
    """Tests for the find_missing_files helper function."""

    @pytest.mark.unit
    def test_all_files_exist_returns_empty(self, catalog_with_matching_versions: Path) -> None:
        """When all files exist, return empty list."""
        from portolan_cli.sync.pull import find_missing_files

        catalog_root = catalog_with_matching_versions
        collection = "test-collection"

        # All files exist in the fixture
        missing = find_missing_files(catalog_root, collection)

        assert missing == []

    @pytest.mark.unit
    def test_one_file_missing_returns_that_file(self, catalog_with_matching_versions: Path) -> None:
        """When one file is missing, return it in the list."""
        from portolan_cli.sync.pull import find_missing_files

        catalog_root = catalog_with_matching_versions
        collection = "test-collection"

        # Delete one file
        (catalog_root / collection / "data.parquet").unlink()

        missing = find_missing_files(catalog_root, collection)

        assert missing == ["data.parquet"]

    @pytest.mark.unit
    def test_all_files_missing_returns_all(self, catalog_with_matching_versions: Path) -> None:
        """When all files are missing, return all of them."""
        from portolan_cli.sync.pull import find_missing_files

        catalog_root = catalog_with_matching_versions
        collection = "test-collection"

        # Delete all files
        (catalog_root / collection / "data.parquet").unlink()
        (catalog_root / collection / "metadata.json").unlink()

        missing = find_missing_files(catalog_root, collection)

        assert sorted(missing) == ["data.parquet", "metadata.json"]

    @pytest.mark.unit
    def test_no_versions_json_returns_empty(self, tmp_path: Path) -> None:
        """When no versions.json exists, return empty list (nothing to restore)."""
        from portolan_cli.sync.pull import find_missing_files

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()
        collection_dir = catalog_root / "test-collection"
        collection_dir.mkdir()

        # No versions.json created
        missing = find_missing_files(catalog_root, "test-collection")

        assert missing == []

    @pytest.mark.unit
    def test_empty_versions_returns_empty(self, tmp_path: Path) -> None:
        """When versions.json has no versions, return empty list."""
        from portolan_cli.sync.pull import find_missing_files

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()
        collection_dir = catalog_root / "test-collection"
        collection_dir.mkdir()

        # Create empty versions.json
        versions_data: dict[str, object] = {
            "spec_version": "1.0.0",
            "current_version": None,
            "versions": [],
        }
        (collection_dir / "versions.json").write_text(json.dumps(versions_data))

        missing = find_missing_files(catalog_root, "test-collection")

        assert missing == []


# Tests for pull with restore=True


@pytest.fixture
def remote_store(
    monkeypatch: pytest.MonkeyPatch, matching_remote_versions: dict[str, Any]
) -> MemoryStore:
    store = MemoryStore()
    obstore.put(
        store,
        "catalog/test-collection/versions.json",
        json.dumps(matching_remote_versions).encode(),
    )
    obstore.put(store, "catalog/test-collection/data.parquet", b"restored")
    obstore.put(store, "catalog/test-collection/metadata.json", b"other metadata")
    monkeypatch.setattr(
        "portolan_cli.sync.pull._setup_store_and_kwargs", lambda *a, **kw: (store, {})
    )
    return store


class TestPullRestore:
    """Tests for pull operation with restore flag."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("missing", "restore", "force", "restored"),
        [
            (True, True, False, 1),
            (True, False, False, 0),
            (False, True, False, 0),
            (True, True, True, 1),
        ],
    )
    def test_restore_when_versions_match(
        self,
        catalog_with_matching_versions: Path,
        remote_store: MemoryStore,
        missing: bool,
        restore: bool,
        force: bool,
        restored: int,
    ) -> None:
        from portolan_cli.sync.pull import pull

        root = catalog_with_matching_versions
        data = root / "test-collection/data.parquet"
        metadata = root / "test-collection/metadata.json"
        if missing:
            data.unlink()
        result = pull(
            "s3://test-bucket/catalog", root, "test-collection", restore=restore, force=force
        )
        assert result.success
        assert result.files_downloaded == result.files_restored == restored
        assert result.up_to_date == (restored == 0)
        assert metadata.read_text() == '{"test": true}'
        if restored:
            assert data.read_bytes() == b"restored"
        else:
            assert data.exists() == (not missing)

    @pytest.mark.unit
    def test_restore_combined_with_version_update(
        self,
        catalog_with_matching_versions: Path,
        remote_store: MemoryStore,
        matching_remote_versions: dict[str, Any],
    ) -> None:
        from portolan_cli.sync.pull import pull

        root = catalog_with_matching_versions
        (root / "test-collection/data.parquet").unlink()
        manifest = matching_remote_versions
        old = manifest["versions"][0]
        newer = {
            **old,
            "version": "1.1.0",
            "assets": {
                **old["assets"],
                "data.parquet": {
                    "sha256": "updated_checksum",
                    "size_bytes": 1500,
                    "href": "test-collection/data.parquet",
                },
                "new_file.txt": {
                    "sha256": "new_file_checksum",
                    "size_bytes": 200,
                    "href": "test-collection/new_file.txt",
                },
            },
            "changes": ["data.parquet", "new_file.txt"],
        }
        manifest["versions"].append(newer)
        manifest["current_version"] = "1.1.0"
        obstore.put(
            remote_store, "catalog/test-collection/versions.json", json.dumps(manifest).encode()
        )
        obstore.put(remote_store, "catalog/test-collection/new_file.txt", b"new")
        result = pull("s3://test-bucket/catalog", root, "test-collection", restore=True, force=True)
        assert result.success
        assert result.files_downloaded == 2
        assert (root / "test-collection/data.parquet").read_bytes() == b"restored"
        assert (root / "test-collection/new_file.txt").read_bytes() == b"new"


class TestPullRestoreDryRun:
    """Tests for --restore with --dry-run."""

    @pytest.mark.unit
    def test_dry_run_with_restore_shows_missing_files(
        self,
        catalog_with_matching_versions: Path,
    ) -> None:
        """dry-run with restore should report missing files without downloading."""
        from portolan_cli.sync.pull import pull

        catalog_root = catalog_with_matching_versions
        collection = "test-collection"

        # Delete file to simulate missing
        (catalog_root / collection / "data.parquet").unlink()

        # dry_run=True should not make network calls (per existing behavior)
        result = pull(
            remote_url="s3://test-bucket/catalog",
            local_root=catalog_root,
            collection=collection,
            restore=True,
            dry_run=True,
        )

        # dry_run returns early with success=True per existing behavior
        assert result.dry_run is True
        assert result.success is True


# Tests for PullResult with restore


class TestPullResultRestore:
    """Tests for PullResult tracking restored files."""

    @pytest.mark.unit
    def test_pull_result_tracks_files_restored(self) -> None:
        """PullResult should have a files_restored field."""
        from portolan_cli.sync.pull import PullResult

        result = PullResult(
            success=True,
            files_downloaded=3,
            files_skipped=0,
            local_version="1.0.0",
            remote_version="1.0.0",
            files_restored=2,  # New field
        )

        assert result.files_restored == 2

    @pytest.mark.unit
    def test_pull_result_files_restored_defaults_to_zero(self) -> None:
        """files_restored should default to 0 for backward compatibility."""
        from portolan_cli.sync.pull import PullResult

        result = PullResult(
            success=True,
            files_downloaded=0,
            files_skipped=0,
            local_version="1.0.0",
            remote_version="1.0.0",
        )

        assert result.files_restored == 0
