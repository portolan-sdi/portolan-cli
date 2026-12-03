"""Tests for catalog-wide push functionality (issue #224).

This module tests the ability to push all collections at once without
specifying --collection flag.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from click.testing import CliRunner

from portolan_cli.cli import cli
from portolan_cli.sync.push import (
    PushAllResult,
    PushResult,
    discover_collections,
    push_all_collections,
)

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.sync.report import Report

# Mark all tests in this module as unit tests
pytestmark = pytest.mark.unit


def _setup_valid_catalog(catalog_root: Path) -> None:
    """Helper to create a valid catalog with .portolan/config.yaml."""
    portolan_dir = catalog_root / ".portolan"
    portolan_dir.mkdir(parents=True, exist_ok=True)
    (portolan_dir / "config.yaml").write_text("version: '1.0'\n")


class TestDiscoverCollections:
    """Tests for discover_collections() function."""

    def test_finds_single_collection(self, tmp_path: Path) -> None:
        """discover_collections finds a single collection with versions.json."""
        _setup_valid_catalog(tmp_path)

        collection_dir = tmp_path / "demographics"
        collection_dir.mkdir()
        (collection_dir / "versions.json").write_text(json.dumps({"versions": []}))

        collections = discover_collections(tmp_path)

        assert collections == ["demographics"]

    def test_finds_multiple_collections(self, tmp_path: Path) -> None:
        """discover_collections finds all collections in catalog."""
        _setup_valid_catalog(tmp_path)

        for name in ["nature", "climate", "environment"]:
            collection_dir = tmp_path / name
            collection_dir.mkdir()
            (collection_dir / "versions.json").write_text(json.dumps({"versions": []}))

        collections = discover_collections(tmp_path)

        assert set(collections) == {"nature", "climate", "environment"}

    def test_ignores_directories_without_versions_json(self, tmp_path: Path) -> None:
        """discover_collections ignores dirs without versions.json."""
        _setup_valid_catalog(tmp_path)

        (tmp_path / "initialized").mkdir()
        (tmp_path / "initialized" / "versions.json").write_text(json.dumps({"versions": []}))
        (tmp_path / "uninitialized").mkdir()

        collections = discover_collections(tmp_path)

        assert collections == ["initialized"]

    def test_ignores_dotfiles_and_hidden_dirs(self, tmp_path: Path) -> None:
        """discover_collections ignores .portolan and other hidden directories."""
        _setup_valid_catalog(tmp_path)

        (tmp_path / ".hidden").mkdir()
        (tmp_path / ".hidden" / "versions.json").write_text(json.dumps({"versions": []}))

        (tmp_path / "valid").mkdir()
        (tmp_path / "valid" / "versions.json").write_text(json.dumps({"versions": []}))

        collections = discover_collections(tmp_path)

        assert collections == ["valid"]

    def test_raises_for_non_catalog_directory(self, tmp_path: Path) -> None:
        """discover_collections raises ValueError if not a portolan catalog."""
        import pytest

        with pytest.raises(ValueError, match="Not a portolan catalog"):
            discover_collections(tmp_path)

    def test_returns_sorted_collections(self, tmp_path: Path) -> None:
        """discover_collections returns collections in sorted order."""
        _setup_valid_catalog(tmp_path)

        for name in ["zebra", "apple", "mango"]:
            collection_dir = tmp_path / name
            collection_dir.mkdir()
            (collection_dir / "versions.json").write_text(json.dumps({"versions": []}))

        collections = discover_collections(tmp_path)

        assert collections == ["apple", "mango", "zebra"]


class TestPushAllCollections:
    """Tests for push_all_collections() function."""

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_pushes_single_collection(self, mock_push: MagicMock, tmp_path: Path) -> None:
        """push_all_collections pushes a single collection successfully."""
        _setup_valid_catalog(tmp_path)

        (tmp_path / "col1").mkdir()
        (tmp_path / "col1" / "versions.json").write_text(json.dumps({"versions": []}))

        mock_push.return_value = PushResult(
            success=True,
            files_uploaded=5,
            versions_pushed=1,
            conflicts=[],
            errors=[],
        )

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=False,
            profile=None,
        )

        assert result.success is True
        assert result.total_collections == 1
        assert result.successful_collections == 1
        assert result.failed_collections == 0
        assert result.total_files_uploaded == 5
        assert result.total_versions_pushed == 1

        # Verify push_async was called with expected arguments
        # Note: concurrency and chunk_concurrency use defaults (8 and 4 per Issue #344)
        mock_push.assert_called_once()
        call_kwargs = mock_push.call_args.kwargs
        assert call_kwargs["catalog_root"] == tmp_path
        assert call_kwargs["collection"] == "col1"
        assert call_kwargs["destination"] == "s3://bucket/catalog"
        assert call_kwargs["force"] is False
        assert call_kwargs["dry_run"] is False
        assert (
            call_kwargs["include_catalog"] is False
        )  # push_all_collections uploads catalog.json once at end

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_pushes_multiple_collections_sequentially(
        self, mock_push: MagicMock, tmp_path: Path
    ) -> None:
        """push_all_collections processes multiple collections in sequence."""
        _setup_valid_catalog(tmp_path)

        for name in ["col1", "col2", "col3"]:
            (tmp_path / name).mkdir()
            (tmp_path / name / "versions.json").write_text(json.dumps({"versions": []}))

        mock_push.return_value = PushResult(
            success=True,
            files_uploaded=2,
            versions_pushed=1,
            conflicts=[],
            errors=[],
        )

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=False,
            profile=None,
        )

        assert result.success is True
        assert result.total_collections == 3
        assert result.successful_collections == 3
        assert result.failed_collections == 0
        assert result.total_files_uploaded == 6
        assert result.total_versions_pushed == 3

        assert mock_push.call_count == 3

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_continues_on_individual_collection_failure(
        self, mock_push: MagicMock, tmp_path: Path
    ) -> None:
        """push_all_collections continues processing after individual failures."""
        _setup_valid_catalog(tmp_path)

        for name in ["col1", "col2", "col3"]:
            (tmp_path / name).mkdir()
            (tmp_path / name / "versions.json").write_text(json.dumps({"versions": []}))

        def push_side_effect(**kwargs: Any) -> PushResult:
            if kwargs["collection"] == "col2":
                return PushResult(
                    success=False,
                    files_uploaded=0,
                    versions_pushed=0,
                    conflicts=[],
                    errors=["Network error"],
                )
            return PushResult(
                success=True,
                files_uploaded=2,
                versions_pushed=1,
                conflicts=[],
                errors=[],
            )

        mock_push.side_effect = push_side_effect

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=False,
            profile=None,
        )

        assert result.success is False
        assert result.total_collections == 3
        assert result.successful_collections == 2
        assert result.failed_collections == 1
        assert result.total_files_uploaded == 4
        assert result.total_versions_pushed == 2
        assert len(result.collection_errors) == 1
        assert "col2" in result.collection_errors

        assert mock_push.call_count == 3

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_failed_collection_that_landed_adds_its_counts(
        self, mock_push: MagicMock, tmp_path: Path
    ) -> None:
        """A landed collection is live, so the totals count it. One that did not land adds none."""
        _setup_valid_catalog(tmp_path)
        for name in ["ok", "landed", "lost"]:
            (tmp_path / name).mkdir()
            (tmp_path / name / "versions.json").write_text(json.dumps({"versions": []}))
        results = {
            "ok": PushResult(success=True, files_uploaded=2, versions_pushed=1),
            "landed": PushResult(
                success=False, files_uploaded=5, versions_pushed=1, errors=["x"], landed=True
            ),
            "lost": PushResult(success=False, files_uploaded=3, versions_pushed=1, errors=["y"]),
        }
        mock_push.side_effect = lambda **kwargs: results[kwargs["collection"]]

        result = push_all_collections(catalog_root=tmp_path, destination="s3://bucket/catalog")

        assert (result.successful_collections, result.failed_collections) == (1, 2)
        assert (result.total_files_uploaded, result.total_versions_pushed) == (7, 2)
        assert result.landed_collections == 1
        data = result.to_dict()
        assert (data["total_files_uploaded"], data["total_versions_pushed"]) == (7, 2)
        assert data["landed_collections"] == 1

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_reports_all_errors_at_end(self, mock_push: MagicMock, tmp_path: Path) -> None:
        """push_all_collections collects and reports all errors."""
        _setup_valid_catalog(tmp_path)

        for name in ["col1", "col2"]:
            (tmp_path / name).mkdir()
            (tmp_path / name / "versions.json").write_text(json.dumps({"versions": []}))

        def push_side_effect(**kwargs: Any) -> PushResult:
            if kwargs["collection"] == "col1":
                return PushResult(
                    success=False,
                    files_uploaded=0,
                    versions_pushed=0,
                    conflicts=["Conflict detected"],
                    errors=[],
                )
            return PushResult(
                success=False,
                files_uploaded=0,
                versions_pushed=0,
                conflicts=[],
                errors=["Upload failed"],
            )

        mock_push.side_effect = push_side_effect

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=False,
            profile=None,
        )

        assert result.success is False
        assert result.failed_collections == 2
        assert len(result.collection_errors) == 2
        assert "col1" in result.collection_errors
        assert "col2" in result.collection_errors

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_handles_empty_catalog(self, mock_push: MagicMock, tmp_path: Path) -> None:
        """push_all_collections handles empty catalog with warning."""
        _setup_valid_catalog(tmp_path)

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=False,
            profile=None,
        )

        # Empty catalog is not a failure, just nothing to do
        assert result.success is True
        assert result.total_collections == 0
        assert result.successful_collections == 0
        assert result.failed_collections == 0

        mock_push.assert_not_called()

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_dry_run_mode(self, mock_push: MagicMock, tmp_path: Path) -> None:
        """push_all_collections passes dry_run flag to individual pushes."""
        _setup_valid_catalog(tmp_path)

        (tmp_path / "col1").mkdir()
        (tmp_path / "col1" / "versions.json").write_text(json.dumps({"versions": []}))

        mock_push.return_value = PushResult(
            success=True,
            files_uploaded=0,
            versions_pushed=0,
            conflicts=[],
            errors=[],
            dry_run=True,
            would_push_versions=5,
        )

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=True,
            profile=None,
        )

        assert result.success is True
        # Verify push_async was called with dry_run=True
        mock_push.assert_called_once()
        call_kwargs = mock_push.call_args.kwargs
        assert call_kwargs["dry_run"] is True
        assert call_kwargs["collection"] == "col1"
        assert call_kwargs["include_catalog"] is False

    @patch("portolan_cli.sync.push.push_async", new_callable=AsyncMock)
    def test_dry_run_reports_would_push_estimate(
        self,
        mock_push: MagicMock,
        print_report: Report,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Dry-run per-collection and summary counts use the would-push estimate.

        Regression for Issue #804. A dry-run does no remote check, so push()
        returns files_uploaded=0 and versions_pushed=0. The catalog-wide report
        must show the local upper-bound estimate instead of 0/0, which otherwise
        contradicts the "Would push up to N" line and misleads an operator.
        """
        _setup_valid_catalog(tmp_path)

        (tmp_path / "col1").mkdir()
        (tmp_path / "col1" / "versions.json").write_text(json.dumps({"versions": []}))

        mock_push.return_value = PushResult(
            success=True,
            files_uploaded=0,
            versions_pushed=0,
            conflicts=[],
            errors=[],
            dry_run=True,
            would_push_versions=2,
            would_push_files=3,
        )

        result = push_all_collections(
            catalog_root=tmp_path,
            destination="s3://bucket/catalog",
            force=False,
            dry_run=True,
            profile=None,
            report=print_report,
        )

        # The uploaded counts stay at 0 because a dry-run uploads nothing.
        # The estimate goes to the separate would-push fields.
        assert result.dry_run is True
        assert result.total_versions_pushed == 0
        assert result.total_files_uploaded == 0
        assert result.total_would_push_versions == 2
        assert result.total_would_push_files == 3

        # Terminal output must not report the contradictory "0 version(s), 0 file(s)".
        out = capsys.readouterr().out
        assert "col1: would push up to 2 version(s), 3 file(s)" in out
        assert "[DRY RUN] Would push 1 collection(s), 2 version(s), 3 file(s)" in out
        assert "0 version(s), 0 file(s)" not in out


class TestCatalogWideDryRunJson:
    """The catalog-wide --json dry-run envelope must be side-effect-honest."""

    @patch("portolan_cli.sync.push.push_all_collections")
    def test_dry_run_json_reports_zero_uploaded(
        self, mock_push_all: MagicMock, tmp_path: Path
    ) -> None:
        """A dry-run uploads nothing, so the JSON envelope reports 0 uploaded.

        Regression for Issue #833. The estimate belongs in the would-push fields.
        The total_files_uploaded and total_versions_pushed fields stay at 0. An
        agent that reads total_files_uploaded must not see the estimate there.
        """
        _setup_valid_catalog(tmp_path)

        mock_push_all.return_value = PushAllResult(
            success=True,
            total_collections=1,
            successful_collections=1,
            failed_collections=0,
            total_files_uploaded=0,
            total_versions_pushed=0,
            dry_run=True,
            total_would_push_files=3,
            total_would_push_versions=2,
        )

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "push",
                "s3://bucket/catalog",
                "--dry-run",
                "--json",
                "--catalog",
                str(tmp_path),
            ],
        )

        assert result.exit_code == 0
        envelope = json.loads(result.output)
        data = envelope["data"]
        assert data["total_files_uploaded"] == 0
        assert data["total_versions_pushed"] == 0
        assert data["dry_run"] is True
        assert data["total_would_push_files"] == 3
        assert data["total_would_push_versions"] == 2
