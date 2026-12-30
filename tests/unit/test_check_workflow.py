"""Tests for the check/fix workflow orchestration in check.py."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

if TYPE_CHECKING:
    from pathlib import Path


def _init_catalog(path: Path) -> None:
    """Create a minimal managed catalog (sentinel + catalog.json)."""
    portolan_dir = path / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}")
    (path / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "stac_version": "1.0.0",
                "id": "c",
                "description": "d",
                "links": [],
            }
        )
    )


class TestResolveCatalogRootForCheck:
    """Tests for resolve_catalog_root_for_check."""

    @pytest.mark.unit
    def test_finds_catalog_json_in_parent(self, tmp_path: Path) -> None:
        from portolan_cli.scan.check import resolve_catalog_root_for_check

        _init_catalog(tmp_path)
        subdir = tmp_path / "collection" / "nested"
        subdir.mkdir(parents=True)

        assert resolve_catalog_root_for_check(subdir) == tmp_path.resolve()

    @pytest.mark.unit
    def test_returns_none_without_catalog_json(self, tmp_path: Path) -> None:
        from portolan_cli.scan.check import resolve_catalog_root_for_check

        # No catalog.json anywhere under a private temp dir.
        loose = tmp_path / "loose"
        loose.mkdir()

        assert resolve_catalog_root_for_check(loose) is None


class TestRunFixWorkflow:
    """Tests for run_fix_workflow returning a FixWorkflowOutcome."""

    @pytest.mark.unit
    def test_metadata_only_without_catalog_sets_fatal_error(self, tmp_path: Path) -> None:
        """Metadata-only fix with no catalog.json returns a fatal_error message."""
        from portolan_cli.scan.check import run_fix_workflow

        loose = tmp_path / "loose"
        loose.mkdir()

        outcome = run_fix_workflow(
            path=loose,
            run_metadata=True,
            run_geo_assets=False,
            dry_run=False,
            remove_legacy=False,
        )

        assert outcome.fatal_error is not None
        assert "not a portolan catalog" in outcome.fatal_error
        assert outcome.metadata_fix_report is None

    @pytest.mark.unit
    def test_mixed_mode_without_catalog_skips_metadata(self, tmp_path: Path) -> None:
        """Mixed mode with no catalog skips metadata (no fatal) and still runs geo fix."""
        from portolan_cli.scan.check import CheckReport, run_fix_workflow

        loose = tmp_path / "loose"
        loose.mkdir()

        sentinel = CheckReport(root=loose, files=[], conversion_report=None)
        with patch("portolan_cli.scan.check.check_directory", return_value=sentinel) as mock_check:
            outcome = run_fix_workflow(
                path=loose,
                run_metadata=True,
                run_geo_assets=True,
                dry_run=False,
                remove_legacy=False,
            )

        assert outcome.fatal_error is None
        assert outcome.metadata_fix_report is None
        assert outcome.format_fix_report is sentinel
        mock_check.assert_called_once()

    @pytest.mark.unit
    def test_geo_only_threads_force_and_workers(self, tmp_path: Path) -> None:
        """Geo-only fix forwards force/workers to check_directory."""
        from portolan_cli.scan.check import CheckReport, run_fix_workflow

        _init_catalog(tmp_path)
        sentinel = CheckReport(root=tmp_path, files=[], conversion_report=None)
        with patch("portolan_cli.scan.check.check_directory", return_value=sentinel) as mock_check:
            outcome = run_fix_workflow(
                path=tmp_path,
                run_metadata=False,
                run_geo_assets=True,
                dry_run=False,
                remove_legacy=False,
                force=True,
                workers=3,
            )

        assert outcome.format_fix_report is sentinel
        kwargs = mock_check.call_args.kwargs
        assert kwargs.get("force") is True
        assert kwargs.get("workers") == 3

    @pytest.mark.unit
    def test_metadata_fix_reports_failures(self, tmp_path: Path) -> None:
        """A metadata fix with failures sets has_failures on the outcome."""
        from portolan_cli.metadata.fix import FixAction, FixReport, FixResult
        from portolan_cli.metadata.models import (
            MetadataCheckResult,
            MetadataReport,
            MetadataStatus,
        )
        from portolan_cli.scan.check import run_fix_workflow

        _init_catalog(tmp_path)

        check_report = MetadataReport(
            results=[
                MetadataCheckResult(
                    file_path=tmp_path / "x.parquet",
                    status=MetadataStatus.MISSING,
                    message="missing",
                )
            ]
        )
        fix_report = FixReport(
            results=[
                FixResult(
                    file_path=tmp_path / "x.parquet",
                    action=FixAction.CREATED,
                    success=False,
                    message="failed",
                )
            ]
        )

        with (
            patch(
                "portolan_cli.metadata.scan.scan_catalog_metadata",
                return_value=check_report,
            ),
            patch("portolan_cli.metadata.fix_metadata", return_value=fix_report),
        ):
            outcome = run_fix_workflow(
                path=tmp_path,
                run_metadata=True,
                run_geo_assets=False,
                dry_run=False,
                remove_legacy=False,
            )

        assert outcome.has_failures is True
        assert outcome.metadata_fix_report is fix_report


class TestReplacedFiles:
    """`check --fix` records a tracked file that `add` does not process."""

    @pytest.fixture
    def catalog(self, tmp_path: Path) -> Path:
        from tests.memory_remote import record_local_bytes

        _init_catalog(tmp_path)
        roads = tmp_path / "roads"
        roads.mkdir()
        roles = {"thumb.png": "thumbnail", "a.geojson": "source"}
        assets = {name: {"href": f"./{name}", "roles": [role]} for name, role in roles.items()}
        (roads / "collection.json").write_text(json.dumps({"id": "roads", "assets": assets}))
        for name in assets:
            (roads / name).write_text(f"old {name}")
        version = {
            "version": "1.0.0",
            "created": "2026-01-01T00:00:00Z",
            "breaking": False,
            "changes": [],
            "assets": {
                name: {"href": f"roads/{name}", "sha256": "", "size_bytes": 0} for name in assets
            },
        }
        (roads / "versions.json").write_text(
            json.dumps({"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]})
        )
        record_local_bytes(tmp_path, "roads")
        return tmp_path

    @pytest.mark.unit
    @pytest.mark.parametrize("dry_run", [False, True])
    def test_new_thumbnail_is_recorded_and_changed_source_is_not(
        self, catalog: Path, dry_run: bool
    ) -> None:
        """Only `add` converts a changed source again, so its old record must stay."""
        from portolan_cli.sync.drift import drifted_assets
        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run
        from portolan_core.run_state import RunState

        for name in ("thumb.png", "a.geojson"):
            (catalog / "roads" / name).write_text(f"new {name}")
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=dry_run)

        assert [result.file_path.name for result in results] == ["thumb.png"]
        versions = json.loads((catalog / "roads" / "versions.json").read_text())["versions"]
        assert len(versions) == (1 if dry_run else 2)
        drifted = drifted_assets(
            catalog,
            "roads",
            {asset["href"]: asset for asset in versions[-1]["assets"].values()},
            RunState.open(catalog),
        )
        assert drifted == ["roads/a.geojson", *(["roads/thumb.png"] if dry_run else [])]

    @pytest.mark.unit
    @pytest.mark.parametrize("dry_run", [False, True])
    @pytest.mark.parametrize("shared", [False, True])
    def test_outer_collection_records_only_its_exact_local_replacement(
        self, catalog: Path, dry_run: bool, shared: bool
    ) -> None:
        from hashlib import sha256

        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        outer = catalog / "roads"
        inner = outer / "nested"
        inner.mkdir()
        (inner / "collection.json").write_text(json.dumps({"id": "nested"}))
        path = inner / "book.xlsx"
        path.write_bytes(b"new book")
        versions_path = outer / "versions.json"
        manifest = json.loads(versions_path.read_text())
        key = "nested/book.xlsx"
        old_digest = sha256(b"old").hexdigest()
        manifest["versions"][-1]["assets"][key] = {
            "href": "roads/nested/book.xlsx",
            "sha256": old_digest,
            "size_bytes": 3,
        }
        versions_path.write_text(json.dumps(manifest))
        owners = [(versions_path, key)]
        inner_versions = inner / "versions.json"
        if shared:
            manifest["versions"][-1]["assets"] = {
                path.name: manifest["versions"][-1]["assets"][key]
            }
            inner_versions.write_text(json.dumps(manifest))
            owners.append((inner_versions, path.name))
        before = {manifest_path: manifest_path.read_bytes() for manifest_path, _ in owners}
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=dry_run, scope=path)
        assert [(result.file_path, result.success) for result in results] == [(path, True)] * len(
            owners
        )
        for manifest_path, asset_key in owners:
            if dry_run:
                assert manifest_path.read_bytes() == before[manifest_path]
            else:
                record = json.loads(manifest_path.read_text())["versions"][-1]["assets"][asset_key]
                assert record["sha256"] == sha256(path.read_bytes()).hexdigest()
                assert record["size_bytes"] == path.stat().st_size
        assert inner_versions.exists() is shared

    @pytest.mark.unit
    @pytest.mark.parametrize("dry_run", [False, True])
    @pytest.mark.parametrize("document_name", ["catalog.json", "collection.json"])
    def test_replaced_companion_of_a_versioned_organizing_catalog(
        self, catalog: Path, dry_run: bool, document_name: str
    ) -> None:
        from hashlib import sha256

        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        outer = catalog / "roads"
        organizer = outer / "year"
        organizer.mkdir()
        (organizer / document_name).write_text(json.dumps({"type": "Catalog", "id": "year"}))
        path = organizer / "book.xlsx"
        path.write_bytes(b"new book")
        outer_versions = outer / "versions.json"
        outer_before = outer_versions.read_bytes()
        manifest = json.loads(outer_before)
        manifest["versions"][-1]["assets"] = {
            path.name: {
                "href": "roads/year/book.xlsx",
                "sha256": sha256(b"old").hexdigest(),
                "size_bytes": 3,
            }
        }
        versions_path = organizer / "versions.json"
        versions_path.write_text(json.dumps(manifest))
        before = versions_path.read_bytes()
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=dry_run, scope=path)
        assert [(result.file_path, result.success) for result in results] == [(path, True)]
        if dry_run:
            assert versions_path.read_bytes() == before
        else:
            record = json.loads(versions_path.read_text())["versions"][-1]["assets"][path.name]
            assert record["sha256"] == sha256(path.read_bytes()).hexdigest()
            assert record["size_bytes"] == path.stat().st_size
        assert outer_versions.read_bytes() == outer_before

    @pytest.mark.unit
    @pytest.mark.parametrize("dry_run", [False, True])
    @pytest.mark.parametrize("kind", ["foreign", "wrong-key", "alias"])
    def test_non_owned_replacement_is_never_reported_as_updated(
        self, catalog: Path, dry_run: bool, kind: str
    ) -> None:
        from hashlib import sha256

        from portolan_cli.metadata.fix import FixAction
        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        outer = catalog / "roads"
        target = outer / "book.xlsx"
        if kind == "foreign":
            target = catalog / "other" / "book.xlsx"
            target.parent.mkdir()
            (target.parent / "collection.json").write_text(json.dumps({"id": "other"}))
        target.write_bytes(b"new book")
        path = target
        if kind == "alias":
            path = outer / "alias.xlsx"
            path.symlink_to(target)
        key = "wrong.xlsx" if kind == "wrong-key" else path.name
        versions_path = outer / "versions.json"
        manifest = json.loads(versions_path.read_text())
        manifest["versions"][-1]["assets"][key] = {
            "href": path.relative_to(catalog).as_posix(),
            "sha256": sha256(b"old").hexdigest(),
            "size_bytes": 3,
        }
        versions_path.write_text(json.dumps(manifest))
        before = versions_path.read_bytes()
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=dry_run)
        assert not any(result.action == FixAction.UPDATED for result in results)
        assert versions_path.read_bytes() == before

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("scope", "recorded"),
        [("", ["other", "roads"]), ("roads", ["roads"]), ("roads/thumb.png", ["roads"])],
    )
    def test_only_files_in_the_checked_path_are_recorded(
        self, catalog: Path, scope: str, recorded: list[str]
    ) -> None:
        import shutil

        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        manifest = (catalog / "roads" / "versions.json").read_text()
        shutil.copytree(catalog / "roads", catalog / "other")
        (catalog / "other" / "versions.json").write_text(manifest.replace("roads/", "other/"))
        for name in ("roads", "other"):
            (catalog / name / "thumb.png").write_text("new")
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=False, scope=catalog / scope)
        assert sorted(result.file_path.parent.name for result in results) == recorded

    @pytest.mark.unit
    def test_unchanged_files_make_no_version(self, catalog: Path) -> None:
        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        before = (catalog / "roads" / "versions.json").read_bytes()
        with owned_run(catalog) as state:
            assert record_replaced_files(state, dry_run=False) == []
        assert (catalog / "roads" / "versions.json").read_bytes() == before

    @pytest.mark.unit
    def test_companion_metadata_is_recorded_and_a_shapefile_part_is_not(
        self, catalog: Path
    ) -> None:
        """`add` skips an .xml file. It converts a plugin format, and a .shp file with its parts."""
        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        roads = catalog / "roads"
        manifest = json.loads((roads / "versions.json").read_text())
        names = ["iso.xml", "parcels.shp", "parcels.dbf", "parcels.shp.xml", "parcels.thumb.jpg"]
        for name in [*names, "survey.myfmt"]:
            (roads / name).write_text("new")
            manifest["versions"][0]["assets"][name] = {
                "href": f"roads/{name}",
                "sha256": "0" * 64,
                "size_bytes": 3,
            }
        (roads / "versions.json").write_text(json.dumps(manifest))
        plugin_formats = "portolan_cli.plugins.formats.plugin_extensions"
        with (
            patch(plugin_formats, return_value=frozenset({".myfmt"})),
            patch("portolan_cli.derived_assets.plugin_extensions", return_value={".myfmt"}),
            owned_run(catalog) as state,
        ):
            results = record_replaced_files(state, dry_run=False)
        assert [result.file_path.name for result in results] == ["iso.xml", "parcels.thumb.jpg"]

    @pytest.mark.unit
    def test_unreadable_manifest_fails_alone(self, catalog: Path) -> None:
        import shutil

        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        shutil.copytree(catalog / "roads", catalog / "broken")
        (catalog / "broken" / "versions.json").write_text('{"versions": [{}]}')
        (catalog / "roads" / "thumb.png").write_text("new")
        with owned_run(catalog) as state:
            results = record_replaced_files(state, dry_run=False)

        assert [(result.success, result.file_path.parent.name) for result in results] == [
            (False, "broken"),
            (True, "roads"),
        ]
        versions = json.loads((catalog / "roads" / "versions.json").read_text())["versions"]
        assert versions[-1]["changes"] == ["thumb.png"]

    @pytest.mark.unit
    def test_hidden_checkout_is_not_a_collection(self, catalog: Path) -> None:
        import shutil

        from portolan_cli.validation.fixers import record_replaced_files
        from portolan_cli.version_ops import owned_run

        shutil.copytree(catalog / "roads", catalog / ".worktrees" / "x" / "roads")
        (catalog / "roads" / "thumb.png").write_text("new")
        with owned_run(catalog) as state:
            assert len(record_replaced_files(state, dry_run=False)) == 1
        with owned_run(catalog) as state:
            assert record_replaced_files(state, dry_run=False) == []
