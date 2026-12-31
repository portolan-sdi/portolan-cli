"""Integration tests for adding multi-layer files (GeoPackage, FileGDB)."""

from __future__ import annotations

import shutil
import sys
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner

from portolan_cli.cli import cli

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures" / "multilayer"


def _assert_add_refused_before_writes(
    runner: CliRunner, root: Path, source: Path, message: str
) -> None:
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    result = runner.invoke(cli, ["add", "--portolan-dir", str(root), str(source)])
    assert result.exit_code == 1
    assert message in result.output
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


@pytest.fixture
def runner() -> CliRunner:
    """Create a CLI test runner."""
    return CliRunner()


@pytest.fixture
def initialized_catalog(tmp_path: Path) -> Path:
    """Create an initialized Portolan catalog using CLI."""
    result = CliRunner().invoke(cli, ["init", str(tmp_path), "--auto", "--license", "CC-BY-4.0"])
    assert result.exit_code == 0, f"Init failed: {result.output}"
    return tmp_path


@pytest.mark.skipif(
    sys.platform == "darwin",
    reason=(
        "geoparquet-io aborts on multilayer conversion on macOS, in "
        "read_spatial_to_arrow (upstream bug)"
    ),
)
class TestAddMultilayerIntegration:
    """Integration tests for adding multi-layer files."""

    @pytest.mark.integration
    def test_a_multilayer_item_collision_refuses_before_conversion(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        directory = initialized_catalog / "geodata" / "state=01"
        directory.mkdir(parents=True)
        source = directory / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", source)
        provider = directory / "state=01.json"
        provider.write_text('{"provider": "keep"}', "utf-8")
        _assert_add_refused_before_writes(runner, initialized_catalog, source, "state=01.json")

    @pytest.mark.integration
    def test_version_key_conflict_refuses_all_layers_before_conversion(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        from datetime import UTC, datetime

        from portolan_core.versions import (
            SPEC_VERSION,
            Asset,
            Version,
            VersionsFile,
            write_versions,
        )

        directory = initialized_catalog / "geodata"
        directory.mkdir()
        source = directory / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", source)
        key = "multilayer_polygons.parquet"
        version = Version(
            version="1.0.0",
            created=datetime.now(UTC),
            breaking=False,
            assets={key: Asset(sha256="0" * 64, size_bytes=4, href="geodata/publisher.parquet")},
            changes=[key],
        )
        write_versions(
            directory / "versions.json",
            VersionsFile(
                spec_version=SPEC_VERSION,
                current_version="1.0.0",
                versions=[version],
            ),
        )
        _assert_add_refused_before_writes(runner, initialized_catalog, source, "publisher.parquet")

    @pytest.mark.integration
    def test_a_layer_whose_asset_key_collides_is_a_skip(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        """A layer that two files claim one key for failed with a generic error.

        A single-file add reports the same collision as a skip.
        """
        collection_dir = initialized_catalog / "geodata"
        collection_dir.mkdir()
        gpkg_file = collection_dir / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_file)
        (collection_dir / "multilayer_points.pmtiles").write_bytes(b"tiles")
        (collection_dir / "multilayer_points-tiles").write_bytes(b"notes")

        result = runner.invoke(
            cli,
            ["add", "--portolan-dir", str(initialized_catalog), str(gpkg_file)],
            catch_exceptions=False,
        )

        assert result.exit_code == 0, result.output
        assert (
            "Skipping multilayer_points.parquet: Collection 'geodata': asset key "
            "'multilayer_points-tiles' already holds 'multilayer_points.pmtiles'. Adding "
            "'multilayer_points-tiles' under the same key would remove that asset. Remove "
            "one of the two files from the collection, or rename it."
        ) in " ".join(result.output.split())
        assert not (collection_dir / "multilayer_points.parquet").exists()

    @pytest.mark.integration
    @pytest.mark.parametrize("existed", [False, True], ids=["new", "existing"])
    def test_a_layer_whose_bbox_fails_leaves_no_new_output(
        self,
        runner: CliRunner,
        initialized_catalog: Path,
        monkeypatch: pytest.MonkeyPatch,
        existed: bool,
    ) -> None:
        from portolan_cli import preparation
        from portolan_core.errors import CRSTransformError

        collection_dir = initialized_catalog / "geodata"
        collection_dir.mkdir()
        gpkg_file = collection_dir / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_file)
        lines = collection_dir / "multilayer_lines.parquet"
        if existed:
            # An earlier run of this source wrote the layer file.
            runner.invoke(cli, ["add", "--portolan-dir", str(initialized_catalog), str(gpkg_file)])
            assert lines.exists()
        measured = preparation.wgs84_bbox

        def fail_lines(metadata: Any, data_path: Path | None = None) -> list[float]:
            if data_path is not None and data_path.name == lines.name:
                raise CRSTransformError("EPSG:999999", "crs not found")
            return measured(metadata, data_path)

        monkeypatch.setattr(preparation, "wgs84_bbox", fail_lines)

        runner.invoke(
            cli,
            ["add", "--force", "--portolan-dir", str(initialized_catalog), str(gpkg_file)],
            catch_exceptions=False,
        )

        assert lines.exists() is existed
        assert (collection_dir / "multilayer_points.parquet").exists()

    @pytest.mark.integration
    def test_add_geopackage_converts_all_layers(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        """Adding a multi-layer GeoPackage converts each layer to separate parquet."""
        # Set up: copy multilayer fixture to catalog
        collection_dir = initialized_catalog / "geodata"
        collection_dir.mkdir()
        gpkg_file = collection_dir / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_file)

        # Act
        result = runner.invoke(
            cli,
            ["add", "--portolan-dir", str(initialized_catalog), str(gpkg_file)],
            catch_exceptions=False,
        )

        # Assert - command succeeded
        assert result.exit_code == 0, f"Add failed: {result.output}"

        # Verify all 3 layers were converted
        expected_parquets = {
            "multilayer_points.parquet",
            "multilayer_lines.parquet",
            "multilayer_polygons.parquet",
        }
        actual_parquets = {f.name for f in collection_dir.glob("*.parquet")}

        assert expected_parquets.issubset(actual_parquets), (
            f"Expected {expected_parquets}, got {actual_parquets}"
        )

    @pytest.mark.integration
    def test_add_filegdb_converts_all_layers(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        """Adding a multi-layer FileGDB converts each layer to separate parquet."""
        # Set up: copy FileGDB fixture to catalog
        # Using multilayer.gdb generated from multilayer.gpkg (3 points, 2 lines, 2 polygons)
        collection_dir = initialized_catalog / "geodata"
        collection_dir.mkdir()
        gdb_dir = collection_dir / "multilayer.gdb"
        shutil.copytree(FIXTURES_DIR / "multilayer.gdb", gdb_dir)

        # Act
        result = runner.invoke(
            cli,
            ["add", "--portolan-dir", str(initialized_catalog), str(gdb_dir)],
            catch_exceptions=False,
        )

        # Assert - command succeeded
        assert result.exit_code == 0, f"Add failed: {result.output}"

        # Verify all 3 layers were converted
        expected_parquets = {
            "multilayer_points.parquet",
            "multilayer_lines.parquet",
            "multilayer_polygons.parquet",
        }
        actual_parquets = {f.name for f in collection_dir.glob("*.parquet")}

        assert expected_parquets.issubset(actual_parquets), (
            f"Expected {expected_parquets}, got {actual_parquets}"
        )

    @pytest.mark.integration
    def test_add_multilayer_creates_stac_structure(
        self, runner: CliRunner, initialized_catalog: Path
    ) -> None:
        """Adding a multi-layer file creates proper STAC collection structure."""
        # Set up
        collection_dir = initialized_catalog / "layers"
        collection_dir.mkdir()
        gpkg_file = collection_dir / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_file)

        # Act
        result = runner.invoke(
            cli,
            ["add", "--portolan-dir", str(initialized_catalog), str(gpkg_file)],
            catch_exceptions=False,
        )

        # Assert
        assert result.exit_code == 0, f"Add failed: {result.output}"

        # Verify STAC structure
        assert (collection_dir / "collection.json").exists(), "collection.json not created"
        assert (collection_dir / "versions.json").exists(), "versions.json not created"


@pytest.mark.skipif(
    sys.platform == "darwin",
    reason=(
        "geoparquet-io aborts on multilayer conversion on macOS, in "
        "read_spatial_to_arrow (upstream bug)"
    ),
)
class TestTheProvenanceHashGoesThroughTheRun:
    """Each layer output records the hash of the GeoPackage. The run hashes it once."""

    @pytest.mark.integration
    def test_a_geopackage_of_three_layers_is_hashed_once(self, initialized_catalog: Path) -> None:
        from portolan_cli.convert import convert_multilayer_file
        from portolan_core import trace
        from portolan_core.run_state import RunState

        collection_dir = initialized_catalog / "geodata"
        collection_dir.mkdir()
        gpkg_file = collection_dir / "multilayer.gpkg"
        shutil.copy(FIXTURES_DIR / "multilayer.gpkg", gpkg_file)
        state = RunState.open(initialized_catalog)

        with trace.tracing():
            results = convert_multilayer_file(gpkg_file, collection_dir, state=state)
            # The asset scan of the add hashes the GeoPackage through the same memo.
            state.checksum(gpkg_file)
            hashed = trace.counters()["checksum.files"]

        assert [r.success for r in results] == [True, True, True]
        assert hashed == 1
