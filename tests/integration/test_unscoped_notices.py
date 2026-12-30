"""Commands that reach the emitting modules print their notices."""

from __future__ import annotations

import shutil
import sys
from typing import TYPE_CHECKING

import pytest
from click.testing import CliRunner

from portolan_cli.cli import cli

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration

CORRUPTED = "⚠ Catalog versions.json is corrupted: "


def test_the_check_step_of_sync_reports_each_conversion_notice(tmp_path: Path) -> None:
    """The sidecar notice of the conversion reaches the report of sync."""
    import geopandas
    from shapely.geometry import Point

    from portolan_cli.sync.core import _step_check

    shp = tmp_path / "roads.shp"
    frame = geopandas.GeoDataFrame(
        {"name": ["Zürich"]}, geometry=[Point(8.5, 47.4)], crs="EPSG:4326"
    )
    frame.to_file(shp, encoding="latin1")
    shp.with_suffix(".cpg").unlink(missing_ok=True)
    lines: list[tuple[str, str]] = []

    _step_check(tmp_path, fix=True, dry_run=False, report=lambda lv, t: lines.append((lv, t)))

    assert lines[:3] == [
        ("info", "Checking cloud-native status..."),
        ("info", "Encoding sidecar roads.cpg written: DBF records are not valid UTF-8"),
        ("success", "Converted 1 file(s) to cloud-native format"),
    ]


@pytest.fixture
def mirrored(conformant_catalog: Path, valid_rgb_cog: Path) -> Path:
    """A catalog with two raster items, an items.parquet mirror, and a corrupted index."""
    root = conformant_catalog
    (root / "imagery" / "scene").mkdir(parents=True)
    shutil.copy(valid_rgb_cog, root / "imagery" / "scene" / "scene.tif")
    # rm refreshes the mirror only while the collection keeps an item.
    (root / "imagery" / "other").mkdir()
    shutil.copy(valid_rgb_cog, root / "imagery" / "other" / "other.tif")
    result = CliRunner().invoke(
        cli, ["add", "--stac-geoparquet", "--portolan-dir", str(root), str(root)]
    )
    assert result.exit_code == 0, result.output
    assert (root / "imagery" / "items.parquet").exists()
    (root / "versions.json").write_text("{not json")
    return root


def test_stac_geoparquet_warns_about_a_corrupted_index_under_quiet(mirrored: Path) -> None:
    result = CliRunner().invoke(
        cli, ["--quiet", "stac-geoparquet", "-c", "imagery", "--catalog", str(mirrored)]
    )

    assert [line for line in result.stderr.splitlines() if line.startswith(CORRUPTED)] == [
        (
            f"{CORRUPTED}Expecting property name enclosed in double quotes: line 1 column 2 "
            f"(char 1). File: {mirrored / 'versions.json'}. Fix manually or delete to reinitialize."
        )
    ]


def test_rm_warns_about_a_corrupted_index_under_quiet(mirrored: Path) -> None:
    target = mirrored / "imagery" / "scene" / "scene.tif"
    result = CliRunner().invoke(
        cli, ["--quiet", "rm", "--force", "--portolan-dir", str(mirrored), str(target)]
    )

    assert [line for line in result.stderr.splitlines() if line.startswith(CORRUPTED)] == [
        (
            f"{CORRUPTED}Expecting property name enclosed in double quotes: line 1 column 2 "
            f"(char 1). File: {mirrored / 'versions.json'}. Fix manually or delete to reinitialize."
        )
    ]


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="geoparquet-io segfaults on malformed input on Windows (upstream bug)",
)
def test_sync_check_reports_what_the_conversion_did(tmp_path: Path) -> None:
    """A dry run and a failed conversion do not read as a converted file."""
    from portolan_cli.sync.core import _step_check

    (tmp_path / "roads.geojson").write_text('{"type": "FeatureCollection", "features": [{]}')

    def check(dry_run: bool) -> list[tuple[str, str]]:
        lines: list[tuple[str, str]] = []
        _step_check(tmp_path, True, dry_run, report=lambda lv, t: lines.append((lv, t)))
        return lines[1:]

    assert check(dry_run=True) == [
        ("info", "[DRY RUN] Would convert 1 file(s) to cloud-native format")
    ]
    failed = check(dry_run=False)
    assert [level for level, _ in failed] == ["error"]
    assert "Cannot convert" in failed[0][1]
    assert "roads.geojson" in failed[0][1]


def test_sync_check_makes_no_version_when_a_repair_failed(
    mirrored: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from portolan_cli.convert import ConversionStatus
    from portolan_cli.sync.core import _step_check

    scene = mirrored / "imagery" / "scene" / "scene.tif"
    converted = SimpleNamespace(status=ConversionStatus.SUCCESS, source=scene, output=scene)
    report = SimpleNamespace(conversion_report=SimpleNamespace(results=[converted]))
    monkeypatch.setattr("portolan_cli.sync.core.check_directory", lambda *_a, **_k: report)
    failed = SimpleNamespace(success=False, file_path=scene, message="cannot write")
    monkeypatch.setattr(
        "portolan_cli.validation.fixers.repair_written_items", lambda *_a, **_k: [failed]
    )
    (mirrored / "versions.json").write_text('{"collections": {}}')
    versions = mirrored / "imagery" / "versions.json"
    before = versions.read_bytes()

    _, error = _step_check(mirrored, True, False)

    assert error is not None
    assert "cannot write" in error
    assert versions.read_bytes() == before
