"""Every COG writer builds overviews until the coarsest one fits in one tile."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import numpy as np
import pytest
import rasterio
from hypothesis import example, given
from hypothesis import strategies as st
from rasterio.transform import from_origin

from portolan_cli.conversion_config import CogSettings, overview_levels
from portolan_cli.convert import write_cog

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration

SIZES = [(512, 512), (513, 512), (720, 360), (1023, 10), (1025, 1025), (1025, 1), (360, 2049)]


def _raster(path: Path, width: int, height: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pixels = np.random.default_rng(0).integers(0, 255, (1, height, width), dtype="uint8")
    with rasterio.open(
        path, "w", driver="GTiff", width=width, height=height, count=1, dtype="uint8",
        crs="EPSG:4326", transform=from_origin(-90, 45, 0.02, 0.02),
    ) as dst:  # fmt: skip
        dst.write(pixels)
    return path


def _overview_sizes(path: Path) -> list[tuple[int, int]]:
    with rasterio.open(path) as src:
        count = len(src.overviews(1))
    sizes = []
    for level in range(count):
        with rasterio.open(path, overview_level=level) as overview:
            sizes.append((overview.width, overview.height))
    return sizes


def _assert_pyramid(path: Path, width: int, height: int) -> None:
    sizes = _overview_sizes(path)
    assert bool(sizes) == (max(width, height) > 512)
    if sizes:
        assert max(sizes[-1]) <= 512


@pytest.mark.parametrize(("width", "height"), SIZES)
@pytest.mark.parametrize("compression", ["DEFLATE", "PACKBITS", "JPEG"])
def test_write_cog_reaches_one_tile(
    tmp_path: Path, width: int, height: int, compression: str
) -> None:
    source = _raster(tmp_path / "src" / "a.tif", width, height)
    output = write_cog(source, tmp_path, CogSettings(compression=compression))
    _assert_pyramid(output, width, height)


@pytest.mark.parametrize(("width", "height"), [(720, 360), (1025, 1025)])
def test_imageserver_tiles_reach_one_tile(tmp_path: Path, width: int, height: int) -> None:
    from portolan_cli.extract.arcgis.imageserver.extractor import _convert_to_cog

    source = _raster(tmp_path / "src" / "a.tif", width, height)
    output = tmp_path / "a.tif"
    asyncio.run(_convert_to_cog(source, output, CogSettings()))
    _assert_pyramid(output, width, height)


def test_added_half_degree_grid_passes_the_overview_rule(tmp_path: Path, run_cli: RunCli) -> None:
    root = tmp_path / "cat"
    run_cli("init", "--auto", str(root), "--license", "CC-BY-4.0")
    raster = _raster(root / "grid" / "a" / "a.tif", 720, 360)
    run_cli("add", str(raster), "--portolan-dir", str(root))

    result = run_cli("check", str(root), "--json", expect=None)

    assert _overview_sizes(raster) == [(360, 180)]
    assert "PTL-DAT-011" not in result.stdout


def test_add_keeps_a_lossy_cog_one_tile_wide(tmp_path: Path) -> None:
    """A second JPEG generation loses pixels, so the file stays byte for byte."""
    from rasterio.shutil import copy

    from portolan_cli.preparation import convert_raster

    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text(
        "conversion:\n  cog:\n    compression: JPEG\n"
    )
    source = _raster(tmp_path / "src" / "a.tif", 512, 2000)
    cog = tmp_path / "grid" / "a.tif"
    cog.parent.mkdir()
    copy(str(source), str(cog), driver="COG", compress="JPEG", blocksize=512, overviews="NONE")
    before = cog.read_bytes()

    convert_raster(cog, cog.parent, tmp_path)

    assert cog.read_bytes() == before


def test_add_keeps_a_lossy_striped_raster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from rasterio.shutil import copy

    from portolan_cli import preparation

    warnings: list[str] = []
    monkeypatch.setattr(preparation, "emit", lambda _level, message: warnings.append(message))
    source = _raster(tmp_path / "src" / "a.tif", 720, 360)
    striped = tmp_path / "grid" / "a.tif"
    striped.parent.mkdir()
    copy(str(source), str(striped), driver="GTiff", compress="JPEG")
    before = striped.read_bytes()

    preparation.convert_raster(striped, striped.parent, tmp_path)

    assert striped.read_bytes() == before
    assert any("PTL-DAT-011" in warning for warning in warnings)


@given(
    width=st.integers(1, 200_000),
    height=st.integers(1, 200_000),
    tile=st.sampled_from([128, 256, 512]),
)
@example(width=1025, height=1025, tile=512)
@example(width=513, height=1, tile=512)
def test_the_last_level_is_the_first_that_fits(width: int, height: int, tile: int) -> None:
    levels = overview_levels(width, height, tile)
    longest = max(width, height)

    assert -(-longest // 2**levels) <= tile
    assert levels == 0 or -(-longest // 2 ** (levels - 1)) > tile
