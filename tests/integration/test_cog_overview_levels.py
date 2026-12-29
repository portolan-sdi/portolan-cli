"""Every COG writer builds overviews until the coarsest one fits in one tile."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import numpy as np
import pytest
import rasterio
from hypothesis import example, given
from hypothesis import strategies as st
from rasterio.dtypes import check_dtype
from rasterio.transform import from_origin

from portolan_cli.conversion_config import CogSettings, overview_levels
from portolan_cli.convert import write_cog

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration

HALF_FLOAT = pytest.param(
    "float16",
    marks=pytest.mark.skipif(not check_dtype("float16"), reason="rasterio 1.4 has no float16"),
)
SIZES = [(512, 512), (513, 512), (720, 360), (1023, 10), (1025, 1025), (1025, 1), (360, 2049)]


@pytest.fixture
def warned(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The messages that ``add`` prints while it prepares a raster."""
    messages: list[str] = []
    monkeypatch.setattr(
        "portolan_cli.preparation.emit", lambda _level, message: messages.append(message)
    )
    return messages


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


def test_add_keeps_a_lossy_striped_raster(tmp_path: Path, warned: list[str]) -> None:
    from rasterio.shutil import copy

    from portolan_cli.preparation import convert_raster

    source = _raster(tmp_path / "src" / "a.tif", 720, 360)
    striped = tmp_path / "grid" / "a.tif"
    striped.parent.mkdir()
    copy(str(source), str(striped), driver="GTiff", compress="JPEG")
    before = striped.read_bytes()

    convert_raster(striped, striped.parent, tmp_path)

    assert striped.read_bytes() == before
    assert any("PTL-DAT-011" in warning for warning in warned)


@pytest.mark.parametrize("codec", ["JPEG", "WEBP", "LERC"])
@pytest.mark.parametrize("dtype", ["uint8", "float32"])
def test_add_keeps_each_pixel_of_a_lossless_striped_raster(
    tmp_path: Path, codec: str, dtype: str
) -> None:
    """The configured codec can lose pixels, or reject the data type."""
    from portolan_cli.preparation import convert_raster

    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text(
        f"conversion:\n  cog:\n    compression: {codec}\n    quality: 50\n", encoding="utf-8"
    )
    raster = tmp_path / "grid" / "a.tif"
    raster.parent.mkdir()
    pixels = np.random.default_rng(0).integers(0, 255, (1, 3000, 400)).astype(dtype)
    with rasterio.open(
        raster, "w", driver="GTiff", width=400, height=3000, count=1, dtype=dtype,
        crs="EPSG:32618", transform=from_origin(5e5, 4.4e6, 1, 1),
    ) as dst:  # fmt: skip
        dst.write(pixels)

    convert_raster(raster, raster.parent, tmp_path)

    with rasterio.open(raster) as src:
        assert np.array_equal(src.read(), pixels)
        assert src.overviews(1) == [2, 4, 8]


@pytest.mark.parametrize("dtype", ["uint8", HALF_FLOAT, "complex64", "complex_int16"])
@pytest.mark.parametrize(
    ("codec", "width"), [("DEFLATE", 400), ("RAW", 400), ("PACKBITS", 400), ("DEFLATE", 1500)]
)
def test_add_converts_a_striped_raster_that_takes_no_predictor(
    tmp_path: Path, codec: str, width: int, dtype: str
) -> None:
    """GDAL rejects PREDICTOR 2 for one-bit samples and 3 for half-float and complex ones."""
    from portolan_cli.preparation import convert_raster

    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text(
        f"conversion:\n  cog:\n    compression: {codec}\n", encoding="utf-8"
    )
    raster = tmp_path / "mask.tif"
    options = {"nbits": 1} if dtype == "uint8" else {}
    pixels = np.random.default_rng(0).integers(0, 2, (1, 1500, width))
    with rasterio.open(
        raster, "w", driver="GTiff", width=width, height=1500, count=1, dtype=dtype, **options
    ) as dst:
        dst.write(pixels.astype("complex64" if dtype == "complex_int16" else dtype))

    convert_raster(raster, tmp_path, tmp_path)

    with rasterio.open(raster) as src:
        assert np.array_equal(src.read(), pixels)
        assert src.overviews(1) == [2, 4]
        expected = {"RAW": None, "DEFLATE": "deflate", "PACKBITS": "packbits"}[codec]
        assert src.profile.get("compress") == expected


def test_add_names_the_cure_for_a_tiled_cog_without_overviews(
    tmp_path: Path, warned: list[str]
) -> None:
    from rasterio.shutil import copy

    from portolan_cli.preparation import convert_raster

    source = _raster(tmp_path / "src" / "a.tif", 720, 360)
    (tmp_path / "grid").mkdir()
    for name, overviews in (("bare", "NONE"), ("full", "AUTO")):
        cog = tmp_path / "grid" / f"{name}.tif"
        copy(str(source), str(cog), driver="COG", blocksize=512, overviews=overviews)
        convert_raster(cog, cog.parent, tmp_path)

    [warning] = [text for text in warned if "PTL-DAT-011" in text]
    assert "bare.tif" in warning
    assert "check --fix" in warning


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
