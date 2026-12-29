"""The transform, bbox, and resolution that Portolan reads from a raster header."""

from __future__ import annotations

import numpy as np
import pytest
import rasterio
from hypothesis import example, given
from hypothesis import strategies as st
from rasterio.io import MemoryFile
from rasterio.transform import Affine

from portolan_cli.metadata.cog import COGMetadata, cog_metadata_of

pytestmark = pytest.mark.unit


def _metadata(transform: Affine) -> COGMetadata:
    with MemoryFile() as memory:
        with memory.open(
            driver="GTiff", width=7, height=3, count=1, dtype="uint8",
            crs="EPSG:32618", transform=transform,
        ) as dst:  # fmt: skip
            dst.write(np.ones((1, 3, 7), "uint8"))
        with rasterio.open(memory.name) as src:
            return cog_metadata_of(src)


@given(
    x=st.floats(-1e6, 1e6),
    y=st.floats(-1e6, 1e6),
    width=st.floats(0.5, 1e3),
    height=st.floats(0.5, 1e3),
    x_sign=st.sampled_from([1, -1]),
    y_sign=st.sampled_from([1, -1]),
    angle=st.floats(-180, 180),
)
@example(x=5e5, y=4.4e6, width=30.0, height=30.0, x_sign=1, y_sign=1, angle=0.0)
@example(x=5e5, y=4.4e6, width=30.0, height=20.0, x_sign=1, y_sign=-1, angle=90.0)
def test_the_transform_places_each_corner_in_the_bbox(
    x: float, y: float, width: float, height: float, x_sign: int, y_sign: int, angle: float
) -> None:
    """The projection extension maps (column, row, 1) through the six numbers in row order."""
    placed = Affine.translation(x, y) * Affine.rotation(angle)
    metadata = _metadata(placed * Affine.scale(x_sign * width, y_sign * height))

    assert metadata.transform is not None
    a, b, c, d, e, f = metadata.transform
    corners = [(a * i + b * j + c, d * i + e * j + f) for i in (0, 7) for j in (0, 3)]
    xs, ys = zip(*corners, strict=True)
    assert metadata.bbox == pytest.approx((min(xs), min(ys), max(xs), max(ys)), abs=1e-3)
    assert metadata.resolution == pytest.approx((width, height), rel=1e-6)
