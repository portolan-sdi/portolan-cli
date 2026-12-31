"""The repair of the file facts that an earlier release recorded wrongly."""

from __future__ import annotations

import json
import math
import tempfile
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import rasterio
from hypothesis import given
from hypothesis import strategies as st
from rasterio.transform import Affine

from portolan_cli.metadata.cog import COGMetadata, extract_cog_metadata
from portolan_cli.stac import projection_properties
from portolan_cli.validation import fixers
from portolan_cli.validation.fixers import repair_header_facts

pytestmark = pytest.mark.unit

NODATA = st.none() | st.sampled_from([math.nan, math.inf, -math.inf, 0.0, -9999.0])
SIZES = st.sampled_from([0.25, 10.0, 30.0])


def _raster(path: Path, transform: Affine, nodata: float | None, bands: int = 1) -> COGMetadata:
    with rasterio.open(
        path, "w", driver="GTiff", width=4, height=3, count=bands, dtype="float32",
        crs="EPSG:32618", transform=transform, nodata=nodata,
    ) as dst:  # fmt: skip
        dst.write(np.ones((bands, 3, 4), dtype="float32"))
    return extract_cog_metadata(path)


def _item(root: Path, properties: dict[str, Any], asset: dict[str, Any]) -> Path:
    path = root / "item.json"
    item = {"type": "Feature", "stac_version": "1.1.0", "id": "a", "properties": properties}
    path.write_text(
        json.dumps(item | {"assets": {"data": {"href": "./a.tif", "roles": ["data"]} | asset}})
    )
    return path


def _right(header: COGMetadata) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    properties = header.to_stac_properties()
    bands = properties.pop("bands")
    grid = {"raster:spatial_resolution": sum(header.resolution) / 2}
    return projection_properties(header) | grid, bands


def _as_written_before(path: Path, header: COGMetadata) -> tuple[dict[str, Any], list[Any]]:
    """The facts as release 0.10.0 recorded them."""
    properties, bands = _right(header)
    with rasterio.open(path) as src:
        properties |= {
            "proj:transform": list(src.transform.to_gdal()),
            "proj:bbox": list(src.bounds),
            "raster:spatial_resolution": (abs(src.transform.a) + abs(src.transform.e)) / 2,
        }
    old_bands = [
        band | ({"nodata": None} if isinstance(band.get("nodata"), str) else {}) for band in bands
    ]
    return properties, old_bands


@given(
    angle=st.sampled_from([0.0, 30.0, 45.0, 90.0, 200.0]) | st.floats(0.0, 360.0),
    width=SIZES,
    height=SIZES,
    flip=st.booleans(),
    nodata=NODATA,
    bands=st.integers(1, 3),
)
def test_the_repair_gives_the_facts_of_the_header_and_settles(
    angle: float, width: float, height: float, flip: bool, nodata: float | None, bands: int
) -> None:
    transform = (
        Affine.translation(500_000, 4_400_000)
        * Affine.rotation(angle)
        * Affine.scale(width, height if flip else -height)
    )
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        header = _raster(root / "a.tif", transform, nodata, bands)
        properties, old_bands = _as_written_before(root / "a.tif", header)
        path = _item(root, properties, {"bands": old_bands})
        before = path.read_bytes()

        planned = repair_header_facts(root, True)
        assert path.read_bytes() == before
        assert [r.message for r in repair_header_facts(root, False)] == [r.message for r in planned]

        item = json.loads(path.read_text())
        right, right_bands = _right(header)
        assert item["assets"]["data"]["bands"] == right_bands
        assert item["properties"].keys() == right.keys()
        for name in ("proj:transform", "proj:bbox", "raster:spatial_resolution"):
            assert item["properties"][name] == pytest.approx(right[name], rel=1e-8, abs=1e-8)

        repaired = path.read_bytes()
        assert repair_header_facts(root, False) == []
        assert path.read_bytes() == repaired


@given(size=st.floats(0.1, 100.0), nodata=st.floats(-1e6, 1e6), shift=st.floats(1.0, 1e5))
def test_the_repair_keeps_what_a_person_wrote(size: float, nodata: float, shift: float) -> None:
    rotated = Affine.translation(500_000, 4_400_000) * Affine.rotation(30) * Affine.scale(30, -30)
    if math.isclose(size, 30 * math.cos(math.radians(30)), rel_tol=1e-6):
        size += 1.0
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        header = _raster(root / "a.tif", rotated, math.nan)
        west, south, east, north = header.bbox
        properties = {
            "raster:spatial_resolution": size,
            "proj:bbox": [west, south, east + shift, north],
            "proj:transform": [500_000.0 + shift, 30.0, 0.0, 4_400_000.0, 0.0, -30.0],
            "geoparquet:geometry_type": "Point",
        }
        path = _item(root, properties, {"bands": [{"name": "b1", "nodata": nodata}]})
        before = path.read_bytes()

        assert repair_header_facts(root, False) == []
        assert path.read_bytes() == before


@given(types=st.lists(st.sampled_from(["Point", "LineString", "Polygon"]), max_size=4))
def test_a_list_of_geometry_types_moves_to_its_key_once(types: list[str]) -> None:
    names = sorted(set(types))
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        path = _item(root, {"geoparquet:geometry_type": types}, {"href": "./a.parquet"})

        repair_header_facts(root, False)

        expected: dict[str, Any] = {"geoparquet:geometry_types": names}
        if len(names) < 2:
            expected = {"geoparquet:geometry_type": names[0] if names else []}
        assert json.loads(path.read_text())["properties"] == expected
        assert repair_header_facts(root, False) == []


@pytest.mark.parametrize(
    ("properties", "bands", "reported"),
    [
        ({}, [{"nodata": None}], True),
        ({}, [{"nodata": "nan"}], False),
        ({"raster:spatial_resolution": 25.98}, [], True),
        ({"raster:spatial_resolution": 30, "proj:transform": [30, 0, 5, 0, -30, 9]}, [], False),
        ({"proj:transform": [30, 0, 5, 0, 30, 9], "proj:bbox": [5, 40, 90, 9]}, [], True),
    ],
)
def test_a_missing_raster_is_reported_when_its_facts_can_be_wrong(
    properties: dict[str, Any],
    bands: list[dict[str, Any]],
    reported: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = _item(tmp_path, properties, {"bands": bands})
    before = path.read_bytes()
    warnings: list[str] = []
    monkeypatch.setattr(fixers, "emit", lambda _level, message: warnings.append(message))

    assert repair_header_facts(tmp_path, False) == []

    assert len(warnings) == reported
    assert all("1 item has raster metadata that was not checked" in text for text in warnings)
    assert path.read_bytes() == before
