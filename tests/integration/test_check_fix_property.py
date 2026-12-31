"""``check --fix`` writes only what ``add`` writes today, and it settles after one run."""

from __future__ import annotations

import json
import math
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypeVar

import geopandas
import numpy as np
import pytest
import rasterio
from click.testing import CliRunner
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from pyproj import CRS
from rasterio.transform import Affine, array_bounds
from rasterio.warp import transform_bounds
from shapely.geometry import box

from portolan_cli.cli import cli
from portolan_cli.metadata.cog import extract_cog_metadata
from portolan_cli.metadata.update import extract_raster_bands
from portolan_cli.raster_assets import GRID_FIELDS
from portolan_core.bbox import bbox_geometry

pytestmark = pytest.mark.integration

LAEA = CRS("+proj=laea +lat_0=40 +lon_0=-75 +datum=WGS84").to_wkt()
#: The CRS, transform, and shape of each raster. A raster without a CRS counts pixels.
GRIDS: dict[str, tuple[str | None, Affine, tuple[int, int]]] = {
    "utm": ("EPSG:32618", Affine(30, 0, 500_000, 0, -30, 4_400_000), (12, 16)),
    "rotated": (
        "EPSG:32618",
        Affine.translation(510_000, 4_400_000) * Affine.rotation(30) * Affine.scale(30, -30),
        (12, 16),
    ),
    "a little east": ("EPSG:4326", Affine(0.01, 0, -69.9995, 0, -0.01, 45), (20, 8)),
    "degrees": ("EPSG:4326", Affine(0.01, 0, -70, 0, -0.01, 45), (20, 8)),
    "whole turn": ("EPSG:4269", Affine(10, 0, 0, 0, -10, 40), (8, 36)),
    "no code": (LAEA, Affine(100, 0, 2_000, 0, -100, 4_000), (9, 7)),
    "no crs": (None, Affine(1, 0, 0, 0, -1, 60), (60, 80)),
}
#: Values that a person can write on an item. None of them is in a header above.
HAND_WRITTEN = {
    "proj:code": "EPSG:2272",
    "proj:shape": [1, 1],
    "raster:spatial_resolution": 12.5,
    "proj:transform": [7.0, 0.0, 1.0, 0.0, -7.0, 2.0],
    "title": "A title from a person",
}
#: A share of the profile, because each example runs the CLI four times: 50 at night, 15 in CI.
EXAMPLES = max(15, settings().max_examples // 10)
Check = TypeVar("Check", bound=Callable[..., None])
MY_BBOX = [1.0, 2.0, 3.0, 4.0]


def _run(*args: str) -> None:
    result = CliRunner().invoke(cli, list(args))
    # A scratch catalog has no provider, so its check ends with a finding.
    may_fail = args[0] == "check" and isinstance(result.exception, SystemExit)
    assert result.exit_code == 0 or may_fail, result.output


def _raster(path: Path, name: str) -> None:
    crs, transform, (height, width) = GRIDS[name]
    with rasterio.open(
        path, "w", driver="GTiff", width=width, height=height, count=1, dtype="float32",
        crs=crs, transform=transform, nodata=math.nan,
    ) as dst:  # fmt: skip
        dst.write(np.arange(width * height, dtype="float32").reshape(1, height, width))


def _json(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _polygon(bbox: list[float]) -> dict[str, Any]:
    """The clockwise box that older releases drew."""
    west, south, east, north = bbox
    ring = [[west, south], [west, north], [east, north], [east, south], [west, south]]
    return {"type": "Polygon", "coordinates": [ring]}


def _as_an_older_release(item: dict[str, Any], first: str, scene: Path) -> None:
    """The facts as release 0.10.0 wrote them, for an item that describes the raster ``first``."""
    crs, transform, shape = GRIDS[first]
    properties = item["properties"]
    header = extract_cog_metadata(scene / "d0.tif")
    if crs is not None:
        # GDAL gives the bbox here, so that the expected value does not come from the code under test.
        bounds = array_bounds(*shape, transform)
        item["bbox"] = list(transform_bounds(crs, "EPSG:4326", *bounds))
        item["geometry"] = _polygon(item["bbox"])
    for asset in item["assets"].values():
        for field in GRID_FIELDS:
            asset.pop(field, None)
        for band in asset.get("bands", []):
            band["nodata"] = None
    if "proj:transform" in properties:
        properties["proj:transform"] = list(transform.to_gdal())
    if "raster:spatial_resolution" in properties:
        properties["raster:spatial_resolution"] = (abs(transform.a) + abs(transform.e)) / 2
    if crs == LAEA and properties.pop("proj:projjson", None):
        # The item describes the vector file when it has another CRS.
        properties["proj:code"] = header.crs
    if first == "whole turn":
        item["bbox"] = [0.0, -40.0, 0.0, 40.0]
        item["geometry"] = _polygon(item["bbox"])


def _agrees(value: object, other: object) -> bool:
    if isinstance(value, list) and isinstance(other, list):
        return len(value) == len(other) and all(map(_agrees, value, other))
    if isinstance(value, dict) and isinstance(other, dict):
        return value.keys() == other.keys() and all(_agrees(value[k], other[k]) for k in value)
    if isinstance(value, (int, float)) and isinstance(other, (int, float)):
        return math.isclose(value, other, rel_tol=1e-8, abs_tol=1e-8)
    return value == other


def _holds(outer: list[float], inner: list[float]) -> bool:
    (west, south, east, north), slack = outer, 1e-6
    is_low = west <= inner[0] + slack and south <= inner[1] + slack
    return is_low and inner[2] <= east + slack and inner[3] <= north + slack


def _facts(item: dict[str, Any]) -> dict[str, Any]:
    """Each value of an item that the repair can change, by its place."""
    facts: dict[str, Any] = {name: item[name] for name in ("bbox", "geometry")}
    facts |= {f"properties {name}": value for name, value in item["properties"].items()}
    for asset in item["assets"].values():
        facts |= {f"{asset['href']} {name}": value for name, value in asset.items()}
    return facts


def _edit_by_hand(item: dict[str, Any], names: set[str]) -> None:
    item["properties"] |= {name: HAND_WRITTEN[name] for name in names & HAND_WRITTEN.keys()}
    if "bbox" in names:
        item["bbox"] = MY_BBOX
    if "geometry" in names:
        item["geometry"] = {"type": "Point", "coordinates": [1.0, 2.0]}
    if "asset code" in names:
        next(iter(item["assets"].values()))["proj:code"] = "EPSG:2272"


def _move_files(item: dict[str, Any], scene: Path, places: list[str]) -> None:
    """Take each raster that is not "here" away, and give a remote one an absolute href without a network."""
    for index, place in enumerate(places):
        if place != "here":
            (scene / f"d{index}.tif").unlink()
        if place == "remote":
            [asset] = [a for a in item["assets"].values() if a["href"] == f"./d{index}.tif"]
            asset["href"] = f"file:///remote/d{index}.tif"


def _known(data: list[str], **changes: Any) -> Callable[[Check], Check]:
    """An item of an older release that a repair once got wrong. It runs each time."""
    case: dict[str, Any] = {
        "pictures": [], "places": ["here"] * 3, "has_vector": False, "is_old": True,
        "by_hand": set(), "extensions": "kept",
    }  # fmt: skip
    decorate: Callable[[Check], Check] = example(data=data, **(case | changes))
    return decorate


@settings(max_examples=EXAMPLES, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    data=st.lists(st.sampled_from(sorted(GRIDS)), min_size=1, max_size=3),
    pictures=st.lists(st.sampled_from(sorted(GRIDS)), max_size=2),
    places=st.lists(st.sampled_from(["here", "remote", "missing"]), min_size=3, max_size=3),
    has_vector=st.booleans(),
    is_old=st.booleans(),
    by_hand=st.sets(st.sampled_from([*HAND_WRITTEN, "bbox", "geometry", "asset code"])),
    extensions=st.sampled_from(["kept", "null", "missing"]),
)
@_known(["utm"], pictures=["no crs"])
@_known(["utm", "utm"], pictures=["degrees"], extensions="null")
@_known(["utm", "degrees"], by_hand={"proj:code", "raster:spatial_resolution"})
@_known(["degrees", "a little east"])
@_known(["whole turn"])
@_known(["no code", "utm"])
@_known(["utm", "degrees"], has_vector=True)
@_known(["utm", "degrees"], by_hand={"geometry"})
@_known(["degrees", "utm"], places=["remote", "here", "here"])
@_known(["utm", "degrees"], places=["here", "missing", "here"])
def test_each_value_is_kept_or_is_what_add_writes(
    data: list[str],
    pictures: list[str],
    places: list[str],
    has_vector: bool,
    is_old: bool,
    by_hand: set[str],
    extensions: str,
) -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder) / "cat"
        scene = root / "grid" / "scene"
        _run("init", "--auto", str(root), "--license", "CC-BY-4.0")
        scene.mkdir(parents=True)
        for index, name in enumerate(data):
            _raster(scene / f"d{index}.tif", name)
        if has_vector:
            frame = geopandas.GeoDataFrame(geometry=[box(-72, 41, -71, 42)], crs="EPSG:4326")
            frame.to_parquet(scene / "v.parquet")
        paths = (
            [str(scene / f"d{index}.tif") for index in range(len(data))]
            if has_vector
            else [str(scene)]
        )
        _run("add", *paths, "--portolan-dir", str(root))
        path = scene / "scene.json"
        item, fresh = _json(path), _facts(_json(path))
        if has_vector:
            assert any(
                asset["href"] == "./v.parquet" and "data" in asset.get("roles", [])
                for asset in item["assets"].values()
            )
            assert not (scene / "collection.json").exists()
        added = set(fresh)

        if is_old:
            _as_an_older_release(item, data[0], scene)
        for index, name in enumerate(pictures):
            _raster(scene / f"p{index}.tif", name)
            item["assets"][f"p{index}"] = {
                "href": f"./p{index}.tif", "roles": ["overview"], "type": "image/tiff",
            }  # fmt: skip
            # The check registers a file that no version lists, with the bands that `add` writes.
            fresh[f"./p{index}.tif bands"] = extract_raster_bands(scene / f"p{index}.tif", None)
        _edit_by_hand(item, by_hand)
        if extensions != "kept":
            item["stac_extensions"] = None
        if extensions == "missing":
            del item["stac_extensions"]
        _move_files(item, scene, places[: len(data)])
        path.write_text(json.dumps(item, indent=2), encoding="utf-8")
        before = _facts(item)

        _run("check", str(root), "--fix")

        after = _facts(_json(path))
        assert before.keys() <= after.keys()
        if set(places[: len(data)]) != {"here"} and not _agrees(after["bbox"], before["bbox"]):
            # Without each file, the bbox holds the readable ones and the stored bbox.
            assert _holds(after["bbox"], before["bbox"])
            assert _holds(fresh["bbox"], after["bbox"])
            fresh |= {"bbox": after["bbox"], "geometry": bbox_geometry(after["bbox"])}
        for place, value in after.items():
            kept = place in before and _agrees(value, before[place])
            written = place in fresh and _agrees(value, fresh[place])
            is_new_file_fact = place.split(" ")[-1] in {"file:size", "file:checksum"}
            assert kept or written or is_new_file_fact, (place, value, before.get(place))

        if is_old and not by_hand and set(places[: len(data)]) == {"here"}:
            wrong = {"proj:transform", "raster:spatial_resolution", "bands"}
            for place in (place for place in added if place.split(" ")[-1] in wrong):
                assert _agrees(after[place], fresh[place]), place
            # GDAL and Portolan do not agree on the bbox of a rotated grid.
            if data[0] not in {"no crs", "rotated"}:
                assert _agrees(after["bbox"], fresh["bbox"])

        settled = {file: file.read_bytes() for file in root.rglob("*.json")}
        _run("check", str(root), "--fix")
        assert {file: file.read_bytes() for file in root.rglob("*.json")} == settled
