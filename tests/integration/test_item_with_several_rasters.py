"""An item with several rasters describes each of them."""

from __future__ import annotations

import json
import shutil
import sys
from typing import TYPE_CHECKING, Any

import geopandas
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from click.testing import CliRunner
from rasterio.transform import Affine
from shapely.geometry import box

from portolan_cli.cli import cli
from portolan_cli.collection_thumbnail import ensure_collection_thumbnail, would_generate_thumbnail
from portolan_cli.metadata.cog import extract_cog_metadata
from portolan_cli.metadata.update import update_item_metadata
from portolan_cli.raster_assets import raster_footprint
from portolan_cli.stac import create_collection
from portolan_cli.validation import fixers
from portolan_cli.validation.fixers import (
    FIXERS,
    repair_header_facts,
    repair_written_items,
)
from portolan_core.bbox import bbox_geometry
from portolan_core.errors import CRSMismatchError
from portolan_core.json_io import write_json_atomic

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration

UTM = ("EPSG:32618", Affine(30, 0, 500_000, 0, -30, 4_400_000), (12, 16))
DEGREES = ("EPSG:4326", Affine(0.01, 0, -70, 0, -0.01, 45), (20, 8))
MOVED = ("EPSG:4326", Affine(0.02, 0, -60, 0, -0.02, 45), (20, 8))
Grid = tuple[str | None, Affine, tuple[int, int]]
#: A picture: its numbers are pixels, and a reader that guesses takes them for degrees.
PICTURE = (None, Affine(1, 0, 0, 0, -1, 60), (60, 80))

GRID_FIELDS = (
    "proj:code",
    "proj:bbox",
    "proj:shape",
    "proj:transform",
    "raster:spatial_resolution",
)


def _portolan(*args: str, passes: bool = True) -> str:
    """Run the CLI and return its output. ``check`` exits 1 here, because the catalog has no human-written titles."""
    result = CliRunner().invoke(cli, list(args))
    assert result.exception is None or isinstance(result.exception, SystemExit), result.output
    assert not passes or result.exit_code == 0, result.output
    return result.output


def _raster(path: Path, grid: Grid) -> None:
    crs, transform, (height, width) = grid
    with rasterio.open(
        path, "w", driver="GTiff", width=width, height=height, count=1, dtype="float32",
        crs=crs, transform=transform,
    ) as dst:  # fmt: skip
        dst.write(np.arange(width * height, dtype="float32").reshape(1, height, width))


@pytest.fixture
def scene(tmp_path: Path) -> Path:
    """The directory of an item, with no files yet."""
    root = tmp_path / "cat"
    _portolan("init", "--auto", str(root), "--license", "CC-BY-4.0")
    directory = root / "grid" / "scene"
    directory.mkdir(parents=True)
    return directory


def _add(scene: Path, first: Grid, second: Grid) -> None:
    _raster(scene / "a.tif", first)
    _raster(scene / "b.tif", second)
    _portolan("add", str(scene), "--portolan-dir", str(scene.parents[1]))


def _add_two_items(scene: Path) -> Path:
    """Add the scene and a second item beside it, and return the directory of the second one."""
    second = scene.parent / "other"
    second.mkdir()
    _raster(second / "o.tif", UTM)
    _add(scene, UTM, UTM)
    _portolan("add", str(second), "--portolan-dir", str(scene.parents[1]))
    return second


def _json(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return document


def _facts(item: dict[str, Any], name: str) -> dict[str, Any]:
    """What a STAC client reads for one file: its own fields, then those of the item."""
    asset = next(a for a in item["assets"].values() if a["href"].endswith(name))
    return {field: (item["properties"] | asset).get(field) for field in GRID_FIELDS}


def _header(path: Path) -> dict[str, Any]:
    with rasterio.open(path) as src:
        return {
            "proj:code": f"EPSG:{src.crs.to_epsg()}",
            "proj:bbox": list(src.bounds),
            "proj:shape": list(src.shape),
            "proj:transform": list(src.transform)[:6],
            "raster:spatial_resolution": src.res[0],
        }


def _assert_describes_both(scene: Path) -> None:
    item = _json(scene / "scene.json")
    for name in ("a.tif", "b.tif"):
        header = _header(scene / name)
        facts = _facts(item, name)
        assert facts.pop("proj:code") == header.pop("proj:code")
        for field, value in header.items():
            assert facts[field] == pytest.approx(value), (name, field)


def test_add_gives_each_raster_its_own_grid(scene: Path) -> None:
    _add(scene, UTM, DEGREES)

    _assert_describes_both(scene)
    item = _json(scene / "scene.json")
    first = next(a for a in item["assets"].values() if a["href"].endswith("a.tif"))
    assert not set(GRID_FIELDS) & first.keys()


def test_rasters_on_one_grid_inherit_it_from_the_item(scene: Path) -> None:
    _add(scene, UTM, UTM)

    _assert_describes_both(scene)
    for asset in _json(scene / "scene.json")["assets"].values():
        assert not set(GRID_FIELDS) & asset.keys()


def test_the_bbox_holds_each_raster(scene: Path) -> None:
    _add(scene, UTM, DEGREES)

    bbox = _json(scene / "scene.json")["bbox"]
    assert bbox == pytest.approx([-75.0, 39.746664, -69.92, 45.0], abs=1e-4)
    collection = _json(scene.parent / "collection.json")
    assert collection["extent"]["spatial"]["bbox"] == [pytest.approx(bbox)]
    assert set(collection["summaries"]["proj:code"]) == {"EPSG:32618", "EPSG:4326"}


def test_check_fix_completes_an_item_of_an_older_release(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    root, item_path = scene.parents[1], scene / "scene.json"
    collection_path = scene.parent / "collection.json"
    item, collection = _json(item_path), _json(collection_path)
    # Older releases described the first raster only.
    west, south, east, north = old_bbox = [-75.0, 39.7466637, -74.9943971, 39.7499075]
    ring = [[west, south], [west, north], [east, north], [east, south], [west, south]]
    old = item | {"bbox": old_bbox, "geometry": {"type": "Polygon", "coordinates": [ring]}}
    old["assets"] = {
        key: {name: value for name, value in asset.items() if name not in GRID_FIELDS}
        for key, asset in item["assets"].items()
    }
    item_path.write_text(json.dumps(old, indent=2), encoding="utf-8")
    broken = item_path.read_bytes()

    _portolan("check", str(root), "--fix", "--dry-run", passes=False)
    assert item_path.read_bytes() == broken

    _portolan("check", str(root), "--fix", passes=False)
    _assert_describes_both(scene)
    assert _json(item_path)["bbox"] == pytest.approx(item["bbox"], abs=1e-6)
    repaired = _json(collection_path)
    assert repaired["extent"]["spatial"]["bbox"][0] == pytest.approx(
        collection["extent"]["spatial"]["bbox"][0], abs=1e-6
    )

    settled = item_path.read_bytes()
    _portolan("check", str(root), "--fix", passes=False)
    assert item_path.read_bytes() == settled


@pytest.mark.parametrize("changed", ["a.tif", "b.tif"])
def test_check_fix_follows_a_changed_raster(scene: Path, changed: str) -> None:
    _add(scene, UTM, DEGREES)
    before = _json(scene / "scene.json")
    _raster(scene / changed, MOVED)

    result = _portolan("check", str(scene.parents[1]), "--fix", passes=False)

    assert "Failed to fix" not in result
    _assert_describes_both(scene)
    item = _json(scene / "scene.json")
    assert {a["href"] for a in item["assets"].values()} == {
        a["href"] for a in before["assets"].values()
    }
    west, east = (-75.0, -59.84) if changed == "b.tif" else (-70.0, -59.84)
    assert (item["bbox"][0], item["bbox"][2]) == pytest.approx((west, east), abs=1e-3)


def _register(scene: Path, name: str, **fields: object) -> None:
    """Change the asset of one file in the item JSON."""
    item = _json(scene / "scene.json")
    next(a for a in item["assets"].values() if a["href"].endswith(name)).update(fields)
    (scene / "scene.json").write_text(json.dumps(item, indent=2), encoding="utf-8")


@pytest.mark.parametrize("absent", ["deleted", "remote"])
def test_a_raster_that_was_not_read_stays_in_the_bbox(scene: Path, absent: str) -> None:
    _add(scene, UTM, DEGREES)
    (scene / "b.tif").unlink()
    if absent == "remote":
        _register(scene, "b.tif", href="https://example.com/b.tif")
    _raster(scene / "a.tif", MOVED)

    update_item_metadata(scene / "scene.json", scene / "a.tif")

    # Only the old bbox records where b.tif is.
    assert _json(scene / "scene.json")["bbox"] == pytest.approx(
        [-75.0, 39.7466637, -59.84, 45.0], abs=1e-4
    )


def test_a_changed_preview_leaves_the_data_alone(scene: Path) -> None:
    _add(scene, UTM, UTM)
    _register(scene, "b.tif", roles=["visual"])
    before = _json(scene / "scene.json")
    _raster(scene / "b.tif", MOVED)

    update_item_metadata(scene / "scene.json", scene / "b.tif")

    after = _json(scene / "scene.json")
    assert after["bbox"] == before["bbox"]
    assert after["properties"] == before["properties"]
    assert after["assets"].keys() == before["assets"].keys()
    for key, asset in before["assets"].items():
        if not asset["href"].endswith("b.tif"):
            assert after["assets"][key] == asset
        else:
            assert after["assets"][key]["roles"] == ["visual"]
            assert after["assets"][key]["href"] == asset["href"]


FIJI = ("EPSG:3460", Affine(2_000, 0, 2_000_000, 0, -2_000, 3_900_000), (60, 200))


def test_a_second_add_keeps_the_grid_of_each_raster(scene: Path) -> None:
    _add(scene, UTM, DEGREES)

    _portolan("add", str(scene), "--portolan-dir", str(scene.parents[1]), "--force")

    _assert_describes_both(scene)
    assert _json(scene / "scene.json")["bbox"] == pytest.approx(
        [-75.0, 39.746664, -69.92, 45.0], abs=1e-4
    )


def _add_raster_with_vector(scene: Path) -> None:
    """Add the raster Item and include its adjacent GeoParquet data asset."""
    frame = geopandas.GeoDataFrame(geometry=[box(10, 50, 11, 51)], crs="EPSG:4326")
    frame.to_parquet(scene / "v.parquet")
    _raster(scene / "a.tif", DEGREES)
    _portolan("add", str(scene / "a.tif"), "--portolan-dir", str(scene.parents[1]))
    item = _json(scene / "scene.json")
    assert any(
        asset["href"] == "./v.parquet" and "data" in asset.get("roles", [])
        for asset in item["assets"].values()
    )
    assert not (scene / "collection.json").exists()


def test_a_vector_file_of_the_item_stays_in_the_bbox(scene: Path) -> None:
    _add_raster_with_vector(scene)
    root = str(scene.parents[1])
    _raster(scene / "a.tif", MOVED)

    _portolan("add", str(scene / "a.tif"), "--portolan-dir", root)

    assert _json(scene / "scene.json")["bbox"] == pytest.approx([-60.0, 44.6, 11.0, 51.0])


def test_rasters_over_the_antimeridian_keep_a_narrow_bbox(scene: Path) -> None:
    _add(scene, FIJI, FIJI)

    item = _json(scene / "scene.json")
    west, _south, east, _north = item["bbox"]
    assert 170 < west < 180
    assert -180 < east < -170
    assert item["geometry"]["type"] == "MultiPolygon"
    _portolan("check", str(scene.parents[1]), "--fix", passes=False)
    after = _json(scene / "scene.json")
    assert (after["bbox"], after["geometry"]) == (item["bbox"], item["geometry"])


def _table(path: Path, rows: int) -> None:
    pq.write_table(pa.table({"class": list(range(rows))}), path)


@pytest.mark.parametrize("name", ["legend.parquet", "a.parquet"])
def test_a_changed_table_leaves_the_bbox_alone(scene: Path, name: str) -> None:
    """``a.parquet`` is the first data asset, because it shares the stem of the raster."""
    _table(scene / name, 2)
    _raster(scene / "a.tif", DEGREES)
    _portolan("add", str(scene), "--portolan-dir", str(scene.parents[1]))
    before = _json(scene / "scene.json")
    assert any(a["href"].endswith(name) for a in before["assets"].values())
    _table(scene / name, 5)

    update_item_metadata(scene / "scene.json", scene / name)

    after = _json(scene / "scene.json")
    assert (after["bbox"], after["geometry"]) == (before["bbox"], before["geometry"])


def test_a_moved_raster_beside_a_table_leaves_its_old_place(scene: Path) -> None:
    (scene / "classes.csv").write_text("class,name\n1,water\n", encoding="utf-8")
    _table(scene / "legend.parquet", 2)
    _raster(scene / "a.tif", DEGREES)
    _portolan("add", str(scene), "--portolan-dir", str(scene.parents[1]))
    _raster(scene / "a.tif", MOVED)

    update_item_metadata(scene / "scene.json", scene / "a.tif")

    assert _json(scene / "scene.json")["bbox"] == pytest.approx([-60.0, 44.6, -59.84, 45.0])


@pytest.mark.parametrize("clockwise", [False, True])
def test_check_fix_cuts_the_geometry_of_an_older_crossing_item(
    scene: Path, clockwise: bool
) -> None:
    _add(scene, FIJI, FIJI)
    path = scene / "scene.json"
    item = _json(path)
    west, south, east, north = item["bbox"]
    ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
    ring = ring[::-1] if clockwise else ring
    path.write_text(
        json.dumps(item | {"geometry": {"type": "Polygon", "coordinates": [ring]}}),
        encoding="utf-8",
    )

    _portolan("check", str(scene.parents[1]), "--fix", passes=False)

    assert _json(path)["geometry"] == item["geometry"]
    assert _json(path)["bbox"] == item["bbox"]


def test_a_second_raster_with_a_wrong_crs_is_reported(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    before = (scene / "scene.json").read_bytes()
    _raster(scene / "b.tif", ("EPSG:32618", DEGREES[1], DEGREES[2]))

    with pytest.raises(CRSMismatchError):
        update_item_metadata(scene / "scene.json", scene / "b.tif")

    assert (scene / "scene.json").read_bytes() == before


def test_a_vector_file_that_does_not_open_stays_in_the_bbox(scene: Path) -> None:
    _add_raster_with_vector(scene)
    (scene / "v.parquet").write_bytes(b"PAR1")
    _raster(scene / "a.tif", MOVED)

    update_item_metadata(scene / "scene.json", scene / "a.tif")

    assert _json(scene / "scene.json")["bbox"] == pytest.approx([-70.0, 44.6, 11.0, 51.0])


def test_a_geoparquet_file_without_a_footer_bbox_gets_the_world(scene: Path) -> None:
    path = scene / "v.parquet"
    _add_raster_with_vector(scene)
    table = pq.read_table(path)
    geo = json.loads(table.schema.metadata[b"geo"])
    del geo["columns"]["geometry"]["bbox"]
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), path)

    update_item_metadata(scene / "scene.json", path)

    assert _json(scene / "scene.json")["bbox"] == [-180.0, -90.0, 180.0, 90.0]


def _picture(scene: Path) -> dict[str, Any]:
    """Register a quicklook without a CRS beside the data, as a person can do."""
    _raster(scene / "quick.tif", PICTURE)
    item = _json(scene / "scene.json")
    item["assets"]["quick"] = {"href": "./quick.tif", "roles": ["overview"], "type": "image/tiff"}
    (scene / "scene.json").write_text(json.dumps(item, indent=2), encoding="utf-8")
    return item


def test_check_fix_takes_no_place_from_a_picture(scene: Path) -> None:
    _add(scene, UTM, UTM)
    before = _picture(scene)

    _portolan("check", str(scene.parents[1]), "--fix", passes=False)

    after = _json(scene / "scene.json")
    for field in ("bbox", "geometry", "properties"):
        assert after[field] == before[field]
    assert not set(GRID_FIELDS) & after["assets"]["quick"].keys()


@pytest.mark.parametrize("command", ["add", "refresh", "repair a broken bbox"])
def test_a_data_raster_without_a_crs_never_widens_the_bbox(scene: Path, command: str) -> None:
    root = str(scene.parents[1])
    _raster(scene / "a.tif", UTM)
    _raster(scene / "b.tif", PICTURE)
    _portolan("add", str(scene), "--portolan-dir", root)
    expected = pytest.approx([-75.0, 39.7466637, -74.9943971, 39.75], abs=1e-3)
    if command == "refresh":
        _raster(scene / "b.tif", (None, PICTURE[1], (50, 70)))
        update_item_metadata(scene / "scene.json", scene / "b.tif")
    elif command == "repair a broken bbox":
        item = _json(scene / "scene.json") | {"bbox": [500_000, 0, 500_100, 10]}
        (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")
        _portolan("check", root, "--fix", passes=False)

    assert _json(scene / "scene.json")["bbox"] == expected
    assert _facts(_json(scene / "scene.json"), "b.tif")["proj:code"] is None


def test_an_item_without_any_crs_keeps_the_bbox_of_its_first_raster(scene: Path) -> None:
    root = str(scene.parents[1])
    first, second = ((None, Affine(1, 0, x, 0, -1, 60), (5, 5)) for x in (10, 100))
    _add(scene, first, second)
    assert _json(scene / "scene.json")["bbox"] == [10.0, 55.0, 15.0, 60.0]

    _raster(scene / "b.tif", (None, Affine(1, 0, 120, 0, -1, 60), (5, 5)))
    _portolan("add", str(scene / "b.tif"), "--portolan-dir", root)
    assert _json(scene / "scene.json")["bbox"] == [10.0, 55.0, 15.0, 60.0]

    _raster(scene / "a.tif", (None, Affine(1, 0, 20, 0, -1, 60), (5, 5)))
    update_item_metadata(scene / "scene.json", scene / "a.tif")
    assert _json(scene / "scene.json")["bbox"] == [20.0, 55.0, 25.0, 60.0]


def test_a_broken_bbox_takes_no_place_from_a_picture(scene: Path) -> None:
    _add(scene, UTM, UTM)
    broken = _picture(scene) | {"bbox": [500_000, 0, 500_100, 10]}
    (scene / "scene.json").write_text(json.dumps(broken), encoding="utf-8")
    for name in ("a.tif", "b.tif"):
        _register(scene, name, href=f"https://example.com/{name}")

    [result] = FIXERS["bbox"](scene.parents[1], False)

    assert "Cannot recompute the bbox" in result.message
    assert _json(scene / "scene.json")["bbox"] == broken["bbox"]


def test_a_raster_with_a_wrong_crs_stays_in_the_bbox(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    _raster(scene / "a.tif", MOVED)
    _raster(scene / "b.tif", ("EPSG:32618", DEGREES[1], DEGREES[2]))

    update_item_metadata(scene / "scene.json", scene / "a.tif")

    assert _json(scene / "scene.json")["bbox"] == pytest.approx([-75, 39.7466637, -59.84, 45])


def test_one_check_fix_settles_an_item_that_its_collection_lists(scene: Path) -> None:
    """A legacy inner Collection registers an outer Collection's Item as metadata."""
    _raster(scene / "a.tif", UTM)
    frame = geopandas.GeoDataFrame(geometry=[box(-72, 41, -71, 42)], crs="EPSG:4326")
    frame.to_parquet(scene / "v.parquet")
    root = scene.parents[1]
    for directory in (scene.parent, scene):
        existing = create_collection(
            collection_id=directory.relative_to(root).as_posix(),
            description=directory.name,
            license="CC-BY-4.0",
        )
        write_json_atomic(directory / "collection.json", existing.to_dict())
    _portolan("add", str(scene), "--portolan-dir", str(root))
    item = _json(scene / "scene.json")
    del next(iter(item["assets"].values()))["file:checksum"]
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")
    # Older releases list the item in the collection.
    collection = _json(scene / "collection.json")
    collection["assets"]["metadata"] = {"href": "./scene.json", "roles": ["metadata"]}
    (scene / "collection.json").write_text(json.dumps(collection), encoding="utf-8")

    FIXERS["checksum"](root, False)

    asset = _json(scene / "collection.json")["assets"]["metadata"]
    assert asset["file:size"] == (scene / "scene.json").stat().st_size
    assert FIXERS["checksum"](root, False) == []


@pytest.mark.parametrize(("stored_east", "east"), [(10.0, 10.05), (10.08, 10.08)])
def test_check_fix_only_widens_a_bbox(scene: Path, stored_east: float, east: float) -> None:
    """The second raster passes the first one by 0.5% of its width. A wider bbox stays."""
    _add(
        scene,
        ("EPSG:4326", Affine(0.1, 0, 0, 0, -0.1, 10), (100, 100)),
        ("EPSG:4326", Affine(0.01, 0, 9.95, 0, -0.01, 5), (10, 10)),
    )
    stored = [0.0, 0.0, stored_east, 10.0]
    item = _json(scene / "scene.json") | {"bbox": stored, "geometry": bbox_geometry(stored)}
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")

    for _run in range(2):
        repair_header_facts(scene.parents[1], False)
        assert _json(scene / "scene.json")["bbox"] == pytest.approx([0, 0, east, 10])


def test_check_fix_leaves_the_bbox_of_a_hand_made_geometry(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    first = raster_footprint(extract_cog_metadata(scene / "a.tif"))
    assert first is not None
    outline = [[-75, 39.74], [-74.99, 39.74], [-75, 39.75], [-75, 39.74]]
    drawn = {"bbox": first, "geometry": {"type": "Polygon", "coordinates": [outline]}}
    item = _json(scene / "scene.json") | drawn
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")

    repair_header_facts(scene.parents[1], False)

    after = _json(scene / "scene.json")
    assert {name: after[name] for name in drawn} == drawn


@pytest.mark.parametrize("name", ["properties", "geometry", "assets"])
def test_check_fix_survives_an_item_with_a_null_field(scene: Path, name: str) -> None:
    """The repair of the second item writes the mirror of the collection again."""
    root = scene.parents[1]
    second = _add_two_items(scene)
    broken = _json(scene / "scene.json") | {name: None}
    (scene / "scene.json").write_text(json.dumps(broken), encoding="utf-8")
    item = _json(second / "other.json")
    fresh = list(item["properties"]["proj:transform"])
    item["properties"]["proj:transform"] = list(UTM[1].to_gdal())
    (second / "other.json").write_text(json.dumps(item), encoding="utf-8")

    result = CliRunner().invoke(cli, ["check", str(root), "--fix"])

    assert isinstance(result.exception, SystemExit | None), result.exception
    assert "NoneType" not in result.output
    assert "grid/items.parquet could not be refreshed" in " ".join(result.output.split())
    assert "which items.parquet needs: scene" in " ".join(result.output.split())
    assert _json(second / "other.json")["properties"]["proj:transform"] == fresh


@pytest.mark.parametrize("name", ["properties", "assets"])
def test_a_refresh_fills_a_null_field(scene: Path, name: str) -> None:
    _add(scene, UTM, UTM)
    whole = _json(scene / "scene.json")
    (scene / "scene.json").write_text(json.dumps(whole | {name: None}), encoding="utf-8")

    update_item_metadata(scene / "scene.json", scene / "a.tif")

    after = _json(scene / "scene.json")
    assert after["properties"]["proj:transform"] == whole["properties"]["proj:transform"]
    assert after["properties"]["datetime"] is None
    assert any(asset["href"].endswith("a.tif") for asset in after["assets"].values())


@pytest.mark.parametrize("own", [{}, None])
def test_the_thumbnail_search_passes_an_item_with_null_assets(
    scene: Path, own: dict[str, Any] | None
) -> None:
    second = _add_two_items(scene)
    grid = scene.parent
    for path, change in ((scene / "scene.json", None), (grid / "collection.json", own)):
        path.write_text(json.dumps(_json(path) | {"assets": change}), encoding="utf-8")

    before = (grid / "collection.json").read_bytes()
    assert would_generate_thumbnail(grid, scene.parents[1], generate=True)
    assert (grid / "collection.json").read_bytes() == before
    thumbnail = ensure_collection_thumbnail(grid, scene.parents[1], generate=True)

    assert thumbnail == second / "o.thumb.jpg"
    [asset] = _json(grid / "collection.json")["assets"].values()
    assert asset["roles"] == ["thumbnail"]


@pytest.mark.parametrize("command", ["repair", "refresh"])
def test_an_encoded_href_names_the_second_raster(scene: Path, command: str) -> None:
    root = scene.parents[1]
    _raster(scene / "a.tif", UTM)
    _raster(scene / "b c.tif", DEGREES)
    _portolan("add", str(scene), "--portolan-dir", str(root))
    whole = _json(scene / "scene.json")["bbox"]
    text = (scene / "scene.json").read_text(encoding="utf-8").replace("b c.tif", "b%20c.tif")
    item = json.loads(text)
    first = raster_footprint(extract_cog_metadata(scene / "a.tif"))
    assert first is not None
    item |= {"bbox": first, "geometry": bbox_geometry(first)}
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")

    if command == "repair":
        repair_header_facts(root, False)
    else:
        update_item_metadata(scene / "scene.json", scene / "a.tif")

    assert _json(scene / "scene.json")["bbox"] == pytest.approx(whole)


@pytest.mark.parametrize("has_mirror", [False, True])
def test_the_terminal_names_each_mirror_that_is_not_written(
    scene: Path, monkeypatch: pytest.MonkeyPatch, has_mirror: bool
) -> None:
    """Two nested collections have the same directory name, and one of them gets its mirror."""
    root = scene.parents[1]
    for year in ("2023", "2024"):
        for name, grid in (("a", UTM), ("b", DEGREES)):
            folder = root / year / "imagery" / name
            folder.mkdir(parents=True)
            _raster(folder / f"{name}.tif", grid)
        _portolan("add", str(root / year), "--portolan-dir", str(root))
        path = root / year / "imagery" / "collection.json"
        if not has_mirror:
            (path.parent / "items.parquet").unlink(missing_ok=True)
            collection = _json(path)
            assets = collection.get("assets", {}).items()
            collection["assets"] = {
                key: asset for key, asset in assets if "items.parquet" not in asset["href"]
            }
            path.write_text(json.dumps(collection), encoding="utf-8")
        elif not (path.parent / "items.parquet").exists():
            (path.parent / "items.parquet").touch()
    write = fixers._write_mirror

    def refuse(collection_dir: Path, *args: Any) -> None:
        if collection_dir.parent.name == "2024":
            raise ValueError("no geometry: b")
        write(collection_dir, *args)

    monkeypatch.setattr(fixers, "_write_mirror", refuse)
    changed = [root / year / "imagery" / "a" / "a.json" for year in ("2023", "2024")]
    results = (
        repair_written_items(root, changed, dry_run=False)
        if has_mirror
        else FIXERS["item_mirror"](root, False, None)
    )

    assert [result.reason for result in results if result.reason] == [
        "2024/imagery/items.parquet could not be refreshed: no geometry: b"
    ]


def test_the_terminal_says_once_why_a_restored_item_gets_no_mirror(scene: Path) -> None:
    """The fixer of the mirror and the restore of the item both try to write it."""
    root = scene.parents[1]
    _add(scene, UTM, UTM)
    lost = scene.parent / "lost"
    lost.mkdir()
    _raster(lost / "lost.tif", UTM)
    _portolan("add", str(lost), "--portolan-dir", str(root))
    (lost / "lost.json").unlink()
    collection = _json(scene.parent / "collection.json")
    collection["assets"] = {}
    (scene.parent / "collection.json").write_text(json.dumps(collection), encoding="utf-8")
    (scene.parent / "items.parquet").unlink(missing_ok=True)
    broken = _json(scene / "scene.json") | {"geometry": None}
    (scene / "scene.json").write_text(json.dumps(broken), encoding="utf-8")

    result = CliRunner().invoke(cli, ["check", str(root), "--fix"])

    assert (lost / "lost.json").exists()
    assert " ".join(result.output.split()).count("grid/items.parquet could not be refreshed") == 1


def test_a_collection_outside_the_root_gives_a_reason(tmp_path: Path) -> None:
    root, real = tmp_path / "cat", tmp_path / "real"
    (real / "a").mkdir(parents=True)
    root.mkdir()
    for path in (real / "collection.json", real / "a" / "a.json", root / "catalog.json"):
        path.write_text("{}", encoding="utf-8")
    (real / "items.parquet").touch()
    (root / "linked").symlink_to(real, target_is_directory=True)

    results = repair_written_items(root, [root / "linked" / "a" / "a.json"], dry_run=False)

    assert [result.reason for result in results if result.reason] == [
        "Skipped paths outside the catalog: linked/a/a.json"
    ]


def _as_an_older_release(scene: Path) -> dict[str, Any]:
    """Drop the grid that each asset states, because older releases wrote none."""
    item = _json(scene / "scene.json")
    for asset in item["assets"].values():
        for field in GRID_FIELDS:
            asset.pop(field, None)
    return item


@pytest.mark.parametrize(
    ("first", "field", "value"),
    [
        (PICTURE, "proj:code", "EPSG:4326"),
        (UTM, "proj:code", "EPSG:2272"),
        (UTM, "raster:spatial_resolution", 12.5),
        (UTM, "proj:shape", [1, 1]),
    ],
)
@pytest.mark.parametrize("second", [UTM, DEGREES])
def test_an_item_value_that_a_person_wrote_holds_for_each_asset(
    scene: Path, first: Grid, second: Grid, field: str, value: object
) -> None:
    _add(scene, first, second)
    item = _as_an_older_release(scene)
    machine = _header(scene / "a.tif") if first[0] else {"raster:spatial_resolution": 1.0}
    item["properties"] = {
        name: fact for name, fact in item["properties"].items() if name not in GRID_FIELDS
    } | machine | {field: value}  # fmt: skip
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")

    _portolan("check", str(scene.parents[1]), "--fix", passes=False)

    after = _json(scene / "scene.json")
    assert after["properties"] == item["properties"]
    assert not any(field in asset for asset in after["assets"].values())
    if second == DEGREES:
        assert _facts(after, "b.tif")["proj:transform"] == pytest.approx(list(DEGREES[1])[:6])


def test_a_changed_raster_keeps_the_code_that_a_person_wrote(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    item = _json(scene / "scene.json")
    item["properties"]["proj:code"] = "EPSG:2272"
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")
    _raster(scene / "b.tif", MOVED)

    update_item_metadata(scene / "scene.json", scene / "b.tif")

    after = _json(scene / "scene.json")
    assert after["properties"]["proj:code"] == "EPSG:2272"
    assert _facts(after, "b.tif")["proj:transform"] == pytest.approx(list(MOVED[1])[:6])
    assert _facts(after, "b.tif")["proj:code"] == "EPSG:4326"


def test_an_item_with_null_extensions_does_not_stop_the_run(scene: Path) -> None:
    _add(scene, UTM, DEGREES)
    item = _as_an_older_release(scene) | {"stac_extensions": None}
    (scene / "scene.json").write_text(json.dumps(item), encoding="utf-8")

    _portolan("check", str(scene.parents[1]), "--fix", passes=False)

    _assert_describes_both(scene)
    declared = "\n".join(_json(scene / "scene.json")["stac_extensions"])
    assert "/projection/" in declared
    assert "/raster/" in declared


@pytest.mark.parametrize("kind", ["encoded", "symlink"])
def test_check_fix_does_not_stamp_an_asset_outside_the_root(scene: Path, kind: str) -> None:
    _add(scene, UTM, UTM)
    root = scene.parents[1]
    outside = root.parent / "outside.txt"
    outside.write_bytes(b"outside the catalog")
    href = "%2e%2e/%2e%2e/%2e%2e/outside.txt"
    if kind == "symlink":
        (scene / "outside.txt").symlink_to(outside)
        href = "./outside.txt"
    path = scene / "scene.json"
    item = _json(path)
    item["assets"]["outside"] = {"href": href, "type": "text/plain", "roles": ["metadata"]}
    del item["assets"][next(iter(item["assets"]))]["file:checksum"]
    path.write_text(json.dumps(item))

    _portolan("check", str(root), "--fix", "--metadata", "--no-data", passes=False)

    assert _json(path)["assets"]["outside"] == item["assets"]["outside"]
    assert outside.read_bytes() == b"outside the catalog"


def test_offline_fix_refreshes_the_local_extent_and_mirror(
    scene: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pystac.stac_io import DefaultStacIO

    _add(scene, UTM, DEGREES)
    root = scene.parents[1]
    path = scene.parent / "collection.json"
    collection = _json(path)
    external = {
        "rel": "item",
        "href": "https://outside.invalid/remote.json",
        "type": "application/geo+json",
    }
    collection["links"] = [link for link in collection["links"] if link["rel"] != "parent"] + [
        external
    ]
    path.write_text(json.dumps(collection))
    mirror = scene.parent / "items.parquet"
    before = mirror.read_bytes()
    _raster(scene / "b.tif", MOVED)
    requests = []
    read = DefaultStacIO.read_text_from_href

    def no_network(self: DefaultStacIO, href: str) -> str:
        if href.startswith("https://"):
            requests.append(href)
            raise OSError("network disabled")
        return read(self, href)

    monkeypatch.setattr(DefaultStacIO, "read_text_from_href", no_network)
    _portolan("check", str(root), "--fix", "--metadata", "--no-data", passes=False)

    bbox = _json(scene / "scene.json")["bbox"]
    assert not requests
    assert mirror.read_bytes() != before
    assert _json(path)["extent"]["spatial"]["bbox"] == [bbox]
    assert external in _json(path)["links"]
    assert pq.read_table(mirror)["bbox"].to_pylist() == [
        dict(zip(("xmin", "ymin", "xmax", "ymax"), bbox, strict=True))
    ]


def test_check_fix_does_not_write_a_mirror_symlink(scene: Path) -> None:
    _add(scene, UTM, UTM)
    root = scene.parents[1]
    mirror = scene.parent / "items.parquet"
    outside = root.parent / "outside.parquet"
    shutil.move(mirror, outside)
    mirror.symlink_to(outside)
    before = outside.read_bytes(), outside.stat().st_mtime_ns
    _raster(scene / "a.tif", MOVED)

    output = _portolan("check", str(root), "--fix", "--metadata", "--no-data", passes=False)

    assert (outside.read_bytes(), outside.stat().st_mtime_ns) == before
    assert "outside the catalog" in output


def test_check_survives_an_encoded_nul_in_an_asset_href(scene: Path) -> None:
    _add(scene, UTM, UTM)
    path = scene / "scene.json"
    item = _json(path)
    item["assets"]["malformed"] = {"href": "./bad%00.tif", "roles": ["data"], "type": "image/tiff"}
    path.write_text(json.dumps(item))

    _portolan("check", str(scene.parents[1]), "--fix", "--metadata", "--no-data", passes=False)

    assert _json(path)["assets"]["malformed"] == item["assets"]["malformed"]


def test_a_corrupt_items_parquet_is_stale(scene: Path) -> None:
    from portolan_cli.metadata.models import MetadataStatus
    from portolan_cli.metadata.scan import scan_catalog_metadata

    _add(scene, UTM, UTM)
    root = scene.parents[1]
    mirror = scene.parent / "items.parquet"
    mirror.write_bytes(b"not a parquet footer")

    report = scan_catalog_metadata(root)
    assert [result.status for result in report.results if result.file_path == mirror] == [
        MetadataStatus.STALE
    ]
    _portolan("check", str(root), "--metadata", "--no-data", passes=False)
    _portolan("check", str(root), "--fix", "--metadata", "--no-data", passes=False)
    assert pq.read_table(mirror)["id"].to_pylist() == ["scene"]


def test_fix_with_an_untracked_preview_is_a_no_op_on_the_second_run(scene: Path) -> None:
    _add(scene, UTM, UTM)
    _picture(scene)
    root = scene.parents[1]
    args = ("check", str(root), "--fix", "--metadata", "--no-data")
    _portolan(*args, passes=False)
    files = (scene / "scene.json", scene.parent / "items.parquet")
    before = [(path.read_bytes(), path.stat().st_mtime_ns) for path in files]

    _portolan(*args, passes=False)

    assert [(path.read_bytes(), path.stat().st_mtime_ns) for path in files] == before


@pytest.mark.skipif(sys.platform == "win32", reason="Windows filenames cannot contain colons")
def test_metadata_scan_accepts_a_relative_colon_asset(scene: Path) -> None:
    from portolan_cli.metadata.models import MetadataStatus
    from portolan_cli.metadata.scan import scan_catalog_metadata

    _add(scene, UTM, UTM)
    renamed = scene / "a:b.tif"
    (scene / "a.tif").rename(renamed)
    _register(scene, "a.tif", href="./a:b.tif")

    report = scan_catalog_metadata(scene.parents[1])

    assert [result.status for result in report.results if result.file_path == renamed] == [
        MetadataStatus.STALE
    ]
