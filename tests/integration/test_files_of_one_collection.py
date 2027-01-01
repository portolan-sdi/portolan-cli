"""``portolan add`` describes each file of a collection or item from the file itself."""

from __future__ import annotations

import json
import tempfile
import time
from hashlib import sha256
from pathlib import Path
from typing import Any
from unittest.mock import patch

import geopandas
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
import rasterio.shutil
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st
from obstore.store import MemoryStore
from rasterio.transform import from_origin
from shapely.geometry import LineString, Point

from portolan_cli import add as add_module
from portolan_cli.add import add, add_files, run_add
from portolan_cli.cli import cli
from portolan_cli.convert import write_cog
from portolan_cli.finalization import finalize_items
from portolan_cli.metadata.fix import fix_metadata
from portolan_cli.metadata.scan import scan_catalog_metadata
from portolan_cli.preparation import prepare_item
from portolan_cli.readme import generate_readmes
from portolan_cli.remove import remove_files, untracked_files
from portolan_cli.sync.push import push
from portolan_cli.viz.thumbnail import thumbnail_path_for
from portolan_core.collection_facts import spatial_lines
from portolan_core.run_state import RunState

pytestmark = pytest.mark.integration

CODES = {"dutch": "EPSG:28992", "none": "OGC:CRS84", "utm": "EPSG:32631"}


def _catalog(root: Path) -> Path:
    (root / ".portolan").mkdir(parents=True)
    (root / ".portolan" / "config.yaml").write_text("version: 1\n", encoding="utf-8")
    (root / ".portolan" / "metadata.yaml").write_text("license: CC-BY-4.0\n", encoding="utf-8")
    catalog = {"type": "Catalog", "id": "c", "stac_version": "1.1.0", "description": "d"}
    (root / "catalog.json").write_text(json.dumps({**catalog, "links": []}), encoding="utf-8")
    return root


def _write_vector(path: Path) -> None:
    """Write one file in the CRS that ``CODES`` gives for its name."""
    path.parent.mkdir(exist_ok=True)
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
    if path.stem == "none":
        frame.to_parquet(path)
        table = pq.read_table(path)
        geo = json.loads(table.schema.metadata[b"geo"])
        del geo["columns"]["geometry"]["crs"]
        pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), path)
    else:
        frame.to_crs(CODES[path.stem]).to_parquet(path)


def _add(root: Path, *paths: Path, **options: Any) -> None:
    _added, _skipped, failures = add_files(paths=list(paths), catalog_root=root, **options)
    assert not failures


def _legacy_collection(root: Path, directory: Path) -> None:
    """Set up an existing collection from a catalog that predates flat-layout validation."""
    from portolan_cli.stac import create_collection

    collection = create_collection(
        collection_id=directory.relative_to(root).as_posix(),
        description=directory.name,
        license="CC-BY-4.0",
    )
    (directory / "collection.json").write_text(json.dumps(collection.to_dict()), "utf-8")


def _collection(root: Path) -> dict[str, Any]:
    found: dict[str, Any] = json.loads((root / "v" / "collection.json").read_text("utf-8"))
    return found


@settings(max_examples=4, deadline=None)
@given(st.permutations(sorted(CODES)), st.booleans())
@example(["dutch", "none"], False)
@example(["none", "dutch"], False)
@example(["dutch", "none"], True)
def test_each_file_keeps_its_own_crs_in_any_order(order: list[str], together: bool) -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = _catalog(Path(folder) / "c")
        paths = [root / "v" / f"{name}.parquet" for name in order]
        for group in [paths] if together else [[path] for path in paths]:
            for path in group:
                _write_vector(path)
            _add(root, *group)
        stac = _collection(root)

    assert {
        key: asset["proj:code"] for key, asset in stac["assets"].items() if "data" in asset["roles"]
    } == {name: CODES[name] for name in order}
    [crs] = [line for line in spatial_lines(stac) if "Native CRS" in line]
    listed = crs.removeprefix("- **Native CRS**: ").removesuffix(" (the files differ)")
    assert sorted(listed.split(", ")) == sorted(CODES[name] for name in order)


def test_a_flatgeobuf_sibling_keeps_its_crs(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nconversion:\n  extensions:\n    preserve: [fgb]\n", encoding="utf-8"
    )
    dutch = root / "v" / "dutch.fgb"
    dutch.parent.mkdir()
    line = LineString([(155000, 463000), (155900, 463900)])
    geopandas.GeoDataFrame(geometry=[line], crs="EPSG:28992").to_file(dutch)
    _add(root, dutch)
    _write_vector(root / "v" / "none.parquet")
    _add(root, root / "v" / "none.parquet")

    codes = {Path(a["href"]).name: a.get("proj:code") for a in _collection(root)["assets"].values()}

    assert codes["dutch.fgb"] == "EPSG:28992"
    assert codes["none.parquet"] == "OGC:CRS84"


def test_a_damaged_sibling_does_not_stop_an_add(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    good = root / "v" / "dutch.parquet"
    _write_vector(good)
    (root / "v" / "bad.parquet").write_bytes(b"PAR1 not a file")

    _add(root, good)

    assert _collection(root)["assets"]["dutch"]["proj:code"] == "EPSG:28992"


def test_a_null_crs_is_null_and_a_plain_table_has_no_crs_field(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    dutch, unknown = root / "v" / "dutch.parquet", root / "v" / "unknown.parquet"
    _write_vector(dutch)
    geopandas.GeoDataFrame(geometry=[Point(5, 52)]).to_parquet(unknown)
    pq.write_table(pa.table({"code": [1]}), root / "v" / "plain.parquet")

    _add(root, dutch, unknown)

    stac = _collection(root)
    assert stac["assets"]["unknown"]["proj:code"] is None
    assert "proj:code" not in stac["assets"]["plain"]
    line = "- **Native CRS**: EPSG:28992 (1 file states no CRS code)"
    assert line in spatial_lines(stac)


def test_a_crs_without_an_epsg_code_is_still_described(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    dutch, esri, custom = (root / "v" / f"{n}.parquet" for n in ("dutch", "esri", "custom"))
    _write_vector(dutch)
    frame = geopandas.GeoDataFrame(geometry=[Point(-100, 40)], crs="EPSG:4326")
    frame.to_crs("ESRI:102003").to_parquet(esri)
    frame.to_crs("+proj=laea +lat_0=41 +lon_0=-99 +datum=WGS84").to_parquet(custom)
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nconversion:\n  extensions:\n    preserve: [fgb]\n", encoding="utf-8"
    )
    line = geopandas.GeoDataFrame(geometry=[LineString([(-100, 40), (-99, 41)])], crs="EPSG:4326")
    line.to_crs("+proj=laea +lat_0=41 +lon_0=-99 +datum=WGS84").to_file(custom.with_name("w.fgb"))

    line.to_crs("ESRI:102003").to_file(custom.with_name("albers.fgb"))

    _add(root, dutch, esri, custom, custom.with_name("w.fgb"), custom.with_name("albers.fgb"))

    stac = _collection(root)
    for key in ("esri", "albers"):
        assert stac["assets"][key]["proj:code"] == "ESRI:102003"
    for key in ("custom", "w"):
        assert stac["assets"][key]["proj:code"] is None
        assert stac["assets"][key]["proj:projjson"]["type"] == "ProjectedCRS"
    [crs] = [line for line in spatial_lines(stac) if "Native CRS" in line]
    assert crs.endswith("(the files differ, and 2 files state no CRS code)")


def test_the_geoparquet_facts_describe_every_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    points, line = root / "v" / "points.parquet", root / "v" / "line.parquet"
    points.parent.mkdir()
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52), Point(6, 52)], crs="EPSG:4326")
    frame.rename_geometry("geom").to_parquet(points)
    _add(root, points)
    frame = geopandas.GeoDataFrame(geometry=[LineString([(5, 52), (6, 53)])], crs="EPSG:4326")
    frame.rename_geometry("geom").to_parquet(line)
    # This table sorts first, and its text column has the default name of a geometry column.
    table = pa.table({"code": [1, 2], "geometry": ["POINT (5 52)", "POINT (6 52)"]})
    pq.write_table(table, root / "v" / "areas.parquet")
    _add(root, line, root / "v" / "areas.parquet")
    geopandas.read_parquet(line).to_parquet(root / "v" / "line2.parquet")
    _add(root, root / "v" / "line2.parquet")

    stac = _collection(root)

    assert "areas" in stac["assets"]
    assert stac["table:primary_geometry"] == "geom"
    assert stac["geoparquet:feature_count"] == 4
    assert stac["geoparquet:geometry_types"] == ["LineString", "Point"]
    assert "geoparquet:geometry_type" not in stac


def test_a_removal_updates_the_table_facts(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    points, line, plain = (root / "v" / f"{name}.parquet" for name in ("points", "line", "plain"))
    points.parent.mkdir()
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52), Point(6, 52)], crs="EPSG:4326")
    frame.to_parquet(points)
    frame = geopandas.GeoDataFrame({"n": [1]}, geometry=[LineString([(5, 52), (6, 53)])], crs=4326)
    frame.rename_geometry("geom").to_parquet(line)
    _add(root, points, line)
    pq.write_table(pa.table({"code": [1, 2, 3, 4]}), plain)
    _add(root, plain)
    before = _collection(root)
    assert before["geoparquet:feature_count"] == 3

    remove_files(paths=[points], catalog_root=root, dry_run=True)
    assert _collection(root) == before
    remove_files(paths=[points], catalog_root=root)
    stac = _collection(root)

    assert stac["geoparquet:feature_count"] == 1
    assert stac["geoparquet:geometry_type"] == "LineString"
    assert "geoparquet:geometry_types" not in stac
    assert stac["table:row_count"] == 5
    assert stac["table:primary_geometry"] == "geom"
    assert {column["name"] for column in stac["table:columns"]} == {"n", "geom", "bbox", "code"}

    remove_files(paths=[line], catalog_root=root)
    stac = _collection(root)

    assert not [key for key in stac if key.startswith(("geoparquet:", "table:"))]
    assert stac["assets"]["plain"]["table:row_count"] == 4


def test_a_removal_leaves_the_facts_of_a_plain_table(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    (root / ".portolan" / "config.yaml").write_text("tabular:\n  enabled: true\n", encoding="utf-8")
    plain, points = root / "v" / "plain.parquet", root / "v" / "points.parquet"
    plain.parent.mkdir()
    pq.write_table(pa.table({"code": [1, 2, 3, 4]}), plain)
    _add(root, plain)
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(points)
    _add(root, points)

    remove_files(paths=[points], catalog_root=root)

    stac = _collection(root)
    assert [column["name"] for column in stac["table:columns"]] == ["code"]
    assert stac["table:row_count"] == 4
    assert "table:primary_geometry" not in stac
    assert not [key for key in stac if key.startswith("geoparquet:")]


def test_a_removal_keeps_the_facts_of_a_partitioned_collection(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    paths = [root / "v" / f"{name}.parquet" for name in CODES]
    for path in paths:
        _write_vector(path)
    _add(root, *paths)
    # The partition files are not collection assets, so the counts cover more than the assets.
    stac = {**_collection(root), "partition:keys": [{"name": "s"}], "table:row_count": 500}
    stac["geoparquet:feature_count"] = 500
    (root / "v" / "collection.json").write_text(json.dumps(stac), encoding="utf-8")

    remove_files(paths=[paths[0]], catalog_root=root)

    after = _collection(root)
    assert paths[0].stem not in after["assets"]
    assert (after["table:row_count"], after["geoparquet:feature_count"]) == (500, 500)


def test_a_removal_beside_an_absent_file_keeps_the_facts(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    paths = [root / "v" / f"{name}.parquet" for name in CODES]
    for path in paths:
        _write_vector(path)
    _add(root, *paths)
    before = _collection(root)
    paths[1].unlink()

    remove_files(paths=[paths[0]], catalog_root=root)

    stac = _collection(root)
    assert paths[0].stem not in stac["assets"]
    assert stac["table:columns"] == before["table:columns"]
    assert stac["geoparquet:feature_count"] == 3


def test_a_removal_keeps_the_columns_of_the_last_plain_table(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    (root / ".portolan" / "config.yaml").write_text("tabular:\n  enabled: true\n", encoding="utf-8")
    first, second = root / "v" / "a.parquet", root / "v" / "b.parquet"
    first.parent.mkdir()
    for path in (first, second):
        pq.write_table(pa.table({path.stem: [1, 2]}), path)
        _add(root, path)
    before = _collection(root)

    remove_files(paths=[second], catalog_root=root)

    stac = _collection(root)
    assert stac["table:columns"] == before["table:columns"]
    assert stac["table:row_count"] == 2
    assert "table:primary_geometry" not in stac


def _scene(root: Path, *highest: int | None) -> Path:
    """Write rasters of one item. One pixel, which a sample can miss, has the highest value."""
    item = root / "scenes" / "s1"
    item.mkdir(parents=True, exist_ok=True)
    for name, value in zip(("nir", "red", "tir"), highest, strict=False):
        if value is None:
            continue
        pixels = np.random.default_rng(1).integers(0, 50, (1, 1000, 1000), dtype="int16")
        pixels[0, 777, 333] = value
        with rasterio.open(
            item / f"s1_{name}.tif",
            "w",
            driver="GTiff",
            width=1000,
            height=1000,
            count=1,
            dtype="int16",
            crs="EPSG:4326",
            transform=from_origin(5, 52, 0.001, 0.001),
        ) as raster:
            raster.write(pixels)
    return item


def _added_scene_document(tmp_path: Path) -> tuple[Path, Path, dict[str, Any]]:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 9000)
    _add(root, directory)
    path = directory / "s1.json"
    return root, path, json.loads(path.read_text("utf-8"))


def _raster_assets(item: Path) -> dict[str, dict[str, Any]]:
    assets = json.loads((item / "s1.json").read_text("utf-8"))["assets"].values()
    return {Path(a["href"]).name: a for a in assets if "data" in a["roles"]}


@pytest.mark.parametrize("default", [None, -1])
def test_every_raster_of_an_item_records_its_own_file(tmp_path: Path, default: int | None) -> None:
    root = _catalog(tmp_path / "c")
    if default is not None:
        (root / ".portolan" / "metadata.yaml").write_text(
            f"license: CC-BY-4.0\ndefaults:\n  raster:\n    nodata: {default}\n", encoding="utf-8"
        )
    item = _scene(root, 100, 9000)

    _add(root, item)
    generate_readmes(root)

    assets = _raster_assets(item)
    assert {n: a["bands"][0]["statistics"]["maximum"] for n, a in assets.items()} == {
        "s1_nir.tif": 100,
        "s1_red.tif": 9000,
    }
    assert {a["bands"][0].get("nodata") for a in assets.values()} == {default}
    for name, asset in assets.items():
        assert asset["file:size"] == (item / name).stat().st_size
        assert asset["file:checksum"].endswith(sha256((item / name).read_bytes()).hexdigest())
    readme = (root / "scenes" / "README.md").read_text("utf-8")
    note = "This table describes `s1/s1_nir.tif`. The collection has other data files too."
    assert note in readme


def test_a_converted_source_is_no_data_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    with rasterio.open(item / "s1_red.tif") as raster:
        profile = {**raster.profile, "driver": "JP2OpenJPEG", "tiled": True}
        pixels = raster.read()
    for key in ("blockxsize", "blockysize", "compress", "interleave"):
        profile.pop(key, None)
    with rasterio.open(item / "s1_red.jp2", "w", QUALITY="100", REVERSIBLE="YES", **profile) as out:
        out.write(pixels)
    (item / "s1_red.tif").unlink()
    (item / "s1_red.j2w").write_text("0.001\n0\n0\n-0.001\n5\n52\n", encoding="utf-8")

    _add(root, item)

    assets = json.loads((item / "s1.json").read_text("utf-8"))["assets"]
    files = {Path(asset["href"]).name: asset for asset in assets.values()}
    assert files["s1_red.jp2"]["roles"] == ["source"]
    assert "bands" not in files["s1_red.jp2"]
    assert files["s1_red.tif"]["bands"][0]["statistics"]["maximum"] == 9000


def test_versions_json_records_the_published_bytes_in_any_worker_order(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    state = RunState.open(root)
    # With several workers, the item that hashed the raw red file can finish last.
    prepared = [
        prepare_item(path=path, catalog_root=root, collection_id="scenes", state=state)
        for path in sorted(item.glob("*.tif"))
    ]

    finalize_items(root, prepared[::-1])

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))["versions"]
    red = versions[-1]["assets"]["s1/s1_red.tif"]
    assert red["sha256"] == sha256((item / "s1_red.tif").read_bytes()).hexdigest()
    assert "s1/s1.json" not in versions[-1]["assets"]
    document = json.loads((item / "s1.json").read_text("utf-8"))
    assert "s1.json" not in {Path(asset["href"]).name for asset in document["assets"].values()}
    _assert_records_match_the_disk(root)


def _highest(item: Path) -> dict[str, float]:
    assets = _raster_assets(item)
    return {name: a["bands"][0]["statistics"]["maximum"] for name, a in sorted(assets.items())}


def _data_file(item: Path) -> str:
    asset = json.loads((item / "s1.json").read_text("utf-8"))["assets"]["data"]
    return Path(asset["href"]).name


def _assert_records_match_the_disk(root: Path) -> int:
    """Compare each recorded size and checksum with the file. Return the number of records."""
    records: list[tuple[Path, int, str]] = []
    for path in root.rglob("*.json"):
        document = json.loads(path.read_text("utf-8"))
        if path.name == "versions.json":
            for version in document.get("versions", [])[-1:]:
                for key, asset in version["assets"].items():
                    records.append((path.parent / key, asset["size_bytes"], asset["sha256"]))
            continue
        for asset in (document.get("assets") or {}).values():
            if "file:size" in asset:
                digest = asset["file:checksum"][-64:]
                records.append((path.parent / asset["href"], asset["file:size"], digest))
    for path, size, digest in records:
        data = path.read_bytes()
        assert (path.name, size, digest) == (path.name, len(data), sha256(data).hexdigest())
    return len(records)


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("vector", ["pts", "zones"])
def test_a_raster_and_a_vector_in_one_directory_record_the_files_on_disk(
    tmp_path: Path, workers: int, vector: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    # The vector file sorts before or after the raster, and add rewrites it with a bbox column.
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
    frame.to_parquet(item / f"{vector}.parquet")
    _legacy_collection(root, item.parent)
    _legacy_collection(root, item)

    for force in (False, True):
        _add(root, item, workers=workers, force=force)
        assert _assert_records_match_the_disk(root) >= 6

    path = item / "collection.json"
    stac = json.loads(path.read_text("utf-8"))
    assert vector in stac["assets"]
    assert "s1.json" not in {Path(asset["href"]).name for asset in stac["assets"].values()}

    # An older release registered the item JSON, with a size that soon was wrong.
    stac["assets"]["metadata"] = {"href": "./s1.json", "roles": ["metadata"], "file:size": 1}
    stac["assets"]["metadata"]["file:checksum"] = "1220" + "0" * 64
    path.write_text(json.dumps(stac), encoding="utf-8")
    _add(root, item, workers=workers, force=True)
    assert _assert_records_match_the_disk(root) >= 6


_ITEM = {"type": "Feature", "stac_version": "1.1.0"}


@pytest.mark.parametrize(
    "document",
    [
        {**_ITEM, "id": "example", "assets": {}},
        {**_ITEM, "id": "example", "assets": {"data": {"href": "./dutch.parquet"}}},
        {"type": "Collection", "stac_version": "1.1.0", "id": "example"},
        {"note": "The files follow this version.", "stac_version": "1.1.0"},
    ],
)
def test_a_published_json_file_stays_an_asset(tmp_path: Path, document: dict[str, Any]) -> None:
    root = _catalog(tmp_path / "c")
    _write_vector(root / "v" / "dutch.parquet")
    (root / "v" / "example.json").write_text(json.dumps(document), encoding="utf-8")

    # The second add reads a collection that lists the file already.
    for name in ("dutch", "utm"):
        _write_vector(root / "v" / f"{name}.parquet")
        _add(root, root / "v" / f"{name}.parquet", force=True)

        assert "example.json" in _pushed(root, "v")
        hrefs = {Path(asset["href"]).name for asset in _collection(root)["assets"].values()}
        assert "example.json" in hrefs


def _pushed(root: Path, collection: str, *, store: MemoryStore | None = None) -> set[str]:
    """The recorded files of a collection after a push to the given or an empty bucket."""
    store = store if store is not None else MemoryStore()
    with patch("portolan_cli.sync.upload.S3Store", return_value=store):
        assert push(root, collection, "s3://bucket/c", force=True).success
    prefix = f"c/{collection}/"
    paths = {str(meta["path"]).removeprefix(prefix) for batch in store.list() for meta in batch}
    versions = json.loads((root / collection / "versions.json").read_text("utf-8"))["versions"]
    recorded = set(versions[-1]["assets"])
    assert recorded <= paths
    return recorded


@pytest.mark.parametrize("older", [False, True])
@pytest.mark.parametrize("flat", [False, True])
def test_the_item_of_a_data_provider_stays_an_asset(
    tmp_path: Path, older: bool, flat: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = (item / "s1_nir.tif").rename((root / "scenes" if flat else item) / "LC08.tif")
    provider = raster.with_name("LC08_MTL.json" if flat else "LC08.json")
    document: dict[str, Any] = {**_ITEM, "id": provider.stem}
    document["assets"] = {"data": {"href": "./LC08.tif"}}
    link = "./collection.json" if flat else "../collection.json"
    document["links"] = [{"rel": "collection", "href": link}]
    provider.write_text(json.dumps(document), encoding="utf-8")
    shipped = provider.read_bytes()
    _add(root, raster, collection_id="scenes")
    key = provider.relative_to(root / "scenes").as_posix()
    if older:
        # A collection can list a file of an item directory itself.
        path = root / "scenes" / "collection.json"
        stac = json.loads(path.read_text("utf-8"))
        stac.setdefault("assets", {})["provider"] = {"href": f"./{key}", "roles": ["metadata"]}
        path.write_text(json.dumps(stac), encoding="utf-8")
        _add(root, raster, collection_id="scenes", force=True)
        assert "provider" in json.loads(path.read_text("utf-8"))["assets"]

    own = raster.with_name("LC08.json" if flat else "s1.json")
    listed = json.loads(own.read_text("utf-8"))["assets"].values()
    assert provider.name in {Path(asset["href"]).name for asset in listed}
    assert provider.read_bytes() == shipped
    assert key in _pushed(root, "scenes")
    _assert_records_match_the_disk(root)


def test_an_item_with_its_own_id_is_no_asset_of_the_next_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    for name in ("nir", "red"):
        _add(root, item / f"s1_{name}.tif", item_id=name, force=True)

    assets = json.loads((item / "red.json").read_text("utf-8"))["assets"].values()
    assert "nir.json" not in {Path(asset["href"]).name for asset in assets}
    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    assert "s1/nir.json" not in versions["versions"][-1]["assets"]
    _assert_records_match_the_disk(root)


@pytest.mark.parametrize("flat", [False, True])
def test_one_worker_prepares_all_rasters_of_an_item(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flat: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000, 300)
    if flat:
        # Each raster in the collection directory is an item of its own.
        for path in item.glob("*.tif"):
            path.rename(root / "scenes" / path.name)
        item.rmdir()
    running: list[Path] = []
    overlaps: list[Path] = []
    prepare = add_module._prepare_single_file

    def watched(path: Path, *args: Any) -> Any:
        overlaps.extend(running)
        running.append(path)
        time.sleep(0.05)
        try:
            return prepare(path, *args)
        finally:
            running.remove(path)

    monkeypatch.setattr(add_module, "_prepare_single_file", watched)

    _add(root, root / "scenes", workers=4, collection_id="scenes")

    # Windows cannot replace a raster while another worker reads it.
    assert bool(overlaps) is flat


def test_a_raster_in_the_collection_directory_lists_no_other_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    flat = root / "scenes"
    for path in item.glob("*.tif"):
        path.rename(flat / path.name)
    item.rmdir()

    _add(root, flat, collection_id="scenes")

    for stem in ("s1_nir", "s1_red"):
        assets = json.loads((flat / f"{stem}.json").read_text("utf-8"))["assets"].values()
        hrefs = {Path(asset["href"]).name for asset in assets if "data" in asset["roles"]}
        assert hrefs == {f"{stem}.tif"}


def test_the_item_of_a_removed_raster_is_no_asset(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    flat = root / "scenes"
    paths = [path.rename(flat / path.name) for path in sorted(item.glob("*.tif"))]
    item.rmdir()
    _add(root, *paths, collection_id="scenes")
    paths[0].unlink()
    assert (flat / "s1_nir.json").is_file()

    _add(root, paths[1], collection_id="scenes", force=True)

    assets = json.loads((flat / "s1_red.json").read_text("utf-8"))["assets"].values()
    assert "s1_nir.json" not in {Path(asset["href"]).name for asset in assets}
    versions = json.loads((flat / "versions.json").read_text("utf-8"))
    assert "s1_nir.json" not in versions["versions"][-1]["assets"]


@pytest.mark.parametrize("together", [True, False])
def test_an_item_id_joins_the_rasters_of_the_collection_directory(
    tmp_path: Path, together: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    paths = [path.rename(root / "scenes" / path.name) for path in sorted(item.glob("*.tif"))]
    item.rmdir()

    for batch in [paths] if together else [[path] for path in paths]:
        _add(root, *batch, collection_id="scenes", item_id="custom")

    [path] = (root / "scenes").rglob("custom.json")
    assets = json.loads(path.read_text("utf-8"))["assets"].values()
    hrefs = {Path(asset["href"]).name for asset in assets if "data" in asset["roles"]}
    assert hrefs == {"s1_nir.tif", "s1_red.tif"}

    _add(root, paths[1], force=True)
    assert list((root / "scenes").glob("s1_red.json")) == []
    after = json.loads(path.read_text("utf-8"))
    assert after["id"] == "custom"
    assert {Path(a["href"]).name for a in after["assets"].values() if "data" in a["roles"]} == hrefs


def test_an_earlier_data_file_that_gets_a_new_name_is_tracked(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    _add(root, item)
    # Another tool can write an item whose data asset has the .tiff suffix.
    (item / "s1_nir.tif").rename(item / "s1_nir.tiff")
    text = (item / "s1.json").read_text("utf-8")
    (item / "s1.json").write_text(text.replace("s1_nir.tif", "s1_nir.tiff"), encoding="utf-8")
    assert _data_file(item) == "s1_nir.tiff"
    _scene(root, None, 800)

    _add(root, item / "s1_red.tif")

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    tracked = versions["versions"][-1]["assets"]
    stac = json.loads((item / "s1.json").read_text("utf-8"))["assets"]
    names = {Path(asset["href"]).name for asset in stac.values() if "data" in asset["roles"]}
    assert "s1_nir.tif" in names
    assert {f"s1/{name}" for name in names} <= tracked.keys()
    assert tracked["s1/s1_nir.tif"]["source_path"] == "s1/s1_nir.tiff"


def test_a_second_add_keeps_the_source_of_each_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000, 300)
    for path in item.glob("*.tif"):
        path.rename(path.with_suffix(".tiff"))
    _add(root, item)
    _scene(root, None, 800)
    (item / "s1_red.tif").replace(item / "s1_red.tiff")

    _add(root, item / "s1_red.tiff")

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    tracked = versions["versions"][-1]["assets"]
    names = ("s1_nir", "s1_red", "s1_tir")
    sources = [tracked[f"s1/{name}.tif"]["source_path"] for name in names]
    assert sources == [f"s1/{name}.tiff" for name in names]


def test_a_forced_add_keeps_the_source_of_a_converted_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    # The .jp2 name sorts before .tif, so its output comes second in a forced add.
    rasterio.shutil.copy(item / "s1_nir.tif", item / "s1_nir.jp2", driver="JP2OpenJPEG")
    (item / "s1_nir.tif").unlink()
    _add(root, item)

    _add(root, item, force=True)

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    tracked = versions["versions"][-1]["assets"]
    assert tracked["s1/s1_nir.tif"]["source_path"] == "s1/s1_nir.jp2"


@pytest.mark.parametrize("replaced", [False, True])
def test_the_source_of_a_converted_raster_follows_the_file(tmp_path: Path, replaced: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    (item / "s1_nir.tif").rename(item / "s1_nir.tiff")
    _add(root, item)
    if replaced:
        # The new s1_nir.tif does not come from s1_nir.tiff.
        _scene(root, 700)
        _add(root, item / "s1_nir.tif")
    else:
        (item / "s1_nir.tiff").unlink()
        _scene(root, None, 800)
        _add(root, item / "s1_red.tif")

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    tracked = versions["versions"][-1]["assets"]
    source = "s1/s1_nir.tif" if replaced else "s1/s1_nir.tiff"
    assert tracked["s1/s1_nir.tif"]["source_path"] == source


def test_an_unchanged_copy_keeps_its_deleted_source(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    path = item / "s1_nir.tif"
    # A COG with statistics is copied, so the output has no provenance tag.
    write_cog(path, item, target=path)
    path.rename(item / "s1_nir.tiff")
    _add(root, item)
    (item / "s1_nir.tiff").unlink()

    _add(root, path, force=True)

    versions = json.loads((root / "scenes" / "versions.json").read_text("utf-8"))
    tracked = versions["versions"][-1]["assets"]
    assert tracked["s1/s1_nir.tif"]["source_path"] == "s1/s1_nir.tiff"


def test_two_rasters_with_one_stem_share_a_worker(tmp_path: Path) -> None:
    flat = tmp_path / "scenes"
    paths = [flat / "a.jp2", flat / "a.tiff", flat / "b.tiff", flat / "s" / "c.tif"]
    paths += [flat / "s" / "d.tif", flat / "s" / "e.parquet", flat / "t" / "f.parquet"]
    options = add_module._PrepareOptions(tmp_path, None, None, False, False, False, frozenset())

    groups = add_module._files_for_one_worker([(path, "scenes") for path in paths], options)

    names = [[path.name for path, _collection in group] for group in groups]
    assert names == [
        ["a.jp2", "a.tiff"],
        ["b.tiff"],
        ["c.tif", "d.tif", "e.parquet"],
        ["f.parquet"],
    ]


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize(
    ("changed", "force"),
    [
        ((None, None, None), True),
        ((200, None, None), False),
        ((None, 800, None), False),
        ((200, 800, None), False),
        ((None, 800, 700), False),
    ],
)
def test_a_second_add_describes_every_raster(
    tmp_path: Path, workers: int, changed: tuple[int | None, ...], force: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000, 300)
    _add(root, item, workers=workers)
    assert _highest(item) == {"s1_nir.tif": 100, "s1_red.tif": 9000, "s1_tir.tif": 300}
    _scene(root, *changed)

    _add(root, item, workers=workers, force=force)

    expected = [new or old for new, old in zip(changed, (100, 9000, 300), strict=True)]
    names = ["s1_nir.tif", "s1_red.tif", "s1_tir.tif"]
    assert _highest(item) == dict(zip(names, expected, strict=True))
    assert _data_file(item) == "s1_nir.tif"
    for name, asset in _raster_assets(item).items():
        assert asset["file:checksum"].endswith(sha256((item / name).read_bytes()).hexdigest())


def test_an_ignored_data_raster_leaves_the_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    _add(root, item)
    (root / ".portolan" / "config.yaml").write_text(
        "ignored_files: ['*_nir.tif']\n", encoding="utf-8"
    )
    _scene(root, None, 800)

    _add(root, item)

    assert _highest(item) == {"s1_red.tif": 800}


def test_the_title_of_an_added_raster_reaches_the_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    _add(root, item)

    add(
        path=item / "s1_red.tif",
        catalog_root=root,
        collection_id="scenes",
        title="Scene one",
        description="Two bands",
        force=True,
    )

    properties = json.loads((item / "s1.json").read_text("utf-8"))["properties"]
    assert (properties["title"], properties["description"]) == ("Scene one", "Two bands")
    assert _data_file(item) == "s1_nir.tif"


@pytest.mark.parametrize(("name", "changed"), [("nir", (800,)), ("red", (None, 800))])
def test_check_fix_refreshes_a_changed_raster(
    tmp_path: Path, name: str, changed: tuple[int | None, ...]
) -> None:
    root = _catalog(tmp_path / "c")
    exact = "statistics:\n  raster_mode: exact\n"
    (root / ".portolan" / "config.yaml").write_text(exact, encoding="utf-8")
    item = _scene(root, 100, 9000)
    _add(root, item)
    path = item / f"s1_{name}.tif"
    before = json.loads((item / "s1.json").read_text("utf-8"))["bbox"]
    _scene(root, *changed)
    with rasterio.open(path, "r+") as raster:
        raster.transform = from_origin(7, 53, 0.001, 0.001)
    # The changed file is a COG already, so only its metadata is stale.
    rasterio.shutil.copy(path, tmp_path / "new.tif", driver="COG")
    (tmp_path / "new.tif").replace(path)

    results = fix_metadata(root, scan_catalog_metadata(root)).results

    assert [(r.file_path.name, r.success) for r in results] == [(path.name, True)]
    assert _highest(item) == {"s1_nir.tif": 100, "s1_red.tif": 9000} | {path.name: 800}
    bbox = json.loads((item / "s1.json").read_text("utf-8"))["bbox"]
    # The item holds the raster that moved and the one that stayed.
    assert before == pytest.approx([5, 51, 6, 52])
    assert bbox == pytest.approx([5, 51, 8, 53])
    assert _data_file(item) == "s1_nir.tif"


def test_the_collection_setting_turns_off_the_statistics_of_each_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    config = root / "scenes" / ".portolan" / "config.yaml"
    config.parent.mkdir()
    config.write_text("statistics:\n  enabled: false\n", encoding="utf-8")

    # The first add has no collection.json yet. The second one reads the red file again.
    for _ in range(2):
        _add(root, item)
        bands = [asset["bands"][0] for asset in _raster_assets(item).values()]
        assert [set(band) for band in bands] == [{"name", "data_type"}] * 2
        _scene(root, 200)


def test_an_item_describes_the_next_raster_after_a_removal(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    with rasterio.open(item / "s1_red.tif", "r+") as raster:
        raster.transform = from_origin(7, 53, 0.002, 0.002)
    _add(root, item)
    nir, red = item / "s1_nir.tif", item / "s1_red.tif"
    thumbnail = thumbnail_path_for(nir)
    thumbnail.write_bytes(b"jpeg")
    _add(root, item, force=True)
    path = item / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    assert document["assets"]["data"]["href"].endswith(nir.name)
    assert thumbnail.name in path.read_text("utf-8")
    document["properties"]["note"] = "Written by a person."
    document["assets"]["s1_red"]["title"] = "The red band"
    shared = {"href": f"https://example.org/{red.name}", "roles": ["data"]}
    document["assets"]["shared"] = shared
    document["assets"]["s1_red"]["bands"][0].update(name="red", description="Reflectance")
    path.write_text(json.dumps(document), encoding="utf-8")

    # No add has seen this file.
    (item / "new.csv").write_text("a\n1\n", encoding="utf-8")

    plan, _skipped = remove_files(paths=[nir], catalog_root=root, dry_run=True)
    gone, _skipped = remove_files(paths=[nir], catalog_root=root)

    assert set(gone) == set(plan) == {nir, thumbnail}
    after = json.loads(path.read_text("utf-8"))
    assert after["assets"].pop("shared") == shared
    names = {Path(asset["href"]).name for asset in after["assets"].values()}
    assert names == {red.name, thumbnail_path_for(red).name}
    assert after["assets"]["data"]["href"].endswith(red.name)
    assert after["assets"]["data"]["title"] == "The red band"
    band = after["assets"]["data"]["bands"][0]
    assert (band["name"], band["description"]) == ("red", "Reflectance")
    assert after["bbox"] == pytest.approx([7, 51, 9, 53])
    assert after["properties"]["proj:transform"][0] == pytest.approx(0.002)
    assert after["properties"]["note"] == "Written by a person."
    assert (after["id"], after["links"]) == (document["id"], document["links"])
    extent = json.loads((root / "scenes" / "collection.json").read_text("utf-8"))["extent"]
    assert extent["spatial"]["bbox"][0] == pytest.approx([7, 51, 9, 53])
    _assert_records_match_the_disk(root)


def test_an_item_describes_the_next_partition_file_after_a_removal(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    partition = root / "v" / "s=1"
    partition.mkdir(parents=True)
    for name, x in (("a", 1), ("b", 20)):
        frame = geopandas.GeoDataFrame(
            {name: [x], "shared": [x]}, geometry=[Point(x, 52)], crs="EPSG:4326"
        )
        frame.to_parquet(partition / f"{name}.parquet")
    _add(root, root / "v")
    path = partition / "s=1.json"
    before = json.loads(path.read_text("utf-8"))
    assert before["bbox"][0] == 1
    properties = before["properties"]
    properties["table:columns"] = [
        {"name": name, "type": "int64", "description": f"Description of {name}"}
        for name in ("a", "shared", "geometry")
    ]
    properties.update({"table:note": "table", "geoparquet:note": "vector", "license": "MIT"})
    path.write_text(json.dumps(before), "utf-8")

    remove_files(paths=[partition / "a.parquet"], catalog_root=root)

    after = json.loads(path.read_text("utf-8"))
    assert after["bbox"] == [20, 52, 20, 52]
    assert after["geometry"] != before["geometry"]
    assert Path(after["assets"]["data"]["href"]).name == "b.parquet"
    assert "a" not in after["properties"]["table:column_statistics"]
    assert "b" in after["properties"]["table:column_statistics"]
    columns = {col["name"]: col for col in after["properties"]["table:columns"]}
    assert "a" not in columns
    assert columns["shared"]["description"] == "Description of shared"
    assert columns["geometry"]["description"] == "Description of geometry"
    assert after["properties"]["table:note"] == "table"
    assert after["properties"]["geoparquet:note"] == "vector"
    assert after["properties"]["license"] == "MIT"
    assert after["links"] == before["links"]
    assert _collection(root)["extent"]["spatial"]["bbox"][0] == [20, 52, 20, 52]
    _assert_records_match_the_disk(root)


@pytest.mark.parametrize("known", [True, False])
@pytest.mark.parametrize("on_disk", [True, False])
def test_a_removal_keeps_the_item_of_a_data_provider(
    tmp_path: Path, known: bool, on_disk: bool
) -> None:
    root = _catalog(tmp_path / "c")
    if not known:
        (root / ".portolan" / "config.yaml").write_text(
            "ignored_files: ['example.json']\n", encoding="utf-8"
        )
    paths = [root / "v" / f"{name}.parquet" for name in ("dutch", "utm")]
    for path in paths:
        _write_vector(path)
    provider = root / "v" / "example.json"
    document = {**_ITEM, "id": "example", "assets": {"data": {"href": "./dutch.parquet"}}}
    provider.write_text(json.dumps(document), encoding="utf-8")
    _add(root, *paths)
    if not on_disk:
        paths[0].unlink()

    gone, _skipped = remove_files(paths=[paths[0]], catalog_root=root)

    assert gone == [paths[0]]
    assert json.loads(provider.read_text("utf-8"))["assets"] == document["assets"]
    assert ("example.json" in _pushed(root, "v")) is known


def test_an_item_stays_when_a_provider_describes_its_next_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    document = {**_ITEM, "id": "red", "assets": {"data": {"href": "./s1_red.tif"}}}
    (item / "red.json").write_text(json.dumps(document), encoding="utf-8")
    _add(root, item)

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert _data_file(item) == "s1_red.tif"
    assert "s1/red.json" in _pushed(root, "scenes")


@pytest.mark.parametrize("companion", ["raster", "geojson"])
def test_a_removal_converts_no_companion(tmp_path: Path, companion: str) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000 if companion == "raster" else None)
    if companion == "geojson":
        frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
        frame.to_file(item / "zones.geojson")
    nir = item / "s1_nir.tif"
    # Only the first raster is added, so the companion is in its source form.
    _add(root, nir)
    before = {p.name: p.read_bytes() for p in item.iterdir() if p.suffix in (".tif", ".geojson")}
    del before[nir.name]
    assert len(before) == 1

    remove_files(paths=[nir], catalog_root=root)

    left = {p.name: p.read_bytes() for p in item.iterdir() if p.suffix != ".json"}
    assert left == before
    _assert_records_match_the_disk(root)


def test_a_later_vector_file_updates_the_item_beside_it(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    zones = item / "zones.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(zones)
    size = zones.stat().st_size
    run_add([item / "s1_nir.tif"], catalog_root=root)
    assert (root / "scenes" / "items.parquet").is_file()
    assert zones.stat().st_size == size

    # This add writes the bbox column.
    run_add([zones], catalog_root=root, force=True)

    assert zones.stat().st_size != size
    recorded = json.loads((item / "s1.json").read_text("utf-8"))["assets"]["zones"]
    assert recorded["file:size"] == zones.stat().st_size
    _assert_records_match_the_disk(root)
    [row] = pq.read_table(root / "scenes" / "items.parquet").to_pylist()
    assert row["assets"]["zones"]["file:size"] == zones.stat().st_size


def test_a_refresh_keeps_the_band_names_of_another_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    _add(root, item / "s1_nir.tif", item_id="nir")
    path = item / "nir.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["s1_red"]["bands"][0].update(name="red", description="Reflectance")
    path.write_text(json.dumps(document), encoding="utf-8")
    _scene(root, None, 800)

    _add(root, item / "s1_red.tif", item_id="red", force=True)

    band = json.loads(path.read_text("utf-8"))["assets"]["s1_red"]["bands"][0]
    assert (band["name"], band["description"]) == ("red", "Reflectance")
    assert band["statistics"]["maximum"] == 800
    _assert_records_match_the_disk(root)


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("is_item", [False, True])
def test_an_add_refuses_an_unlinked_item_destination(
    tmp_path: Path, explicit: bool, is_item: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = item / "s1_nir.tif"
    loose = item / "s1.json"
    loose.write_text(
        json.dumps(_provider("s1", raster.name) if is_item else {"note": "provider"}), "utf-8"
    )
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

    result = run_add([raster], catalog_root=root, item_id="s1" if explicit else None)

    assert len(result.failures) == 1
    assert "--item-id" in result.failures[0].error
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


def _provider(name: str, data: str) -> dict[str, Any]:
    return {
        **_ITEM,
        "id": name,
        "bbox": [0, 0, 0, 0],
        "geometry": {"type": "Point", "coordinates": [0, 0]},
        "properties": {"datetime": "2020-01-01T00:00:00Z", "provider_tag": "keep"},
        "links": [],
        "assets": {"data": {"href": f"./{data}", "roles": ["data"]}},
    }


@pytest.mark.parametrize("explicit_check", [False, True])
def test_rm_preserves_provider_items_until_explicit_repair(
    tmp_path: Path, explicit_check: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    provider = item / "provider.json"
    provider.write_text(json.dumps(_provider("provider", "s1_nir.tif")), "utf-8")
    before = provider.read_bytes()
    _add(root, item / "s1_nir.tif", item_id="own")
    collection = root / "scenes" / "collection.json"

    remove_files(paths=[item / "s1_red.tif"], catalog_root=root)

    assert provider.read_bytes() == before
    links = json.loads(collection.read_text("utf-8"))["links"]
    assert not any(link["rel"] == "item" and "provider.json" in link["href"] for link in links)
    if explicit_check:
        result = CliRunner().invoke(cli, ["check", str(root), "--fix", "--data-scope", "local"])
        assert result.exception is None or isinstance(result.exception, SystemExit)
        links = json.loads(collection.read_text("utf-8"))["links"]
        assert any(link["rel"] == "item" and "provider.json" in link["href"] for link in links), (
            result.output
        )
    else:
        remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)
        assert provider.read_bytes() == before


def test_a_nested_successor_does_not_replace_a_provider(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    _add(root, item, item_id="mine")
    child = item / "child"
    child.mkdir()
    red = (item / "s1_red.tif").rename(child / "s1_red.tif")
    provider = child / "mine.json"
    provider.write_text(json.dumps(_provider("mine", red.name)), "utf-8")
    before = provider.read_bytes()
    path = item / "mine.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["s1_red"]["href"] = f"child/{red.name}"
    path.write_text(json.dumps(document), "utf-8")
    versions = root / "scenes" / "versions.json"
    records = json.loads(versions.read_text("utf-8"))
    assets = records["versions"][-1]["assets"]
    entry = assets.pop(f"s1/{red.name}")
    assets[f"s1/child/{red.name}"] = {**entry, "href": f"scenes/s1/child/{red.name}"}
    versions.write_text(json.dumps(records), "utf-8")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert provider.read_bytes() == before
    after = json.loads(path.read_text("utf-8"))
    assert after["assets"]["data"]["href"] == f"child/{red.name}"
    assert set(item.rglob("*.json")) == {path, provider}


@pytest.mark.parametrize("late_version", [False, True])
def test_an_item_linked_from_an_outer_collection_is_no_asset(
    tmp_path: Path, late_version: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    assert not run_add([item / "s1_nir.tif"], catalog_root=root, item_id="first").failures
    path = item / "first.json"
    document = json.loads(path.read_text("utf-8"))
    if late_version:
        version = document.pop("stac_version")
        document["properties"]["note"] = "x" * 5000
        document["stac_version"] = version
    else:
        document["links"] = [link for link in document["links"] if link["rel"] != "collection"]
    path.write_text(json.dumps(document), "utf-8")
    store = MemoryStore()
    _pushed(root, "scenes", store=store)
    vector = item / "areas.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(vector)

    _legacy_collection(root, item)
    _add(root, vector, force=True)

    assert _pushed(root, "scenes/s1", store=store) == {"areas.parquet"}
    outer = root / "scenes" / "collection.json"
    inner = item / "collection.json"
    other = root / "v" / "dutch.parquet"
    _write_vector(other)
    _add(root, other)
    links_before = {p: json.loads(p.read_text("utf-8"))["links"] for p in (outer, inner, path)}

    remove_files(paths=[other], catalog_root=root)

    assert {p: json.loads(p.read_text("utf-8"))["links"] for p in links_before} == links_before

    inner_before = (item / "versions.json").read_bytes()
    inner_document = json.loads(inner.read_text("utf-8"))
    inner_document["extent"]["spatial"]["bbox"] = [[-10, -10, 10, 10]]
    inner.write_text(json.dumps(inner_document), "utf-8")
    inner_collection_before = inner.read_bytes()

    remove_files(paths=[item / "s1_red.tif"], catalog_root=root)

    assert "s1_red" not in json.loads(path.read_text("utf-8"))["assets"]
    [row] = pq.read_table(outer.parent / "items.parquet").to_pylist()
    assert row["assets"].get("s1_red") is None
    latest = json.loads((outer.parent / "versions.json").read_text("utf-8"))["versions"][-1]
    assert all(not asset["href"].endswith("s1_red.tif") for asset in latest["assets"].values())
    assert (item / "versions.json").read_bytes() == inner_before
    assert inner.read_bytes() == inner_collection_before


@pytest.mark.parametrize("batch", [False, True])
def test_a_flat_vector_push_includes_same_stem_provider_json(tmp_path: Path, batch: bool) -> None:
    root = _catalog(tmp_path / "c")
    vector = root / "v" / "dutch.parquet"
    _write_vector(vector)
    provider = vector.with_suffix(".json")
    provider.write_text(json.dumps(_provider("dutch", vector.name)), "utf-8")
    before = provider.read_bytes()

    sources = [vector]
    if batch:
        other = vector.with_name("utm.parquet")
        _write_vector(other)
        sources.append(other)
    _add(root, *sources)

    assert provider.read_bytes() == before
    assert "dutch.json" in _pushed(root, "v")


def test_cross_collection_cleanup_keeps_same_named_local_asset(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item / "s1_nir.tif", item_id="first")
    vector = root / "v" / "dutch.parquet"
    _write_vector(vector)
    local = vector.with_name("first.json")
    local.write_text('{"author": "local"}', "utf-8")
    _add(root, vector)
    collection = root / "v" / "collection.json"
    data = json.loads(collection.read_text("utf-8"))
    data["assets"]["cross"] = {"href": "../scenes/s1/first.json", "roles": ["metadata"]}
    collection.write_text(json.dumps(data), "utf-8")
    raster = root / "v" / "s1" / "a.tif"
    raster.parent.mkdir()
    raster.write_bytes((item / "s1_nir.tif").read_bytes())

    _add(root, raster, force=True)

    assert "cross" not in json.loads(collection.read_text("utf-8"))["assets"]
    assert "first.json" in _pushed(root, "v")


def test_rm_skips_non_string_data_href(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    _add(root, item)
    path = item / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["malformed"] = {"href": 42, "roles": ["data"]}
    path.write_text(json.dumps(document), "utf-8")

    gone, _ = remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert item / "s1_nir.tif" in gone
    assert not (item / "s1_nir.tif").exists()


def test_an_interrupted_add_does_not_make_an_owned_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    with (
        patch("portolan_cli.finalization._finalize_collection", side_effect=RuntimeError("stop")),
        pytest.raises(RuntimeError, match="stop"),
    ):
        _add(root, item / "s1_nir.tif")
    abandoned = item / "s1.json"
    before = abandoned.read_bytes()
    _add(root, item / "s1_red.tif", item_id="second")
    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)
    remove_files(paths=[item / "s1_red.tif"], catalog_root=root)
    assert abandoned.read_bytes() == before


def test_an_item_id_cannot_replace_a_collection(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = item / "s1_nir.tif"
    vector = item / "areas.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(vector)
    _add(root, vector)
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

    result = run_add([raster], catalog_root=root, item_id="collection", force=True)

    assert len(result.failures) == 1
    assert "collection.json" in result.failures[0].error
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


def test_an_item_linked_from_a_foreign_collection_is_not_owned(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    provider = item / "provider.json"
    foreign = tmp_path / "collection.json"
    document = _provider("provider", "s1_nir.tif")
    document["links"] = [{"rel": "collection", "href": str(foreign)}]
    provider.write_text(json.dumps(document), "utf-8")
    foreign.write_text(
        json.dumps({"type": "Collection", "links": [{"rel": "item", "href": str(provider)}]}),
        "utf-8",
    )
    before = {p: p.read_bytes() for p in (provider, foreign)}
    _add(root, item / "s1_nir.tif", item_id="own")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert {p: p.read_bytes() for p in before} == before


_RANDOM_OPERATION = st.tuples(
    st.sampled_from(["add", "rm"]),
    st.sampled_from(["a", "b", "c"]),
    st.sampled_from([None, "first", "second"]),
    st.booleans(),
)


@settings(max_examples=10, deadline=None)
@given(
    layout=st.sampled_from(["flat-vector", "flat-raster", "scene", "state=1/county=2", "café"]),
    operations=st.lists(_RANDOM_OPERATION, min_size=3, max_size=6),
)
@example(
    "scene",
    [
        ("add", "a", None, True),
        ("add", "a", "first", True),
        ("rm", "b", None, True),
        ("rm", "a", None, True),
    ],
)
@example(
    "flat-vector", [("add", "a", None, True), ("rm", "b", None, True), ("add", "c", None, True)]
)
@example(
    "scene", [("add", "a", "first", False), ("rm", "a", None, False), ("add", "a", None, False)]
)
def test_random_add_and_rm_preserve_unowned_files(
    layout: str, operations: list[tuple[str, str, str | None, bool]]
) -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = _catalog(Path(folder) / "c")
        (root / ".portolan" / "config.yaml").write_text(
            "version: 1\nthumbnails:\n  enabled: false\n", "utf-8"
        )
        flat = layout.startswith("flat")
        vector = layout == "flat-vector"
        directory = root / "v" if flat else root / "v" / layout
        directory.mkdir(parents=True)
        suffix = ".parquet" if vector else ".tif"
        template = Path(folder) / f"template{suffix}"
        if vector:
            geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(template)
        else:
            with rasterio.open(
                template,
                "w",
                driver="COG",
                width=16,
                height=16,
                count=1,
                dtype="uint8",
                crs="EPSG:4326",
                transform=from_origin(5, 52, 0.01, 0.01),
            ) as raster:
                raster.write(np.ones((1, 16, 16), dtype="uint8"))
        sources = {name: directory / f"{name}{suffix}" for name in ("a", "b", "c")}
        for source in sources.values():
            source.write_bytes(template.read_bytes())
        provider_name = "a" if flat else directory.name
        provider = directory / f"{provider_name}.json"
        other = directory / "other.json"
        note = directory / "notes.txt"
        provider.write_text(json.dumps(_provider(provider_name, sources["a"].name)), "utf-8")
        other.write_text(json.dumps(_provider("other", sources["b"].name)), "utf-8")
        note.write_text("publisher notes", "utf-8")
        for action, name, item_id, force in operations:
            target = sources[name]
            if action == "add" and not target.exists():
                target.write_bytes(template.read_bytes())
            protected = {
                path: path.read_bytes()
                for path in [provider, other, note, *sources.values()]
                if path != target and path.exists()
            }
            if action == "add":
                result = run_add(
                    [target], root, item_id=item_id, force=force, generate_thumbnails=False
                )
                assert all("--item-id" in failure.error for failure in result.failures)
            else:
                remove_files(paths=[target], catalog_root=root)
            assert {path: path.read_bytes() for path in protected} == protected
            collection = root / "v" / "collection.json"
            if collection.exists():
                links = json.loads(collection.read_text("utf-8"))["links"]
                assert all(
                    Path(link["href"]).name not in {provider.name, other.name}
                    for link in links
                    if link["rel"] == "item"
                )


def test_an_item_of_a_catalog_below_the_collection_is_used_again(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    county = root / "v" / "state=01" / "county=001"
    county.mkdir(parents=True)
    path = county / "001.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(path)
    _add(root, path, item_id="001")
    collection = root / "v" / "collection.json"
    stac = json.loads(collection.read_text("utf-8"))
    stac["links"] = [link for link in stac["links"] if link["rel"] != "item"]
    stac["links"].append({"rel": "child", "href": "./state=01/catalog.json"})
    collection.write_text(json.dumps(stac), encoding="utf-8")
    below = {"type": "Catalog", "id": "01", "stac_version": "1.1.0", "description": "d"}
    links = [{"rel": "item", "href": "./county=001/001.json"}]
    (county.parent / "catalog.json").write_text(json.dumps({**below, "links": links}), "utf-8")

    result = run_add([path], catalog_root=root, force=True)
    assert not result.failures

    assert [p.name for p in county.glob("*.json")] == ["001.json"]
    assert not any(
        link["rel"] == "item" for link in json.loads(collection.read_text("utf-8"))["links"]
    )
    document = json.loads((county / "001.json").read_text("utf-8"))
    assert (
        next(link["href"] for link in document["links"] if link["rel"] == "parent")
        == "../catalog.json"
    )
    assert pq.read_table(collection.parent / "items.parquet").num_rows == 1


def test_a_provider_item_with_the_name_of_the_directory_stays(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    provider = item / "s1.json"
    document = {**_ITEM, "id": "s1", "assets": {"data": {"href": "./s1_nir.tif"}}}
    provider.write_text(json.dumps(document), encoding="utf-8")
    _add(root, item / "s1_nir.tif", item_id="nir")
    assert provider.read_text("utf-8") == json.dumps(document)

    gone, _skipped = remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert item / "nir.json" in gone
    assert json.loads(provider.read_text("utf-8"))["assets"] == document["assets"]


def test_a_linked_item_with_a_late_stac_version_goes_with_its_data(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    path = item / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    version = document.pop("stac_version")
    document["properties"]["note"] = "x" * 5000
    path.write_text(json.dumps({**document, "stac_version": version}), encoding="utf-8")

    assert untracked_files(root / "scenes", root) == []

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert not path.exists()


def test_an_add_finds_a_changed_file_after_a_removal(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000, 300)
    _add(root, item)
    _scene(root, None, None, 700)

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    # The version keeps the old checksum, so the next add finds the change.
    _add(root, item)
    assert _highest(item) == {"s1_red.tif": 9000, "s1_tir.tif": 700}
    _assert_records_match_the_disk(root)


@pytest.mark.parametrize(
    "kind",
    [
        "Feature",
        "FeatureWithAssets",
        "EmptyVersion",
        "WhitespaceVersion",
        "FeatureCollection",
        "provider",
        "unreadable",
    ],
)
def test_a_stale_item_link_does_not_authorize_overwriting_provider_json(
    tmp_path: Path, kind: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = item / "s1_nir.tif"
    _add(root, raster)
    path = item / "s1.json"
    feature: dict[str, Any] = {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [5, 52]},
    }
    document: dict[str, Any] = (
        feature if kind == "Feature" else {"type": kind, "features": [feature]}
    )
    if kind in {"FeatureWithAssets", "EmptyVersion", "WhitespaceVersion"}:
        document = _provider("s1", raster.name)
        if kind == "FeatureWithAssets":
            del document["stac_version"]
        else:
            document["stac_version"] = "" if kind == "EmptyVersion" else " "
    if kind == "provider":
        document = {"provider": "keep"}
    path.write_text(json.dumps(document) if kind != "unreadable" else "{", "utf-8")
    before = path.read_bytes()

    result = run_add([raster], catalog_root=root, force=True)

    assert len(result.failures) == 1
    assert "--item-id" in result.failures[0].error
    assert path.read_bytes() == before


@pytest.mark.parametrize("foreign", [False, True])
def test_a_symlink_item_link_does_not_transfer_ownership(tmp_path: Path, foreign: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = item / "s1_nir.tif"
    _add(root, raster)
    provider = (tmp_path if foreign else item) / "provider.json"
    provider.write_text(json.dumps(_provider("provider", raster.name)), "utf-8")
    before = provider.read_bytes()
    alias = item / "alias.json"
    try:
        alias.symlink_to(provider)
    except OSError:
        pytest.skip("Symlinks are unavailable")
    collection = root / "scenes" / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    link = {"rel": "item", "href": "./s1/alias.json", "type": "application/geo+json"}
    document["links"].append(link)
    collection.write_text(json.dumps(document), "utf-8")

    other = item.parent / "s2" / "s2.tif"
    other.parent.mkdir()
    other.write_bytes(raster.read_bytes())
    _add(root, other)
    assert provider.read_bytes() == before
    assert alias.is_symlink()
    assert link in json.loads(collection.read_text("utf-8"))["links"]
    _add(root, other, force=True)

    remove_files(paths=[raster], catalog_root=root)

    assert provider.read_bytes() == before
    assert alias.is_symlink()
    assert link in json.loads(collection.read_text("utf-8"))["links"]


@pytest.mark.parametrize("href", ["./%00.json", "../%00.json"])
def test_a_malformed_link_does_not_disown_valid_siblings(tmp_path: Path, href: str) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    _add(root, item)
    collection = root / "scenes" / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    owned = next(link for link in document["links"] if link["rel"] == "item")
    document["links"].insert(0, {"rel": "item", "href": href})
    collection.write_text(json.dumps(document), "utf-8")

    remove_files(paths=[item / "s1_red.tif"], catalog_root=root)

    assert owned in json.loads(collection.read_text("utf-8"))["links"]
    assert "s1_red" not in json.loads((item / "s1.json").read_text("utf-8"))["assets"]


def test_rm_respects_item_links_under_the_published_base(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    assert not run_add([item], catalog_root=root).failures
    catalog = root / "catalog.json"
    document = json.loads(catalog.read_text("utf-8"))
    base = "https://example.org/catalog/"
    document["links"].append({"rel": "self", "href": base + "catalog.json"})
    catalog.write_text(json.dumps(document), "utf-8")
    collection = root / "scenes" / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    owned = next(link for link in document["links"] if link["rel"] == "item")
    owned["href"] = base + "scenes/s1/s1.json"
    provider = item / "provider.json"
    provider.write_text(json.dumps(_provider("provider", "s1_nir.tif")), "utf-8")
    before = provider.read_bytes()
    foreign = {"rel": "item", "href": "https://foreign.org/scenes/s1/provider.json"}
    document["links"].append(foreign)
    collection.write_text(json.dumps(document), "utf-8")

    from portolan_cli.stac_parquet import count_items, generate_items_parquet

    assert count_items(collection.parent) == 1
    assert pq.read_table(generate_items_parquet(collection.parent)).num_rows == 1
    result = CliRunner().invoke(
        cli, ["stac-geoparquet", "--catalog", str(root), "--json", "--collection", "scenes"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["data"]["results"][0]["item_count"] == 1

    remove_files(paths=[item / "s1_red.tif"], catalog_root=root)

    links = json.loads(collection.read_text("utf-8"))["links"]
    assert owned in links
    assert foreign in links
    assert "s1_red" not in json.loads((item / "s1.json").read_text("utf-8"))["assets"]
    [row] = pq.read_table(root / "scenes" / "items.parquet").to_pylist()
    assert row["assets"].get("s1_red") is None
    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)
    assert not (item / "s1.json").exists()
    links = json.loads(collection.read_text("utf-8"))["links"]
    assert owned not in links
    assert foreign in links
    assert provider.read_bytes() == before
    assert not (collection.parent / "items.parquet").exists()
    assert "geoparquet-items" not in json.loads(collection.read_text("utf-8"))["assets"]
    latest = json.loads((collection.parent / "versions.json").read_text("utf-8"))["versions"][-1]
    assert "items.parquet" not in latest["assets"]


@pytest.mark.parametrize("inside_item", [False, True])
def test_successor_preserves_a_metadata_asset_named_data(tmp_path: Path, inside_item: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    _add(root, item)
    notes = (item if inside_item else item.parent) / "notes.txt"
    notes.write_text("publisher notes", "utf-8")
    path = item / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    assets = {
        "primary" if key == "data" else key: asset for key, asset in document["assets"].items()
    }
    metadata = {
        "href": "./notes.txt" if inside_item else "../notes.txt",
        "roles": ["metadata"],
        "title": "Notes",
    }
    assets["data"] = metadata
    document["assets"] = assets
    path.write_text(json.dumps(document), "utf-8")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    after = json.loads(path.read_text("utf-8"))["assets"]
    assert metadata.items() <= after["data"].items()
    assert notes.read_text("utf-8") == "publisher notes"
    assert Path(after["s1_red"]["href"]).name == "s1_red.tif"
    assert after["s1_red"]["roles"] == ["data"]


def test_a_vector_successor_updates_the_primary_geometry_column(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    partition = root / "v" / "s=1"
    partition.mkdir(parents=True)
    for name, column in (("a", "geometry"), ("b", "shape")):
        frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
        if column != "geometry":
            frame = frame.rename_geometry(column)
        frame.to_parquet(partition / f"{name}.parquet")
    _add(root, root / "v")
    path = partition / "s=1.json"
    document = json.loads(path.read_text("utf-8"))
    document["properties"]["table:primary_geometry"] = "geometry"
    document["properties"]["table:columns"] = [{"name": "geometry", "type": "binary"}]
    path.write_text(json.dumps(document), "utf-8")

    remove_files(paths=[partition / "a.parquet"], catalog_root=root)

    properties = json.loads(path.read_text("utf-8"))["properties"]
    assert properties["table:primary_geometry"] == "shape"
    assert "shape" in {column["name"] for column in properties["table:columns"]}


@pytest.mark.parametrize("surviving_field", [False, True])
def test_a_vector_successor_declares_raster_only_if_used(
    tmp_path: Path, surviving_field: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    zones = item / "zones.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(zones)
    _add(root, item / "s1_nir.tif")
    path = item / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    raster_extension = "https://stac-extensions.github.io/raster/v2.0.0/schema.json"
    assert raster_extension in document["stac_extensions"]
    if surviving_field:
        document["assets"]["zones"]["raster:spatial_resolution"] = 10
    path.write_text(json.dumps(document), "utf-8")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    after = json.loads(path.read_text("utf-8"))
    assert Path(after["assets"]["data"]["href"]).name == "zones.parquet"
    assert (raster_extension in after["stac_extensions"]) is surviving_field
    collection = json.loads((item.parent / "collection.json").read_text("utf-8"))
    assert (raster_extension in collection["stac_extensions"]) is surviving_field


def test_rm_last_item_retires_its_mirror(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    assert not run_add([item], catalog_root=root).failures
    collection = item.parent
    output = collection / "items.parquet"
    assert pq.read_table(output).num_rows == 1

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert not output.exists()
    document = json.loads((collection / "collection.json").read_text("utf-8"))
    assert "geoparquet-items" not in document["assets"]
    versions = json.loads((collection / "versions.json").read_text("utf-8"))
    assert "items.parquet" not in versions["versions"][-1]["assets"]


@pytest.mark.parametrize("missing", [False, True])
def test_unreadable_organizing_catalog_preserves_mirror(tmp_path: Path, missing: bool) -> None:
    from portolan_cli.stac_parquet import generate_items_parquet

    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    assert not run_add([item], catalog_root=root).failures
    other = item.parent / "s2" / "s2.tif"
    other.parent.mkdir()
    other.write_bytes((item / "s1_nir.tif").read_bytes())
    assert not run_add([other], catalog_root=root).failures
    collection = item.parent / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    organizing = item.parent / "organizing"
    organizing.mkdir()
    child = organizing / "catalog.json"
    second = next(link for link in document["links"] if link.get("href", "").endswith("s2.json"))
    document["links"].remove(second)
    document["links"].append({"rel": "child", "href": "./organizing/catalog.json"})
    collection.write_text(json.dumps(document), "utf-8")
    child.write_text(
        json.dumps(
            {
                "type": "Catalog",
                "id": "organizing",
                "stac_version": "1.1.0",
                "description": "d",
                "links": [{"rel": "item", "href": "../s2/s2.json"}],
            }
        ),
        "utf-8",
    )
    output = generate_items_parquet(collection.parent)
    assert pq.read_table(output).num_rows == 2
    before = output.read_bytes()
    document = json.loads(collection.read_text("utf-8"))
    document["extent"]["spatial"]["bbox"] = [[-20, -20, 20, 60]]
    document["summaries"]["eo:cloud_cover"] = {"minimum": 1, "maximum": 2}
    collection.write_text(json.dumps(document), "utf-8")
    if missing:
        child.unlink()
    else:
        child.write_text("{", "utf-8")

    from portolan_core.errors import InvalidStacObjectError

    with pytest.raises((ValueError, OSError, InvalidStacObjectError)):
        generate_items_parquet(collection.parent, state=RunState.open(root))

    result = CliRunner().invoke(cli, ["stac-geoparquet", "--catalog", str(root), "--json"])
    assert result.exit_code == 1
    assert "organizing" in result.output
    assert output.read_bytes() == before

    for operation in ("add", "rm"):
        if operation == "add":
            assert not run_add([item / "s1_nir.tif"], catalog_root=root, force=True).failures
        else:
            remove_files(paths=[item / "s1_red.tif"], catalog_root=root)
        after = json.loads(collection.read_text("utf-8"))
        assert after["extent"] == document["extent"]
        assert after["summaries"] == document["summaries"]
        assert output.read_bytes() == before


@pytest.mark.parametrize("mode", ["primary", "secondary", "unchanged", "explicit"])
def test_regular_organizing_catalog_keeps_its_item_and_owner_on_add(
    tmp_path: Path, mode: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 200)
    _add(root, item)
    collection = item.parent
    path = collection / "collection.json"
    document = json.loads(path.read_text("utf-8"))
    year = collection / "2024"
    year.mkdir()
    moved = item.rename(year / item.name)
    item_path = moved / "s1.json"
    document["links"] = [link for link in document["links"] if link["rel"] != "item"]
    document["links"].append({"rel": "child", "href": "./2024/catalog.json"})
    path.write_text(json.dumps(document), "utf-8")
    (year / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "id": "2024",
                "stac_version": "1.1.0",
                "description": "d",
                "links": [{"rel": "item", "href": "./s1/s1.json"}],
            }
        ),
        "utf-8",
    )
    item_doc = json.loads(item_path.read_text("utf-8"))
    for link in item_doc["links"]:
        if link["rel"] == "root":
            link["href"] = "../../../catalog.json"
        if link["rel"] == "collection":
            link["href"] = "../../collection.json"
        if link["rel"] == "parent":
            link["href"] = "../catalog.json"
    item_path.write_text(json.dumps(item_doc), "utf-8")
    versions_path = collection / "versions.json"
    versions = json.loads(versions_path.read_text("utf-8"))
    for version in versions["versions"]:
        version["assets"] = {
            "2024/" + key: {**asset, "href": asset["href"].replace("scenes/s1/", "scenes/2024/s1/")}
            for key, asset in version["assets"].items()
        }
    versions_path.write_text(json.dumps(versions), "utf-8")

    if mode == "explicit":
        (root / ".portolan" / "metadata.yaml").unlink()
        raster = moved / "extra.tif"
        raster.write_bytes((moved / "s1_nir.tif").read_bytes())
        outcome = run_add([raster], catalog_root=root, item_id="s1")
    elif mode == "unchanged":
        raster = moved / "s1_nir.tif"
        outcome = run_add([raster], catalog_root=root)
        assert outcome.added == []
        assert outcome.skipped == [(raster, add_module.SKIP_UNCHANGED)]
    else:
        raster = moved / ("s1_nir.tif" if mode == "primary" else "s1_red.tif")
        outcome = run_add([raster], catalog_root=root, force=True)
    assert not outcome.failures

    assert not (year / "collection.json").exists()
    assert not any(link["rel"] == "item" for link in json.loads(path.read_text("utf-8"))["links"])
    item_after = json.loads(item_path.read_text("utf-8"))
    assert (
        next(link["href"] for link in item_after["links"] if link["rel"] == "parent")
        == "../catalog.json"
    )
    assert pq.read_table(collection / "items.parquet").num_rows == 1
    remove_files(paths=[moved / "s1_red.tif"], catalog_root=root)
    [row] = pq.read_table(collection / "items.parquet").to_pylist()
    assert row["assets"].get("s1_red") is None


def test_rm_keeps_an_unregistered_file_named_items_parquet(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    output = item.parent / "items.parquet"
    output.write_bytes(b"publisher bytes")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert output.read_bytes() == b"publisher bytes"


@pytest.mark.parametrize("registered", ["none", "foreign", "both"])
def test_metadata_repair_keeps_unowned_mirrors(tmp_path: Path, registered: str) -> None:
    root = _catalog(tmp_path / "c")
    vector = root / "v" / "dutch.parquet"
    _write_vector(vector)
    _add(root, vector)
    collection = vector.parent / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    document["portolan:version"] = "0.0.9"
    foreign = {
        "href": "https://example.org/items.parquet",
        "roles": ["collection-mirror"],
        "type": "application/vnd.apache.parquet",
    }
    link = {"rel": "items", "href": foreign["href"], "type": foreign["type"]}
    if registered != "none":
        document.setdefault("assets", {})["geoparquet-items"] = foreign
        document["links"].append(link)
    if registered == "both":
        document["assets"]["local"] = {**foreign, "href": "./items.parquet"}
    collection.write_text(json.dumps(document), "utf-8")
    mirror = vector.parent / "items.parquet"
    mirror.write_bytes(b"publisher bytes")

    result = CliRunner().invoke(
        cli, ["check", str(root), "--metadata", "--fix", "--data-scope", "local"]
    )
    after = json.loads(collection.read_text("utf-8"))

    assert "portolan:version" not in after, result.output
    if registered == "both":
        assert not mirror.exists()
        assert "local" not in after["assets"]
    else:
        assert mirror.read_bytes() == b"publisher bytes"
    if registered != "none":
        assert after["assets"]["geoparquet-items"] == foreign
        assert link in after["links"]


@pytest.mark.parametrize("registration", ["none", "asset", "legacy", "tracked", "foreign-version"])
def test_rm_last_item_preserves_foreign_mirror_registrations(
    tmp_path: Path, registration: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    if registration in {"tracked", "foreign-version"}:
        assert not run_add([item], catalog_root=root).failures
    else:
        _add(root, item)
    collection = item.parent / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    foreign = {
        "href": "./publisher.parquet",
        "roles": ["collection-mirror"],
        "type": "application/vnd.apache.parquet",
    }
    link = {
        "rel": "items",
        "href": "https://example.org/items.parquet",
        "type": foreign["type"],
    }
    document.setdefault("assets", {})["geoparquet-items"] = foreign
    document["links"].append(link)
    if registration == "asset":
        document["assets"]["local"] = {**foreign, "href": "./items.parquet"}
    if registration == "legacy":
        document["links"].append({**link, "href": "./items.parquet"})
    collection.write_text(json.dumps(document), "utf-8")
    versions_path = item.parent / "versions.json"
    if registration == "foreign-version":
        versions = json.loads(versions_path.read_text("utf-8"))
        versions["versions"][-1]["assets"]["items.parquet"]["href"] = "scenes/publisher.parquet"
        versions_path.write_text(json.dumps(versions), "utf-8")
    mirror = item.parent / "items.parquet"
    mirror.write_bytes(b"publisher bytes")

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    after = json.loads(collection.read_text("utf-8"))
    assert after["assets"]["geoparquet-items"] == foreign
    assert link in after["links"]
    latest = json.loads(versions_path.read_text("utf-8"))["versions"][-1]["assets"]
    if registration in {"asset", "legacy", "tracked"}:
        assert not mirror.exists()
        assert "local" not in after["assets"]
        assert {**link, "href": "./items.parquet"} not in after["links"]
        assert "items.parquet" not in latest
    else:
        assert mirror.read_bytes() == b"publisher bytes"
    if registration == "foreign-version":
        assert latest["items.parquet"]["href"] == "scenes/publisher.parquet"


def test_check_records_a_replaced_workbook_owned_by_the_outer_collection(tmp_path: Path) -> None:
    from portolan_cli.add import SKIP_CHANGED_COMPANION, SKIP_COMPANION

    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    book = item / "codebook.xlsx"
    book.write_bytes(b"old workbook")
    _add(root, item)
    outer_versions = item.parent / "versions.json"
    key = "s1/codebook.xlsx"
    old = json.loads(outer_versions.read_text())["versions"][-1]["assets"][key]
    assert old["href"] == "scenes/s1/codebook.xlsx"

    book.unlink()
    inner = item / "dutch.parquet"
    _write_vector(inner)
    _legacy_collection(root, item)
    _add(root, inner, collection_id="scenes/s1")
    inner_versions = item / "versions.json"
    inner_before = inner_versions.read_bytes()
    book.write_bytes(b"old workbook")
    outcome = run_add([book], catalog_root=root, generate_thumbnails=False)
    assert outcome.failures == []
    assert outcome.skipped == [(book, SKIP_COMPANION)]
    assert outcome.mirrors.generated == ["scenes"]
    assert inner_versions.read_bytes() == inner_before

    book.write_bytes(b"replacement workbook")
    outcome = run_add([book], catalog_root=root, generate_thumbnails=False)
    assert outcome.skipped == [(book, SKIP_CHANGED_COMPANION)]
    assert (
        json.loads(outer_versions.read_text())["versions"][-1]["assets"][key]["sha256"]
        == old["sha256"]
    )

    checked = CliRunner().invoke(cli, ["check", "--fix", str(root)])
    updated = json.loads(outer_versions.read_text())["versions"][-1]["assets"][key]
    assert updated["sha256"] == sha256(book.read_bytes()).hexdigest(), checked.output
    assert updated["size_bytes"] == book.stat().st_size
    assert "codebook.xlsx" not in json.loads(inner_versions.read_text())["versions"][-1]["assets"]


@pytest.mark.parametrize("owner", ["outer", "shared", "organizer"])
def test_force_rewrite_records_every_actual_raster_owner(tmp_path: Path, owner: str) -> None:
    from portolan_cli.convert import ConversionStatus

    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    raster = item / "s1_nir.tif"
    _add(root, item)
    outer_versions = item.parent / "versions.json"
    outer_key = "s1/s1_nir.tif"
    outer_data = json.loads(outer_versions.read_text())
    old_record = outer_data["versions"][-1]["assets"][outer_key]
    before = sha256(raster.read_bytes()).hexdigest()
    assert old_record["sha256"] == before

    inner_versions = item / "versions.json"
    if owner == "organizer":
        (item / "catalog.json").write_text(
            json.dumps(
                {
                    "type": "Catalog",
                    "id": "s1",
                    "stac_version": "1.1.0",
                    "description": "Scenes",
                    "links": [{"rel": "item", "href": "s1.json"}],
                }
            )
        )
        # A versioned organizing Catalog can own the asset even if no Collection manifest does.
        outer_data["versions"][-1]["assets"].pop(outer_key)
        outer_versions.write_text(json.dumps(outer_data))
        outer_data["versions"][-1]["assets"] = {raster.name: old_record}
        inner_versions.write_text(json.dumps(outer_data))
    else:
        vector = item / "dutch.parquet"
        _write_vector(vector)
        _legacy_collection(root, item)
        _add(root, vector, collection_id="scenes/s1")
        assert (item / "collection.json").is_file()
        inner_data = json.loads(inner_versions.read_text())
        assert raster.name not in inner_data["versions"][-1]["assets"]
        if owner == "shared":
            inner_data["versions"][-1]["assets"][raster.name] = old_record
            inner_versions.write_text(json.dumps(inner_data))

    outer_before = outer_versions.read_bytes()
    inner_before = inner_versions.read_bytes()
    untracked = raster.with_name("untracked.tif")
    untracked.write_bytes(raster.read_bytes())
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nconversion:\n  cog:\n    compression: LZW\n"
    )
    result = CliRunner().invoke(
        cli,
        [
            "check",
            str(root),
            "--fix",
            "--geo-assets",
            "--force",
            "--workers",
            "1",
            "--json",
        ],
    )
    conversion = json.loads(result.stdout)["data"]["fix"]["conversion"]["conversion"]["results"]
    assert {(Path(record["output"]), record["status"]) for record in conversion} == {
        (raster, ConversionStatus.SUCCESS.value),
        (untracked, ConversionStatus.SUCCESS.value),
    }, result.output
    digest = sha256(raster.read_bytes()).hexdigest()
    assert digest != before
    assert sha256(untracked.read_bytes()).hexdigest() != before
    for manifest, key, owns, previous in (
        (outer_versions, outer_key, owner != "organizer", outer_before),
        (inner_versions, raster.name, owner != "outer", inner_before),
    ):
        records = json.loads(manifest.read_text())["versions"][-1]["assets"]
        if owns:
            assert records[key]["sha256"] == digest
            assert records[key]["size_bytes"] == raster.stat().st_size
            assert {k: v for k, v in records.items() if k != key} == {
                k: v for k, v in json.loads(previous)["versions"][-1]["assets"].items() if k != key
            }
        else:
            assert key not in records
            assert manifest.read_bytes() == previous


@pytest.mark.parametrize("remote_key", ["remote", "new"])
def test_changed_companion_keeps_its_owner_with_a_nested_collection(  # noqa: PLR0915 - compare ownership through both refreshes
    tmp_path: Path, remote_key: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    csv = item / "metadata.csv"
    csv.write_text("label\nold\n", "utf-8")
    _add(root, item)
    inner = item / "dutch.parquet"
    _write_vector(inner)
    csv.unlink()
    _legacy_collection(root, item)
    _add(root, inner, collection_id="scenes/s1")
    item_path = item / "s1.json"
    old_assets = json.loads(item_path.read_text("utf-8"))["assets"]
    csv.write_text("label\nnew value\n", "utf-8")
    result = run_add([csv], catalog_root=root)

    assert not result.failures
    outer = json.loads((item.parent / "versions.json").read_text("utf-8"))["versions"][-1]
    assert outer["assets"]["s1/metadata.csv"]["sha256"] == sha256(csv.read_bytes()).hexdigest()
    inner_assets = json.loads((item / "collection.json").read_text("utf-8"))["assets"]
    assert all(Path(asset["href"]).name != csv.name for asset in inner_assets.values())
    item_assets = json.loads(item_path.read_text("utf-8"))["assets"]
    assert item_assets.keys() == old_assets.keys()
    assert "s1/dutch.parquet" not in outer["assets"]
    assert item_assets["metadata"]["file:checksum"] == "1220" + sha256(csv.read_bytes()).hexdigest()

    document = json.loads(item_path.read_text("utf-8"))
    remote = {"href": "https://example.org/remote.csv", "roles": ["metadata"], "title": "Provider"}
    document["assets"][remote_key] = remote
    nonlocal_asset = {"href": "../publisher.csv", "roles": ["metadata"], "title": "Shared"}
    publisher = item.parent / "publisher.csv"
    publisher.write_text("label\nprovider\n", "utf-8")
    document["assets"]["shared"] = nonlocal_asset
    document["assets"]["stale"] = {"href": "missing.csv", "roles": ["metadata"]}
    item_path.write_text(json.dumps(document), "utf-8")
    new = item / "new.csv"
    new.write_text("label\nnew\n", "utf-8")
    result = run_add([new], catalog_root=root, item_id="s1")

    assert not result.failures
    after = json.loads(item_path.read_text("utf-8"))["assets"]
    assert after.pop("new.csv" if remote_key == "new" else "new")["href"] == new.name
    assert after == document["assets"]
    outer = json.loads((item.parent / "versions.json").read_text("utf-8"))["versions"][-1]
    assert "s1/dutch.parquet" not in outer["assets"]
    assert "s1/new.csv" in outer["assets"]

    # Refreshing the recorded raster must still leave the inner collection's vector independent.
    assert not run_add([item / "s1_nir.tif"], catalog_root=root, force=True).failures
    outer = json.loads((item.parent / "versions.json").read_text("utf-8"))["versions"][-1]
    assert "s1/dutch.parquet" not in outer["assets"]
    after = json.loads(item_path.read_text("utf-8"))["assets"]
    assert all(Path(asset["href"]).name != inner.name for asset in after.values())
    assert after[remote_key] == remote
    assert after["shared"] == nonlocal_asset
    assert "stale" not in after
    assert publisher.read_text("utf-8") == "label\nprovider\n"
    assert any(asset["href"].removeprefix("./") == new.name for asset in after.values())


@pytest.mark.parametrize("related", [False, True])
def test_inner_refresh_does_not_update_unrelated_outer_version_key(
    tmp_path: Path, related: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    inner = directory / "dutch.parquet"
    _write_vector(inner)
    _legacy_collection(root, directory)
    _add(root, inner, collection_id="scenes/s1")
    outer_item = directory / "s1.json"
    if related:
        document = json.loads(outer_item.read_text("utf-8"))
        document["assets"]["inner"] = {
            "href": inner.name,
            "roles": ["data"],
            "file:checksum": "1220" + "0" * 64,
            "file:size": 4,
        }
        outer_item.write_text(json.dumps(document), "utf-8")
    before = outer_item.read_bytes()
    versions = directory.parent / "versions.json"
    document = json.loads(versions.read_text("utf-8"))
    record = {"href": "scenes/publisher.parquet", "sha256": "0" * 64, "size_bytes": 4}
    document["versions"][-1]["assets"]["s1/dutch.parquet"] = record
    versions.write_text(json.dumps(document), "utf-8")

    assert not run_add([inner], catalog_root=root, force=True).failures

    assert (
        json.loads(versions.read_text("utf-8"))["versions"][-1]["assets"]["s1/dutch.parquet"]
        == record
    )
    assert outer_item.read_bytes() == before


@pytest.mark.parametrize("keep_directory", [False, True])
def test_rm_keep_does_not_retrack_mirror(tmp_path: Path, keep_directory: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    assert not run_add([item], catalog_root=root).failures
    directory = item.parent
    mirror = directory / "items.parquet"
    before = mirror.read_bytes()
    files = {path for path in directory.rglob("*") if path.is_file()}

    remove_files(paths=[directory if keep_directory else mirror], catalog_root=root, keep=True)

    assert mirror.read_bytes() == before
    assert all(path.is_file() for path in files)
    latest = json.loads((directory / "versions.json").read_text("utf-8"))["versions"][-1]
    assert "items.parquet" not in latest["assets"]
    if keep_directory:
        assert latest["assets"] == {}
    else:
        assert "s1/s1_nir.tif" in latest["assets"]


@pytest.mark.parametrize("repair", [False, True])
def test_refresh_keeps_a_publisher_file_at_the_mirror_path(tmp_path: Path, repair: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    output = item.parent / "items.parquet"
    output.write_bytes(b"publisher bytes")

    if repair:
        CliRunner().invoke(
            cli, ["check", str(root), "--metadata", "--fix", "--data-scope", "local"]
        )
    else:
        assert not run_add([item / "s1_nir.tif"], catalog_root=root, force=True).failures

    assert output.read_bytes() == b"publisher bytes"
    document = json.loads((item.parent / "collection.json").read_text("utf-8"))
    assert not any(
        asset.get("href") == "./items.parquet" for asset in document.get("assets", {}).values()
    )


def test_add_registers_local_mirror_without_replacing_foreign_registration(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    collection = item.parent / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    foreign = {
        "href": "https://example.org/items.parquet",
        "roles": ["collection-mirror"],
        "type": "application/vnd.apache.parquet",
    }
    link = {"rel": "items", "href": foreign["href"], "type": foreign["type"]}
    document["assets"] = {"geoparquet-items": foreign}
    document["links"].append(link)
    collection.write_text(json.dumps(document), "utf-8")

    assert not run_add([item / "s1_nir.tif"], catalog_root=root, force=True).failures

    after = json.loads(collection.read_text("utf-8"))
    assert after["assets"]["geoparquet-items"] == foreign
    assert link in after["links"]
    [local] = [asset for asset in after["assets"].values() if asset["href"] == "./items.parquet"]
    assert local["roles"] == ["collection-mirror"]
    assert pq.read_table(item.parent / "items.parquet").num_rows == 1


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("item_id", [None, "custom"])
def test_explicit_same_batch_companion_uses_the_item_collection_license(
    tmp_path: Path, reverse: bool, item_id: str | None
) -> None:
    root = _catalog(tmp_path / "c")
    first = _scene(root, 100)
    _add(root, first)
    (root / ".portolan" / "metadata.yaml").unlink()
    second = first.parent / "s2"
    second.mkdir()
    raster = second / "s2.tif"
    raster.write_bytes((first / "s1_nir.tif").read_bytes())
    companion = second / "attributes.csv"
    companion.write_text("label\nscene\n", "utf-8")

    paths = [companion, raster] if reverse else [raster, companion]
    result = run_add(paths, catalog_root=root, item_id=item_id)

    assert not result.failures
    item = json.loads((second / f"{item_id or 's2'}.json").read_text("utf-8"))
    assert (second / item["assets"]["attributes"]["href"]).resolve() == companion.resolve()
    assert not (second / "collection.json").exists()


def test_recorded_companion_outside_owner_is_refused(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    notes = item / "notes.parquet"
    pq.write_table(pa.table({"label": ["old"]}), notes)
    _add(root, item)
    collection = item.parent
    other = root / "b"
    item.rename(other)
    document_path = collection / "collection.json"
    document = json.loads(document_path.read_text("utf-8"))
    for link in document["links"]:
        if link["rel"] == "item":
            link["href"] = "../b/s1.json"
    document_path.write_text(json.dumps(document), "utf-8")
    notes = other / notes.name
    pq.write_table(pa.table({"label": ["new value"]}), notes)
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

    result = run_add([notes], catalog_root=root, force=True)

    assert len(result.failures) == 1
    assert "not inside collection" in result.failures[0].error
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


@pytest.mark.parametrize("layout", ["same", "child", "sibling"])
@pytest.mark.parametrize("operation", ["companion", "raster", "remove"])
def test_changed_shared_companion_refreshes_every_owned_item(  # noqa: PLR0915 - shared layout and operation assertions
    tmp_path: Path, layout: str, operation: str
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    csv = item / "metadata.csv"
    csv.write_text("label\nold\n", "utf-8")
    _add(root, item)
    first = item / "s1.json"
    second = item / "custom.json"
    document = json.loads(first.read_text("utf-8"))
    document["id"] = "custom"
    if layout != "same":
        second = (item / "child" if layout == "child" else item.parent / "s2") / second.name
        second.parent.mkdir()
        prefix = "../" if layout == "child" else "../s1/"
        for asset in document["assets"].values():
            asset["href"] = prefix + asset["href"]
    second.write_text(json.dumps(document), "utf-8")
    collection = item.parent / "collection.json"
    data = json.loads(collection.read_text("utf-8"))
    data["links"].append({"rel": "item", "href": second.relative_to(item.parent).as_posix()})
    collection.write_text(json.dumps(data), "utf-8")
    if operation == "remove":
        from portolan_cli.stac_parquet import generate_stac_geoparquet

        assert not generate_stac_geoparquet(root, "scenes").errors
        provider = second.parent / "publisher.json"
        provider.write_text('{"provider": "keep"}', "utf-8")
        removed, _ = remove_files(paths=[csv], catalog_root=root)
        assert csv in removed
        assert not csv.exists()
        assert provider.read_text("utf-8") == '{"provider": "keep"}'
        for path in (first, second):
            assert "metadata" not in json.loads(path.read_text("utf-8"))["assets"]
        rows = pq.read_table(item.parent / "items.parquet").to_pylist()
        assert len(rows) == 2
        assert all(
            "metadata" not in row["assets"] or row["assets"]["metadata"] is None for row in rows
        )
        return
    if operation == "raster":
        raster = item / "s1_nir.tif"
        _scene(root, 200)
        result = run_add([raster], catalog_root=root, force=True)
        assert not result.failures
        checksum = "1220" + sha256(raster.read_bytes()).hexdigest()
        for path in (first, second):
            assert (
                json.loads(path.read_text("utf-8"))["assets"]["data"]["file:checksum"] == checksum
            )
        rows = pq.read_table(item.parent / "items.parquet").to_pylist()
        assert len(rows) == 2
        assert {row["assets"]["data"]["file:checksum"] for row in rows} == {checksum}
        return
    csv.write_text("label\nnew value\n", "utf-8")

    assert not run_add([csv], catalog_root=root).failures

    checksum = "1220" + sha256(csv.read_bytes()).hexdigest()
    for path in (first, second):
        asset = json.loads(path.read_text("utf-8"))["assets"]["metadata"]
        assert asset["file:checksum"] == checksum
        assert asset["file:size"] == csv.stat().st_size
    rows = pq.read_table(item.parent / "items.parquet").to_pylist()
    assert len(rows) == 2
    assert {row["assets"]["metadata"]["file:checksum"] for row in rows} == {checksum}


@pytest.mark.parametrize("same_document", [False, True])
def test_shared_raster_and_companion_refresh_both_collection_mirrors(  # noqa: PLR0914, PLR0915 - linked owner and mirror assertions
    tmp_path: Path, same_document: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    raster = directory / "s1_nir.tif"
    csv = directory / "metadata.csv"
    csv.write_text("label\nold\n", "utf-8")
    _add(root, directory)
    inner = directory / "dutch.parquet"
    _write_vector(inner)
    _legacy_collection(root, directory)
    _add(root, inner, collection_id="scenes/s1")
    first = directory / "s1.json"
    second = directory / "child" / "custom.json"
    second.parent.mkdir()
    document = json.loads(first.read_text("utf-8"))
    document["id"] = "custom"
    document["properties"] = {
        key: value
        for key, value in document["properties"].items()
        if not key.startswith(("proj:", "raster:"))
    }
    document["stac_extensions"] = [
        url
        for url in document["stac_extensions"]
        if not any(prefix in url for prefix in ("/projection/", "/raster/"))
    ]
    for asset in document["assets"].values():
        asset["href"] = "../" + asset["href"]
    second.write_text(json.dumps(document), "utf-8")
    manifest = directory / "collection.json"
    document = json.loads(manifest.read_text("utf-8"))
    document["links"].append(
        {"rel": "item", "href": first.name if same_document else "child/custom.json"}
    )
    manifest.write_text(json.dumps(document), "utf-8")
    outer_versions = json.loads((directory.parent / "versions.json").read_text("utf-8"))
    version_path = directory / "versions.json"
    versions = json.loads(version_path.read_text("utf-8"))
    versions["versions"][-1]["assets"][raster.name] = outer_versions["versions"][-1]["assets"][
        "s1/s1_nir.tif"
    ]
    version_path.write_text(json.dumps(versions), "utf-8")

    assert not run_add([csv], catalog_root=root, force=True).failures
    _scene(root, 200)
    with rasterio.open(raster, "r+") as data:
        data.transform = from_origin(7, 53, 0.002, 0.002)
    assert not run_add([raster], catalog_root=root, force=True).failures

    checksum = sha256(raster.read_bytes()).hexdigest()
    for owner, key in ((directory, raster.name), (directory.parent, "s1/s1_nir.tif")):
        [row] = pq.read_table(owner / "items.parquet").to_pylist()
        assert row["assets"]["data"]["file:checksum"] == "1220" + checksum
        document = json.loads((owner / "collection.json").read_text("utf-8"))
        extent = document["extent"]["spatial"]["bbox"][0]
        assert extent[2:] == pytest.approx([9, 53])
        latest = json.loads((owner / "versions.json").read_text("utf-8"))["versions"][-1]
        assert latest["assets"][key]["sha256"] == checksum

    for path in (first, first if same_document else second):
        document = json.loads(path.read_text("utf-8"))
        assert document["bbox"] == pytest.approx([7, 51, 9, 53])
        assert document["properties"]["proj:transform"][0] == pytest.approx(0.002)
        assert document["geometry"]["coordinates"][0][2] == pytest.approx([9, 53])
        assert any("/projection/" in url for url in document["stac_extensions"])
        assert any("/raster/" in url for url in document["stac_extensions"])

    if not same_document:
        config = directory / ".portolan" / "config.yaml"
        config.parent.mkdir(exist_ok=True)
        config.write_text("statistics:\n  enabled: false\n", "utf-8")
        config.with_name("metadata.yaml").write_text(
            "defaults:\n  raster:\n    nodata: -2\n", "utf-8"
        )
        assert not run_add([raster], catalog_root=root, force=True).failures
        [row] = pq.read_table(directory / "items.parquet").to_pylist()
        for band in (
            row["assets"]["data"]["bands"][0],
            json.loads(second.read_text("utf-8"))["assets"]["data"]["bands"][0],
        ):
            assert band.get("statistics") is None
            assert band["nodata"] == -2
        assert (
            json.loads(first.read_text("utf-8"))["assets"]["data"]["bands"][0]["statistics"][
                "maximum"
            ]
            == 200
        )
        assert sha256(raster.read_bytes()).hexdigest() == checksum
        before = version_path.read_bytes()
        mirror_before = (directory / "items.parquet").read_bytes()
        assert not run_add([raster], catalog_root=root, force=True).failures
        assert version_path.read_bytes() == before
        assert (directory / "items.parquet").read_bytes() == mirror_before
    else:
        document = json.loads(first.read_text("utf-8"))
        document["assets"]["data"]["title"] = "Authored after publishing"
        first.write_text(json.dumps(document), "utf-8")
        assert not run_add([raster], catalog_root=root, force=True).failures
        [row] = pq.read_table(directory / "items.parquet").to_pylist()
        assert row["assets"]["data"]["title"] == "Authored after publishing"

    provider = second.parent / "provider.json"
    provider.write_text('{"provider": "keep"}', "utf-8")
    remove_files(paths=[csv], catalog_root=root)

    assert not csv.exists()
    assert provider.read_text("utf-8") == '{"provider": "keep"}'
    for owner, key in ((directory, csv.name), (directory.parent, "s1/metadata.csv")):
        [row] = pq.read_table(owner / "items.parquet").to_pylist()
        assert "metadata" not in row["assets"]
        latest = json.loads((owner / "versions.json").read_text("utf-8"))["versions"][-1]
        assert key not in latest["assets"]
    for path in (first, first if same_document else second):
        assert "metadata" not in json.loads(path.read_text("utf-8"))["assets"]


def _mirror_with_foreign_version(root: Path) -> tuple[Path, dict[str, Any]]:
    item = _scene(root, 100)
    assert not run_add([item], catalog_root=root).failures
    versions = item.parent / "versions.json"
    data = json.loads(versions.read_text("utf-8"))
    record: dict[str, Any] = data["versions"][-1]["assets"]["items.parquet"]
    record["href"] = "scenes/publisher.parquet"
    versions.write_text(json.dumps(data), "utf-8")
    return item, record


@pytest.mark.parametrize("occupied", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_mirror_version_destination_conflict(tmp_path: Path, occupied: bool, dry_run: bool) -> None:
    from portolan_cli.stac_parquet import generate_stac_geoparquet

    root = _catalog(tmp_path / "c")
    item, _ = _mirror_with_foreign_version(root)
    directory = item.parent
    mirror = directory / "items.parquet"
    if not occupied:
        mirror.unlink()
    before = {p: p.read_bytes() for p in directory.rglob("*") if p.is_file()}

    result = generate_stac_geoparquet(root, "scenes", dry_run=dry_run)

    assert result.errors
    assert "publisher.parquet" in result.errors[0][1]
    assert {p: p.read_bytes() for p in directory.rglob("*") if p.is_file()} == before


@pytest.mark.parametrize("keep", [False, True])
def test_explicit_rm_legacy_mirror_with_surviving_item(tmp_path: Path, keep: bool) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    assert not run_add([item], catalog_root=root).failures
    directory = item.parent
    collection = directory / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    document["assets"] = {}
    local = {"rel": "items", "href": "./items.parquet", "type": "application/vnd.apache.parquet"}
    foreign = {**local, "href": "https://example.org/items.parquet"}
    document["links"].extend([local, foreign])
    collection.write_text(json.dumps(document), "utf-8")
    mirror = directory / "items.parquet"
    before = mirror.read_bytes()

    result = CliRunner().invoke(
        cli, ["rm", "--portolan-dir", str(root), "--keep" if keep else "--force", str(mirror)]
    )
    assert result.exit_code == 0, result.output

    if keep:
        assert mirror.read_bytes() == before
    else:
        assert not mirror.exists()
    links = json.loads(collection.read_text("utf-8"))["links"]
    assert foreign in links
    if not keep:
        assert local not in links
    latest = json.loads((directory / "versions.json").read_text("utf-8"))["versions"][-1]
    assert "items.parquet" not in latest["assets"]
    assert (item / "s1.json").exists()


@pytest.mark.parametrize("dry_run", [False, True])
def test_mirror_preview_refuses_unowned_destination(tmp_path: Path, dry_run: bool) -> None:
    from portolan_cli.validation.fixers import FIXERS

    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    mirror = item.parent / "items.parquet"
    mirror.write_bytes(b"publisher bytes")

    args = ["stac-geoparquet", "--catalog", str(root), "--collection", "scenes"]
    if dry_run:
        args.append("--dry-run")
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 1, result.output
    assert "without a local mirror registration" in result.output
    [fix] = FIXERS["item_mirror"](root, dry_run)
    assert "without a local mirror registration" in fix.message
    assert mirror.read_bytes() == b"publisher bytes"


@pytest.mark.parametrize("flat", [False, True])
@pytest.mark.parametrize("secondary", [False, True])
def test_refresh_keeps_recorded_document_path_and_id(
    tmp_path: Path, flat: bool, secondary: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 9000)
    if flat:
        for path in directory.glob("*.tif"):
            path.rename(directory.parent / path.name)
        directory = directory.parent
    paths = sorted(directory.glob("*.tif"))
    _add(root, *paths, item_id="custom", collection_id="scenes")
    original = directory / "custom.json"
    document = original.rename(directory / "named-differently.json")
    collection = root / "scenes" / "collection.json"
    collection.write_text(
        collection.read_text("utf-8").replace("custom.json", document.name), "utf-8"
    )

    assert not run_add([paths[int(secondary)]], catalog_root=root, force=True).failures

    assert not original.exists()
    assert json.loads(document.read_text("utf-8"))["id"] == "custom"
    assert {
        p.name
        for p in directory.glob("*.json")
        if json.loads(p.read_text("utf-8")).get("type") == "Feature"
    } == {document.name}
    companion = directory / "new.csv"
    companion.write_text("label\nnew\n", "utf-8")
    assert not run_add([companion], catalog_root=root, item_id="custom").failures
    assert json.loads(document.read_text("utf-8"))["assets"]["new"]["href"] == companion.name


def test_companion_conflicting_version_key_refuses_before_item_write(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    companion = directory / "notes.csv"
    companion.write_text("label\nnew\n", "utf-8")
    versions_path = directory.parent / "versions.json"
    data = json.loads(versions_path.read_text("utf-8"))
    data["versions"][-1]["assets"]["s1/notes.csv"] = {
        "href": "scenes/publisher.csv",
        "sha256": "0" * 64,
        "size_bytes": 4,
    }
    versions_path.write_text(json.dumps(data), "utf-8")
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

    result = run_add([companion], catalog_root=root, item_id="s1")

    assert len(result.failures) == 1
    assert "publisher.csv" in result.failures[0].error
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before


def test_retiring_mirror_preserves_conflicting_version_key_and_local_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item, record = _mirror_with_foreign_version(root)
    directory = item.parent
    versions = directory / "versions.json"
    mirror = directory / "items.parquet"
    before = mirror.read_bytes()

    remove_files(paths=[item / "s1_nir.tif"], catalog_root=root)

    assert mirror.read_bytes() == before
    assert (
        json.loads(versions.read_text("utf-8"))["versions"][-1]["assets"]["items.parquet"] == record
    )


def test_rm_missing_legacy_mirror_with_surviving_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100)
    _add(root, item)
    directory = item.parent
    collection = directory / "collection.json"
    document = json.loads(collection.read_text("utf-8"))
    local = {"rel": "items", "href": "./items.parquet", "type": "application/vnd.apache.parquet"}
    foreign = {**local, "href": "../publisher/items.parquet"}
    document["links"].extend([local, foreign])
    collection.write_text(json.dumps(document), "utf-8")
    mirror = directory / "items.parquet"

    removed, _ = remove_files(paths=[mirror], catalog_root=root)

    assert removed == [mirror]
    links = json.loads(collection.read_text("utf-8"))["links"]
    assert local not in links
    assert foreign in links
    assert not mirror.exists()


@pytest.mark.parametrize("flat", [False, True])
def test_ordinary_companion_uses_recorded_raster_owner_license(tmp_path: Path, flat: bool) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    raster = directory / "s1_nir.tif"
    if flat:
        raster = raster.rename(directory.parent / raster.name)
        directory = directory.parent
    _add(root, raster, collection_id="scenes", item_id="custom")
    from portolan_cli.stac_parquet import generate_stac_geoparquet

    assert not generate_stac_geoparquet(root, "scenes").errors
    (root / ".portolan" / "metadata.yaml").unlink()
    companion = directory / "attributes.csv"
    companion.write_text("label\nscene\n", "utf-8")

    assert not run_add([companion], catalog_root=root).failures

    document = json.loads((directory / "custom.json").read_text("utf-8"))
    assert document["assets"]["attributes"]["href"] == companion.name
    assert not (directory != root / "scenes" and (directory / "collection.json").exists())


def test_spatial_csv_keeps_its_inferred_collection_in_raster_batch(tmp_path: Path) -> None:
    from portolan_core.errors import NestedCollectionError

    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    points = directory / "points.csv"
    points.write_text("label,latitude,longitude\na,52,5\nb,53,6\n", "utf-8")

    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    with pytest.raises(NestedCollectionError, match="scenes/s1"):
        run_add([directory], catalog_root=root)
    assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before
    _legacy_collection(root, directory.parent)
    _legacy_collection(root, directory)
    assert not run_add([directory], catalog_root=root).failures

    document = json.loads((directory / "collection.json").read_text("utf-8"))
    assert document["id"] == "scenes/s1"
    assert document["assets"]["points"]["href"] == "./points.parquet"


@pytest.mark.parametrize(("suffix", "separator"), [("csv", ","), ("tsv", "\t")])
def test_explicit_spatial_table_item_uses_raster_collection(
    tmp_path: Path, suffix: str, separator: str
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    points = directory / f"points.{suffix}"
    points.write_text(
        "\n".join(
            separator.join(row)
            for row in (("label", "latitude", "longitude"), ("a", "52", "5"), ("b", "53", "6"))
        )
        + "\n",
        encoding="utf-8",
    )

    result = CliRunner().invoke(
        cli,
        [
            "add",
            str(points),
            "--portolan-dir",
            str(root),
            "--item-id",
            "points",
            "--no-thumbnails",
        ],
    )

    assert result.exit_code == 0, result.output
    item = json.loads((directory / "points.json").read_text())
    assert item["id"] == "points"
    assert item["collection"] == "scenes"
    assert (directory / "points.parquet").is_file()
    collection = json.loads((directory.parent / "collection.json").read_text())
    assert {
        link["href"].removeprefix("./") for link in collection["links"] if link["rel"] == "item"
    } == {"s1/points.json", "s1/s1.json"}
    latest = json.loads((directory.parent / "versions.json").read_text())["versions"][-1]
    assert latest["assets"]["s1/points.parquet"]["href"] == "scenes/s1/points.parquet"
    assert not (directory / "collection.json").exists()


@pytest.mark.parametrize("explicit", [True, False])
def test_explicit_companion_cannot_capture_nested_collection_asset(
    tmp_path: Path, explicit: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    vector = directory / "dutch.parquet"
    _write_vector(vector)
    csv = directory / "attributes.csv"
    csv.write_text("label\ninner\n", "utf-8")
    _legacy_collection(root, directory)
    _add(root, vector, collection_id="scenes/s1")
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}

    result = run_add(
        [csv] if explicit else [directory / "s1_nir.tif", csv],
        catalog_root=root,
        item_id="s1" if explicit else None,
        force=True,
    )

    assert len(result.failures) == 1
    assert "scenes/s1" in result.failures[0].error
    if explicit:
        assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before
    else:
        inner = directory / "collection.json"
        assert inner.read_bytes() == before[inner]
        outer = json.loads((directory / "s1.json").read_text("utf-8"))
        assert all(asset["href"] != csv.name for asset in outer["assets"].values())


@pytest.mark.parametrize("kind", ["csv", "raster"])
@pytest.mark.parametrize("matching", [True, False])
def test_explicit_item_id_takes_precedence_over_filename(
    tmp_path: Path, kind: str, matching: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    raster = directory / "s1_nir.tif"
    _add(root, raster, item_id="custom", collection_id="scenes")
    occupied = directory / "custom.json"
    renamed = directory / "renamed.json"
    original = json.loads(occupied.read_text("utf-8"))
    other = {
        **original,
        "id": "other",
        "assets": {"data": {"href": "https://example.org/other.tif", "roles": ["data"]}},
    }
    occupied.write_text(json.dumps(other), "utf-8")
    collection = directory.parent / "collection.json"
    data = json.loads(collection.read_text("utf-8"))
    if matching:
        renamed.write_text(json.dumps(original), "utf-8")
        data["links"].append({"rel": "item", "href": "s1/renamed.json"})
        collection.write_text(json.dumps(data), "utf-8")
    source = raster if kind == "raster" else directory / "new.csv"
    if kind == "csv":
        source.write_text("label\nnew\n", "utf-8")
    else:
        _scene(root, 200)
    before = occupied.read_bytes()

    result = run_add([source], catalog_root=root, item_id="custom", force=True)

    current = json.loads(occupied.read_text("utf-8"))
    assert current["id"] == other["id"]
    assert current["assets"] == other["assets"]
    if matching:
        assert not result.failures
        document = json.loads(renamed.read_text("utf-8"))
        assert document["id"] == "custom"
        [asset] = [
            asset
            for asset in document["assets"].values()
            if asset["href"].removeprefix("./") == source.name
        ]
        assert asset["file:checksum"] == "1220" + sha256(source.read_bytes()).hexdigest()
    else:
        assert occupied.read_bytes() == before
        assert len(result.failures) == 1
        assert "custom.json" in result.failures[0].error
        assert not renamed.exists()


@pytest.mark.parametrize("href", ["./%00.csv", "../%00.csv"])
def test_malformed_asset_href_does_not_hide_valid_owned_assets(tmp_path: Path, href: str) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    csv = directory / "metadata.csv"
    csv.write_text("label\nold\n", "utf-8")
    _add(root, directory)
    item = directory / "s1.json"
    data = json.loads(item.read_text("utf-8"))
    data["assets"]["invalid"] = {"href": href, "roles": ["metadata"]}
    item.write_text(json.dumps(data), "utf-8")
    csv.write_text("label\nnew value\n", "utf-8")
    inner = directory / "dutch.parquet"
    _write_vector(inner)

    assert not run_add([csv], catalog_root=root).failures
    _legacy_collection(root, directory)
    assert not run_add([inner], catalog_root=root).failures
    assets = json.loads(item.read_text("utf-8"))["assets"]
    assert assets["metadata"]["file:checksum"] == "1220" + sha256(csv.read_bytes()).hexdigest()
    assert assets["invalid"] == data["assets"]["invalid"]
    raster = directory / "s1_nir.tif"
    assert not run_add([raster], catalog_root=root, force=True).failures
    refreshed = json.loads(item.read_text("utf-8"))
    assert (
        refreshed["assets"]["metadata"]["file:checksum"]
        == "1220" + sha256(csv.read_bytes()).hexdigest()
    )
    refreshed["assets"]["invalid"] = data["assets"]["invalid"]
    item.write_text(json.dumps(refreshed), "utf-8")

    removed, _ = remove_files(paths=[raster], catalog_root=root)
    assert raster in removed
    assert not raster.exists()
    assert csv.read_text("utf-8") == "label\nnew value\n"


def test_rm_can_remove_a_symlink_with_an_unresolvable_target(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    link = directory / "loop.txt"
    link.symlink_to(link.name)
    raster = directory / "s1_nir.tif"
    before = raster.read_bytes()

    removed, _ = remove_files(paths=[link], catalog_root=root)

    assert removed == [link]
    assert not link.is_symlink()
    assert raster.read_bytes() == before


@pytest.mark.parametrize("primary_key", ["data", "primary"])
def test_secondary_refresh_keeps_a_nonlocal_primary(tmp_path: Path, primary_key: str) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 9000)
    _add(root, directory)
    primary = directory / "s1_nir.tif"
    shared = primary.rename(directory.parent / "shared.tif")
    path = directory / "s1.json"
    before = json.loads(path.read_text("utf-8"))
    primary_asset = before["assets"].pop("data")
    primary_asset["href"] = "../shared.tif"
    before["assets"] = {primary_key: primary_asset, **before["assets"]}
    before["properties"]["note"] = "Authored"
    before["note"] = "Authored top-level field"
    before["links"].append({"rel": "via", "href": "https://example.org", "title": "Source"})
    before["assets"]["s1_red"]["title"] = "Red"
    before["assets"]["s1_red"]["bands"][0]["name"] = "red"
    path.write_text(json.dumps(before), "utf-8")
    shared_bytes = shared.read_bytes()
    _scene(root, None, 800)
    red = directory / "s1_red.tif"
    with rasterio.open(red, "r+") as data:
        data.transform = from_origin(7, 53, 0.002, 0.002)

    assert not run_add([red], catalog_root=root, force=True).failures

    after = json.loads(path.read_text("utf-8"))
    assert after["assets"][primary_key] == primary_asset
    assert (
        next(key for key, asset in after["assets"].items() if "data" in asset["roles"])
        == primary_key
    )
    assert after["bbox"] == pytest.approx([5, 51, 9, 53])
    assert after["properties"]["proj:transform"] == before["properties"]["proj:transform"]
    assert after["properties"]["note"] == "Authored"
    assert after["note"] == before["note"]
    assert before["links"][-1] in after["links"]
    assert after["assets"]["s1_red"]["title"] == "Red"
    band = after["assets"]["s1_red"]["bands"][0]
    assert band["name"] == "red"
    assert band["statistics"]["maximum"] == 800
    assert shared.read_bytes() == shared_bytes


@pytest.mark.parametrize(
    ("colocated", "role"), [(False, "metadata"), (True, "metadata"), (True, "source")]
)
def test_raster_statistics_follow_the_asset_when_data_key_is_reserved(
    tmp_path: Path, colocated: bool, role: str
) -> None:
    root, path, document = _added_scene_document(tmp_path)
    directory = path.parent
    assets = document["assets"]
    provider_href = "provider.csv" if colocated else "../provider.csv"
    metadata = {
        "href": provider_href,
        "roles": [role],
        "title": "Provider",
    }
    if colocated:
        (directory / "provider.csv").write_text("name\nprovider\n", "utf-8")
    primary = assets.pop("data")
    document["assets"] = {"nir": primary, **assets, "data": metadata}
    path.write_text(json.dumps(document), "utf-8")
    _scene(root, 200)

    assert not run_add([directory / "s1_nir.tif"], catalog_root=root, force=True).failures

    assert _highest(directory) == {"s1_nir.tif": 200, "s1_red.tif": 9000}
    after = json.loads(path.read_text("utf-8"))["assets"]
    assert after["data"]["roles"] == metadata["roles"]
    assert after["data"]["title"] == metadata["title"]
    assert (directory / after["data"]["href"]).resolve() == (directory / provider_href).resolve()
    assert after["nir"]["href"] == primary["href"]


@pytest.mark.parametrize("shared_primary", [False, True])
def test_batch_refresh_updates_shared_references_in_prepared_items(
    tmp_path: Path, shared_primary: bool
) -> None:
    root = _catalog(tmp_path / "c")
    first = _scene(root, 100)
    _add(root, first)
    second = first.parent / "s2"
    second.mkdir()
    raster = first / "s1_nir.tif"
    other = second / "s2_nir.tif"
    other.write_bytes(raster.read_bytes())
    _add(root, other)
    path = second / "s2.json"
    document = json.loads(path.read_text("utf-8"))
    shared = json.loads((first / "s1.json").read_text("utf-8"))["assets"]["data"]
    key = "data" if shared_primary else "shared"
    if shared_primary:
        document["assets"]["secondary"] = document["assets"].pop("data")
    document["assets"][key] = {**shared, "href": "../s1/s1_nir.tif", "title": "Shared"}
    document["properties"]["description"] = "Authored"
    path.write_text(json.dumps(document), "utf-8")
    _scene(root, 800)
    with rasterio.open(raster, "r+") as data:
        data.transform = from_origin(7, 53, 0.002, 0.002)

    assert not run_add([raster, other], catalog_root=root, force=True).failures

    checksum = "1220" + sha256(raster.read_bytes()).hexdigest()
    after = json.loads(path.read_text("utf-8"))
    asset = after["assets"][key]
    assert asset["file:checksum"] == checksum
    assert asset["file:size"] == raster.stat().st_size
    assert asset["bands"][0]["statistics"]["maximum"] == 800
    assert asset["title"] == "Shared"
    assert after["properties"]["description"] == "Authored"
    assert after["bbox"] == pytest.approx([5, 51, 9, 53])
    rows = pq.read_table(first.parent / "items.parquet").to_pylist()
    assert (
        next(row for row in rows if row["id"] == "s2")["assets"][key]["file:checksum"] == checksum
    )


def test_rm_leaves_external_companion_and_repairs_links(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)
    provider = tmp_path / "provider.txt"
    provider.write_text("authored", "utf-8")
    path = directory / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["provider"] = {"href": "../../../provider.txt", "roles": ["metadata"]}
    path.write_text(json.dumps(document), "utf-8")

    removed, _ = remove_files(paths=[directory / "s1_nir.tif"], catalog_root=root)

    assert path in removed
    assert provider.read_text("utf-8") == "authored"
    collection = json.loads((directory.parent / "collection.json").read_text("utf-8"))
    assert not any(link["rel"] == "item" for link in collection["links"])


def test_rm_ignores_unresolvable_secondary_when_selecting_successor(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 9000)
    _add(root, directory)
    link = directory / "loop.tif"
    link.symlink_to(link.name)
    path = directory / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["loop"] = {"href": link.name, "roles": ["data"]}
    path.write_text(json.dumps(document), "utf-8")

    removed, _ = remove_files(paths=[directory / "s1_nir.tif"], catalog_root=root)

    assert directory / "s1_nir.tif" in removed
    assert _data_file(directory) == "s1_red.tif"
    assert link.is_symlink()


@pytest.mark.parametrize("dry_run", [True, False])
def test_rm_directory_reports_each_path_once(tmp_path: Path, dry_run: bool) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    _add(root, directory)

    removed, _ = remove_files(paths=[directory], catalog_root=root, dry_run=dry_run)

    assert removed.count(directory / "s1.json") == 1
    assert len(removed) == len(set(removed))


@pytest.mark.parametrize("only_secondary", [False, True])
def test_batch_refresh_keeps_a_colocated_shared_reference(
    tmp_path: Path, only_secondary: bool
) -> None:
    root = _catalog(tmp_path / "c")
    item = _scene(root, 100, 9000)
    directory = item.parent
    primary, secondary = [file.rename(directory / file.name) for file in sorted(item.glob("*.tif"))]
    _add(root, primary, secondary, collection_id="scenes")
    path = secondary.with_suffix(".json")
    document = json.loads(path.read_text("utf-8"))
    asset = json.loads(primary.with_suffix(".json").read_text("utf-8"))["assets"]["data"]
    key = "data" if only_secondary else "shared"
    if only_secondary:
        document["assets"]["secondary"] = document["assets"].pop("data")
    document["assets"][key] = {**asset, "title": "Shared"}
    path.write_text(json.dumps(document), "utf-8")
    changed = _scene(root, 800)
    (changed / primary.name).replace(primary)
    before = primary.read_bytes()

    paths = [secondary] if only_secondary else [primary, secondary]
    assert not run_add(paths, catalog_root=root, force=True).failures

    updated = json.loads(path.read_text("utf-8"))["assets"][key]
    assert updated["title"] == "Shared"
    if only_secondary:
        assert primary.read_bytes() == before
        assert updated["file:checksum"] == asset["file:checksum"]
    else:
        assert updated["file:checksum"] == "1220" + sha256(primary.read_bytes()).hexdigest()


@pytest.mark.parametrize("primary_first", [False, True])
def test_flat_batch_refresh_keeps_original_primary_and_asset_metadata(
    tmp_path: Path, primary_first: bool
) -> None:
    root = _catalog(tmp_path / "c")
    nested = _scene(root, 100, 9000)
    directory = nested.parent
    primary = (nested / "s1_red.tif").rename(directory / "z.tif")
    secondary = (nested / "s1_nir.tif").rename(directory / "a.tif")
    _add(root, primary, collection_id="scenes", item_id="scene")
    path = directory / "scene.json"
    document = json.loads(path.read_text("utf-8"))
    for asset in document["assets"].values():
        asset["title"] = Path(asset["href"]).stem
        asset["provider:detail"] = asset["title"]
    path.write_text(json.dumps(document), "utf-8")
    before = {
        key: asset for key, asset in document["assets"].items() if asset["href"].endswith(".tif")
    }
    assert {Path(asset["href"]).name for asset in before.values()} == {"a.tif", "z.tif"}

    _scene(root, 800, 12000)
    (nested / "s1_red.tif").replace(primary)
    (nested / "s1_nir.tif").replace(secondary)
    with rasterio.open(primary, "r+") as data:
        data.transform = from_origin(7, 53, 0.002, 0.002)
    paths = [primary, secondary] if primary_first else [secondary, primary]
    assert not run_add(paths, catalog_root=root, force=True, workers=2).failures

    after = json.loads(path.read_text("utf-8"))
    assert after["assets"]["data"]["href"] == before["data"]["href"]
    assert Path(before["data"]["href"]).name == "z.tif"
    for key, asset in before.items():
        assert after["assets"][key]["title"] == asset["title"]
        assert after["assets"][key]["provider:detail"] == asset["provider:detail"]
    assert after["bbox"] == pytest.approx([5, 51, 9, 53])
    assert {
        Path(asset["href"]).name: asset["bands"][0]["statistics"]["maximum"]
        for asset in after["assets"].values()
        if asset["href"].endswith(".tif")
    } == {"a.tif": 800, "z.tif": 12000}


def test_refresh_published_item_uses_local_asset_hrefs(tmp_path: Path) -> None:
    root, path, document = _added_scene_document(tmp_path)
    directory = path.parent
    document["links"] = [
        {"rel": "self", "href": "https://example.invalid/scenes/s1/s1.json"},
        {"rel": "root", "href": "https://example.invalid/catalog.json"},
        {"rel": "via", "href": "https://example.org/source", "title": "Source"},
        *[link for link in document["links"] if link["rel"] not in ("self", "root")],
    ]
    document["assets"]["s1_red"]["title"] = "Authored red"
    path.write_text(json.dumps(document), "utf-8")
    _scene(root, 200)

    with patch(
        "urllib3.PoolManager.request", side_effect=AssertionError("network access")
    ) as remote:
        assert not run_add([directory / "s1_nir.tif"], catalog_root=root, force=True).failures
    remote.assert_not_called()
    after = json.loads(path.read_text("utf-8"))
    assert after["assets"]["data"]["href"] == document["assets"]["data"]["href"]
    assert after["assets"]["s1_red"]["href"] == document["assets"]["s1_red"]["href"]
    assert after["assets"]["s1_red"]["title"] == "Authored red"
    assert document["links"][2] in after["links"]
    assert (
        next(link["href"] for link in after["links"] if link["rel"] == "root")
        == "../../catalog.json"
    )


@pytest.mark.parametrize("mode", ["disabled", "enabled", "failed"])
def test_refresh_raster_drops_absent_measured_band_fields(tmp_path: Path, mode: str) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    raster = directory / "s1_nir.tif"
    with rasterio.open(raster, "r+") as data:
        data.nodata = -1
    _add(root, directory)
    path = directory / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    band = document["assets"]["data"]["bands"][0]
    assert band["nodata"] == -1
    assert band["statistics"]["maximum"] == 100
    band.update(name="nir", description="Authored band")
    path.write_text(json.dumps(document), "utf-8")
    if mode == "disabled":
        (root / ".portolan" / "config.yaml").write_text(
            "version: 1\nstatistics:\n  enabled: false\n", "utf-8"
        )
    elif mode == "failed":
        (root / ".portolan" / "config.yaml").write_text(
            "version: 1\nstatistics:\n  raster_mode: exact\n", "utf-8"
        )
    _scene(root, 200)

    if mode == "failed":
        with patch(
            "portolan_cli.preparation.extract_band_statistics", side_effect=OSError("bad stats")
        ):
            assert not run_add([raster], catalog_root=root, force=True).failures
    else:
        assert not run_add([raster], catalog_root=root, force=True).failures

    after = json.loads(path.read_text("utf-8"))["assets"]["data"]["bands"][0]
    assert "nodata" not in after
    assert after["name"] == "nir"
    assert after["description"] == "Authored band"
    if mode == "disabled":
        assert "statistics" not in after
    else:
        assert after["statistics"]["maximum"] == (100 if mode == "failed" else 200)


def test_refresh_linked_vector_primary_updates_footprint_and_count(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = root / "v" / "first"
    directory.mkdir(parents=True)
    vector = directory / "points.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(vector)
    _add(root, vector, collection_id="v")
    path = directory / "first.json"
    linked = directory.parent / "second" / "second.json"
    linked.parent.mkdir()
    document = json.loads(path.read_text("utf-8"))
    document["id"] = "second"
    document["assets"]["data"].update(href="../first/points.parquet", title="Shared")
    document["properties"]["description"] = "Authored"
    document["properties"]["table:row_count"] = 1
    document["properties"]["table:columns"] = [
        {"name": "geometry", "type": "binary", "description": "Authored geometry"}
    ]
    linked.write_text(json.dumps(document), "utf-8")
    collection = directory.parent / "collection.json"
    manifest = json.loads(collection.read_text("utf-8"))
    manifest["links"].append({"rel": "item", "href": "second/second.json"})
    collection.write_text(json.dumps(manifest), "utf-8")
    geopandas.GeoDataFrame(geometry=[Point(7, 51), Point(9, 53)], crs="EPSG:4326").to_parquet(
        vector
    )

    assert not run_add([vector], catalog_root=root, force=True).failures

    after = json.loads(linked.read_text("utf-8"))
    assert after["bbox"] == pytest.approx([7, 51, 9, 53])
    assert after["properties"]["geoparquet:feature_count"] == 2
    assert after["properties"]["table:row_count"] == 2
    assert (
        next(
            column["description"]
            for column in after["properties"]["table:columns"]
            if column["name"] == "geometry"
        )
        == "Authored geometry"
    )
    assert after["properties"]["description"] == "Authored"
    assert after["assets"]["data"]["title"] == "Shared"
    assert (
        after["assets"]["data"]["file:checksum"] == "1220" + sha256(vector.read_bytes()).hexdigest()
    )
    rows = pq.read_table(directory.parent / "items.parquet").to_pylist()
    assert next(row for row in rows if row["id"] == "second")["geoparquet:feature_count"] == 2
    assert json.loads(collection.read_text("utf-8"))["extent"]["spatial"]["bbox"][
        0
    ] == pytest.approx([7, 51, 9, 53])


def test_refresh_vector_after_ignored_raster_drops_obsolete_extension(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    vector = directory / "points.parquet"
    geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(vector)
    _add(root, directory / "s1_nir.tif")
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nignored_files: ['*.tif']\n", "utf-8"
    )

    _add(root, vector, collection_id="scenes", force=True)

    after = json.loads((directory / "s1.json").read_text("utf-8"))
    assert "raster:spatial_resolution" not in after["properties"]
    assert not any("/raster/" in url for url in after["stac_extensions"])


@pytest.mark.parametrize("colocated", [False, True])
def test_secondary_refresh_keeps_null_geometry(tmp_path: Path, colocated: bool) -> None:
    root, path, document = _added_scene_document(tmp_path)
    directory = path.parent
    document["geometry"] = None
    document.pop("bbox")
    if not colocated:
        document["assets"]["data"]["href"] = "../shared.tif"
        (directory / "s1_nir.tif").rename(directory.parent / "shared.tif")
    path.write_text(json.dumps(document), "utf-8")
    _scene(root, None, 200)

    assert not run_add([directory / "s1_red.tif"], catalog_root=root, force=True).failures

    after = json.loads(path.read_text("utf-8"))
    assert after["geometry"] is None
    assert "bbox" not in after
    assert after["assets"]["data"]["href"] == document["assets"]["data"]["href"]


def test_linked_refresh_reads_tracked_assets_once_per_owner(tmp_path: Path) -> None:
    from portolan_cli.preparation import refresh_linked_items

    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 200)
    _add(root, directory)
    other = directory.parent / "s2" / "s2_nir.tif"
    other.parent.mkdir()
    other.write_bytes((directory / "s1_nir.tif").read_bytes())
    _add(root, other, collection_id="scenes")
    linked = directory / "linked.json"
    document = json.loads((directory / "s1.json").read_text("utf-8"))
    document["id"] = "linked"
    linked.write_text(json.dumps(document), "utf-8")
    collection = directory.parent / "collection.json"
    manifest = json.loads(collection.read_text("utf-8"))
    manifest["links"].append({"rel": "item", "href": "s1/linked.json"})
    collection.write_text(json.dumps(manifest), "utf-8")
    state = RunState.open(root)
    prepared = [
        prepare_item(path=file, catalog_root=root, collection_id="scenes", state=state)
        for file in (directory / "s1_nir.tif", other)
    ]
    measured = {file.resolve() for item in prepared for file, _, _ in item.asset_files.values()}
    with (
        patch.object(state, "tracked_assets", wraps=state.tracked_assets) as tracked,
        patch.object(
            state, "require_local_asset_key", wraps=state.require_local_asset_key
        ) as validate,
    ):
        refresh_linked_items(prepared, state)
    assert tracked.call_count == 1
    assert validate.call_count == len(measured)


@pytest.mark.parametrize("case", ["other_collection", "converted", "converted_unlisted", "visual"])
def test_flat_batch_refresh_preserves_recorded_raster_identity(tmp_path: Path, case: str) -> None:
    root = _catalog(tmp_path / "c")
    nested = _scene(root, 100, 9000)
    directory = nested.parent
    primary = (nested / "s1_red.tif").rename(directory / "z.tif")
    source = (nested / "s1_nir.tif").rename(
        directory / ("a.tiff" if case.startswith("converted") else "a.tif")
    )
    _add(root, primary, collection_id="scenes")
    if case.startswith("converted"):
        _add(root, source, collection_id="scenes", force=True)
    path = directory / "z.json"
    document = json.loads(path.read_text("utf-8"))
    secondary = source.with_suffix(".tif")
    key = next(k for k, a in document["assets"].items() if Path(a["href"]).name == secondary.name)
    document["assets"]["provider-band"] = document["assets"].pop(key)
    if case == "converted_unlisted":
        document["assets"] = {
            k: a for k, a in document["assets"].items() if Path(a["href"]).name != source.name
        }
    for key in ("data", "provider-band"):
        document["assets"][key].update(title=key, **{"provider:detail": key})
    if case == "visual":
        document["assets"]["provider-band"]["roles"] = ["visual"]
    path.write_text(json.dumps(document), "utf-8")

    _scene(root, 800, 12000)
    (nested / "s1_nir.tif").replace(source)
    if case == "other_collection":
        other = root / "other" / primary.name
        other.parent.mkdir()
        (nested / "s1_red.tif").replace(other)
        _add(root, other, collection_id="other")
        paths = [source, other]
    else:
        (nested / "s1_red.tif").replace(primary)
        paths = [primary, source]
    assert not run_add(
        paths, catalog_root=root, force=True, reconvert=case.startswith("converted"), workers=2
    ).failures

    after = json.loads(path.read_text("utf-8"))["assets"]
    for key in ("data", "provider-band"):
        assert after[key]["href"] == document["assets"][key]["href"]
        assert after[key]["title"] == key
        assert after[key]["provider:detail"] == key
        assert after[key]["roles"] == document["assets"][key]["roles"]
    assert after["provider-band"]["bands"][0]["statistics"]["maximum"] == 800
    if case == "other_collection":
        assert after["data"]["bands"][0]["statistics"]["maximum"] == 9000
    else:
        assert after["data"]["bands"][0]["statistics"]["maximum"] == 12000


def test_refresh_raster_secondary_of_vector_keeps_asset_grid_extension(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    vector = directory / "dutch.parquet"
    _write_vector(vector)
    _add(root, vector, collection_id="scenes")
    path = directory / "s1.json"
    before = json.loads(path.read_text("utf-8"))
    assert any("/raster/" in url for url in before["stac_extensions"])
    assert _raster_assets(directory)["s1_nir.tif"]["raster:spatial_resolution"] == pytest.approx(
        0.001
    )
    before["stac_extensions"].append("https://example.org/authored/schema.json")
    path.write_text(json.dumps(before), "utf-8")

    _add(root, directory / "s1_nir.tif", force=True)

    after = json.loads(path.read_text("utf-8"))
    assert after["assets"]["data"]["href"] == before["assets"]["data"]["href"]
    assert "raster:spatial_resolution" not in after["properties"]
    assert any("/raster/" in url for url in after["stac_extensions"])
    assert _raster_assets(directory)["s1_nir.tif"]["raster:spatial_resolution"] == pytest.approx(
        0.001
    )
    assert "https://example.org/authored/schema.json" in after["stac_extensions"]


def test_force_refresh_unchanged_shared_raster_uses_current_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _catalog(tmp_path / "c")
    metadata = root / ".portolan" / "metadata.yaml"
    metadata.write_text("license: CC-BY-4.0\ndefaults:\n  raster:\n    nodata: -1\n", "utf-8")
    directory = _scene(root, 100)
    _add(root, directory)
    path = directory / "s1.json"
    linked = directory.parent / "s2" / "s2.json"
    linked.parent.mkdir()
    document = json.loads(path.read_text("utf-8"))
    document["id"] = "s2"
    document["assets"]["data"]["href"] = "../s1/s1_nir.tif"
    linked.write_text(json.dumps(document), "utf-8")
    collection = directory.parent / "collection.json"
    manifest = json.loads(collection.read_text("utf-8"))
    manifest["links"].append({"rel": "item", "href": "s2/s2.json"})
    collection.write_text(json.dumps(manifest), "utf-8")
    assert document["assets"]["data"]["bands"][0]["nodata"] == -1
    assert document["assets"]["data"]["bands"][0]["statistics"]["maximum"] == 100
    metadata.write_text("license: CC-BY-4.0\n", "utf-8")
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nstatistics:\n  enabled: false\n", "utf-8"
    )
    raster = directory / "s1_nir.tif"
    checksum = sha256(raster.read_bytes()).hexdigest()

    monkeypatch.chdir(root)
    result = CliRunner().invoke(cli, ["add", str(raster), "--force"], catch_exceptions=False)
    assert result.exit_code == 0, result.output

    assert sha256(raster.read_bytes()).hexdigest() == checksum
    for item in (path, linked):
        band = json.loads(item.read_text("utf-8"))["assets"]["data"]["bands"][0]
        assert "statistics" not in band
        assert "nodata" not in band
    for row in pq.read_table(directory.parent / "items.parquet").to_pylist():
        band = row["assets"]["data"]["bands"][0]
        assert band.get("statistics") is None
        assert band.get("nodata") is None

    linked_before = linked.read_bytes()
    versions = directory.parent / "versions.json"
    version_before = versions.read_bytes()
    mirror_before = (directory.parent / "items.parquet").read_bytes()
    result = CliRunner().invoke(cli, ["add", str(raster), "--force"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert linked.read_bytes() == linked_before
    assert versions.read_bytes() == version_before
    assert (directory.parent / "items.parquet").read_bytes() == mirror_before


def test_cached_refresh_clears_absent_secondary_statistics(tmp_path: Path) -> None:
    root, path, document = _added_scene_document(tmp_path)
    directory = path.parent
    assert document["assets"]["s1_red"]["bands"][0]["statistics"]["maximum"] == 9000
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nstatistics:\n  raster_mode: cached\n", "utf-8"
    )
    _scene(root, None, 200)
    with rasterio.open(directory / "s1_red.tif") as data:
        assert "STATISTICS_MAXIMUM" not in data.tags(1)

    _add(root, directory / "s1_nir.tif", force=True)

    band = json.loads(path.read_text("utf-8"))["assets"]["s1_red"]["bands"][0]
    assert "statistics" not in band


def test_cached_refresh_does_not_shift_statistics_between_bands(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    secondary = directory / "s1_red.tif"
    with rasterio.open(directory / "s1_nir.tif") as data:
        profile = data.profile
    profile.update(count=2)
    with rasterio.open(secondary, "w", **profile) as data:
        data.write(np.full((1000, 1000), 10, dtype="int16"), 1)
        data.write(np.full((1000, 1000), 20, dtype="int16"), 2)
    _add(root, directory)
    path = directory / "s1.json"
    before = json.loads(path.read_text("utf-8"))["assets"]["s1_red"]["bands"]
    assert [band["statistics"]["maximum"] for band in before] == [10, 20]
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nstatistics:\n  raster_mode: cached\n", "utf-8"
    )
    with rasterio.open(secondary, "w", **profile) as data:
        data.write(np.full((1000, 1000), 30, dtype="int16"), 1)
        data.write(np.full((1000, 1000), 40, dtype="int16"), 2)
        data.update_tags(
            2,
            STATISTICS_MINIMUM="40",
            STATISTICS_MAXIMUM="40",
            STATISTICS_MEAN="40",
            STATISTICS_STDDEV="0",
        )

    _add(root, directory / "s1_nir.tif", force=True)

    first, second = json.loads(path.read_text("utf-8"))["assets"]["s1_red"]["bands"]
    assert "statistics" not in first
    assert second["statistics"]["maximum"] == 40


def test_successor_keeps_explicit_nondata_roles(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100, 200)
    provider = directory / "provider.csv"
    provider.write_text("name\nprovider\n", "utf-8")
    _add(root, directory / "s1_nir.tif")
    path = directory / "s1.json"
    document = json.loads(path.read_text("utf-8"))
    document["assets"]["provider"]["roles"] = ["metadata"]
    document["assets"]["visual-band"] = {
        **document["assets"]["s1_red"],
        "roles": ["visual"],
        "title": "Authored alias",
    }
    document["assets"]["source-band"] = {**document["assets"]["s1_red"], "roles": ["source"]}
    path.write_text(json.dumps(document), "utf-8")

    remove_files(paths=[directory / "s1_nir.tif"], catalog_root=root)

    after = json.loads(path.read_text("utf-8"))
    assert after["assets"]["source-band"]["roles"] == ["source"]
    assert after["assets"]["provider"]["roles"] == ["metadata"]
    assert after["assets"]["visual-band"]["roles"] == ["visual"]
    assert after["assets"]["visual-band"]["title"] == "Authored alias"
    assert after["assets"]["data"]["roles"] == ["data"]
    remove_files(paths=[directory / "s1_red.tif"], catalog_root=root)
    assert not path.exists()
    assert provider.read_text("utf-8") == "name\nprovider\n"


def test_batch_never_adopts_another_sources_output(tmp_path: Path) -> None:
    from portolan_cli import api

    root = _catalog(tmp_path / "c")
    directory = root / "v"
    directory.mkdir()
    occupied = directory / "a.parquet"
    frame = geopandas.GeoDataFrame({"value": [1]}, geometry=[Point(5, 52)], crs="EPSG:4326")
    sibling = directory / "0.parquet"
    frame.to_parquet(sibling)
    _add(root, sibling, collection_id="v")
    sibling_before = sibling.read_bytes()
    frame.to_parquet(occupied)
    before = occupied.read_bytes()
    sources = [directory / name for name in ("a.geojson", "z.geojson")]
    for source in sources:
        frame.to_file(source)

    with patch.object(api, "partition_vector_file", return_value=[]) as partition:
        _add(root, *sources, collection_id="v")

    assert occupied.read_bytes() == before
    assert sibling.read_bytes() == sibling_before
    assert {call.args[0] for call in partition.call_args_list} == {
        directory / "a-geojson.parquet",
        directory / "z.parquet",
    }
    assert occupied.name not in {
        Path(asset["href"]).name for asset in _collection(root)["assets"].values()
    }
    version = json.loads((directory / "versions.json").read_text("utf-8"))
    assert occupied.name not in version["versions"][-1]["assets"]


def test_batch_refresh_keeps_deferred_companion_identity(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    nested = _scene(root, 100)
    raster = (nested / "s1_nir.tif").rename(nested.parent / "a.tif")
    companion = raster.with_suffix(".csv")
    companion.write_text("value\n1\n", "utf-8")
    _add(root, raster, collection_id="scenes")
    path = raster.with_suffix(".json")
    document = json.loads(path.read_text("utf-8"))
    key = next(
        k for k, asset in document["assets"].items() if Path(asset["href"]).name == companion.name
    )
    authored = document["assets"].pop(key)
    authored.update(title="Authored", roles=["metadata"], **{"provider:detail": "keep"})
    document["assets"]["provider-table"] = authored
    path.write_text(json.dumps(document), "utf-8")
    companion.write_text("value\n2\n", "utf-8")

    _add(root, raster, companion, force=True)

    after = json.loads(path.read_text("utf-8"))["assets"]
    assert {k for k, asset in after.items() if Path(asset["href"]).name == companion.name} == {
        "provider-table"
    }
    assert after["provider-table"]["title"] == "Authored"
    assert after["provider-table"]["roles"] == ["metadata"]
    assert after["provider-table"]["provider:detail"] == "keep"
    assert (
        after["provider-table"]["file:checksum"]
        == "1220" + sha256(companion.read_bytes()).hexdigest()
    )


def test_output_first_reconversion_describes_final_raster(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = _scene(root, 100)
    source = (directory / "s1_nir.tif").rename(directory / "a.tiff")
    _add(root, source, collection_id="scenes")
    output = source.with_suffix(".tif")
    _scene(root, 200)
    (directory / "s1_nir.tif").replace(source)
    with rasterio.open(source, "r+") as raster:
        raster.transform = from_origin(7, 53, 0.002, 0.002)

    _add(root, output, source, force=True, reconvert=True, workers=2)

    after = json.loads((directory / "s1.json").read_text("utf-8"))
    assert after["bbox"] == pytest.approx([7, 51, 9, 53])
    assert after["properties"]["proj:transform"][:6] == pytest.approx([0.002, 0, 7, 0, -0.002, 53])
    assert after["assets"]["data"]["bands"][0]["statistics"]["maximum"] == 200
    assert (
        after["assets"]["data"]["file:checksum"] == "1220" + sha256(output.read_bytes()).hexdigest()
    )


@pytest.mark.parametrize("parquet_first", [True, False])
@pytest.mark.parametrize("workers", [1, 2])
def test_same_stem_collection_batch_uses_ranked_keys(
    tmp_path: Path, parquet_first: bool, workers: int
) -> None:
    root = _catalog(tmp_path / "c")
    directory = root / "v"
    directory.mkdir()
    parquet = directory / "roads.parquet"
    fgb = directory / "roads.fgb"
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
    frame.to_parquet(parquet)
    frame.to_file(fgb)
    paths = [parquet, fgb] if parquet_first else [fgb, parquet]

    _add(root, *paths, collection_id="v", workers=workers)

    assets = _collection(root)["assets"]
    assert Path(assets["roads"]["href"]).name == parquet.name
    assert Path(assets["roads.fgb"]["href"]).name == fgb.name


@pytest.mark.parametrize("roads_first", [True, False])
@pytest.mark.parametrize("multiple_sources", [False, True])
def test_collection_batch_preserves_conversion_source_role(
    tmp_path: Path, roads_first: bool, multiple_sources: bool
) -> None:
    root = _catalog(tmp_path / "c")
    directory = root / "v"
    directory.mkdir()
    roads = directory / "roads.parquet"
    other = directory / "z.parquet"
    source = directory / "roads.geojson"
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
    frame.to_parquet(roads)
    frame.to_parquet(other)
    frame.to_file(source)
    if multiple_sources:
        frame.to_file(directory / "roads.gpkg")

    paths = [roads, other] if roads_first else [other, roads]
    _add(root, *paths, collection_id="v", workers=1, force=True)

    assets = _collection(root)["assets"]
    assert Path(assets["roads"]["href"]).name == roads.name
    assert assets["roads.geojson"]["roles"] == ["source"]
    if multiple_sources:
        assert assets["roads.gpkg"]["roles"] == ["source"]


@pytest.mark.parametrize("batch", [False, True])
def test_distinct_conversion_keeps_source_role(tmp_path: Path, batch: bool) -> None:
    root = _catalog(tmp_path / "c")
    directory = root / "v"
    directory.mkdir()
    occupied = directory / "roads.parquet"
    source = directory / "roads.geojson"
    frame = geopandas.GeoDataFrame(geometry=[Point(5, 52)], crs="EPSG:4326")
    frame.to_parquet(occupied)
    occupied_before = occupied.read_bytes()
    frame.to_file(source)
    frame.to_file(directory / "roads.gpkg")
    inputs = [source]
    if batch:
        other = directory / "z.parquet"
        frame.to_parquet(other)
        inputs.append(other)

    _add(root, *inputs, collection_id="v", workers=1)

    assets = _collection(root)["assets"]
    assert occupied.read_bytes() == occupied_before
    assert assets["roads.geojson"]["roles"] == ["source"]
    assert Path(assets["roads-geojson"]["href"]).name == "roads-geojson.parquet"


def test_directory_refresh_keeps_recorded_flat_item(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    nested = _scene(root, 100, 200)
    directory = nested.parent
    primary = (nested / "s1_red.tif").rename(directory / "z.tif")
    secondary = (nested / "s1_nir.tif").rename(directory / "a.tif")
    _add(root, primary, collection_id="scenes", item_id="scene")
    assert not run_add([primary], catalog_root=root, force=True, generate_thumbnails=False).failures
    mirror = directory / "items.parquet"
    assert mirror.is_file()
    path = directory / "scene.json"
    before = json.loads(path.read_text("utf-8"))
    _scene(root, 300, 400)
    (nested / "s1_red.tif").replace(primary)
    (nested / "s1_nir.tif").replace(secondary)

    add_module.add_directory(path=directory, catalog_root=root, collection_id="scenes", force=True)

    after = json.loads(path.read_text("utf-8"))
    assert {p.name for p in directory.glob("*.json")} == {
        "scene.json",
        "collection.json",
        "versions.json",
    }
    manifest = json.loads((directory / "collection.json").read_text("utf-8"))
    assert {
        tuple(asset["roles"])
        for asset in manifest["assets"].values()
        if Path(asset["href"]).name == mirror.name
    } == {("collection-mirror",)}
    assert after["id"] == before["id"] == "scene"
    assert Path(after["assets"]["data"]["href"]).name == primary.name
    assert after["assets"]["data"]["bands"][0]["statistics"]["maximum"] == 400
    assert after["assets"]["a"]["bands"][0]["statistics"]["maximum"] == 300


def test_force_refresh_unchanged_shared_vector_uses_current_settings(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    directory = root / "v" / "first"
    directory.mkdir(parents=True)
    vector = directory / "points.parquet"
    geopandas.GeoDataFrame(
        {"value": [1, 2]}, geometry=[Point(5, 52), Point(6, 53)], crs="EPSG:4326"
    ).to_parquet(vector)
    _add(root, vector, collection_id="v")
    path = directory / "first.json"
    linked = directory.parent / "second.json"
    document = json.loads(path.read_text("utf-8"))
    assert "table:column_statistics" in document["properties"]
    document["id"] = "second"
    document["assets"]["data"]["href"] = "first/points.parquet"
    linked.write_text(json.dumps(document), "utf-8")
    collection = directory.parent / "collection.json"
    manifest = json.loads(collection.read_text("utf-8"))
    manifest["links"].append({"rel": "item", "href": "second.json"})
    collection.write_text(json.dumps(manifest), "utf-8")
    (root / ".portolan" / "config.yaml").write_text(
        "version: 1\nstatistics:\n  enabled: false\n", "utf-8"
    )
    checksum = sha256(vector.read_bytes()).hexdigest()

    assert not run_add([vector], catalog_root=root, force=True, generate_thumbnails=False).failures

    for item in (path, linked):
        assert "table:column_statistics" not in json.loads(item.read_text("utf-8"))["properties"]
    assert sha256(vector.read_bytes()).hexdigest() == checksum
    from portolan_cli import preparation
    from portolan_core.json_io import write_json_atomic

    linked_before = linked.read_bytes()
    versions = directory.parent / "versions.json"
    version_before = versions.read_bytes()
    mirror = directory.parent / "items.parquet"
    mirror_before = mirror.read_bytes()
    with patch.object(preparation, "write_json_atomic", wraps=write_json_atomic) as write:
        assert not run_add(
            [vector], catalog_root=root, force=True, generate_thumbnails=False
        ).failures
    assert all(call.args[0] != linked for call in write.call_args_list)
    assert linked.read_bytes() == linked_before
    assert versions.read_bytes() == version_before
    assert mirror.read_bytes() == mirror_before
