"""``portolan add`` describes each file of a collection or item from the file itself."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import geopandas
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from hypothesis import example, given, settings
from hypothesis import strategies as st
from rasterio.transform import from_origin
from shapely.geometry import LineString, Point

from portolan_cli.add import add_files
from portolan_cli.readme import generate_readmes
from portolan_core.collection_facts import spatial_lines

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


def _add(root: Path, *paths: Path) -> None:
    _added, _skipped, failures = add_files(paths=list(paths), catalog_root=root)
    assert not failures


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


def test_the_geoparquet_facts_describe_every_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    points, line = root / "v" / "points.parquet", root / "v" / "line.parquet"
    points.parent.mkdir()
    geopandas.GeoDataFrame(geometry=[Point(5, 52), Point(6, 52)], crs="EPSG:4326").to_parquet(
        points
    )
    _add(root, points)
    geopandas.GeoDataFrame(geometry=[LineString([(5, 52), (6, 53)])], crs="EPSG:4326").to_parquet(
        line
    )
    pq.write_table(pa.table({"code": [1, 2, 3, 4]}), root / "v" / "lookup.parquet")
    _add(root, line, root / "v" / "lookup.parquet")
    geopandas.read_parquet(line).to_parquet(root / "v" / "line2.parquet")
    _add(root, root / "v" / "line2.parquet")

    stac = _collection(root)

    assert "lookup" in stac["assets"]
    assert stac["geoparquet:feature_count"] == 4
    assert sorted(stac["geoparquet:geometry_type"]) == ["LineString", "Point"]


@pytest.mark.parametrize("default", [None, -1])
def test_every_raster_of_an_item_records_its_bands(tmp_path: Path, default: int | None) -> None:
    root = _catalog(tmp_path / "c")
    item = root / "scenes" / "s1"
    item.mkdir(parents=True)
    if default is not None:
        (root / ".portolan" / "metadata.yaml").write_text(
            f"license: CC-BY-4.0\ndefaults:\n  raster:\n    nodata: {default}\n", encoding="utf-8"
        )
    for name, highest in (("nir", 100), ("red", 9000)):
        with rasterio.open(
            item / f"s1_{name}.tif",
            "w",
            driver="GTiff",
            width=64,
            height=64,
            count=1,
            dtype="int16",
            crs="EPSG:4326",
            transform=from_origin(5, 52, 0.001, 0.001),
        ) as raster:
            raster.write(np.linspace(0, highest, 4096).reshape(1, 64, 64).astype("int16"))

    _add(root, item)
    generate_readmes(root)

    assets = json.loads((item / "s1.json").read_text("utf-8"))["assets"]
    bands = {key: asset["bands"][0] for key, asset in assets.items() if "bands" in asset}
    assert {key: band["statistics"]["maximum"] for key, band in bands.items()} == {
        "data": 100,
        "s1_red": 9000,
    }
    assert [band.get("nodata") for band in bands.values()] == [default, default]
    readme = (root / "scenes" / "README.md").read_text("utf-8")
    assert "This table describes `s1/s1_nir.tif`. The collection has other data files too." in (
        readme
    )
