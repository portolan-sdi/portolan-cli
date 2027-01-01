"""The facts of a collection cover each linked member, also one that is not on this machine."""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import geopandas
import pandas as pd
import pytest
import rasterio
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st
from rasterio.transform import from_origin
from shapely.geometry import LineString, Point

from portolan_cli.cli import cli
from portolan_core.collection_facts import read_object
from portolan_core.json_io import write_json_atomic

pytestmark = pytest.mark.integration

FACTS = (
    "extent",
    "table:row_count",
    "table:columns",
    "table:primary_geometry",
    "geoparquet:feature_count",
    "geoparquet:geometry_type",
    "geoparquet:geometry_types",
    "partition:file_count",
)
LAYOUTS = {"flat": "f{}.parquet", "hive": "zone={}/part.parquet"}


def _portolan(*args: object) -> str:
    result = CliRunner().invoke(cli, [str(arg) for arg in args])
    assert result.exit_code == 0, result.output
    return result.output


def _add(root: Path, path: Path | None = None) -> None:
    _portolan("add", path or root / "v", "--force", "--portolan-dir", root)


def _write(path: Path, index: int) -> None:
    """Write ``index + 1`` features at longitude ``10 * index``, in a column of their own."""
    path.parent.mkdir(parents=True, exist_ok=True)
    place = Point(10 * index, index) if index % 2 else LineString([(10 * index, 0), (1, 1)])
    table = {f"c{index}": range(index + 1)}
    geopandas.GeoDataFrame(table, geometry=[place] * (index + 1), crs="EPSG:4326").to_parquet(path)


def _catalog(root: Path, layout: str, members: set[int]) -> Path:
    _portolan("init", root, "--auto", "--license", "CC-BY-4.0")
    for index in sorted(members):
        _write(_member(root, layout, index), index)
    _add(root)
    return root


def _member(root: Path, layout: str, index: int) -> Path:
    return root / "v" / LAYOUTS[layout].format(index)


def _collection(root: Path) -> dict[str, Any]:
    return read_object(root / "v" / "collection.json") or {}


def _facts(root: Path) -> dict[str, Any]:
    """The facts, without the order that the files give to the columns and types."""
    facts = {key: value for key, value in _collection(root).items() if key in FACTS}
    for key in ("table:columns", "geoparquet:geometry_types"):
        if key in facts:
            facts[key] = sorted(facts[key], key=str)
    facts["extent"] = facts["extent"]["spatial"]
    return facts


def _members(root: Path) -> set[str]:
    document = _collection(root)
    return {link["href"] for link in document["links"] if link["rel"] == "item"} | {
        asset["href"] for asset in document["assets"].values()
    }


# Each example runs portolan about ten times, and the input space has 30 values.
@settings(max_examples=6)
@given(
    layout=st.sampled_from(sorted(LAYOUTS)),
    absent=st.sets(st.integers(0, 3), max_size=3),
    assets=st.sets(st.integers(7, 9), max_size=2),
)
@example(layout="flat", absent={0}, assets=set())
@example(layout="hive", absent={0, 2}, assets=set())
@example(layout="hive", absent={0}, assets={7, 8})
def test_absent_members_stay_in_the_facts_until_rm_drops_them(
    layout: str, absent: set[int], assets: set[int]
) -> None:
    """``assets`` are absent partitions that only the collection names."""
    with tempfile.TemporaryDirectory() as directory:
        root = _catalog(Path(directory) / "c", layout, {0, 1, 2, 3})
        document = _collection(root)
        for index in assets if layout == "hive" else ():
            href = f"./{LAYOUTS[layout].format(index)}"
            document["assets"][str(index)] = {"href": href, "roles": ["data"]}
            document["partition:file_count"] += 1
        write_json_atomic(root / "v" / "collection.json", document)
        facts, members = _facts(root), _members(root)
        for index in absent:
            _member(root, layout, index).unlink()

        _add(root)
        assert (_facts(root), _members(root)) == (facts, members)
        _add(root)
        assert (_facts(root), _members(root)) == (facts, members)

        for index in sorted(absent):
            _portolan("rm", "-f", _member(root, layout, index), "--portolan-dir", root)
        for count, index in enumerate(sorted(assets) if layout == "hive" else (), 1):
            _portolan("rm", "-f", _member(root, layout, index), "--portolan-dir", root)
            left = facts["partition:file_count"] - len(absent) - count
            assert _collection(root)["partition:file_count"] == left
        _add(root)
        rest = _catalog(Path(directory) / "rest", layout, {0, 1, 2, 3} - absent)
        assert (_facts(root), _members(root)) == (_facts(rest), _members(rest))


@pytest.mark.parametrize("layout", sorted(LAYOUTS))
def test_a_file_that_joins_absent_members_widens_the_facts(tmp_path: Path, layout: str) -> None:
    root = _catalog(tmp_path / "c", layout, {0, 1, 2})
    _member(root, layout, 0).unlink()
    _member(root, layout, 2).unlink()
    _write(_member(root, layout, 3), 3)

    _add(root, _member(root, layout, 3))

    assert _facts(root) == _facts(_catalog(tmp_path / "all", layout, {0, 1, 2, 3}))


def test_a_file_that_does_not_read_keeps_its_recorded_facts(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1, 2})
    broken = _member(root, "flat", 2)
    broken.write_bytes(broken.read_bytes()[:100])
    _write(_member(root, "flat", 3), 3)

    _add(root, _member(root, "flat", 3))

    assert _facts(root) == _facts(_catalog(tmp_path / "all", "flat", {0, 1, 2, 3}))


@pytest.mark.parametrize("name", ["far.fgb", "far.tif"])
def test_a_file_that_does_not_open_stays_in_the_extent(
    tmp_path: Path, name: str, caplog: pytest.LogCaptureFixture
) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1})
    far, path = root / "v" / name, root / "v" / "collection.json"
    if name == "far.fgb":
        places = geopandas.GeoDataFrame({"n": [1]}, geometry=[Point(90, 0)], crs="EPSG:4326")
        places.to_file(far, driver="FlatGeobuf")
    else:
        grid = {"width": 64, "height": 64, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
        with rasterio.open(far, "w", "COG", transform=from_origin(89, 1, 1 / 64, 1 / 64), **grid):
            pass
        # A published catalog can hold a raster asset at the collection level.
        document = _collection(root)
        document["assets"]["far"] = {"href": f"./{name}", "roles": ["data"]}
        write_json_atomic(path, document)
    _add(root)
    before = _facts(root)["extent"]
    assert "keeps its extent" not in caplog.text
    far.write_bytes(far.read_bytes()[:20])

    _add(root, _member(root, "flat", 0))

    assert before == {"bbox": [[0.0, 0.0, 90.0, 1.0]]}
    assert _facts(root)["extent"] == before
    assert "keeps its extent, because some files are not here" in caplog.text


def test_a_remote_data_asset_does_not_hold_the_facts(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1, 2})
    document = _collection(root)
    remote = {"href": "https://example.com/source.parquet", "roles": ["data"]}
    write_json_atomic(
        root / "v" / "collection.json",
        document | {"assets": document["assets"] | {"source": remote}},
    )
    _portolan("rm", "-f", _member(root, "flat", 2), "--portolan-dir", root)
    caplog.clear()

    _add(root)

    assert _facts(root) == _facts(_catalog(tmp_path / "rest", "flat", {0, 1}))
    assert "not here" not in caplog.text


def test_an_absent_partition_that_is_a_collection_asset_counts(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", "hive", {0, 1})
    path = root / "v" / "collection.json"
    document = _collection(root)
    for name in ("zone=7/part.parquet", "zone=*/part.parquet"):
        document["assets"][name] = {"href": f"./{name}", "roles": ["data"]}
    write_json_atomic(path, document)

    _add(root)

    assert _collection(root)["partition:file_count"] == 3


def test_the_removal_of_one_file_keeps_the_extent_of_an_absent_one(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1, 2})
    before = _facts(root)
    _member(root, "flat", 2).unlink()

    _portolan("rm", "-f", _member(root, "flat", 1), "--portolan-dir", root)

    assert _facts(root)["extent"] == before["extent"]


def test_a_file_without_a_recorded_count_keeps_the_stored_count(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1, 2})
    facts = _facts(root)
    versions = root / "v" / "versions.json"
    history = read_object(versions) or {}
    for asset in history["versions"][-1]["assets"].values():
        asset.pop("feature_count", None)
    write_json_atomic(versions, history)
    _member(root, "flat", 2).unlink()

    _add(root)
    assert _facts(root) == facts
    _write(_member(root, "flat", 3), 3)
    _add(root)

    assert _facts(root) == _facts(_catalog(tmp_path / "all", "flat", {0, 1, 2, 3}))
    # No record gives the old count of a changed file, so the total can only be an estimate.
    _write(_member(root, "flat", 0), 5)
    _add(root)
    assert "are an estimate. A file is not here, and versions.json has no count" in caplog.text


@pytest.mark.parametrize("absent", ["table.parquet", "places.parquet"])
def test_an_absent_plain_table_adds_no_features(
    tmp_path: Path, absent: str, caplog: pytest.LogCaptureFixture
) -> None:
    root = tmp_path / "c"
    _portolan("init", root, "--auto", "--license", "CC-BY-4.0")
    (root / ".portolan" / "config.yaml").write_text("tabular:\n  enabled: true\n", "utf-8")
    table = root / "v" / "table.parquet"
    table.parent.mkdir()
    pd.DataFrame({"n": range(5)}).to_parquet(table)
    _write(root / "v" / "places.parquet", 1)
    _write(root / "v" / "more.parquet", 0)
    _add(root)
    _add(root)
    before = _facts(root)
    (root / "v" / absent).unlink()

    _add(root)
    assert (before["table:row_count"], before["geoparquet:feature_count"]) == (8, 3)
    assert _facts(root) == before
    _write(root / "v" / "new.parquet", 3)
    _write(root / "v" / "more.parquet", 2)
    _add(root)
    after = _facts(root)
    assert (after["table:row_count"], after["geoparquet:feature_count"]) == (14, 9)
    # versions.json holds no count of a plain table.
    assert ("are an estimate" in caplog.text) is (absent == "table.parquet")
    caplog.clear()

    versions = root / "v" / "versions.json"
    history = read_object(versions) or {}
    del history["versions"][-1]["assets"]["more.parquet"]["feature_count"]
    write_json_atomic(versions, history)
    _write(root / "v" / "more.parquet", 4)
    _add(root)
    assert "are an estimate" in caplog.text


def test_an_extent_across_the_antimeridian_stays(tmp_path: Path) -> None:
    root = tmp_path / "c"
    _portolan("init", root, "--auto", "--license", "CC-BY-4.0")
    pacific, near = root / "v" / "pacific.parquet", root / "v" / "near.parquet"
    pacific.parent.mkdir()
    # Longitudes 178 to -178, in a projection with its center in the Pacific.
    places = geopandas.GeoSeries([Point(178, 0), Point(-178, 5)], crs="EPSG:4326")
    geopandas.GeoDataFrame({"n": [1, 2]}, geometry=places.to_crs("EPSG:3832")).to_parquet(pacific)
    _add(root)
    before = _facts(root)["extent"]["bbox"]
    pacific.unlink()
    geopandas.GeoDataFrame({"n": [1]}, geometry=[Point(179, 1)], crs="EPSG:4326").to_parquet(near)

    _add(root)

    assert [(round(west), round(east)) for west, _, east, _ in before[1:]] == [
        (-180, -178),
        (178, 180),
    ]
    assert _facts(root)["extent"]["bbox"] == before


def test_an_absent_file_outside_the_collection_adds_no_rows(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1})
    before, document = _facts(root), _collection(root)
    shared = {"href": f"../shared/{_member(root, 'flat', 1).name}", "roles": ["data"]}
    document["assets"]["shared"] = shared
    write_json_atomic(root / "v" / "collection.json", document)

    _add(root)

    assert _facts(root) == before


def test_a_stored_extent_of_many_boxes_stays_whole(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", "flat", {0, 1})
    document = _collection(root)
    boxes = [[-180, -5, 180, 5], [-180, 0, -170, 1], [0, -5, 10, 5], [170, 0, 180, 1]]
    document["extent"]["spatial"]["bbox"] = boxes
    write_json_atomic(root / "v" / "collection.json", document)
    _member(root, "flat", 1).unlink()

    _add(root)

    assert _facts(root)["extent"]["bbox"] == [[-180, -5, 180, 5]]
