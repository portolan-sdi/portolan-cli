"""``add``, ``rm``, and ``check --fix`` keep the table fields that a person wrote."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import geopandas
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st
from shapely.geometry import LineString, Point

from portolan_cli.add import add_files
from portolan_cli.cli import cli
from portolan_cli.remove import remove_files

pytestmark = pytest.mark.integration

FILES: dict[str, tuple[list[Any], str, str]] = {
    "a": ([Point(5, 52), Point(6, 52)], "Point", "only_a"),
    "b": ([LineString([(5, 52), (6, 53)])], "LineString", "only_b"),
}
HAND_COLUMN = {"name": "by_hand", "type": "string", "description": "Not in a Parquet file."}
FACTS = {
    "feature_count",
    "geometry_type",
    "geometry_types",
    "row_count",
    "primary_geometry",
    "columns",
}


def _catalog(root: Path) -> Path:
    (root / ".portolan").mkdir(parents=True)
    config = "version: 1\nconversion:\n  extensions:\n    preserve: [fgb]\n"
    (root / ".portolan" / "config.yaml").write_text(config, encoding="utf-8")
    (root / ".portolan" / "metadata.yaml").write_text("license: CC-BY-4.0\n", encoding="utf-8")
    catalog = {"type": "Catalog", "id": "c", "stac_version": "1.1.0", "description": "d"}
    (root / "catalog.json").write_text(json.dumps({**catalog, "links": []}), encoding="utf-8")
    (root / "v").mkdir()
    return root


def _write(root: Path, name: str, suffix: str = "parquet") -> Path:
    shapes, _type, column = FILES[name]
    path = root / "v" / f"{name}.{suffix}"
    frame = geopandas.GeoDataFrame({column: range(len(shapes))}, geometry=shapes, crs="EPSG:4326")
    if suffix == "parquet":
        frame.to_parquet(path)
    else:
        frame.to_file(path)
    return path


def _add(root: Path, *paths: Path) -> None:
    _added, _skipped, failures = add_files(paths=list(paths), catalog_root=root)
    assert not failures


def _read(root: Path) -> dict[str, Any]:
    found: dict[str, Any] = json.loads((root / "v" / "collection.json").read_text("utf-8"))
    return found


def _edit(root: Path, fields: dict[str, Any]) -> None:
    text = json.dumps({**_read(root), **fields})
    (root / "v" / "collection.json").write_text(text, encoding="utf-8")


def _with_hand_column(tmp_path: Path) -> tuple[Path, Path]:
    """A Parquet file beside a FlatGeobuf file, whose column a person described."""
    root = _catalog(tmp_path / "c")
    path = _write(root, "a")
    _add(root, path, _write(root, "b", "fgb"))
    _edit(root, {"table:columns": [HAND_COLUMN, *_read(root)["table:columns"]]})
    return root, path


def _assert_facts(stac: dict[str, Any], names: str) -> None:
    """The fields that Portolan writes describe the files ``names``."""
    count = sum(len(FILES[name][0]) for name in names)
    assert stac.get("geoparquet:feature_count") == (count or None)
    assert stac.get("table:row_count") == (count or None)
    assert stac.get("table:primary_geometry") == ("geometry" if names else None)
    types = {FILES[name][1] for name in names}
    if len(types) == 1:
        assert stac.get("geoparquet:geometry_type") == next(iter(types))
        assert "geoparquet:geometry_types" not in stac
    elif types:
        assert stac.get("geoparquet:geometry_types") == sorted(types)
        assert "geoparquet:geometry_type" not in stac
    else:
        assert "geoparquet:geometry_type" not in stac
        assert "geoparquet:geometry_types" not in stac
    # A described column can belong to the FlatGeobuf file. A repair can add a bbox column.
    described = {c["name"] for c in stac.get("table:columns", []) if "description" in c}
    columns = {column["name"] for column in stac.get("table:columns", [])}
    expected = {FILES[name][2] for name in names} | ({"geometry"} if names else set())
    assert expected <= columns
    assert columns - described - {"bbox"} <= expected


_names = st.from_regex(r"[a-z][a-z_]{0,8}", fullmatch=True).filter(lambda name: name not in FACTS)
_keys = st.builds("{}:{}".format, st.sampled_from(["table", "geoparquet", "my"]), _names)
_values = st.recursive(
    st.none() | st.booleans() | st.integers(-(2**31), 2**31) | st.text("aé \n'|", max_size=8),
    lambda inner: st.lists(inner, max_size=2) | st.dictionaries(_names, inner, max_size=2),
    max_leaves=4,
)


@settings(max_examples=8, deadline=None)
@given(st.dictionaries(_keys, _values, max_size=4), st.sampled_from(["a", "b", "ab"]))
@example({"geoparquet:note": "n", "table:storage": {"x": 1}}, "a")
def test_every_command_keeps_the_fields_of_a_person(fields: dict[str, Any], removed: str) -> None:
    with tempfile.TemporaryDirectory() as directory:
        root = _catalog(Path(directory).resolve() / "c")
        _add(root, _write(root, "a"), _write(root, "a", "fgb"))
        columns = _read(root)["table:columns"]
        columns[0]["description"] = "Kept."
        _edit(root, {**fields, "table:columns": [HAND_COLUMN, *columns]})

        def check(names: str) -> None:
            stac = _read(root)
            assert {key: stac.get(key, "absent") for key in fields} == fields
            assert HAND_COLUMN in stac["table:columns"]
            _assert_facts(stac, names)

        _add(root, _write(root, "b"))
        check("ab")
        assert _read(root)["table:columns"][0]["description"] == "Kept."

        remove_files(paths=[root / "v" / f"{n}.parquet" for n in removed], catalog_root=root)
        remaining = "ab".strip(removed)
        check(remaining)

        for name in remaining:
            _write(root, name)
        CliRunner().invoke(cli, ["check", str(root), "--fix"], catch_exceptions=False)
        check(remaining)


def test_a_removed_flatgeobuf_file_changes_no_table_field(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    x, y = _write(root, "a", "fgb"), _write(root, "b", "fgb")
    _add(root, x, y)
    fields = {"table:columns": [{"name": "id", "type": "int64"}], "table:row_count": 3}
    _edit(root, fields)

    remove_files(paths=[y], catalog_root=root)

    stac = _read(root)
    assert "b" not in stac["assets"]
    assert {key: stac.get(key) for key in fields} == fields


def test_a_removal_after_the_file_was_deleted_updates_the_facts(tmp_path: Path) -> None:
    root, path = _with_hand_column(tmp_path)
    path.unlink()

    remove_files(paths=[path], catalog_root=root)

    stac = _read(root)
    assert stac["table:columns"] == [HAND_COLUMN]
    _assert_facts(stac, "")


def test_a_described_column_leaves_with_its_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    path = _write(root, "a")
    _add(root, path, _write(root, "b"))
    columns = [{**column, "description": "Kept."} for column in _read(root)["table:columns"]]
    _edit(root, {"table:columns": columns})

    remove_files(paths=[path], catalog_root=root)

    found = {c["name"]: c.get("description") for c in _read(root)["table:columns"]}
    assert "only_a" not in found
    assert (found["geometry"], found["only_b"]) == ("Kept.", "Kept.")


def test_the_count_leaves_with_the_last_spatial_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    path = _write(root, "a")
    _add(root, path)
    plain = root / "v" / "plain.parquet"
    pq.write_table(pa.table({"code": [1, 2, 3, 4]}), plain)
    _add(root, plain)
    assert _read(root)["table:row_count"] == 2

    remove_files(paths=[path], catalog_root=root)

    _assert_facts(_read(root), "")
    assert _read(root)["assets"]["plain"]["table:row_count"] == 4


def test_a_column_that_the_data_lost_leaves_beside_a_flatgeobuf_file(tmp_path: Path) -> None:
    root, path = _with_hand_column(tmp_path)
    geopandas.GeoDataFrame({"new": [1]}, geometry=[Point(5, 52)], crs="EPSG:4326").to_parquet(path)

    _add(root, path)

    names = {column["name"] for column in _read(root)["table:columns"]}
    assert names - {"bbox"} == {"new", "geometry", "by_hand"}


def test_a_removal_works_without_a_valid_collection(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c")
    path = _write(root, "a")
    _add(root, path)
    stac = _read(root)
    del stac["license"]
    (root / "v" / "collection.json").write_text(json.dumps(stac), encoding="utf-8")

    removed, _skipped = remove_files(paths=[path], catalog_root=root)

    assert removed == [path]
    assert not path.exists()


@pytest.mark.parametrize("spatial", [True, False])
def test_a_first_parquet_file_keeps_the_fields_of_a_flatgeobuf_file(
    tmp_path: Path, spatial: bool
) -> None:
    root = _catalog(tmp_path / "c")
    _add(root, _write(root, "b", "fgb"))
    column = {"name": "id", "type": "int64"}
    # The mirror of the items is not a data file.
    mirror = {"href": "./items.parquet", "roles": ["collection-mirror"]}
    assets = {**_read(root)["assets"], "geoparquet-items": mirror}
    fields = {"table:columns": [column], "table:primary_geometry": "geom", "assets": assets}
    _edit(root, fields)
    if spatial:
        path = _write(root, "a")
    else:
        path = root / "v" / "plain.parquet"
        pq.write_table(pa.table({"code": [1, 2]}), path)

    _add(root, path)
    assert column in _read(root)["table:columns"]
    assert _read(root)["table:row_count"] == 2

    remove_files(paths=[path], catalog_root=root)
    stac = _read(root)
    assert stac["table:columns"] == [column]
    # A spatial Parquet file replaces the name, and takes its own name away again.
    assert stac.get("table:primary_geometry") == (None if spatial else "geom")
