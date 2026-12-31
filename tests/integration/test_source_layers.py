"""Each layer of a FileGDB or GeoPackage becomes one output with its own rows, or a reported skip."""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import geopandas
import pandas as pd
import pyarrow.parquet as pq
import pyogrio
import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from shapely.geometry import Point

from portolan_cli.add import add_files
from portolan_cli.catalog import init_catalog
from portolan_cli.convert import claim_output, convert_multilayer_file, distinct_output_path
from portolan_cli.formats import list_layers
from portolan_cli.preparation import convert_vector
from tests.catalog_invariants import check_catalog_invariants

if TYPE_CHECKING:
    from collections.abc import Callable

    from click.testing import Result

    RunCli = Callable[..., Result]

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        sys.platform == "darwin",
        reason=(
            "geoparquet-io aborts on multilayer conversion on macOS, in "
            "read_spatial_to_arrow (upstream bug)"
        ),
    ),
]

DRIVERS = {".gdb": "OpenFileGDB", ".gpkg": "GPKG"}


class Layer(NamedTuple):
    name: str
    rows: int
    spatial: bool = True


def _write(source: Path, *layers: Layer) -> Path:
    """Write the layers in order. Each row names its layer in the column ``src``."""
    source.parent.mkdir(parents=True, exist_ok=True)
    for layer in layers:
        frame = pd.DataFrame({"src": [layer.name] * layer.rows})
        if layer.spatial:
            points = [Point(i, i) for i in range(layer.rows)]
            frame = geopandas.GeoDataFrame(frame, geometry=points, crs="EPSG:4326")
        pyogrio.write_dataframe(frame, source, layer=layer.name, driver=DRIVERS[source.suffix])
    return source


def _rows(target: Path) -> list[tuple[str, int]]:
    """The layer and the row count of a data file, or of each one below a directory."""
    found = []
    for path in sorted(target.rglob("*.parquet")) if target.is_dir() else [target]:
        values: list[Any] = pq.ParquetFile(path).read()["src"].to_pylist()
        assert len(set(values)) == 1, path
        found.append((values[0], len(values)))
    return sorted(found)


def _without_a00000004(gdb: Path) -> None:
    """Give GDB_Items the catalog row of GDB_ReplicaLog, which has no file."""
    index = gdb / "a00000001.gdbtablx"
    data = bytearray(index.read_bytes())
    width = data[12]
    items, replica_log = (slice(16 + row * width, 16 + (row + 1) * width) for row in (3, 7))
    data[items], data[replica_log] = data[replica_log], data[items]
    index.write_bytes(data)
    for path in list(gdb.glob("a00000004.*")):
        path.rename(path.with_name(path.name.replace("a00000004", "a00000008")))


@pytest.fixture
def root(tmp_path: Path, run_cli: RunCli) -> Path:
    run_cli("init", str(tmp_path / "catalog"), "--auto", "--license", "CC-BY-4.0")
    return tmp_path / "catalog"


def test_a_filegdb_with_no_a00000004_lists_layer_names(tmp_path: Path) -> None:
    """geoparquet-io lists file paths here, and a path as a layer name crashes the process."""
    gdb = _write(tmp_path / "a.gdb", Layer("roads", 2), Layer("parks", 3))
    _without_a00000004(gdb)

    assert sorted(list_layers(gdb) or []) == ["parks", "roads"]


@pytest.mark.parametrize("names", [("roads", "fdroads"), ("fdroads", "roads")])
def test_a_layer_named_fd_is_published(root: Path, run_cli: RunCli, names: tuple[str, str]) -> None:
    rows = {"roads": 5, "fdroads": 2}
    _write(root / "c" / "a.gdb", *(Layer(name, rows[name]) for name in names))

    run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assert _rows(root / "c") == [("fdroads", 2), ("roads", 5)]


def test_the_catalog_check_reads_a_filegdb(root: Path, run_cli: RunCli) -> None:
    source = _write(root / "c" / "a.gdb", Layer("roads", 2))
    run_cli("add", "--portolan-dir", str(root), str(root / "c"))
    assert check_catalog_invariants(root) == []

    extra = source / "extra"
    extra.write_bytes(b"x")
    found = [
        (violation.code, "sha256" in str(violation)) for violation in check_catalog_invariants(root)
    ]
    extra.unlink()

    assert found == [("P-VERSIONS-MATCH", False), ("P-VERSIONS-MATCH", True)]


@pytest.mark.parametrize("suffix", DRIVERS)
@pytest.mark.parametrize("spatial", [0, 1, 2])
def test_an_attribute_table_is_a_reported_skip(
    root: Path, run_cli: RunCli, suffix: str, spatial: int
) -> None:
    layers = [Layer(f"lyr{i}", i + 2) for i in range(spatial)]
    source = _write(root / "c" / f"a{suffix}", Layer("codes", 3, spatial=False), *layers)

    result = run_cli("add", "--portolan-dir", str(root), "--json", str(root / "c"))

    data = json.loads(result.stdout)["data"]
    reason = f"this table of a{suffix} has no geometry"
    assert data["skipped"] == [{"path": str(source / "codes"), "reason": reason}]
    assert _rows(root / "c") == [(layer.name, layer.rows) for layer in layers]


def test_add_names_the_skipped_table(root: Path, run_cli: RunCli) -> None:
    _write(root / "c" / "a.gdb", Layer("codes", 3, spatial=False), Layer("roads", 2))

    result = run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assert "Skipping codes: this table of a.gdb has no geometry" in result.output


def test_a_layer_that_fails_does_not_stop_the_others(root: Path, run_cli: RunCli) -> None:
    """A layer name with a slash is no file name, so that layer fails."""
    _write(root / "c" / "a.gpkg", Layer("a/b", 2), Layer("roads", 5), Layer("parks", 4))

    result = run_cli("add", "--portolan-dir", str(root), str(root / "c"), expect=1)

    assert "Layer a/b:" in result.output
    assert _rows(root / "c") == [("parks", 4), ("roads", 5)]


def test_one_layer_with_a_slash_in_its_name_stops_no_other_file(
    root: Path, run_cli: RunCli
) -> None:
    _write(root / "c" / "a.gpkg", Layer("a/b", 2))
    _write(root / "c" / "b.gpkg", Layer("roads", 5))

    run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assert _rows(root / "c") == [("a/b", 2), ("roads", 5)]


def test_check_fix_names_the_layer_that_it_converts(root: Path, run_cli: RunCli) -> None:
    """One output holds one layer, so the others need ``add``."""
    _write(root / "c" / "a.gpkg", Layer("roads", 5), Layer("parks", 4))

    result = run_cli("check", str(root), "--fix", expect=None)

    assert _rows(root / "c") == [("roads", 5)]
    assert "a.gpkg has 2 layers, and only 'roads' is converted" in result.output


@pytest.mark.parametrize("occupied", [False, True])
@pytest.mark.parametrize("suffix", DRIVERS)
def test_a_published_layer_file_keeps_its_name(
    root: Path, run_cli: RunCli, suffix: str, occupied: bool
) -> None:
    """A second name would publish the layer twice, and the first file would go stale."""
    source = _write(root / "c" / f"a{suffix}", Layer("roads", 2))
    if occupied:
        own = geopandas.GeoDataFrame({"src": ["own"]}, geometry=[Point(0, 0)], crs="EPSG:4326")
        own.to_parquet(source.with_name("a_roads.parquet"))
    [result] = convert_multilayer_file(source, source.parent)
    assert result.output is not None
    name = f"a_roads-{suffix[1:]}" if occupied else "a_roads"
    assert result.output.stem == name
    run_cli("add", "--portolan-dir", str(root), str(root / "c"))
    document = root / "c" / "collection.json"
    collection = json.loads(document.read_text(encoding="utf-8"))
    collection["assets"][name]["title"] = "Roads by hand"
    document.write_text(json.dumps(collection), encoding="utf-8")
    shutil.rmtree(source) if source.is_dir() else source.unlink()
    _write(source, Layer("roads", 5), Layer("codes", 3, spatial=False))

    run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assets = json.loads(document.read_text(encoding="utf-8"))["assets"]
    data = {key: asset.get("title") for key, asset in assets.items() if "data" in asset["roles"]}
    own_file = {"a_roads": None} if occupied else {}
    assert data == {name: "Roads by hand", **own_file}
    assert _rows(root / "c") == [("own", 1)] * occupied + [("roads", 5)]


def test_a_published_file_keeps_its_name_when_the_first_name_is_free(
    root: Path, run_cli: RunCli
) -> None:
    source = _write(root / "c" / "a.gpkg", Layer("roads", 2), Layer("parks", 3))
    single = _write(root / "c" / "b.gpkg", Layer("trees", 1))
    own = geopandas.GeoDataFrame({"src": ["own"]}, geometry=[Point(0, 0)], crs="EPSG:4326")
    taken = [root / "c" / name for name in ("a_roads.parquet", "b.parquet")]
    for path in taken:
        own.to_parquet(path)
    run_cli("add", "--portolan-dir", str(root), str(root / "c"))
    for path in taken:
        run_cli("rm", "--portolan-dir", str(root), "--force", str(path))
    source.unlink()
    single.unlink()
    _write(source, Layer("roads", 5), Layer("parks", 3))
    _write(single, Layer("trees", 4))

    run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assert {path.name: _rows(path) for path in (root / "c").glob("*.parquet")} == {
        "a_parks.parquet": [("parks", 3)],
        "a_roads-gpkg.parquet": [("roads", 5)],
        "b-gpkg.parquet": [("trees", 4)],
    }


def test_a_layer_file_of_the_operator_is_no_published_layer(root: Path, run_cli: RunCli) -> None:
    _write(root / "c" / "a.gpkg", Layer("roads", 5))
    own = geopandas.GeoDataFrame({"src": ["own"]}, geometry=[Point(0, 0)], crs="EPSG:4326")
    own.to_parquet(root / "c" / "a_roads.parquet")

    run_cli("add", "--portolan-dir", str(root), str(root / "c"))

    assert {path.name: _rows(path) for path in (root / "c").glob("a*.parquet")} == {
        "a.parquet": [("roads", 5)],
        "a_roads.parquet": [("own", 1)],
    }


def test_the_name_of_the_source_wins_over_an_old_layer_file(root: Path, run_cli: RunCli) -> None:
    """A source that shrank to one layer has both files, and ``add`` updated the first one."""
    source = _write(root / "c" / "a.gpkg", Layer("roads", 2))
    convert_multilayer_file(source, source.parent)
    convert_vector(source, source.parent)
    source.unlink()
    _write(source, Layer("roads", 5))

    run_cli("add", "--portolan-dir", str(root), str(source))

    assert {path.name: _rows(path) for path in (root / "c").glob("a*.parquet")} == {
        "a.parquet": [("roads", 5)],
        "a_roads.parquet": [("roads", 2)],
    }


def test_the_first_name_wins_when_a_source_has_both_names(root: Path) -> None:
    source = _write(root / "c" / "a.gpkg", Layer("roads", 2))
    output = convert_vector(source, source.parent)
    shutil.copy(output, distinct_output_path(source, output))

    assert claim_output(source, output) == output


names = st.from_regex(r"(fd|lyr)_?[0-9][a-z0-9_]{0,6}", fullmatch=True)
layer_lists = st.lists(
    st.builds(Layer, names, st.integers(1, 4), st.booleans()),
    min_size=1,
    max_size=4,
    unique_by=lambda layer: layer.name,
)


@given(layers=layer_lists, suffix=st.sampled_from(sorted(DRIVERS)))
@example(layers=[Layer("fdroads", 2), Layer("roads", 5)], suffix=".gdb")
@example(layers=[Layer("codes", 3, spatial=False), Layer("roads", 2)], suffix=".gdb")
def test_outputs_and_skips_equal_the_input_layers(layers: list[Layer], suffix: str) -> None:
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch).resolve() / "catalog"
        init_catalog(root, license_id="CC-BY-4.0")
        source = _write(root / "c" / f"a{suffix}", *layers)

        _, skips, failures = add_files(paths=[source], catalog_root=root)

        assert failures == []
        assert _rows(root / "c") == sorted((la.name, la.rows) for la in layers if la.spatial)
        assert sorted(path.name for path in skips) == sorted(
            la.name for la in layers if not la.spatial
        )
