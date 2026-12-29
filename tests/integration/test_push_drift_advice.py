"""Each command that the drift refusal of ``push`` advises clears that refusal."""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.catalog_invariants import RunCli
    from tests.integration.conftest import Bucket, PutFaults

pytestmark = pytest.mark.integration

ROWS = "a,b\n1,2\n3,4\n"
MORE_ROWS = ROWS + "5,6\n7,8\n"


@pytest.fixture
def advised(run_cli: RunCli) -> Callable[[Path], list[str]]:
    """Push without a request, and return the commands that the refusal advises."""

    def _advised(root: Path) -> list[str]:
        arguments = ["push", "s3://bucket/cat", "--catalog", str(root), "--dry-run"]
        result = run_cli(*arguments, expect=None)
        commands = re.findall(r"'portolan ([^']+)'", result.output) if result.exit_code else []
        assert bool(commands) == bool(result.exit_code), result.output
        # The command prints the refusal, and a summary can repeat it.
        return list(dict.fromkeys(commands))

    return _advised


@pytest.fixture
def follow(run_cli: RunCli, advised: Callable[[Path], list[str]]) -> Callable[[Path], list[str]]:
    """Run the advised commands once, and require that push then goes on."""

    def _follow(root: Path) -> list[str]:
        commands = advised(root)
        for command in commands:
            # `check` exits 1 for a finding that no command can fix, such as a missing description.
            run_cli(
                *shlex.split(command), cwd=root, expect=None if command.startswith("check") else 0
            )
        assert advised(root) == [], commands
        return commands

    return _follow


def track(path: Path) -> None:
    """Record a README.md or AGENTS.md as an asset, as an older portolan did."""
    versions = path.parent / "versions.json"
    manifest = json.loads(versions.read_text(encoding="utf-8"))
    content = path.read_bytes()
    manifest["versions"][-1]["assets"][path.name] = {
        "sha256": hashlib.sha256(content).hexdigest(),
        "size_bytes": len(content),
        "href": f"{path.parent.name}/{path.name}",
    }
    versions.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    collection = path.parent / "collection.json"
    document = json.loads(collection.read_text(encoding="utf-8"))
    # `check --fix` gives an asset with no media type its type and its role.
    document["assets"][path.stem.lower()] = {"href": f"./{path.name}"}
    collection.write_text(json.dumps(document, indent=2), encoding="utf-8")


@pytest.fixture
def table(build_conformant_catalog: Callable[..., Path], run_cli: RunCli, tmp_path: Path) -> Path:
    """A catalog with a plain CSV file, which ``add`` converts to Parquet."""
    root = build_conformant_catalog(tmp_path / "tables")
    with (root / ".portolan" / "config.yaml").open("a", encoding="utf-8") as config:
        config.write("\ntabular:\n  enabled: true\n")
    (root / "tab").mkdir()
    (root / "tab" / "t.csv").write_text(ROWS, encoding="utf-8")
    run_cli("add", "--portolan-dir", str(root), str(root / "tab" / "t.csv"))
    return root


def parquet_rows(root: Path) -> dict[str, int]:
    return {path.name: pq.read_table(path).num_rows for path in (root / "tab").glob("*.parquet")}


@pytest.mark.parametrize("checked", [False, True], ids=["after-add", "after-check"])
@pytest.mark.parametrize("fix_first", [False, True], ids=["advice-only", "check-first"])
def test_changed_table(
    table: Path,
    run_cli: RunCli,
    follow: Callable[[Path], list[str]],
    checked: bool,
    fix_first: bool,
) -> None:
    """``check --fix`` keeps the converted file as the output of its CSV file."""
    check = ("check", "--fix", str(table))
    if checked:
        run_cli(*check, expect=None)
    (table / "tab" / "t.csv").write_text(MORE_ROWS, encoding="utf-8")
    if fix_first:
        run_cli(*check, expect=None)

    assert follow(table) == ["add tab/t.csv"]
    assert parquet_rows(table) == {"t.parquet": 4}


@pytest.mark.parametrize("text", [MORE_ROWS, "a,b,c\n1,2,3\n"], ids=["rows", "columns"])
@pytest.mark.parametrize("follow_with", ["advice", "check"])
def test_changed_table_beside_a_stray_second_output(
    table: Path, run_cli: RunCli, follow: Callable[[Path], list[str]], follow_with: str, text: str
) -> None:
    """A published catalog can hold ``t-csv.parquet``, and neither file then names its source."""
    directory = table / "tab"
    shutil.copy(directory / "t.parquet", directory / "t-csv.parquet")
    run_cli("add", "--portolan-dir", str(table), str(directory / "t-csv.parquet"))
    for path in directory.glob("*.parquet"):
        pq.write_table(pq.read_table(path).replace_schema_metadata(None), path)
    run_cli("add", "--portolan-dir", str(table), str(directory))
    old = (directory / "t-csv.parquet").read_bytes()
    (directory / "t.csv").write_text(text, encoding="utf-8")
    if follow_with == "check":
        run_cli("check", "--fix", str(table), expect=None)

    follow(table)
    assert parquet_rows(table)["t-csv.parquet"] == len(text.splitlines()) - 1
    # No record proves that add wrote the old file, so a copy stays.
    (kept,) = (table / ".portolan" / "replaced").rglob("t-csv.parquet")
    assert kept.read_bytes() == old


@pytest.mark.parametrize("name", ["t.parquet", "README.md", "AGENTS.md"])
def test_other_changed_file_of_a_table(
    table: Path, run_cli: RunCli, follow: Callable[[Path], list[str]], name: str
) -> None:
    run_cli("check", "--fix", str(table), expect=None)
    path = table / "tab" / name
    if path.suffix == ".parquet":
        pq.write_table(pa.table({"a": [1], "b": [2]}), path)
    else:
        track(path)
        path.write_text(path.read_text(encoding="utf-8") + "\nMore.\n", encoding="utf-8")
    command = "add tab/t.parquet" if name == "t.parquet" else "check --fix"
    assert follow(table) == [command]


GEO = {
    "points.geojson": "add points/points.geojson",
    "points.parquet": "add points/points.parquet",
    "README.md": "check --fix",
    "collection.json": "check --fix",
}


@pytest.mark.parametrize("name", GEO)
def test_changed_file_of_a_vector_collection(
    build_conformant_catalog: Callable[..., Path],
    valid_points_geojson: Path,
    run_cli: RunCli,
    follow: Callable[[Path], list[str]],
    tmp_path: Path,
    name: str,
) -> None:
    root = build_conformant_catalog(tmp_path / "geo")
    directory = root / "points"
    directory.mkdir()
    shutil.copy(valid_points_geojson, directory / "points.geojson")
    run_cli("add", "--portolan-dir", str(root), str(directory / "points.geojson"))
    run_cli("check", "--fix", str(root), expect=None)
    path = directory / name
    if name == "points.geojson":
        document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        document["features"] = document["features"][:-1]
        path.write_text(json.dumps(document), encoding="utf-8")
    elif name == "points.parquet":
        pq.write_table(pq.read_table(path).slice(1), path)
    elif name == "README.md":
        track(path)
        path.write_text("# Mine\n", encoding="utf-8")
    else:
        document = json.loads(path.read_text(encoding="utf-8"))
        asset = next(a for a in document["assets"].values() if a["href"].endswith(".parquet"))
        asset["file:size"] = 1
        path.write_text(json.dumps(document), encoding="utf-8")
    assert follow(root) == [GEO[name]]


@pytest.mark.parametrize("both", [False, True], ids=["dbf", "dbf-and-shp"])
def test_changed_shapefile(
    build_conformant_catalog: Callable[..., Path],
    run_cli: RunCli,
    follow: Callable[[Path], list[str]],
    tmp_path: Path,
    both: bool,
) -> None:
    """The Parquet file takes the new attributes, also when the .shp file stays the same."""
    import geopandas
    from shapely.geometry import Point

    root = build_conformant_catalog(tmp_path / "shapes")
    directory = root / "roads"
    directory.mkdir()

    def write(values: list[int], x: int) -> None:
        geopandas.GeoDataFrame(
            {"a": values}, geometry=[Point(x, 1), Point(2, 2)], crs="EPSG:4326"
        ).to_file(directory / "roads.shp")

    write([1, 2], 1)
    run_cli("add", "--portolan-dir", str(root), str(directory / "roads.shp"))
    write([7, 8], 3 if both else 1)

    assert follow(root) == [f"add {'' if both else '--force --reconvert '}roads/roads.shp"]
    assert set(pq.read_table(directory / "roads.parquet")["a"].to_pylist()) == {7, 8}


def test_changed_companion_that_add_ignores(
    table: Path, run_cli: RunCli, follow: Callable[[Path], list[str]]
) -> None:
    path = table / "tab" / "codebook.xlsx"
    path.write_bytes(b"old")
    track(path)
    run_cli("check", "--fix", str(table), expect=None)
    path.write_bytes(b"new book")
    assert follow(table) == ["check --fix"]


@pytest.mark.parametrize(
    "own_file", ["changed-table", "other-columns", "other-tables", "geoparquet"]
)
def test_add_never_replaces_a_file_that_portolan_may_not_have_written(
    table: Path, valid_points_parquet: Path, run_cli: RunCli, own_file: str
) -> None:
    """The name ``t-csv.parquet`` alone does not make a file the output of ``t.csv``."""
    directory = table / "tab"
    clean = {path: path.read_bytes() for path in directory.iterdir()}
    own = directory / "t-csv.parquet"
    pq.write_table(pq.read_table(directory / "t.parquet").replace_schema_metadata(None), own)
    if own_file == "geoparquet":
        shutil.copy(valid_points_parquet, own)
    if own_file.startswith("other"):
        pq.write_table(pa.table({"mine": [1]}), own)
    track(own)
    if own_file == "changed-table":
        pq.write_table(pa.table({"mine": [1]}), own)
    first = pq.read_table(own if own_file == "other-tables" else directory / "t.parquet")
    pq.write_table(first.replace_schema_metadata(None), directory / "t.parquet")
    (directory / "t.csv").write_text(MORE_ROWS, encoding="utf-8")
    before = own.read_bytes()

    result = run_cli("add", "--portolan-dir", str(table), str(directory / "t.csv"), expect=1)
    assert "Rename one of the two files" in result.output
    assert own.read_bytes() == before
    own.unlink()
    for path, content in clean.items():
        path.write_bytes(content)


@pytest.mark.parametrize("changed", [["nir"], ["red"], ["nir", "red"]], ids="-".join)
def test_check_fix_records_changed_rasters_of_one_item_in_one_version(
    build_conformant_catalog: Callable[..., Path],
    bucket: Bucket,
    run_cli: RunCli,
    tmp_path: Path,
    changed: list[str],
) -> None:
    root = build_conformant_catalog(tmp_path / "scenes")
    item = root / "scenes" / "s1"
    item.mkdir(parents=True)
    for name in ("nir", "red", "tir"):
        write_scene(item / f"s1_{name}.tif", 1)
    run_cli("add", "--portolan-dir", str(root), str(item))
    run_cli("push", bucket.url, "--catalog", str(root))
    manifest = root / "scenes" / "versions.json"
    published = json.loads(manifest.read_text(encoding="utf-8"))["versions"]
    for name in changed:
        write_scene(item / f"s1_{name}.tif", 2)
    assert "PRTLN-SYN002" in run_cli("push", bucket.url, "--catalog", str(root), expect=1).output

    run_cli("check", "--fix", str(root), expect=None)

    versions = json.loads(manifest.read_text(encoding="utf-8"))["versions"]
    assert versions[:-1] == published
    names = {f"s1/s1_{name}.tif" for name in changed}
    assert names <= set(versions[-1]["changes"])
    document = json.loads((item / "s1.json").read_text(encoding="utf-8"))
    for asset in document["assets"].values():
        if asset["href"].endswith(".tif"):
            digest = hashlib.sha256((item / asset["href"]).read_bytes()).hexdigest()
            assert asset["file:checksum"].endswith(digest)
            assert versions[-1]["assets"][f"s1/{Path(asset['href']).name}"]["sha256"] == digest
    run_cli("push", bucket.url, "--catalog", str(root))
    for name in ("nir", "red", "tir"):
        rel = f"scenes/s1/s1_{name}.tif"
        held = bucket.client.get_object(Bucket=bucket.name, Key=bucket.key(rel))["Body"].read()
        assert held == (root / rel).read_bytes()


def write_scene(path: Path, value: int) -> None:
    """Write a COG in which each pixel has ``value``."""
    import numpy as np
    import rasterio
    from rasterio.io import MemoryFile
    from rasterio.shutil import copy
    from rasterio.transform import from_origin

    profile = {"driver": "GTiff", "width": 600, "height": 600, "count": 1, "dtype": "int16"}
    with MemoryFile() as memory:
        with memory.open(
            **profile, crs="EPSG:4326", transform=from_origin(5, 52, 0.001, 0.001)
        ) as raster:
            raster.write(np.full((1, 600, 600), value, dtype="int16"))
        with memory.open() as raster, rasterio.Env(GDAL_PAM_ENABLED="NO"):
            copy(raster, path, driver="COG")


@pytest.mark.parametrize("verify", [False, True])
def test_tracked_readme_is_published_once_and_is_no_conflict(
    table: Path, bucket: Bucket, run_cli: RunCli, fault_store: PutFaults, verify: bool
) -> None:
    readme = table / "tab" / "README.md"
    readme.write_text("# One\n", encoding="utf-8")
    track(readme)
    run_cli("check", "--fix", str(table), expect=None)
    run_cli("push", bucket.url, "--catalog", str(table))
    key = bucket.key("tab/README.md")
    if verify:
        bucket.client.delete_object(Bucket=bucket.name, Key=key)
    else:
        readme.write_text("# Two\n", encoding="utf-8")
        run_cli("check", "--fix", str(table), expect=None)
    fault_store.calls.clear()

    flags = ["--verify"] if verify else []
    run_cli("push", bucket.url, "--catalog", str(table), *flags)

    assert fault_store.keys().count(key) == 1
    held = bucket.client.get_object(Bucket=bucket.name, Key=key)["Body"].read()
    assert held == readme.read_bytes()
