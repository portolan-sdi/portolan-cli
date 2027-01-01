"""Every asset href names its file for a client that reads it as a URL."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import Mock
from urllib.parse import unquote, urljoin, urlsplit

import geopandas
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st
from rasterio.transform import from_origin
from shapely.geometry import Point

from portolan_cli.cli import cli
from portolan_cli.derived_assets import resolve_asset_roles
from portolan_cli.metadata.update import update_item_metadata
from portolan_cli.viz.pmtiles import (
    add_pmtiles_asset_to_collection,
    add_pmtiles_link_to_collection,
)
from portolan_cli.viz.style import (
    complete_style_sources,
    discover_legends,
    discover_styles,
    register_legend_assets,
    register_style_assets,
    write_default_style,
)
from portolan_core.query import list_items
from portolan_core.stac_links import file_href, read_object
from tests.memory_remote import memory_remote

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.name == "nt", reason="Windows forbids '?' in a file name"),
]

_STEMS = st.text(alphabet="aZ09 #?%é=+&:", min_size=1, max_size=8).filter(
    lambda stem: stem.strip() == stem
)
_NAMES = st.sets(_STEMS, min_size=1, max_size=3)


def _portolan(*args: object, code: int | None = 0) -> str:
    result = CliRunner().invoke(cli, [str(arg) for arg in args])
    assert code is None or result.exit_code == code, result.output
    return result.output


def _catalog(root: Path, stems: set[str]) -> Path:
    """Create a catalog with one vector and one scene raster per stem."""
    _portolan("init", root, "--auto", "--license", "CC-BY-4.0")
    vectors, scene = root / "v", root / "r" / "scene"
    vectors.mkdir()
    scene.mkdir(parents=True)
    for index, stem in enumerate(sorted(stems)):
        _vector(vectors / f"{stem}.parquet", index)
        _raster(scene / f"{stem}.tif", index)
    _add(root)
    return root


def _vector(path: Path, x: int) -> None:
    geopandas.GeoDataFrame({"n": [x]}, geometry=[Point(x, 0)], crs="EPSG:4326").to_parquet(path)


def _raster(path: Path, x: int) -> None:
    grid = {"width": 64, "height": 64, "count": 1, "dtype": "uint8", "crs": "EPSG:4326"}
    with rasterio.open(path, "w", "COG", transform=from_origin(x, 1, 0.01, 0.01), **grid) as out:
        out.write(np.full((1, 64, 64), x + 1, "uint8"))


def _add(root: Path, *options: str) -> None:
    _portolan("add", root / "v", root / "r", "--portolan-dir", root, *options)


def _documents(root: Path) -> list[Path]:
    return [root / "v" / "collection.json", root / "r" / "scene" / "scene.json"]


def _load(path: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(path.read_text("utf-8"))
    return document


def _client_path(document: Path, href: str) -> Path:
    """The path that a client reads, by the URL rules of the standard library only."""
    url = urlsplit(urljoin(f"http://host{document.as_uri()[7:]}", href))
    assert (url.query, url.fragment) == ("", "")
    return Path(unquote(url.path))


def _files_by_key(document: Path) -> dict[str, Path]:
    return {
        key: _client_path(document, asset["href"])
        for key, asset in _load(document)["assets"].items()
        if key != "thumbnail"
    }


def _as_an_old_release(root: Path) -> None:
    """Write each asset href as a plain file name, with a title and a field that a person adds."""
    for path in _documents(root):
        document = _load(path)
        for key, asset in document["assets"].items():
            asset.update(
                {"href": unquote(asset["href"]), "title": f"Title {key}", "x:note": "kept"}
            )
        path.write_text(json.dumps(document), "utf-8")


def _authored(path: Path) -> dict[str, tuple[Any, Any]]:
    return {k: (a.get("title"), a.get("x:note")) for k, a in _load(path)["assets"].items()}


def _tree(root: Path) -> dict[str, bytes]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file() and ".portolan" not in p.parts
    }


@given(stems=_NAMES)
@example(stems={"r#1"})
@example(stems={"a?b"})
@example(stems={"dat\u00e1 50%", "a=b+c&d"})
@example(stems={"a b", "a%20b"})
@example(stems={"b c%20d", "b c d", "image:1"})
@settings(max_examples=6)  # Each example runs `portolan` four times.
def test_each_href_names_its_file_and_an_old_catalog_is_repaired(stems: set[str]) -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = _catalog(Path(folder).resolve() / "c", stems)
        vectors, scene = _documents(root)
        files = {path: _files_by_key(path) for path in (vectors, scene)}
        assert files[vectors] == {s: root / "v" / f"{s}.parquet" for s in stems}
        assert set(files[scene].values()) >= {scene.with_name(f"{s}.tif") for s in stems}
        thumbnail = _load(vectors)["assets"]["thumbnail"]["href"]
        assert all(p.is_file() for p in (*files[scene].values(), _client_path(vectors, thumbnail)))

        written = _tree(root)
        _add(root)
        assert _tree(root) == written

        for repair in (lambda: _portolan("check", root, "--fix", code=None), lambda: _force(root)):
            _as_an_old_release(root)
            authored = {path: _authored(path) for path in files}
            repair()
            assert {path: _files_by_key(path) for path in files} == files
            assert {path: _authored(path) for path in files} == authored


def _force(root: Path) -> None:
    _add(root, "--force")


def test_an_added_file_leaves_an_absent_or_remote_or_pattern_href(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a"})
    collection = root / "v" / "collection.json"
    kept = {
        "query": "./x.parquet?v=1",
        "percent": "./50%25.parquet",
        "remote": "s3://bucket/a b.parquet",
        "pattern": "./k=*/*.parquet",
    }
    document = _load(collection)
    document["assets"] |= {key: {"href": href, "roles": ["x"]} for key, href in kept.items()}
    document["assets"]["space"] = {"href": "./a b.txt", "roles": ["x"]}
    collection.write_text(json.dumps(document), "utf-8")

    _portolan("check", root, "--fix", code=None)

    hrefs = {key: asset["href"] for key, asset in _load(collection)["assets"].items()}
    assert {key: hrefs[key] for key in kept} == kept
    assert hrefs["space"] == "./a%20b.txt"


@pytest.mark.parametrize(
    ("assets", "links", "expected"),
    [
        pytest.param(["c d", "a%20b"], [], ["c%20d", "a%20b"], id="encoded-beside-plain"),
        pytest.param(["e f", "e%20f"], [], ["e%20f", "e%20f"], id="two-hrefs-of-one-file"),
        pytest.param(["é%20x"], [], ["é%20x"], id="escape-beside-non-ascii"),
        pytest.param(["a b"], ["a%20b"], ["a%20b", "a%20b"], id="encoded-link-of-plain-asset"),
        pytest.param(
            ["a b", "a%20b"],
            ["a b", "a%20b"],
            ["a%20b", "a%2520b", "a%20b", "a%2520b"],
            id="plain-links-of-plain-assets",
        ),
    ],
)
def test_the_repair_keeps_an_encoded_href(
    tmp_path: Path, assets: list[str], links: list[str], expected: list[str]
) -> None:
    root = _catalog(tmp_path / "c", {"z"})
    for name in ("a b", "a%20b", "c d", "e f", "é x", "é%20x"):
        (root / "v" / f"{name}.pmtiles").write_bytes(b"x")
    collection = root / "v" / "collection.json"
    document = _load(collection)
    document["assets"] |= {n: {"href": f"./{n}.pmtiles", "roles": ["visual"]} for n in assets}
    document["links"] += [{"rel": "pmtiles", "href": f"{name}.pmtiles"} for name in links]
    collection.write_text(json.dumps(document), "utf-8")

    _add(root, "--force")

    document = _load(collection)
    found = [document["assets"][name]["href"] for name in assets]
    found += [link["href"] for link in document["links"] if link["rel"] == "pmtiles"]
    assert [href.removeprefix("./") for href in found] == [f"{name}.pmtiles" for name in expected]


_TWINS = st.sampled_from(["a b", "a%20b", "a%2520b"])


@given(data=st.data(), stems=st.sets(_TWINS | _STEMS, min_size=1, max_size=3))
@example(data=None, stems={"a b", "a%20b"})
@example(data=None, stems={"a b", "a%20b", "a%2520b"})
@settings(max_examples=6)  # Each example runs `portolan` four times.
def test_a_written_catalog_keeps_its_hrefs_with_absent_files(
    data: st.DataObject | None, stems: set[str]
) -> None:
    absent = data.draw(st.sets(st.sampled_from(sorted(stems)))) if data else {"a b"}
    with tempfile.TemporaryDirectory() as folder:
        root = _catalog(Path(folder).resolve() / "c", stems)
        written = {path: _files_by_key(path) for path in _documents(root)}
        for stem in absent:
            (root / "v" / f"{stem}.parquet").unlink()
            (root / "r" / "scene" / f"{stem}.tif").unlink()

        _add(root)
        assert {path: _files_by_key(path) for path in _documents(root)} == written
        _portolan("check", root, "--fix", code=None)
        assert {path: _files_by_key(path) for path in _documents(root)} == written


@given(data=st.data(), stems=st.sets(_TWINS | _STEMS, min_size=1, max_size=3))
@example(data=None, stems={"a%20b"})
@example(data=None, stems={"a%20b", "a%2520b"})
@example(data=None, stems={"r#1", "a b%20c"})
@settings(max_examples=6)  # Each example runs `portolan` seven times.
def test_an_old_catalog_keeps_each_asset_while_files_leave_and_return(
    data: st.DataObject | None, stems: set[str]
) -> None:
    names = sorted(stems)
    absent = data.draw(st.sets(st.sampled_from(names))) if data else stems
    removed = data.draw(st.sampled_from(names)) if data else names[0]
    with tempfile.TemporaryDirectory() as folder:
        root = _catalog(Path(folder).resolve() / "c", stems)
        documents = vectors, scene = _documents(root)
        files = {path: _files_by_key(path) for path in documents}
        _as_an_old_release(root)
        authored: dict[Path, dict[str, tuple[Any, Any]]]
        authored = {path: {k: ("Title " + k, "kept") for k in files[path]} for path in documents}
        away = {
            path: path.read_bytes()
            for stem in absent
            for path in (root / "v" / f"{stem}.parquet", scene.with_name(f"{stem}.tif"))
        }
        for path in away:
            path.unlink()
        new = root / "v" / f"{unquote(names[0])}.parquet"
        if new.stem not in stems:
            _vector(new, 9)
            files[vectors][new.stem] = new
            authored[vectors][new.stem] = (None, None)

        def check() -> None:
            # An item that `add` does not visit keeps its old hrefs, and each reader repairs them.
            for path in documents:
                assets = (read_object(path) or {})["assets"]
                assets.pop("thumbnail", None)
                hrefs = {key: _client_path(path, asset["href"]) for key, asset in assets.items()}
                assert hrefs == files[path]
            notes = {path: _authored(path) for path in documents}
            # The thumbnail of a collection goes with its file.
            assert {p: {k: notes[p][k] for k in files[p]} for p in documents} == authored

        _add(root)
        check()
        gone = root / "v" / f"{removed}.parquet"
        _portolan("rm", "-f", gone, "--portolan-dir", root)
        for known in (files, authored):
            del known[vectors][removed]
        check()
        for path, content in away.items():
            if path != gone:
                path.write_bytes(content)
        _add(root, "--force")
        check()
        assert {path: _files_by_key(path) for path in documents} == files
        assert _load(vectors).get("table:row_count", 0) == len(files[vectors])


@pytest.mark.parametrize("recorded", [True, False])
def test_an_href_with_two_meanings_stays_with_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, recorded: bool
) -> None:
    root = _catalog(tmp_path / "c", {"a%20b"})
    _as_an_old_release(root)
    _vector(root / "v" / "a b.parquet", 9)
    if not recorded:
        path = root / "v" / "versions.json"
        versions = _load(path)
        del versions["versions"][-1]["assets"]["a%20b.parquet"]
        path.write_text(json.dumps(versions), "utf-8")

    _portolan("check", root, "--fix", code=None)

    href = _load(root / "v" / "collection.json")["assets"]["a%20b"]["href"]
    assert href == ("./a%2520b.parquet" if recorded else "./a%20b.parquet")
    warning = "a%20b.parquet stays, because it can also name a b.parquet"
    assert (warning in caplog.text) is not recorded


def test_each_reader_finds_the_files_of_an_old_catalog(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a%20b"})
    _as_an_old_release(root)
    before = _tree(root)

    assert "missing from disk" not in _portolan("check", root, "--metadata", code=None)
    assert resolve_asset_roles(root, "v/a%20b.parquet") == {"data"}
    assert resolve_asset_roles(root, "r/scene/a%20b.tif") == {"data"}
    assert _tree(root) == before


def test_an_update_of_an_old_item_refreshes_the_asset_of_that_file(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a b", "a%20b"})
    scene = _documents(root)[1]
    files = _files_by_key(scene)
    _as_an_old_release(root)

    update_item_metadata(scene, scene.with_name("a%20b.tif"))

    assert _files_by_key(scene) == files


def test_the_current_version_tells_what_an_old_href_names(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a%20b"})
    _as_an_old_release(root)
    path = root / "v" / "versions.json"
    versions = _load(path)
    later = {**versions["versions"][-1], "version": "9.0.0", "assets": {"a b.parquet": {}}}
    path.write_text(json.dumps({**versions, "versions": [*versions["versions"], later]}), "utf-8")

    assets = (read_object(root / "v" / "collection.json") or {})["assets"]

    assert assets["a%20b"]["href"] == "./a%2520b.parquet"


def test_an_old_catalog_with_two_like_names_has_no_drift(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a b", "a%20b"})
    _as_an_old_release(root)
    before = _tree(root)

    with memory_remote():
        _portolan("push", "s3://bucket/cat", "--catalog", root)

    assert _tree(root) == before


def test_a_name_with_escapes_gets_the_facts_of_a_plain_name(tmp_path: Path) -> None:
    facts = []
    for name in ("plain", "a b#1%"):
        root = _catalog(tmp_path / name[0], {name})
        tiles, collection = root / "v" / f"{name}.pmtiles", root / "v" / "collection.json"
        tiles.write_bytes(b"x")
        document = _load(collection)
        document["assets"]["tiles"] = {
            "href": f"./{file_href(name)}.pmtiles",
            "type": "application/vnd.pmtiles",
            "roles": ["visual"],
        }
        collection.write_text(json.dumps(document), "utf-8")
        _portolan("check", root, "--fix", code=None)
        document = _load(collection)
        layers = [k["pmtiles:layers"] for k in document["links"] if k["rel"] == "pmtiles"]
        facts.append((document["assets"][name]["proj:code"], layers))
        assert layers == [[name]]
    assert facts[0][0] == facts[1][0] == "OGC:CRS84"


@pytest.mark.parametrize("old", [False, True])
def test_an_item_lists_the_names_of_its_files(tmp_path: Path, old: bool) -> None:
    root = _catalog(tmp_path / "c", {"r#1", "a%20b"})
    if old:
        _as_an_old_release(root)

    paths = list_items(root, "r")[0].asset_paths
    assert sorted(path for path in paths if path.endswith(".tif")) == ["./a%20b.tif", "./r#1.tif"]


@pytest.mark.parametrize("old", [False, True])
@pytest.mark.parametrize(("removed", "kept"), [("a b", "a%20b"), ("a%20b", "a b")])
def test_remove_drops_the_asset_of_that_file_only(
    tmp_path: Path, removed: str, kept: str, old: bool
) -> None:
    root = _catalog(tmp_path / "c", {"a b", "a%20b"})
    if old:
        _as_an_old_release(root)

    _portolan("rm", "-f", root / "v" / f"{removed}.parquet", "--portolan-dir", root)

    assert _files_by_key(root / "v" / "collection.json") == {kept: root / "v" / f"{kept}.parquet"}
    assert [p.name for p in sorted((root / "v").glob("*.parquet"))] == [f"{kept}.parquet"]


@pytest.mark.parametrize("absent", [False, True])
@pytest.mark.parametrize("stem", ["a%20b", "r#1"])
def test_remove_of_an_old_asset_follows_its_record(
    tmp_path: Path, stem: str, absent: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _catalog(tmp_path / "c", {stem, "z"})
    _as_an_old_release(root)
    collection, file = root / "v" / "collection.json", root / "v" / f"{stem}.parquet"
    # This file has no record, so only the record of the other file tells what the href names.
    _vector(root / "v" / "a b.parquet", 9)
    if absent:
        file.unlink()
    remove = ("rm", "-f", file, "--portolan-dir", root)
    before = _tree(root)

    with monkeypatch.context() as broken:
        broken.setattr(
            "portolan_cli.version_ops.publish_version", Mock(side_effect=OSError("full"))
        )
        _portolan(*remove, code=None)
    assert _tree(root) == before

    _portolan(*remove)
    assert set(_load(collection)["assets"]) == {"z"}


def test_an_encoded_href_beside_an_asset_that_needs_it_stays(tmp_path: Path) -> None:
    """The record of ``a b`` is gone, and the second href needs the name ``a%20b``."""
    root = _catalog(tmp_path / "c", {"a b", "a%20b"})
    path = root / "v" / "versions.json"
    versions = _load(path)
    del versions["versions"][-1]["assets"]["a b.parquet"]
    path.write_text(json.dumps(versions), "utf-8")
    before = _files_by_key(root / "v" / "collection.json")

    _portolan("check", root, "--fix", code=None)

    assert _files_by_key(root / "v" / "collection.json") == before


def test_a_companion_table_href_is_encoded(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a"})
    table, scene_table = root / "v" / "t#1.parquet", root / "r" / "scene" / "t#1.parquet"
    for path in (table, scene_table):
        pq.write_table(pa.table({"code": [1]}), path)

    _add(root)

    assert [_files_by_key(path).get("t#1") for path in _documents(root)] == [table, scene_table]


@pytest.mark.parametrize("bare", [False, True])
def test_a_style_loads_the_tiles_of_a_name_with_escapes(tmp_path: Path, bare: bool) -> None:
    styles = tmp_path / "v" / "styles"
    styles.mkdir(parents=True)
    (tmp_path / "v" / "collection.json").write_text('{"assets": {}}', "utf-8")
    style = styles / "default.json"
    if bare:
        style.write_text(json.dumps({"sources": {"data": {"type": "vector"}}}), "utf-8")
        complete_style_sources(styles.parent, pmtiles_relative_path="a#b%20c?.pmtiles")
    else:
        write_default_style(
            styles.parent,
            source_layer="a",
            geometry_type="Point",
            pmtiles_relative_path="a#b%20c?.pmtiles",
        )

    url = _load(style)["sources"]["data"]["url"]

    assert _client_path(style, url.removeprefix("pmtiles://")) == tmp_path / "v/a#b%20c?.pmtiles"


def test_style_legend_and_tile_hrefs_are_encoded(tmp_path: Path) -> None:
    root = _catalog(tmp_path / "c", {"a"})
    directory = root / "v"
    collection = directory / "collection.json"
    for folder in ("styles", "legends"):
        (directory / folder).mkdir()
    style, sld = directory / "styles" / "s#1.json", directory / "styles" / "s?.sld"
    legend, tiles = directory / "legends" / "l%.png", directory / "t#1.pmtiles"
    style.write_text("{}", "utf-8")
    for path in (sld, legend, tiles):
        path.write_bytes(b"x")

    register_style_assets(directory, discover_styles(directory))
    register_legend_assets(directory, discover_legends(directory))
    document = _load(collection)
    # An earlier release wrote these two hrefs.
    document["assets"]["mine"] = {"href": "./t#1.pmtiles", "roles": ["visual"], "title": "Mine"}
    document["links"].append({"rel": "pmtiles", "href": "./t#1.pmtiles", "pmtiles:layers": ["a"]})
    collection.write_text(json.dumps(document), "utf-8")
    add_pmtiles_asset_to_collection(directory, "t#1", "./t%231.pmtiles")
    add_pmtiles_link_to_collection(directory, "./t%231.pmtiles", layers=["a"])

    files = _files_by_key(collection)
    assert files == {
        "a": directory / "a.parquet",
        "styles/s#1": style,
        "styles/s?.sld": sld,
        "legends/l%": legend,
        "mine": tiles,
    }
    assert _load(collection)["assets"]["mine"]["title"] == "Mine"
    links = [link["href"] for link in _load(collection)["links"] if link["rel"] == "pmtiles"]
    assert links == ["./t%231.pmtiles"]
