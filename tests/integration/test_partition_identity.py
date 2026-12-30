"""One item per Hive partition across ``add``, ``check``, ``check --fix`` and ``push``."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import duckdb
import geopandas
import numpy as np
import obstore
import pystac
import pytest
import rasterio
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from rasterio.transform import from_origin
from shapely.geometry import Point

from portolan_cli.partitioning import tree_pattern
from portolan_cli.preparation import _require_free
from portolan_core.errors import ItemFileTakenError
from tests.memory_remote import memory_remote, stored_json

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from click.testing import Result

    RunCli = Callable[..., Result]

pytestmark = pytest.mark.integration

STATES = ("01", "02", "04")
DATETIME = "2020-04-01"
REMOTE = "s3://bucket/catalog"


def _load(path: Path) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return loaded


def _dump(path: Path, data: dict[str, Any]) -> None:
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def _write_partition(path: Path, offset: int, rows: int = 3) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    geopandas.GeoDataFrame(
        {"value": list(range(rows))},
        geometry=[Point(offset + i / 10, offset) for i in range(rows)],
        crs="EPSG:4326",
    ).to_parquet(path)


def _build(root: Path, run: RunCli) -> Path:
    """Add ``blocks/state_fips=NN/NN.parquet``, the layout of the US Census catalog."""
    run("init", str(root), "--auto", "--license", "CC-BY-4.0")
    blocks = root / "blocks"
    for i, state in enumerate(STATES):
        _write_partition(blocks / f"state_fips={state}" / f"{state}.parquet", i)
    run("add", "--portolan-dir", str(root), "--datetime", DATETIME, str(blocks))
    return blocks


def _rename_items_to_stems(blocks: Path) -> None:
    """Turn each ``state_fips=NN.json`` into ``NN.json`` with the id ``NN``."""
    for state in STATES:
        directory = blocks / f"state_fips={state}"
        old = directory / f"state_fips={state}.json"
        item = _load(old)
        item["id"] = state
        _dump(directory / f"{state}.json", item)
        old.unlink()
    collection = _load(blocks / "collection.json")
    for link in collection["links"]:
        if link["rel"] == "item":
            state = link["href"].split("=")[1].split("/")[0]
            link["href"] = f"./state_fips={state}/{state}.json"
    _dump(blocks / "collection.json", collection)


def _point_the_link_at_01(blocks: Path) -> None:
    path = blocks / "collection.json"
    text = path.read_text(encoding="utf-8")
    path.write_text(text.replace("state_fips=01.json", "01.json"), encoding="utf-8")


def _items(blocks: Path) -> dict[str, dict[str, Any]]:
    """Every item document on disk, by its path below the collection."""
    found = {}
    for path in sorted(blocks.rglob("*.json")):
        data = _load(path)
        if data.get("type") == "Feature":
            found[path.relative_to(blocks).as_posix()] = data
    return found


def _item_links(blocks: Path) -> list[str]:
    links = _load(blocks / "collection.json")["links"]
    return sorted(link["href"].removeprefix("./") for link in links if link["rel"] == "item")


def _tree(root: Path) -> dict[str, bytes]:
    files = (path for path in root.rglob("*") if path.is_file())
    published = (path for path in files if ".portolan" not in path.parts)
    return {path.relative_to(root).as_posix(): path.read_bytes() for path in published}


def _tree_dirs(blocks: Path) -> set[str]:
    return {path.name for path in blocks.iterdir() if path.is_dir()}


@pytest.fixture(params=["directory name", "file stem"])
def blocks(request: pytest.FixtureRequest, tmp_path: Path, run_cli: RunCli) -> Path:
    """The partitioned collection, with either of the two item names in use."""
    built = _build(tmp_path / "catalog", run_cli)
    if request.param == "file stem":
        _rename_items_to_stems(built)
    return built


def _assert_one_item_each(blocks: Path) -> None:
    items = _items(blocks)
    assert len(items) == len(STATES), sorted(items)
    assert _item_links(blocks) == sorted(items)
    assert {item["properties"]["datetime"] for item in items.values()} == {"2020-04-01T00:00:00Z"}


def test_repeated_repairs_keep_one_item_per_partition(blocks: Path, run_cli: RunCli) -> None:
    """The second repair writes no byte."""
    root = blocks.parent
    run_cli("check", str(root), "--fix", expect=None)
    _assert_one_item_each(blocks)

    before = _tree(root)
    run_cli("check", str(root), "--fix", expect=None)
    assert _tree(root) == before


def test_check_reports_no_gap_for_a_healthy_collection(blocks: Path, run_cli: RunCli) -> None:
    result = run_cli("check", str(blocks.parent), "--json", expect=None)
    assert "workflow" not in json.loads(result.stdout)["data"]


def test_a_changed_partition_refreshes_its_own_item(blocks: Path, run_cli: RunCli) -> None:
    """The STALE repair finds the item by its asset href, whatever the item is called."""
    changed = blocks / "state_fips=02" / "02.parquet"
    _write_partition(changed, 40, rows=5)
    os.utime(changed, (2_000_000_000, 2_000_000_000))
    before = set(_items(blocks))

    result = run_cli("check", str(blocks.parent), "--fix", "--json", expect=None)

    fix = json.loads(result.stdout)["data"]["fix"]["metadata_fix"]
    assert fix["failure_count"] == 0, fix
    items = _items(blocks)
    assert set(items) == before
    _assert_one_item_each(blocks)
    touched = [i for i in items.values() if i["assets"]["data"]["href"].endswith("02.parquet")]
    assert [item["bbox"] for item in touched] == [[40.0, 40.0, 40.4, 40.0]]


def test_a_second_add_reuses_the_item(blocks: Path, run_cli: RunCli) -> None:
    before = set(_items(blocks))
    root = str(blocks.parent)
    run_cli("add", "--portolan-dir", root, "--force", "--datetime", DATETIME, str(blocks))
    assert set(_items(blocks)) == before
    _assert_one_item_each(blocks)


@pytest.mark.parametrize("change", ["forced", "changed file"])
@pytest.mark.parametrize(
    ("option", "default_year", "expected"),
    [
        ((), None, "2020-04-01T00:00:00Z"),
        (("--datetime", "2021-01-01"), 2019, "2021-01-01T00:00:00Z"),
        ((), 2019, "2019-01-01T00:00:00Z"),
    ],
)
def test_a_new_version_of_an_item_keeps_its_datetime(
    plain: Path,
    run_cli: RunCli,
    change: str,
    option: tuple[str, ...],
    default_year: int | None,
    expected: str,
) -> None:
    """The option wins, then metadata.yaml, then the datetime that the item has."""
    if default_year is not None:
        text = f"defaults:\n  temporal:\n    year: {default_year}\n"
        (plain / ".portolan").mkdir(exist_ok=True)
        (plain / ".portolan" / "metadata.yaml").write_text(text, encoding="utf-8")
    target = plain / "state_fips=01"
    if change == "changed file":
        _write_partition(target / "01.parquet", 7, rows=9)
        os.utime(target / "01.parquet", (2e9, 2e9))
    force = ("--force",) if change == "forced" else ()

    run_cli("add", "--portolan-dir", str(plain.parent), *option, *force, str(target))

    assert _load(target / "state_fips=01.json")["properties"]["datetime"] == expected


SENTINEL_RANGE = ("1900-01-01T00:00:00Z", "9999-12-31T23:59:59Z")


def test_a_null_time_range_does_not_drop_the_datetime(plain: Path, run_cli: RunCli) -> None:
    path = plain / "state_fips=01" / "state_fips=01.json"
    item = _load(path)
    item["properties"].update(start_datetime=None, end_datetime=None)
    _dump(path, item)

    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(path.parent))

    assert _load(path)["properties"]["datetime"] == "2020-04-01T00:00:00Z"


@pytest.mark.parametrize(
    ("moment", "stored", "expected"),
    [
        (None, ("2020-01-01T00:00:00Z", "2020-12-31T00:00:00Z"), None),
        (None, ("2020-13-01", "2020-12-31T00:00:00Z"), SENTINEL_RANGE),
        (None, (None, "2020-12-31T00:00:00Z"), SENTINEL_RANGE),
        ("", ("2020-01-01T00:00:00Z", "2020-12-31T00:00:00Z"), SENTINEL_RANGE),
    ],
    ids=["valid", "not a date", "null", "empty datetime"],
)
def test_a_new_version_of_an_item_keeps_a_valid_time_range(
    plain: Path,
    run_cli: RunCli,
    moment: str | None,
    stored: tuple[str | None, str],
    expected: tuple[str, str] | None,
) -> None:
    path = plain / "state_fips=01" / "state_fips=01.json"
    item = _load(path)
    start, end = stored
    item["properties"].update(datetime=moment, start_datetime=start, end_datetime=end)
    _dump(path, item)

    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(path.parent))

    properties = _load(path)["properties"]
    assert properties["datetime"] is None
    assert (properties["start_datetime"], properties["end_datetime"]) == (expected or stored)


@pytest.mark.parametrize(
    ("option", "local_files", "listed"),
    [((), True, False), (("--fix",), True, False), (("--live",), True, True), ((), False, True)],
    ids=["check", "check --fix", "check --live", "no local file"],
)
def test_check_lists_no_bucket_for_partitions_on_disk(
    plain: Path,
    run_cli: RunCli,
    monkeypatch: pytest.MonkeyPatch,
    option: tuple[str, ...],
    local_files: bool,
    listed: bool,
) -> None:
    """``add`` writes the bucket URL, and a check of the local tree needs no network for it."""
    (plain.parent / ".env").write_text(f"PORTOLAN_REMOTE={REMOTE}\n", encoding="utf-8")
    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(plain))
    glob = _load(plain / "collection.json")["partition:glob"]
    assert glob == f"{REMOTE}/blocks/state_fips=*/*.parquet"
    hosts: set[str] = set()

    def refuse(host: Any, *_args: Any, **_options: Any) -> Any:
        hosts.add(str(host))
        raise socket.gaierror(-2, "no network in this test")

    # Without the test proxy, each request resolves the name of its own host.
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    gone = [] if local_files else [plain / f"state_fips={s}" / f"{s}.parquet" for s in STATES]
    with _without(*gone):
        run_cli("check", str(plain.parent), *option, expect=None)

    assert bool(hosts & {"s3.amazonaws.com"}) is listed


@pytest.mark.parametrize("scope", ["all", "local"])
def test_check_compares_the_partition_schemas_on_disk(
    plain: Path, run_cli: RunCli, scope: str
) -> None:
    """The bucket URL does not stop the comparison, which reads the local files."""
    collection = _load(plain / "collection.json")
    collection["partition:glob"] = f"{REMOTE}/blocks/state_fips=*/*.parquet"
    _dump(plain / "collection.json", collection)
    path = plain / "state_fips=01" / "01.parquet"
    before = path.read_bytes()
    frame = geopandas.read_parquet(path)
    frame.assign(value=frame["value"].astype(str)).to_parquet(path)

    result = run_cli("check", str(plain.parent), "--data-scope", scope, "--json", expect=None)

    path.write_bytes(before)
    rules = {finding["rule_id"] for finding in json.loads(result.stdout)["data"]["findings"]}
    assert "PTL-DAT-014" in rules
    assert "PTL-PRT-002" not in rules


@pytest.mark.parametrize("on_disk", [True, False], ids=["on disk", "already deleted"])
def test_rm_lowers_the_file_count(plain: Path, run_cli: RunCli, on_disk: bool) -> None:
    """The item goes with its data file, and so does each link to a deleted file."""
    before = _load(plain / "collection.json")["partition:file_count"]
    path = plain / "state_fips=01" / "01.parquet"
    if not on_disk:
        path.unlink()

    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(path))

    assert before == len(STATES)
    assert _load(plain / "collection.json")["partition:file_count"] == len(STATES) - 1
    assert not (path.parent / "state_fips=01.json").exists()
    assert _item_links(plain) == sorted(_items(plain))


@pytest.mark.parametrize("name", ["notes.csv", "part-0.parquet"])
def test_rm_of_one_file_keeps_its_neighbours(plain: Path, run_cli: RunCli, name: str) -> None:
    directory = plain / "state_fips=01"
    (directory / "notes.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    shutil.copy(directory / "01.parquet", directory / "part-0.parquet")
    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(directory))
    before = {p.name: p.read_bytes() for p in directory.iterdir() if p.suffix != ".json"}

    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(directory / name))

    after = {p.name: p.read_bytes() for p in directory.iterdir() if p.suffix != ".json"}
    assert after == {key: value for key, value in before.items() if key != name}
    assert (directory / "state_fips=01.json").is_file()


@pytest.mark.parametrize("option", ["--dry-run", "--force", None])
def test_rm_of_a_directory_lists_untracked_files(
    plain: Path, run_cli: RunCli, option: str | None
) -> None:
    directory = plain / "state_fips=01"
    (directory / "PRIVATE.txt").write_text("mine", encoding="utf-8")
    options = [option] if option else []

    result = run_cli(
        "rm", "--portolan-dir", str(plain.parent), *options, str(directory), expect=None
    )

    assert "PRIVATE.txt" in result.output
    assert "does not track" in result.output
    assert directory.exists() is (option != "--force")


def test_rm_keep_of_a_missing_file_keeps_its_item(plain: Path, run_cli: RunCli) -> None:
    gone = plain / "state_fips=01" / "01.parquet"
    item = gone.with_name("state_fips=01.json")
    before = item.read_bytes()

    with _without(gone):
        result = run_cli("rm", "--portolan-dir", str(plain.parent), "--keep", str(gone))
        assert item.read_bytes() == before

    assert "Kept item state_fips=01.json. It still names 01.parquet" in result.output
    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(gone.parent))


def test_rm_of_a_missing_file_deletes_no_data(plain: Path, run_cli: RunCli) -> None:
    """Files that no item names stay, whatever their format is."""
    gone = plain / "state_fips=01" / "01.parquet"
    others = [gone.parent / name for name in ("cube.zarr/a", "points.copc.laz", "notes.xlsx")]
    others[0].parent.mkdir()
    for other in others:
        other.write_bytes(b"data")
    gone.unlink()

    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(gone))

    kept = [other.is_file() for other in others]
    for other in others:
        other.unlink()
    others[0].parent.rmdir()
    assert kept == [True, True, True]
    assert len(_items(plain)) == len(STATES) - 1


@pytest.mark.parametrize("on_disk", [True, False], ids=["on disk", "already deleted"])
def test_rm_updates_an_item_beside_the_collection(
    tmp_path: Path, run_cli: RunCli, on_disk: bool
) -> None:
    root = _build(tmp_path / "catalog", run_cli).parent
    scene = root / "scenes" / "scene.parquet"
    scene.parent.mkdir()
    shutil.copy(root / "blocks" / "state_fips=01" / "01.parquet", scene)
    run_cli("add", "--portolan-dir", str(root), "--item-id", "scene", str(scene))
    assert (scene.parent / "scene.json").is_file()
    if not on_disk:
        scene.unlink()

    run_cli("rm", "--portolan-dir", str(root), "--force", str(scene))

    assert not (scene.parent / "scene.json").exists()


@pytest.mark.parametrize("on_disk", [True, False], ids=["on disk", "already deleted"])
@pytest.mark.parametrize("target", ["a.parquet", "notes.xml"])
def test_rm_respects_a_companion_of_two_items(tmp_path: Path, target: str, on_disk: bool) -> None:
    """The companion stays tracked while an item names it, and leaves every item when it goes."""
    from portolan_cli.remove import remove_files

    scenes = tmp_path / "scenes"
    scenes.mkdir()
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text("{}", encoding="utf-8")
    links = [{"rel": "item", "href": f"./{name}.json"} for name in ("a", "b")]
    _dump(scenes / "collection.json", {"type": "Collection", "id": "scenes", "links": links})
    for name, neighbour in (("a", "b"), ("b", "a")):
        assets = {
            "data": {"href": f"./{name}.parquet", "roles": ["data"]},
            "neighbour": {"href": f"./{neighbour}.parquet", "roles": ["data"]},
            "notes": {"href": "./notes.xml", "roles": ["metadata"]},
            "broken": {"title": "an asset that an author wrote without an href"},
        }
        _dump(
            scenes / f"{name}.json",
            {"type": "Feature", "stac_version": "1.1.0", "id": name, "assets": assets},
        )
    tracked = {}
    for name in ("a.parquet", "b.parquet", "notes.xml"):
        (scenes / name).write_bytes(b"data")
        tracked[name] = {"href": f"scenes/{name}", "sha256": "0" * 64, "size_bytes": 4}
    version = {"version": "1.0.0", "created": "2020-01-01T00:00:00Z", "breaking": False}
    version |= {"assets": tracked, "changes": sorted(tracked)}
    _dump(
        scenes / "versions.json",
        {"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]},
    )
    if not on_disk:
        (scenes / target).unlink()

    removed, _skipped = remove_files(paths=[scenes / target], catalog_root=tmp_path)

    assert removed[0] == scenes / target
    items = {path.name: _load(path) for path in scenes.glob("?.json")}
    assert sorted(items) == (["b.json"] if target == "a.parquet" else ["a.json", "b.json"])
    hrefs = {asset.get("href") for item in items.values() for asset in item["assets"].values()}
    assert f"./{target}" not in hrefs
    latest = _load(scenes / "versions.json")["versions"][-1]["assets"]
    assert sorted(latest) == sorted({"a.parquet", "b.parquet", "notes.xml"} - {target})


def test_rm_of_a_companion_keeps_two_items_of_one_file(tmp_path: Path) -> None:
    from portolan_cli.remove import remove_files

    scenes = tmp_path / "scenes"
    scenes.mkdir()
    links = [{"rel": "item", "href": f"./{name}.json"} for name in ("bar", "foo")]
    _dump(scenes / "collection.json", {"type": "Collection", "id": "scenes", "links": links})
    (scenes / "x.parquet").write_bytes(b"data")
    assets = {
        "data": {"href": "./x.parquet", "roles": ["data"]},
        "notes": {"href": "./notes.xml", "roles": ["metadata"]},
    }
    for name in ("bar", "foo"):
        _dump(
            scenes / f"{name}.json",
            {"type": "Feature", "stac_version": "1.1.0", "id": name, "assets": assets},
        )

    remove_files(paths=[scenes / "notes.xml"], catalog_root=tmp_path)

    for name in ("bar", "foo"):
        assert list(_load(scenes / f"{name}.json")["assets"]) == ["data"]


@pytest.mark.parametrize(
    ("missing", "kept", "still_tracked"),
    [("01.parquet", False, set()), ("notes.xml", True, {"01.parquet"})],
    ids=["the data", "a companion"],
)
def test_rm_of_a_missing_file_untracks_what_no_item_names(
    plain: Path, run_cli: RunCli, missing: str, kept: bool, still_tracked: set[str]
) -> None:
    directory = plain / "state_fips=01"
    (directory / "notes.xml").write_text("<notes/>", encoding="utf-8")
    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(directory))
    (directory / missing).unlink()

    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(directory / missing))

    assets = _load(plain / "versions.json")["versions"][-1]["assets"].values()
    names = {a["href"].rpartition("/")[2] for a in assets if "state_fips=01" in a["href"]}
    assert (directory / "state_fips=01.json").exists() is kept
    assert names & {"01.parquet", "notes.xml"} == still_tracked
    assert (directory / "notes.xml").exists() is not kept


def test_rm_repairs_an_item_whose_file_is_no_longer_tracked(plain: Path, run_cli: RunCli) -> None:
    gone = plain / "state_fips=01" / "01.parquet"
    versions = _load(plain / "versions.json")
    versions["versions"][-1]["assets"] = {
        key: asset
        for key, asset in versions["versions"][-1]["assets"].items()
        if "state_fips=01" not in asset["href"]
    }
    _dump(plain / "versions.json", versions)
    gone.unlink()

    preview = run_cli("rm", "--portolan-dir", str(plain.parent), "--dry-run", str(gone))
    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(gone))

    assert "01.parquet" in preview.output
    assert _load(plain / "collection.json")["partition:file_count"] == len(STATES) - 1


def test_rm_of_a_missing_file_keeps_the_other_data(plain: Path, run_cli: RunCli) -> None:
    gone = plain / "state_fips=01" / "01.parquet"
    other = gone.with_name("more.parquet")
    shutil.copy(gone, other)
    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(gone.parent))
    gone.unlink()

    run_cli("rm", "--portolan-dir", str(plain.parent), "--force", str(gone))

    assert other.is_file()
    named = [asset["href"] for i in _items(plain).values() for asset in i["assets"].values()]
    assert "./more.parquet" in named
    assert "./01.parquet" not in named


def _build_flat(root: Path, run: RunCli) -> Path:
    """The items ``a`` and ``b`` in one directory."""
    source = _build(root, run) / "state_fips=01" / "01.parquet"
    flat = root / "flat"
    flat.mkdir()
    for name in ("a", "b"):
        path = flat / f"{name}.parquet"
        shutil.copy(source, path)
        run("add", "--portolan-dir", str(root), "--item-id", name, str(path))
    return flat


def test_a_flat_item_lists_only_its_own_files(tmp_path: Path, run_cli: RunCli) -> None:
    """After ``rm`` of one, ``push`` finds every file that the version names."""
    flat = _build_flat(tmp_path / "catalog", run_cli)
    root = flat.parent

    names = {asset["href"] for asset in _load(flat / "b.json")["assets"].values()}
    assert not [name for name in names if "a." in name], names

    run_cli("rm", "--portolan-dir", str(root), "--force", str(flat / "a.parquet"))
    with memory_remote():
        run_cli("push", REMOTE, "--catalog", str(root), "--collection", "flat")


def test_rm_repairs_a_catalog_whose_item_lists_another(tmp_path: Path, run_cli: RunCli) -> None:
    """An earlier release tracked ``a.json`` as an asset of the item ``b``."""
    flat = _build_flat(tmp_path / "catalog", run_cli)
    root = flat.parent
    other = _load(flat / "b.json")
    other["assets"]["a.json"] = {"href": "./a.json", "roles": ["metadata"]}
    _dump(flat / "b.json", other)
    versions = _load(flat / "versions.json")
    data = (flat / "a.json").read_bytes()
    versions["versions"][-1]["assets"]["a.json"] = {
        "href": "flat/a.json",
        "sha256": hashlib.sha256(data).hexdigest(),
        "size_bytes": len(data),
    }
    _dump(flat / "versions.json", versions)

    run_cli("rm", "--portolan-dir", str(root), "--force", str(flat / "a.parquet"))

    assert "a.json" not in _load(flat / "b.json")["assets"]
    assert "a.json" not in _load(flat / "versions.json")["versions"][-1]["assets"]
    with memory_remote():
        run_cli("push", REMOTE, "--catalog", str(root), "--collection", "flat")


def test_a_push_to_another_bucket_publishes_its_url(plain: Path, run_cli: RunCli) -> None:
    root = plain.parent
    (root / ".env").write_text("PORTOLAN_REMOTE=s3://staging/cat\n", encoding="utf-8")
    run_cli("add", "--portolan-dir", str(root), "--force", str(plain))
    assert _load(plain / "collection.json")["partition:glob"].startswith("s3://staging/cat/")

    with memory_remote("cat") as store:
        run_cli("push", "s3://prod/cat", "--catalog", str(root), "--collection", "blocks")
        published = stored_json(store, "cat/blocks/collection.json")

    assert published["partition:glob"] == "s3://prod/cat/blocks/state_fips=*/*.parquet"


@pytest.mark.parametrize("changed", [True, False])
def test_a_kept_datetime_of_changed_data_is_reported(
    plain: Path, run_cli: RunCli, changed: bool
) -> None:
    path = plain / "state_fips=01" / "01.parquet"
    if changed:
        shutil.copy(plain / "state_fips=02" / "02.parquet", path)

    result = run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(path))

    told = "its datetime stays 2020-04-01T00:00:00Z. To set it, use --datetime" in result.output
    assert told is changed


@pytest.mark.parametrize("option", [(), ("--json",)])
def test_a_dotenv_that_is_not_utf8_gives_an_error(
    plain: Path, run_cli: RunCli, option: tuple[str, ...]
) -> None:
    (plain.parent / ".env").write_bytes(b"PORTOLAN_REMOTE=s3://b\xe9/cat\n")
    result = run_cli("check", str(plain.parent), *option, expect=1)
    assert "not UTF-8" in result.output
    if option:
        assert json.loads(result.stdout)["errors"][0]["type"] == "ConfigParseError"


def test_add_reuses_the_item_of_a_remote_copy(plain: Path, run_cli: RunCli) -> None:
    directory = plain / "state_fips=01"
    item = _load(directory / "state_fips=01.json")
    url = "https://example.org/blocks/01.parquet"
    item["assets"]["data"]["href"] = url
    item["id"] = "01"
    _dump(directory / "01.json", item)
    (directory / "state_fips=01.json").unlink()
    _point_the_link_at_01(plain)

    result = run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(directory))

    assert [path.name for path in directory.glob("*.json")] == ["01.json"]
    assert f"Item '01' now names 01.parquet on disk in place of {url}" in result.output


@pytest.mark.parametrize("option", [(), ("--item-id", "state_fips=01")])
def test_add_reports_each_url_that_it_replaces(
    plain: Path, run_cli: RunCli, option: tuple[str, ...]
) -> None:
    """The URL can have another file name than the file on disk."""
    path = plain / "state_fips=01" / "state_fips=01.json"
    item = _load(path)
    item["assets"]["data"]["href"] = "https://example.org/other.parquet"
    _dump(path, item)

    data = str(path.with_name("01.parquet"))
    result = run_cli("add", "--portolan-dir", str(plain.parent), "--force", *option, data)

    assert "in place of https://example.org/other.parquet" in result.output


def _write_raster(path: Path, value: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(
        path, "w", driver="GTiff", width=8, height=8, count=1, dtype="uint8", nodata=0,
        crs="EPSG:4326", transform=from_origin(0, 1, 0.1, 0.1),
    ) as target:  # fmt: skip
        target.write(np.full((1, 8, 8), value, dtype="uint8"))


def test_a_second_raster_joins_the_item_and_keeps_its_times(
    tmp_path: Path, run_cli: RunCli
) -> None:
    """The item has its own file name, id, and range. None of them come from the directory."""
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    scene = root / "images" / "scene"
    _write_raster(scene / "a.tif", 1)
    add = ("add", "--portolan-dir", str(root))
    result = run_cli(*add, "--item-id", "custom", str(scene / "a.tif"))
    assert "its datetime stays" not in result.output
    item = _load(scene / "custom.json")
    times = {
        "datetime": "2020-04-01T00:00:00Z",
        "start_datetime": "2020-01-01T00:00:00Z",
        "end_datetime": "2021-01-01T00:00:00Z",
    }
    item["properties"] |= times
    item["id"] = "my-scene"
    _dump(scene / "custom.json", item)

    _write_raster(scene / "b.tif", 2)
    run_cli(*add, str(scene / "b.tif"))
    run_cli(*add, "--force", str(scene))

    assert [path.name for path in scene.glob("*.json")] == ["custom.json"]
    item = _load(scene / "custom.json")
    assert item["id"] == "my-scene"
    assert item["assets"]["data"]["href"].endswith("a.tif")
    assert {key: item["properties"].get(key) for key in times} == times


@pytest.mark.parametrize("name", ["aoi.json", "scene.json"])
def test_add_never_replaces_a_geojson_file(tmp_path: Path, run_cli: RunCli, name: str) -> None:
    """A GeoJSON Feature has the type of an item, and ``scene.json`` has the name of the new one."""
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    scene = root / "images" / "scene"
    _write_raster(scene / "a.tif", 1)
    geometry = {"type": "Point", "coordinates": [0.1, 0.2]}
    feature = json.dumps({"type": "Feature", "properties": {"n": 1}, "geometry": geometry})
    (scene / name).write_text(feature, encoding="utf-8")

    taken = name == "scene.json"
    result = run_cli(
        "add", "--portolan-dir", str(root), str(scene / "a.tif"), expect=1 if taken else 0
    )

    assert (scene / name).read_text(encoding="utf-8") == feature
    assert ("holds a file that the catalog does not own" in result.output) is taken
    assert (scene / "scene.json").is_file()


@pytest.mark.parametrize(
    "text",
    [
        '\ufeff{"type": "Feature", "properties": {}, "geometry": null}',
        '{"type" : "Feature", "properties": {"stac_version": 1}, "geometry": null}',
        json.dumps({"properties": {"n": "x" * 9000}, "geometry": None, "type": "Feature"}),
    ],
    ids=["byte order mark", "space before the colon", "type at the end"],
)
def test_an_item_file_that_holds_geojson_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / "scene.json"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ItemFileTakenError):
        _require_free(path)


def test_a_new_item_reports_no_kept_datetime(tmp_path: Path, run_cli: RunCli) -> None:
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    for name in ("a", "b"):
        _write_raster(root / "images" / "scene" / f"{name}.tif", 1)

    result = run_cli("add", "--portolan-dir", str(root), str(root / "images"))

    assert "its datetime stays" not in result.output


def test_a_kept_range_of_changed_data_is_reported(plain: Path, run_cli: RunCli) -> None:
    path = plain / "state_fips=01" / "state_fips=01.json"
    item = _load(path)
    item["properties"] |= {
        "datetime": None,
        "start_datetime": "2020-01-01T00:00:00Z",
        "end_datetime": "2021-01-01T00:00:00Z",
    }
    _dump(path, item)
    shutil.copy(plain / "state_fips=02" / "02.parquet", path.with_name("01.parquet"))

    result = run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(path.parent))

    assert "stays 2020-01-01T00:00:00Z to 2021-01-01T00:00:00Z." in result.output


def test_add_reuses_an_item_without_roles(plain: Path, run_cli: RunCli) -> None:
    directory = plain / "state_fips=01"
    item = _load(directory / "state_fips=01.json")
    del item["assets"]["data"]["roles"]
    _dump(directory / "01.json", item)
    (directory / "state_fips=01.json").unlink()
    _point_the_link_at_01(plain)

    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(directory))

    assert [path.name for path in directory.glob("*.json")] == ["01.json"]


def test_check_reads_no_local_file_for_a_glob_outside_the_remote(tmp_path: Path) -> None:
    (tmp_path / "s=01").mkdir()
    (tmp_path / "s=01" / "01.parquet").write_bytes(b"x")
    document = {
        "partition:keys": [{"name": "s", "type": "string"}],
        "partition:glob": "s3://other/archive/blocks/s=*/*.parquet",
    }
    assert tree_pattern(document, tmp_path, "blocks", "s3://bucket/cat") is None
    for remote in ("s3://other/archive", "https://example.org/cat", None):
        assert tree_pattern(document, tmp_path, "blocks", remote) == "s=*/*.parquet"


def test_a_remote_in_the_config_file_stops_no_command(plain: Path, run_cli: RunCli) -> None:
    root = plain.parent
    (root / ".portolan" / "config.yaml").write_text("remote: s3://b/other\n", encoding="utf-8")

    run_cli("add", "--portolan-dir", str(root), "--force", str(plain))
    result = run_cli("check", str(root), "--fix", expect=1)
    assert "set PORTOLAN_REMOTE and run this again" in result.output
    with memory_remote() as store:
        run_cli("push", REMOTE, "--catalog", str(root), "--collection", "blocks")
        published = stored_json(store, "catalog/blocks/collection.json")

    assert published["partition:glob"].startswith(f"{REMOTE}/blocks/")


def test_a_flat_collection_keeps_its_counts_after_rm(tmp_path: Path, run_cli: RunCli) -> None:
    """The items hold the data, so the collection has no asset to count."""
    flat = _build_flat(tmp_path / "catalog", run_cli)
    before = _load(flat / "collection.json")
    run_cli("rm", "--portolan-dir", str(flat.parent), "--force", str(flat / "a.parquet"))
    after = _load(flat / "collection.json")

    assert {k for k in before if k.startswith("table:")} == {
        k for k in after if k.startswith("table:")
    }


def test_the_item_index_holds_each_partition_once(blocks: Path, run_cli: RunCli) -> None:
    import pyarrow.parquet as pq

    run_cli("check", str(blocks.parent), "--fix", expect=None)
    run_cli("stac-geoparquet", "--catalog", str(blocks.parent), "--collection", "blocks")
    ids = pq.read_table(blocks / "items.parquet", columns=["id"]).column("id").to_pylist()
    assert sorted(map(str, ids)) == sorted(item["id"] for item in _items(blocks).values())


@pytest.fixture
def plain(tmp_path: Path, run_cli: RunCli) -> Path:
    return _build(tmp_path / "catalog", run_cli)


def _workflow(blocks: Path, run_cli: RunCli) -> dict[str, Any]:
    result = run_cli("check", str(blocks.parent), "--no-data", "--json", expect=None)
    workflow: dict[str, Any] = json.loads(result.stdout)["data"].get("workflow", {})
    return workflow


def test_a_companion_does_not_track_the_item_file(plain: Path, run_cli: RunCli) -> None:
    """The item file is no asset, also when its name is not the id."""
    partition = plain / "state_fips=01"
    (partition / "state_fips=01.json").rename(partition / "01.json")
    collection = (plain / "collection.json").read_text(encoding="utf-8")
    collection = collection.replace("state_fips=01/state_fips=01.json", "state_fips=01/01.json")
    (plain / "collection.json").write_text(collection, encoding="utf-8")
    (partition / "notes.csv").write_text("a,b\n1,2\n", encoding="utf-8")

    run_cli("add", "--portolan-dir", str(plain.parent), "--force", str(plain))

    hrefs = {asset["href"] for asset in _load(partition / "01.json")["assets"].values()}
    assert "notes.csv" in {href.removeprefix("./") for href in hrefs}
    assert not [href for href in hrefs if href.endswith(".json")]
    versions = _load(plain / "versions.json")["versions"][-1]["assets"]
    assert not [key for key in versions if key.startswith("state_fips=01/01.json")]


def test_a_changed_companion_keeps_the_footprint(plain: Path, run_cli: RunCli) -> None:
    from portolan_cli.metadata.update import update_item_metadata

    partition = plain / "state_fips=01"
    item_path = partition / "state_fips=01.json"
    item = _load(item_path)
    _write_partition(partition / "labels.parquet", 70)
    labels = {"href": "labels.parquet", "roles": ["metadata"]}
    extra = {**item, "assets": {**item["assets"], "labels": labels}}
    _dump(item_path, extra)

    update_item_metadata(item_path, partition / "labels.parquet")

    assert _load(item_path)["bbox"] == item["bbox"]
    (partition / "labels.parquet").unlink()
    _dump(item_path, item)


def test_repair_in_a_sub_catalog_uses_the_managed_root(
    tmp_path: Path, run_cli: RunCli, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bucket URL holds the path from the root that is published."""
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    blocks = root / "census" / "blocks"
    for i, state in enumerate(STATES):
        _write_partition(blocks / f"state_fips={state}" / f"{state}.parquet", i)
    run_cli("add", "--portolan-dir", str(root), "--datetime", DATETIME, str(blocks))
    assert (root / "census" / "catalog.json").is_file()
    monkeypatch.setenv("PORTOLAN_REMOTE", REMOTE)

    run_cli("check", str(root / "census"), "--fix", "--no-data", expect=None)

    glob = _load(blocks / "collection.json")["partition:glob"]
    assert glob == f"{REMOTE}/census/blocks/state_fips=*/*.parquet"


def test_repair_reads_the_env_file_of_an_unmanaged_catalog(
    plain: Path, run_cli: RunCli, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A catalog with no .portolan directory still sets its remote in .env."""
    root = tmp_path / "unmanaged"
    shutil.copytree(plain.parent, root, ignore=shutil.ignore_patterns(".portolan", ".env"))
    (root / ".env").write_text(f"PORTOLAN_REMOTE={REMOTE}\n", encoding="utf-8")
    # The CLI loads .env into the environment, so register the variable for teardown.
    monkeypatch.setenv("PORTOLAN_REMOTE", "")
    monkeypatch.delenv("PORTOLAN_REMOTE")

    run_cli("check", str(root), "--fix", "--no-data", expect=None)

    glob = _load(root / "blocks" / "collection.json")["partition:glob"]
    assert glob == f"{REMOTE}/blocks/state_fips=*/*.parquet"


@contextmanager
def _without(*paths: Path) -> Iterator[None]:
    """Take files away for one block. The catalog checks at teardown need them back."""
    contents = {path: path.read_bytes() for path in paths}
    for path in paths:
        path.unlink()
    try:
        yield
    finally:
        for path, content in contents.items():
            path.write_bytes(content)


def test_an_encoded_asset_href_names_its_file(tmp_path: Path, run_cli: RunCli) -> None:
    root = tmp_path / "catalog"
    run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
    blocks = root / "blocks"
    _write_partition(blocks / "n=1" / "a b.parquet", 0)
    run_cli("add", "--portolan-dir", str(root), "--datetime", DATETIME, str(blocks))
    path = blocks / "n=1" / "n=1.json"
    item = _load(path)
    item["assets"]["data"]["href"] = "./a%20b.parquet"
    _dump(path, item)

    assert _workflow(blocks, run_cli) == {}
    run_cli("check", str(root), "--fix", "--no-data", expect=None)
    assert set(_items(blocks)) == {"n=1/n=1.json"}
    assert _workflow(blocks, run_cli) == {}


def test_a_missing_file_with_two_manifests_counts_once(plain: Path, run_cli: RunCli) -> None:
    collection = _load(plain / "collection.json")
    collection["assets"]["one_state"] = {
        "href": "./state_fips=01/01.parquet",
        "type": "application/vnd.apache.parquet",
        "roles": ["data"],
    }
    _dump(plain / "collection.json", collection)
    with _without(plain / "state_fips=01" / "01.parquet"):
        missing = _workflow(plain, run_cli)["missing"]
    assert missing == ["blocks/state_fips=01/01.parquet"]


def test_a_changed_file_updates_the_item_that_check_matched(tmp_path: Path) -> None:
    """The collection also names the file, and the file sits below the directory of its item."""
    from portolan_cli.metadata.fix import fix_metadata
    from portolan_cli.metadata.scan import scan_catalog_metadata

    blocks = tmp_path / "blocks"
    _write_partition(blocks / "s=1" / "files" / "1.parquet", 7)
    _dump(tmp_path / "catalog.json", {"type": "Catalog", "id": "root", "links": []})
    asset = {"href": "./s=1/files/1.parquet", "roles": ["data"]}
    _dump(blocks / "collection.json", {"id": "blocks", "links": [], "assets": {"one": asset}})
    item = {
        "type": "Feature",
        "stac_version": "1.1.0",
        "id": "s=1",
        "collection": "blocks",
        "geometry": None,
        "bbox": [0, 0, 1, 1],
        "properties": {"datetime": None},
        "links": [],
        "assets": {"data": {"href": "./files/1.parquet", "roles": ["data"]}},
    }
    _dump(blocks / "s=1" / "s=1.json", item)

    report = scan_catalog_metadata(tmp_path)
    assert [(found.status.value, found.file_path.name) for found in report.results] == [
        ("stale", "1.parquet")
    ]
    fixed = fix_metadata(tmp_path, report)

    assert fixed.failure_count == 0
    assert _load(blocks / "s=1" / "s=1.json")["bbox"] == [7.0, 7.0, 7.2, 7.0]
    assert set(_items(blocks)) == {"s=1/s=1.json"}


def test_two_items_of_one_directory_each_register_a_file(plain: Path, run_cli: RunCli) -> None:
    directory = plain / "state_fips=01"
    _write_partition(directory / "more.parquet", 5)
    item = _load(directory / "state_fips=01.json")
    item["assets"] = {"data": {**item["assets"]["data"], "href": "./more.parquet"}}
    _dump(directory / "more.json", {**item, "id": "more"})
    workflow = _workflow(plain, run_cli)
    (directory / "more.json").unlink()
    (directory / "more.parquet").unlink()
    assert workflow.get("unregistered", []) == []


def test_check_reports_two_items_of_one_file(plain: Path, run_cli: RunCli) -> None:
    first = plain / "state_fips=01" / "state_fips=01.json"
    second = first.with_name("01.json")
    item = _load(first)
    _dump(second, {**item, "id": "01"})
    collection = _load(plain / "collection.json")
    collection["links"].append({"rel": "item", "href": "./state_fips=01/01.json"})
    _dump(plain / "collection.json", collection)

    workflow = _workflow(plain, run_cli)
    assert workflow["duplicate_items"] == {
        "blocks/state_fips=01/01.parquet": [
            "blocks/state_fips=01/01.json",
            "blocks/state_fips=01/state_fips=01.json",
        ]
    }
    assert "state_fips=01.json" in workflow["message"]

    run_cli("check", str(plain.parent), "--fix", "--no-data", expect=None)
    assert first.is_file()
    assert second.is_file()


def test_check_separates_no_file_from_no_metadata(plain: Path, run_cli: RunCli) -> None:
    """A gone file, a file with no item, and an empty pattern are three findings."""
    original = _load(plain / "collection.json")
    collection = _load(plain / "collection.json")
    collection["assets"]["extra"] = {"href": "./old/*.parquet", "roles": ["data"]}
    collection["assets"]["all"] = {"href": "./state_fips=*/*.parquet", "roles": ["data"]}
    _dump(plain / "collection.json", collection)
    _write_partition(plain / "new" / "new.parquet", 9)

    with _without(plain / "state_fips=01" / "01.parquet"):
        workflow = _workflow(plain, run_cli)
    _dump(plain / "collection.json", original)

    assert workflow["missing"] == ["blocks/state_fips=01/01.parquet"]
    assert workflow["no_metadata"] == ["blocks/new/new.parquet"]
    assert workflow["unmatched_patterns"] == ["blocks/old/*.parquet"]


def _add_glob_asset(blocks: Path, key: str) -> None:
    collection = _load(blocks / "collection.json")
    collection["assets"][key] = {
        "href": "./state_fips=*/*.parquet",
        "type": "application/vnd.apache.parquet",
        "roles": ["data"],
    }
    _dump(blocks / "collection.json", collection)


@pytest.mark.parametrize("command", ["add", "check", "push"])
def test_each_removed_asset_is_named(plain: Path, run_cli: RunCli, command: str) -> None:
    from tests.memory_remote import memory_remote, stored_json

    _add_glob_asset(plain, "every_state")
    root = str(plain.parent)
    arguments = {
        "add": ("add", "--portolan-dir", root, "--force", str(plain)),
        "check": ("check", root, "--fix", "--no-data"),
        "push": ("push", REMOTE, "--catalog", root, "--collection", "blocks"),
    }[command]

    with memory_remote() as store:
        result = run_cli(*arguments, expect=None if command == "check" else 0)
        if command == "push":
            written = stored_json(store, "catalog/blocks/collection.json")
        else:
            written = _load(plain / "collection.json")

    assert "every_state" not in written["assets"]
    assert "'every_state'" in result.output
    run_cli("check", root, "--fix", "--no-data", expect=None)


def test_repair_drops_the_glob_asset_and_keeps_the_files(plain: Path, run_cli: RunCli) -> None:
    collection = _load(plain / "collection.json")
    assert not [a for a in collection["assets"].values() if "*" in a["href"]]
    _add_glob_asset(plain, "partitioned_data")
    files = {path: path.read_bytes() for path in plain.rglob("*.parquet")}

    run_cli("check", str(plain.parent), "--fix", expect=None)

    assert "partitioned_data" not in _load(plain / "collection.json")["assets"]
    kept = {path: path.read_bytes() for path in files}
    kept.pop(plain / "items.parquet", None)
    files.pop(plain / "items.parquet", None)
    assert kept == files
    _assert_one_item_each(plain)


def test_metadata_repair_passes_with_no_remote(plain: Path, run_cli: RunCli) -> None:
    """Only the operator knows the bucket, so the refresh succeeds and says what to set."""
    result = run_cli("check", str(plain.parent), "--metadata", "--fix", "--json", expect=None)
    envelope = json.loads(result.stdout)
    assert envelope["success"] is True
    (finding,) = [f for f in envelope["data"]["findings"] if f["rule_id"] == "PTL-PRT-001"]
    assert finding["remediation"] == "instruct"
    assert "PORTOLAN_REMOTE" in finding["requirement"]


# A partition value that a URL must encode. PySTAC cuts a path at "#", "?" and ";".
_VALUES = st.text(alphabet="a1 ñ日%+&'=,@!~.", min_size=1, max_size=8).filter(
    lambda value: value.strip(" .") == value
)


@given(values=st.sets(_VALUES, min_size=1, max_size=3))
@example(values={"a b", "c"})
@example(values={"São Paulo"})
@example(values={"50%", "50%25"})
@settings(
    max_examples=6, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
def test_any_partition_value_survives_repair_and_a_forced_add(
    values: set[str], tmp_path_factory: pytest.TempPathFactory, cli_harness: type[Any]
) -> None:
    base = tmp_path_factory.mktemp("names")
    run = cli_harness(base)
    root = base / "catalog"
    run("init", str(root), "--auto", "--license", "CC-BY-4.0")
    blocks = root / "blocks"
    for index, value in enumerate(sorted(values)):
        _write_partition(blocks / f"name={value}" / "part.parquet", index)
    add = ("add", "--portolan-dir", str(root), "--datetime", DATETIME, str(blocks))
    run(*add)
    links = _item_links(blocks)
    extent = _load(blocks / "collection.json")["extent"]

    run("check", str(root), "--fix", "--no-data", expect=None)
    assert _item_links(blocks) == links
    run(*add, "--force")

    assert _item_links(blocks) == links
    assert _load(blocks / "collection.json")["extent"] == extent
    assert set(_items(blocks)) == {f"name={value}/name={value}.json" for value in values}
    assert _tree_dirs(blocks) == {f"name={value}" for value in values}
    run.verify()


def test_a_saved_collection_keeps_the_encoded_links_of_a_sub_catalog(tmp_path: Path) -> None:
    """The collection links a sub-catalog that links an item, and both names need encoding."""
    from portolan_cli.finalization import _load_collection, _save_collection_with_links

    root = tmp_path / "catalog"
    blocks = root / "blocks"
    sub = blocks / "año 1"
    (sub / "scene b").mkdir(parents=True)
    links = {
        sub: [{"rel": "item", "href": "./scene%20b/scene%20b.json"}],
        blocks: [{"rel": "child", "href": "./a%C3%B1o%201/catalog.json"}],
        root: [{"rel": "child", "href": "./blocks/collection.json"}],
    }
    head = {"stac_version": "1.1.0", "description": "Scenes"}
    _dump(root / "catalog.json", {**head, "type": "Catalog", "id": "root", "links": links[root]})
    _dump(sub / "catalog.json", {**head, "type": "Catalog", "id": "sub", "links": links[sub]})
    extent = {"spatial": {"bbox": [[0, 0, 1, 1]]}, "temporal": {"interval": [[None, None]]}}
    _dump(
        blocks / "collection.json",
        {
            **head,
            "type": "Collection",
            "id": "blocks",
            "license": "CC-BY-4.0",
            "extent": extent,
            "links": links[blocks],
        },
    )
    item = pystac.Item("scene b", None, None, datetime(2020, 4, 1, tzinfo=UTC), {})
    _dump(sub / "scene b" / "scene b.json", item.to_dict())

    collection = _load_collection(blocks / "collection.json")
    assert [found.id for found in collection.get_items(recursive=True)] == ["scene b"]
    _save_collection_with_links(collection, blocks, root, "blocks")

    for directory, name in ((sub, "catalog.json"), (blocks, "collection.json")):
        saved = _load(directory / name)["links"]
        tree = [link["href"] for link in saved if link["rel"] in ("item", "child")]
        assert tree == [link["href"] for link in links[directory]]


class TestPushPreflight:
    """``push`` publishes no partition whose file is on neither side."""

    def test_missing_files_stop_the_push(self, plain: Path, run_cli: RunCli) -> None:
        from tests.memory_remote import memory_remote, stored_keys

        gone = [plain / f"state_fips={state}" / f"{state}.parquet" for state in ("01", "04")]
        with memory_remote() as store, _without(*gone):
            result = run_cli(
                "push",
                REMOTE,
                "--catalog",
                str(plain.parent),
                "--collection",
                "blocks",
                "--json",
                expect=1,
            )
            assert stored_keys(store) == set()
        error = json.loads(result.stdout)["errors"][0]
        assert error["type"] == "PartitionFilesMissingError"
        assert "blocks/state_fips=01/01.parquet" in error["message"]
        assert "blocks/state_fips=04/04.parquet" in error["message"]

    def test_a_published_partition_needs_no_local_file(self, plain: Path, run_cli: RunCli) -> None:
        from tests.memory_remote import memory_remote, stored_json

        args = ("push", REMOTE, "--catalog", str(plain.parent), "--collection", "blocks")
        with memory_remote() as store:
            run_cli(*args)
            published = stored_json(store, "catalog/blocks/collection.json")
            with _without(plain / "state_fips=01" / "01.parquet"):
                run_cli(*args)
        assert published["partition:glob"] == f"{REMOTE}/blocks/state_fips=*/*.parquet"


class TestNestedPartitions:
    """``year=YYYY/month=MM`` partitions sit two directories below the collection."""

    @pytest.fixture
    def series(self, tmp_path: Path, run_cli: RunCli) -> Path:
        root = tmp_path / "catalog"
        run_cli("init", str(root), "--auto", "--license", "CC-BY-4.0")
        series = root / "series"
        for i, part in enumerate(
            ("year=2023/month=01", "year=2023/month=02", "year=2024/month=01")
        ):
            _write_partition(series / part / "part.parquet", i)
        run_cli("add", "--portolan-dir", str(root), "--datetime", DATETIME, str(series))
        return series

    def test_repairs_keep_one_item_per_partition(self, series: Path, run_cli: RunCli) -> None:
        run_cli("check", str(series.parent), "--fix", expect=None)
        before = _tree(series)
        run_cli("check", str(series.parent), "--fix", expect=None)
        assert _tree(series) == before
        assert len(_items(series)) == len(_item_links(series)) == len(STATES)

    def test_check_sees_an_unregistered_file(self, series: Path, run_cli: RunCli) -> None:
        _write_partition(series / "year=2024" / "month=02" / "part.parquet", 7)
        result = run_cli("check", str(series.parent), "--json", expect=None)
        workflow = json.loads(result.stdout)["data"]["workflow"]
        assert workflow["unregistered"] == ["series/year=2024/month=02/part.parquet"]


@pytest.mark.parametrize("remote", [None, REMOTE])
def test_the_readme_query_reads_every_partition(
    tmp_path: Path, run_cli: RunCli, remote: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bucket is not real, so its query runs on the tree in its place."""
    if remote:
        monkeypatch.setenv("PORTOLAN_REMOTE", remote)
    blocks = _build(tmp_path / "catalog", run_cli)

    text = (blocks / "README.md").read_text(encoding="utf-8")
    query = text.split("```sql")[1].split("```")[0]
    assert (f"'{REMOTE}/blocks/" in query) is bool(remote)

    monkeypatch.chdir(blocks)
    with duckdb.connect() as connection:
        rows = connection.execute(query.replace(REMOTE, blocks.parent.as_posix())).fetchdf()
    assert len(rows) == 9
    assert rows["state_fips"].nunique() == len(STATES)


def test_push_repairs_the_reference_that_an_older_release_published(
    plain: Path, run_cli: RunCli
) -> None:
    """The remote has the glob as an asset and no SHA-256, and this checkout has no record."""
    root, key = plain.parent, "catalog/blocks/collection.json"
    push = ("push", REMOTE, "--catalog", str(root), "--collection", "blocks")
    with memory_remote() as store:
        run_cli(*push)
        document = _load(plain / "collection.json")
        document.pop("partition:glob", None)
        href = f"./{tree_pattern(stored_json(store, key), plain, 'blocks')}"
        document["assets"]["data"] = {
            "href": href,
            "type": "application/vnd.apache.parquet",
            "roles": ["data"],
        }
        _dump(plain / "collection.json", document)
        document["assets"]["data"]["partition:glob"] = f"{REMOTE}/blocks/{href[2:]}"
        obstore.put(store, key, json.dumps(document).encode())
        shutil.rmtree(root / ".portolan" / "remotes")

        output = run_cli(*push).output
        published = stored_json(store, key)
        assert published["partition:glob"] == f"{REMOTE}/blocks/{href[2:]}"
        assert "data" not in published["assets"]
        assert "Replacing" in output
        assert output.count(f"assets.data ({href})") <= 1

        before = obstore.head(store, key)["last_modified"]
        run_cli(*push)
        assert obstore.head(store, key)["last_modified"] == before

        with (
            patch("portolan_cli.sync.pull._setup_store_and_kwargs", return_value=(store, {})),
            memory_remote() as production,
        ):
            # The local file has no bucket URL, and pull compares the published form of it.
            local = (plain / "collection.json").read_bytes()
            output = run_cli("pull", REMOTE, "--catalog", str(root), "-c", "blocks").output
            assert "Already up to date" in output
            assert (plain / "collection.json").read_bytes() == local

            run_cli("push", "s3://prod/cat", "--catalog", str(root), "--collection", "blocks")
            glob = stored_json(production, key)["partition:glob"]
            assert glob == f"s3://prod/cat/blocks/{href[2:]}"
        assert stored_json(store, key) == published
