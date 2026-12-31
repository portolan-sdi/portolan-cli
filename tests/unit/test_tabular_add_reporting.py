"""Regression tests for standalone tabular add reporting."""

from __future__ import annotations

import hashlib
import json
import shutil
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from portolan_cli import cli
from portolan_cli.add import add_files

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.unit


def _tabular_catalog(tmp_path: Path) -> tuple[Path, Path]:
    """A catalog with tabular support on and one standalone non-geo Parquet."""
    root = tmp_path / "catalog"
    runner = CliRunner()
    runner.invoke(cli, ["init", str(root), "--auto", "--license", "CC-BY-4.0", "--title", "Repro"])
    (root / ".portolan" / "config.yaml").write_text("tabular:\n  enabled: true\n")

    collection_dir = root / "boundaries" / "adm1-attributes"
    collection_dir.mkdir(parents=True)
    parquet = collection_dir / "adm1-attributes.parquet"
    pq.write_table(pa.table({"adm1_code": ["A", "B"], "pop": [1, 2]}), parquet)
    return root, parquet


def test_first_tabular_add_reports_added(tmp_path: Path) -> None:
    """The asset lands in `added`, not `skipped`, on a first successful add."""
    root, parquet = _tabular_catalog(tmp_path)

    added, skipped, failures = add_files(paths=[parquet], catalog_root=root)

    assert failures == []
    assert parquet not in skipped, "a brand new asset is not a no-op"
    assert [i.item_id for i in added] == ["adm1-attributes"]
    assert [i.collection_id for i in added] == ["boundaries/adm1-attributes"]


def test_first_tabular_add_does_not_claim_unchanged(tmp_path: Path) -> None:
    """The issue's reproduction: the human summary must not say 'already tracked'."""
    root, parquet = _tabular_catalog(tmp_path)

    result = CliRunner().invoke(cli, ["add", str(parquet), "--portolan-dir", str(root)])

    assert "already tracked" not in result.output
    assert "Added 1 file to 1 collection" in result.output


def test_tabular_add_carries_the_collection_aoi_bbox(tmp_path: Path) -> None:
    """Spec: a tabular collection MUST still carry extent.spatial.bbox (an AOI)."""
    root, parquet = _tabular_catalog(tmp_path)

    added, _skipped, _failures = add_files(paths=[parquet], catalog_root=root)

    extent = json.loads((parquet.parent / "collection.json").read_text())["extent"]
    assert added[0].bbox == extent["spatial"]["bbox"][0]


def test_genuine_no_op_still_reports_unchanged(tmp_path: Path) -> None:
    """A second add of the same bytes is still a real no-op."""
    root, parquet = _tabular_catalog(tmp_path)
    add_files(paths=[parquet], catalog_root=root)

    result = CliRunner().invoke(cli, ["add", str(parquet), "--portolan-dir", str(root)])

    assert "already tracked" in result.output


def test_a_companion_that_meets_an_asset_key_collision_is_a_skip(tmp_path: Path) -> None:
    from portolan_cli.add import _DeferredPlan, _write_deferred
    from portolan_cli.stac import MergeStrategy
    from portolan_core.run_state import RunState

    item_dir = tmp_path / "land" / "scene"
    item_dir.mkdir(parents=True)
    (item_dir / "scene.tif").write_bytes(b"cog")
    (item_dir / "notes.txt").write_text("notes")
    (item_dir / "other.csv").write_text("a\n2\n")
    item_json = json.dumps(
        {
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": "scene",
            "assets": {
                "data": {"href": "scene.tif", "roles": ["data"]},
                "prices": {"href": "notes.txt"},
                "prices.csv": {"href": "other.csv"},
            },
        }
    )
    (item_dir / "scene.json").write_text(item_json)
    (item_dir.parent / "collection.json").write_text(
        json.dumps(
            {
                "type": "Collection",
                "links": [{"rel": "item", "href": "scene/scene.json"}],
            }
        )
    )
    companion = item_dir / "prices.csv"
    companion.write_text("a\n1\n")
    skipped: list[Path] = []
    reasons: dict[Path, str] = {}

    plan = _DeferredPlan(item_companions=[(companion, (item_dir / "scene.json", "land", "scene"))])

    _write_deferred(
        plan,
        set(),
        tmp_path,
        added=[],
        skipped=skipped,
        merge_strategy=MergeStrategy.SMART,
        touched_items=[],
        skip_reasons=reasons,
        state=RunState.open(tmp_path),
    )

    assert skipped == [companion]
    assert reasons == {
        companion: (
            "Collection 'land': asset key 'prices.csv' already holds 'other.csv'. Adding 'prices.csv' "
            "under the same key would remove that asset. Remove one of the two files from "
            "the collection, or rename it."
        )
    }
    assert sorted(p.name for p in item_dir.iterdir()) == [
        "notes.txt",
        "other.csv",
        "prices.csv",
        "scene.json",
        "scene.tif",
    ]
    assert companion.read_text() == "a\n1\n"
    assert not (item_dir.parent / "versions.json").exists()
    assert (item_dir / "scene.json").read_text() == item_json


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("name", ["book.xlsx", "BOOK.XLS"])
@pytest.mark.parametrize("as_json", [False, True])
def test_named_excel_file_gives_the_reason_and_the_way_on(
    tmp_path: Path, name: str, enabled: bool, as_json: bool
) -> None:
    root = tmp_path / "catalog"
    (root / ".portolan").mkdir(parents=True)
    (root / ".portolan" / "config.yaml").write_text(f"tabular:\n  enabled: {enabled}\n".lower())
    book = root / "tables" / name
    book.parent.mkdir()
    book.write_bytes(b"PK")

    args = ["add", str(book), "--portolan-dir", str(root), *(["--json"] if as_json else [])]
    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0
    if as_json:
        (skip,) = json.loads(result.stdout)["data"]["skipped"]
        assert "CSV" in skip["reason"]
    for part in (f"Skipping {name}", "Excel", "CSV", "tabular.enabled"):
        assert part in result.output


def test_directory_with_an_excel_file_stays_quiet(tmp_path: Path) -> None:
    """A workbook beside a data file is a companion, so a directory add does not warn."""
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text("version: 1\n")
    (tmp_path / "tables").mkdir()
    (tmp_path / "tables" / "book.xlsx").write_bytes(b"PK")
    result = CliRunner().invoke(
        cli, ["add", str(tmp_path / "tables"), "--portolan-dir", str(tmp_path)]
    )
    assert "Skipping" not in result.output


@pytest.mark.parametrize("tracked_first", [False, True])
def test_workbook_beside_a_named_geospatial_file_is_not_reported_as_skipped(
    build_conformant_catalog: Callable[..., Path],
    tmp_path: Path,
    valid_points_geojson: Path,
    tracked_first: bool,
) -> None:
    root = build_conformant_catalog(tmp_path / "geo")
    data = root / "tab" / "points.geojson"
    data.parent.mkdir()
    shutil.copy(valid_points_geojson, data)
    book = data.with_name("codebook.xlsx")
    add = ["add", "--portolan-dir", str(root)]
    if tracked_first:
        assert CliRunner().invoke(cli, [*add, str(data)]).exit_code == 0
        add.append("--force")
    book.write_bytes(b"PK")

    result = CliRunner().invoke(cli, [*add, str(data), str(book)])

    assert result.exit_code == 0, result.output
    versions = json.loads((data.parent / "versions.json").read_text())["versions"]
    assert "codebook.xlsx" in versions[-1]["assets"]
    assert "Skipping" not in result.output

    book.write_bytes(b"PK new")
    result = CliRunner().invoke(cli, ["add", "--portolan-dir", str(root), str(data), str(book)])
    assert "Skipping codebook.xlsx" in result.output
    assert "portolan check --fix" in result.output
    assert "unchanged" not in result.output
    CliRunner().invoke(cli, ["check", "--fix", str(root)])
    versions = json.loads((data.parent / "versions.json").read_text())["versions"]
    digest = hashlib.sha256(b"PK new").hexdigest()
    assert versions[-1]["assets"]["codebook.xlsx"]["sha256"] == digest
