"""Unit tests for ``_remove_from_versions`` asset-key matching."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from portolan_cli.remove import _remove_from_versions, remove_files
from portolan_core.versions import (
    SPEC_VERSION,
    Asset,
    Version,
    VersionsFile,
    read_versions,
    write_versions,
)

if TYPE_CHECKING:
    from pathlib import Path


def _catalog_with_assets(tmp_path: Path, asset_keys: list[str]) -> tuple[Path, Path]:
    """Build a managed catalog whose one collection tracks the given assets."""
    portolan_dir = tmp_path / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}\n", encoding="utf-8")
    # find_catalog_root requires catalog.json alongside the sentinel; without it the root resolves
    # to None and the caller silently falls back to the collection's grandparent.
    (tmp_path / "catalog.json").write_text("{}\n", encoding="utf-8")

    coll_dir = tmp_path / "mycoll"
    coll_dir.mkdir()

    assets = {key: Asset(sha256="abc", size_bytes=1, href=f"mycoll/{key}") for key in asset_keys}
    version = Version(
        version="1.0.0",
        created=datetime.now(UTC),
        breaking=False,
        assets=assets,
        changes=list(assets),
    )
    versions_file = VersionsFile(
        spec_version=SPEC_VERSION,
        current_version="1.0.0",
        versions=[version],
    )
    versions_path = coll_dir / "versions.json"
    write_versions(versions_path, versions_file)
    return coll_dir, versions_path


def _touch(coll_dir: Path, rel: str) -> Path:
    """Create an on-disk file at ``coll_dir/rel`` (making parents) and return it."""
    file_path = coll_dir / rel
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_bytes(b"fake")
    return file_path


@pytest.mark.unit
def test_remove_item_scoped_key_dropped(tmp_path: Path) -> None:
    key = "boundaries_2020/districts.parquet"
    coll_dir, versions_path = _catalog_with_assets(tmp_path, [key])
    file_path = _touch(coll_dir, key)  # mycoll/boundaries_2020/districts.parquet

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert key not in latest.assets


@pytest.mark.unit
def test_remove_hive_partition_key_dropped(tmp_path: Path) -> None:
    key = "kdtree_cell=0000000000/data.parquet"
    coll_dir, versions_path = _catalog_with_assets(tmp_path, [key])
    file_path = _touch(coll_dir, key)  # mycoll/kdtree_cell=0000000000/data.parquet

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert key not in latest.assets


@pytest.mark.unit
def test_remove_does_not_over_match_sibling_item(tmp_path: Path) -> None:
    coll_dir, versions_path = _catalog_with_assets(
        tmp_path, ["district_a/data.parquet", "district_b/data.parquet"]
    )
    file_path = _touch(coll_dir, "district_a/data.parquet")

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert "district_a/data.parquet" not in latest.assets
    assert "district_b/data.parquet" in latest.assets


@pytest.mark.unit
def test_remove_collection_level_key_dropped(tmp_path: Path) -> None:
    """rm of a single-file (collection-level) vector asset drops its bare key."""
    coll_dir, versions_path = _catalog_with_assets(tmp_path, ["tunnels.parquet"])
    file_path = _touch(coll_dir, "tunnels.parquet")  # mycoll/tunnels.parquet

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert "tunnels.parquet" not in latest.assets


def _nested_catalog(tmp_path: Path, asset_key: str) -> tuple[Path, Path]:
    """Build a catalog whose collection sits under a subcatalog (``sub/coll``)."""
    portolan_dir = tmp_path / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}\n", encoding="utf-8")
    (tmp_path / "catalog.json").write_text("{}\n", encoding="utf-8")

    coll_dir = tmp_path / "sub" / "coll"
    coll_dir.mkdir(parents=True)
    (coll_dir / "collection.json").write_text("{}\n", encoding="utf-8")

    assets = {asset_key: Asset(sha256="abc", size_bytes=1, href=f"sub/coll/{asset_key}")}
    version = Version(
        version="1.0.0",
        created=datetime.now(UTC),
        breaking=False,
        assets=assets,
        changes=[asset_key],
    )
    versions_path = coll_dir / "versions.json"
    write_versions(
        versions_path,
        VersionsFile(spec_version=SPEC_VERSION, current_version="1.0.0", versions=[version]),
    )
    return coll_dir, versions_path


@pytest.mark.unit
def test_nested_collection_resolves_the_real_catalog_root(tmp_path: Path) -> None:
    coll_dir, versions_path = _nested_catalog(tmp_path, "tunnels.parquet")
    file_path = _touch(coll_dir, "tunnels.parquet")

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert "tunnels.parquet" not in latest.assets
    assert not (tmp_path / "coll").exists(), "removal wrote to a flattened collection dir"


@pytest.mark.unit
def test_remove_files_untracks_asset_in_a_nested_collection(tmp_path: Path) -> None:
    coll_dir, versions_path = _nested_catalog(tmp_path, "polygons.parquet")
    file_path = _touch(coll_dir, "polygons.parquet")

    removed, _skipped = remove_files(paths=[file_path], catalog_root=tmp_path)

    assert removed == [file_path]
    assert not file_path.exists()
    versions_file = read_versions(versions_path)
    assert len(versions_file.versions) == 2, "removal published no new version"
    assert "polygons.parquet" not in versions_file.versions[-1].assets


@pytest.mark.unit
def test_remove_files_untracks_item_asset_in_a_nested_collection(tmp_path: Path) -> None:
    """The collection dir is found from an item subdir, not just the file's parent."""
    coll_dir, versions_path = _nested_catalog(tmp_path, "scene-001/band.parquet")
    file_path = _touch(coll_dir, "scene-001/band.parquet")

    removed, _skipped = remove_files(paths=[file_path], catalog_root=tmp_path)

    assert removed == [file_path]
    latest = read_versions(versions_path).versions[-1]
    assert "scene-001/band.parquet" not in latest.assets


@pytest.mark.unit
def test_remove_source_drops_converted_parquet_asset(tmp_path: Path) -> None:
    coll_dir, versions_path = _catalog_with_assets(tmp_path, ["roads.parquet"])
    file_path = _touch(coll_dir, "roads.shp")  # source still on disk, tracked as parquet

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert "roads.parquet" not in latest.assets


@pytest.mark.unit
def test_directly_tracked_source_is_matched_without_the_parquet_fallback(
    tmp_path: Path,
) -> None:
    coll_dir, versions_path = _catalog_with_assets(tmp_path, ["roads.shp"])
    file_path = _touch(coll_dir, "roads.shp")

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert "roads.shp" not in latest.assets


@pytest.mark.unit
def test_new_version_records_the_removed_filename(tmp_path: Path) -> None:
    """The version published by a removal names the file in its message."""
    coll_dir, versions_path = _catalog_with_assets(tmp_path, ["tunnels.parquet"])
    file_path = _touch(coll_dir, "tunnels.parquet")

    _remove_from_versions(file_path, versions_path, [file_path])

    assert read_versions(versions_path).versions[-1].message == "Removed tunnels.parquet"


@pytest.mark.unit
def test_nested_collection_resolves_hrefs_against_the_catalog_root(tmp_path: Path) -> None:
    portolan_dir = tmp_path / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}\n", encoding="utf-8")
    (tmp_path / "catalog.json").write_text("{}\n", encoding="utf-8")

    coll_dir = tmp_path / "sub" / "coll"
    coll_dir.mkdir(parents=True)

    key = "tunnels.parquet"
    assets = {key: Asset(sha256="abc", size_bytes=1, href=f"sub/coll/{key}")}
    version = Version(
        version="1.0.0",
        created=datetime.now(UTC),
        breaking=False,
        assets=assets,
        changes=[key],
    )
    versions_path = coll_dir / "versions.json"
    write_versions(
        versions_path,
        VersionsFile(spec_version=SPEC_VERSION, current_version="1.0.0", versions=[version]),
    )
    file_path = _touch(coll_dir, key)

    _remove_from_versions(file_path, versions_path, [file_path])

    latest = read_versions(versions_path).versions[-1]
    assert key not in latest.assets
