"""Integration tests for spatial partitioning path handling."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from click.testing import CliRunner

from portolan_cli.cli import cli

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


def _set_partitioning_config(catalog_root: Path, threshold_gb: float = 0.00001) -> None:
    """Enable partitioning with low threshold via direct config file manipulation."""
    config_path = catalog_root / ".portolan" / "config.yaml"
    config_content = f"""# Portolan configuration
partitioning.enabled: true
partitioning.threshold_gb: {threshold_gb}
"""
    config_path.write_text(config_content)


@pytest.fixture(scope="module")
def partitioned_catalog(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """Initialize a catalog, write 100k points, and run one partitioning `add`."""
    import geopandas
    import numpy as np

    catalog_root = tmp_path_factory.mktemp("partition-catalog")
    result = CliRunner().invoke(
        cli, ["init", str(catalog_root), "--auto", "--license", "CC-BY-4.0"]
    )
    assert result.exit_code == 0, f"Init failed: {result.output}"

    collection_dir = catalog_root / "points"
    collection_dir.mkdir()

    # 100k points exceeds the partitioning minimum (512 partitions * 100 rows).
    # points_from_xy is vectorized; a loop of shapely Points takes tens of seconds.
    n = 100_000
    rng = np.random.default_rng(42)
    gdf = geopandas.GeoDataFrame(
        {"id": range(n), "val": rng.random(n)},
        geometry=geopandas.points_from_xy(rng.uniform(-180, 180, n), rng.uniform(-90, 90, n)),
        crs="EPSG:4326",
    )
    gdf.to_parquet(collection_dir / "data.parquet")

    _set_partitioning_config(catalog_root)

    result = CliRunner().invoke(
        cli,
        ["add", "--force", "--portolan-dir", str(catalog_root), str(collection_dir)],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, f"Add failed: {result.output}"
    assert "Added" in result.output
    return catalog_root, collection_dir


def test_versions_json_paths_match_hive_structure(
    partitioned_catalog: tuple[Path, Path],
) -> None:
    """versions.json paths should match actual Hive-style directory structure."""
    _catalog_root, collection_dir = partitioned_catalog

    versions_path = collection_dir / "versions.json"
    assert versions_path.exists(), "versions.json not created"

    versions_data = json.loads(versions_path.read_text())
    assets = versions_data["versions"][0]["assets"]

    # Get actual partition directories
    partition_dirs = list(collection_dir.glob("kdtree_cell=*"))
    assert len(partition_dirs) > 0, "No partition directories created"

    # Verify each partition directory has a corresponding entry in versions.json
    for partition_dir in partition_dirs:
        dir_name = partition_dir.name  # e.g., "kdtree_cell=0000000000"
        parquet_files = list(partition_dir.glob("*.parquet"))
        assert len(parquet_files) == 1, f"Expected 1 parquet in {dir_name}"

        filename = parquet_files[0].name
        expected_key = f"{dir_name}/{filename}"

        assert expected_key in assets, (
            f"versions.json missing entry for {expected_key}. Keys: {list(assets.keys())[:5]}..."
        )


def _published_glob(catalog_root: Path) -> str:
    """The ``partition:glob`` of the collection that a push stores."""
    from portolan_cli.sync.push import push
    from tests.memory_remote import memory_remote, stored_json

    with memory_remote() as store:
        assert push(catalog_root, "points", "s3://bucket/catalog").success
        published = stored_json(store, "catalog/points/collection.json")

    assert not [a["href"] for a in published["assets"].values() if "*" in a["href"]]
    glob: str = published["partition:glob"]
    return glob


def test_add_references_partitions_by_items_only(
    partitioned_catalog: tuple[Path, Path],
) -> None:
    _catalog_root, collection_dir = partitioned_catalog
    collection = json.loads((collection_dir / "collection.json").read_text())

    assert not [a["href"] for a in collection["assets"].values() if "*" in a["href"]]
    items = [link for link in collection["links"] if link["rel"] == "item"]
    files = list(collection_dir.glob("kdtree_cell=*/*.parquet"))
    assert len(items) == len(files) == collection["partition:file_count"] > 0


def test_glob_excludes_non_parquet_files(
    partitioned_catalog: tuple[Path, Path],
) -> None:
    """Glob pattern should NOT match non-parquet files in partition directories."""
    _catalog_root, collection_dir = partitioned_catalog

    # Add a non-parquet file to a partition directory
    partition_dirs = list(collection_dir.glob("kdtree_cell=*"))
    assert len(partition_dirs) > 0
    decoy_file = partition_dirs[0] / "metadata.json"
    decoy_file.write_text('{"decoy": true}')

    try:
        # Get glob pattern and verify it doesn't match the decoy
        pattern = "kdtree_cell=*/*.parquet"
        matched_files = list(collection_dir.glob(pattern))

        # Verify decoy is NOT in matches
        matched_names = [f.name for f in matched_files]
        assert "metadata.json" not in matched_names, "Glob incorrectly matched non-parquet file"

        # All matches should be .parquet
        for f in matched_files:
            assert f.suffix == ".parquet", f"Non-parquet file matched: {f}"
    finally:
        # The catalog fixture is module-scoped and shared. Remove the decoy
        # so later tests see the exact `add` output.
        decoy_file.unlink()


def test_duckdb_can_read_via_glob(partitioned_catalog: tuple[Path, Path]) -> None:
    """DuckDB should be able to read partitioned data via glob pattern."""
    pytest.importorskip("duckdb")
    import duckdb

    catalog_root, collection_dir = partitioned_catalog

    pattern = _published_glob(catalog_root).removeprefix("s3://bucket/catalog/points/")
    glob_path = str(collection_dir / pattern)

    # Query via DuckDB
    result = duckdb.sql(f"SELECT count(*) as cnt FROM '{glob_path}'").fetchone()
    assert result is not None
    row_count = result[0]

    # Should have all 100k rows
    assert row_count == 100_000, f"Expected 100000 rows, got {row_count}"


def test_push_publishes_the_bucket_glob(partitioned_catalog: tuple[Path, Path]) -> None:
    glob = _published_glob(partitioned_catalog[0])
    assert glob == "s3://bucket/catalog/points/kdtree_cell=*/*.parquet"


def test_partitioned_collection_gets_a_thumbnail(
    partitioned_catalog: tuple[Path, Path],
) -> None:
    _catalog_root, collection_dir = partitioned_catalog

    assets = json.loads((collection_dir / "collection.json").read_text())["assets"]

    thumbnails = [a["href"] for a in assets.values() if "thumbnail" in a.get("roles", [])]
    assert len(thumbnails) == 1
    assert (collection_dir / thumbnails[0]).is_file()
