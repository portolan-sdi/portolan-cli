"""Tests for the README Bands section."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

if TYPE_CHECKING:
    from pathlib import Path

# Band shape the CLI actually writes: name + data_type from metadata/cog.py,
# statistics merged in by preparation.py.
CLI_BAND: dict[str, Any] = {
    "name": "band_1",
    "data_type": "int16",
    "nodata": 0,
    "statistics": {"minimum": 302.0, "maximum": 1015.0, "mean": 512.4, "stddev": 88.1},
}

# Band shape the portolan-spec reference collection carries: no name, and a
# valid_percent the CLI does not currently compute.
SPEC_BAND: dict[str, Any] = {
    "data_type": "uint8",
    "statistics": {
        "minimum": 1.0,
        "maximum": 255.0,
        "mean": 44.396,
        "stddev": 58.4784,
        "valid_percent": 67.4572,
    },
}


def _bands_block(readme: str) -> str:
    """Return the Bands section, from its heading to the next heading."""
    assert "## Bands" in readme, f"no Bands section in:\n{readme}"
    after = readme.split("## Bands", 1)[1]
    return after.split("\n## ", 1)[0]


class TestBandsFromAssets:
    """Bands render from the unified array on the data asset."""

    @pytest.mark.unit
    def test_collection_level_data_asset_renders(self) -> None:
        """A single-file raster collection carries bands on collection.assets."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "sample-cog",
            "assets": {
                "data": {
                    "href": "sample-cog.tif",
                    "roles": ["data"],
                    "bands": [SPEC_BAND],
                }
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| Band | Data Type | Min | Max | Mean | Std Dev | Valid % |" in block
        assert "| 1 | uint8 | 1.0 | 255.0 | 44.396 | 58.4784 | 67.4572 |" in block

    @pytest.mark.unit
    def test_item_level_data_asset_renders(self) -> None:
        """Raster scenes sit on items, so the item walk must reach their bands."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "items": [
                {
                    "id": "scene-a",
                    "assets": {
                        "data": {
                            "href": "./scene-a.tif",
                            "roles": ["data"],
                            "bands": [CLI_BAND],
                        }
                    },
                }
            ],
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| Band | Name | Data Type | Nodata | Min | Max | Mean | Std Dev |" in block
        assert "| 1 | band_1 | int16 | 0 | 302.0 | 1015.0 | 512.4 | 88.1 |" in block

    @pytest.mark.unit
    def test_data_role_asset_wins_over_thumbnail(self) -> None:
        """A thumbnail carrying bands must not shadow the data asset."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {
                "thumbnail": {
                    "href": "thumb.png",
                    "roles": ["thumbnail"],
                    "bands": [{"name": "rgb", "data_type": "uint8"}],
                },
                "data": {
                    "href": "scene.tif",
                    "roles": ["data"],
                    "bands": [CLI_BAND],
                },
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "band_1" in block
        assert "rgb" not in block

    @pytest.mark.unit
    def test_every_band_gets_a_row(self) -> None:
        """A four-band COG renders four rows, numbered from one."""
        from portolan_cli.readme import generate_readme

        bands = [dict(CLI_BAND, name=f"band_{i}") for i in range(1, 5)]
        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {"data": {"href": "s.tif", "roles": ["data"], "bands": bands}},
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        for i in range(1, 5):
            assert f"| {i} | band_{i} |" in block


class TestBandsColumnSelection:
    """Columns no band populates are dropped rather than rendered empty."""

    @pytest.mark.unit
    def test_no_statistics_drops_stat_columns(self) -> None:
        """Bands without statistics render a narrow identity table."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {
                "data": {
                    "href": "s.tif",
                    "roles": ["data"],
                    "bands": [{"name": "band_1", "data_type": "int16", "nodata": 0}],
                }
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| Band | Name | Data Type | Nodata |" in block
        assert "Min" not in block
        assert "Std Dev" not in block

    @pytest.mark.unit
    def test_no_nodata_drops_nodata_column(self) -> None:
        """rapidai4eo-sample.tif reports no nodata, so the column must vanish."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {
                "data": {
                    "href": "s.tif",
                    "roles": ["data"],
                    "bands": [{"name": "band_1", "data_type": "int16"}],
                }
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| Band | Name | Data Type |" in block
        assert "Nodata" not in block

    @pytest.mark.unit
    def test_zero_nodata_keeps_the_column(self) -> None:
        """nodata=0 is a real value, so falsiness must not drop the column."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {
                "data": {
                    "href": "s.tif",
                    "roles": ["data"],
                    "bands": [{"name": "band_1", "data_type": "int16", "nodata": 0}],
                }
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "Nodata" in block
        assert "| 1 | band_1 | int16 | 0 |" in block

    @pytest.mark.unit
    def test_partial_column_renders_dash_for_missing(self) -> None:
        """One band with nodata keeps the column; the other shows a dash."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {
                "data": {
                    "href": "s.tif",
                    "roles": ["data"],
                    "bands": [
                        {"name": "band_1", "data_type": "int16", "nodata": -9999},
                        {"name": "band_2", "data_type": "int16"},
                    ],
                }
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| 1 | band_1 | int16 | -9999 |" in block
        assert "| 2 | band_2 | int16 | - |" in block


class TestBandsAbsentAndLegacy:
    """No bands means no section; legacy summaries still render."""

    @pytest.mark.unit
    def test_no_bands_omits_section(self) -> None:
        """A vector collection gets no Bands heading."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "boundaries",
            "assets": {"data": {"href": "b.parquet", "roles": ["data"]}},
        }

        assert "## Bands" not in generate_readme(stac=stac, metadata={})

    @pytest.mark.unit
    def test_empty_bands_array_omits_section(self) -> None:
        """An empty array is not a band list."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "assets": {"data": {"href": "s.tif", "roles": ["data"], "bands": []}},
        }

        assert "## Bands" not in generate_readme(stac=stac, metadata={})

    @pytest.mark.unit
    def test_legacy_eo_bands_summaries_still_render(self) -> None:
        """Hand-authored catalogs predating STAC 1.1.0 keep working."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "summaries": {
                "eo:bands": [
                    {"name": "B04", "common_name": "red", "description": "Red band"},
                ]
            },
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "| 1 | B04 | red | Red band |" in block

    @pytest.mark.unit
    def test_asset_bands_win_over_legacy_summaries(self) -> None:
        """The array the CLI writes takes precedence over a stale summary."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "imagery",
            "summaries": {"raster:bands": [{"name": "stale"}]},
            "assets": {"data": {"href": "s.tif", "roles": ["data"], "bands": [CLI_BAND]}},
        }

        block = _bands_block(generate_readme(stac=stac, metadata={}))

        assert "band_1" in block
        assert "stale" not in block


def _tiles(*bands: list[dict[str, Any]] | None) -> dict[str, Any]:
    """A collection with one item per argument, whose data asset holds those bands."""
    items = []
    for number, listed in enumerate(bands):
        asset = {"href": f"t{number}/t{number}.tif", "roles": ["data"], "type": "image/tiff"}
        items.append(
            {"id": f"t{number}", "assets": {"data": asset | ({"bands": listed} if listed else {})}}
        )
    return {"type": "Collection", "id": "tiles", "items": items}


def _stat_band(minimum: float, maximum: float, **fields: Any) -> dict[str, Any]:
    statistics = {"minimum": minimum, "maximum": maximum, "mean": minimum + 1, "stddev": 1.0}
    return {"name": "dem", "statistics": statistics, **fields}


class TestBandsOfManyItems:
    """A collection table never presents the statistics of one item as its own."""

    pytestmark = pytest.mark.unit

    def _block(self, stac: dict[str, Any]) -> str:
        from portolan_cli.readme import generate_readme

        return _bands_block(generate_readme(stac=stac, metadata={}))

    def test_min_and_max_cover_every_item(self) -> None:
        block = self._block(_tiles([_stat_band(5, 9)], [_stat_band(-3, 7)], [_stat_band(0, 40)]))

        assert "| Band | Name | Min | Max |" in block
        assert "| 1 | dem | -3 | 40 |" in block
        assert "Mean" not in block

    @pytest.mark.parametrize("gap", [None, [{"name": "dem"}]], ids=["no bands", "no statistics"])
    def test_one_item_without_statistics_removes_the_range(self, gap: Any) -> None:
        from portolan_cli.readme import generate_readme

        readme = generate_readme(stac=_tiles([_stat_band(5, 9)], gap), metadata={})

        assert "Max" not in readme

    def test_a_field_that_differs_between_items_says_so(self) -> None:
        block = self._block(_tiles([_stat_band(5, 9, nodata=0)], [_stat_band(1, 2, nodata=255)]))

        assert "| 1 | dem | varies | 1 | 9 |" in block

    def test_a_summary_with_statistics_wins(self) -> None:
        stac = _tiles([_stat_band(5, 9)], [_stat_band(1, 2)])
        stac["summaries"] = {"bands": [_stat_band(-500, 8850)]}

        assert "| 1 | dem | -500 | 8850 | -499 | 1.0 |" in self._block(stac)

    @given(st.lists(st.tuples(st.integers(-999, 999), st.integers(0, 999)), min_size=2, max_size=8))
    def test_the_range_holds_every_item_and_ignores_their_order(
        self, ranges: list[tuple[int, int]]
    ) -> None:
        tiles = [[_stat_band(low, low + span)] for low, span in ranges]
        low = min(low for low, _ in ranges)
        high = max(low + span for low, span in ranges)

        assert f"| 1 | dem | {low} | {high} |" in self._block(_tiles(*tiles))
        assert self._block(_tiles(*tiles)) == self._block(_tiles(*reversed(tiles)))

    @pytest.mark.unit
    def test_items_with_their_own_asset_keys_are_all_counted(self) -> None:
        stac = _tiles([_stat_band(1, 5)], [_stat_band(-3, 2)])
        for number, item in enumerate(stac["items"]):
            [asset] = item["assets"].values()
            item["assets"] = {f"t{number}": asset}

        assert "| 1 | dem | -3 | 5 |" in self._block(stac)

    @pytest.mark.unit
    @pytest.mark.parametrize("bands", [[], [_stat_band(0, 9000)]])
    def test_two_rasters_in_an_item_name_the_files_of_the_table(
        self, bands: list[dict[str, Any]]
    ) -> None:
        stac = _tiles([_stat_band(1, 5)], [_stat_band(-3, 2)])
        for number, item in enumerate(stac["items"]):
            item["id"] = f"t{number}"
            [nir] = item["assets"].values()
            nir["href"] = f"t{number}/t{number}_nir.tif"
            red = {**nir, "href": f"t{number}/t{number}_red.tif", "bands": bands}
            item["assets"] = {"data": nir, f"t{number}_red": red}

        block = self._block(stac)

        assert (
            "This table describes `{item}/{item}_nir.tif`. The collection has other data files too."
            in block
        )
        assert "| 1 | dem | -3 | 5 |" in block

    @pytest.mark.unit
    def test_two_collection_rasters_name_the_file_of_the_table(self) -> None:
        asset = {"type": "image/tiff", "roles": ["data"]}
        stac = {
            "id": "x",
            "assets": {
                "dem": {**asset, "href": "dem.tif", "bands": [_stat_band(1, 5)]},
                "slope": {**asset, "href": "slope.tif", "bands": [_stat_band(0, 9)]},
            },
        }

        assert "This table describes `dem.tif`." in self._block(stac)

    @pytest.mark.unit
    def test_an_item_without_the_asset_removes_the_range(self) -> None:
        stac = _tiles([_stat_band(1, 5)], [_stat_band(-3, 2)])
        stac["items"][1]["assets"] = {}

        block = self._block(stac)

        assert "dem" in block
        assert "Max" not in block

    @pytest.mark.unit
    @pytest.mark.parametrize("count", [1, 2])
    def test_nan_nodata_is_equal_to_itself(self, count: int) -> None:
        tiles = [[{"name": "dem", "nodata": float("nan")}] for _ in range(count)]

        block = self._block(_tiles(*tiles))

        assert "| 1 | dem | nan |" in block

    @pytest.mark.unit
    def test_declared_bands_remain_when_one_item_has_no_bands(self) -> None:
        stac = _tiles([{"name": "dem"}], [])
        stac["summaries"] = {"bands": [{"name": "dem", "unit": "m"}]}

        assert "| 1 | dem | m |" in self._block(stac)


class TestItemAssetHrefs:
    """Item asset hrefs are rebased onto the collection the README sits in."""

    @pytest.mark.unit
    def test_item_relative_href_gains_the_item_directory(self) -> None:
        """An item's ./scene-a.tif must render as scene-a/scene-a.tif."""
        from portolan_core.collection_facts import rebase_href

        assert rebase_href("./scene-a.tif", "scene-a") == "scene-a/scene-a.tif"

    @pytest.mark.unit
    def test_flat_layout_keeps_the_bare_name(self) -> None:
        """An item JSON beside collection.json has no directory to prepend."""
        from portolan_core.collection_facts import rebase_href

        assert rebase_href("./scene-a.tif", ".") == "scene-a.tif"

    @pytest.mark.unit
    def test_url_is_untouched(self) -> None:
        """A remote href already resolves and must not be prefixed."""
        from portolan_core.collection_facts import rebase_href

        url = "https://data.example.org/scene-a.tif"
        assert rebase_href(url, "scene-a") == url

    @pytest.mark.unit
    def test_absolute_path_is_untouched(self) -> None:
        """An absolute path must not be turned into a relative one."""
        from portolan_core.collection_facts import rebase_href

        assert rebase_href("/data/scene-a.tif", "scene-a") == "/data/scene-a.tif"

    @pytest.mark.unit
    def test_collection_asset_href_is_untouched(self) -> None:
        """Collection-level hrefs are already collection-relative."""
        from portolan_cli.readme import generate_readme

        stac = {
            "type": "Collection",
            "id": "boundaries",
            "assets": {"data": {"href": "boundaries.parquet", "file:size": 10}},
        }

        readme = generate_readme(stac=stac, metadata={})

        assert "| [boundaries.parquet](boundaries.parquet) |" in readme


def _write_raster_collection(catalog_root: Path) -> Path:
    """Write a catalog whose one collection holds a banded scene item on disk."""
    catalog_root.mkdir(parents=True, exist_ok=True)
    (catalog_root / ".portolan").mkdir(exist_ok=True)
    (catalog_root / ".portolan" / "config.yaml").write_text("version: 1\n", encoding="utf-8")
    (catalog_root / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "stac_version": "1.1.0",
                "id": "test-catalog",
                "description": "Test catalog",
                "links": [{"rel": "child", "href": "./imagery/collection.json"}],
            }
        ),
        encoding="utf-8",
    )

    collection_dir = catalog_root / "imagery"
    item_dir = collection_dir / "scene-a"
    item_dir.mkdir(parents=True)
    (item_dir / "scene-a.json").write_text(
        json.dumps(
            {
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "scene-a",
                "properties": {"datetime": "2024-01-01T00:00:00Z"},
                "assets": {
                    "data": {
                        "href": "./scene-a.tif",
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                        "roles": ["data"],
                        "file:size": 205061,
                        "bands": [CLI_BAND],
                    }
                },
                "links": [],
            }
        ),
        encoding="utf-8",
    )
    (collection_dir / "collection.json").write_text(
        json.dumps(
            {
                "type": "Collection",
                "stac_version": "1.1.0",
                "id": "imagery",
                "description": "Raster imagery",
                "license": "CC0-1.0",
                "extent": {
                    "spatial": {"bbox": [[-1.0, -1.0, 1.0, 1.0]]},
                    "temporal": {"interval": [["2024-01-01T00:00:00Z", None]]},
                },
                "links": [{"rel": "item", "href": "./scene-a/scene-a.json"}],
            }
        ),
        encoding="utf-8",
    )
    return collection_dir


class TestBandsFromDisk:
    """generate_readme_for_collection must load items off disk to see bands."""

    @pytest.mark.unit
    def test_item_bands_render_from_disk(self, tmp_path: Path) -> None:
        """Bands on disk reach the README."""
        from portolan_cli.readme import generate_readme_for_collection

        catalog_root = tmp_path / "catalog"
        collection_dir = _write_raster_collection(catalog_root)

        readme = generate_readme_for_collection(collection_dir, catalog_root)

        assert "| 1 | band_1 | int16 | 0 | 302.0 | 1015.0 | 512.4 | 88.1 |" in _bands_block(readme)

    @pytest.mark.unit
    def test_item_data_file_reaches_files_table(self, tmp_path: Path) -> None:
        """The same dead item walk kept the COG out of the Files table."""
        from portolan_cli.readme import generate_readme_for_collection

        catalog_root = tmp_path / "catalog"
        collection_dir = _write_raster_collection(catalog_root)

        readme = generate_readme_for_collection(collection_dir, catalog_root)

        assert (
            "| [scene-a/scene-a.tif](scene-a/scene-a.tif) | data | COG | 200.3 KB | not recorded |"
            in readme
        )
