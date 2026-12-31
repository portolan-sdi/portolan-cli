"""The facts that README.md and AGENTS.md share."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_core.agents_md import AGENTS_MD_FILENAME, ensure_agents_md
from portolan_core.collection_facts import (
    Site,
    asset_files,
    data_files,
    default_window,
    load_collection_stac,
    quick_start_lines,
    rebase_href,
    schema_lines,
    spatial_lines,
)
from portolan_core.markdown import encode_href

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

PARQUET = "application/vnd.apache.parquet"
COG = "image/tiff; application=geotiff; profile=cloud-optimized"
SITE = Site(root_url="https://h.org/c", url="https://h.org/c/roads")


def _asset(href: str, media_type: str, *roles: str, **fields: Any) -> dict[str, Any]:
    return {"href": href, "type": media_type, "roles": list(roles), **fields}


DECOYS: dict[str, dict[str, Any]] = {
    "style": _asset("./style.json", "application/json", "style"),
    "legend": _asset("./legend.png", "image/png", "legend"),
    "thumbnail": _asset("./thumb.jpg", "image/jpeg", "thumbnail"),
    "tiles": _asset("./roads.pmtiles", "application/vnd.pmtiles", "visual"),
    "geoparquet-items": _asset("./items.parquet", PARQUET, "collection-mirror"),
    "source": _asset("https://up.org/roads.parquet", PARQUET, "source"),
    "upstream-data": _asset("https://up.org/all.parquet", PARQUET, "data"),
}
ROADS = _asset("./roads.parquet", PARQUET, "data", **{"file:size": 2048})


@given(st.permutations([*DECOYS, "roads"]))
@example([*DECOYS, "roads"])
def test_the_quick_start_reads_the_data_asset_in_any_order(order: list[str]) -> None:
    stac = {"assets": {key: (DECOYS | {"roads": ROADS})[key] for key in order}}

    text = "\n".join(quick_start_lines(stac, SITE))

    assert "read_parquet('https://h.org/c/roads/roads.parquet') LIMIT 10;" in text
    assert 'fsspec.open("https://h.org/c/roads/roads.parquet")' in text
    assert text.count(".parquet") == 3  # the intro, the SQL, and the Python


@pytest.mark.parametrize("name", [key for key in DECOYS if key != "upstream-data"])
def test_an_asset_without_data_gives_no_quick_start(name: str) -> None:
    assert quick_start_lines({"assets": {name: DECOYS[name]}}, SITE) == []


def test_an_upstream_data_file_is_read_when_nothing_is_published() -> None:
    text = "\n".join(quick_start_lines({"assets": {"d": DECOYS["upstream-data"]}}, SITE))

    assert "SELECT * FROM read_parquet('https://up.org/all.parquet') LIMIT 10;" in text


def test_a_payload_one_directory_up_resolves_against_the_collection_url() -> None:
    stac = {"assets": {"d": _asset("../data/a b.parquet", PARQUET, "data")}}

    assert "'https://h.org/c/data/a%20b.parquet'" in "\n".join(quick_start_lines(stac, SITE))


@pytest.mark.parametrize("size", [None, 200 * 1024 * 1024])
def test_a_large_or_unmeasured_file_gets_only_bounded_queries(size: int | None) -> None:
    fields = {} if size is None else {"file:size": size}
    stac = {"assets": {"d": _asset("d.parquet", PARQUET, "data", **fields)}}

    text = "\n".join(quick_start_lines(stac, SITE))

    assert text.count("LIMIT 10") == 2
    assert "geopandas" not in text


@pytest.mark.parametrize("name", ["id", "none"])
def test_a_table_without_geometry_uses_pandas(name: str) -> None:
    asset = _asset("d.parquet", PARQUET, "data", **{"file:size": 10})
    stac = {"assets": {"d": asset}, "table:columns": [{"name": name, "type": "int64"}]}

    text = "\n".join(quick_start_lines(stac, SITE))

    assert "import pandas as pd" in text
    assert "geopandas" not in text


@pytest.mark.parametrize("collection", [{}, {"table:primary_geometry": "geometry"}])
@pytest.mark.parametrize(
    ("kind", "module"),
    [
        ("string", "pandas"),
        ("large_string", "pandas"),
        ("binary", "geopandas"),
        ("extension<geoarrow.linestring>", "geopandas"),
    ],
)
def test_a_text_column_named_geometry_is_no_geometry(
    kind: str, module: str, collection: dict[str, str]
) -> None:
    columns = [{"name": "geometry", "type": kind}]
    asset = _asset("d.parquet", PARQUET, "data", **{"file:size": 10, "table:columns": columns})

    text = "\n".join(quick_start_lines({"assets": {"d": asset}, **collection}, SITE))

    assert f"import {module} as" in text


@pytest.mark.parametrize("name", ["d.parquet", "d.tif"])
def test_a_generic_media_type_leaves_the_suffix_to_decide(name: str) -> None:
    generic = {"assets": {"d": _asset(name, "application/octet-stream", "data")}}
    untyped = {"assets": {"d": _asset(name, "", "data")}}

    lines = quick_start_lines(generic, SITE)

    assert lines
    assert lines == quick_start_lines(untyped, SITE)


BUCKET = {"partition:glob": "s3://b/c/cell=*/*.parquet"}


def _partitioned(
    href: str = "./cell=*/*.parquet",
    asset: dict[str, str] | None = None,
    collection: dict[str, str] | None = None,
) -> str:
    data = _asset(href, PARQUET, "data", **(asset or {}))
    return "\n".join(quick_start_lines({"assets": {"d": data}, **(collection or {})}, SITE))


def test_a_partitioned_file_set_is_not_read_through_http() -> None:
    text = _partitioned()

    assert "https://" not in text
    assert "The example reads the files that match `cell=*/*.parquet`." in text
    assert "`portolan clone` or `portolan pull`" in text
    assert "read_parquet('cell=*/*.parquet')" in text


@pytest.mark.parametrize(
    "arguments",
    [
        {"asset": BUCKET},
        {"collection": BUCKET},
        {"href": BUCKET["partition:glob"]},
        {"href": "https://up.org/cell=*/*.parquet", "collection": BUCKET},
    ],
)
def test_a_partitioned_file_set_uses_its_bucket_pattern(arguments: dict[str, Any]) -> None:
    text = _partitioned(**arguments)

    assert text.count("read_parquet('s3://b/c/cell=*/*.parquet')") == 2
    assert "portolan pull" not in text


def _keyed(fields: dict[str, Any], *, pattern_asset: bool, base: str = "") -> str:
    """A partitioned collection with an item per partition, with or without a pattern asset."""
    items = []
    for value in "ab":
        part = _asset(f"{base}s={value}/x.parquet", PARQUET, "data", **{"file:size": 1024})
        items.append({"id": f"s={value}", "assets": {"data": part}})
    assets = {"p": _asset("./s=*/*.parquet", PARQUET, "data")} if pattern_asset else {}
    keys = [{"name": "s", "type": "string"}]
    stac = {"assets": assets, "items": items, "partition:keys": keys, **fields}
    return "\n".join(quick_start_lines(stac, SITE))


@pytest.mark.parametrize("pattern_asset", [True, False])
@pytest.mark.parametrize(
    ("glob", "location"),
    [
        (None, "s=*/*.parquet"),
        ("./s=*/*.parquet", "s=*/*.parquet"),
        ("https://h.org/c/roads/s=*/*.parquet", "s=*/*.parquet"),
        ("s3://b/c/s=*/*.parquet", "s3://b/c/s=*/*.parquet"),
    ],
)
def test_the_example_of_a_partitioned_collection_reads_every_partition(
    pattern_asset: bool, glob: str | None, location: str
) -> None:
    fields = {} if glob is None else {"partition:glob": glob}

    text = _keyed(fields, pattern_asset=pattern_asset)

    assert "The example reads the files that match `s=*/*.parquet`." in text
    assert text.count(f"read_parquet('{location}')") == 2
    assert "x.parquet" not in text


def test_the_local_pattern_has_a_level_for_each_key() -> None:
    keys = [{"name": "year", "type": "integer"}, {"name": "month", "type": "integer"}]

    text = _keyed({"partition:keys": keys}, pattern_asset=False)

    assert "read_parquet('year=*/month=*/*.parquet')" in text


def test_the_local_pattern_of_plain_directories_has_no_key_names() -> None:
    text = _keyed({"partition:scheme": "directory"}, pattern_asset=False)

    assert "read_parquet('*/*.parquet')" in text


def test_partitioned_rasters_keep_the_raster_example() -> None:
    stac = {"items": [_tile("a", [0, 0, 1, 1])], "partition:keys": [{"name": "s"}]}

    text = "\n".join(quick_start_lines(stac, SITE))

    assert "/a/a.tif" in text
    assert "read_parquet" not in text


def test_partitions_on_another_web_server_give_an_example_of_one_file() -> None:
    text = _keyed({}, pattern_asset=False, base="https://up.org/")

    assert "read_parquet('https://up.org/s=a/x.parquet')" in text
    assert "*.parquet" not in text


def test_a_pattern_on_another_web_server_gives_no_quick_start() -> None:
    pattern = _asset("https://up.org/cell=*/*.parquet", PARQUET, "data")
    plain = _asset("https://up.org/sample.parquet", PARQUET, "data")

    assert quick_start_lines({"assets": {"a": pattern}}, SITE) == []
    text = "\n".join(quick_start_lines({"assets": {"a": pattern, "b": plain}}, SITE))
    assert "https://up.org/sample.parquet" in text
    assert "*.parquet" not in text


@pytest.mark.parametrize(
    "fields", [{"proj:code": "EPSG:4326"}, {"table:primary_geometry": "shape"}]
)
def test_a_geometry_fact_of_the_file_selects_geopandas(fields: dict[str, str]) -> None:
    columns = [{"name": "id"}, {"name": "shape"}]
    asset = _asset(
        "d.parquet", PARQUET, "data", **{"file:size": 9, "table:columns": columns}, **fields
    )

    assert "geopandas" in "\n".join(quick_start_lines({"assets": {"d": asset}}, SITE))


def test_the_columns_of_the_file_decide_whether_it_has_a_geometry() -> None:
    columns = [{"name": "id", "type": "int64"}]
    asset = _asset("d.parquet", PARQUET, "data", **{"file:size": 9, "table:columns": columns})
    stac = {"table:primary_geometry": "geometry", "assets": {"d": asset}}

    assert "import pandas as pd" in "\n".join(quick_start_lines(stac, SITE))


def test_a_local_example_names_the_step_that_gets_the_data() -> None:
    stac = {"assets": {"d": _asset("./it's 1%25.parquet", PARQUET, "data", **{"file:size": 9})}}

    text = "\n".join(quick_start_lines(stac, Site()))

    assert "`portolan clone` or `portolan pull`" in text
    assert "read_parquet('it''s 1%.parquet')" in text
    assert 'gpd.read_parquet("it\'s 1%.parquet")' in text


# ---- Rasters ----


def _tile(name: str, bbox: list[float], **fields: Any) -> dict[str, Any]:
    return {
        "id": name,
        "bbox": bbox,
        "properties": {"proj:shape": [40000, 40000]},
        "assets": {"data": _asset(f"{name}/{name}.tif", COG, "data", **fields)},
    }


def _raster(**kwargs: Any) -> str:
    bands = [{"name": "depth", "nodata": 255}]
    stac = {"items": [_tile("a", [0, 0, 10, 10], bands=bands), _tile("b", [100, 10, 110, 20])]}
    return "\n".join(quick_start_lines(stac, SITE, **kwargs))


def test_a_raster_example_reads_a_window_of_a_real_item() -> None:
    text = _raster()

    assert "image.tif" not in text
    assert 'path = "https://h.org/c/roads/a/a.tif"' in text
    # 256 of 40000 pixels of a 10 degree tile, around its centre.
    assert "box = (4.968, 4.968, 5.032, 5.032)" in text
    assert "data = src.read(window=window)" in text
    assert "src.read(1)" not in text
    assert "# Bands: depth." in text
    assert "# Nodata in STAC: 255." in text
    assert "gdallocationinfo -wgs84 '/vsicurl/https://h.org/c/roads/a/a.tif' 5.0 5.0" in text
    assert "-projwin_srs EPSG:4326" in text
    assert "-projwin 4.968 5.032 5.032 4.968" in text
    assert "one of 2 data files" in text


def test_a_line_break_in_a_band_field_adds_no_code() -> None:
    bands = [{"name": "red\rprint(1)", "nodata": "0\nprint(2)\u2028print(3)"}]
    stac = {"items": [_tile("a", [0, 0, 10, 10], bands=bands)]}

    text = "\n".join(quick_start_lines(stac, SITE))

    assert "# Bands: red print(1)." in text
    assert "# Nodata in STAC: 0 print(2) print(3). src.nodata is None" in text


def test_the_window_of_a_tiny_raster_has_an_area() -> None:
    stac = {"items": [_tile("a", [5, 5, 5.000001, 5.000001])]}

    west, south, east, north = default_window([5, 5, 5.000001, 5.000001])

    assert 5 < west < east < 5.000001
    assert 5 < south < north < 5.000001
    text = "\n".join(quick_start_lines(stac, SITE))
    lon, lat = map(float, re.findall(r"gdallocationinfo -wgs84 '.*' (\S+) (\S+)", text)[0])
    assert 5 < lon < 5.000001
    assert 5 < lat < 5.000001


def test_a_maintainer_window_selects_the_file_that_holds_it() -> None:
    text = _raster(window=[103.6, 12.4, 104.6, 13.2])

    assert "box = (103.6, 12.4, 104.6, 13.2)" in text
    assert "/b/b.tif" in text
    assert "/a/a.tif" not in text


@pytest.mark.parametrize("keys", [("a", "b"), ("first", "second")])
def test_a_window_selects_among_items_with_their_own_keys(keys: tuple[str, str]) -> None:
    items = [_tile("a", [0, 0, 1, 1]), _tile("b", [10, 10, 11, 11])]
    for key, item in zip(keys, items, strict=True):
        item["assets"] = {key: item["assets"]["data"]}

    text = "\n".join(quick_start_lines({"items": items}, SITE, [10.1, 10.1, 10.2, 10.2]))

    assert "/b/b.tif" in text
    assert "box = (10.1, 10.1, 10.2, 10.2)" in text


def test_a_window_outside_every_file_leaves_the_default() -> None:
    assert _raster(window=[-60, -30, -59, -29]) == _raster()


@given(
    st.floats(-180, 180),
    st.floats(0.001, 359),
    st.floats(-90, 89.9),
    st.floats(0.001, 180),
    st.one_of(st.none(), st.lists(st.integers(1, 10**6), min_size=2, max_size=2)),
)
@example(170.0, 20.0, -5.0, 10.0, [1000, 1000])
@example(-180.0, 359.0, -90.0, 180.0, None)
def test_the_default_window_is_a_small_box_inside_the_bbox(
    west: float, width: float, south: float, height: float, shape: list[int] | None
) -> None:
    east = west + width if west + width <= 180 else west + width - 360
    north = min(south + height, 90.0)

    left, bottom, right, top = default_window([west, south, east, north], shape)

    assert -180 <= left < right <= 180
    assert south - 1e-6 <= bottom < top <= north + 1e-6
    assert right - left <= width / 2 + 1e-6
    middle = (left + right) / 2
    assert any(west - 1e-6 <= middle + turn <= west + width + 1e-6 for turn in (0, 360))


# ---- Site ----


def _catalog(root: Path, links: list[dict[str, str]], config: str = "version: 1\n") -> None:
    (root / ".portolan").mkdir(exist_ok=True)
    (root / ".portolan" / "config.yaml").write_text(config, encoding="utf-8")
    (root / "catalog.json").write_text(json.dumps({"type": "Catalog", "links": links}))


@pytest.mark.parametrize(
    ("self_href", "config", "expected"),
    [
        ("./catalog.json", "version: 1\n", None),
        ("https://s.org/c/catalog.json", "version: 1\n", "https://s.org/c"),
        (
            "https://s.org/c/catalog.json",
            "publish:\n  public_url: https://h.org/c/\n",
            "https://h.org/c",
        ),
        ("./catalog.json", "publish:\n  public_url: s3://bucket/c\n", None),
    ],
)
def test_the_published_url(
    tmp_path: Path, self_href: str, config: str, expected: str | None
) -> None:
    _catalog(tmp_path, [{"rel": "self", "href": self_href}], config)
    directory = tmp_path / "a é" / "b"

    site = Site.of(tmp_path, directory)

    assert site.root_url == expected
    assert site.url == (expected and f"{expected}/a%20%C3%A9/b")
    assert site.docs_url is None


def test_a_file_under_the_catalog_url_is_not_upstream() -> None:
    assert not SITE.is_upstream("https://h.org/c/data/x.parquet")
    assert SITE.is_upstream("https://h.org/c2/x.parquet")
    assert Site().is_upstream("https://h.org/c/x.parquet")
    assert not Site().is_upstream("x.parquet")


# ---- Item files ----


def test_item_files_below_an_organizing_catalog_resolve_from_the_collection(
    tmp_path: Path,
) -> None:
    """The item link is relative to the year catalog, so its href alone drops ``2024/``."""
    item_dir = tmp_path / "2024" / "sé 1"
    item_dir.mkdir(parents=True)
    (tmp_path / "collection.json").write_text(
        json.dumps({"links": [{"rel": "child", "href": "./2024/catalog.json"}]})
    )
    (tmp_path / "2024" / "catalog.json").write_text(
        json.dumps({"type": "Catalog", "links": [{"rel": "item", "href": "./s%C3%A9%201/i.json"}]})
    )
    (item_dir / "i.json").write_text(
        json.dumps({"id": "i", "assets": {"data": _asset("./a b.tif", COG, "data")}})
    )

    [file] = asset_files(load_collection_stac(tmp_path))

    assert file.href == "2024/s%C3%A9%201/a%20b.tif"
    assert file.path == "2024/sé 1/a b.tif"
    assert file.document == "2024/s%C3%A9%201/i.json"


def test_existing_literal_readme_suffix_is_part_of_filename(tmp_path: Path) -> None:
    collection = tmp_path / "a"
    target = tmp_path / "b"
    collection.mkdir()
    target.mkdir()
    (target / "README.md").write_text("guide")
    (target / "README.md#section").write_text("literal")
    (collection / "collection.json").write_text(
        json.dumps({"assets": {"doc": {"href": "../b/README.md#section"}}, "links": []})
    )

    [file] = asset_files(load_collection_stac(collection, catalog_root=tmp_path))

    assert file.href == "../b/README.md%23section"
    assert file.path == "../b/README.md#section"


_SEGMENT = st.text(st.characters(categories=["L", "N"], include_characters=" -_é"), min_size=1)


@given(st.lists(_SEGMENT, min_size=1, max_size=3), st.integers(0, 3), _SEGMENT)
def test_a_rebased_href_names_the_same_file(directory: list[str], ups: int, name: str) -> None:
    href = "../" * min(ups, len(directory)) + name
    base = "https://h.org/c/"

    rebased = rebase_href(href, "/".join(directory))

    item_url = base + encode_href("/".join(directory)) + "/"
    assert urljoin(base, rebased) == urljoin(item_url, encode_href(href))


# ---- Facts in both guides ----


FACTS: dict[str, Any] = {
    "type": "Collection",
    "id": "roads",
    "title": "Roads",
    "extent": {"spatial": {"bbox": [[1, 2, 0, 3, 4, 9]]}},
    "table:primary_geometry": "geometry",
    "geoparquet:geometry_type": ["Point"],
    "table:columns": [
        {"name": "geo_change", "type": "string", "description": "One | two\n\n- a\n- `b|c`"},
        {"name": "geometry", "type": "binary"},
    ],
    "assets": {
        "roads": _asset("./roads.parquet", PARQUET, "data", **{"proj:code": "EPSG:28992"}),
        "tiles": DECOYS["tiles"],
    },
    "links": [{"rel": "via", "href": "https://up.org/roads", "title": "Original source"}],
}


def test_spatial_facts_keep_the_three_coordinate_frames_apart() -> None:
    assert spatial_lines(FACTS) == [
        "- **Bounding box**: [1, 2, 3, 4] (longitude and latitude, WGS 84)",
        "- **Geometry**: column `geometry`, Point, stored as `binary`",
        "- **Native CRS**: EPSG:28992",
        "- **Map tiles**: Web Mercator (EPSG:3857), for display and not for analysis",
    ]


def test_the_geometry_line_lists_each_type_of_the_plural_key() -> None:
    types = {"geoparquet:geometry_types": ["LineString", "Point"]}

    lines = spatial_lines({"table:primary_geometry": "geometry", **types})

    assert "- **Geometry**: column `geometry`, LineString, Point" in lines


def test_every_crs_of_a_mixed_collection_is_listed() -> None:
    stac = {"summaries": {"proj:code": ["EPSG:32631", "EPSG:32632"]}}

    assert spatial_lines(stac) == ["- **Native CRS**: EPSG:32631, EPSG:32632 (the files differ)"]


def test_a_file_without_a_crs_is_named_beside_the_others() -> None:
    assets = {
        "nl": _asset("nl.parquet", PARQUET, "data", **{"proj:code": "EPSG:28992"}),
        "unknown": _asset(
            "unknown.fgb", "application/vnd.flatgeobuf", "data", **{"proj:code": None}
        ),
        "plain": _asset("plain.parquet", PARQUET, "data"),
        "parts": _asset("./cell=*/*.parquet", PARQUET, "data"),
    }
    stac = {"table:primary_geometry": "geometry", "assets": assets}

    assert "- **Native CRS**: EPSG:28992 (1 file states no CRS code)" in spatial_lines(stac)
    assets["utm"] = _asset("utm.parquet", PARQUET, "data", **{"proj:code": "EPSG:32631"})
    assert (
        "- **Native CRS**: EPSG:28992, EPSG:32631 (the files differ, and 1 file states no CRS code)"
    ) in spatial_lines(stac)


def test_two_names_of_wgs84_are_no_difference() -> None:
    stac = {"summaries": {"proj:code": ["OGC:CRS84", "EPSG:4326"]}}

    assert spatial_lines(stac) == ["- **Native CRS**: OGC:CRS84, EPSG:4326"]


def test_a_vector_collection_without_a_recorded_crs_says_so() -> None:
    assert "- **Native CRS**: not stated" in spatial_lines({"table:primary_geometry": "geom"})


def test_columns_of_the_data_asset_are_used_when_the_collection_has_none() -> None:
    columns = [{"name": "id", "type": "int64"}]
    stac = {"assets": {"d": _asset("d.parquet", PARQUET, "data", **{"table:columns": columns})}}

    assert schema_lines(stac)[-1] == "| id | `int64` | - |"


def test_both_guides_state_the_same_facts(tmp_path: Path) -> None:
    from portolan_cli.readme import generate_readme_for_collection

    _catalog(tmp_path, [], "publish:\n  public_url: https://h.org/c\n")
    (tmp_path / "roads").mkdir()
    collection_json = tmp_path / "roads" / "collection.json"
    collection_json.write_text(json.dumps(FACTS), encoding="utf-8")

    readme = generate_readme_for_collection(tmp_path / "roads", tmp_path)
    ensure_agents_md(collection_json, catalog_root=tmp_path)
    agents = (tmp_path / "roads" / AGENTS_MD_FILENAME).read_text(encoding="utf-8")

    for block in (spatial_lines(FACTS), schema_lines(FACTS), quick_start_lines(FACTS, SITE)):
        assert block
        assert "\n".join(block) in readme
        assert "\n".join(block) in agents
    assert "| geo_change | `string` | One \\| two<br>- a<br>- `b\\|c` |" in readme
    assert "- [Original source](https://up.org/roads)" in agents
    assert "no published URL" not in "\n".join(quick_start_lines(FACTS, Site()))

    collection_json.write_text(json.dumps(FACTS | {"table:columns": []}), encoding="utf-8")
    ensure_agents_md(collection_json, catalog_root=tmp_path)
    assert (tmp_path / "roads" / AGENTS_MD_FILENAME).read_text(encoding="utf-8") == agents


def test_both_guides_open_the_file_in_the_maintainer_window(tmp_path: Path) -> None:
    from portolan_cli.readme import generate_readme_for_collection

    _catalog(tmp_path, [], "publish:\n  public_url: https://h.org/c\n")
    directory = tmp_path / "tiles"
    (directory / ".portolan").mkdir(parents=True)
    (directory / ".portolan" / "metadata.yaml").write_text(
        "quick_start:\n  bbox: [10.1, 10.1, 10.2, 10.2]\n", encoding="utf-8"
    )
    items = [_tile("a", [0, 0, 1, 1]), _tile("b", [10, 10, 11, 11])]
    links = [{"rel": "item", "href": f"./{item['id']}/{item['id']}.json"} for item in items]
    for item in items:
        (directory / item["id"]).mkdir()
        (directory / item["id"] / f"{item['id']}.json").write_text(json.dumps(item))
    collection = {"type": "Collection", "id": "tiles", "links": links}
    (directory / "collection.json").write_text(json.dumps(collection))

    readme = generate_readme_for_collection(directory, tmp_path)
    ensure_agents_md(directory / "collection.json", catalog_root=tmp_path)
    agents = (directory / AGENTS_MD_FILENAME).read_text(encoding="utf-8")

    for text in (readme, agents):
        assert "box = (10.1, 10.1, 10.2, 10.2)" in text
        assert "/b.tif" in text


def test_malformed_stac_does_not_break_the_facts() -> None:
    broken = {"assets": {"a": None, "b": {"href": 3}, "c": {"href": "x.tif", "roles": "data"}}}

    assert [file.key for file in data_files(broken, SITE)] == ["c"]
    assert spatial_lines({"extent": {"spatial": {"bbox": [["w", 0, 1, 1]]}}}) == []
    assert schema_lines({"table:columns": "none"}) == []
