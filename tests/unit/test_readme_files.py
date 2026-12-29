"""The Files table and the text sections of a collection README."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from portolan_cli.readme import generate_readme, generate_readmes
from portolan_core.collection_facts import Site

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

COG = "image/tiff; application=geotiff; profile=cloud-optimized"
PARQUET = "application/vnd.apache.parquet"
SUM = "1220" + "ab" * 32


def _asset(href: str, role: str, size: int | None = 1024, **fields: Any) -> dict[str, Any]:
    asset = {"href": href, "roles": [role], "file:checksum": SUM, **fields}
    return asset if size is None else asset | {"file:size": size}


def _tiled(count: int) -> dict[str, Any]:
    items = [
        {
            "id": f"t{n}",
            "href": f"t{n}/t{n}.json",
            "assets": {
                "dem": _asset(f"t{n}/t{n}_DEM.tif", "data", type=COG),
                "thumbnail": _asset(f"t{n}/t{n}.jpg", "thumbnail", type="image/jpeg"),
                "source": _asset(f"https://up.org/{n}/t{n}.tif", "source", type=COG),
            },
        }
        for n in range(count)
    ]
    return {
        "type": "Collection",
        "id": "tiles",
        "assets": {
            "thumbnail": _asset("./thumb.jpg", "thumbnail", type="image/jpeg"),
            "geoparquet-items": _asset("./items.parquet", "collection-mirror", type=PARQUET),
            "documentation": _asset("./README.md", "documentation"),
            "overview": _asset("./overview.tif", "data", type=COG),
        },
        "items": items,
    }


def _files(stac: dict[str, Any], site: Site | None = None) -> list[str]:
    readme = generate_readme(stac=stac, metadata={}, site=site)
    section = readme.split("## Files\n", 1)[1].split("\n## ", 1)[0]
    return [line for line in section.splitlines() if line.startswith("| ")]


def test_a_thousand_items_become_one_row_per_asset_key() -> None:
    rows = _files(_tiled(1000))

    header = "| File | Role | Format | Size | Checksum prefix |"
    index = "in [items.parquet](items.parquet)"
    full = f"[{SUM[:12]}...](collection.json)"
    assert rows == [
        header,
        f"| [overview.tif](overview.tif) | data | COG | 1.0 KB | {full} |",
        f"| `{{item}}/{{item}}_DEM.tif` (1,000 files, asset `dem`) | data | COG | 1000.0 KB total | {index} |",
        f"| [thumb.jpg](thumb.jpg) | thumbnail | JPG | 1.0 KB | {full} |",
        f"| `{{item}}/{{item}}.jpg` (1,000 files, asset `thumbnail`) | thumbnail | JPG | 1000.0 KB total | {index} |",
        f"| [items.parquet](items.parquet) | collection-mirror | Parquet | 1.0 KB | {full} |",
        header,
        f"| `*/{{item}}.tif` (1,000 files, asset `source`) | source | COG | 1000.0 KB total | {index} |",
    ]


def test_a_small_collection_lists_each_file_and_links_its_digest() -> None:
    rows = _files(_tiled(2), Site("https://h.org/c", "https://h.org/c/tiles"))

    assert len(rows) == 11
    assert (
        "| [t1/t1_DEM.tif](https://h.org/c/tiles/t1/t1_DEM.tif) | data | COG | 1.0 KB "
        f"| [{SUM[:12]}...](https://h.org/c/tiles/t1/t1.json) |"
    ) in rows


def test_upstream_files_are_apart_from_the_published_ones() -> None:
    readme = generate_readme(stac=_tiled(2), metadata={})

    published, upstream = readme.split("### Files at other URLs", 1)
    assert "up.org" not in published
    assert upstream.count("| [https://up.org/") == 2


def test_the_readme_does_not_list_itself() -> None:
    assert "README.md" not in "\n".join(_files(_tiled(2)))


@pytest.mark.parametrize("count", [2, 30])
def test_local_guide_references_link_to_stac_without_embedded_file_fields(count: int) -> None:
    stac = _tiled(count)
    item = stac["items"][0]
    asset = _asset("other/README.md", "metadata", type="text/markdown")
    item["assets"]["guide"] = asset
    before = _files(stac)
    asset["file:size"] = 100_000
    asset["file:checksum"] = "1220" + "cd" * 32

    assert _files(stac) == before
    expected = (
        "| [other/README.md](other/README.md) | metadata | MD "
        "| [in STAC](t0/t0.json) | [in STAC](t0/t0.json) |"
        if count == 2
        else "| `other/README.md` (1 files, asset `guide`) | metadata | MD "
        "| in [items.parquet](items.parquet) | in [items.parquet](items.parquet) |"
    )
    assert expected in before


def test_item_readme_files_stay_grouped_and_stable() -> None:
    stac = _tiled(1000)
    for item in stac["items"]:
        item["assets"]["documentation"] = _asset(
            f"{item['id']}/README.md", "documentation", type="text/markdown"
        )

    rows = _files(stac)
    assert [row for row in rows if "README.md" in row] == [
        "| `{item}/README.md` (1,000 files, asset `documentation`) | documentation | MD "
        "| in [items.parquet](items.parquet) | in [items.parquet](items.parquet) |"
    ]
    for item in stac["items"]:
        item["assets"]["documentation"].pop("file:size")
        item["assets"]["documentation"].pop("file:checksum")
    assert _files(stac) == rows


def test_grouped_guides_do_not_hide_other_document_file_fields() -> None:
    stac = _tiled(30)
    for item in stac["items"]:
        item["assets"]["documentation"] = _asset(
            f"{item['id']}/report.pdf", "documentation", type="application/pdf"
        )
    guide = _asset("other/README.md", "documentation", type="text/markdown")
    stac["items"][0]["assets"]["documentation"] = guide
    pdf = stac["items"][1]["assets"]["documentation"]
    pdf.pop("file:size")
    pdf.pop("file:checksum")

    rows = [row for row in _files(stac) if "asset `documentation`" in row]
    assert rows == [
        "| `other/README.md` (1 files, asset `documentation`) | documentation | MD "
        "| in [items.parquet](items.parquet) | in [items.parquet](items.parquet) |",
        "| `{item}/report.pdf` (29 files, asset `documentation`) | documentation | PDF "
        "| 28.0 KB total (1 without a size) | in [items.parquet](items.parquet), 1 missing |",
    ]
    guide["file:size"] = 2000
    guide.pop("file:checksum")
    assert [row for row in _files(stac) if "asset `documentation`" in row] == rows


def test_missing_sizes_and_checksums_are_labelled() -> None:
    stac = _tiled(30)
    for item in stac["items"]:
        del item["assets"]["thumbnail"]["file:checksum"]
    del stac["items"][0]["assets"]["dem"]["file:checksum"]
    del stac["items"][0]["assets"]["dem"]["file:size"]
    del stac["assets"]["overview"]["file:checksum"]

    rows = "\n".join(_files(stac))

    assert "| [overview.tif](overview.tif) | data | COG | 1.0 KB | not recorded |" in rows
    assert (
        "| 29.0 KB total (1 without a size) | in [items.parquet](items.parquet), 1 missing |"
        in rows
    )
    assert "asset `thumbnail`) | thumbnail | JPG | 30.0 KB total | not recorded |" in rows


def _scenes(count: int, *names: str) -> dict[str, Any]:
    """Items as ``add`` writes them: the first raster has the key ``data``, the next its stem."""
    items = []
    for n in range(count):
        stems = [name.format(f"t{n}") for name in names]
        keys = ["data", *stems[1:]]
        assets = {
            key: _asset(f"t{n}/{stem}.tif", "data", type=COG)
            for key, stem in zip(keys, stems, strict=True)
        }
        items.append({"id": f"t{n}", "assets": assets})
    return {"id": "scenes", "items": items}


def test_grouped_files_without_a_mirror_link_to_the_collection() -> None:
    note = (
        "The links in [collection.json](collection.json) lead to each item, which lists its files."
    )
    elsewhere = _scenes(22, "{}_nir")
    for item in elsewhere["items"]:
        item["assets"]["data"]["href"] = "https://up.org/a.tif"

    assert note in generate_readme(stac=_scenes(22, "{}_nir"), metadata={})
    assert note in generate_readme(stac=elsewhere, metadata={})
    assert note not in generate_readme(stac=_scenes(20, "{}_nir"), metadata={})


def test_the_second_raster_of_each_item_gets_one_row() -> None:
    rows = _files(_scenes(22, "{}_nir", "{}_red"))

    assert [row.split(" | ")[0] for row in rows[1:]] == [
        "| `{item}/{item}_nir.tif` (22 files, asset `data`)",
        "| `{item}/{item}_red.tif` (22 files, asset `{item}_red`)",
    ]


def test_one_off_keys_without_the_item_id_share_a_row() -> None:
    stac = _scenes(30, "{}")
    for n, item in enumerate(stac["items"]):
        for suffix in ("csv", "pdf"):
            item["assets"][f"scan{n:03}{suffix}"] = _asset(f"t{n}/scan{n:03}.{suffix}", "data")

    rows = _files(stac)

    assert len(rows) == 4
    assert rows[2].startswith("| `*.csv` (30 files, each under its own asset key) | data | CSV |")
    assert rows[3].startswith("| `*.pdf` (30 files, each under its own asset key) | data | PDF |")


def test_an_item_id_inside_a_word_does_not_join_other_keys() -> None:
    items = [
        {"id": item_id, "assets": {key: _asset(f"{item_id}/{key}.tif", "data", type=COG)}}
        for item_id, key in (("a", "bar"), ("u", "bur"))
    ]
    items += _scenes(25, "{}")["items"]

    rows = "\n".join(_files({"id": "x", "items": items}))

    assert "[a/bar.tif]" not in rows
    assert "asset `bar`" in rows
    assert "asset `bur`" in rows


def test_a_key_that_items_share_is_not_split_by_an_item_id() -> None:
    items = [
        {
            "id": item_id,
            "assets": {k: _asset(f"{item_id}/{k}.tif", "data", type=COG) for k in ("red", "nir")},
        }
        for item_id in ("red", "nir", *(f"s{n}" for n in range(25)))
    ]

    rows = _files({"id": "x", "items": items})

    assert [("(27 files, asset `red`)" in r, "(27 files, asset `nir`)" in r) for r in rows[1:]] == [
        (True, False),
        (False, True),
    ]


def test_an_item_id_in_two_catalogs_does_not_make_its_key_shared() -> None:
    items = [
        {
            "id": f"t{n}",
            "assets": {f"t{n}_red": _asset(f"{year}/t{n}/t{n}_red.tif", "data", type=COG)},
        }
        for n in range(25)
        for year in (2023, 2024)
    ]

    rows = _files({"id": "x", "items": items})

    assert len(rows) == 2
    assert "(50 files, asset `{item}_red`)" in rows[1]


def test_a_partition_pattern_is_code_and_not_a_link() -> None:
    stac = {"id": "x", "assets": {"d": _asset("./region=*/*.parquet", "data", type=PARQUET)}}

    assert _files(stac)[1].startswith("| `region=*/*.parquet` | data | Parquet |")


def test_a_question_mark_in_a_name_does_not_hide_the_format() -> None:
    stac = {"id": "x", "assets": {"d": _asset("what?.csv", "data")}}

    assert _files(stac)[1].startswith("| [what?.csv](what%3F.csv) | data | CSV |")


def test_paths_that_share_no_pattern_show_their_common_end() -> None:
    stac = _tiled(25)
    for n, item in enumerate(stac["items"]):
        item["assets"] = {"dem": _asset(f"{n}/x{n}-dem.tif", "data")}

    assert any(row.startswith("| `*-dem.tif` (25 files") for row in _files(stac))


# ---- Text sections ----


def _readme(stac: dict[str, Any] | None = None, **metadata: Any) -> str:
    return generate_readme(stac={"id": "x", **(stac or {})}, metadata=metadata)


@pytest.mark.parametrize(
    ("interval", "start", "end"),
    [
        ([None, None], "not stated", "not stated"),
        (["2009-01-01T00:00:00Z", None], "2009-01-01T00:00:00Z", "not stated"),
        ([None, "2009-12-31T00:00:00Z"], "not stated", "2009-12-31T00:00:00Z"),
    ],
)
def test_an_unknown_date_is_not_called_ongoing(
    interval: list[str | None], start: str, end: str
) -> None:
    readme = _readme({"extent": {"temporal": {"interval": [interval]}}})

    assert f"## Temporal coverage\n\n- **Start**: {start}\n- **End**: {end}\n" in readme
    assert "ongoing" not in readme


def test_the_source_version_and_the_copy_date_are_separate() -> None:
    stac = {"updated": "2026-03-04T05:06:07Z", "links": [{"rel": "via", "href": "https://up.org"}]}

    readme = _readme(stac, upstream_version="2009 edition")

    assert (
        "**Upstream Version**: 2009 edition\n\n**Last updated in this catalog**: 2026-03-04"
        in readme
    )
    assert "Last updated" not in _readme({"updated": "2026-03-04T05:06:07Z"})


def test_notes_lose_their_extra_blank_lines() -> None:
    readme = _readme(processing_notes="\n\n\nOne.\n\n\n\nTwo.\n\n", known_issues="\n\nGaps.\n")

    assert "## Processing notes\n\nOne.\n\nTwo.\n\n## " in readme
    assert "## Known issues\n\nGaps.\n\n---" in readme


def test_headings_are_in_sentence_case() -> None:
    stac = _tiled(2) | {
        "extent": {"spatial": {"bbox": [[0, 0, 1, 1]]}, "temporal": {"interval": [[None, None]]}},
        "links": [{"rel": "root", "href": "../catalog.json"}],
    }
    metadata = {"processing_notes": "n", "known_issues": "k", "source_url": "https://up.org"}

    readme = generate_readme(stac=stac, metadata=metadata)

    headings = [line.lstrip("# ") for line in readme.splitlines() if line.startswith("##")]
    assert "Quick start" in headings
    assert [
        h
        for h in headings
        if h != h.capitalize() and h not in {"STAC metadata", "Files at other URLs"}
    ] == []


def test_accented_and_non_latin_text_survives(tmp_path: Path) -> None:
    title, notes = "Grundwasserkörper (Größe)", "水文観測所 и подземные воды"
    (tmp_path / "hydro" / ".portolan").mkdir(parents=True)
    (tmp_path / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "id": "c",
                "links": [{"rel": "child", "href": "hydro/collection.json"}],
            }
        )
    )
    (tmp_path / "hydro" / "collection.json").write_text(json.dumps({"id": "hydro"}))
    (tmp_path / "hydro" / ".portolan" / "metadata.yaml").write_bytes(
        f"title: {title}\nprocessing_notes: {notes}\n".encode()
    )

    generate_readmes(tmp_path)

    assert f"[{title}](hydro/README.md)" in (tmp_path / "README.md").read_bytes().decode()
    collection = (tmp_path / "hydro" / "README.md").read_bytes().decode()
    assert f"# {title}\n" in collection
    assert notes in collection
    assert generate_readmes(tmp_path, check=True).stale == []
