"""``item_of`` finds the item of a data file by its href, whatever the item is called."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from urllib.parse import quote

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_core.stac_links import ItemIndex, item_of

pytestmark = pytest.mark.unit

# Characters a Hive value can hold in a file name on every platform.
VALUES = st.text(st.sampled_from("abz019-_. %é[]"), min_size=1, max_size=6).filter(
    lambda text: not text.endswith((".", " "))
)


def _write_item(path: Path, **hrefs: str) -> None:
    assets = {key: {"href": href, "roles": ["data"]} for key, href in hrefs.items()}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"type": "Feature", "assets": assets}), encoding="utf-8")


@given(value=VALUES, name=st.sampled_from(["directory", "stem", "other"]), encoded=st.booleans())
@example(value="a%20", name="other", encoded=False)
@example(value="%00", name="directory", encoded=False)
@example(value="[1]", name="other", encoded=True)
def test_the_item_is_found_by_its_href(value: str, name: str, encoded: bool) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp) / f"key={value}"
        data = directory / f"{value}.parquet"
        stem = {"directory": directory.name, "stem": data.stem, "other": "census"}[name]
        href = quote(data.name) if encoded else data.name
        _write_item(directory / f"{stem}.json", data=href)
        _write_item(directory / "aaa.json", data="another.parquet", companion=href)
        data.write_bytes(b"x")

        found = item_of(data)

        assert found is not None
        assert found[0] == directory / f"{stem}.json"
        assert item_of(directory / "stray.parquet") is None


def test_a_companion_finds_the_item_that_lists_it(tmp_path: Path) -> None:
    _write_item(tmp_path / "scene.json", data="scene.tif", mask="mask.tif")
    found = item_of(tmp_path / "mask.tif")
    assert found is not None
    assert found[0].name == "scene.json"
    assert item_of(tmp_path / "mask.tif", primary_only=True) is None


def test_an_item_with_no_data_asset_matches_by_its_name(tmp_path: Path) -> None:
    """The repair writes the data asset back, so it needs the item."""
    _write_item(tmp_path / "roads.json")
    _write_item(tmp_path / "other.json")
    found = item_of(tmp_path / "roads.parquet")
    assert found is not None
    assert found[0].name == "roads.json"
    assert item_of(tmp_path / "rivers.parquet") is None


@given(
    items=st.dictionaries(
        st.sampled_from(["s=01", "a", "b", "z"]),
        st.dictionaries(
            st.sampled_from(["data", "mask", "extra"]),
            st.tuples(
                st.sampled_from(
                    ["./a b.tif", "a%20b.tif", "./b.tif", "../a b.tif", "s3://x/b.tif"]
                ),
                st.sampled_from([["data"], ["thumbnail"], None]),
            ),
        ),
        max_size=4,
    ),
    name=st.sampled_from(["a b.tif", "b.tif", "a.tif", "z.tif"]),
    primary_only=st.booleans(),
)
def test_an_index_finds_the_same_item(
    items: dict[str, dict[str, tuple[str, list[str] | None]]], name: str, primary_only: bool
) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp) / "s=01"
        directory.mkdir()
        for stem, assets in items.items():
            document = {
                "type": "Feature",
                "assets": {
                    key: {"href": href, "roles": roles} for key, (href, roles) in assets.items()
                },
            }
            (directory / f"{stem}.json").write_text(json.dumps(document), encoding="utf-8")
        alone = item_of(directory / name, primary_only=primary_only)
        indexed = item_of(directory / name, primary_only=primary_only, index=ItemIndex(directory))
        assert indexed == alone
