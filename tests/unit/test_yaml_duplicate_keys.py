"""metadata.yaml and config.yaml reject a repeated key, and every other document still loads."""

from __future__ import annotations

import shutil
from typing import TYPE_CHECKING, Any

import pytest
import yaml
from click.testing import CliRunner
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.cli import cli
from portolan_core.config import load_config, safe_load
from portolan_core.errors import ConfigInvalidStructureError, ConfigParseError

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

KEYS = st.text("abcdefgh", min_size=1, max_size=3)
DOCUMENTS = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(max_size=5),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(KEYS, children, max_size=3),
    max_leaves=10,
)


@pytest.mark.parametrize(
    "text",
    [
        "title: a\nlicense: b\ntitle: c\n",
        "contact:\n  title: a\n  title: b\n",
        "providers:\n  - title: a\n    title: b\n",
        "title: a\n'title': b\n",
        "title: same\ntitle: same\n",
        "base: &b\n  title: a\n  title: b\nother:\n  <<: *b\n",
    ],
    ids=["top", "nested", "in-list", "quoted", "same-value", "in-anchor"],
)
def test_repeated_key_fails_with_its_name(text: str) -> None:
    with pytest.raises(yaml.YAMLError, match="duplicate key 'title'"):
        safe_load(text)


@pytest.mark.parametrize("text", ["1: a\n01: b\n", "yes: a\ntrue: b\n", "~: a\nnull: b\n"])
def test_two_spellings_of_one_key_are_a_repeated_key(text: str) -> None:
    with pytest.raises(yaml.YAMLError, match="duplicate key"):
        safe_load(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("a: {title: x}\nb: {title: y}\n", {"a": {"title": "x"}, "b": {"title": "y"}}),
        ("1: a\n'1': b\n", {1: "a", "1": "b"}),
        ("=: a\n", {"=": "a"}),
        # A key that overrides a merged one is the purpose of a merge.
        (
            "base: &b {title: x, year: 1}\nchild: &c\n  <<: *b\n  title: y\nlast:\n  <<: *c\n  year: 2\n",
            {
                "base": {"title": "x", "year": 1},
                "child": {"title": "y", "year": 1},
                "last": {"title": "y", "year": 2},
            },
        ),
    ],
    ids=["two-mappings", "two-types", "equals-sign", "merge"],
)
def test_distinct_keys_load(text: str, expected: dict[Any, Any]) -> None:
    assert safe_load(text) == expected


@given(document=DOCUMENTS)
def test_every_dumped_document_loads_unchanged(document: Any) -> None:
    assert safe_load(yaml.safe_dump(document)) == document


@given(document=st.dictionaries(KEYS, st.integers(), min_size=1, max_size=5), data=st.data())
def test_any_repeated_key_is_found(document: dict[str, int], data: st.DataObject) -> None:
    repeated = data.draw(st.sampled_from(sorted(document)))
    lines = [f'"{key}": {value}' for key, value in document.items()]
    lines.insert(data.draw(st.integers(0, len(lines))), f'"{repeated}": 0')
    with pytest.raises(yaml.YAMLError, match=f"duplicate key '{repeated}'"):
        safe_load("\n".join(lines))


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    result = CliRunner().invoke(cli, ["init", "--auto", "--license", "CC0-1.0", str(tmp_path)])
    assert result.exit_code == 0, result.output
    return tmp_path


def test_config_yaml_with_a_repeated_key_fails(catalog: Path) -> None:
    (catalog / ".portolan" / "config.yaml").write_text("backend: file\nbackend: iceberg\n")
    with pytest.raises(ConfigParseError, match="duplicate key 'backend'"):
        load_config(catalog)


def test_metadata_yaml_with_a_repeated_key_fails_the_command(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (catalog / ".portolan" / "metadata.yaml").write_text("title: a\ntitle: b\n")
    monkeypatch.chdir(catalog)
    result = CliRunner().invoke(cli, ["metadata", "validate"])
    assert result.exit_code == 1
    assert "duplicate key 'title'" in result.output


def test_collection_bbox_is_not_lost_to_a_repeated_key(tmp_path: Path) -> None:
    from portolan_cli.collection import _get_metadata_yaml_bbox

    (tmp_path / "metadata.yaml").write_text("bbox: [0, 0, 1, 1]\ntitle: a\ntitle: b\n")
    with pytest.raises(ConfigInvalidStructureError, match="duplicate key 'title'"):
        _get_metadata_yaml_bbox(tmp_path)


def test_repeated_key_does_not_stop_the_other_collections_of_an_add(
    catalog: Path, valid_points_geojson: Path
) -> None:
    (catalog / ".portolan" / "config.yaml").write_text("tabular:\n  enabled: true\n")
    for name in ("roads", "census"):
        (catalog / name).mkdir()
    shutil.copy(valid_points_geojson, catalog / "roads" / "points.geojson")
    (catalog / "census" / "census.csv").write_text("tract,population\n1,5000\n")
    (catalog / "census" / "metadata.yaml").write_text("bbox: [0, 0, 1, 1]\ntitle: a\ntitle: b\n")
    files = [str(catalog / "roads"), str(catalog / "census" / "census.csv")]

    result = CliRunner().invoke(cli, ["add", "--portolan-dir", str(catalog), *files])

    assert result.exit_code == 1
    assert "duplicate key 'title'" in result.output
    assert (catalog / "roads" / "versions.json").exists()
    assert sorted(path.name for path in (catalog / "census").iterdir()) == [
        "census.csv",
        "metadata.yaml",
    ]
