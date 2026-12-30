"""Links between the READMEs of a nested catalog."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.readme import generate_catalog_readme, generate_readmes
from portolan_core.agents_md import ensure_agents_md

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

_CHILD_LINK = re.compile(r"^### \[(.*)\]\((.*)\)$", re.MULTILINE)


def _write(directory: Path, name: str, **fields: Any) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    kind = "Catalog" if name == "catalog.json" else "Collection"
    data = {"type": kind, "id": directory.name, "description": "d", "links": [], **fields}
    (directory / name).write_text(json.dumps(data), encoding="utf-8")


def _child(href: str, **fields: str) -> dict[str, str]:
    return {"rel": "child", "href": href, **fields}


def _collection(directory: Path, **fields: Any) -> None:
    _write(directory, "collection.json", license="CC-BY-4.0", **fields)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """A publish directory with a group, a same-named child, and a group two levels deep."""
    root = tmp_path / "catalog"
    _write(
        root,
        "catalog.json",
        links=[
            _child("./counties/catalog.json"),
            _child("./change/catalog.json"),
            _child("./blocks/collection.json"),
        ],
    )
    (root / ".portolan").mkdir()
    (root / ".portolan" / "config.yaml").write_text("version: 1\n", encoding="utf-8")
    _collection(root / "blocks", title="Blocks")
    _write(root / "counties", "catalog.json", links=[_child("./counties/catalog.json")])
    _write(
        root / "counties" / "counties",
        "catalog.json",
        links=[_child("./county-income/collection.json")],
    )
    _collection(
        root / "counties" / "counties" / "county-income",
        id="counties/counties/county-income",
        title="Income",
        extent={
            "spatial": {"bbox": [[1, 2, 3, 4]]},
            "temporal": {"interval": [["2010-01-01T00:00:00Z", None]]},
        },
    )
    _write(root / "change", "catalog.json", links=[_child("./change/collection.json")])
    _collection(root / "change" / "change", title="Change")
    return root


def _child_links(root: Path) -> dict[str, list[tuple[str, str]]]:
    return {
        path.parent.relative_to(root).as_posix(): _CHILD_LINK.findall(
            path.read_text(encoding="utf-8")
        )
        for path in root.rglob("README.md")
    }


def test_every_child_link_resolves_from_its_own_readme(root: Path) -> None:
    generate_readmes(root)

    links = _child_links(root)

    assert links == {
        ".": [
            ("change", "change/README.md"),
            ("counties", "counties/README.md"),
            ("Blocks", "blocks/README.md"),
        ],
        "blocks": [],
        "change": [("Change", "change/README.md")],
        "change/change": [],
        "counties": [("counties", "counties/README.md")],
        "counties/counties": [("Income", "county-income/README.md")],
        "counties/counties/county-income": [],
    }
    for directory, found in links.items():
        for _, href in found:
            assert (root / directory / href).is_file()


def test_a_child_shows_its_title_description_and_license(root: Path) -> None:
    title = "A very long [draft] title " * 12
    description = "**Bold** words " * 30
    _collection(root / "blocks", title=title, description=description)

    readme = generate_catalog_readme(root)

    escaped = title.strip().replace("[", r"\[").replace("]", r"\]")
    assert f"### [{escaped}](blocks/README.md)\n\nBold words Bold" in readme
    assert "words...\n\nLicense: CC-BY-4.0\n" in readme


def test_coverage_reaches_collections_below_subcatalogs(root: Path) -> None:
    readme = generate_catalog_readme(root)

    assert "- West: 1.0000, South: 2.0000, East: 3.0000, North: 4.0000" in readme
    assert "- **Start**: 2010-01-01\n- **End**: not stated" in readme


@pytest.mark.parametrize(
    ("intervals", "start", "end"),
    [
        ([["2001-01-01", "2009-12-31"], ["2015-01-01", None]], "2001-01-01", "not stated"),
        ([["2001-01-01", "2009-12-31"], [None, "2015-01-01"]], "not stated", "2015-01-01"),
        ([["2001-01-01", "2009-12-31"], [None, None]], "2001-01-01", "2009-12-31"),
    ],
)
def test_an_unknown_bound_of_a_child_leaves_the_catalog_bound_unknown(
    root: Path, intervals: list[list[str | None]], start: str, end: str
) -> None:
    (root / "counties" / "catalog.json").unlink()
    for name, interval in zip(("blocks", "change/change"), intervals, strict=True):
        _collection(root / name, extent={"temporal": {"interval": [interval]}})

    readme = generate_catalog_readme(root)

    assert f"- **Start**: {start}\n- **End**: {end}\n" in readme


def test_a_collection_directory_can_be_a_symlink_out_of_the_catalog(
    root: Path, tmp_path: Path
) -> None:
    (root / ".portolan" / "config.yaml").write_text("publish:\n  public_url: https://h.org/c\n")
    outside = tmp_path / "real" / "blocks"
    asset = {"href": "b.parquet", "type": "application/vnd.apache.parquet", "roles": ["data"]}
    _collection(outside, assets={"data": asset})
    (root / "blocks" / "collection.json").unlink()
    (root / "blocks").rmdir()
    (root / "blocks").symlink_to(outside, target_is_directory=True)

    generate_readmes(root)
    ensure_agents_md(root / "blocks" / "collection.json", catalog_root=root)

    for name in ("README.md", "AGENTS.md"):
        assert "https://h.org/c/blocks/b.parquet" in (outside / name).read_text(encoding="utf-8")


def test_a_link_cycle_ends(root: Path) -> None:
    _write(root / "change", "catalog.json", links=[_child("../catalog.json")])

    assert "[change](change/README.md)" in generate_catalog_readme(root)


def test_a_documentation_url_makes_the_click_links_absolute(root: Path) -> None:
    (root / ".portolan" / "config.yaml").write_text(
        "publish:\n  public_url: https://data.org/c\n  docs_url: https://view.org/c/\n",
        encoding="utf-8",
    )

    generate_readmes(root)

    links = _child_links(root)
    assert links["counties/counties"] == [
        ("Income", "https://view.org/c/counties/counties/county-income/README.md")
    ]


def test_a_child_that_is_not_on_disk_keeps_its_link_title(root: Path) -> None:
    _write(
        root,
        "catalog.json",
        links=[
            _child("./gone/collection.json", title="Gone"),
            _child("https://other.org/x/catalog.json", title="Elsewhere"),
        ],
    )

    links = _CHILD_LINK.findall(generate_catalog_readme(root))

    assert links == [
        ("Elsewhere", "https://other.org/x/catalog.json"),
        ("Gone", "gone/README.md"),
    ]


@pytest.mark.parametrize("parent_component", [False, True])
def test_scaffold_navigation_uses_contained_target_of_external_alias(
    root: Path, *, parent_component: bool
) -> None:
    from portolan_cli.readme import ensure_readmes

    alias = root.parent / "alias/collection.json"
    alias.parent.mkdir()
    alias.symlink_to(root / "blocks/collection.json")
    href = root / ".." / "alias/collection.json" if parent_component else alias
    _write(root, "catalog.json", links=[_child(str(href))])

    assert ensure_readmes(root)

    assert _child_links(root)["."] == [("Blocks", "blocks/README.md")]
    assert (root / "blocks/README.md").is_file()
    assert not (alias.parent / "README.md").exists()


def test_a_collection_lists_its_organizing_catalogs(root: Path) -> None:
    _collection(root / "blocks", title="Blocks", links=[_child("./2024/catalog.json")])
    _write(root / "blocks" / "2024", "catalog.json", title="Year 2024")

    generate_readmes(root)

    assert _child_links(root)["blocks"] == [("Year 2024", "2024/README.md")]


@given(
    name=st.text(
        st.characters(categories=["L", "N"], include_characters=" -_.()'"), min_size=1, max_size=12
    ).filter(lambda text: text.strip(". ") == text),
    encoded=st.booleans(),
)
@example(name="données (1)", encoded=False)
@example(name="données (1)", encoded=True)
def test_a_child_href_is_encoded_exactly_once(
    tmp_path_factory: pytest.TempPathFactory, name: str, encoded: bool
) -> None:
    root = tmp_path_factory.mktemp("c")
    href = quote(name) if encoded else name
    _write(root, "catalog.json", links=[_child(f"./{href}/collection.json", title="T")])

    [(_, target)] = _CHILD_LINK.findall(generate_catalog_readme(root))

    assert target.isascii()
    assert unquote(target) == f"{name}/README.md"
