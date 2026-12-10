"""Properties of ``carry_link_fields``, the one rule for the fields that a remade link keeps."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from rashid_core.api import resolve_local_href

from portolan_core.stac_links import carry_link_fields

pytestmark = pytest.mark.unit

DOCUMENT = "d/doc.json"
RELS = st.sampled_from(["root", "parent", "child", "item", "via"])
# Some hrefs name one target in two spellings, and some name no local target.
HREF_LIST = [
    "./a.json",
    "a.json",
    "./b/c.json",
    "b/./c.json",
    "../x.json",
    "./a%20b.json",
    "./a b.json",
    "https://h.example/a.json",
    "../../out.json",
    "",
]
HREFS = st.sampled_from(HREF_LIST)
TITLES = st.one_of(st.text(max_size=3), st.integers(), st.none())
EXTRA = st.dictionaries(
    st.sampled_from(["auth:refs", "hreflang", "method", "title", "type"]),
    st.one_of(st.text(max_size=3), st.lists(st.sampled_from(["s3", "oidc"]), max_size=2)),
    max_size=3,
)


@st.composite
def existing_links(draw: st.DrawFn) -> object:
    """A dict link with extra fields, a link without an href, or a value that is not a dict."""
    shape = draw(st.sampled_from(["link", "link", "no href", "bad rel", "not a dict"]))
    if shape == "not a dict":
        return draw(st.one_of(st.none(), st.integers(), st.text(max_size=3), st.just([])))
    link: dict[str, Any] = {**draw(EXTRA), "rel": draw(RELS), "href": draw(HREFS)}
    if shape == "no href":
        del link["href"]
    elif shape == "bad rel":
        link["rel"] = draw(st.one_of(st.none(), st.integers()))
    if draw(st.booleans()):
        link["title"] = draw(TITLES)
    return link


@st.composite
def made_links(draw: st.DrawFn) -> dict[str, Any]:
    link: dict[str, Any] = {"rel": draw(RELS), "href": draw(HREFS), "type": "application/json"}
    if draw(st.booleans()):
        link["title"] = draw(st.text(min_size=1, max_size=3))
    return link


def _target(href: object) -> object:
    return resolve_local_href(DOCUMENT, href) if isinstance(href, str) else None


@st.composite
def link_sets(draw: st.DrawFn) -> tuple[list[dict[str, Any]], list[object]]:
    """Made links, and input links of which some match a made link in another spelling."""
    # The writer and the fixer make at most one link per rel and target.
    made = draw(
        st.lists(
            made_links(),
            max_size=4,
            unique_by=lambda link: (link["rel"], str(_target(link["href"]))),
        )
    )
    existing: list[object] = draw(st.lists(existing_links(), max_size=5))
    for link in made:
        if draw(st.booleans()):
            same = [h for h in HREF_LIST if _target(h) == _target(link["href"])]
            donor = {**draw(EXTRA), "rel": link["rel"], "href": draw(st.sampled_from(same))}
            existing.insert(draw(st.integers(0, len(existing))), donor)
    # Duplicates come from a list drawn twice over.
    return made, existing + existing[:2]


@given(links=link_sets())
def test_link_fields_never_move_to_another_rel_or_target(
    links: tuple[list[dict[str, Any]], list[object]],
) -> None:
    """Each output link keeps the made rel, href, and type, and one output link stands per made link.

    Every other field comes from an input link with the same rel and target. Twice is once.
    """
    made, existing = links
    out = carry_link_fields(DOCUMENT, made, existing)
    assert len(out) == len(made)
    for link, source in zip(out, made, strict=True):
        assert {k: link[k] for k in ("rel", "href", "type")} == {
            k: source[k] for k in ("rel", "href", "type")
        }
        target = _target(source["href"])
        donors = [
            old
            for old in existing
            if isinstance(old, dict)
            and old.get("rel") == source["rel"]
            and target is not None
            and _target(old.get("href")) == target
        ]
        for field, value in link.items():
            if field in ("rel", "href", "type"):
                continue
            from_made = field == "title" and source.get("title") == value
            assert from_made or any(old.get(field) == value for old in donors), (field, link)
    assert carry_link_fields(DOCUMENT, made, out) == out
    assert carry_link_fields(DOCUMENT, out, existing) == out
