"""The link merge rule that the writer and the links fixer share."""

from __future__ import annotations

from typing import Any

import pytest

from portolan_core.stac_links import carry_link_fields

pytestmark = pytest.mark.unit

DOC = "environment/catalog.json"


def _made(rel: str, href: str, **extra: Any) -> dict[str, Any]:
    return {"rel": rel, "href": href, "type": "application/json", **extra}


@pytest.mark.parametrize(
    "href",
    [
        "./air quality/collection.json",
        "air%20quality/collection.json",
        "./air%20quality/x/../collection.json#top",
    ],
)
def test_an_equivalent_href_spelling_carries_the_fields(href: str) -> None:
    existing = [{"rel": "child", "href": href, "auth:refs": ["oidc"], "hreflang": "es"}]

    merged = carry_link_fields(DOC, [_made("child", "./air%20quality/collection.json")], existing)

    assert merged == [
        {
            "rel": "child",
            "href": "./air%20quality/collection.json",
            "auth:refs": ["oidc"],
            "hreflang": "es",
            "type": "application/json",
        }
    ]


@pytest.mark.parametrize("rel", ["root", "parent", "child"])
def test_a_stale_target_gives_no_fields(rel: str) -> None:
    existing = [{"rel": rel, "href": "./old/catalog.json", "auth:refs": ["oidc"]}]

    merged = carry_link_fields(DOC, [_made(rel, "../catalog.json")], existing)

    assert merged == [_made(rel, "../catalog.json")]


def test_a_link_of_another_rel_to_the_same_target_gives_no_fields() -> None:
    existing = [{"rel": "via", "href": "../catalog.json", "auth:refs": ["oidc"]}]

    assert carry_link_fields(DOC, [_made("root", "../catalog.json")], existing) == [
        _made("root", "../catalog.json")
    ]


def test_generated_rel_href_and_type_win() -> None:
    existing = [{"rel": "root", "href": "../catalog.json", "type": "text/html"}]

    assert carry_link_fields(DOC, [_made("root", "../catalog.json")], existing) == [
        _made("root", "../catalog.json")
    ]


@pytest.mark.parametrize(
    ("given", "expected"),
    [("Hand title", "Hand title"), ("", "Derived"), ("  ", "Derived"), (None, "Derived")],
)
def test_a_non_empty_input_title_wins_over_the_derived_title(
    given: str | None, expected: str
) -> None:
    existing = [{"rel": "child", "href": "./a/catalog.json", "title": given}]

    merged = carry_link_fields(DOC, [_made("child", "./a/catalog.json", title="Derived")], existing)

    assert merged[0]["title"] == expected


def test_an_input_title_fills_a_link_without_a_derived_title() -> None:
    existing = [{"rel": "root", "href": "../catalog.json", "title": "Home"}]

    merged = carry_link_fields(DOC, [_made("root", "../catalog.json")], existing)

    assert merged == [{**_made("root", "../catalog.json"), "title": "Home"}]


def test_the_first_matching_input_link_wins_and_malformed_links_are_skipped() -> None:
    existing: list[object] = [
        "not-a-link",
        {"rel": "child", "href": 3},
        {"rel": "child", "href": "https://elsewhere.example/a/catalog.json", "x": 0},
        {"rel": "child", "href": "./a/catalog.json", "x": 1},
        {"rel": "child", "href": "a/catalog.json", "x": 2},
    ]

    merged = carry_link_fields(DOC, [_made("child", "./a/catalog.json")], existing)

    assert merged[0]["x"] == 1


@pytest.mark.parametrize("title", [None, "", " ", 3])
def test_an_empty_or_non_string_input_title_is_dropped(title: object) -> None:
    existing = [{"rel": "root", "href": "../catalog.json", "title": title, "x": 1}]

    merged = carry_link_fields(DOC, [_made("root", "../catalog.json")], existing)

    assert merged == [{**_made("root", "../catalog.json"), "x": 1}]


def test_a_given_resolver_matches_an_absolute_href() -> None:
    """The links fixer resolves an absolute href through the published base."""
    base = "https://example.org/demo/"
    existing = [{"rel": "root", "href": base + "catalog.json", "title": "Home"}]

    def resolve(href: str) -> str | None:
        return (
            href.removeprefix(base)
            if href.startswith(base)
            else {"../catalog.json": "catalog.json"}.get(href)
        )

    merged = carry_link_fields(DOC, [_made("root", "../catalog.json")], existing, resolve=resolve)

    assert merged == [_made("root", "../catalog.json", title="Home")]
    assert carry_link_fields(DOC, [_made("root", "../catalog.json")], existing) == [
        _made("root", "../catalog.json")
    ]
