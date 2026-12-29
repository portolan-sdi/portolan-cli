"""Rules for the text, tables, and links of the generated guides."""

from __future__ import annotations

import re
from urllib.parse import unquote, urlsplit

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_core.markdown import (
    code_cell,
    encode_href,
    join_url,
    link,
    summarize,
    table,
    table_cell,
    tidy,
)

pytestmark = pytest.mark.unit

_MARKUP = st.text(alphabet="ab |\\`*_[]()<>#-\n\r\u2028é", max_size=60)


def _split_row(line: str) -> list[str]:
    """Split a table row the way GitHub does: a backslash escapes the character after it."""
    return re.findall(r"(?:\\.|[^|\\])*(?=\|)", line.removeprefix("|"))


@given(st.one_of(st.text(), _MARKUP))
@example("a\\|b")
@example("a\\\\|b")
@example("first\n\n- one | two\n- three\n\n`x|y`")
@example("a\x85b\x1cc")
def test_any_text_stays_in_one_cell(text: str) -> None:
    lines = table(("A", "B", "C"), [("left", table_cell(text), "right")])

    assert len("\n".join(lines).splitlines()) == 3
    cells = [cell for cell in _split_row(lines[2]) if cell]
    assert len(cells) == 3
    assert (cells[0].strip(), cells[2].strip()) == ("left", "right")


@given(st.one_of(st.text(), _MARKUP))
def test_a_cell_does_not_change_when_it_is_escaped_again(text: str) -> None:
    assert table_cell(table_cell(text)) == table_cell(text)


def test_cells_for_missing_and_zero_values() -> None:
    assert [table_cell(value) for value in (None, "", "  ", 0, "x")] == ["-", "-", "-", "0", "x"]
    assert code_cell("struct<a: int>") == "`struct<a: int>`"
    assert code_cell(None) == "-"


@given(
    st.text(st.characters(exclude_categories=["Cs"]), max_size=30).filter(
        # These start a URL with a host, so they are not relative paths.
        lambda name: "://" not in name and not name.startswith("//")
    )
)
@example("données é 100%.parquet")
@example("a b (1).tif")
@example("les bâtiments #2 100%.parquet")
@example("what?.csv")
@example("cafe\u0301.tif")
def test_a_relative_href_is_encoded_once_and_decodes_to_the_same_path(name: str) -> None:
    encoded = encode_href(name)

    assert encoded.isascii()
    assert not set(encoded) & set(' ()<>|\\"')
    assert encode_href(encoded) == encoded
    if not re.search(r"%[0-9A-Fa-f]{2}", name):
        # A reader that parses the link as a URL must still get the whole name.
        parsed = urlsplit(encoded)
        assert unquote(parsed.path) == name
        assert (parsed.scheme, parsed.query, parsed.fragment) == ("", "", "")


def test_an_existing_escape_is_preserved() -> None:
    assert encode_href("a%20b c%.tif") == "a%20b%20c%25.tif"


def test_the_host_of_a_url_is_not_encoded() -> None:
    url = encode_href("https://user@host:8080/a b/é.tif?x=1:2#p")

    assert urlsplit(url).netloc == "user@host:8080"
    assert url == "https://user@host:8080/a%20b/%C3%A9.tif?x=1:2#p"


@pytest.mark.parametrize(
    ("href", "expected"),
    [
        ("./a.tif", "https://h.org/c/d/a.tif"),
        ("../data/a b.tif", "https://h.org/c/data/a%20b.tif"),
        ("12:30.tif", "https://h.org/c/d/12%3A30.tif"),
        ("https://other.org/x.tif", "https://other.org/x.tif"),
    ],
)
def test_join_url_resolves_against_the_directory(href: str, expected: str) -> None:
    assert join_url("https://h.org/c/d", href) == expected
    assert join_url("https://h.org/c/d/", href) == expected


def test_link_text_cannot_close_the_link() -> None:
    assert link("A [draft]\nmap", "x (1)/README.md") == (
        r"[A \[draft\] map](x%20%281%29/README.md)"
    )


def test_a_backslash_in_link_text_does_not_escape_the_bracket() -> None:
    assert link("C:\\data\\", "a") == r"[C:\\data\\](a)"
    assert link("a\\]b", "a") == r"[a\\\]b](a)"


def test_tidy_collapses_blank_lines_outside_code() -> None:
    text = "\n\n  \nfirst\n\n\n \nsecond\n```\na\n\n\nb\n```\n\n\n"

    assert tidy(text) == "first\n\nsecond\n```\na\n\n\nb\n```"


@given(st.one_of(st.text(), _MARKUP))
def test_tidy_is_idempotent(text: str) -> None:
    assert tidy(tidy(text)) == tidy(text)


def test_summary_is_plain_text() -> None:
    text = "# Title\n\nA **bold** and *thin* [map](x.md) of `snake_case_id`.\n- 2 * 3 * 4\n<br>end"

    assert summarize(text, 200) == "Title A bold and thin map of snake_case_id. 2 * 3 * 4 end"


@given(st.lists(st.text("abcdé", min_size=1, max_size=9), min_size=1, max_size=40))
def test_a_summary_ends_at_a_word_boundary(words: list[str]) -> None:
    summary = summarize(" ".join(words), 40)

    assert len(summary) <= 40
    kept = summary.removesuffix("...").split()
    assert kept == words[: len(kept)]
    assert summary.endswith("...") is (len(" ".join(words)) > 40)
