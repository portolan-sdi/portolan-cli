"""Properties of ``redact_credentials`` over generated URLs inside generated text."""

from __future__ import annotations

import re
from typing import NamedTuple
from urllib.parse import quote

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from portolan_cli.utils import redact_credentials

pytestmark = pytest.mark.unit

# Printable characters: no control character and no surrogate.
PRINTABLE = st.characters(exclude_categories=("Cc", "Cs"))
# RFC 3986 userinfo keeps sub-delims literal. A password also keeps ":".
SUB_DELIMS = "!$&'()*+,;="
QUOTES = "'\"`"
# RFC 3986 allows no "@" in a host. A second "@" makes a new userinfo on each pass.
TWO_AT = re.compile(r"://[^\s/?#<>]*@[^\s/?#<>]*@")
# Credential characters, with the marks that end a URL or a userinfo drawn often.
SECRET = st.one_of(st.sampled_from(QUOTES + "@:,/% "), PRINTABLE)


class Case(NamedTuple):
    """A text, its user and password as the URL spells them, the quote mark, and the clean text."""

    text: str
    user: str
    password: str | None
    mark: str
    clean: str


@st.composite
def credentials(draw: st.DrawFn) -> Case:
    """A text with one http(s) URL that holds a user and an optional password."""
    minimal = draw(st.booleans())
    user = quote(draw(st.text(SECRET, min_size=1, max_size=8)), safe=SUB_DELIMS * minimal)
    secret = draw(st.one_of(st.none(), st.text(SECRET, min_size=1, max_size=8)))
    password = None if secret is None else quote(secret, safe=(SUB_DELIMS + ":") * minimal)
    userinfo = user if password is None else f"{user}:{password}"
    scheme = draw(st.sampled_from(["http://", "https://", "HTTPS://"]))
    rest = "example.org" + draw(st.sampled_from(["", "/", "/a/b.json", ":8080/x?y=1"]))
    mark = draw(st.sampled_from(["", *QUOTES]))
    before, after = draw(st.text(PRINTABLE, max_size=12)), draw(st.text(PRINTABLE, max_size=12))
    text = f"{before}{mark}{scheme}{userinfo}@{rest}{mark}{after}"
    clean = f"{before}{mark}{scheme}{rest}{mark}{after}"
    return Case(text, user, password, mark, clean)


def _documented_limit(case: Case) -> bool:
    """A username-only credential that holds the quote before the URL, then a comma."""
    _, found, rest = case.user.partition(case.mark) if case.mark else ("", "", "")
    return case.password is None and bool(found) and rest.startswith(",")


@given(case=credentials())
def test_the_output_never_holds_the_credential(case: Case) -> None:
    """The password, or a username-only credential, is gone from the output.

    The output is a fixed point when the authority holds one "@". The one documented limit is left out.
    """
    secret = case.user if case.password is None else case.password
    # The secret must not occur in the text that holds no credential.
    assume(secret not in case.clean and secret not in redact_credentials(case.clean))
    assume(not _documented_limit(case))
    out = redact_credentials(case.text)
    assert secret not in out
    if not TWO_AT.search(case.text):
        assert redact_credentials(out) == out


@given(text=st.text(PRINTABLE, max_size=200))
def test_redaction_is_idempotent(text: str) -> None:
    """A second redaction changes nothing when no authority holds two "@"."""
    assume(not TWO_AT.search(text))
    once = redact_credentials(text)
    assert redact_credentials(once) == once


@given(text=st.text(st.characters(exclude_categories=("Cc", "Cs"), exclude_characters="?&;")))
def test_text_without_a_url_or_a_query_does_not_change(text: str) -> None:
    """Text with no ``://``, ``?``, ``&``, or ``;`` holds no credential to redact."""
    assume("://" not in text)
    assert redact_credentials(text) == text
