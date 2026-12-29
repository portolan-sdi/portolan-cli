"""Shared utility functions.

Small helpers used across multiple modules.
"""

from __future__ import annotations

import posixpath
import re
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

if TYPE_CHECKING:
    from collections.abc import Iterator

_KIB = 1024


def format_size(size_bytes: int) -> str:
    """Format a file size in human-readable format."""
    if size_bytes < _KIB:
        return f"{size_bytes}B"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f}KB"
    if size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f}MB"
    return f"{size_bytes / (1024 * 1024 * 1024):.1f}GB"


def href_root(path: Path) -> str:
    """The root string to hand pystac's ``normalize_hrefs``."""
    return f"{path.resolve()}/"


def relative_href(from_dir: PurePath, to_file: PurePath) -> str:
    r"""The POSIX href from a directory to a STAC file."""
    return posixpath.relpath(
        PurePath(to_file).as_posix(),
        PurePath(from_dir).as_posix(),
    )


LOCAL_STAC_LINK_RELS = ("item", "child", "root", "parent", "collection")


def local_stac_href(base: Path, href: str, decoded: Path) -> str:
    """Return the href PySTAC should use for an existing encoded local target."""
    if "%" in href and "://" not in href and decoded.exists():
        return relative_href(base, decoded)
    return href


def get_dict(data: dict[str, Any], key: str) -> dict[str, Any]:
    """Safely get a dict value, returning empty dict if not a dict."""
    value = data.get(key, {})
    return value if isinstance(value, dict) else {}


def get_list(data: dict[str, Any], key: str) -> list[Any]:
    """Safely get a list value, returning empty list if not a list."""
    value = data.get(key, [])
    return value if isinstance(value, list) else []


#: Query parameter names (lower case) that carry a credential.
CREDENTIAL_QUERY_PARAMS = frozenset(
    {
        "access_token",
        "access-token",
        "api-key",
        "api_key",
        "apikey",
        "auth",
        "authkey",
        "authorization",
        "client_secret",
        "key",
        "password",
        "rapidapi-key",
        "secret",
        "sig",
        "signature",
        "subscription-key",
        "token",
        "x-amz-credential",
        "x-amz-security-token",
        "x-amz-signature",
        "x-goog-signature",
    }
)

# A credential parameter in a text, also with no scheme ("h.example/sql?api_key=K") or in a
# percent-encoded URL ("next=%2Fwfs%3Ftoken%3DK"). XML ends an ampersand with ";".
_CREDENTIAL_VALUE = re.compile(
    r"((?:[?&;]|%(?:25)*(?:3F|26|3B))(?:"
    + "|".join(re.escape(name) for name in sorted(CREDENTIAL_QUERY_PARAMS, key=len, reverse=True))
    # An encoded "&" ends the value only when the "=" has the same encoding.
    + r")(?:=|%(?P<depth>(?:25)*)3D))(?:(?!\]\]>|-->)(?(depth)(?!%(?P=depth)26))[^&\s<>\"'`])+",
    re.IGNORECASE,
)
_URL_IN_TEXT = re.compile(
    r"[A-Za-z][A-Za-z0-9+.-]{0,63}://[^\s<>\"'`]+"
    # The query is optional, so the scan of a path with no query does not start again inside it.
    r"|(?<![^\s(:=])/[^\s<>\"'`?]*(?P<query>\?[^\s<>\"'`]+)?"
)


# A bounded scheme scan and a forward scan of each intervening segment keep the time linear.
_SCHEME = re.compile(r"(['\"`]?)[A-Za-z][A-Za-z0-9+.-]{0,63}://")
_QUERY_CONTEXT = re.compile(r"[?&][^?&=/\s<>\"'`]*=|[\s<>\"'`]")
_AUTHORITY_END = re.compile(r"[/?#\s<>]")
_NESTED_AUTHORITY_END = re.compile(r"[/?#&\s<>]")
# The same in a percent-encoded URL. Each mark has the encoding of the first ":", or is "/".
_ENCODED_USERINFO = re.compile(
    r"(%(?P<depth>(?:25)*)3A(?:/|%(?P=depth)2F){2})"
    r"(?:(?!%(?P=depth)(?:2F|3F|23))[^\s/?#@&<>\"'`])*?%(?P=depth)40",
    re.IGNORECASE,
)


def redact_credentials(text: str) -> str:
    """Return ``text`` with no credential in any URL that it quotes."""
    text = _drop_userinfo(text)
    text = _ENCODED_USERINFO.sub(r"\1", text)
    text = _URL_IN_TEXT.sub(
        lambda match: (
            match.group()
            if match.group().startswith("/") and not match["query"]
            else sanitize_url(match.group())
        ),
        text,
    )
    return _CREDENTIAL_VALUE.sub(r"\1***", text)


# One character of an XML text, as it is or as a numeric reference.
_XML_CHARACTER = re.compile(r"&#(?:\d{1,9}|x[0-9a-f]{1,9});|.", re.IGNORECASE | re.DOTALL)


def mask_credentials(text: str) -> str:
    """Remove each credential in place, so an XML text or a CDATA section stays well-formed."""
    characters = _XML_CHARACTER.findall(text)
    # A bracket ends the value of a parameter, but not a login.
    for pattern, mask, inner in (
        (None, "", "<>"),
        (_ENCODED_USERINFO, "", "<>"),
        (_CREDENTIAL_VALUE, "***", ""),
    ):
        # One character for each entry, so a position in ``plain`` is a position in the list.
        plain = "".join(_read_reference(character, inner) for character in characters)
        # Building a new list keeps the time linear. Each replacement in place moves the rest.
        spans = (
            _userinfo_ranges(plain)
            if pattern is None
            else ((match.end(1), match.end()) for match in pattern.finditer(plain))
        )
        kept: list[str] = []
        end = 0
        for start, stop in spans:
            kept += characters[end:start]
            kept += mask
            end = stop
        characters = kept + characters[end:]
    return "".join(characters)


def _read_reference(character: str, inner: str) -> str:
    """Return the character of a numeric XML reference, or U+FFFD for one that ends no credential."""
    if len(character) == 1:
        return character
    digits = character[2:-1].lower()
    code = int(digits[1:], 16) if digits.startswith("x") else int(digits)
    ends = code <= ord("~") and chr(code) not in inner
    return chr(code) if ends else "\N{REPLACEMENT CHARACTER}"


def _quoted_end(text: str, quote: str, start: int, stop: int) -> int:
    """Keep a separate email that follows a quoted URL in a list."""
    closing = text.rfind(quote + ",", start, stop)
    if closing < start:
        return stop
    prefix = text[start:closing]
    if "@" not in prefix:
        at = text.rfind("@", closing, stop)
        return closing if at >= closing and ":" not in text[start:at] else stop
    if stop < len(text) and text[stop] in "/?#":
        return stop
    email = text[closing + 2 : stop]
    marks = ("'", '"', "`")
    if email[:1] in marks and email[:1] == email[-1:]:
        email = email[1:-1]
    # A separate email is a complete field, with no dangling quote or URL path.
    if (
        email.count("@") == 1
        and ":" not in email
        and not email.startswith(marks)
        and not email.endswith(marks)
    ):
        return closing
    return stop


def _userinfo_ranges(text: str) -> Iterator[tuple[int, int]]:
    """Find complete logins without scanning across an outer query field delimiter."""
    nested, pos = False, 0
    for scheme in _SCHEME.finditer(text):
        for marker in _QUERY_CONTEXT.finditer(text, pos, scheme.start()):
            nested = marker.group().startswith(("?", "&"))
        pos = scheme.end()
        boundary = (_NESTED_AUTHORITY_END if nested else _AUTHORITY_END).search(text, pos)
        stop = boundary.start() if boundary else len(text)
        if scheme[1] and not nested:
            stop = _quoted_end(text, scheme[1], pos, stop)
        end = text.rfind("@", pos, stop) + 1
        if end > pos:
            yield pos, end
            pos = end


def _drop_userinfo(text: str) -> str:
    """Remove the logins, keeping all other text."""
    kept = []
    end = 0
    for start, stop in _userinfo_ranges(text):
        kept.append(text[end:start])
        end = stop
    return "".join([*kept, text[end:]])


def sanitize_url(text: str) -> str:
    """Return the URL in ``text`` with no userinfo and no credential parameter.

    Punctuation at the end of ``text`` ends the sentence, not the URL.
    """
    url = text.rstrip(".,:;!?)")
    try:
        parsed = urlparse(url)
        changed = parsed.username is not None or parsed.password is not None
    except ValueError:
        return _drop_userinfo(text)
    if changed:
        parsed = parsed._replace(netloc=parsed.netloc.rsplit("@", 1)[1])
    pairs = parse_qsl(parsed.query, keep_blank_values=True)
    kept = [(name, item) for name, item in pairs if name.lower() not in CREDENTIAL_QUERY_PARAMS]
    if len(kept) != len(pairs):
        parsed = parsed._replace(query=urlencode(kept))
        changed = True
    return urlunparse(parsed) + text[len(url) :] if changed else text
