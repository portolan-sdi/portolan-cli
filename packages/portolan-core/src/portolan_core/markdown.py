"""Markdown text, table, and link rules for the generated guides."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING
from urllib.parse import quote, urljoin

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

#: What a table shows for a value that STAC does not record.
ABSENT = "-"

_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.\-]*://[^/?#]*")
_STRAY_PERCENT = re.compile(r"%(?![0-9A-Fa-f]{2})")
_LINE_BREAKS = re.compile(r"\s*(?:\r\n|[\n\r\v\f\x1c-\x1e\x85\u2028\u2029])\s*")
_PIPE = re.compile(r"(\\*)\|")
_FENCE = re.compile(r"\s{0,3}(`{3,}|~{3,})")

# Applied in order. Each one drops the markup and keeps the words.
_PLAIN: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^\s{0,3}(?:`{3,}|~{3,}).*$", re.MULTILINE), ""),
    (re.compile(r"!\[([^\]]*)\]\([^)]*\)"), r"\1"),
    (re.compile(r"\[([^\]]*)\]\([^)]*\)"), r"\1"),
    (re.compile(r"</?[A-Za-z][^<>]*>"), ""),
    (re.compile(r"^\s{0,3}(?:#{1,6}|>|[-*+])\s+", re.MULTILINE), ""),
    (re.compile(r"\*\*|__(?=\S)|(?<=\S)__|`"), ""),
    (re.compile(r"(?<![\w*])\*(?=\S)([^*\n]*\S)\*(?![\w*])"), r"\1"),
)


def is_url(href: str) -> bool:
    """True for an href with a scheme and an authority, such as ``https://host/x``."""
    return _SCHEME.match(href) is not None


def encode_href(href: str) -> str:
    """Percent-encode an href once. An escape that is already there stays as it is."""
    authority = _SCHEME.match(href)
    prefix = authority.group() if authority else ""
    # In a relative href these belong to the file name: a scheme, a query, or a fragment is a URL's.
    safe = "/%[]@!$&'*+,;=~" + (":?#" if authority else "")
    return prefix + quote(_STRAY_PERCENT.sub("%25", href[len(prefix) :]), safe=safe)


def join_url(base: str | None, href: str) -> str:
    """Resolve an href against the directory URL ``base``, or encode it when there is none."""
    encoded = encode_href(href)
    return encoded if base is None else urljoin(f"{base.rstrip('/')}/", encoded)


def link(text: object, href: str) -> str:
    """Return a Markdown link whose text cannot close the brackets."""
    label = re.sub(r"([\\\[\]])", r"\\\1", " ".join(str(text).split()))
    return f"[{label}]({encode_href(href)})"


def table_cell(value: object) -> str:
    """Return ``value`` as one table cell: no line break and no bare pipe."""
    text = _LINE_BREAKS.sub("<br>", str(value if value is not None else "").strip())
    # An odd run of backslashes escapes the pipe that follows it.
    text = _PIPE.sub(lambda m: m[0] if len(m[1]) % 2 else f"{m[1]}\\|", text)
    return text or ABSENT


def code_cell(value: object) -> str:
    """Return a table cell in code format, so ``struct<a: int>`` does not read as HTML."""
    text = table_cell(value)
    return text if text == ABSENT or "`" in text else f"`{text}`"


def table(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> list[str]:
    """Return the lines of a table from cells that ``table_cell`` or ``link`` made."""
    rule = "|".join("-" * max(len(header) + 2, 6) for header in headers)
    return [
        f"| {' | '.join(headers)} |",
        f"|{rule}|",
        *(f"| {' | '.join(row)} |" for row in rows),
    ]


def tidy(text: object) -> str:
    """Drop leading and trailing blank lines, and collapse runs of them outside code."""
    lines: list[str] = []
    fence = ""
    for line in str(text).strip("\r\n").splitlines():
        mark = _FENCE.match(line)
        if mark and not fence:
            fence = mark[1]
        elif mark and mark[1].startswith(fence):
            fence = ""
        if fence or line.strip():
            lines.append(line)
        elif lines and lines[-1].strip():
            lines.append("")
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines)


def summarize(text: str, limit: int) -> str:
    """Return ``text`` as plain words on one line, cut at a word boundary."""
    for pattern, replacement in _PLAIN:
        text = pattern.sub(replacement, text)
    words = " ".join(text.split())
    if len(words) <= limit:
        return words
    head = words[: limit - 3]
    if not words[limit - 3].isspace() and " " in head:
        head = head[: head.rindex(" ")]
    return f"{head.rstrip()}..."
