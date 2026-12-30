"""Keep the credentials of a running extraction out of each log record, for any handler."""

from __future__ import annotations

import logging
import re
import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qsl, unquote, urlsplit

from portolan_cli.utils import CREDENTIAL_QUERY_PARAMS

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

_lock = threading.Lock()
# The credentials of each running extraction. The list is replaced, never changed in place.
_active: list[frozenset[str]] = []
# The factory to restore, and the one that is installed.
_installed: tuple[Callable[..., logging.LogRecord], Callable[..., logging.LogRecord]] | None = None

# A shorter credential is also a part of ordinary words and numbers.
_MIN_LENGTH = 4
# The start of a value that a client cut with "...". The limit keeps a long text at linear time.
_CUT_VALUE = re.compile(r"(?<=[=:DA])([^=:&\s]{3,200})(?=\.\.\.)", re.IGNORECASE)


def _credentials(url: str) -> set[str]:
    """Return each credential in ``url``, also in a URL that a parameter holds."""
    try:
        parsed = urlsplit(url)
        logins = (parsed.password, parsed.username)
    except ValueError:
        return set()
    found = {unquote(login) for login in logins if login}
    if not parsed.query and (decoded := unquote(url)) != url:
        found |= _credentials(decoded)
    for name, value in [*parse_qsl(parsed.query), *parse_qsl(parsed.fragment)]:
        if name.lower() in CREDENTIAL_QUERY_PARAMS | {"user", "username"}:
            # "+" is a space in a query, but a client can also send it as "+".
            found |= {value, value.replace(" ", "+")}
        else:
            found |= _credentials(value)
    return found


def _pattern(credential: str) -> str:
    """Return a pattern for ``credential``, as it is or percent-encoded one or more times."""
    pattern = "".join(
        f"(?:{re.escape(character)}|"
        + "".join(f"(?i:%(?:25)*{byte:02x})" for byte in character.encode())
        + ")"
        for character in credential
    )
    if len(credential) >= _MIN_LENGTH:
        return pattern
    after = r"(?:(?<==)|(?<=%3[Dd])|(?<=253[Dd]))"
    return rf"{after}{pattern}(?![0-9A-Za-z])|{pattern}(?=@|%(?:25)*40)"


def _mask(text: str, credentials: frozenset[str]) -> str:
    """Return ``text`` with ``***`` in place of each credential, and nothing else changed."""

    def cut(match: re.Match[str]) -> str:
        start = unquote(re.sub(r"%[0-9A-Fa-f]?$", "", match.group()))
        found = any(item.startswith(start) for item in credentials if len(item) >= _MIN_LENGTH)
        return "***" if found else match.group()

    for credential in sorted(credentials, key=len, reverse=True):
        text = re.sub(_pattern(credential), "***", text)
    return _CUT_VALUE.sub(cut, text) if "..." in text else text


def _redact(record: logging.LogRecord) -> None:
    """Mask the credentials of the running extractions in ``record``, and its traceback."""
    credentials = frozenset().union(*_active)
    if not credentials:
        return
    try:
        message = record.getMessage()
        trace = logging.Formatter().formatException(record.exc_info) if record.exc_info else ""
    except Exception:  # The handler reports a bad format string, as it does with no extraction.
        return
    if (clean := _mask(message, credentials)) != message:
        record.msg, record.args = clean, None
    if (clean := _mask(trace, credentials)) != trace:
        # A formatter prints this text when the record has no exception object.
        record.exc_info, record.exc_text = None, clean


def _redacting(previous: Callable[..., logging.LogRecord]) -> Callable[..., logging.LogRecord]:
    def make(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = previous(*args, **kwargs)
        _redact(record)
        return record

    return make


@contextmanager
def _hidden(credentials: frozenset[str]) -> Iterator[None]:
    global _active, _installed  # noqa: PLW0603 - the log record factory is process-wide too
    with _lock:
        if _installed is None:
            previous = logging.getLogRecordFactory()
            _installed = previous, _redacting(previous)
            logging.setLogRecordFactory(_installed[1])
        _active = [*_active, credentials]
    try:
        yield
    finally:
        with _lock:
            remaining = list(_active)
            remaining.remove(credentials)
            _active = remaining
            if not remaining:
                # Keep a factory that the application set during the extraction.
                if logging.getLogRecordFactory() is _installed[1]:
                    logging.setLogRecordFactory(_installed[0])
                _installed = None


def redact_for_url(text: str, url: str, *credentials: str | None) -> str:
    """Mask the known credentials of one URL in a diagnostic."""
    return _mask(text, frozenset(_credentials(url) | {item for item in credentials if item}))


@contextmanager
def redacted_logs(url: str, *credentials: str | None) -> Iterator[None]:
    """Mask ``credentials`` and those in ``url`` in each log record while the block runs.

    A credential that the server creates in that time, such as a signed redirect, is not masked.
    """
    with _hidden(frozenset(_credentials(url) | {item for item in credentials if item})):
        yield


@contextmanager
def still_redacted_logs() -> Iterator[None]:
    """Keep the masking of now for a worker thread that can outlive its extraction."""
    with _hidden(frozenset().union(*_active)):
        yield
