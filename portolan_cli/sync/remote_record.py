"""Decide which side of a published document is newer, from a record of the last remote state."""

from __future__ import annotations

import hashlib
import inspect
import json
import posixpath
import re
from contextlib import nullcontext
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, ParamSpec, TypeVar
from urllib.parse import unquote_plus, urlsplit, urlunsplit

from portolan_cli.catalog import intermediate_catalog_ids
from portolan_cli.extract.redacted_logging import redact_for_url, redacted_logs
from portolan_cli.sync.upload import _redact_endpoint
from portolan_cli.utils import CREDENTIAL_QUERY_PARAMS
from portolan_core.errors import PortolanError
from portolan_core.json_io import write_json_atomic, write_text_atomic
from portolan_core.stac_links import _published_path, is_relative_asset_href

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Iterable, Mapping
    from contextlib import AbstractContextManager

    from portolan_cli.sync.report import Report

Side = Literal["same", "local", "remote", "both", "unknown"]

#: Holds one record per remote.
RECORD_DIR = Path(".portolan") / "remotes"
#: Where a pull keeps each local document that a remote one replaced, in a directory per pull.
REPLACED_DIR = Path(".portolan") / "replaced"
#: Where it puts the remote copy when the local document stays. Each copy is an open conflict.
INCOMING_DIR = Path(".portolan") / "incoming"
_ROOT_CATALOG = "catalog.json"


def make_local_dir(path: Path) -> None:
    """Create a directory for local state. Its .gitignore keeps it out of a git-backed catalog."""
    path.mkdir(parents=True, exist_ok=True)
    write_text_atomic(path / ".gitignore", "*\n")


def open_conflicts(catalog_root: Path) -> list[dict[str, str]]:
    """Return each document that has an unmerged remote copy. Deleting the copy closes it."""
    copies = sorted((catalog_root / INCOMING_DIR).glob("*/**/*"))
    return [
        {
            "file": path.relative_to(catalog_root / INCOMING_DIR).as_posix().split("/", 1)[1],
            "remote_copy": path.relative_to(catalog_root).as_posix(),
        }
        for path in copies
        if path.is_file()
    ]


def list_conflicts(conflicts: list[dict[str, str]]) -> str:
    """Give the local file and the remote copy of each open conflict."""
    return ", ".join(f"{c['file']} (remote copy: {c['remote_copy']})" for c in conflicts)


def changed_side(local: str, remote: str, seen: str | None) -> Side:
    """Compare two digests with the one that this checkout last saw on the remote."""
    if local == remote:
        return "same"
    if seen is None:
        return "unknown"
    if remote == seen:
        return "local"
    return "remote" if local == seen else "both"


def safe_remote_url(remote_url: str) -> str:
    """Remove HTTP credentials while retaining literal object-store paths."""
    if remote_url.casefold().startswith(("http://", "https://")):
        try:
            parts = urlsplit(remote_url)
        except ValueError:
            return "(invalid HTTP URL)"
        query = "&".join(
            redact_for_url(part, unquote_plus(part.partition("=")[2]))
            for part in parts.query.split("&")
            if unquote_plus(part.partition("=")[0]).casefold()
            not in CREDENTIAL_QUERY_PARAMS | {"user", "username"}
        )
        return urlunsplit(
            parts._replace(
                netloc=parts.netloc.rsplit("@", 1)[-1],
                path=parts.path.rstrip("/"),
                query=query,
                fragment="",
            )
        )
    return remote_url.rstrip("/")


_HTTP_URL = re.compile(r"https?://[^\s<>\"'`]+", re.IGNORECASE)


def safe_remote_message(remote_url: str, message: str) -> str:
    """Format HTTP URLs embedded in diagnostics without changing object-store keys."""
    if remote_url.casefold().startswith(("http://", "https://")):
        message = message.replace(remote_url, safe_remote_url(remote_url))
        message = _HTTP_URL.sub(lambda match: safe_remote_url(match.group()), message)
        return redact_for_url(message, remote_url)
    return message


def safe_remote_report(remote_url: str, report: Report) -> Report:
    """Keep HTTP credentials out of a library caller's progress callback."""
    if not remote_url.casefold().startswith(("http://", "https://")):
        return report
    return lambda level, message: report(level, safe_remote_message(remote_url, message))


def safe_remote_logs(remote_url: str) -> AbstractContextManager[None]:
    """Keep HTTP credentials out of SDK and transport logs during a request."""
    if remote_url.casefold().startswith(("http://", "https://")):
        return redacted_logs(remote_url)
    return nullcontext()


def safe_remote_exception(remote_url: str, error: Exception) -> Exception:
    """Sanitize a transport exception while keeping its typed diagnostic."""
    message = safe_remote_message(remote_url, str(error))
    if message == str(error):
        return error
    if isinstance(error, PortolanError):
        error.message = safe_remote_message(remote_url, error.message)
        for key, value in error.context.items():
            if isinstance(value, str):
                clean = safe_remote_message(remote_url, value)
                error.context[key] = clean
                setattr(error, key, clean)
    error.args = (message,)
    return error if str(error) == message else ValueError(message)


_P = ParamSpec("_P")
_T = TypeVar("_T")


def safe_remote_async(
    url_parameter: str,
) -> Callable[[Callable[_P, Coroutine[Any, Any, _T]]], Callable[_P, Coroutine[Any, Any, _T]]]:
    """Redact logs and exceptions throughout an asynchronous remote API call."""

    def decorate(
        function: Callable[_P, Coroutine[Any, Any, _T]],
    ) -> Callable[_P, Coroutine[Any, Any, _T]]:
        signature = inspect.signature(function)

        @wraps(function)
        async def call(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            remote = signature.bind(*args, **kwargs).arguments[url_parameter]
            with safe_remote_logs(remote):
                try:
                    return await function(*args, **kwargs)
                except Exception as error:
                    clean = safe_remote_exception(remote, error)
                    if clean is error and not remote.casefold().startswith(("http://", "https://")):
                        raise
                    raise clean from None

        return call

    return decorate


class RemoteRecord:
    """The digest of each document as this checkout last read it from, or wrote it to, a remote."""

    def __init__(self, catalog_root: Path, remote_url: str, server: str = "") -> None:
        """Open the record of a URL on ``server``. Two servers can hold the same bucket name."""
        self._remote = " ".join(
            filter(None, [safe_remote_url(remote_url), _redact_endpoint(server)])
        )
        name = hashlib.sha256(self._remote.encode()).hexdigest()[:16]
        self._root = catalog_root
        self._path = catalog_root / RECORD_DIR / f"{name}.json"
        self._documents, self._sent = self._read()

    def _read(self) -> tuple[dict[str, str], dict[str, list[str]]]:
        try:
            held = json.loads(self._path.read_text(encoding="utf-8"))
            documents = {str(rel): str(digest) for rel, digest in held["documents"].items()}
            sent = {str(rel): [str(d) for d in some] for rel, some in held.get("sent", {}).items()}
            return documents, sent
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            # Without a record, push and pull cannot tell the sides apart, and they say so.
            return {}, {}

    def get(self, rel: str, remote: str | None = None) -> str | None:
        """Return the recorded digest. ``remote`` counts too when a stopped push sent it."""
        return remote if remote in self._sent.get(rel, []) else self._documents.get(rel)

    def begin(self, digests: Mapping[str, str]) -> None:
        """Note the documents that a push is about to send, in case it stops before the end."""
        documents, sent = self._read()
        for rel, digest in digests.items():
            sent[rel] = sorted({*sent.get(rel, []), digest})
        self._write(documents, sent)

    def save(self, digests: Mapping[str, str]) -> None:
        """Add ``digests`` to the record. Another collection of the same push can write it too."""
        documents, sent = self._read()
        documents.update(digests)
        self._write(documents, {rel: some for rel, some in sent.items() if rel not in digests})

    def incoming(self, pull_id: str) -> Path:
        """Return where one pull puts the copies of this remote."""
        return self._root / INCOMING_DIR / f"{pull_id}-{self._path.stem}"

    def settle(self, rels: Iterable[str]) -> None:
        """Move the copies of this remote for ``rels`` away, after ``--force`` chose a side."""
        chosen = set(rels)
        for conflict in open_conflicts(self._root):
            directory = Path(conflict["remote_copy"]).parts[len(INCOMING_DIR.parts)]
            if conflict["file"] in chosen and directory.endswith(f"-{self._path.stem}"):
                make_local_dir(self._root / REPLACED_DIR)
                copy = self._root / conflict["remote_copy"]
                kept = self._root / REPLACED_DIR / copy.relative_to(self._root / INCOMING_DIR)
                kept.parent.mkdir(parents=True, exist_ok=True)
                copy.replace(kept)

    def _write(self, documents: dict[str, str], sent: dict[str, list[str]]) -> None:
        if (documents, sent) == self._read() and self._path.exists():
            return
        self._documents, self._sent = documents, sent
        make_local_dir(self._path.parent)
        content = {"remote": self._remote, "documents": documents, "sent": sent}
        write_json_atomic(self._path, content)


def document_digest(rel: str, content: bytes) -> str:
    """Return the digest that decides whether a document changed.

    The root catalog.json counts without its child links, because push merges those.
    """
    if rel == _ROOT_CATALOG:
        try:
            document = json.loads(content)
            document["links"] = [x for x in document.get("links", []) if x.get("rel") != "child"]
            content = json.dumps(document, sort_keys=True).encode()
        except (ValueError, TypeError, AttributeError):
            pass
    return hashlib.sha256(content).hexdigest()


def _child_href(link: dict[str, Any]) -> str | None:
    """Compare local child paths as published, preserving other href spellings."""
    if link.get("rel") != "child":
        return None
    href = str(link.get("href"))
    local = _published_path("", href) if is_relative_asset_href(href) else None
    return local if local is not None else posixpath.normpath(href)


def add_child_links(document: bytes, other: bytes) -> bytes:
    """Add each child link of the catalog.json ``other`` that ``document`` lacks."""
    data = json.loads(document)
    links: list[dict[str, Any]] = data.setdefault("links", [])
    hrefs = {href for link in links if (href := _child_href(link)) is not None}
    added = 0
    for link in json.loads(other).get("links", []):
        href = _child_href(link)
        if href is not None and href not in hrefs:
            hrefs.add(href)
            links.append(link)
            added += 1
    return json.dumps(data, indent=2).encode("utf-8") if added else document


def with_child_links_of(document: bytes, other: bytes) -> bytes:
    """Return the catalog.json ``document`` with exactly the child links of ``other``."""
    data = json.loads(document)
    data["links"] = [link for link in data.get("links", []) if link.get("rel") != "child"]
    return add_child_links(json.dumps(data, indent=2).encode("utf-8"), other)


def merge_root_catalog(local: bytes, remote: bytes, seen: str | None) -> bytes:
    """Return the root catalog.json to publish: the newer document with the child links of both."""
    sides = (document_digest(_ROOT_CATALOG, local), document_digest(_ROOT_CATALOG, remote))
    if changed_side(*sides, seen) == "remote":
        return add_child_links(remote, local)
    return add_child_links(local, remote)


def without_dead_links(local: bytes, remote: bytes, collection: str) -> bytes:
    """Drop the child links that a push of one ``collection`` must not add to the remote."""
    data = json.loads(local)
    links = data.get("links", [])
    allowed = {
        None,
        *(_child_href(link) for link in json.loads(remote).get("links", [])),
        f"{collection}/collection.json",
        *(f"{ancestor}/catalog.json" for ancestor in intermediate_catalog_ids(collection)),
    }
    data["links"] = [link for link in links if _child_href(link) in allowed]
    return local if data["links"] == links else json.dumps(data, indent=2).encode("utf-8")


def merge_root_index(local: bytes, remote: bytes) -> bytes:
    """Return the root versions.json to publish: the newer entry of each collection."""

    def summary(entry: dict[str, Any]) -> dict[str, Any]:
        return {key: value for key, value in entry.items() if key != "updated"}

    ours, theirs = json.loads(local), json.loads(remote)
    entries: dict[str, Any] = theirs.get("collections") or {}
    newer = {
        name: entry
        for name, entry in (ours.get("collections") or {}).items()
        if name not in entries
        or (
            summary(entry) != summary(entries[name])
            and str(entry.get("updated")) > str(entries[name].get("updated"))
        )
    }
    if not newer:
        return remote
    return json.dumps({**ours, "collections": {**entries, **newer}}, indent=2).encode("utf-8")
