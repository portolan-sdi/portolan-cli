"""Decide which side of a published document is newer, from a record of the last remote state."""

from __future__ import annotations

import hashlib
import json
import posixpath
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from portolan_core.json_io import write_json_atomic, write_text_atomic

if TYPE_CHECKING:
    from collections.abc import Mapping

Side = Literal["same", "local", "remote", "both", "unknown"]

#: Holds one record per remote. Its .gitignore keeps the records out of a git-backed catalog.
RECORD_DIR = Path(".portolan") / "remotes"
_ROOT_CATALOG = "catalog.json"


def changed_side(local: str, remote: str, seen: str | None) -> Side:
    """Compare two digests with the one that this checkout last saw on the remote."""
    if local == remote:
        return "same"
    if seen is None:
        return "unknown"
    if remote == seen:
        return "local"
    return "remote" if local == seen else "both"


class RemoteRecord:
    """The digest of each document as this checkout last read it from, or wrote it to, a remote."""

    def __init__(self, catalog_root: Path, remote_url: str) -> None:
        name = hashlib.sha256(remote_url.rstrip("/").encode()).hexdigest()[:16]
        self._path = catalog_root / RECORD_DIR / f"{name}.json"
        self._url = remote_url.rstrip("/")
        self._documents = self._read()

    def _read(self) -> dict[str, str]:
        try:
            documents = json.loads(self._path.read_text(encoding="utf-8"))["documents"]
            return {str(rel): str(digest) for rel, digest in documents.items()}
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            # Without a record, push and pull cannot tell the sides apart, and they say so.
            return {}

    def get(self, rel: str) -> str | None:
        """Return the recorded digest of a document, or None."""
        return self._documents.get(rel)

    def save(self, digests: Mapping[str, str]) -> None:
        """Add ``digests`` to the record. Another collection of the same push can write it too."""
        merged = {**self._read(), **digests}
        if merged == self._documents and self._path.exists():
            return
        self._documents = merged
        self._path.parent.mkdir(parents=True, exist_ok=True)
        write_text_atomic(self._path.parent / ".gitignore", "*\n")
        write_json_atomic(self._path, {"remote": self._url, "documents": merged})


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


def add_child_links(document: bytes, other: bytes) -> bytes:
    """Add each child link of the catalog.json ``other`` that ``document`` lacks."""
    data = json.loads(document)
    links: list[dict[str, Any]] = data.setdefault("links", [])
    hrefs = {
        posixpath.normpath(str(link.get("href"))) for link in links if link.get("rel") == "child"
    }
    added = 0
    for link in json.loads(other).get("links", []):
        href = posixpath.normpath(str(link.get("href")))
        if link.get("rel") == "child" and href not in hrefs:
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
