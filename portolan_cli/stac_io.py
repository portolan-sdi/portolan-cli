"""Local STAC I/O and extraction destination containment."""

from __future__ import annotations

import os
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse
from urllib.request import url2pathname

import pystac
from pystac.stac_io import DefaultStacIO
from pystac.utils import make_absolute_href, safe_urlparse

from portolan_cli.input_hardening import (
    InputValidationError,
    relative_write_path,
    validate_stac_path,
    validate_write_path,
)
from portolan_cli.utils import LOCAL_STAC_LINK_RELS, local_stac_href
from portolan_core.stac_links import iter_links

if TYPE_CHECKING:
    from collections.abc import Iterator
    from urllib.parse import ParseResult


_extraction_root: ContextVar[Path | None] = ContextVar("extraction_root", default=None)


@contextmanager
def extraction_stac_io(root: Path) -> Iterator[None]:
    """Constrain the PySTAC reader and writer for this extraction's add."""
    token = _extraction_root.set(root.resolve())
    try:
        yield
    finally:
        _extraction_root.reset(token)


def _parse_href(href: str) -> ParseResult:
    try:
        uri = urlparse(href)
        return uri if uri.scheme == "file" else safe_urlparse(href)
    except ValueError as error:
        raise InputValidationError("Malformed STAC URI") from error


def _extension_object_links(document: dict[str, Any]) -> list[str]:
    """Get PySTAC's applicable object relations without parsing link destinations."""
    object_type = document.get("type")
    if not document.get("stac_extensions") or not isinstance(object_type, str):
        return []
    classes: dict[str, type[pystac.STACObject]] = {
        "Catalog": pystac.Catalog,
        "Collection": pystac.Collection,
        "Feature": pystac.Item,
    }
    object_class = classes.get(object_type)
    if object_class is None:
        return []
    try:
        obj = object_class.from_dict({**document, "links": []})
    except (KeyError, TypeError, ValueError, pystac.STACError, pystac.STACTypeError):
        return []
    return list(pystac.EXTENSION_HOOKS.get_extended_object_links(obj))


class LocalStacIO(DefaultStacIO):
    """Resolve local STAC links and guard actual extraction reads and writes."""

    def __init__(self, root: Path | None = None) -> None:
        super().__init__()
        self._root = root if root is not None else _extraction_root.get()

    def local_path(self, href: str) -> Path | None:
        """Return the filesystem path PySTAC opens, validating it in extraction."""
        parsed = _parse_href(href)
        if parsed.scheme not in ("", "file"):
            return None
        if parsed.scheme == "file":
            if parsed.netloc.lower() not in ("", "localhost"):
                raise InputValidationError("Unsupported file URI authority")
            try:
                decoded = url2pathname(parsed.path)
            except (OSError, ValueError, IndexError) as error:
                raise InputValidationError("Malformed STAC file URI") from error
            if "\x00" in decoded:
                raise InputValidationError("Malformed STAC file URI")
            path = Path(decoded)
        else:
            path = Path(parsed.path)
        if self._root is not None:
            if parsed.scheme == "":
                validate_stac_path(Path(href))
            elif "#" in href or "?" in href or parsed.params:
                raise InputValidationError(f"STAC link '{href}' contains a URL delimiter")
            relative = relative_write_path(self._root, path)
            validate_write_path(self._root, relative, directory=False)
            path = self._root / relative
            validate_stac_path(path)
        return path

    def read_text_from_href(self, href: str) -> str:
        path = self.local_path(href)
        return (
            path.read_text(encoding="utf-8")
            if path is not None
            else super().read_text_from_href(href)
        )

    def write_text_to_href(self, href: str, txt: str) -> None:
        path = self.local_path(href)
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(txt, encoding="utf-8")
        elif self._root is not None:
            raise InputValidationError("Cannot save remote STAC document during extraction")
        else:
            super().write_text_to_href(href, txt)

    def read_json(self, source: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
        document = super().read_json(source, *args, **kwargs)
        source_href = os.fspath(source)
        path = self.local_path(source_href)
        if path is None or not isinstance(document, dict):
            return document
        base = path.parent
        uri_source = _parse_href(source_href).scheme == "file"
        rels = (
            (*LOCAL_STAC_LINK_RELS, *_extension_object_links(document))
            if self._root is not None
            else LOCAL_STAC_LINK_RELS
        )
        for link, href, path in iter_links(document, base, rels):
            parsed = _parse_href(href)
            if parsed.scheme == "file":
                target = self.local_path(href)
                if target is not None:
                    link["href"] = (
                        str(target) if self._root is not None else target.absolute().as_uri()
                    )
                continue
            resolved_href = local_stac_href(base, href, path)
            if self._root is not None:
                # Check the literal href before PySTAC normalizes its path.
                if _parse_href(resolved_href).scheme == "":
                    validate_stac_path(Path(resolved_href))
                target = self.local_path(
                    make_absolute_href(resolved_href, str(base), start_is_dir=True)
                )
                if target is not None:
                    resolved_href = str(target)
                elif link["rel"] in ("item", "child"):
                    raise InputValidationError("Cannot resolve remote STAC child during extraction")
            elif uri_source and parsed.scheme == "":
                # URI owners need URI-encoded descendants for PySTAC's resolution.
                resolved_href = (base / resolved_href).absolute().as_uri()
            link["href"] = resolved_href
        return document

    def read_stac_object(
        self, source: Any, root: pystac.Catalog | None = None, *args: Any, **kwargs: Any
    ) -> pystac.STACObject:
        obj = super().read_stac_object(source, root, *args, **kwargs)
        if self._root is not None and isinstance(obj, pystac.Catalog) and obj._stac_io is not self:
            obj._stac_io = self
        return obj


def current_extraction_io() -> LocalStacIO | None:
    """Use the bounded reader and writer only within an extraction."""
    root = _extraction_root.get()
    return LocalStacIO(root) if root is not None else None
