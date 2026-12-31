"""The one walker for a local STAC catalog tree."""

from __future__ import annotations

import errno
import itertools
import json
import logging
import os
import posixpath
import re
import stat
from functools import cache, lru_cache
from os import walk
from os.path import abspath, islink
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import TYPE_CHECKING, Any, TypeGuard
from urllib.parse import quote, unquote, urlparse
from urllib.request import url2pathname

from portolan_core.errors import InvalidStacObjectError, NestedCollectionError

if TYPE_CHECKING:
    from collections.abc import Callable, Hashable, Iterable, Iterator


logger = logging.getLogger(__name__)


# Windows ERROR_CANT_RESOLVE_FILENAME, returned for a symbolic-link loop.
_WIN_CANT_RESOLVE_FILENAME = 1921

_BARE_PERCENT = re.compile("%(?![0-9A-Fa-f]{2})")

#: Link order for a written catalog, collection, or item: the order the links
#: fixer rebuilds (``validation.fixers._rebuild_links``). Other rels follow in
#: their own order. One order for every writer makes the links fixer a no-op on
#: a tree that add wrote, and a repaired item byte-identical to an added one.
_LINK_RANK = {"root": 0, "parent": 1, "collection": 2, "child": 3, "item": 3}


def in_link_order(links: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``links`` in the order the links fixer writes. The sort is stable."""
    return sorted(links, key=lambda link: _LINK_RANK.get(str(link.get("rel")), len(_LINK_RANK)))


def _href_path(href: str) -> str:
    """The href before its query and fragment, with escapes intact."""
    return href.partition("#")[0].partition("?")[0]


def carry_link_fields(
    document: str | PurePosixPath,
    made: Iterable[dict[str, Any]],
    existing: Iterable[object],
    *,
    resolve: Callable[[str], Hashable | None] | None = None,
    preserve_requests: bool = False,
) -> list[dict[str, Any]]:
    """Return each made link with the other fields of the input link with its rel and target.

    ``resolve`` gives an href's target, by default a relative href against ``document``.
    """
    from rashid_core.api import is_absolute_href, resolve_local_href

    def local(href: str) -> Hashable | None:
        return resolve_local_href(document, href)

    target_of = resolve or local
    index: dict[tuple[str, Hashable], dict[str, Any]] = {}
    for link in existing:
        if not isinstance(link, dict):
            continue
        rel, href = link.get("rel"), link.get("href")
        target = target_of(href) if isinstance(href, str) else None
        if isinstance(rel, str) and target is not None:
            index.setdefault((rel, target), link)
    merged = []
    for link in made:
        target = target_of(link["href"])
        old = index.get((link["rel"], target), {}) if target is not None else {}
        fields = {**old, **link}
        old_href = old.get("href")
        if preserve_requests and isinstance(old_href, str) and not is_absolute_href(old_href):
            fields["href"] = link["href"] + old_href[len(_href_path(old_href)) :]
        title = old.get("title")
        if isinstance(title, str) and title.strip():
            fields["title"] = title
        elif "title" not in link:
            fields.pop("title", None)
        merged.append(fields)
    return merged


# The links that walk the catalog tree. Every other relative link of a STAC
# object names a file beside it, such as a style or a logo.
STRUCTURAL_FILE_TYPES = {
    "versions.json": "versions",
    "catalog.json": "Catalog",
    "collection.json": "Collection",
}
TREE_RELS = frozenset({"child", "item", "self", "root", "parent"})
# A catalog or a collection carries these files with or without a link.
SIDE_FILES = ("README.md", "AGENTS.md")
# The GDAL persistent auxiliary metadata (PAM) sidecar, such as x.tif.aux.xml.
# GDAL writes it beside a raster when it computes statistics.
GDAL_PAM_SUFFIX = ".aux.xml"


def validate_stac_document(document: object, expected_type: str) -> dict[str, Any]:
    """Check the JSON shape needed to walk a STAC object and compare its links."""
    if not isinstance(document, dict):
        raise ValueError("STAC document must be a JSON object")
    if document.get("type") != expected_type:
        raise ValueError(f"STAC document must have type {expected_type}")
    links = document.get("links", [])
    if not isinstance(links, list) or any(
        not isinstance(link, dict)
        or not isinstance(link.get("rel"), str)
        or not isinstance(link.get("href"), str)
        for link in links
    ):
        raise ValueError("STAC links must be a list of objects with rel and href strings")
    # Collection assets may contain null placeholders, while item assets must be objects.
    assets = document.get("assets", {})
    if not isinstance(assets, dict) or any(
        not (asset is None and expected_type == "Collection")
        and (not isinstance(asset, dict) or not isinstance(asset.get("href"), str))
        for asset in assets.values()
    ):
        raise ValueError("STAC assets must be an object of assets with href strings")
    return document


def _published_path(base: str, href: object) -> str | None:
    """Return the catalog-relative path that an href names, or None for no file of the catalog.

    The href decodes before the checks, so a percent escape cannot hide a path that escapes.
    """
    if not isinstance(href, str) or not href or "://" in href:
        return None
    decoded = unquote(href)
    if (
        "://" in decoded
        or decoded.startswith("/")
        or "\\" in decoded
        or "\x00" in decoded
        or PureWindowsPath(decoded).drive
    ):
        return None
    path = posixpath.normpath(posixpath.join(base, decoded))
    return None if path == ".." or path.startswith("../") else path


def published_files(
    document: dict[str, Any], document_rel: str, *, in_collection: bool = False
) -> tuple[set[str], set[str]]:
    """Return the files that one STAC object publishes, and the documents below it."""
    files, below = published_files_with_types(document, document_rel, in_collection=in_collection)
    return files, set(below)


def published_files_with_types(
    document: dict[str, Any],
    document_rel: str,
    *,
    in_collection: bool = False,
    catalog_children: bool = False,
) -> tuple[set[str], dict[str, str]]:
    """Return published files and each document's type from the link that leads to it."""
    base = posixpath.dirname(document_rel)
    raw_links, raw_assets = document.get("links"), document.get("assets")
    links = (
        [link for link in raw_links if isinstance(link, dict)]
        if isinstance(raw_links, list)
        else []
    )
    assets = raw_assets.values() if isinstance(raw_assets, dict) else ()
    named = [asset.get("href") for asset in assets if isinstance(asset, dict)]
    named += [link.get("href") for link in links if link.get("rel") not in TREE_RELS]
    below = [link.get("href") for link in links if link.get("rel") == "item"]
    children = [link.get("href") for link in links if link.get("rel") == "child"]

    def resolve(hrefs: list[Any]) -> set[str]:
        paths = (_published_path(base, href) for href in hrefs)
        return {path for path in paths if path is not None}

    files = resolve(named) | {posixpath.join(base, name) for name in SIDE_FILES}
    files |= {f + GDAL_PAM_SUFFIX for f in files if f.lower().endswith((".tif", ".tiff"))}
    # The name of a child counts after the decoding, as in catalog%2ejson.
    grouping = {c: "Catalog" for c in resolve(children) if posixpath.basename(c) == "catalog.json"}
    if catalog_children:
        grouping.update(
            {
                c: "Collection"
                for c in resolve(children)
                if posixpath.basename(c) == "collection.json"
            }
        )
    return files, {
        **(grouping if in_collection or catalog_children else {}),
        **dict.fromkeys(resolve(below), "Feature"),
    }


def published_tree(
    catalog_root: Path,
    documents: Iterable[str],
    *,
    visit_document: Callable[[Path, str], None] | None = None,
) -> set[str]:
    """Return the files named by the local STAC tree, including its structural documents."""
    pending = [
        (
            rel,
            "Collection" if posixpath.basename(rel) == "collection.json" else "Catalog",
            posixpath.basename(rel) == "collection.json",
        )
        for rel in documents
    ]
    files: set[str] = set()
    read: set[str] = set()
    while pending:
        rel, kind, in_collection = pending.pop()
        path = catalog_root / rel
        if rel in read:
            continue
        if visit_document is not None:
            visit_document(path, kind)
        if not path.is_file():
            continue
        read.add(rel)
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(document, dict):
            continue
        named, below = published_files_with_types(document, rel, in_collection=in_collection)
        files |= named
        pending += [(child, below[child], in_collection) for child in sorted(below)]
    return files | read


def resolve_href(base_dir: Path, href: str) -> Path:
    """Resolve a STAC link href against the directory holding the linking object."""
    from rashid_core.api import resolve_local_href

    # The document name is a placeholder. Only its directory, base_dir, matters.
    local = resolve_local_href("_", href)
    if local is not None:
        return base_dir / local
    if "://" not in href and not href.startswith("/"):
        href = unquote(href)
    if href.startswith("./"):
        return base_dir / href[2:]
    if href.startswith("../"):
        return (base_dir / href).resolve()
    return base_dir / href


def file_href(path: str) -> str:
    """The href of a file path: every character that a URL path cannot hold, percent-encoded."""
    href = quote(path, safe="/!$&'()*+,;=:@")
    # A client reads a colon in the first segment as the end of a scheme.
    first, slash, rest = href.partition("/")
    return first.replace(":", "%3A") + slash + rest


def href_file_name(href: str) -> str:
    """The name of the file that an encoded href gives."""
    return unquote(PurePosixPath(_href_path(href)).name)


def _is_colon_name(base_dir: Path, href: str) -> bool:
    """Whether an href that looks like a URI is the bare name of a file."""
    try:
        return ":" in href and "/" not in href and (base_dir / href).is_file()
    except (OSError, ValueError):
        return False


@lru_cache(maxsize=8)
def _files_of_versions(path: Path, _stamp: tuple[int, int, int]) -> frozenset[Path]:
    """The files that one state of a versions.json records, so many documents share one read."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        versions, name = data["versions"], data.get("current_version")
        current = next((v for v in versions if v.get("version") == name), versions[-1])
        return frozenset(path.parent / key for key in current["assets"])
    except (OSError, ValueError, LookupError, TypeError, AttributeError):
        return frozenset()


def _recorded_files(base_dir: Path) -> frozenset[Path]:
    """The files that the nearest versions.json records, by their plain names."""
    for directory in (base_dir, *base_dir.parents):
        path = directory / "versions.json"
        if path.is_file():
            stat = path.stat()
            return _files_of_versions(path, (stat.st_mtime_ns, stat.st_size, stat.st_ino))
    return frozenset()


@cache
def _warn_of_two_meanings(file: Path) -> None:
    logger.warning(
        "The asset href of %s stays, because it can also name %s", file, unquote(file.name)
    )


def _is_plain_name(name: str, names: set[str], base_dir: Path) -> bool:
    """Whether an asset href is certainly a plain file name, and not an encoded one."""
    literal, decoded = base_dir / name, unquote(name)
    if set("#?") & set(name) or is_glob_href(name):
        return literal.exists() or literal in _recorded_files(base_dir)
    # An encoded href cannot hold a space or a bare percent sign. An IRI can hold "é".
    visible = "".join(filter(str.isascii, name))
    if _BARE_PERCENT.search(name) or file_href(visible).replace("%25", "%") != visible:
        return decoded == name or literal.exists() or literal in _recorded_files(base_dir)
    if decoded == name:
        return True
    # Two assets do not name one file, so a file of this name belongs to the second one.
    if decoded in names and _is_plain_name(decoded, names, base_dir):
        return literal.exists() or literal in _recorded_files(base_dir)
    encoded, other = base_dir / file_href(name), base_dir / decoded
    recorded = _recorded_files(base_dir)
    # The encoded href of another asset needs this name. That asset has no file of its own.
    if file_href(name) in names and encoded not in recorded and not encoded.exists():
        return False
    if literal in recorded and other not in recorded:
        return True
    plain = literal.exists() and other not in recorded and not other.exists()
    if literal.exists() and not plain and (literal in recorded or other not in recorded):
        _warn_of_two_meanings(literal)
    return plain


def encode_asset_hrefs(document: dict[str, Any], base_dir: Path) -> bool:
    """Encode each asset or tileset href that is a plain file name, and say if one changed.

    This is the only place that decides between a plain and an encoded href. Readers decode.
    """
    assets, links = document.get("assets"), document.get("links")
    named = [
        entry
        for entry in (
            *(assets.values() if isinstance(assets, dict) else ()),
            *(links if isinstance(links, list) else ()),
        )
        if isinstance(entry, dict)
        and entry.get("rel", "pmtiles") == "pmtiles"
        and isinstance(href := entry.get("href"), str)
        and (is_relative_asset_href(href) or _is_colon_name(base_dir, href))
        and "\\" not in href
    ]
    names = {entry["href"].removeprefix("./") for entry in named if "rel" not in entry}
    plain_names: dict[str, bool] = {}
    changed = False
    for entry in named:
        href = entry["href"]
        name = href.removeprefix("./")
        # A link follows the asset that has its name. Alone, a link with an escape is encoded.
        if name not in plain_names:
            try:
                plain = ("rel" not in entry or unquote(name) == name) and _is_plain_name(
                    name, names, base_dir
                )
            except (OSError, ValueError):
                plain = False
            plain_names[name] = plain
        entry["href"] = file_href(href) if plain_names[name] else href
        changed = changed or entry["href"] != href
    return changed


def _is_plain_below(root: Path, path: Path) -> bool:
    """Whether ``path`` is in the resolved ``root`` with no symlink below it, so it resolves to itself.

    It keeps no result, so it also sees a path that becomes a symlink during a run.
    """
    text, end = str(path), len(str(root))
    # Windows also expands short names and corrects the case, so only POSIX has the short way.
    if (
        os.name != "posix"
        or not f"{text}/".startswith(f"{root}/")
        or "/../" in f"{text}/"
        or "\x00" in text
    ):
        return False
    while end != -1:
        end = text.find("/", end + 1)
        if islink(text if end == -1 else text[:end]):  # noqa: PTH114 - no Path per component
            return False
    return True


def resolve_below(root: Path, path: Path) -> Path:
    """``path.resolve()``, without a second look at the resolved ``root`` above it."""
    return path if _is_plain_below(root, path) else path.resolve()


def contained_path(catalog_root: Path, path: Path, *, physical: Path | None = None) -> Path | None:
    """Resolve a path, including symlinks, only if it stays inside the catalog.

    ``physical`` is the resolved root, for a caller that already has it.
    """
    try:
        root = physical or catalog_root.resolve()
        if _is_plain_below(root, path):
            return path
        target = path.resolve()
        return target if target.is_relative_to(root) else None
    except (OSError, RuntimeError, ValueError):
        return None


def writable_document_target(root: Path, path: Path) -> Path | None:
    """Identify a directly named writable document, allowing an alias of the catalog root."""
    absolute = path.absolute()
    physical_root = root.resolve()
    logical_root = root.absolute()
    if not absolute.is_relative_to(logical_root):
        alias = next(
            (
                parent
                for parent in absolute.parents
                if contained_path(root, parent) == physical_root
            ),
            None,
        )
        if alias is None:
            return None
        logical_root = alias
    target = contained_path(root, path)
    expected = physical_root / absolute.relative_to(logical_root)
    if target is None or target != expected:
        return None
    if not os.access(target, os.W_OK) or not os.access(target.parent, os.W_OK | os.X_OK):
        return None
    try:
        if not target.stat().st_mode & 0o222 or not target.parent.stat().st_mode & 0o222:
            return None
    except OSError:
        return None
    return target


def _document_exists(path: Path) -> bool:
    """Distinguish a missing document from an unreadable entry or dangling symlink."""
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise InvalidStacObjectError(str(path), str(exc)) from exc
    return True


def _regular_document(path: Path, *, strict: bool, allow_missing: bool = False) -> bool:
    """Check a document target without opening it, retaining filesystem errors in strict walks."""
    try:
        mode = path.stat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        if allow_missing:
            return True
        if strict:
            raise
        return False
    except OSError:
        if strict:
            raise
        return False
    if strict and not allow_missing and stat.S_ISDIR(mode):
        raise IsADirectoryError(errno.EISDIR, os.strerror(errno.EISDIR), path)
    return stat.S_ISREG(mode)


def read_object(
    path: Path, *, boundary: Path | None = None, strict: bool = False
) -> dict[str, Any] | None:
    """Parse a JSON object, returning None for absent files or excluded targets.

    Strict reads reject existing unreadable or non-object documents.
    """
    if boundary is not None and contained_path(boundary, path) is None:
        return None
    if strict and not _document_exists(path):
        return None
    try:
        if not _regular_document(path, strict=strict):
            if strict:
                raise InvalidStacObjectError(str(path), "expected a regular file")
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        if strict:
            raise InvalidStacObjectError(str(path), str(exc)) from exc
        return None
    if isinstance(data, dict):
        encode_asset_hrefs(data, path.parent)
        return data
    if strict:
        raise InvalidStacObjectError(str(path), "expected a JSON object")
    return None


def guide_stac_path(directory: Path) -> Path | None:
    """The STAC document whose facts belong in the directory's single guide."""
    for name in ("collection.json", "catalog.json"):
        path = directory / name
        if _document_exists(path):
            return path
    return None


def _decoded_link_path(root: Path, decoded: Path, literal: Path) -> Path:
    """Prefer the decoded target, with an existing literal spelling as a local fallback."""
    if decoded == literal or contained_path(root, decoded) is None or decoded.exists():
        return decoded
    if contained_path(root, literal) is not None and literal.exists():
        return literal
    return decoded


def _absolute_local_link(root: Path, href: str) -> Path | None:
    """Resolve an explicitly local absolute path or a file URI."""
    if href.casefold().startswith("file:"):
        parsed = urlparse(href)
        if parsed.netloc.casefold() not in ("", "localhost"):
            return None
        decoded = Path(url2pathname(parsed.path))
        if (
            not decoded.is_absolute()
            or "\x00" in str(decoded)
            or PureWindowsPath(str(decoded)).drive.startswith("\\\\")
        ):
            return None
        return Path(abspath(decoded))  # noqa: PTH100 - lexical path
    literal = Path(href)
    if not literal.is_absolute():
        return None
    decoded = Path(abspath(unquote(href)))  # noqa: PTH100 - lexical path
    literal = Path(abspath(literal))  # noqa: PTH100 - lexical path
    return _decoded_link_path(root, decoded, literal)


def _local_link_path(
    catalog_root: Path,
    base_dir: Path,
    href: str,
    *,
    logical: bool = False,
    asset: bool = False,
    physical: Path | None = None,
) -> Path | None:
    """Resolve an href against the tree, before following any symlinks in its target."""
    from rashid_core.api import is_absolute_href, resolve_local_href

    href = _href_path(href)
    if href.startswith("//") or PureWindowsPath(href).drive.startswith("\\\\"):
        return None
    if Path(href).is_absolute() or is_absolute_href(href) or href.casefold().startswith("file:"):
        return _absolute_local_link(catalog_root, href)
    if logical:
        base = base_dir.absolute()
        root = catalog_root.absolute()
        if not base.is_relative_to(root):
            root = Path(base.anchor)
    else:
        resolved = contained_path(catalog_root, base_dir, physical=physical)
        if resolved is None:
            return None
        base, root = resolved, physical or catalog_root.resolve()
    document = (base.relative_to(root) / "_").as_posix()
    target = resolve_local_href(document, href)
    if target is None:
        decoded_href = unquote(href)
        if (
            not decoded_href
            or decoded_href.startswith("/")
            or "\\" in decoded_href
            or "\x00" in decoded_href
            or PureWindowsPath(decoded_href).drive
        ):
            return None
        decoded = Path(abspath(base / decoded_href))  # noqa: PTH100 - lexical path
    else:
        decoded = (root if logical else catalog_root) / target
    if asset or "%" not in href:
        return decoded
    literal = Path(abspath(base / href))  # noqa: PTH100 - lexical path
    return _decoded_link_path(catalog_root, decoded, literal)


def contained_link_target(
    catalog_root: Path,
    base_dir: Path,
    href: str,
    *,
    logical: bool = False,
    physical: Path | None = None,
) -> Path | None:
    """Return a contained local target, preserving the link's logical path when requested."""
    try:
        path = _local_link_path(catalog_root, base_dir, href, logical=logical)
    except (OSError, RuntimeError, ValueError):
        return None
    if path is None:
        return None
    target = contained_path(catalog_root, path, physical=physical)
    if not logical or target is None:
        return target
    if path.absolute().is_relative_to(catalog_root.absolute()):
        return path
    root = catalog_root.resolve()
    if path.is_relative_to(root):
        return catalog_root / path.relative_to(root)
    # An absolute href can start at an alias of the root and retain logical names below it.
    alias = next((parent for parent in path.parents if contained_path(root, parent) == root), None)
    return catalog_root / path.relative_to(alias) if alias is not None else path


def is_glob_href(href: str) -> bool:
    """Whether an href is a file pattern (PORTO-FMT-065), not the name of one file."""
    return "*" in href or "[" in href


def local_file(base_dir: Path, href: str) -> Path:
    """The file an asset href names.

    Only the directory resolves, so a symlink keeps the name that the item gives.
    """
    path = resolve_href(base_dir, href)
    return path.parent.resolve() / path.name


def is_relative_asset_href(href: object) -> TypeGuard[str]:
    """Whether an asset href is relative before and after decoding."""
    from rashid_core.api import is_absolute_href

    return (
        isinstance(href, str)
        and bool(href)
        and not is_absolute_href(href)
        and not unquote(href).startswith(("/", "\\"))
        and not PureWindowsPath(unquote(href)).drive
    )


def contained_asset_path(
    catalog_root: Path, base_dir: Path, href: str, *, logical: bool = False
) -> Path | None:
    """Resolve a local asset safely."""
    return contained_asset_spellings(catalog_root, base_dir, href, logical=logical)[1]


def contained_asset_spellings(
    catalog_root: Path,
    base_dir: Path,
    href: str,
    *,
    logical: bool = False,
    allow_native_absolute: bool = False,
) -> tuple[Path | None, Path | None]:
    """Return (resolved literal path, selected asset path), including future targets.

    Claim checks can opt in to contained native absolute hrefs.
    """
    from rashid_core.api import is_absolute_href

    if allow_native_absolute and PureWindowsPath(href).drive.startswith("\\\\"):
        return None, None
    native_absolute = (
        allow_native_absolute and Path(href).is_absolute() and not href.startswith("//")
    )
    if not native_absolute and (
        is_absolute_href(href) or (logical and not is_relative_asset_href(href))
    ):
        return None, None
    if logical:
        base_dir = Path(posixpath.normpath(base_dir.as_posix()))
    literal = base_dir / href
    if logical and not native_absolute:
        literal = Path(posixpath.normpath(literal.as_posix()))
    physical = catalog_root.resolve()
    literal_target = contained_path(catalog_root, literal, physical=physical)
    try:
        if "\x00" in unquote(href):
            return literal_target, None
        path = _local_link_path(
            catalog_root, base_dir, href, logical=logical, asset=True, physical=physical
        )
        if path is not None and contained_path(catalog_root, path, physical=physical) is not None:
            return literal_target, (
                path if logical else resolve_below(physical, path.parent) / path.name
            )
    except (OSError, RuntimeError, ValueError):
        pass
    return literal_target, None


def href_names(base_dir: Path, href: object, file_path: Path) -> bool:
    """Whether a document in ``base_dir`` names ``file_path`` with ``href``."""
    if not isinstance(href, str) or not href or "://" in href or "\x00" in unquote(href):
        return False
    try:
        named = resolve_href(base_dir, href)
        # The name decides first, because only a match is worth a look at the disk.
        if named.name != file_path.name:
            return False
        # The same existing path needs no resolution. A symlink loop does not exist.
        return (named == file_path and named.exists()) or named.resolve() == file_path.resolve()
    except (OSError, ValueError, RuntimeError):
        return False


def data_asset_key(assets: dict[str, Any]) -> str | None:
    """The key of an item's primary data asset: ``data``, else the first with that role."""
    roles = {key: asset.get("roles") for key, asset in assets.items() if isinstance(asset, dict)}
    # STAC lets an asset omit its roles. The key tells enough then.
    keys = [
        key
        for key, given in roles.items()
        if (isinstance(given, list) and "data" in given) or (key == "data" and not given)
    ]
    return "data" if "data" in keys else next(iter(keys), None)


def is_stac_item(data: object) -> bool:
    """Whether a JSON document identifies itself as a STAC Item."""
    return (
        isinstance(data, dict)
        and data.get("type") == "Feature"
        and isinstance(data.get("assets"), dict)
        and isinstance(data.get("stac_version"), str)
        and bool(data["stac_version"].strip())
    )


class ItemFile:
    """An item on disk, with its asset keys by the file names that the hrefs give."""

    def __init__(self, path: Path, item: dict[str, Any]) -> None:
        found = item.get("assets")
        self.path = path
        self.item = item
        self.assets: dict[str, Any] = found if isinstance(found, dict) else {}
        self.primary = data_asset_key(self.assets)
        self.keys: dict[str, list[str]] = {}
        for key, asset in self.assets.items():
            href = asset.get("href") if isinstance(asset, dict) else None
            if isinstance(href, str) and href and "\x00" not in unquote(href):
                self.keys.setdefault(resolve_href(path.parent, href).name, []).append(key)

    @classmethod
    def read(cls, path: Path) -> ItemFile | None:
        """The item at ``path``, or None when the file holds no item."""
        try:
            if not path.is_file():
                return None
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(document, dict) or document.get("type") != "Feature":
            return None
        encode_asset_hrefs(document, path.parent)
        return cls(path, document)

    @classmethod
    def read_stac(cls, path: Path) -> ItemFile | None:
        """Read a recognizable STAC Item, rather than a plain GeoJSON feature."""
        item = cls.read(path)
        if item is None or not is_stac_item(item.item):
            return None
        return item

    def primary_file(self) -> Path | None:
        """The resolved local primary data file, when the item names one."""
        return self.asset_file(self.primary) if self.primary is not None else None

    def asset_file(self, key: str) -> Path | None:
        """Resolve one local asset, skipping unresolvable links."""
        asset = self.assets.get(key)
        href = asset.get("href") if isinstance(asset, dict) else None
        if not isinstance(href, str) or not href or "://" in href:
            return None
        try:
            file = local_file(self.path.parent, href)
            return resolve_below(file.parent, file)
        except (OSError, ValueError, RuntimeError):
            logger.warning("Invalid asset href %r in %s", href, self.path)
            return None

    def keys_of(self, file_path: Path) -> list[str]:
        """The keys of the assets that name ``file_path``."""
        return [
            key
            for key in self.keys.get(file_path.name, ())
            if href_names(self.path.parent, self.assets[key]["href"], file_path)
        ]


def owned_asset_index(
    paths: Iterable[Path], read: Callable[[Path], ItemFile | None] = ItemFile.read_stac
) -> tuple[dict[Path, list[ItemFile]], dict[tuple[Path, str], ItemFile]]:
    """Index the catalog's linked items by local asset path and directory/item ID."""
    by_file: dict[Path, list[ItemFile]] = {}
    by_id: dict[tuple[Path, str], ItemFile] = {}
    for path in sorted(paths):
        item = read(path)
        if item is None:
            continue
        files = {file for key in item.assets if (file := item.asset_file(key)) is not None}
        for file in files:
            by_file.setdefault(file, []).append(item)
        item_id = item.item.get("id")
        if isinstance(item_id, str) and item_id:
            by_id[(path.parent, item_id)] = item
    return by_file, by_id


class ItemIndex:
    """The items of one directory, read once, for many ``item_of`` calls."""

    def __init__(
        self,
        directory: Path,
        *,
        catalog_root: Path | None = None,
        owns: Callable[[Path], bool] | None = None,
    ) -> None:
        found = (
            ItemFile.read(path)
            for path in sorted(directory.glob("*.json"))
            if (catalog_root is None or contained_path(catalog_root, path) is not None)
            and (owns is None or owns(path))
        )
        self.items = {item.path.name: item for item in found if item is not None}
        self._by_name: dict[str, list[ItemFile]] = {}
        for item in self.items.values():
            for name in item.keys:
                self._by_name.setdefault(name, []).append(item)

    def candidates(self, file_path: Path, likely: list[Path]) -> Iterator[ItemFile]:
        """The items that can hold ``file_path``: the likely ones, then those that give its name."""
        yield from (self.items[path.name] for path in likely if path.name in self.items)
        yield from self._by_name.get(file_path.name, ())

    def primary_files(self, catalog_root: Path | None = None) -> Iterator[tuple[Path, Path]]:
        """Each local file that is the primary data of an item, with the path of that item."""
        for item in self.items.values():
            href = item.assets[item.primary].get("href") if item.primary else None
            if isinstance(href, str) and href:
                path = contained_asset_path(
                    catalog_root or item.path.parent, item.path.parent, href
                )
                if path is not None:
                    yield path.resolve(), item.path


def _read_candidates(directory: Path, likely: list[Path]) -> Iterator[ItemFile]:
    """The items of ``directory``, the likely ones first, each read when it is needed."""
    others = (path for path in sorted(directory.glob("*.json")) if path not in likely)
    for path in itertools.chain(likely, others):
        item = ItemFile.read(path)
        if item is not None:
            yield item


def item_of(
    file_path: Path,
    *,
    names: Iterable[str] = (),
    primary_only: bool = False,
    index: ItemIndex | None = None,
) -> tuple[Path, dict[str, Any]] | None:
    """The item beside ``file_path`` whose asset href names it, with its path.

    An item that has the file as primary data wins. One with no data asset matches by its name.
    """
    directory = file_path.parent
    likely = [directory / f"{name}.json" for name in (*names, directory.name, file_path.stem)]
    companion: ItemFile | None = None
    empty: ItemFile | None = None
    for item in (
        _read_candidates(directory, likely)
        if index is None
        else index.candidates(file_path, likely)
    ):
        keys = item.keys_of(file_path)
        if item.primary is None and item.path.name in {path.name for path in likely}:
            empty = empty or item
        elif item.primary in keys:
            return item.path, item.item
        if keys:
            companion = companion or item
    found = None if primary_only else companion or empty
    return None if found is None else (found.path, found.item)


# The link walkers read only the documents that the links name. They do not
# use rashid's CatalogGraph.load, because it parses every JSON file in the tree.
def _valid_link(link: object) -> TypeGuard[dict[str, Any]]:
    """Whether a link has a valid relation and href, without structural padding."""
    if not isinstance(link, dict):
        return False
    rel, href = link.get("rel"), link.get("href")
    if not (isinstance(rel, str) and rel and rel == rel.strip() and isinstance(href, str) and href):
        return False
    path = _href_path(href)
    if (
        rel in ("child", "item")
        and _is_local_link(href)
        and unquote(path).replace(os.sep, "/").rsplit("/", 1)[-1] in ("", ".", "..")
    ):
        return False
    return rel not in TREE_RELS or (href == href.strip() and path == path.strip())


def _iter_link_hrefs(
    data: dict[str, Any], rels: Iterable[str]
) -> Iterator[tuple[dict[str, Any], str]]:
    """Yield the well-formed hrefs of the requested link relations."""
    wanted = frozenset(rels)
    links = data.get("links")
    if not isinstance(links, list):
        return
    for link in links:
        if _valid_link(link) and link["rel"] in wanted:
            yield link, link["href"]


def iter_links(
    data: dict[str, Any],
    base_dir: Path,
    rels: Iterable[str],
    *,
    within: Path | None = None,
    published_base: str | None = None,
) -> Iterator[tuple[dict[str, Any], str, Path]]:
    """Yield ``(link, href, path)`` for each link of ``data`` with a rel in ``rels``."""
    for link, href in _iter_link_hrefs(data, rels):
        if "\x00" in unquote(_href_path(href)):
            continue
        try:
            path = (
                resolve_href(base_dir, _href_path(href))
                if within is None
                else _structural_path(within, base_dir, href, published_base)
            )
        except (OSError, RuntimeError, ValueError):
            continue
        if path is not None:
            yield link, href, path


def local_item_path(root: Path, path: Path, *, physical: Path | None = None) -> Path | None:
    """Normalize a catalog-root alias without transferring ownership through other symlinks.

    ``physical`` is the resolved root, for a caller that already has it.
    """
    absolute_root = root.absolute()
    root = physical or root.resolve()
    path = path.absolute()
    if _is_plain_below(root, path):
        return path
    try:
        if path.is_relative_to(absolute_root):
            path = root / path.relative_to(absolute_root)
        elif not path.is_relative_to(root):
            alias = next((parent for parent in path.parents if parent.resolve() == root), None)
            if alias is not None:
                path = root / path.relative_to(alias)
        return path if path.is_relative_to(root) and path.resolve() == path else None
    except (OSError, ValueError, RuntimeError):
        return None


def _structural_path(
    root: Path,
    base_dir: Path,
    href: str,
    published_base: str | None,
    *,
    logical: bool = False,
    physical: Path | None = None,
) -> Path | None:
    """Resolve a local or same-published-base structural href within the catalog."""
    if not _is_local_link(href):
        if published_base is None or not href.startswith(published_base):
            return None
        href = href[len(published_base) :]
        base_dir = root
    path = contained_link_target(root, base_dir, href, logical=True, physical=physical)
    return path if logical or path is None else local_item_path(root, path, physical=physical)


def published_base(root: Path) -> str | None:
    """Read the root's published base with Rashid's structural URL policy."""
    from rashid_core.api import CatalogGraph

    data = read_object(root / "catalog.json", boundary=root)
    return (
        CatalogGraph.from_documents(root, {"catalog.json": data}).published_base() if data else None
    )


def owned_item_hrefs(
    node_json_path: Path,
    *,
    within: Path | None = None,
    strict: bool | None = None,
    catalog_root: Path | None = None,
    logical: bool = False,
    tolerate_invalid: bool = False,
) -> list[tuple[str, Path]]:
    """Every (href, path) for local items the object owns, including missing local files."""
    return [
        (href, path)
        for href, path, _parent in owned_item_links(
            node_json_path,
            within=within or catalog_root,
            strict=(within is None and not tolerate_invalid) if strict is None else strict,
            logical=logical,
        )
    ]


def guide_walk_root(
    node_json_path: Path, catalog_root: Path | None, *, boundary: Path | None = None
) -> Path:
    """The logical root for guide items, allowing explicitly selected external collections."""
    root = boundary or catalog_root or node_json_path.parent
    if boundary is None and contained_path(root, node_json_path) is None:
        return node_json_path.parent
    return root


def guide_item_hrefs(node_json_path: Path, catalog_root: Path) -> list[tuple[str, Path]]:
    """Local item targets for guides, skipping unreadable organizers and retaining logical names."""
    return owned_item_hrefs(
        node_json_path, catalog_root=catalog_root, logical=True, tolerate_invalid=True
    )


def _is_local_link(href: str) -> bool:
    """Whether an href refers to the local filesystem, including native absolute paths."""
    from rashid_core.api import is_absolute_href

    raw = _href_path(href)
    if raw.casefold().startswith("file:"):
        try:
            return urlparse(raw).netloc.casefold() in ("", "localhost")
        except ValueError:
            return False
    return (
        not raw.startswith("//")
        and not PureWindowsPath(raw).drive.startswith("\\\\")
        and (Path(raw).is_absolute() or not is_absolute_href(raw))
    )


def _owner_links_valid(path: Path, data: dict[str, Any], *, strict: bool) -> bool:
    """Validate an owner's link array before walking it."""
    links = data.get("links")
    if not isinstance(links, list):
        if strict:
            raise InvalidStacObjectError(str(path), "expected a links array")
        return False
    if strict and not all(_valid_link(link) for link in links):
        raise InvalidStacObjectError(str(path), "invalid STAC link")
    return True


def _structural_target(
    root: Path,
    base_dir: Path,
    href: str,
    rel: str,
    published_base: str | None,
    *,
    strict: bool,
    logical: bool,
    physical: Path,
) -> Path | None:
    """Validate a local document link, retaining missing items for stale-link reporting."""
    if not _is_local_link(href) and (published_base is None or not href.startswith(published_base)):
        return None
    try:
        if "\x00" not in unquote(_href_path(href)):
            path = _structural_path(
                root, base_dir, href, published_base, logical=True, physical=physical
            )
            if path is not None:
                # Organizers retain their logical base for their incoming item links.
                target = (
                    path
                    if logical or rel == "child"
                    else local_item_path(root, path, physical=physical)
                )
                if target is None:
                    return None
                if _regular_document(target, strict=True, allow_missing=rel == "item"):
                    return target
    except (OSError, RuntimeError, ValueError) as exc:
        if strict:
            if isinstance(exc, OSError) and (
                exc.errno == errno.ELOOP
                or getattr(exc, "winerror", None) == _WIN_CANT_RESOLVE_FILENAME
            ):
                raise InvalidStacObjectError(href, str(exc)) from exc
            raise
    if strict:
        raise InvalidStacObjectError(href, "invalid or uncontained local structural link")
    return None


def owned_item_links(
    node_json_path: Path,
    *,
    within: Path | None = None,
    strict: bool = False,
    logical: bool = False,
) -> list[tuple[str, Path, Path]]:
    """Every (href, target, linking document) for the items below a collection."""
    root = within or node_json_path.parent
    physical = root.resolve()
    path = node_json_path if logical else local_item_path(root, node_json_path, physical=physical)
    if path is None:
        return []
    return _owned_item_links(
        path, set(), root, published_base(root), strict=strict, logical=logical, physical=physical
    )


def _owned_item_links(
    node_json_path: Path,
    active: set[Path],
    root: Path,
    base: str | None,
    *,
    strict: bool = False,
    logical: bool = False,
    physical: Path,
) -> list[tuple[str, Path, Path]]:
    """Walk items with the catalogs in the current branch as the cycle guard."""
    key = contained_path(root, node_json_path, physical=physical)
    data = read_object(node_json_path, strict=strict) if key is not None else None
    if data is None:
        if active and strict:
            raise InvalidStacObjectError(str(node_json_path), "missing or uncontained child")
        return []
    kind = data.get("type")
    if active and kind != "Catalog" and not (not strict and logical and kind is None):
        if strict and (kind != "Collection" or key in active):
            raise InvalidStacObjectError(
                str(node_json_path), "expected a Catalog or separate Collection"
            )
        return []
    if key is None or key in active or not _owner_links_valid(node_json_path, data, strict=strict):
        return []
    owned: list[tuple[str, Path, Path]] = []
    active.add(key)
    for link, href in _iter_link_hrefs(data, ("item", "child")):
        path = _structural_target(
            root,
            node_json_path.parent,
            href,
            link["rel"],
            base,
            strict=strict,
            logical=logical,
            physical=physical,
        )
        if path is None:
            continue
        if link["rel"] == "item":
            owned.append((href, path, node_json_path))
        else:
            owned.extend(
                _owned_item_links(
                    path, active, root, base, strict=strict, logical=logical, physical=physical
                )
            )
    active.discard(key)
    return owned


def catalog_item_owners(
    root: Path, read: Callable[[Path], ItemFile | None] = ItemFile.read_stac
) -> dict[Path, set[Path]]:
    """Each recognizable local item and the collection directories that link to it."""
    root = root.resolve()
    owners: dict[Path, set[Path]] = {}
    base = published_base(root)
    for collection in _visible_files(root, "collection.json"):
        if local_item_path(root, collection, physical=root) is None or is_organizing_catalog(
            collection, boundary=root
        ):
            continue
        try:
            owned = _owned_item_links(collection, set(), root, base, physical=root)
            for _href, path, _parent in owned:
                if path in owners or read(path) is not None:
                    owners.setdefault(path, set()).add(collection.parent)
        except (OSError, ValueError, RuntimeError):
            continue
    return owners


def visible_stac_files(catalog_root: Path) -> list[Path]:
    """Every ``catalog.json``/``collection.json`` in the *visible* catalog tree."""
    return [
        *_visible_files(catalog_root, "catalog.json"),
        *_visible_files(catalog_root, "collection.json"),
    ]


def _visible_files(catalog_root: Path, name: str) -> list[Path]:
    """Every file called ``name`` below ``catalog_root``, outside dot-directories, sorted."""
    found: list[Path] = []
    physical = catalog_root.resolve()
    for path in sorted(catalog_root.rglob(name), key=lambda p: p.as_posix()):
        rel_parts = path.parent.relative_to(catalog_root).parts
        if (
            any(part.startswith(".") for part in rel_parts)
            or contained_path(catalog_root, path, physical=physical) is None
        ):
            continue
        found.append(path)
    return found


def iter_stac_objects(catalog_root: Path) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Yield ``(path, data)`` for each visible catalog and collection that parses."""
    for path in visible_stac_files(catalog_root):
        data = read_object(path, boundary=catalog_root)
        if data is not None:
            yield path, data


def is_organizing_catalog(path: Path, *, boundary: Path) -> bool:
    """Whether the document explicitly identifies itself as an organizing Catalog."""
    data = read_object(path, boundary=boundary)
    return data is not None and data.get("type") == "Catalog"


def is_collection_directory(directory: Path, *, boundary: Path) -> bool:
    """Whether the named collection document is present and not an organizing Catalog."""
    document = directory / "collection.json"
    return document.exists() and not is_organizing_catalog(document, boundary=boundary)


def collection_ancestor(
    directory: Path, *, boundary: Path, include_versions: bool = False
) -> Path | None:
    """Find the nearest Collection, optionally recognizing versions owners below the boundary."""
    root = boundary.resolve()
    directory = directory.resolve()
    for ancestor in (directory, *directory.parents):
        if not ancestor.is_relative_to(root):
            break
        if include_versions and ancestor != root and (ancestor / "versions.json").exists():
            return ancestor
        if is_collection_directory(ancestor, boundary=root):
            return ancestor
    return None


def catalog_collections(catalog_root: Path) -> list[str]:
    """Collection IDs below the root, retaining unreadable collection.json candidates."""
    ids = set()
    for path in _visible_files(catalog_root, "collection.json"):
        if path.name != "collection.json" or path.parent == catalog_root:
            continue
        if not is_organizing_catalog(path, boundary=catalog_root):
            ids.add(path.parent.relative_to(catalog_root).as_posix())
    return sorted(ids)


def versioned_collections(catalog_root: Path) -> list[str]:
    """The ID of every directory below the root that holds ``versions.json``."""
    ids = {
        path.parent.relative_to(catalog_root).as_posix()
        for path in _visible_files(catalog_root, "versions.json")
        if path.parent != catalog_root
    }
    return sorted(ids)


def require_flat_collections(root: Path, collection_ids: Iterable[str]) -> None:
    """Refuse new collection directories that overlap another collection."""
    root = root.resolve()
    targets = {(root / key).resolve() for key in collection_ids}
    if any(not path.is_relative_to(root) for path in targets):
        raise ValueError(f"Collection directories must be inside the catalog root '{root}'")
    new = {path for path in targets if not is_collection_directory(path, boundary=root)}

    def refuse(outer: Path, inner: Path) -> None:
        outer_name, inner_name = (
            p.relative_to(root).as_posix() if p != root and p.is_relative_to(root) else str(p)
            for p in (outer, inner)
        )
        remedy = (
            f"Put the new collection in a subdirectory outside '{outer_name}'."
            if is_collection_directory(outer, boundary=root)
            else f"Move the files of '{outer_name}' into their own subdirectory so that "
            f"'{outer_name}' becomes a catalog."
        )
        raise NestedCollectionError(
            f"Collection '{inner_name}' would be inside collection '{outer_name}'. {remedy}"
        )

    def unreadable(error: OSError) -> None:
        raise error

    for path in sorted(new):
        for parent in path.parents:
            if not parent.is_relative_to(root):
                break
            if parent in targets or is_collection_directory(parent, boundary=root):
                refuse(parent, path)
        if not path.exists():
            continue
        for folder, dirs, files in walk(path, onerror=unreadable):
            dirs[:] = [name for name in dirs if not name.startswith(".")]
            if "collection.json" in files and is_collection_directory(Path(folder), boundary=root):
                refuse(path, Path(folder))
