"""The one walker for a local STAC catalog tree."""

from __future__ import annotations

import errno
import itertools
import json
import os
import posixpath
import stat
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import TYPE_CHECKING, Any, TypeGuard
from urllib.parse import quote, unquote

from portolan_core.errors import InvalidStacObjectError

if TYPE_CHECKING:
    from collections.abc import Callable, Hashable, Iterable, Iterator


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
TREE_RELS = frozenset({"child", "item", "self", "root", "parent"})
# A catalog or a collection carries these files with or without a link.
SIDE_FILES = ("README.md", "AGENTS.md")
# The GDAL persistent auxiliary metadata (PAM) sidecar, such as x.tif.aux.xml.
# GDAL writes it beside a raster when it computes statistics.
GDAL_PAM_SUFFIX = ".aux.xml"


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


def published_files(document: dict[str, Any], document_rel: str) -> tuple[set[str], set[str]]:
    """Return the files that one STAC object publishes, and its item documents."""
    base = posixpath.dirname(document_rel)
    links = [link for link in document.get("links", []) if isinstance(link, dict)]
    named = [asset.get("href") for asset in document.get("assets", {}).values()]
    named += [link.get("href") for link in links if link.get("rel") not in TREE_RELS]
    items = [link.get("href") for link in links if link.get("rel") == "item"]

    def resolve(hrefs: list[Any]) -> set[str]:
        paths = (_published_path(base, href) for href in hrefs)
        return {path for path in paths if path is not None}

    files = resolve(named) | {posixpath.join(base, name) for name in SIDE_FILES}
    files |= {f + GDAL_PAM_SUFFIX for f in files if f.lower().endswith((".tif", ".tiff"))}
    return files, resolve(items)


def published_tree(catalog_root: Path, documents: Iterable[str]) -> set[str]:
    """Return the files that local STAC objects, and the items below them, publish."""
    pending = list(documents)
    files: set[str] = set()
    read: set[str] = set()
    while pending:
        rel = pending.pop()
        path = catalog_root / rel
        if rel in read or not path.is_file():
            continue
        read.add(rel)
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(document, dict):
            continue
        named, items = published_files(document, rel)
        files |= named
        pending += sorted(items)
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
    return quote(path, safe="/!$&'()*+,;=:@")


def contained_path(catalog_root: Path, path: Path) -> Path | None:
    """Resolve a path, including symlinks, only if it stays inside the catalog."""
    try:
        target = path.resolve()
        return target if target.is_relative_to(catalog_root.resolve()) else None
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


def _local_link_path(
    catalog_root: Path, base_dir: Path, href: str, *, logical: bool = False
) -> Path | None:
    """Resolve an href against the tree, before following any symlinks in its target."""
    from rashid_core.api import is_absolute_href, resolve_local_href

    href = _href_path(href)
    if href.startswith("//"):
        return None
    literal = Path(href)
    if literal.is_absolute() or is_absolute_href(href):
        if not literal.is_absolute():
            return None
        decoded = Path(unquote(href))
        # Prefer the decoded URI target; an existing native spelling can contain literal escapes.
        if contained_path(catalog_root, decoded) is not None and decoded.exists():
            return decoded
        if contained_path(catalog_root, literal) is not None and literal.exists():
            return literal
        return decoded
    if logical:
        base = base_dir.absolute()
        root = catalog_root.absolute()
        if not base.is_relative_to(root):
            root = Path(base.anchor)
    else:
        resolved = contained_path(catalog_root, base_dir)
        if resolved is None:
            return None
        base, root = resolved, catalog_root.resolve()
    document = (base.relative_to(root) / "_").as_posix()
    target = resolve_local_href(document, href)
    return (root if logical else catalog_root) / target if target is not None else None


def contained_link_target(
    catalog_root: Path, base_dir: Path, href: str, *, logical: bool = False
) -> Path | None:
    """Return a contained local target, preserving the link's logical path when requested."""
    try:
        path = _local_link_path(catalog_root, base_dir, href, logical=logical)
    except (OSError, RuntimeError, ValueError):
        return None
    if path is None:
        return None
    target = contained_path(catalog_root, path)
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
    """The file an asset href names: as written when that file exists, else decoded.

    Only the directory resolves, so a symlink keeps the name that the item gives.
    """
    literal = base_dir / href
    path = literal if literal.exists() else resolve_href(base_dir, href)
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
    """Resolve a local asset safely, keeping its file name as written when it exists."""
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
    literal_target = contained_path(catalog_root, literal)
    try:
        if literal_target is not None and literal.exists():
            return literal_target, literal if logical else literal.parent.resolve() / literal.name
        if "\x00" in unquote(href):
            return literal_target, None
        path = _local_link_path(catalog_root, base_dir, href, logical=logical)
        if path is not None and contained_path(catalog_root, path) is not None:
            return literal_target, path if logical else path.parent.resolve() / path.name
    except (OSError, RuntimeError, ValueError):
        pass
    return literal_target, None


def _file_names(base_dir: Path, href: object) -> set[str]:
    """The file names that an href can stand for, as written and decoded."""
    if not isinstance(href, str) or not href or "\x00" in href:
        return set()
    names = {href.rpartition("/")[2]}
    if "\x00" not in unquote(href):
        names.add(resolve_href(base_dir, href).name)
    return names


def href_names(base_dir: Path, href: object, file_path: Path) -> bool:
    """Whether a document in ``base_dir`` names ``file_path`` with ``href``, encoded or not."""
    # The name decides first, because only a match is worth a look at the disk.
    if not isinstance(href, str) or file_path.name not in _file_names(base_dir, href):
        return False
    target = file_path.resolve()
    return target == (base_dir / href).resolve() or (
        "\x00" not in unquote(href) and target == resolve_href(base_dir, href).resolve()
    )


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
            for name in _file_names(path.parent, href):
                self.keys.setdefault(name, []).append(key)

    @classmethod
    def read(cls, path: Path) -> ItemFile | None:
        """The item at ``path``, or None when the file holds no item."""
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if not isinstance(document, dict) or document.get("type") != "Feature":
            return None
        return cls(path, document)

    def keys_of(self, file_path: Path) -> list[str]:
        """The keys of the assets that name ``file_path``."""
        return [
            key
            for key in self.keys.get(file_path.name, ())
            if href_names(self.path.parent, self.assets[key]["href"], file_path)
        ]


class ItemIndex:
    """The items of one directory, read once, for many ``item_of`` calls."""

    def __init__(self, directory: Path, *, catalog_root: Path | None = None) -> None:
        found = (
            ItemFile.read(path)
            for path in sorted(directory.glob("*.json"))
            if catalog_root is None or contained_path(catalog_root, path) is not None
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
) -> Iterator[tuple[dict[str, Any], str, Path]]:
    """Yield ``(link, href, path)`` for each link of ``data`` with a rel in ``rels``."""
    for link, href in _iter_link_hrefs(data, rels):
        if "\x00" in unquote(_href_path(href)):
            continue
        try:
            path = resolve_href(base_dir, _href_path(href))
        except (OSError, RuntimeError, ValueError):
            continue
        yield link, href, path


def owned_item_hrefs(
    node_json_path: Path,
    *,
    catalog_root: Path | None = None,
    logical: bool = False,
    tolerate_invalid: bool = False,
) -> list[tuple[str, Path]]:
    """Every (href, path) for local items the object owns, including missing local files.

    With ``logical``, paths retain symlink names; ``tolerate_invalid`` skips damaged links and owners.
    """
    return _owned_item_hrefs(
        node_json_path, set(), catalog_root or node_json_path.parent, logical, tolerate_invalid
    )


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
    return not raw.startswith("//") and (Path(raw).is_absolute() or not is_absolute_href(raw))


def _owner_links_valid(path: Path, data: dict[str, Any], *, tolerate_invalid: bool) -> bool:
    """Validate an owner's link array before walking it."""
    links = data.get("links")
    if not isinstance(links, list):
        if not tolerate_invalid:
            raise InvalidStacObjectError(str(path), "expected a links array")
        return False
    if not tolerate_invalid and not all(_valid_link(link) for link in links):
        raise InvalidStacObjectError(str(path), "invalid STAC link")
    return True


def _structural_target(
    catalog_root: Path, base_dir: Path, href: str, rel: str, *, tolerate_invalid: bool
) -> Path | None:
    """Validate a local document link, retaining missing items for stale-link reporting."""
    try:
        if "\x00" not in unquote(_href_path(href)):
            path = contained_link_target(catalog_root, base_dir, href, logical=True)
            if path is not None and _regular_document(
                path, strict=True, allow_missing=rel == "item"
            ):
                return path
    except (OSError, RuntimeError, ValueError):
        if not tolerate_invalid:
            raise
    if not tolerate_invalid:
        raise InvalidStacObjectError(href, "invalid or uncontained local structural link")
    return None


def _owned_item_hrefs(
    node_json_path: Path,
    active: set[Path],
    catalog_root: Path,
    logical: bool,
    tolerate_invalid: bool,
) -> list[tuple[str, Path]]:
    """Walk ``owned_item_hrefs`` with ``active``, the catalogs in the current branch."""
    key = contained_path(catalog_root, node_json_path)
    data = read_object(node_json_path, strict=not tolerate_invalid) if key is not None else None
    if data is None:
        if active and not tolerate_invalid:
            raise InvalidStacObjectError(str(node_json_path), "missing or uncontained child")
        return []
    kind = data.get("type")
    if active and kind != "Catalog" and not (tolerate_invalid and kind is None):
        if not tolerate_invalid and (kind != "Collection" or key in active):
            raise InvalidStacObjectError(
                str(node_json_path), "expected a Catalog or separate Collection"
            )
        return []
    if (
        key is None
        or key in active
        or not _owner_links_valid(node_json_path, data, tolerate_invalid=tolerate_invalid)
    ):
        return []
    owned: list[tuple[str, Path]] = []
    active.add(key)

    for link, href in _iter_link_hrefs(data, ("item", "child")):
        if not _is_local_link(href):
            continue
        path = _structural_target(
            catalog_root,
            node_json_path.parent,
            href,
            link["rel"],
            tolerate_invalid=tolerate_invalid,
        )
        if path is None:
            continue
        if link["rel"] == "item":
            target = path if logical else contained_path(catalog_root, path)
            if target is not None:
                owned.append((href, target))
            elif not tolerate_invalid:
                raise InvalidStacObjectError(href, "uncontained item target")
        else:
            owned.extend(_owned_item_hrefs(path, active, catalog_root, logical, tolerate_invalid))

    active.discard(key)
    return owned


def visible_stac_files(catalog_root: Path) -> list[Path]:
    """Every ``catalog.json``/``collection.json`` in the *visible* catalog tree."""
    return [
        *_visible_files(catalog_root, "catalog.json"),
        *_visible_files(catalog_root, "collection.json"),
    ]


def _visible_files(catalog_root: Path, name: str) -> list[Path]:
    """Every file called ``name`` below ``catalog_root``, outside dot-directories, sorted."""
    found: list[Path] = []
    for path in sorted(catalog_root.rglob(name), key=lambda p: p.as_posix()):
        rel_parts = path.parent.relative_to(catalog_root).parts
        if (
            any(part.startswith(".") for part in rel_parts)
            or contained_path(catalog_root, path) is None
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
