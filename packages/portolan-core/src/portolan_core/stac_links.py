"""The one walker for a local STAC catalog tree."""

from __future__ import annotations

import itertools
import json
import logging
import posixpath
from os import walk
from os.path import abspath
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote, urlparse
from urllib.request import url2pathname

from portolan_core.errors import NestedCollectionError

if TYPE_CHECKING:
    from collections.abc import Callable, Hashable, Iterable, Iterator


logger = logging.getLogger(__name__)


#: Link order for a written catalog, collection, or item: the order the links
#: fixer rebuilds (``validation.fixers._rebuild_links``). Other rels follow in
#: their own order. One order for every writer makes the links fixer a no-op on
#: a tree that add wrote, and a repaired item byte-identical to an added one.
_LINK_RANK = {"root": 0, "parent": 1, "collection": 2, "child": 3, "item": 3}


def in_link_order(links: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``links`` in the order the links fixer writes. The sort is stable."""
    return sorted(links, key=lambda link: _LINK_RANK.get(str(link.get("rel")), len(_LINK_RANK)))


def carry_link_fields(
    document: str | PurePosixPath,
    made: Iterable[dict[str, Any]],
    existing: Iterable[object],
    *,
    resolve: Callable[[str], Hashable | None] | None = None,
) -> list[dict[str, Any]]:
    """Return each made link with the other fields of the input link with its rel and target.

    ``resolve`` gives an href's target, by default a relative href against ``document``.
    """
    from rashid_core.api import resolve_local_href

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
        title = old.get("title")
        if isinstance(title, str) and title.strip():
            merged.append({**old, **link, "title": title})
        else:
            fields = {**old, **link}
            if "title" not in link:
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


def contained_link_target(catalog_root: Path, base_dir: Path, href: str) -> Path | None:
    """Return the file that a link href names, or None when it lies outside the catalog.

    Symlinks resolve before the check, so no href or symlink leads out of the catalog.
    """
    if "://" in href:
        return None
    target = resolve_href(base_dir, href).resolve()
    return target if catalog_root.resolve() in target.parents else None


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


def _file_names(base_dir: Path, href: object) -> set[str]:
    """The file names that an href can stand for, as written and decoded."""
    if not isinstance(href, str) or not href:
        return set()
    return {href.rpartition("/")[2], resolve_href(base_dir, href).name}


def href_names(base_dir: Path, href: object, file_path: Path) -> bool:
    """Whether a document in ``base_dir`` names ``file_path`` with ``href``, encoded or not."""
    # The name decides first, because only a match is worth a look at the disk.
    if not isinstance(href, str) or "://" in href:
        return False
    try:
        if file_path.name not in _file_names(base_dir, href):
            return False
        target = file_path.resolve()
        return target in ((base_dir / href).resolve(), resolve_href(base_dir, href).resolve())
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
            try:
                names = _file_names(path.parent, href)
            except (OSError, ValueError, RuntimeError):
                continue
            for name in names:
                self.keys.setdefault(name, []).append(key)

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
            return local_file(self.path.parent, href).resolve()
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
    paths: Iterable[Path],
) -> tuple[dict[Path, list[ItemFile]], dict[tuple[Path, str], ItemFile]]:
    """Index the catalog's linked items by local asset path and directory/item ID."""
    by_file: dict[Path, list[ItemFile]] = {}
    by_id: dict[tuple[Path, str], ItemFile] = {}
    for path in sorted(paths):
        item = ItemFile.read_stac(path)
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

    def __init__(self, directory: Path, *, owns: Callable[[Path], bool] | None = None) -> None:
        found = (
            ItemFile.read(path)
            for path in sorted(directory.glob("*.json"))
            if owns is None or owns(path)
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

    def primary_files(self) -> Iterator[tuple[Path, Path]]:
        """Each local file that is the primary data of an item, with the path of that item."""
        for item in self.items.values():
            file = item.primary_file()
            if file is not None:
                yield file, item.path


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
def iter_links(
    data: dict[str, Any],
    base_dir: Path,
    rels: Iterable[str],
    *,
    within: Path | None = None,
    published_base: str | None = None,
) -> Iterator[tuple[dict[str, Any], str, Path]]:
    """Yield ``(link, href, path)`` for each link of ``data`` with a rel in ``rels``."""
    wanted = frozenset(rels)
    links = data.get("links")
    if not isinstance(links, list):
        return
    for link in links:
        if not isinstance(link, dict):
            continue
        rel = link.get("rel")
        if not isinstance(rel, str) or rel not in wanted:
            continue
        href = link.get("href")
        if not isinstance(href, str) or not href:
            continue
        try:
            path = (
                resolve_href(base_dir, href)
                if within is None
                else _structural_path(within, base_dir, href, published_base)
            )
        except (OSError, ValueError, RuntimeError):
            continue
        if path is not None and "\x00" not in str(path):
            yield link, href, path


def local_item_path(root: Path, path: Path) -> Path | None:
    """Normalize a catalog-root alias without transferring ownership through other symlinks."""
    absolute_root = root.absolute()
    root = root.resolve()
    path = path.absolute()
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
    root: Path, base_dir: Path, href: str, published_base: str | None
) -> Path | None:
    """Resolve a structural href inside the local tree without transferring symlink ownership."""
    from rashid_core.api import is_absolute_href, resolve_local_href

    if is_absolute_href(href):
        if published_base is None or not href.startswith(published_base):
            return _absolute_structural_path(root, href)
        href = href[len(published_base) :]
        base_dir = root
    document = (base_dir.relative_to(root) / "_").as_posix()
    local = resolve_local_href(document, href)
    if local is None:
        parsed = urlparse(href)
        decoded = unquote(parsed.path)
        if parsed.scheme or parsed.netloc:
            return None
        if (
            not decoded
            or decoded.startswith("/")
            or "\\" in decoded
            or "\x00" in decoded
            or PureWindowsPath(decoded).drive
        ):
            return None
        target = Path(abspath(base_dir / decoded))  # noqa: PTH100 - lexical path
    else:
        target = root / local
    if "%" in href and not target.exists():
        literal = Path(abspath(base_dir / urlparse(href).path))  # noqa: PTH100 - lexical path
        if literal.exists():
            target = literal
    return local_item_path(root, target)


def _absolute_structural_path(root: Path, href: str) -> Path | None:
    """Resolve an absolute local link without adopting a foreign path or symlink."""
    parsed = urlparse(href)
    if parsed.scheme == "file":
        if parsed.netloc.casefold() not in ("", "localhost"):
            return None
        target = Path(url2pathname(parsed.path))
    else:
        native = Path(href)
        if not native.is_absolute():
            return None
        parsed = urlparse(href[len(native.drive) :])
        if parsed.netloc:
            return None
        literal = Path(native.drive + parsed.path)
        decoded = Path(unquote(str(literal)))
        target = decoded if decoded == literal or decoded.exists() else literal
    if not target.is_absolute() or "\x00" in str(target):
        return None
    return local_item_path(root, Path(abspath(target)))  # noqa: PTH100 - lexical path


def published_base(root: Path) -> str | None:
    """Read the root's published base with Rashid's structural URL policy."""
    from rashid_core.api import CatalogGraph

    try:
        data = json.loads((root / "catalog.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return (
        CatalogGraph.from_documents(root, {"catalog.json": data}).published_base()
        if isinstance(data, dict)
        else None
    )


def owned_item_hrefs(
    node_json_path: Path, *, within: Path | None = None, strict: bool = False
) -> list[tuple[str, Path]]:
    """Every (href, path) pair for the items the object at ``node_json_path`` owns."""
    return [
        (href, path)
        for href, path, _parent in owned_item_links(node_json_path, within=within, strict=strict)
    ]


def owned_item_links(
    node_json_path: Path, *, within: Path | None = None, strict: bool = False
) -> list[tuple[str, Path, Path]]:
    """Every (href, target, linking document) for the items below a collection."""
    if within is None:
        return _owned_item_links(node_json_path, set(), None, None, strict=strict)
    root = within.resolve()
    path = local_item_path(within, node_json_path)
    if path is None:
        return []
    return _owned_item_links(path, set(), root, published_base(root), strict=strict)


def _owned_item_links(
    node_json_path: Path,
    active: set[Path],
    within: Path | None,
    published_base: str | None,
    *,
    strict: bool = False,
) -> list[tuple[str, Path, Path]]:
    """Walk items with the catalogs in the current branch as the cycle guard."""
    if not node_json_path.is_file():
        if strict:
            raise ValueError(f"Cannot read {node_json_path}: not a regular file")
        return []
    if within is not None and (
        node_json_path.resolve() != node_json_path or not node_json_path.is_relative_to(within)
    ):
        return []

    try:
        data = json.loads(node_json_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        if strict:
            raise ValueError(f"Cannot read {node_json_path}: {exc}") from exc
        if within is None:
            raise
        return []
    if within is not None and not isinstance(data, dict):
        if strict:
            raise ValueError(f"{node_json_path} does not contain a STAC object")
        return []
    if strict and not isinstance(data.get("links"), list):
        raise ValueError(f"{node_json_path} has no STAC links array")
    if (
        within is not None
        and node_json_path.name == "catalog.json"
        and data.get("type") != "Catalog"
    ):
        if strict:
            raise ValueError(f"{node_json_path} does not contain a STAC Catalog")
        return []
    owned: list[tuple[str, Path, Path]] = []
    key = node_json_path.resolve()
    active.add(key)

    for link, href, path in iter_links(
        data, node_json_path.parent, ("item", "child"), within=within, published_base=published_base
    ):
        if link["rel"] == "item":
            owned.append((href, path, node_json_path))
        elif path.name == "catalog.json" and path.resolve() not in active:
            owned.extend(_owned_item_links(path, active, within, published_base, strict=strict))

    active.discard(key)
    return owned


def catalog_item_owners(root: Path) -> dict[Path, set[Path]]:
    """Each recognizable local item and the collection directories that link to it."""
    root = root.resolve()
    owners: dict[Path, set[Path]] = {}
    base = published_base(root)
    for collection in _visible_files(root, "collection.json"):
        try:
            owned = _owned_item_links(collection, set(), root, base)
            for _href, path, _parent in owned:
                if path in owners or ItemFile.read_stac(path) is not None:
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
    for path in sorted(catalog_root.rglob(name), key=lambda p: p.as_posix()):
        rel_parts = path.parent.relative_to(catalog_root).parts
        if any(part.startswith(".") for part in rel_parts):
            continue
        found.append(path)
    return found


def iter_stac_objects(catalog_root: Path) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Yield ``(path, data)`` for each visible catalog and collection that parses."""
    for path in visible_stac_files(catalog_root):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(data, dict):
            yield path, data


def catalog_collections(catalog_root: Path) -> list[str]:
    """The ID of every collection in the catalog, as a path below the root."""
    ids = {
        path.parent.relative_to(catalog_root).as_posix()
        for path in visible_stac_files(catalog_root)
        if path.name == "collection.json" and path.parent != catalog_root
    }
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
    new = {path for path in targets if not (path / "collection.json").is_file()}

    def refuse(outer: Path, inner: Path) -> None:
        outer_name, inner_name = (
            p.relative_to(root).as_posix() if p != root and p.is_relative_to(root) else str(p)
            for p in (outer, inner)
        )
        remedy = (
            f"Put the new collection in a subdirectory outside '{outer_name}'."
            if (outer / "collection.json").is_file()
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
            if parent in targets or (parent / "collection.json").is_file():
                refuse(parent, path)
        if not path.exists():
            continue
        for folder, dirs, files in walk(path, onerror=unreadable):
            dirs[:] = [name for name in dirs if not name.startswith(".")]
            if "collection.json" in files and (Path(folder) / "collection.json").is_file():
                refuse(path, Path(folder))
