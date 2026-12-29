"""The one walker for a local STAC catalog tree."""

from __future__ import annotations

import itertools
import json
import posixpath
from pathlib import PurePosixPath, PureWindowsPath
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote

if TYPE_CHECKING:
    from collections.abc import Callable, Hashable, Iterable, Iterator
    from pathlib import Path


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
    if not isinstance(href, str) or file_path.name not in _file_names(base_dir, href):
        return False
    target = file_path.resolve()
    return target in ((base_dir / href).resolve(), resolve_href(base_dir, href).resolve())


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
            href = item.assets[item.primary].get("href") if item.primary else None
            if isinstance(href, str) and href and "://" not in href:
                yield local_file(item.path.parent, href).resolve(), item.path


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


def _structural_path(
    root: Path, base_dir: Path, href: str, published_base: str | None
) -> Path | None:
    """Resolve a structural href inside the local tree without transferring symlink ownership."""
    from rashid_core.api import is_absolute_href, resolve_local_href

    if is_absolute_href(href):
        if published_base is None or not href.startswith(published_base):
            return None
        href = href[len(published_base) :]
        base_dir = root
    document = (base_dir.relative_to(root) / "_").as_posix()
    local = resolve_local_href(document, href)
    if local is None:
        return None
    target = root / local
    return target if target.resolve() == target else None


def _published_base(root: Path) -> str | None:
    """Read the root's published base with Rashid's structural URL policy."""
    from rashid_core.api import CatalogGraph

    try:
        data = json.loads((root / "catalog.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return CatalogGraph.from_documents(root, {"catalog.json": data}).published_base()


def owned_item_hrefs(node_json_path: Path, *, within: Path | None = None) -> list[tuple[str, Path]]:
    """Every (href, path) pair for the items the object at ``node_json_path`` owns."""
    if within is None:
        return _owned_item_hrefs(node_json_path, set(), None, None)
    root = within.resolve()
    path = node_json_path.absolute()
    if path.is_relative_to(within.absolute()):
        path = root / path.relative_to(within.absolute())
    return _owned_item_hrefs(path, set(), root, _published_base(root))


def _owned_item_hrefs(
    node_json_path: Path, active: set[Path], within: Path | None, published_base: str | None
) -> list[tuple[str, Path]]:
    """Walk ``owned_item_hrefs`` with ``active``, the catalogs in the current branch."""
    if not node_json_path.exists():
        return []
    if within is not None and (
        node_json_path.resolve() != node_json_path or not node_json_path.is_relative_to(within)
    ):
        return []

    try:
        data = json.loads(node_json_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        if within is None:
            raise
        return []
    if within is not None and not isinstance(data, dict):
        return []
    owned: list[tuple[str, Path]] = []
    key = node_json_path.resolve()
    active.add(key)

    for link, href, path in iter_links(
        data, node_json_path.parent, ("item", "child"), within=within, published_base=published_base
    ):
        if link["rel"] == "item":
            owned.append((href, path))
        elif path.name == "catalog.json" and path.resolve() not in active:
            owned.extend(_owned_item_hrefs(path, active, within, published_base))

    active.discard(key)
    return owned


def catalog_item_paths(root: Path) -> set[Path]:
    """The resolved paths of items linked from collections in this catalog."""
    root = root.resolve()
    paths: set[Path] = set()
    published_base = _published_base(root)
    for collection in _visible_files(root, "collection.json"):
        try:
            owned = _owned_item_hrefs(collection, set(), root, published_base)
            paths.update(path for _href, path in owned)
        except (OSError, ValueError, RuntimeError):
            continue
    return paths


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
