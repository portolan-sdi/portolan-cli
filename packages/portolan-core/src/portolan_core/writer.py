"""Write a Portolan catalog from STAC dictionaries held in memory (#1133).

An application gives :func:`plan_catalog` its STAC documents and the text of
each ``README.md`` and ``AGENTS.md``. It gets a :class:`WritePlan`: the objects
to put and to delete, in the order to apply them. The application applies the
plan with :func:`apply_plan` and a :class:`Sink`, or with
:func:`apply_plan_async` and an :class:`AsyncSink` in an event loop. It can
also loop over ``plan.operations`` and write through its own storage layer.

Supported contract
------------------
The names in ``__all__`` are the supported interface. ``PutOperation``,
``DeleteOperation``, and ``WritePlan`` are frozen dataclasses of plain values
(``str``, ``bytes``, and tuples), so ``dataclasses.asdict`` gives plain data.
The ``Sink`` protocol has two methods, ``put(key, content, media_type)`` and
``delete(key)``. Any object with these two methods is a sink. The
``AsyncSink`` protocol has ``put_async`` and ``delete_async`` with the same
arguments. ``ObstoreSink`` has all four methods. ``LocalSink``, and an
``ObstoreSink`` over a ``LocalStore`` with a prefix, remove each directory that
a delete leaves empty, up to the root. They never follow a symlink for this.
``LocalSink`` also puts and deletes through directory descriptors, so a
directory that turns into a symlink stops the operation. A host without
``dir_fd`` support, such as Windows, walks paths and keeps empty directories.

What the planner does
---------------------
- It adds the structural links ``root``, ``parent``, ``collection``,
  ``child``, and ``item`` that rashid's ``expected_links`` gives. Each
  ``child`` and ``item`` link gets the title of its target. An item without
  ``properties.title`` gives its ``id``. It removes every relative structural
  link the input had. An absolute structural link, such as a ``child`` link to
  another host, passes through.
- It sets the ``collection`` field of each item, as STAC 1.1.0 requires with
  a ``collection`` link.
- It adds an ``agents`` link to ``./AGENTS.md`` and a ``describedby`` link to
  ``./README.md`` on each catalog and collection. Every other link passes
  through after these.
- A made link keeps the other fields of an input link with the same rel and
  the same target, such as ``auth:refs`` and ``hreflang``. The made ``rel``,
  ``href``, and ``type`` win. A non-empty input ``title`` wins over the
  derived title. An input link to another target gives no fields.
- It adds a Portolan profile URI to a catalog or collection that declares
  none. The URI names ``spec_version``, or else the newest profile that rashid
  bundles.
- It writes a ``self`` link only when the caller gives ``base_url``. STAC
  requires a ``self`` link to be absolute, and only the caller knows the
  published URL. Without ``base_url``, an input ``self`` link passes through
  unchanged.

What the planner never does
---------------------------
- It never reads storage and never reads asset bytes. It writes only catalog
  JSON and the documentation files, with one narrow exception. A style file
  that the caller gives in ``documents`` is written too. That is a ``.json``
  key that an asset with the role ``style`` of a collection in ``documents``
  names. It gets the media type ``application/vnd.mapbox.style+json``
  (formats.md) and stays out of the structural links. An asset passes through unchanged, so a
  directory asset such as a Zarr store keeps the ``file:size`` the caller gave
  and gets no ``file:checksum``.
- It deletes only keys from ``prior_managed_keys``. Each prior key that is not
  a new put key becomes a delete. A prior key must name a ``.json`` file, a
  ``README.md``, or an ``AGENTS.md``. It must not be a ``versions.json``, and no
  asset href of the new documents may resolve to it. With ``base_url``, an
  absolute asset href under it names the key after it. These checks skip a
  prior key that the new plan puts again. The planner cannot know
  whether another ``.json`` key is an item or a data file that nothing links,
  so the caller must list only keys that a previous plan put. The
  ``managed_keys`` of that plan are those keys.

Keys are root-relative POSIX paths. ``key_prefix`` goes in front of every put
key and every delete key. ``prior_managed_keys`` are root-relative and carry no
prefix, the same form as the keys the caller passes in. The planner does not
refuse a prior key that starts with the prefix, because a collection directory
can have the name of the prefix.

Order: the puts come first. A put comes after the puts of every object it
links down to, so a reader that starts at the root never meets a link to an
object that is not written yet. The deletes come last, after the new tree no
longer links to them.

The same input gives the same operations, byte for byte. The JSON keeps the
key order of the input documents.

The planner refuses a plan in which two keys, or two directories of its keys,
differ only by case. On a case-insensitive store, such as Windows or the
default macOS file system, such keys name the same file or directory. The
planner applies this rule on every host, so a plan does not depend on where
it was made.

Every check on the input runs before the planner makes any operation. A
failure raises :class:`CatalogWriteError` or a subclass.
"""

from __future__ import annotations

import json
import os
import stat
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import TYPE_CHECKING, Any, Protocol
from urllib.parse import SplitResult, urlsplit, urlunsplit

from rashid_core.api import (
    STRUCTURAL_RELS,
    CatalogGraph,
    Node,
    bundled_profile_versions,
    expected_links,
    is_absolute_href,
    newest_profile_version,
    profile_uri,
    profile_version,
    resolve_local_href,
)

from portolan_core.stac_links import carry_link_fields

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from obstore.store import ObjectStore

__all__ = [
    "AsyncSink",
    "CatalogWriteError",
    "DeleteOperation",
    "InvalidDocumentError",
    "InvalidKeyError",
    "LocalSink",
    "MissingOwnerError",
    "ObstoreSink",
    "PutOperation",
    "Sink",
    "WritePlan",
    "apply_plan",
    "apply_plan_async",
    "plan_catalog",
]

# core.md, "AGENTS.md" and "README.md": the file name and its link rel.
_DOCUMENTATION = {"AGENTS.md": "agents", "README.md": "describedby"}
_MARKDOWN = "text/markdown"
_KINDS = {"catalog.json": "catalog", "collection.json": "collection"}
_STYLE = "application/vnd.mapbox.style+json"
# shortcut: without dir_fd and O_NOFOLLOW, as on Windows, the sinks walk paths, add a safe walk there on demand.
_SAFE_WALK = (
    {os.open, os.mkdir, os.rmdir, os.unlink, os.stat, os.chmod, os.rename} <= os.supports_dir_fd
    and hasattr(os, "O_NOFOLLOW")
    and hasattr(os, "O_DIRECTORY")
)


class CatalogWriteError(ValueError):
    """The input cannot become a conforming catalog. No operation was made."""


class InvalidKeyError(CatalogWriteError):
    """A key or the key prefix is not a relative POSIX path inside the tree."""


class InvalidDocumentError(CatalogWriteError):
    """A document lacks what the spec requires, or the tree is incomplete."""


class MissingOwnerError(CatalogWriteError):
    """A documentation file has no catalog or collection in its directory."""


@dataclass(frozen=True)
class PutOperation:
    """Write ``content`` at ``key`` with the given ``media_type``."""

    key: str
    content: bytes
    media_type: str


@dataclass(frozen=True)
class DeleteOperation:
    """Delete the object at ``key``. A sink treats a missing object as deleted."""

    key: str


@dataclass(frozen=True)
class WritePlan:
    """The operations that write a catalog, in the order to apply them.

    ``managed_keys`` holds the sorted root-relative keys of the puts, without
    ``key_prefix``. Store it, and pass it as ``prior_managed_keys`` to the next plan.
    """

    operations: tuple[PutOperation | DeleteOperation, ...]
    managed_keys: tuple[str, ...] = ()


class Sink(Protocol):
    """Storage that :func:`apply_plan` writes through."""

    def put(self, key: str, content: bytes, media_type: str) -> None:
        """Write ``content`` at ``key``, replacing any object there."""

    def delete(self, key: str) -> None:
        """Delete the object at ``key``. A missing object is not an error."""


class AsyncSink(Protocol):
    """Storage that :func:`apply_plan_async` writes through."""

    async def put_async(self, key: str, content: bytes, media_type: str) -> None:
        """Write ``content`` at ``key``, replacing any object there."""

    async def delete_async(self, key: str) -> None:
        """Delete the object at ``key``. A missing object is not an error."""


def plan_catalog(
    documents: Mapping[str, object],
    documentation: Mapping[str, str] | None = None,
    *,
    prior_managed_keys: Iterable[str] = (),
    key_prefix: str = "",
    spec_version: str | None = None,
    base_url: str | None = None,
) -> WritePlan:
    """Plan the writes that publish a catalog.

    Args:
        documents: STAC catalogs, collections, and items, keyed by
            root-relative path (``catalog.json``,
            ``boundaries/collection.json``, ``boundaries/item-1/item-1.json``).
            The planner copies them and does not change them. A ``.json`` key
            that a ``style`` asset of a collection names holds a MapLibre style.
        documentation: Markdown text keyed by the path of a ``README.md`` or
            ``AGENTS.md``. Each file belongs to the catalog or collection in
            its directory. Every catalog and collection needs both.
        prior_managed_keys: The ``managed_keys`` of the previous plan. Each
            key that the new plan does not put becomes a delete.
        key_prefix: A prefix such as ``catalogs/demo`` for every put and
            delete key.
        spec_version: The Portolan profile version, such as ``v0.3.0``, for a
            catalog or collection that declares no profile. ``None`` gives the
            newest version that rashid bundles.
        base_url: The published URL of the catalog root directory, such as
            ``https://data.example.org/catalogs/demo``. Each document then gets
            an absolute ``self`` link, and every input ``self`` link goes. The
            URL does not depend on ``key_prefix``. An absolute asset href under
            this URL names the key after it. ``None`` leaves each input
            ``self`` link as it is.

    A translated root counts as a language root only when the root catalog
    links it with a relative ``alternate`` link of type ``application/json``.
    Rashid does not follow an absolute ``alternate`` link, so such a tree gets
    the containment links of an ordinary subdirectory.

    Raises:
        CatalogWriteError: ``spec_version`` is not a version that rashid bundles.
            ``base_url`` has no scheme or host, or has a user, a query, or a
            fragment.
        InvalidKeyError: A key or the prefix is absolute, holds ``..``, a
            backslash, a hidden directory, or an empty segment. A key starts
            with a drive such as ``C:``, on any host. Two keys or two directories of
            the plan differ only by case. A prior key names a file that the
            writer does not manage, a ``versions.json``, or an asset. A style
            or a STAC document is a ``versions.json``.
        InvalidDocumentError: A document is not the STAC object its file name
            says, has links or assets of the wrong shape, lacks a title or
            description, lacks its README.md or AGENTS.md, or is not inside
            the tree. A collection holds another collection: core.md, "Nested
            Catalogs, Flat Collections", says "A collection MUST NOT contain a
            child collection" (PORTO-CORE-004, PORTO-CORE-018). A style is not
            a JSON object, or is a STAC object. A document of type ``Feature``
            is an item under any name, as rashid reads it.
        MissingOwnerError: A documentation file has no owner.
    """
    documentation = documentation or {}
    version = newest_profile_version() if spec_version is None else spec_version
    if version not in bundled_profile_versions():
        raise CatalogWriteError(
            f"spec_version is not a profile version that rashid bundles: {spec_version!r}"
            f" (bundled: {', '.join(bundled_profile_versions())})"
        )
    base = _check_base(base_url) if base_url is not None else None
    # One trailing slash is allowed. Any other empty segment is an error.
    prefix = _check_key(key_prefix.removesuffix("/")) if key_prefix else ""
    style_keys = _style_keys(documents, base)
    styles = {_check_key(k): _copy_style(k, doc) for k, doc in documents.items() if k in style_keys}
    copies = {
        _check_key(key): _copy(key, doc, version)
        for key, doc in documents.items()
        if key not in style_keys
    }
    for key in documentation:
        _check_documentation(_check_key(key), copies)
    if "catalog.json" not in copies:
        raise InvalidDocumentError("the tree has no root catalog.json")
    assets = {
        path.casefold() for key, doc in copies.items() for path in _asset_paths(key, doc, base)
    }
    written = copies.keys() | styles.keys() | documentation.keys()
    # A prior key that the plan puts again is no delete, so only its form is checked.
    prior = {_check_key(k) if k in written else _check_prior(k, assets) for k in prior_managed_keys}
    deleted = prior - written
    _check_case(written | deleted)

    dropped = {key: _strip(key, doc, drop_self=base is not None) for key, doc in copies.items()}
    try:
        graph = CatalogGraph.from_documents(Path(), copies)
    except ValueError as exc:
        # Rashid also refuses a key that the host cannot hold, such as C:/x on Windows.
        raise InvalidKeyError(str(exc)) from exc
    for node in graph.iter("collection"):
        if graph.enclosing_collection_of(node) is not None:
            raise InvalidDocumentError(
                f"{node.path} is inside another collection, and a collection MUST NOT"
                " contain a child collection (core.md, Nested Catalogs, Flat Collections)"
            )
    links = {
        node.path.as_posix(): [
            *_self_link(base, graph, node),
            *_links(graph, node, documentation, dropped[node.path.as_posix()]),
        ]
        for node in graph.iter()
    }

    content: dict[str, tuple[bytes, str]] = {}
    for key, doc in copies.items():
        doc["links"] = [*links[key], *doc["links"]]
        text = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"
        content[key] = (text.encode(), _media_type(_kind(key, doc)))
    for key, style in styles.items():
        content[key] = ((json.dumps(style, indent=2, ensure_ascii=False) + "\n").encode(), _STYLE)
    for key, text in documentation.items():
        content[key] = (text.encode(), _MARKDOWN)

    def full(key: str) -> str:
        return f"{prefix}/{key}" if prefix else key

    # A style links to no catalog object, so every style comes first.
    order = sorted(content, key=lambda k: (k not in styles, _order(k)))
    puts = [PutOperation(full(k), *content[k]) for k in order]
    deletes = [DeleteOperation(full(k)) for k in sorted(deleted, key=_order)]
    return WritePlan(operations=(*puts, *deletes), managed_keys=tuple(sorted(content)))


def apply_plan(plan: WritePlan, sink: Sink) -> None:
    """Apply each operation of ``plan`` to ``sink`` in plan order.

    Args:
        plan: The plan from :func:`plan_catalog`.
        sink: The storage to write through.
    """
    for operation in plan.operations:
        if isinstance(operation, PutOperation):
            sink.put(operation.key, operation.content, operation.media_type)
        else:
            sink.delete(operation.key)


async def apply_plan_async(plan: WritePlan, sink: AsyncSink) -> None:
    """Await each operation of ``plan`` on ``sink`` in plan order, one at a time.

    The order is the order of :func:`apply_plan`. So a reader that starts at
    the root never meets a link to an object that is not written yet.

    Args:
        plan: The plan from :func:`plan_catalog`.
        sink: The storage to write through.
    """
    for operation in plan.operations:
        if isinstance(operation, PutOperation):
            await sink.put_async(operation.key, operation.content, operation.media_type)
        else:
            await sink.delete_async(operation.key)


class LocalSink:
    """A sink that writes into a local folder."""

    def __init__(self, root: Path) -> None:
        """Write under ``root``. The folder need not exist yet."""
        self.root = root.resolve()

    def _path(self, key: str) -> Path:
        path = self.root / key
        parent = path.parent.resolve()
        if path.name in ("", ".", "..") or not parent.is_relative_to(self.root):
            raise ValueError(f"key leaves the sink root: {key!r}")
        # Only the parent is resolved. Put and delete then act on a symlink at
        # the key itself, never on the file that the symlink points at.
        return parent / path.name

    def put(self, key: str, content: bytes, media_type: str) -> None:  # noqa: ARG002 - a file has no media type
        """Write the file atomically, so a reader never sees half of it.

        Raises:
            OSError: A directory of the key turned into a symlink after the key check.
        """
        path = self._path(key)
        if not _SAFE_WALK:
            path.parent.mkdir(parents=True, exist_ok=True)
            _replace(None, str(path), content)
            return
        self.root.mkdir(parents=True, exist_ok=True)
        fds = _open_dirs(self.root, path.parent.relative_to(self.root).parts, create=True)
        try:
            _replace(fds[-1], path.name, content)
        finally:
            _close(fds)

    def delete(self, key: str) -> None:
        """Remove the file, then each parent directory that is empty, up to the root.

        A directory behind a symlink stays. Windows keeps every directory.

        Raises:
            OSError: A directory of the key cannot open, or turned into a symlink.
        """
        path = self._path(key)
        if not _SAFE_WALK:
            path.unlink(missing_ok=True)
            return
        parts = path.parent.relative_to(self.root).parts
        try:
            fds = _open_dirs(self.root, parts, strict=True)
        except FileNotFoundError:
            return
        try:
            with suppress(FileNotFoundError):
                os.unlink(path.name, dir_fd=fds[-1])
            # A symlink in the key resolves to other directories, and those stay.
            if parts == PurePosixPath(key).parent.parts:
                _prune(fds, parts)
        finally:
            _close(fds)


class ObstoreSink:
    """A sink that writes to an obstore store: S3, GCS, Azure, local, or memory.

    It has the methods of :class:`Sink` and of :class:`AsyncSink`, so it
    works with :func:`apply_plan` and with :func:`apply_plan_async`.
    """

    def __init__(self, store: ObjectStore, attributes: Mapping[str, str] | None = None) -> None:
        """Write to ``store``. A store prefix applies before the plan's keys.

        Args:
            store: The obstore store.
            attributes: Object attributes for each put, such as
                ``{"Cache-Control": "max-age=60"}``. The media type of the
                operation sets ``Content-Type``. A ``LocalStore`` gets none.
        """
        self.store = store
        self.attributes = dict(attributes or {})

    def put(self, key: str, content: bytes, media_type: str) -> None:
        """Put the object with the attributes and its Content-Type."""
        import obstore  # Lazy, so a caller that only plans never loads obstore.

        # Catalog JSON and Markdown are small, so a single-part put is enough.
        obstore.put(self.store, key, content, attributes=self._attributes(media_type))

    async def put_async(self, key: str, content: bytes, media_type: str) -> None:
        """Put the object with the attributes and its Content-Type, without a block."""
        import obstore

        await obstore.put_async(self.store, key, content, attributes=self._attributes(media_type))

    def delete(self, key: str) -> None:
        """Delete the object. A missing object is not an error.

        Raises:
            OSError: The store gave a 404, but the object stays.
        """
        import obstore

        try:
            obstore.delete(self.store, key)
        except FileNotFoundError as exc:
            # obstore reports every 404 as FileNotFoundError. A 404 for the
            # bucket can leave the object in place, so check that it is gone.
            try:
                obstore.head(self.store, key)
            except FileNotFoundError:
                pass
            else:
                raise OSError(_still_there(key, exc)) from exc
        self._tidy(key)

    async def delete_async(self, key: str) -> None:
        """Delete the object without a block. A missing object is not an error.

        Raises:
            OSError: The store gave a 404, but the object stays.
        """
        import obstore

        try:
            await obstore.delete_async(self.store, key)
        except FileNotFoundError as exc:
            try:
                await obstore.head_async(self.store, key)
            except FileNotFoundError:
                pass
            else:
                raise OSError(_still_there(key, exc)) from exc
        self._tidy(key)

    def _attributes(self, media_type: str) -> dict[str, str]:
        from obstore.store import LocalStore

        # LocalStore refuses attributes, and a file has no Content-Type.
        if isinstance(self.store, LocalStore):
            return {}
        return {**self.attributes, "Content-Type": media_type}

    def _tidy(self, key: str) -> None:
        """Remove the empty directories that a delete leaves in a ``LocalStore`` with a prefix."""
        from obstore.store import LocalStore

        # A store without a prefix has no catalog root, so a cleanup could climb to ``/``.

        if _SAFE_WALK and isinstance(self.store, LocalStore) and self.store.prefix is not None:
            parts = PurePosixPath(key).parent.parts
            fds = _open_dirs(Path(self.store.prefix), parts)
            try:
                _prune(fds, parts)
            finally:
                _close(fds)


def _still_there(key: str, error: BaseException) -> str:
    return f"delete of {key!r} got a 404, but the object stays: {error}"


def _replace(dir_fd: int | None, path: str, content: bytes) -> None:
    """Write ``path`` through a temporary file beside it. ``dir_fd`` anchors a relative ``path``."""
    # A short fixed-length name, so a long key name still fits the limit.
    tmp = str(Path(path).with_name(f".tmp-{os.urandom(6).hex()}"))
    try:
        old = os.stat(path, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError:
        old = None
    keep = old is not None and stat.S_ISREG(old.st_mode)
    # The temporary file opens with the mode of the file it replaces, so
    # its content is never readable by more accounts than the final file.
    # A new file gets 0o666 minus the umask, as open() gives.
    mode = stat.S_IMODE(old.st_mode) if old is not None and keep else 0o666
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    fd = os.open(tmp, flags, mode, dir_fd=dir_fd)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
        if keep:
            # The umask can clear bits of the old mode. Put them back.
            os.chmod(tmp, mode, dir_fd=dir_fd)
        os.replace(tmp, path, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except BaseException:
        with suppress(FileNotFoundError):
            os.unlink(tmp, dir_fd=dir_fd)
        raise


def _open_dirs(
    root: Path, parts: Sequence[str], *, create: bool = False, strict: bool = False
) -> list[int]:
    """Open ``root``, then each of ``parts`` from its parent, never through a symlink.

    The walk stops at the first failure, or raises it with ``strict`` or ``create``.
    """
    # shortcut: without O_PATH, as on macOS, each directory needs read permission, use O_SEARCH there.
    flags = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW
    fds: list[int] = []
    try:
        fds.append(os.open(root, flags))
        for name in parts:
            if name in ("", ".", ".."):
                break
            if create:
                with suppress(FileExistsError):
                    os.mkdir(name, dir_fd=fds[-1])
            fds.append(os.open(name, flags, dir_fd=fds[-1]))
    except OSError:
        if create or strict:
            _close(fds)
            raise
    return fds


def _prune(fds: list[int], parts: Sequence[str]) -> None:
    """Remove each empty directory that ``fds`` opened, bottom-up, and never the root."""
    for depth in range(len(fds) - 1, 0, -1):
        try:
            os.rmdir(parts[depth - 1], dir_fd=fds[depth - 1])
        except OSError:
            # The directory is not empty, or another process changed it.
            return


def _close(fds: list[int]) -> None:
    for fd in fds:
        os.close(fd)


def _check_key(key: str) -> str:
    path = PurePosixPath(key)
    malformed = not key or "\\" in key
    if (
        malformed
        or path.as_posix() != key
        or path.is_absolute()
        # Windows reads C:/x and C:x as drive paths. The writer refuses them on
        # every host, so a plan does not depend on where it was made.
        or PureWindowsPath(key).drive
        or any(part in ("..", ".") or part.startswith(".") for part in path.parts)
    ):
        raise InvalidKeyError(f"key must be a relative POSIX path inside the tree: {key!r}")
    return key


def _check_case(keys: set[str]) -> None:
    """Refuse two spellings of a key or a directory that differ only by case."""
    seen: dict[str, str] = {}
    for key in sorted(keys):
        path = PurePosixPath(key)
        for spelling in (path.as_posix(), *(p.as_posix() for p in path.parents[:-1])):
            first = seen.setdefault(spelling.casefold(), spelling)
            if first != spelling:
                raise InvalidKeyError(
                    f"{first!r} and {spelling!r} differ only by case,"
                    " which is unsafe on a case-insensitive store"
                )


def _check_prior(key: str, assets: set[str]) -> str:
    """Refuse a prior key that is not writer metadata. ``assets`` holds casefolded paths.

    The checks ignore case, because a case-insensitive store reads
    ``Style.json`` and ``style.json`` as one file.
    """
    name = PurePosixPath(_check_key(key)).name
    # versions.json is the Portolan version record. The writer never manages it.
    if name.casefold() == "versions.json" or (
        not name.endswith(".json") and name not in _DOCUMENTATION
    ):
        raise InvalidKeyError(f"prior key is not catalog metadata, so it is never deleted: {key!r}")
    folded = PurePosixPath(key.casefold())
    # A directory asset, such as a Zarr store, also protects every key inside it.
    if any(path.as_posix() in assets for path in (folded, *folded.parents[:-1])):
        raise InvalidKeyError(f"prior key is an asset of the new catalog, so it stays: {key!r}")
    return key


def _asset_paths(key: str, doc: dict[str, Any], base: str | None) -> list[str]:
    """The root-relative paths that the local asset hrefs of ``doc`` name."""
    paths = (_asset_key(key, asset["href"], base) for asset in doc.get("assets", {}).values())
    return [path.as_posix() for path in paths if path is not None]


def _asset_key(key: str, href: str, base: str | None) -> PurePosixPath | None:
    """The root-relative path of a relative href, or of an absolute href under ``base``."""
    if base is not None and is_absolute_href(href):
        try:
            parts, root = urlsplit(href), urlsplit(base)
            same = _origin(parts) == _origin(root)
        except ValueError:
            return None
        if not same or not parts.path.startswith(root.path + "/"):
            return None
        # The self link encodes each name, so the path decodes from the root.
        rest = parts.path[len(root.path) + 1 :]
        # The "./" keeps a colon in the first segment from reading as a scheme.
        return resolve_local_href("catalog.json", rest if rest.startswith("/") else f"./{rest}")
    return resolve_local_href(PurePosixPath(key), href)


def _origin(parts: SplitResult) -> tuple[str, str | None, int | None]:
    """The scheme, host, and port of a URL, with the default port of http and https filled in."""
    scheme = parts.scheme.lower()
    return scheme, parts.hostname, parts.port or {"http": 80, "https": 443}.get(scheme)


def _kind(key: str, doc: object) -> str:
    # Rashid reads the type, so an item may have the id catalog or collection.
    if isinstance(doc, dict) and doc.get("type") == "Feature":
        return "item"
    return _KINDS.get(PurePosixPath(key).name, "item")


def _style_keys(documents: Mapping[str, object], base: str | None) -> set[str]:
    """The ``.json`` keys of ``documents`` that a ``style`` asset of a collection names."""
    named: set[str] = set()
    for key, doc in documents.items():
        assets = doc.get("assets") if isinstance(doc, dict) else None
        if PurePosixPath(key).name != "collection.json" or not isinstance(assets, dict):
            continue
        for asset in assets.values():
            roles = asset.get("roles") if isinstance(asset, dict) else None
            href = asset.get("href") if isinstance(asset, dict) else None
            if isinstance(roles, list) and "style" in roles and isinstance(href, str):
                path = _asset_key(key, href, base)
                if path is not None:
                    named.add(path.as_posix())
    return {
        key
        for key in named & documents.keys()
        if key.endswith(".json") and PurePosixPath(key).name not in _KINDS
    }


def _copy_style(key: str, document: object) -> dict[str, Any]:
    if PurePosixPath(key).name.casefold() == "versions.json":
        raise InvalidKeyError(f"a style must not be a versions.json: {key!r}")
    style = _json_copy(key, document)
    if not isinstance(style, dict):
        raise InvalidDocumentError(f"{key} must be a style, which is a JSON object")
    if "stac_version" in style:
        raise InvalidDocumentError(f"{key} is a STAC object, so it cannot be a style")
    return style


def _json_copy(key: str, document: object) -> Any:
    try:
        return json.loads(json.dumps(document, allow_nan=False))
    except (TypeError, ValueError) as exc:
        raise InvalidDocumentError(f"{key} is not valid JSON: {exc}") from exc


def _copy(key: str, document: object, version: str) -> dict[str, Any]:
    if not key.endswith(".json"):
        raise InvalidKeyError(f"a STAC document key must end in .json: {key!r}")
    if PurePosixPath(key).name.casefold() == "versions.json":
        raise InvalidKeyError(f"a STAC document must not be a versions.json: {key!r}")
    doc = _json_copy(key, document)
    kind = _kind(key, doc)
    expected = {"catalog": "Catalog", "collection": "Collection", "item": "Feature"}[kind]
    if not isinstance(doc, dict) or doc.get("type") != expected or "stac_version" not in doc:
        raise InvalidDocumentError(f"{key} must be a STAC {kind} with type {expected!r}")
    if kind != "item":
        # core.md, "Human-Readable Titles": a non-empty title and description.
        for field in ("title", "description"):
            if not isinstance(doc.get(field), str) or not doc[field].strip():
                raise InvalidDocumentError(f"{key} needs a non-empty {field!r}")
        extensions = doc.setdefault("stac_extensions", [])
        if not isinstance(extensions, list):
            raise InvalidDocumentError(f"{key} needs a list in 'stac_extensions'")
        if not any(isinstance(uri, str) and profile_version(uri) for uri in extensions):
            extensions.append(profile_uri(version))
    links = doc.setdefault("links", [])
    if not isinstance(links, list) or not all(
        isinstance(link, dict)
        and isinstance(link.get("rel"), str)
        and isinstance(link.get("href"), str)
        for link in links
    ):
        raise InvalidDocumentError(f"{key} needs a list of links, each with a string rel and href")
    assets = doc.get("assets", {})
    if not isinstance(assets, dict) or not all(
        isinstance(asset, dict) and isinstance(asset.get("href"), str) for asset in assets.values()
    ):
        raise InvalidDocumentError(f"{key} needs a mapping of assets, each with a string href")
    return doc


def _check_documentation(key: str, documents: Mapping[str, dict[str, Any]]) -> None:
    path = PurePosixPath(key)
    if path.name not in _DOCUMENTATION:
        raise InvalidKeyError(f"documentation must be README.md or AGENTS.md: {key!r}")
    owners = ((path.parent / name).as_posix() for name in _KINDS)
    if not any(_kind(k, documents[k]) != "item" for k in owners if k in documents):
        raise MissingOwnerError(f"{key} has no catalog.json or collection.json beside it")


def _strip(key: str, doc: dict[str, Any], *, drop_self: bool) -> list[dict[str, Any]]:
    """Drop the links the planner makes, and return them without the ``self`` links."""
    path = PurePosixPath(key)
    owned = (
        {}
        if _kind(key, doc) == "item"
        else {rel: path.parent / name for name, rel in _DOCUMENTATION.items()}
    )
    dropped: list[dict[str, Any]] = []
    kept = []
    for link in doc["links"]:
        rel, href = link["rel"], link["href"]
        if drop_self and rel == "self":
            continue
        if (rel in owned and resolve_local_href(path, href) == owned[rel]) or (
            rel in STRUCTURAL_RELS and not is_absolute_href(href)
        ):
            dropped.append(link)
        else:
            kept.append(link)
    doc["links"] = kept
    return dropped


def _links(
    graph: CatalogGraph,
    node: Node,
    documentation: Mapping[str, str],
    dropped: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    key = node.path.as_posix()
    links: list[dict[str, Any]] = []
    for expected in expected_links(graph, node):
        link: dict[str, Any] = {"rel": expected.rel, "href": expected.href, "type": expected.type}
        if expected.rel in ("child", "item"):
            link["title"] = _title(expected.target)
        if expected.rel == "collection":
            # STAC 1.1.0 item spec: a collection link requires the collection
            # field. No graph query reads this field.
            node.data["collection"] = expected.target.id
        links.append(link)
    if node.kind == "item":
        if "collection" not in {link["rel"] for link in links}:
            raise InvalidDocumentError(f"{key} is an item outside every collection")
        return carry_link_fields(node.path, links, dropped)
    for name, rel in _DOCUMENTATION.items():
        sidecar = (node.path.parent / name).as_posix()
        if sidecar not in documentation:
            raise InvalidDocumentError(f"{sidecar} is missing for {key}")
        links.append({"rel": rel, "href": f"./{name}", "type": _MARKDOWN})
    return carry_link_fields(node.path, links, dropped)


def _check_base(base_url: str) -> str:
    """Return ``base_url`` without one trailing slash, or refuse a URL that is not absolute."""
    try:
        parts = urlsplit(base_url)
    except ValueError:
        parts = None
    # A user name or password in a published self link would leak a credential.
    if (
        parts is None
        or not parts.scheme
        or not parts.hostname
        or "@" in parts.netloc
        or any(mark in base_url for mark in "?#")
    ):
        # The message leaves out the user, query, and fragment, which can hold a secret.
        # Without a host, a credential can sit in the scheme or the path, so no part shows.
        shown = (
            "an unparsable URL"
            if parts is None
            else repr(_bare(parts))
            if parts.hostname
            else "a value with no host"
        )
        raise CatalogWriteError(
            "base_url must be an absolute URL with a host, and no user, query, or"
            f" fragment: {shown}"
        )
    return base_url.removesuffix("/")


def _bare(parts: SplitResult) -> str:
    netloc = parts.netloc.rpartition("@")[2]
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def _self_link(base: str | None, graph: CatalogGraph, node: Node) -> list[dict[str, Any]]:
    """The absolute ``self`` link of ``node``. The graph path encodes each name once."""
    if base is None:
        return []
    href = f"{base}/{graph.href_path(node)}"
    return [{"rel": "self", "href": href, "type": _media_type(node.kind)}]


def _media_type(kind: str) -> str:
    return "application/geo+json" if kind == "item" else "application/json"


def _title(node: Node) -> str:
    source = node.data.get("properties") if node.kind == "item" else node.data
    title = source.get("title") if isinstance(source, dict) else None
    return title if isinstance(title, str) and title.strip() else str(node.id)


def _order(key: str) -> tuple[int, bool, str]:
    """Deeper directories first. In one directory, the object file comes last."""
    path = PurePosixPath(key)
    return (-len(path.parent.parts), path.name in _KINDS, key)
