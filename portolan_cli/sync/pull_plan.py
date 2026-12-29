"""Resolve the file ownership of local and incoming catalog snapshots."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
from collections import defaultdict
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from portolan_cli.input_hardening import validate_safe_path
from portolan_cli.sync.remote_record import REPLACED_DIR, make_local_dir
from portolan_cli.sync.upload import UnpublishedPathError
from portolan_core.checksums import compute_checksum
from portolan_core.stac_links import (
    STRUCTURAL_FILE_TYPES,
    published_files_with_types,
    validate_stac_document,
    versioned_collections,
    visible_stac_files,
)
from portolan_core.versions import VersionsFile, read_versions

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from portolan_cli.sync.report import Report


def safe_path(root: Path, href: str) -> Path:
    """Resolve a catalog-relative path, refusing traversal and unpublished paths."""
    from portolan_cli.sync.push import _security_excluded

    path = Path(href)
    if path.is_absolute() or (len(href) > 1 and href[1] == ":") or "\\" in href:
        raise ValueError(f"Absolute href not allowed: {href}")
    if ".." in path.parts:
        raise ValueError(f"Invalid href with path traversal: {href}")
    if _security_excluded(path):
        raise UnpublishedPathError(href)
    resolved = validate_safe_path(path, root)
    if _security_excluded(resolved.relative_to(root.resolve())):
        raise UnpublishedPathError(href)
    return resolved


def destination_path(root: Path, rel: str, kind: str | None) -> Path:
    """Reserve each catalog, collection and manifest filename for its own document."""
    target = safe_path(root, rel)
    resolved = target.relative_to(root.resolve())
    for path in (Path(rel), resolved):
        expected = STRUCTURAL_FILE_TYPES.get(path.name.casefold())
        if expected is not None and (kind != expected or Path(rel) != resolved):
            raise ValueError(f"Refused structural document {rel}: expected {expected}")
    return target


@dataclass(frozen=True)
class _AssetClaim:
    collection: str
    href: str
    digest: str
    incoming: bool


@dataclass
class _Tree:
    named: set[str] = field(default_factory=set)
    below: dict[str, str] = field(default_factory=dict)
    error: str | None = None


def _document_type(rel: str) -> str:
    return "Collection" if Path(rel).name == "collection.json" else "Catalog"


@dataclass
class PullPlan:
    """One ownership plan for all selected collections, indexed by resolved destination."""

    root: Path
    collections: list[str]
    refused: set[str]
    local: dict[str, VersionsFile | Exception] = field(default_factory=dict)
    remote: dict[str, VersionsFile | Exception] = field(default_factory=dict)
    assets: dict[Path, set[_AssetClaim]] = field(default_factory=lambda: defaultdict(set))
    structural: dict[Path, set[tuple[str, str]]] = field(default_factory=lambda: defaultdict(set))
    named: dict[Path, set[str]] = field(default_factory=lambda: defaultdict(set))
    documents: dict[str, bytes | None] = field(default_factory=dict)
    trees: dict[tuple[str, str, bool], _Tree] = field(default_factory=dict)
    replacing: set[str] = field(default_factory=set)
    blocked: dict[str, list[str]] = field(default_factory=dict)
    coordinate: bool = False
    coordinated: set[str] = field(default_factory=set)
    record_updates: dict[str, str] = field(default_factory=dict)
    backup_dir: Path | None = None
    backups: dict[Path, Path | None] = field(default_factory=dict)
    written: dict[Path, str] = field(default_factory=dict)
    exclude_patterns: list[str] = field(init=False)

    def __post_init__(self) -> None:
        from portolan_cli.sync.push import _get_effective_exclude_patterns

        self.exclude_patterns = _get_effective_exclude_patterns(self.root)

    def reset(self) -> None:
        """A clone retry reads fresh snapshots and document roles."""
        self.local.clear()
        self.remote.clear()
        self.assets.clear()
        self.structural.clear()
        self.named.clear()
        self.documents.clear()
        self.trees.clear()
        self.replacing.clear()
        self.blocked.clear()
        self.coordinated.clear()

    def coordinate_replacements(self) -> None:
        if not self.coordinate:
            return
        for target, claims in self.assets.items():
            old = {c.collection: c.digest for c in claims if not c.incoming}
            new = {c.collection: c.digest for c in self._active_claims(target)}
            participants = (old.keys() | new.keys()) & self.replacing
            if old and new and len(participants) > 1 and set(old.values()) != set(new.values()):
                self.coordinated.update(participants)

    def capture(self, target: Path) -> None:
        """Keep the original inode until every shared owner has installed its snapshot."""
        if target in self.backups:
            return
        if self.backup_dir is None:
            directory = self.root / REPLACED_DIR
            make_local_dir(directory)
            self.backup_dir = Path(tempfile.mkdtemp(prefix="shared-", dir=directory))
        backup = None
        if target.is_file():
            backup = self.backup_dir / target.relative_to(self.root.resolve())
            backup.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(target, backup)
            except OSError:
                shutil.copy2(target, backup)
        self.backups[target] = backup

    def finish_coordinated(self, keep: bool, report: Report) -> None:
        """Restore the prior snapshots if an owner failed, keeping backups on rollback errors."""
        failed = False
        if not keep:
            self.replacing.difference_update(self.coordinated)
            for target, backup in reversed(self.backups.items()):
                try:
                    if target not in self.written:
                        continue
                    if not target.is_file() or compute_checksum(target) != self.written[target]:
                        raise OSError("the file changed during rollback")
                    if backup is None:
                        target.unlink()
                    else:
                        backup.replace(target)
                except OSError as error:
                    report(
                        "error", f"Could not restore {target}: {error}. Backups: {self.backup_dir}"
                    )
                    failed = True
        if self.backup_dir is not None and not failed:
            shutil.rmtree(self.backup_dir)

    def read_local(self) -> None:
        for collection in sorted(set(self.collections) | set(versioned_collections(self.root))):
            try:
                target = destination_path(self.root, f"{collection}/versions.json", "versions")
                versions = read_versions(target)
            except FileNotFoundError:
                continue
            except (OSError, ValueError) as error:
                self.local[collection] = error
            else:
                self.local[collection] = versions
                self.add_snapshot(collection, versions, incoming=False)
        self._local_documents()

    def add_snapshot(self, collection: str, versions: VersionsFile, *, incoming: bool) -> None:
        current = versions.current_snapshot
        if current is None:
            return
        for asset in current.assets.values():
            with suppress(ValueError, OSError):
                target = safe_path(self.root, asset.href)
                self.assets[target].add(_AssetClaim(collection, asset.href, asset.sha256, incoming))

    def _claim_document(self, rel: str, kind: str) -> Path:
        target = safe_path(self.root, rel)
        self.structural[target].add((rel, kind))
        return target

    def _names(
        self, content: bytes, rel: str, kind: str, in_collection: bool, *, local: bool = False
    ) -> _Tree:
        document = json.loads(content)
        if not local:
            document = validate_stac_document(document, kind)
        elif not isinstance(document, dict):
            raise ValueError(f"Invalid local STAC document: {rel}")
        named, below = published_files_with_types(document, rel, in_collection=in_collection)
        named = {name for name in named if "*" not in name}
        for name in named:
            with suppress(ValueError, OSError):
                self.named[safe_path(self.root, name)].add(name)
        return _Tree(named, below)

    def _local_documents(self) -> None:
        pending = [
            (
                path.relative_to(self.root).as_posix(),
                _document_type(path.name),
                path.name == "collection.json",
            )
            for path in visible_stac_files(self.root)
        ]
        visited: set[tuple[str, str, bool]] = set()
        while pending:
            rel, kind, inside = key = pending.pop()
            if key in visited:
                continue
            visited.add(key)
            with suppress(ValueError, OSError, RecursionError):
                self._claim_document(rel, kind)
                path = destination_path(self.root, rel, kind)
                tree = self._names(path.read_bytes(), rel, kind, inside, local=True)
                pending.extend((name, role, inside) for name, role in tree.below.items())

        # An existing unlinked canonical item is also a document, unless the
        # current local manifest already identifies it as an asset.
        for collection in self.local:
            for path in (self.root / collection).glob("*/*.json"):
                if path.stem != path.parent.name:
                    continue
                rel = path.relative_to(self.root).as_posix()
                with suppress(ValueError, OSError, RecursionError):
                    target = safe_path(self.root, rel)
                    if target not in self.assets and path.is_file():
                        validate_stac_document(json.loads(target.read_bytes()), "Feature")
                        self._claim_document(rel, "Feature")

    async def read_remote_documents(
        self,
        roots: Iterable[str],
        fetch: Callable[[str], Awaitable[bytes]],
        concurrency: int,
    ) -> None:
        """Discover structural roles and named paths before any snapshot bytes are installed."""
        pending = {(rel, _document_type(rel), _document_type(rel) == "Collection") for rel in roots}
        semaphore = asyncio.Semaphore(concurrency)
        loads: dict[str, asyncio.Task[bytes]] = {}

        async def load(rel: str) -> bytes:
            async with semaphore:
                return await fetch(rel)

        async def read(key: tuple[str, str, bool]) -> tuple[tuple[str, str, bool], _Tree]:
            rel, kind, inside = key
            try:
                self._claim_document(rel, kind)
                self.destination(rel, kind)
                if rel not in loads:
                    loads[rel] = asyncio.create_task(load(rel))
                content = await loads[rel]
                tree = self._names(content, rel, kind, inside)
                self.documents[rel] = content
                return key, tree
            except UnpublishedPathError:
                self.refused.add(rel)
                return key, _Tree()
            except FileNotFoundError:
                self.documents[rel] = None
                return key, _Tree(
                    error=f"Required document not found: {rel}"
                    if inside or kind == "Feature"
                    else None
                )
            except Exception as error:
                return key, _Tree(error=str(error))

        while pending:
            keys = sorted(pending - self.trees.keys())
            if not keys:
                break
            pending.clear()
            for key, tree in await asyncio.gather(*(read(key) for key in keys)):
                self.trees[key] = tree
                pending.update((name, role, key[2]) for name, role in tree.below.items())

    def _active_claims(self, target: Path) -> set[_AssetClaim]:
        return {
            claim
            for claim in self.assets.get(target, ())
            if claim.incoming == (claim.collection in self.replacing)
        }

    def _named_claims(self, target: Path) -> set[_AssetClaim]:
        # A named download reads remote bytes even when we retain the local snapshot.
        return self._active_claims(target) | {c for c in self.assets.get(target, ()) if c.incoming}

    def destination(self, rel: str, kind: str | None, collection: str | None = None) -> Path:
        target = destination_path(self.root, rel, kind)
        if kind in {"Catalog", "Collection", "Feature"}:
            from portolan_cli.sync.push import _matches_exclude_pattern

            root = self.root.resolve()
            if any(
                _matches_exclude_pattern(path, pattern, root)
                for path in (root / rel, target)
                for pattern in self.exclude_patterns
            ):
                raise ValueError(f"Refused excluded structural document: {rel}")
        claims = self.assets.get(target, set())
        roles = self.structural.get(target, set())
        names = self.named.get(target, set())
        if kind == "asset":
            if roles:
                raise ValueError(f"Refused asset overwrite of STAC document: {rel}")
            if names - {claim.href for claim in claims}:
                raise ValueError(f"Conflicting named-file alias for manifest asset: {rel}")
            self._check_asset_claims(rel, target, collection, claims)
        elif kind is None:
            if roles:
                raise ValueError(f"Refused named-file overwrite of STAC document: {rel}")
            if self._named_claims(target) or any(claim.href != rel for claim in claims):
                raise ValueError(f"Refused named-file overwrite of manifest asset: {rel}")
            if names - {rel}:
                raise ValueError(f"Conflicting named-file aliases: {rel}")
        elif claims or roles - {(rel, kind)} or names - {rel}:
            raise ValueError(f"Conflicting structural document destination: {rel}")
        return target

    def _check_asset_claims(
        self, rel: str, target: Path, collection: str | None, claims: set[_AssetClaim]
    ) -> None:
        final = {c.digest for c in self._active_claims(target)}
        local = {c.digest for c in claims if not c.incoming and c.collection == collection}
        incoming = {c.digest for c in claims if c.incoming and c.collection == collection}
        if len(final) > 1 or len(local) > 1 or len(incoming) > 1:
            raise ValueError(f"Conflicting manifest checksums at resolved destination: {rel}")

    def wanted(self, files: set[str]) -> set[str]:
        """Exclude named references to exact manifest hrefs; reject aliases at the writer."""
        wanted = set()
        for rel in files:
            try:
                target = safe_path(self.root, rel)
            except ValueError:
                wanted.add(rel)
                continue
            active = self._named_claims(target)
            if not any(claim.href == rel for claim in active):
                wanted.add(rel)
        return wanted

    def validate_collection(self, collection: str, roots: list[str], report: Report) -> bool:
        """Check every selected asset and structural or named destination before writes."""
        ok = True
        for manifest in (self.local.get(collection), self.remote.get(collection)):
            if not isinstance(manifest, VersionsFile) or manifest.current_snapshot is None:
                continue
            for asset in manifest.current_snapshot.assets.values():
                try:
                    self.destination(asset.href, "asset", collection)
                except UnpublishedPathError:
                    self.refused.add(asset.href)
                except (ValueError, OSError) as error:
                    report("error", str(error))
                    ok = False
        return self.validate_tree(roots, report) and ok

    def validate_tree(
        self,
        roots: list[str],
        report: Report,
    ) -> bool:
        pending = [(rel, _document_type(rel), _document_type(rel) == "Collection") for rel in roots]
        visited: set[tuple[str, str, bool]] = set()
        named: set[str] = set()
        ok = True
        while pending:
            rel, kind, inside = key = pending.pop()
            if key in visited:
                continue
            visited.add(key)
            tree = self.trees.get(key, _Tree())
            try:
                self.destination(rel, kind)
                if tree.error:
                    raise ValueError(tree.error)
            except UnpublishedPathError:
                self.refused.add(rel)
                continue
            except (ValueError, OSError) as error:
                report("error", f"Failed to download {rel}: {error}")
                ok = False
            named.update(tree.named)
            pending.extend((name, role, inside) for name, role in tree.below.items())
        files = self.wanted(named - {rel for rel, _, _ in visited})
        for rel in sorted(files):
            try:
                self.destination(rel, None)
            except UnpublishedPathError:
                self.refused.add(rel)
            except (ValueError, OSError) as error:
                report("error", f"Failed to download {rel}: {error}")
                ok = False
        return ok
