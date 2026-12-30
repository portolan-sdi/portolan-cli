"""Resolve the file ownership of local and incoming catalog snapshots."""

from __future__ import annotations

import asyncio
import hashlib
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
from portolan_core.checksums import compute_checksum, normalized_sha256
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
    if href.startswith("/") or (len(href) > 1 and href[1] == ":") or "\\" in href:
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
    installed: set[str] = field(default_factory=set)
    deferred_named: set[str] = field(default_factory=set)
    blocked: dict[str, list[str]] = field(default_factory=dict)
    coordinate: bool = False
    coordinated: set[str] = field(default_factory=set)
    record_updates: dict[str, str] = field(default_factory=dict)
    backup_dir: Path | None = None
    backups: dict[Path, Path | None] = field(default_factory=dict)
    written: dict[Path, str] = field(default_factory=dict)
    retained: set[Path] = field(default_factory=set)
    document_baseline: dict[Path, str | None] = field(default_factory=dict)
    remote_url: str = ""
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
        self.document_baseline.clear()
        self.retained.clear()
        self.trees.clear()
        self.replacing.clear()
        self.installed.clear()
        self.deferred_named.clear()
        self.blocked.clear()
        self.coordinated.clear()

    def coordinate_replacements(self) -> None:
        if not self.coordinate:
            return
        unreadable = {c for c, manifest in self.local.items() if isinstance(manifest, Exception)}
        blocked: set[str] = set()
        for target, claims in self.assets.items():
            old = {c.collection: c.digest for c in claims if not c.incoming}
            new = {c.collection: c.digest for c in self._active_claims(target)}
            owners = {c.collection for c in claims}
            participants = owners & self.replacing
            if new and set(old.values()) != set(new.values()):
                if owners & unreadable:
                    blocked.update(participants)
                if len(participants) > 1:
                    self.coordinated.update(participants)
        if self.coordinated and not unreadable:
            try:
                self._current_claims(lambda *_: None, initial=True)
            except (OSError, ValueError, RuntimeError) as error:
                for collection in self.coordinated:
                    self.blocked[collection] = [f"Could not establish local ownership: {error}"]
                self.replacing.difference_update(self.coordinated)
                self.coordinated.clear()
        if unreadable:
            blocked.update(self.coordinated)
            for collection in blocked:
                self.blocked[collection] = [
                    f"Could not establish shared asset ownership: {', '.join(sorted(unreadable))}"
                ]
            self.replacing.difference_update(blocked)
            self.coordinated.difference_update(blocked)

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

    def finish_coordinated(self, keep: bool, report: Report) -> list[str]:
        """Restore the prior snapshots if an owner failed, keeping backups on rollback errors."""
        problems: list[str] = []

        if not keep:
            self.replacing.difference_update(self.coordinated)
            manifests = {target for target in self.backups if target.name == "versions.json"}
            for target in sorted(manifests):
                self._restore(target, set(), problems)
            protected = self._current_claims(report) if self.written.keys() - manifests else {}
            structural = (self.backups.keys() & self.structural.keys()) - manifests
            for target in sorted(
                structural,
                key=lambda path: (
                    any(kind == "Feature" for _, kind in self.structural[path]),
                    len(path.parts),
                    path,
                ),
            ):
                self._restore(target, protected.get(target, set()), problems)
                if target in self.retained:
                    protected = self._current_claims(report)
            for target in reversed(self.backups):
                if target not in manifests and target not in structural:
                    self._restore(target, protected.get(target, set()), problems)
        if self.backup_dir is not None and not problems:
            try:
                shutil.rmtree(self.backup_dir)
            except OSError as error:
                problems.append(f"Could not remove backups {self.backup_dir}: {error}")
        for problem in problems:
            report("error", problem)
        return problems

    def _restore(self, target: Path, claims: set[str | None], problems: list[str]) -> None:
        if target not in self.written:
            return
        try:
            if not target.is_file() or compute_checksum(target) != self.written[target]:
                raise OSError("the file changed during rollback")
            backup = self.backups[target]
            if claims:
                if claims == {self.written[target]}:
                    raise OSError("a newer manifest references this asset")
                if backup is None or claims != {compute_checksum(backup)}:
                    raise OSError("current manifest ownership conflicts or could not be verified")
            if backup is None:
                target.unlink()
            else:
                backup.replace(target)
        except (OSError, ValueError) as error:
            self.retained.add(target)
            problems.append(f"Could not restore {target}: {error}. Backups: {self.backup_dir}")

    def _current_claims(
        self, report: Report, *, initial: bool = False
    ) -> dict[Path, set[str | None]]:
        """Collect current manifest digests and dependencies of surviving document edits."""
        tracked: dict[Path, set[str | None]] = defaultdict(set)
        changed_targets: set[Path] = set()
        surviving: dict[str, bool] = {}
        try:
            for collection in sorted(set(versioned_collections(self.root)) | self.local.keys()):
                current = read_versions(
                    destination_path(self.root, f"{collection}/versions.json", "versions")
                )
                changed = current != self.local.get(collection)
                surviving[collection] = changed
                if initial and changed:
                    raise ValueError(f"Local manifest changed during planning: {collection}")
                if current.current_snapshot is None:
                    continue
                for asset in current.current_snapshot.assets.values():
                    try:
                        target = safe_path(self.root, asset.href)
                    except UnpublishedPathError:
                        continue
                    digest = normalized_sha256(asset.sha256)
                    if digest is None:
                        raise ValueError(f"Invalid manifest asset entry: {asset.href}")
                    tracked[target].add(digest)
                    if changed:
                        changed_targets.add(target)
            documents, named = self._current_documents(surviving, initial=initial)
        except (OSError, ValueError, RuntimeError) as error:
            if initial:
                raise
            report(
                "error", f"Could not recheck current manifest ownership during rollback: {error}"
            )
            return {target: {None} for target in self.written}
        # A changed manifest can constrain restoring the exact pre-write asset state.
        protected = defaultdict(set, {target: tracked[target] for target in changed_targets})
        for target in named - tracked.keys():
            protected.setdefault(target, {None})
        for target in documents:
            protected[target].add(None)
        return protected

    def _current_documents(
        self, collections: dict[str, bool], *, initial: bool = False
    ) -> tuple[set[Path], set[Path]]:
        """Walk changed documents and the dependencies their surviving links name."""
        from portolan_cli.sync.transport import _relative_document_hrefs

        documents: set[Path] = set()
        named: set[Path] = set()
        pending = [
            (f"{c}/collection.json", "Collection", True, changed, False)
            for c, changed in collections.items()
        ]
        root = self.root.resolve()
        if (root / "catalog.json").is_file() or root / "catalog.json" in self.document_baseline:
            pending.append(("catalog.json", "Catalog", False, False, False))
        for collection, changed in collections.items():
            for parent in Path(collection).parents:
                rel = (parent / "catalog.json").as_posix()
                if (root / rel).is_file() or root / rel in self.document_baseline:
                    pending.append((rel, "Catalog", False, changed, False))
        pending.extend(
            (rel, kind, kind != "Catalog", True, False)
            for target in self.retained
            for rel, kind in self.structural.get(target, ())
        )
        visited: set[tuple[Path, bool, bool, bool]] = set()
        while pending:
            rel, kind, inside, protect, from_own_write = pending.pop()
            try:
                target = destination_path(self.root, rel, kind)
            except UnpublishedPathError:
                continue
            visit = (target, inside, protect, from_own_write)
            if visit in visited:
                continue
            visited.add(visit)
            try:
                content = target.read_bytes()
            except (FileNotFoundError, NotADirectoryError):
                if initial:
                    self.document_baseline[target] = None
                # An unedited parent will roll back its link to an unwritten child.
                elif self.document_baseline.get(target) is not None or (
                    not from_own_write and (protect or target not in self.document_baseline)
                ):
                    raise
                continue
            document = validate_stac_document(json.loads(content), kind)
            digest = hashlib.sha256(content).hexdigest()
            if initial:
                self.document_baseline[target] = digest
            edited = (
                not initial
                and digest != self.document_baseline.get(target)
                and (digest != self.written.get(target) or target in self.retained)
            )
            protect = protect or edited
            files, below = published_files_with_types(
                _relative_document_hrefs(document, rel, root=self.root, remote_url=self.remote_url),
                rel,
                in_collection=inside,
                catalog_children=(edited or target in self.retained) and not inside,
            )
            from_own_write = (
                not protect
                and not initial
                and target not in self.retained
                and digest == self.written.get(target)
            )
            pending.extend(
                (name, role, inside or role == "Collection", protect, from_own_write)
                for name, role in below.items()
            )
            if protect:
                documents.add(target)
                for name in files:
                    if "*" not in name:
                        with suppress(UnpublishedPathError):
                            named.add(safe_path(self.root, name))
        return documents, named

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
        from portolan_cli.sync.transport import _relative_document_hrefs

        document = _relative_document_hrefs(
            document, rel, root=self.root if local else None, remote_url=self.remote_url
        )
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
                content = path.read_bytes()
                self.document_baseline[path] = hashlib.sha256(content).hexdigest()
                tree = self._names(content, rel, kind, inside, local=True)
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

    def _named_claims(self, target: Path, installed: set[str] | None = None) -> set[_AssetClaim]:
        # A named download reads remote bytes even when we retain the local snapshot.
        installed = self.installed if installed is None else installed
        return {
            claim
            for claim in self.assets.get(target, ())
            if claim.incoming or claim.collection not in installed
        }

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

    def wanted(self, files: set[str], *, defer: bool = False) -> set[str]:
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
            elif defer and not any(claim.incoming for claim in active):
                self.deferred_named.add(rel)
        return wanted

    def released_named(self) -> set[str]:
        """Named files withheld until every old owner installed its replacement."""
        ready = self.wanted(self.deferred_named)
        self.deferred_named.difference_update(ready)
        return ready

    def retired_asset_digest(self, target: Path, installed: set[str] | None = None) -> str | None:
        installed = self.installed if installed is None else installed
        if self._named_claims(target, installed):
            return None
        digests = {
            normalized_sha256(claim.digest)
            for claim in self.assets.get(target, ())
            if not claim.incoming and claim.collection in installed
        }
        if len(digests) > 1 or None in digests:
            raise ValueError(f"Could not establish retired asset checksum: {target}")
        return next(iter(digests), None)

    def retired_baselines(
        self, collections: set[str], recorded: Callable[[str], str | None]
    ) -> dict[str, str]:
        """Record the last tracked digest of released named files."""
        installed = self.installed | collections
        baselines = {}
        for collection in collections:
            local = self.local.get(collection)
            if not isinstance(local, VersionsFile) or local.current_snapshot is None:
                continue
            for asset in local.current_snapshot.assets.values():
                with suppress(UnpublishedPathError):
                    target = safe_path(self.root, asset.href)
                    if target not in self.named and recorded(asset.href) is None:
                        continue
                    digest = self.retired_asset_digest(target, installed)
                    if digest is not None:
                        baselines[asset.href] = digest
        return baselines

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
