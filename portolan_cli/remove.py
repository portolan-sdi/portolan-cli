"""Remove items and files from a Portolan catalog."""

from __future__ import annotations

import glob
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from portolan_cli.discovery import get_sidecars
from portolan_cli.partitioning import item_file_count, lower_file_count
from portolan_cli.report import emit
from portolan_cli.viz.thumbnail import thumbnail_path_for
from portolan_core.collection_facts import read_object
from portolan_core.constants import (
    GEOSPATIAL_EXTENSIONS,
    PORTOLAN_DIR,
    ROLE_THUMBNAIL,
    SIDECAR_PATTERNS,
)
from portolan_core.json_io import write_json_atomic
from portolan_core.run_state import RunState
from portolan_core.stac_links import (
    ItemFile,
    ItemIndex,
    catalog_collections,
    data_asset_key,
    local_file,
    owned_asset_index,
    versioned_collections,
)
from portolan_core.versions import (
    Version,
    read_versions,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from portolan_cli.finalization import ParquetFacts

logger = logging.getLogger(__name__)

VERSIONS_FILENAME = "versions.json"

#: Files that Portolan writes and that no asset names.
_GENERATED_NAMES = frozenset(
    {VERSIONS_FILENAME, "README.md", "AGENTS.md", "metadata.yaml", "items.parquet"}
)


class SafetyError(Exception):
    """A removal that deletes files and has no ``force``."""


def require_force(*, keep: bool, dry_run: bool, force: bool) -> None:
    """Refuse a removal that deletes files when ``force`` is not set."""
    if not (keep or dry_run or force):
        raise SafetyError(
            "Destructive rm requires --force flag. "
            "Use --keep to preserve files, or --dry-run to preview."
        )


def _identity(path: Path) -> Path:
    """The absolute path of an entry. Only its directory resolves, so a symlink stays itself."""
    return path.parent.resolve() / path.name if path.is_symlink() else path.resolve()


def _is_tree(path: Path) -> bool:
    return path.is_dir() and not path.is_symlink()


def _gather_removable_files(path: Path) -> list[Path]:
    """The files below a directory, or a file itself. A symlink counts as a file."""
    if _is_tree(path):
        return [f for f in path.rglob("*") if f.is_symlink() or f.is_file()]
    return [path]


def _resolve_collection_dir(file_path: Path, catalog_root: Path) -> Path | None:
    """Find the collection directory that owns ``file_path``."""
    root = catalog_root.resolve()
    current = _identity(file_path).parent
    while current != root:
        if (current / "collection.json").exists() or (current / "versions.json").exists():
            return current
        parent = current.parent
        if parent == current:
            # Reached the filesystem root without passing through catalog_root.
            return None
        current = parent
    return None


@dataclass
class _Removal:
    """What one target of ``rm`` takes with it."""

    named: list[Path]
    """The files that the target names."""
    generated: list[Path]
    """Files that Portolan wrote for the target only: its item, thumbnail, and sidecars."""
    untracked: list[Path]
    """Files that stay on disk, but that no document names after the removal."""
    documents: list[Path]
    """The STAC documents that stay and can name a removed file."""
    collections: set[Path]
    """Collection directories that may need version and metadata updates."""
    successors: dict[Path, list[Path]]
    """Each item that stays without its primary file, with the data files that can replace it."""

    @property
    def gone(self) -> list[Path]:
        """Each path that no document may name after the removal."""
        return [*self.named, *self.generated]


def _references_to(file: Path, by_file: dict[Path, list[ItemFile]]) -> list[ItemFile]:
    """Look up a resolved asset without following an unresolvable removal target."""
    try:
        return by_file.get(file.resolve(), [])
    except (OSError, ValueError, RuntimeError):
        return []


def _plan_removal(target: Path, collection_dir: Path, state: RunState) -> _Removal:
    """Find what goes with ``target``. This reads the catalog and changes nothing."""
    named = [target, *_gather_removable_files(target)] if _is_tree(target) else [target]
    above: list[Path] = []
    for directory in target.parents:
        if directory == state.catalog_root.resolve():
            break
        above.append(directory)
    # An item that a data provider shipped is a data file. It stays as it is.
    by_file, by_id = owned_asset_index(state.owned_item_paths())
    indexed = {item.path: item for item in by_id.values()}
    indexed.update({item.path: item for references in by_file.values() for item in references})
    gone = set(named)
    derived = _derived_files(target)
    found = {path: item for path, item in indexed.items() if path.parent in above}
    for file in gone | set(derived):
        for item in _references_to(file, by_file):
            found[item.path] = item
    primary_files = {
        primary for item in indexed.values() if (primary := item.primary_file()) is not None
    }
    lost = [item for item in found.values() if _loses_its_data(item, gone, primary_files)]
    kept = [item.path for item in found.values() if item not in lost and item.path not in gone]
    successors = {
        item.path: _own_data(item, gone, primary_files)
        for item in found.values()
        if item.path in kept
        and item.primary is not None
        and item.primary not in _without(item.path.parent, item.assets, gone)
    }
    used = {file for path in kept if path not in successors for file in _asset_files(path)}
    # The thumbnail of an item shows its primary file.
    used |= {
        f for path in successors for f in _asset_files(path) if f != thumbnail_path_for(target)
    }
    generated = [item.path for item in lost if item.path not in gone]
    companions = {file for item in lost for file in _asset_files(item.path)}
    # Other linked items may share the sidecars or companions of an item being removed.
    used.update(
        file
        for file in companions | set(derived)
        if any(item.path not in found for item in _references_to(file, by_file))
    )
    generated += [f for f in derived if f not in used and f not in gone]
    collections: set[Path] = set()
    for path in gone:
        collections.update(state.item_collections(path))
    for item in found.values():
        if _without(item.path.parent, item.assets, gone | set(generated)) != item.assets:
            collections.update(state.item_collections(item.path))
    for directory in above:
        if directory in collections:
            continue
        if _collection_names(directory, gone | set(generated), state):
            collections.add(directory)
    if not collections:
        collections.add(collection_dir)
    collection_paths = [directory / "collection.json" for directory in sorted(collections)]
    documents = [*kept, *collection_paths]
    companions -= (
        used
        | gone
        | set(generated)
        | {file for path in collection_paths for file in _asset_files(path)}
    )
    return _Removal(
        named,
        list(dict.fromkeys(generated)),
        sorted(file for file in companions if file.is_relative_to(state.catalog_root.resolve())),
        documents,
        collections,
        successors,
    )


def _collection_names(directory: Path, files: set[Path], state: RunState) -> bool:
    """Whether a collection or its latest version names a file being removed."""
    if files & _asset_files(directory / "collection.json"):
        return True
    if not (directory / VERSIONS_FILENAME).is_file():
        return False
    return any(
        _matching_asset_keys(files, version, state.catalog_root)
        for version in state.versions(directory).versions[-1:]
    )


def _derived_files(target: Path) -> list[Path]:
    """The thumbnail and the sidecars of a data file, unless another file on disk can own them."""
    suffix = target.suffix.lower()
    if suffix not in GEOSPATIAL_EXTENSIONS or target.is_symlink():
        return []
    others = [
        other.suffix.lower()
        for other in target.parent.glob(f"{glob.escape(target.stem)}.*")
        if other != target and other.stem == target.stem
    ]
    shared = {extension for other in others for extension in SIDECAR_PATTERNS.get(other, ())}
    found = [
        sidecar
        for sidecar in get_sidecars(target)
        if sidecar.name[len(target.stem) :] not in shared
    ]
    thumbnail = thumbnail_path_for(target)
    if thumbnail.is_file() and not GEOSPATIAL_EXTENSIONS & set(others):
        found.append(thumbnail)
    return found


def _trees_of(target: Path, root: Path) -> list[Path]:
    """The directories that ``rm`` of a directory takes. For the root, the collections."""
    if target != root:
        return [target] if _is_tree(target) and target.is_relative_to(root) else []
    collections = [*catalog_collections(root), *versioned_collections(root)]
    found = sorted({root / name for name in collections})
    # A collection below another one goes with it.
    return [path for path in found if not set(path.parents) & set(found)]


def _remove_target(
    target: Path, *, state: RunState, keep: bool, dry_run: bool, counts: dict[Path, int]
) -> tuple[list[Path], list[Path]]:
    """Remove one file or directory. Returns the files that went, and the files it skipped."""
    root = state.catalog_root.resolve()
    target = _identity(target)
    parts = target.relative_to(root).parts if target.is_relative_to(root) else ()
    if not parts and target == root:
        results = [
            _remove_target(child, state=state, keep=keep, dry_run=dry_run, counts=counts)
            for child in _trees_of(target, root)
        ]
        return [f for done, _ in results for f in done], [f for _, no in results for f in no]
    if not parts or (len(parts) == 1 and not _is_tree(target)):
        return [], _gather_removable_files(target)

    collection_dir = _resolve_collection_dir(target, root) or root / parts[0]
    plan = _plan_removal(target, collection_dir, state)
    before = {
        directory: item_file_count(directory)
        for directory in plan.collections
        if not dry_run and directory not in counts
    }
    if not target.exists() and not target.is_symlink():
        result = _forget_missing_file(target, plan, state=state, keep=keep, dry_run=dry_run)
        if result[0]:
            counts.update(before)
        return result

    counts.update(before)
    files = [path for path in plan.named if not _is_tree(path)]
    # Without the primary file its sidecars mean nothing, so they leave the version with it.
    sidecars = [] if _is_tree(target) else get_sidecars(target)
    if keep:
        gone = [*plan.named, *(f for f in sidecars if f in plan.generated)]
        if not dry_run:
            _untrack(target, plan.collections, gone, root)
        return [path for path in gone if not _is_tree(path)], []
    if not dry_run:
        _untrack(target, plan.collections, [*plan.gone, *plan.untracked], root)
        for path in plan.documents:
            _drop_assets(path, plan.gone)
        for path in [*files, *plan.generated]:
            # missing_ok handles another process that deletes the file first.
            path.unlink(missing_ok=True)
        _describe_successors(plan, state)
        _prune_empty_directories(target, root)
        _tell_untracked(plan, root)
    return [*files, *plan.generated], []


def _untrack(target: Path, collection_dirs: set[Path], gone: list[Path], root: Path) -> None:
    """Record one version without ``gone`` in the collection, and in each one below ``target``."""
    below = [path for path in gone if path.name == VERSIONS_FILENAME]
    for path in dict.fromkeys([*(d / VERSIONS_FILENAME for d in sorted(collection_dirs)), *below]):
        _remove_from_versions(target, path, gone, catalog_root=root)


def _prune_empty_directories(target: Path, root: Path) -> None:
    """Remove ``target`` and the directories around it that hold nothing any more."""
    below = [d for d in target.rglob("*") if _is_tree(d)] if _is_tree(target) else []
    for directory in sorted(below, key=lambda d: len(d.parts), reverse=True):
        if not any(directory.iterdir()):
            directory.rmdir()
    for directory in (target, *target.parents):
        if directory == root or (_is_tree(directory) and any(directory.iterdir())):
            break
        if _is_tree(directory):
            directory.rmdir()


def _describe_successors(plan: _Removal, state: RunState) -> None:
    """Describe each item that lost its primary file from the next data file that it has."""
    from portolan_cli.preparation import describe_again

    for item_path, files in plan.successors.items():
        collection_dir = min(state.item_collections(item_path))
        local = [file for file in files if file.is_relative_to(collection_dir) and file.exists()]
        if not any(describe_again(item_path, file, collection_dir, state) for file in local):
            name = item_path.relative_to(state.catalog_root.resolve()).as_posix()
            emit("warn", f"{name} still describes the removed file. Run portolan add --force")


def _tell_untracked(plan: _Removal, root: Path) -> None:
    for path in plan.untracked:
        emit(
            "info",
            f"Stopped tracking {path.relative_to(root).as_posix()}: no item names it now. "
            "The file stays on disk",
        )


def _forget_missing_file(
    target: Path,
    plan: _Removal,
    *,
    state: RunState,
    keep: bool,
    dry_run: bool,
) -> tuple[list[Path], list[Path]]:
    """Drop a file that is gone from the metadata. With ``keep``, its item stays as it is."""
    root = state.catalog_root.resolve()
    collection_paths = [directory / "collection.json" for directory in plan.collections]
    documents = collection_paths if keep else plan.documents
    # A sidecar can hold data of its own, so one that outlives its file stays on disk.
    sidecars = [f for f in get_sidecars(target) if f in plan.generated]
    generated = [] if keep else [f for f in plan.generated if f not in sidecars]
    named = [path for path in plan.documents if path not in collection_paths] + [
        path for path in plan.generated if path.suffix == ".json"
    ]
    items = [path for path in named if _drop_assets(path, [target], dry_run=True)]
    from portolan_cli.stac_parquet import PARQUET_FILENAME, has_mirror_asset

    known = (
        (target.name == PARQUET_FILENAME and has_mirror_asset(target.parent))
        or any(
            _file_is_tracked(target, d / VERSIONS_FILENAME, catalog_root=root)
            for d in plan.collections
        )
        or (bool(items) and not keep)
        or any(_drop_assets(path, [target], dry_run=True) for path in collection_paths)
    )
    if not known:
        return [], [target]
    if not dry_run:
        gone = [target, *sidecars, *generated]
        _untrack(target, plan.collections, gone if keep else [*gone, *plan.untracked], root)
        for path in documents:
            _drop_assets(path, gone)
        for path in generated:
            path.unlink(missing_ok=True)
        if not keep:
            _describe_successors(plan, state)
        if generated:
            _prune_empty_directories(target, root)
        if keep:
            for path in items:
                emit("info", f"Kept item {path.name}. It still names {target.name}")
        else:
            _tell_untracked(plan, root)
    return [target, *generated], []


def _loses_its_data(item: ItemFile, gone: set[Path], primary_files: set[Path]) -> bool:
    """Whether an item has no data of its own left without the files in ``gone``."""
    base_dir = item.path.parent
    left = _without(base_dir, item.assets, gone)
    if left == item.assets:
        return False
    if item.primary is None or item.primary in left:
        return all(_is_thumbnail(asset) for asset in left.values())
    return not _own_data(item, gone, primary_files) and not any(
        data_asset_key({key: asset}) is not None
        and isinstance(href := asset.get("href"), str)
        and "://" in href
        for key, asset in left.items()
    )


def _own_data(item: ItemFile, gone: set[Path], primary_files: set[Path]) -> list[Path]:
    """The data files that an item has left, without the primary files of other items."""
    candidates: list[Path] = []
    for key, asset in _without(item.path.parent, item.assets, gone).items():
        if data_asset_key({key: asset}) is None:
            continue
        file = item.asset_file(key)
        if file is not None and file not in primary_files and file not in candidates:
            candidates.append(file)
    return candidates


def _is_thumbnail(asset: object) -> bool:
    return isinstance(asset, dict) and ROLE_THUMBNAIL in (asset.get("roles") or ())


def _assets_of(path: Path) -> dict[str, Any]:
    """The assets of the STAC document at ``path``, or nothing without a document."""
    document = read_object(path)
    assets = document.get("assets") if isinstance(document, dict) else None
    return assets if isinstance(assets, dict) else {}


def _asset_files(path: Path) -> set[Path]:
    """The local files that the assets of the document at ``path`` name."""
    return _local_files(path.parent, _assets_of(path).values())


def _local_files(base_dir: Path, assets: Iterable[Any]) -> set[Path]:
    """The local files that ``assets`` name, as written and decoded."""
    hrefs = [asset.get("href") for asset in assets if isinstance(asset, dict)]
    local = [href for href in hrefs if isinstance(href, str) and href and "://" not in href]
    files: set[Path] = set()
    for href in local:
        try:
            file = local_file(base_dir, href)
            if not file.is_symlink():
                file.resolve()
            files.update({(base_dir / href).parent.resolve() / Path(href).name, file})
        except (OSError, ValueError, RuntimeError):
            logger.warning("Invalid asset href %r in %s", href, base_dir)
    return files


def _without(base_dir: Path, assets: dict[str, Any], gone: Iterable[Path]) -> dict[str, Any]:
    """The assets that name no file in ``gone``."""
    gone = set(gone)
    return {
        key: asset for key, asset in assets.items() if not gone & _local_files(base_dir, [asset])
    }


def _drop_assets(path: Path, gone: Iterable[Path], *, dry_run: bool = False) -> bool:
    """Drop each asset of the document at ``path`` that names a file in ``gone``. Whether any did."""
    assets = _assets_of(path)
    kept = _without(path.parent, assets, gone)
    if kept != assets and not dry_run:
        data = json.loads(path.read_text(encoding="utf-8"))
        data["assets"] = kept
        write_json_atomic(path, data)
    return kept != assets


def _parquet_facts_before(paths: list[Path]) -> dict[Path, ParquetFacts]:
    """The facts of each directory that can lose a Parquet file, read while the files exist."""
    from portolan_cli.finalization import read_parquet_facts

    files = [file for path in paths for file in _gather_removable_files(path)]
    found = {}
    for directory in sorted({f.parent for f in files if f.suffix.lower() == ".parquet"}):
        try:
            facts = read_parquet_facts(directory)
        except (ValueError, OSError) as exc:
            logger.warning("Cannot read the Parquet files of %s: %s", directory, exc)
            continue
        if facts is not None:
            found[directory] = facts
    return found


def remove_files(
    *,
    paths: list[Path],
    catalog_root: Path,
    keep: bool = False,
    dry_run: bool = False,
) -> tuple[list[Path], list[Path]]:
    """Remove files from Portolan catalog tracking."""
    removed: list[Path] = []
    skipped: list[Path] = []
    counts: dict[Path, int] = {}

    facts = {} if dry_run else _parquet_facts_before(paths)
    state = RunState.open(catalog_root)
    for path in paths:
        gone, left = _remove_target(path, state=state, keep=keep, dry_run=dry_run, counts=counts)
        removed += gone
        skipped += left

    if removed and not dry_run:
        from portolan_cli.finalization import refresh_table_facts
        from portolan_cli.stac_parquet import PARQUET_FILENAME, remove_mirror_from_collection
        from portolan_cli.validation.fixers import repair_written_items
        from portolan_cli.version_ops import commit_run

        for directory, before in facts.items():
            try:
                refresh_table_facts(directory, before)
            except (ValueError, OSError) as exc:
                logger.warning("Cannot count the features of %s again: %s", directory, exc)

        excluded = {
            path.parent
            for path in removed
            if path.name == PARQUET_FILENAME and path.parent in counts
        }
        if not keep:
            for directory in excluded:
                remove_mirror_from_collection(directory)

        for result in repair_written_items(
            catalog_root,
            removed,
            dry_run=False,
            state=state,
            owned_items=state.owned_item_paths(),
            collections=set(counts),
            mirror_exclusions=excluded,
        ):
            if not result.success:
                logger.warning("%s: %s", result.file_path, result.message)
        for owner, count in counts.items():
            lower_file_count(owner, count)
        if state.staged():
            commit_run(state)

    return list(dict.fromkeys(removed)), list(dict.fromkeys(skipped))


@dataclass(frozen=True)
class RemoveResult:
    """The outcome of ``portolan rm``."""

    removed: list[Path]
    skipped: list[Path]
    kept_on_disk: bool
    dry_run: bool
    untracked: list[Path]

    def to_dict(self) -> dict[str, Any]:
        """Serialize the result as the ``rm`` envelope data."""
        return {
            "removed": [str(p) for p in self.removed],
            "skipped": [str(p) for p in self.skipped],
            "kept_on_disk": self.kept_on_disk,
            "dry_run": self.dry_run,
            "untracked": [str(p) for p in self.untracked],
        }


def untracked_files(target: Path, catalog_root: Path) -> list[Path]:
    """The files that ``rm`` of a directory takes and that no version or STAC document names."""
    root = catalog_root.resolve()
    state = RunState.open(root)
    return [
        file
        for tree in _trees_of(_identity(target), root)
        for file in _untracked(tree, root, state)
    ]


def _untracked(target: Path, root: Path, state: RunState) -> list[Path]:
    files = [f for f in _gather_removable_files(target) if PORTOLAN_DIR not in f.parts]
    owner = _resolve_collection_dir(target, root)
    documents = {f for f in files if f.name in ("catalog.json", "collection.json")}
    documents |= {
        item.path
        for directory in {f.parent for f in files}
        for item in ItemIndex(directory, owns=state.owns_item).items.values()
    }
    known = set(documents) | {f for f in files if f.name in _GENERATED_NAMES}
    if owner is not None:
        documents.add(owner / "collection.json")
    for document in documents:
        known |= _asset_files(document)
    versions = [f for f in files if f.name == VERSIONS_FILENAME]
    for path in [*versions, *([owner / VERSIONS_FILENAME] if owner else [])]:
        latest = read_versions(path).versions[-1:] if path.is_file() else []
        known |= {root / asset.href for version in latest for asset in version.assets.values()}
    # An asset can be a directory, such as a FileGDB.
    return sorted(f for f in files if f not in known and not known & set(f.parents))


def remove_path(
    path: Path,
    *,
    catalog_root: Path,
    keep: bool = False,
    dry_run: bool = False,
    force: bool = False,
) -> RemoveResult:
    """Remove one file or directory from the catalog."""
    require_force(keep=keep, dry_run=dry_run, force=force)
    untracked = [] if keep else untracked_files(path, catalog_root)
    removed, skipped = remove_files(
        paths=[_identity(path)], catalog_root=catalog_root, keep=keep, dry_run=dry_run
    )
    return RemoveResult(removed, skipped, kept_on_disk=keep, dry_run=dry_run, untracked=untracked)


def catalog_root_of(collection_dir: Path) -> Path:
    """The catalog root that the hrefs in the versions.json of a collection are relative to."""
    from portolan_cli.catalog import find_catalog_root

    return find_catalog_root(collection_dir) or collection_dir.parent


def _matching_asset_keys(files: Iterable[Path], version: Version, catalog_root: Path) -> set[str]:
    """The asset keys in ``version`` that track one of ``files``."""
    root = catalog_root.resolve()
    keys: dict[str, set[str]] = {}
    for name, asset in version.assets.items():
        keys.setdefault(asset.href, set()).add(name)
    found: set[str] = set()
    for file in files:
        if not file.is_relative_to(root):
            continue
        matches = keys.get(file.relative_to(root).as_posix())
        output = file.with_suffix(".parquet")
        if matches is None and file.suffix in GEOSPATIAL_EXTENSIONS and not output.exists():
            # The version tracks the file that the source was converted to.
            matches = keys.get(output.relative_to(root).as_posix())
        found |= matches or set()
    return found


def _file_is_tracked(
    file_path: Path, versions_path: Path, *, catalog_root: Path | None = None
) -> bool:
    """Report whether ``file_path`` matches a tracked asset in ``versions_path``."""
    latest = read_versions(versions_path).versions[-1:] if versions_path.exists() else []
    root = catalog_root or catalog_root_of(versions_path.parent)
    return any(_matching_asset_keys([file_path], version, root) for version in latest)


def _remove_from_versions(
    target: Path, versions_path: Path, gone: Iterable[Path], *, catalog_root: Path | None = None
) -> bool:
    """Publish one version without the files in ``gone`` via the active backend."""
    latest = read_versions(versions_path).versions[-1:] if versions_path.exists() else []
    catalog_root = catalog_root or catalog_root_of(versions_path.parent)
    removed_keys = _matching_asset_keys(gone, latest[0], catalog_root) if latest else set()
    if not removed_keys:
        # File wasn't tracked, nothing to do
        return False

    from portolan_cli.version_ops import publish_version

    publish_version(
        versions_path.parent.relative_to(catalog_root).as_posix(),
        assets={},
        removed=removed_keys,
        message=f"Removed {target.name}",
        catalog_root=catalog_root,
    )
    return True
