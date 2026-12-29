"""Pull updates from remote cloud storage catalogs."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import posixpath
import shutil
import tempfile
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

import obstore as obs

from portolan_cli.async_utils import (
    CircuitBreaker,
    CircuitBreakerError,
    get_default_concurrency,
)
from portolan_cli.catalog import (
    CollectionSummary,
    intermediate_catalog_ids,
    update_catalog_index,
)
from portolan_cli.input_hardening import validate_safe_path
from portolan_cli.sync.download import (
    download_file,
    get_remote_file_size_async,
)
from portolan_cli.sync.remote_record import (
    INCOMING_DIR,
    REPLACED_DIR,
    RemoteRecord,
    Side,
    changed_side,
    document_digest,
    list_conflicts,
    make_local_dir,
    open_conflicts,
    with_child_links_of,
)
from portolan_cli.sync.report import Report, silent
from portolan_cli.sync.upload import (
    UnpublishedPathError as UnpublishedPathError,
)
from portolan_cli.sync.upload import (
    _setup_store_and_kwargs,
    parse_object_store_url,
    server_of,
    stat_object_async,
)
from portolan_core.checksums import compute_checksum
from portolan_core.json_io import json_bytes, write_bytes_atomic
from portolan_core.run_state import stat_matches
from portolan_core.stac_links import (
    SIDE_FILES,
    published_files_with_types,
    validate_stac_document,
)
from portolan_core.trace import count, span
from portolan_core.versions import (
    Asset,
    Version,
    VersionsFile,
    _parse_versions_file,
    _serialize_versions_file,
    read_versions,
)

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from obstore.store import (
        AzureStore,
        GCSStore,
        HTTPStore,
        LocalStore,
        MemoryStore,
        S3Store,
    )

    ObjectStore = S3Store | GCSStore | AzureStore | HTTPStore | LocalStore | MemoryStore

    from portolan_cli.version_ops import BackendPullResult

_MAX_FILES_LISTED = 5


# Default concurrency for async downloads (imported from async_utils)
DEFAULT_CONCURRENCY = get_default_concurrency()


# Exceptions


class PullError(Exception):
    """Base exception for pull operations."""


# Data Classes


@dataclass
class PullResult:
    """Result of a pull operation.

    Attributes:
        success: True if pull completed successfully.
        files_downloaded: Number of files downloaded.
        files_skipped: Number of files skipped (already up to date).
        local_version: Local version before pull.
        remote_version: Remote version (None in dry-run mode since no network check).
        uncommitted_changes: List of files with uncommitted changes that blocked pull.
        up_to_date: True if already at remote version (nothing to pull).
        dry_run: True if this was a dry-run operation (no network calls made).
        files_restored: Number of files restored (re-downloaded because missing locally).
        conflicts: Each file with an unmerged remote copy, which stops the next push.
    """

    success: bool
    files_downloaded: int
    files_skipped: int
    local_version: str | None
    remote_version: str | None
    uncommitted_changes: list[str] = field(default_factory=list)
    up_to_date: bool = False
    dry_run: bool = False
    files_restored: int = 0
    conflicts: list[dict[str, str]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of ``portolan pull --collection``."""
        return {
            "files_downloaded": self.files_downloaded,
            "files_skipped": self.files_skipped,
            "files_restored": self.files_restored,
            "local_version": self.local_version,
            "remote_version": self.remote_version,
            "up_to_date": self.up_to_date,
            "conflicts": self.conflicts,
        }


@dataclass(frozen=True)
class BackendPull:
    """A pull of one collection that a non-file versioning backend ran."""

    result: PullResult

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of the backend pull."""
        data = self.result.to_dict()
        del data["files_restored"], data["conflicts"]
        return data


@dataclass
class VersionDiff:
    """Diff between local and remote versions."""

    local_version: str | None
    remote_version: str | None
    is_behind: bool
    files_to_download: list[str]
    remote_assets: dict[str, dict[str, str | int]] = field(default_factory=dict)
    is_local_ahead: bool = False
    is_diverged: bool = False
    local_only_versions: list[str] = field(default_factory=list)
    remote_only_versions: list[str] = field(default_factory=list)


@dataclass
class PullAllResult:
    """Result of a catalog-wide pull operation."""

    success: bool
    total_collections: int
    successful_collections: int
    failed_collections: int
    total_files_downloaded: int
    collection_errors: dict[str, list[str]] = field(default_factory=dict)
    conflicts: list[dict[str, str]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of ``portolan pull`` for the whole catalog."""
        return {
            "total_collections": self.total_collections,
            "successful_collections": self.successful_collections,
            "failed_collections": self.failed_collections,
            "total_files_downloaded": self.total_files_downloaded,
            "collection_errors": self.collection_errors,
            "conflicts": self.conflicts,
        }


# Change Detection


def _current_assets(versions: VersionsFile) -> dict[str, Asset]:
    """The current snapshot's assets, with the last version as its fallback."""
    return current.assets if (current := versions.current_snapshot) is not None else {}


def detect_uncommitted_changes(
    catalog_root: Path,
    collection: str,
) -> list[str]:
    """Detect local files that differ from what versions.json says they should be."""
    return list(_dirty_assets(catalog_root, collection).values())


def _dirty_assets(catalog_root: Path, collection: str) -> dict[Path, str]:
    # versions.json at collection root
    versions_path = catalog_root / collection / "versions.json"

    try:
        versions_file = read_versions(versions_path)
    except FileNotFoundError:
        # No versions.json means no tracked files, no uncommitted changes
        return {}

    uncommitted = {}

    for asset_name, asset in _current_assets(versions_file).items():
        try:
            local_path = _validate_safe_path(catalog_root, asset.href)
        except UnpublishedPathError:
            continue

        if not local_path.exists():
            # File is missing - this is an uncommitted change (deletion)
            uncommitted[local_path] = asset_name
            continue

        # Fast path: the size and mtime match the record, so the file is unchanged.
        if stat_matches(local_path.stat(), asset.mtime, asset.size_bytes):
            continue

        # Slow path: compute checksum (either mtime not recorded or mtime/size changed)
        actual_checksum = compute_checksum(local_path)
        if actual_checksum != asset.sha256:
            uncommitted[local_path] = asset_name

    return uncommitted


def find_missing_files(
    catalog_root: Path,
    collection: str,
) -> list[str]:
    """Find files that are tracked in versions.json but missing from disk."""
    # versions.json at collection root
    versions_path = catalog_root / collection / "versions.json"

    try:
        versions_file = read_versions(versions_path)
    except FileNotFoundError:
        # No versions.json means no tracked files, nothing to restore
        return []

    return [
        name
        for name, asset in _current_assets(versions_file).items()
        if not (catalog_root / asset.href).exists()
    ]


# Version Diffing


def _holds_other_data(local: Version, remote: Version) -> bool:
    """Report whether one version number names different bytes or destinations."""
    return {name: (asset.href, asset.sha256) for name, asset in local.assets.items()} != {
        name: (asset.href, asset.sha256) for name, asset in remote.assets.items()
    }


def diff_versions(
    local_versions: VersionsFile,
    remote_versions: VersionsFile,
) -> VersionDiff:
    """Diff local and remote versions to determine what needs downloading."""
    local_version = local_versions.current_version
    remote_version = remote_versions.current_version

    # Build version sets for comparison
    local_version_strs = {v.version for v in local_versions.versions}
    remote_version_strs = {v.version for v in remote_versions.versions}

    local_only = local_version_strs - remote_version_strs
    remote_only = remote_version_strs - local_version_strs

    # Determine sync state
    is_local_ahead = bool(local_only) and not remote_only
    published = {v.version: v for v in remote_versions.versions}
    other_data = {
        v.version
        for v in local_versions.versions
        if v.version in published and _holds_other_data(v, published[v.version])
    }
    is_diverged = bool(other_data) or (bool(local_only) and bool(remote_only))
    is_behind = bool(remote_only) and not local_only

    remote_assets: dict[str, dict[str, str | int]] = {
        name: {"sha256": asset.sha256, "size_bytes": asset.size_bytes, "href": asset.href}
        for name, asset in _current_assets(remote_versions).items()
    }
    local_assets = _current_assets(local_versions)

    # Download new files and files whose checksum or destination differs.
    files_to_download = []
    for name, remote_asset in remote_assets.items():
        local = local_assets.get(name)
        if local is None or (local.sha256, local.href) != (
            remote_asset["sha256"],
            remote_asset["href"],
        ):
            files_to_download.append(name)

    return VersionDiff(
        local_version=local_version,
        remote_version=remote_version,
        is_behind=is_behind,
        files_to_download=files_to_download,
        remote_assets=remote_assets,
        is_local_ahead=is_local_ahead,
        is_diverged=is_diverged,
        local_only_versions=sorted(local_only | other_data),
        remote_only_versions=sorted(remote_only),
    )


# Remote Fetch


def fetch_remote_versions(
    remote_url: str,
    collection: str,
    profile: str | None = None,
    *,
    report: Report | None = None,
) -> VersionsFile:
    """Fetch remote versions.json."""
    # Build remote versions.json path
    remote_versions_url = f"{remote_url.rstrip('/')}/{collection}/versions.json"

    # Download to temp file
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        result = download_file(
            source=remote_versions_url,
            destination=tmp_path,
            profile=profile,
            report=report,
        )

        if not result.success:
            raise PullError(f"Failed to fetch remote versions.json: {result.errors}")

        # Parse the downloaded file
        return read_versions(tmp_path)

    finally:
        # Clean up temp file
        if tmp_path.exists():
            tmp_path.unlink()


def _validate_safe_path(local_root: Path, href: str) -> Path:
    """Validate that href resolves to a path within local_root."""
    from portolan_cli.sync.push import _security_excluded

    path = Path(href)
    if path.is_absolute() or (len(href) > 1 and href[1] == ":") or "\\" in href:
        raise ValueError(f"Absolute href not allowed: {href}")
    if ".." in path.parts:
        raise ValueError(f"Invalid href with path traversal: {href}")
    if _security_excluded(path):
        raise UnpublishedPathError(href)
    resolved = validate_safe_path(path, local_root)
    if _security_excluded(resolved.relative_to(local_root.resolve())):
        raise UnpublishedPathError(href)
    return resolved


def _warn_refused(paths: set[str] | None, report: Report) -> None:
    if paths:
        report("warn", f"Refused unpublished remote paths: {', '.join(sorted(paths))}")


def _known_paths(root: Path, versions: VersionsFile) -> dict[Path, str]:
    known = {}
    for asset in _current_assets(versions).values():
        with suppress(ValueError):
            known[_validate_safe_path(root, asset.href)] = asset.sha256
    return known


def _local_item_paths(root: Path, collection: str) -> set[Path]:
    """Find linked items even when a sibling grouping catalog cannot be read."""
    pending = [f"{collection}/collection.json"]
    visited: set[Path] = set()
    items: set[Path] = set()
    while pending:
        rel = pending.pop()
        with suppress(OSError, ValueError, TypeError, AttributeError, RuntimeError):
            path = _validate_safe_path(root, rel)
            if path in visited:
                continue
            visited.add(path)
            document = json.loads(path.read_bytes())
            _, below = published_files_with_types(
                {"links": document.get("links", [])}, rel, in_collection=True
            )
            for name, kind in below.items():
                with suppress(ValueError):
                    if kind == "Feature":
                        items.add(_validate_safe_path(root, name))
                    else:
                        pending.append(name)
    return items


def _is_stac_document(path: Path) -> bool:
    with suppress(ValueError, OSError), path.open("rb") as stream:
        while chunk := stream.read(4096):
            if prefix := chunk.lstrip():
                if not prefix.startswith((b"{", b"\xef\xbb\xbf")):
                    return False
                stream.seek(0)
                document = json.load(stream)
                return (
                    isinstance(document, dict)
                    and document.get("type") in ("Catalog", "Collection", "Feature")
                    and ("assets" in document or "links" in document or "stac_version" in document)
                )
    return False


@dataclass
class _PullWriter:
    """The only writer of downloaded catalog files, with the bytes already known here."""

    root: Path
    remote_url: str
    record: RemoteRecord
    report: Report = silent
    refused: set[str] = field(default_factory=set)
    known: dict[Path, str] = field(default_factory=dict)
    asset_paths: set[Path] = field(default_factory=set)
    item_paths: set[Path] = field(default_factory=set)
    pull_id: str = field(default_factory=lambda: datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ"))
    replaced: list[str] = field(default_factory=list)

    def destination(self, rel: str, kind: str | None = None) -> Path:
        target = _validate_safe_path(self.root, rel)
        reserved = {
            "versions.json": "versions",
            "catalog.json": "Catalog",
            "collection.json": "Collection",
        }
        resolved = target.relative_to(self.root.resolve())
        for path in (Path(rel), resolved):
            expected = reserved.get(path.name.casefold())
            if expected is not None and (kind != expected or Path(rel) != resolved):
                raise ValueError(f"Refused structural document {rel}: expected {expected}")
            if (
                kind == "asset"
                and path.suffix.casefold() == ".json"
                and path.stem.casefold() == path.parent.name.casefold()
            ):
                raise ValueError(f"Refused asset overwrite of STAC document: {rel}")
        if kind in (None, "asset") and target in self.item_paths:
            raise ValueError(f"Refused asset overwrite of STAC document: {rel}")
        if kind in ("Catalog", "Collection", "Feature") and target in self.asset_paths:
            raise ValueError(f"Refused STAC document overwrite of manifest asset: {rel}")
        return target

    def validate(self, rel: str, content: bytes, kind: str | None) -> Path:
        target = self.destination(rel, kind)
        if kind is not None and kind not in ("asset", "versions"):
            validate_stac_document(json.loads(content), kind)
        elif kind == "versions":
            data = json.loads(content)
            if rel != "versions.json":
                _parse_versions_file(data)
            elif (
                not isinstance(data, dict)
                or "collections" not in data
                or not isinstance(data["collections"], (dict, type(None)))
            ):
                raise ValueError("Catalog versions.json must contain a collections index")
        elif kind is None and Path(rel).suffix.casefold() == ".json":
            json.loads(content)
        return target

    def knows(self, rel: str, target: Path, digest: str) -> bool:
        if self.known.get(target) == digest:
            return True
        for name in {rel, target.relative_to(self.root.resolve()).as_posix()}:
            seen = self.record.get(name)
            if seen == digest:
                return True
            if seen is not None:
                from portolan_cli.sync.push import _published_bytes

                with suppress(ValueError, OSError, TypeError, AttributeError):
                    published = document_digest(
                        name, _published_bytes(self.root.resolve(), self.remote_url, target)
                    )
                    if seen == published:
                        return True
        return False

    def write(
        self,
        rel: str,
        content: bytes,
        kind: str | None = None,
        *,
        merge_root: bool = False,
        expected_checksum: str | None = None,
    ) -> None:
        """Validate the destination and preserve unknown local bytes before replacing it."""
        target = self.validate(rel, content, kind)
        if merge_root and target.exists():
            content = with_child_links_of(content, target.read_bytes())
        digest = hashlib.sha256(content).hexdigest()
        if expected_checksum is not None and digest != expected_checksum:
            raise ValueError(
                f"Checksum mismatch for {rel}: expected {expected_checksum}, got {digest}"
            )
        if target.is_file():
            local = compute_checksum(target)
            if local == digest:
                return
            if kind in (None, "asset") and _is_stac_document(target):
                raise ValueError(f"Refused asset overwrite of STAC document: {rel}")
            if not self.knows(rel, target, local):
                make_local_dir(self.root / REPLACED_DIR)
                kept = self.root / REPLACED_DIR / self.pull_id / rel
                kept.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(target, kept)
                self.replaced.append(rel)
        write_bytes_atomic(target, content)
        self.known[target] = digest

    def finish(self) -> None:
        if self.replaced:
            self.report(
                "warn",
                f"Replaced {len(self.replaced)} local file(s): {', '.join(sorted(self.replaced))}. The old files are in {(REPLACED_DIR / self.pull_id).as_posix()}/",
            )
            self.replaced.clear()


def _plan_downloads(writer: _PullWriter, diff: VersionDiff, restore: bool) -> list[str]:
    def allowed(name: str) -> bool:
        try:
            _validate_safe_path(writer.root, str(diff.remote_assets[name]["href"]))
        except UnpublishedPathError as e:
            writer.refused.add(str(e))
            return False
        except ValueError:
            pass  # The downloader reports invalid destinations as errors.
        return True

    diff.files_to_download = [name for name in diff.files_to_download if allowed(name)]
    if not restore:
        return []
    planned = set(diff.files_to_download)
    return [
        name
        for name, asset in diff.remote_assets.items()
        if name not in planned and not (writer.root / str(asset["href"])).exists() and allowed(name)
    ]


# Pre-Pull Validation


def _check_sync_state_conflicts(
    diff: VersionDiff,
    force: bool,
    report: Report = silent,
) -> PullResult | None:
    """Check for local-ahead or diverged states that would cause data loss."""
    if force:
        return None

    if diff.is_local_ahead:
        report("warn", "Local has unpushed versions that would be lost:")
        for v in diff.local_only_versions:
            report("detail", f" {v}")
        report("warn", "Push your changes first, or use --force to discard them")
        return PullResult(
            success=False,
            files_downloaded=0,
            files_skipped=0,
            local_version=diff.local_version,
            remote_version=diff.remote_version,
            uncommitted_changes=diff.local_only_versions,
        )

    if diff.is_diverged:
        report("warn", "Local and remote have diverged:")
        report("warn", f" Local-only versions: {diff.local_only_versions}")
        report("warn", f" Remote-only versions: {diff.remote_only_versions}")
        report("warn", "Resolve by pushing --force or pulling --force (will lose data)")
        return PullResult(
            success=False,
            files_downloaded=0,
            files_skipped=0,
            local_version=diff.local_version,
            remote_version=diff.remote_version,
            uncommitted_changes=diff.local_only_versions,
        )

    return None


def _check_uncommitted_conflicts(
    local_root: Path,
    collection: str,
    diff: VersionDiff,
    force: bool,
    report: Report = silent,
) -> PullResult | None:
    """Check for uncommitted local changes that would be overwritten."""
    if force:
        return None

    uncommitted = _dirty_assets(local_root, collection)
    conflicts = []
    for name in diff.files_to_download:
        asset = diff.remote_assets.get(name)
        if asset is None:
            continue
        with suppress(ValueError):
            path = _validate_safe_path(local_root, str(asset["href"]))
            if path in uncommitted and not (
                path.is_file() and compute_checksum(path) == asset["sha256"]
            ):
                conflicts.append(uncommitted[path])

    if conflicts:
        report("warn", "Uncommitted local changes would be overwritten:")
        for filename in conflicts:
            report("detail", f" {filename}")
        report("warn", "Use --force to discard local changes")

        return PullResult(
            success=False,
            files_downloaded=0,
            files_skipped=0,
            local_version=diff.local_version,
            remote_version=diff.remote_version,
            uncommitted_changes=conflicts,
        )

    return None


def _report_pull_plan(
    remote_url: str,
    update_files: list[str],
    restore_files: list[str],
    concurrency: int,
    report: Report = silent,
) -> None:
    """Report what will be downloaded during a pull operation."""
    update_count = len(update_files)
    restore_count = len(restore_files)
    all_files = update_files + restore_files

    if restore_count > 0 and update_count > 0:
        report("info", f"Pulling {update_count} updated file(s) + {restore_count} missing file(s)")
    elif restore_count > 0:
        report("info", f"Restoring {restore_count} missing file(s) from {remote_url}")
    else:
        report("info", f"Pulling {update_count} file(s) from {remote_url}")

    report("info", f"Using concurrency: {concurrency}")
    for filename in all_files[:_MAX_FILES_LISTED]:
        report("detail", f" {filename}")
    if len(all_files) > _MAX_FILES_LISTED:
        report("detail", f" ... and {len(all_files) - _MAX_FILES_LISTED} more")


# Async Download Primitives


async def _download_file_async(
    store: ObjectStore,
    remote_key: str,
    writer: _PullWriter,
    rel: str,
    *,
    kind: str | None = None,
    expected_checksum: str | None = None,
) -> bytes:
    """Fetch one object, then pass its bytes to the guarded writer."""
    writer.destination(rel, kind)
    content = await _download_bytes(store, remote_key)
    writer.write(rel, content, kind, expected_checksum=expected_checksum)
    return content


async def _download_bytes(store: ObjectStore, key: str) -> bytes:
    return bytes(await (await obs.get_async(store, key)).bytes_async())


async def _fetch_remote_versions_async(
    remote_url: str,
    collection: str,
    profile: str | None = None,
    *,
    report: Report = silent,
) -> VersionsFile:
    """Fetch remote versions.json asynchronously."""
    # Build remote versions.json path
    import json

    remote_versions_url = f"{remote_url.rstrip('/')}/{collection}/versions.json"
    bucket_url, prefix = parse_object_store_url(remote_versions_url)

    # Setup store (chunk_concurrency=4 matches download.py default)
    store, _kwargs = _setup_store_and_kwargs(
        bucket_url, profile, chunk_concurrency=4, report=report
    )

    try:
        # Fetch using async get
        response = await obs.get_async(store, prefix)
        content = await response.bytes_async()

        # Parse JSON content using canonical parser for validation
        # content is obstore.Bytes, convert to bytes then decode
        count("versions_json.reads")
        data = json.loads(bytes(content).decode("utf-8"))

        # Use canonical parser (validates schema and required fields)
        return _parse_versions_file(data)
    except ValueError as e:
        # Re-raise validation errors from parser with better context
        raise PullError(f"Invalid remote versions.json: {e}") from e
    except Exception as e:
        raise PullError(f"Failed to fetch remote versions.json: {e}") from e


async def _download_assets_async(  # noqa: PLR0915 - one ordered transport sequence
    store: ObjectStore,
    prefix: str,
    writer: _PullWriter,
    files_to_download: list[str],
    remote_assets: dict[str, dict[str, str | int]],
    concurrency: int = DEFAULT_CONCURRENCY,
    *,
    # The library draws the bar only when the caller asks. Moving the renderer
    # to the CLI is a follow-up.
    show_progress: bool = False,
) -> tuple[set[str], int]:
    """Download assets concurrently using asyncio."""
    from portolan_cli.async_utils import AsyncProgressReporter

    if not files_to_download:
        return set(), 0

    # Calculate total bytes for progress bar
    total_bytes = sum(int(remote_assets.get(f, {}).get("size_bytes", 0)) for f in files_to_download)

    # Semaphore for concurrency control
    semaphore = asyncio.Semaphore(concurrency)
    circuit_breaker = CircuitBreaker(failure_threshold=10)

    downloaded: set[str] = set()
    failed = 0
    total = len(files_to_download)
    report = writer.report

    async with AsyncProgressReporter(
        total_files=total,
        total_bytes=total_bytes,
        json_mode=not show_progress,
        description="Downloading",
    ) as progress:

        async def download_one(filename: str) -> tuple[str, bool, str | None, int] | None:
            """Download a single file with semaphore control."""
            asset = remote_assets.get(filename)
            if not asset:
                return filename, False, "Asset metadata not found", 0

            href = str(asset["href"])
            file_size = int(asset.get("size_bytes", 0))

            # Construct remote_key by joining prefix and href
            # Strip leading/trailing slashes for proper normalization
            remote_key = f"{prefix.strip('/')}/{href.lstrip('/')}" if prefix else href.lstrip("/")

            async with semaphore:
                # Check circuit breaker AFTER acquiring semaphore (execution time, not scheduling time)
                try:
                    circuit_breaker.check()
                except CircuitBreakerError:
                    return filename, False, "Circuit breaker open - too many failures", 0

                # Retry logic for rate limits
                max_retries = 3
                retry_delay = 1.0

                for attempt in range(max_retries):
                    try:
                        await _download_file_async(
                            store,
                            remote_key,
                            writer,
                            href,
                            kind="asset",
                            expected_checksum=str(asset["sha256"]),
                        )
                        circuit_breaker.record_success()
                        logger.debug("Downloaded: %s", filename)
                        return filename, True, None, file_size
                    except UnpublishedPathError:
                        writer.refused.add(href)
                        progress.advance(0)
                        return None
                    except ValueError as e:
                        return filename, False, str(e), 0
                    except Exception as e:
                        error_str = str(e)
                        if "429" in error_str and attempt < max_retries - 1:
                            # Rate limited - wait and retry
                            await asyncio.sleep(retry_delay * (attempt + 1))
                            continue
                        circuit_breaker.record_failure()
                        return filename, False, error_str, 0

                return filename, False, "Max retries exceeded", 0

        # Create tasks for all downloads
        tasks = [download_one(filename) for filename in files_to_download]

        # Execute all tasks concurrently
        results = await asyncio.gather(*tasks, return_exceptions=True)

        # Process results
        for result in results:
            if isinstance(result, BaseException):
                failed += 1
                report("error", f"Download error: {result}")
                progress.advance(0)
            elif result is not None:
                filename, success_flag, err_msg, bytes_downloaded = result
                if success_flag:
                    downloaded.add(filename)
                else:
                    failed += 1
                progress.advance(bytes_downloaded)
                if err_msg:
                    report("error", f"Failed {filename}: {err_msg}")

    return downloaded, failed


# Populate Missing File Sizes


def _resolve_asset_url(href: str, base_url: str, rel_path: str = "") -> str:
    """Resolve an asset href to a full URL for HTTP HEAD requests."""
    if href.startswith(("http://", "https://")):
        return href
    if href.startswith("../"):
        parent = "/".join(rel_path.split("/")[:-1]) if "/" in rel_path else ""
        return f"{base_url}/{parent}/{href[3:]}" if parent else f"{base_url}/{href[3:]}"
    if href.startswith("./"):
        return f"{base_url}/{rel_path}/{href[2:]}" if rel_path else f"{base_url}/{href[2:]}"
    return f"{base_url}/{rel_path}/{href}" if rel_path else f"{base_url}/{href}"


async def _fetch_and_set_file_size(
    asset: dict[str, Any],
    asset_url: str,
) -> bool:
    """Fetch file size via HTTP HEAD and set on asset if successful."""
    size = await get_remote_file_size_async(asset_url)
    if size is not None:
        asset["file:size"] = size
        return True
    return False


async def _populate_missing_file_sizes(
    local_root: Path,
    collection: str,
    remote_url: str,
    writer: _PullWriter | None = None,
) -> int:
    """Populate missing file:size values in STAC assets via HTTP HEAD."""
    collection_dir = local_root / collection
    collection_json = collection_dir / "collection.json"

    if not collection_json.exists():
        return 0

    populated = 0
    writer = writer or _PullWriter(local_root, remote_url, RemoteRecord(local_root, remote_url))

    for path in collection_dir.rglob("*.json"):
        if path != collection_json and path.name in ("collection.json", "versions.json"):
            continue
        try:
            _validate_safe_path(local_root, path.relative_to(local_root).as_posix())
        except ValueError:
            continue
        base = f"{remote_url}/{path.parent.relative_to(local_root).as_posix()}"
        populated += await _process_stac_file_sizes(path, base, writer)

    return populated


async def _enrich_file_sizes_safe(writer: _PullWriter, collection: str) -> None:
    try:
        populated = await _populate_missing_file_sizes(
            writer.root, collection, writer.remote_url, writer
        )
        logger.debug("Populated file:size for %d asset(s)", populated)
    except Exception:
        logger.debug("Could not populate file:size for %s", collection, exc_info=True)


async def _process_stac_file_sizes(
    stac_file: Path,
    base_url: str,
    writer: _PullWriter,
) -> int:
    """Process a single STAC file and populate missing file:size values."""
    import json

    try:
        data = json.loads(stac_file.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return 0

    # Skip non-STAC files
    stac_type = data.get("type") if isinstance(data, dict) else None
    if stac_type not in ("Collection", "Feature"):
        return 0

    assets = data.get("assets", {})
    if not assets:
        return 0

    populated = 0
    modified = False

    for asset_key, asset in assets.items():
        if "file:size" in asset:
            continue
        href = asset.get("href", "")
        asset_url = _resolve_asset_url(href, base_url)

        if await _fetch_and_set_file_size(asset, asset_url):
            modified = True
            populated += 1
            logger.debug("Fetched file:size for %s:%s", stac_file.name, asset_key)

    if modified:
        writer.write(stac_file.relative_to(writer.root).as_posix(), json_bytes(data), stac_type)

    return populated


# Async Pull Function


async def pull_async(  # noqa: PLR0913, PLR0914, PLR0915 - one ordered transport sequence
    remote_url: str,
    local_root: Path,
    collection: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    restore: bool = False,
    profile: str | None = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    store: ObjectStore | None = None,
    documents: list[str] | None = None,
    refused: set[str] | None = None,
    report: Report = silent,
    show_progress: bool = False,
) -> PullResult:
    """Pull updates from a remote catalog asynchronously.

    ``documents`` lists the STAC files to refresh. None takes the collection and all above it.
    """
    # Validate URL and parse components
    try:
        bucket_url, base_prefix = parse_object_store_url(remote_url)
    except ValueError as e:
        raise ValueError(f"Invalid remote URL: {e}") from e

    # Create store if not provided (connection pooling support)
    if store is None:
        store, _kwargs = _setup_store_and_kwargs(
            bucket_url, profile, chunk_concurrency=4, report=report
        )

    refused_paths = set() if refused is None else refused
    writer = _PullWriter(
        local_root,
        remote_url,
        RemoteRecord(local_root, remote_url, server_of(store)),
        report,
        refused_paths,
    )
    versions_path = writer.destination(f"{collection}/versions.json", "versions")

    # Load local versions (may not exist yet)
    try:
        local_versions = read_versions(versions_path)
    except FileNotFoundError:
        local_versions = VersionsFile(
            spec_version="1.0.0",
            current_version=None,
            versions=[],
        )

    # dry-run must not make any network calls.
    if dry_run:
        report("info", f"[DRY RUN] Would pull from {remote_url}/{collection}")
        report("info", f"[DRY RUN] Local version: {local_versions.current_version or '(none)'}")
        report("warn", "[DRY RUN] Remote conflict detection skipped (requires network)")
        return PullResult(
            success=True,
            files_downloaded=0,
            files_skipped=0,
            local_version=local_versions.current_version,
            remote_version=None,
            dry_run=True,
        )

    # Fetch remote versions asynchronously
    try:
        with span("pull.fetch_remote", collection=collection):
            remote_versions = await _fetch_remote_versions_async(
                remote_url, collection, profile, report=report
            )
    except PullError as e:
        report("error", f"Failed to fetch remote: {e}")
        return PullResult(
            success=False,
            files_downloaded=0,
            files_skipped=0,
            local_version=local_versions.current_version,
            remote_version=None,
        )

    # Diff versions
    diff = diff_versions(local_versions, remote_versions)
    writer.known = _known_paths(local_root, local_versions)
    writer.asset_paths = set(writer.known) | set(_known_paths(local_root, remote_versions))
    writer.item_paths = _local_item_paths(local_root, collection)

    try:
        files_to_restore = _plan_downloads(writer, diff, restore)

        # Check if up to date (considering restore mode)
        versions_match = diff.local_version == diff.remote_version and not (
            diff.is_behind or diff.is_local_ahead or diff.is_diverged
        )

        refresh = partial(
            _refresh_collection,
            store,
            writer,
            collection,
            diff,
            documents=documents,
            new_version=not versions_match and not diff.is_local_ahead,
            force=force,
            concurrency=concurrency,
            profile=profile,
        )

        # An unpushed version is no reason to refuse the documents. --force discards it.
        unpushed = diff.is_local_ahead and not diff.is_diverged and not force
        if (versions_match or unpushed) and not files_to_restore:
            ok, changed = await refresh()
            if ok and versions_match:
                _update_root_index(writer, collection, remote_versions)
            conflicts = _report_conflicts(local_root, collection, documents, report)
            return _document_result(ok, changed, diff, conflicts, report)

        # Merge restore files into download list
        all_files_to_download = diff.files_to_download + files_to_restore

        # Data loss prevention checks
        sync_conflict = _check_sync_state_conflicts(diff, force, report)
        if sync_conflict is not None:
            return sync_conflict

        uncommitted_conflict = _check_uncommitted_conflicts(
            local_root, collection, diff, force, report
        )
        if uncommitted_conflict is not None:
            return uncommitted_conflict

        # Report what will be downloaded
        _report_pull_plan(remote_url, diff.files_to_download, files_to_restore, concurrency, report)

        # Download assets concurrently (reuses store connection)
        with span(
            "pull.download_assets", collection=collection, files=len(all_files_to_download)
        ) as stage:
            downloaded, failed = await _download_assets_async(
                store=store,
                prefix=base_prefix,
                writer=writer,
                files_to_download=all_files_to_download,
                remote_assets=diff.remote_assets,
                concurrency=concurrency,
                show_progress=show_progress,
            )
            restored = len(downloaded.intersection(files_to_restore))
            stage.set(downloaded=len(downloaded), failed=failed)

        # Handle failures
        if failed > 0:
            report("error", f"Failed to download {failed} file(s)")
            return PullResult(
                success=False,
                files_downloaded=len(downloaded),
                files_skipped=0,
                local_version=diff.local_version,
                remote_version=diff.remote_version,
                files_restored=restored,
            )

        changed = 0
        replaces_version = not versions_match and bool(diff.remote_version)
        if replaces_version or versions_match:
            current, changed = await refresh()
            if not current:
                # The versions.json stays old, so the next pull does this work again.
                return PullResult(
                    success=False,
                    files_downloaded=len(downloaded) + changed,
                    files_skipped=0,
                    local_version=diff.local_version,
                    remote_version=diff.remote_version,
                    files_restored=restored,
                )

        # Populate missing file:size values via HTTP HEAD
        with span("pull.populate_sizes", collection=collection):
            await _enrich_file_sizes_safe(writer, collection)

        # Update local versions.json (only if version actually changed)
        if replaces_version:
            _publish_manifest(writer, collection, remote_versions)
            report("success", f"Updated to version {diff.remote_version}")
        elif restored > 0:
            _update_root_index(writer, collection, remote_versions)
            report("success", f"Restored {restored} missing file(s)")

        return PullResult(
            success=True,
            files_downloaded=len(downloaded) + changed,
            files_skipped=len(all_files_to_download) - len(downloaded),
            local_version=diff.local_version,
            remote_version=diff.remote_version,
            files_restored=restored,
            conflicts=_report_conflicts(local_root, collection, documents, report),
        )
    finally:
        writer.finish()
        _warn_refused(refused_paths if refused is None else None, report)


def _publish_manifest(writer: _PullWriter, collection: str, versions: VersionsFile) -> None:
    writer.destination("versions.json", "versions")
    rel = f"{collection}/versions.json"
    content = json_bytes(_serialize_versions_file(versions))
    writer.write(rel, content, "versions")
    writer.record.save({rel: document_digest(rel, content)})
    _update_root_index(writer, collection, versions)


def _update_root_index(writer: _PullWriter, collection: str, versions: VersionsFile) -> None:
    if (current := versions.current_snapshot) is not None:
        writer.destination("versions.json", "versions")
        update_catalog_index(
            writer.root,
            {collection: CollectionSummary.of(current)},
            write=lambda path, data: writer.write(
                path.relative_to(writer.root).as_posix(), json_bytes(data), "versions"
            ),
        )


# Main Pull Function (Sync Wrapper)


def pull(
    remote_url: str,
    local_root: Path,
    collection: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    restore: bool = False,
    profile: str | None = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    stac_tree: bool = False,
    refused: set[str] | None = None,
    report: Report = silent,
    show_progress: bool = False,
) -> PullResult:
    """Pull updates from a remote catalog (sync wrapper)."""
    # A push can land between the asset and tree downloads. A changed remote
    # version restarts the clone of the collection.
    attempt = 1
    written = failed = 0
    refused_paths = set() if refused is None else refused
    while True:
        result = asyncio.run(
            pull_async(
                remote_url=remote_url,
                local_root=local_root,
                collection=collection,
                force=force,
                dry_run=dry_run,
                restore=restore,
                profile=profile,
                concurrency=concurrency,
                # The tree download below takes each document of a clone.
                documents=[] if stac_tree else None,
                refused=refused_paths,
                report=report,
                show_progress=show_progress,
            )
        )
        if not stac_tree or not result.success:
            break
        written, failed, changed = asyncio.run(
            _download_stac_tree(
                remote_url,
                local_root,
                collection,
                profile,
                concurrency,
                expected_version=result.remote_version,
                refused=refused_paths,
                report=report,
            )
        )
        if not changed:
            break
        report(
            "warn",
            f"The remote published a new version of '{collection}' during the clone. "
            f"Downloading it ({attempt}/{_CLONE_ATTEMPTS}).",
        )
        if attempt == _CLONE_ATTEMPTS:
            result.success = False
            report(
                "error",
                f"The remote of '{collection}' changed during each of {_CLONE_ATTEMPTS} attempts",
            )
            break
        attempt += 1
    if stac_tree and result.success:
        result.files_downloaded += written
        if failed:
            result.success = False
            report("error", f"Failed to download {failed} file(s) of '{collection}'")
    _warn_refused(refused_paths if refused is None else None, report)
    return result


# How many times clone starts a collection again when the remote changes under it.
_CLONE_ATTEMPTS = 3


@dataclass
class _DocumentRefresh:
    """Decide which side of a document stays before passing replacements to the writer."""

    store: ObjectStore
    writer: _PullWriter
    new_version: bool
    unpushed: bool
    force: bool
    seen: dict[str, str] = field(default_factory=dict)
    returned: list[str] = field(default_factory=list)
    unknown: list[str] = field(default_factory=list)
    changed: int = 0

    async def fetch(self, rel: str, kind: str | None) -> None:
        target = self.writer.destination(rel, kind)
        _, prefix = parse_object_store_url(self.writer.remote_url)
        key = f"{prefix}/{rel}".lstrip("/")
        if target.exists() and await self._holds_the_newer(rel, key, target):
            return
        content = await _download_bytes(self.store, key)
        remote = document_digest(rel, content)
        if not target.exists():
            if self.writer.record.get(rel) is not None:
                self.returned.append(rel)
        elif self._keeps_local(side := self._side(rel, target, remote)):
            self.writer.validate(rel, content, kind)
            self._note_kept(rel, remote, side)
            return
        elif side == "both" and self.unpushed:
            self.writer.validate(rel, content, kind)
            make_local_dir(self.writer.root / INCOMING_DIR)
            write_bytes_atomic(self.writer.record.incoming(self.writer.pull_id) / rel, content)
            self.seen[rel] = remote
            return
        self.writer.write(rel, content, kind, merge_root=rel == "catalog.json")
        self.changed += 1
        self.seen[rel] = remote

    def _side(self, rel: str, target: Path, remote: str) -> Side:
        from portolan_cli.sync.push import _published_bytes

        content = _published_bytes(self.writer.root.resolve(), self.writer.remote_url, target)
        return changed_side(
            document_digest(rel, content), remote, self.writer.record.get(rel, remote)
        )

    async def _holds_the_newer(self, rel: str, key: str, target: Path) -> bool:
        """Report whether the SHA-256 of the object shows that the local document stays."""
        if rel == "catalog.json":
            return False
        remote = (await stat_object_async(self.store, key)).sha256
        if remote is None or not self._keeps_local(side := self._side(rel, target, remote)):
            return False
        self._note_kept(rel, remote, side)
        return True

    def _keeps_local(self, side: Side) -> bool:
        if side == "same" or self.force:
            return side == "same"
        return side == "local" or (side == "unknown" and not self.new_version)

    def _note_kept(self, rel: str, remote: str, side: Side) -> None:
        if side == "same":
            self.seen[rel] = remote
        elif side == "unknown":
            self.unknown.append(rel)

    def finish(self) -> None:
        self.writer.record.save(self.seen)
        if self.force:
            self.writer.record.settle(self.seen)
        if self.returned:
            self.writer.report(
                "warn",
                f"Downloaded {len(self.returned)} document(s) again that this checkout no longer "
                f"had: {', '.join(sorted(self.returned))}",
            )
        if self.unknown:
            self.writer.report(
                "warn",
                f"{len(self.unknown)} local document(s) differ from the remote, and pull leaves "
                f"them: {', '.join(sorted(self.unknown))}. This checkout has no record of the "
                "remote, so it cannot tell which copy is newer. Use --force to take the remote ones",
            )


async def _refresh_documents(
    store: ObjectStore,
    writer: _PullWriter,
    documents: list[str],
    *,
    assets: set[str],
    new_version: bool,
    force: bool,
    concurrency: int,
    unpushed: bool = False,
) -> tuple[bool, int]:
    """Bring the documents and the files they name to the remote state."""
    semaphore = asyncio.Semaphore(concurrency)
    refresh = _DocumentRefresh(store, writer, new_version, unpushed, force)
    failed = False

    async def fetch(rel: str, kind: str | None) -> bool:
        nonlocal failed
        async with semaphore:
            try:
                await refresh.fetch(rel, kind)
            except UnpublishedPathError:
                writer.refused.add(rel)
                return False
            except FileNotFoundError:
                return (writer.root / rel).is_file()
            except Exception as e:
                writer.report("error", f"Failed to download {rel}: {e}")
                failed = True
                return False
        return True

    ok = await _walk_documents(writer, documents, fetch, lambda files: files - assets)
    refresh.finish()
    return ok and not failed, refresh.changed


async def _refresh_collection(
    store: ObjectStore,
    writer: _PullWriter,
    collection: str,
    diff: VersionDiff,
    *,
    documents: list[str] | None,
    new_version: bool,
    force: bool,
    concurrency: int,
    profile: str | None,
) -> tuple[bool, int]:
    selected = (
        documents
        if documents is not None
        else [*_catalogs_above([collection]), f"{collection}/collection.json"]
    )
    if not selected:
        return True, 0
    with span("pull.documents", collection=collection):
        ok, changed = await _refresh_documents(
            store,
            writer,
            selected,
            assets={str(a["href"]) for a in diff.remote_assets.values()},
            new_version=new_version,
            force=force,
            concurrency=concurrency,
            unpushed=diff.is_local_ahead and not force,
        )
        if ok and changed:
            ok = await _still_current(
                writer.remote_url, collection, profile, diff.remote_version, writer.report
            )
    return ok, changed


def _report_conflicts(
    local_root: Path, collection: str | None, documents: list[str] | None, report: Report
) -> list[dict[str, str]]:
    """Warn about each open conflict. A pull of all collections warns once, at its end."""
    conflicts = open_conflicts(local_root)
    if documents is not None:
        return [c for c in conflicts if c["file"].startswith(f"{collection}/")]
    if conflicts:
        report(
            "warn",
            "These files changed here and on the remote, and pull kept your copy: "
            f"{list_conflicts(conflicts)}. Merge each remote copy into your file, and delete the "
            "remote copy. Push stops until then",
        )
    return conflicts


def _document_result(
    ok: bool, changed: int, diff: VersionDiff, conflicts: list[dict[str, str]], report: Report
) -> PullResult:
    """Report a pull that found no new version."""
    if ok and (changed or not conflicts):
        message = f"Updated {changed} document(s)" if changed else "Already up to date"
        report("success" if changed else "info", message)
    if diff.is_local_ahead:
        names = ", ".join(diff.local_only_versions)
        advice = "" if conflicts else ". Run 'portolan push'"
        report("info", f"Local has unpushed version(s): {names}{advice}")
    return PullResult(
        success=ok,
        files_downloaded=changed,
        files_skipped=0,
        local_version=diff.local_version,
        remote_version=diff.remote_version,
        up_to_date=ok and not changed and not conflicts,
        conflicts=conflicts,
    )


async def _still_current(
    remote_url: str, collection: str, profile: str | None, version: str | None, report: Report
) -> bool:
    """Report whether ``version`` is still the current one, so documents and data agree."""
    remote = await _fetch_remote_versions_async(remote_url, collection, profile, report=report)
    if remote.current_version == version:
        return True
    report("error", f"The remote published a new version of '{collection}'. Run pull again.")
    return False


async def _walk_documents(
    writer: _PullWriter,
    documents: list[str],
    fetch: Callable[[str, str | None], Awaitable[bool]],
    wanted: Callable[[set[str]], set[str]],
) -> bool:
    """Fetch each STAC document, the files it names that are ``wanted``, and its items."""
    walked: set[str] = set()
    named: set[str] = set()
    failed = False

    async def walk(document_rel: str, stac_type: str, in_collection: bool) -> None:
        nonlocal failed
        if document_rel in walked:
            return
        walked.add(document_rel)
        if not await fetch(document_rel, stac_type):
            return
        try:
            document = validate_stac_document(
                json.loads(writer.destination(document_rel, stac_type).read_bytes()), stac_type
            )
        except (OSError, ValueError, RecursionError) as e:
            writer.report("error", f"Failed to read {document_rel}: {e}")
            failed = True
            return
        files, below = published_files_with_types(
            document, document_rel, in_collection=in_collection
        )
        # A glob names no object, and Windows accepts no such file name.
        named.update(rel for rel in files if "*" not in rel)
        await asyncio.gather(*(walk(rel, below[rel], in_collection) for rel in sorted(below)))

    await asyncio.gather(
        *(
            walk(
                rel,
                "Collection" if rel.endswith("/collection.json") else "Catalog",
                rel.endswith("/collection.json"),
            )
            for rel in documents
        )
    )
    files = named - walked
    for rel in sorted(files):
        try:
            writer.destination(rel)
        except UnpublishedPathError:
            writer.refused.add(rel)
            files.remove(rel)
        except ValueError as e:
            writer.report("error", f"Failed to download {rel}: {e}")
            files.remove(rel)
            failed = True
    await asyncio.gather(*(fetch(rel, None) for rel in sorted(wanted(files))))
    return not failed


def _catalogs_above(collections: list[str]) -> list[str]:
    """Return the root catalog.json and each catalog.json between it and ``collections``."""
    between = {c for collection in collections for c in intermediate_catalog_ids(collection)}
    return ["catalog.json", *(f"{c}/catalog.json" for c in sorted(between))]


async def _download_stac_tree(
    remote_url: str,
    local_root: Path,
    collection: str,
    profile: str | None,
    concurrency: int,
    *,
    expected_version: str | None = None,
    refused: set[str],
    report: Report = silent,
) -> tuple[int, int, bool]:
    """Download the STAC tree of ``collection`` and the objects it names."""
    if expected_version is not None:
        remote = await _fetch_remote_versions_async(remote_url, collection, profile, report=report)
        if remote.current_version != expected_version:
            return 0, 0, True
    bucket_url, prefix = parse_object_store_url(remote_url)
    store, _ = _setup_store_and_kwargs(bucket_url, profile, chunk_concurrency=4, report=report)
    writer = _PullWriter(
        local_root,
        remote_url,
        RemoteRecord(local_root, remote_url, server_of(store)),
        report,
        refused,
    )
    manifest_rel = f"{collection}/versions.json"
    local_snapshot = None
    with suppress(FileNotFoundError):
        local_versions = read_versions(writer.destination(manifest_rel, "versions"))
        local_snapshot = local_versions.current_snapshot
        writer.asset_paths = set(_known_paths(local_root, local_versions))
    writer.item_paths = _local_item_paths(local_root, collection)
    semaphore = asyncio.Semaphore(concurrency)
    counts = {"written": 0, "failed": 0}
    seen: dict[str, str] = {}
    changed = False

    async def fetch(rel: str, kind: str | None = None) -> bool:
        """Download one object. A missing object is skipped."""
        nonlocal changed
        async with semaphore:
            try:
                key = f"{prefix}/{rel}".lstrip("/")
                if rel == manifest_rel:
                    writer.destination(rel, kind)
                    content = await _download_bytes(store, key)
                    manifest = _parse_versions_file(json.loads(content))
                    if manifest.current_version != expected_version or (
                        expected_version is not None
                        and (
                            local_snapshot is None
                            or (remote_snapshot := manifest.current_snapshot) is None
                            or _holds_other_data(local_snapshot, remote_snapshot)
                        )
                    ):
                        changed = True
                        return False
                    writer.write(rel, content, kind)
                else:
                    content = await _download_file_async(store, key, writer, rel, kind=kind)
                seen[rel] = document_digest(rel, content)
            except UnpublishedPathError:
                refused.add(rel)
                return False
            except FileNotFoundError:
                return False
            except Exception as e:
                report("error", f"Failed to download {rel}: {e}")
                counts["failed"] += 1
                return False
        counts["written"] += 1
        return True

    def wanted(files: set[str]) -> set[str]:
        # pull already wrote the assets that versions.json names. clone wrote
        # its own README.md and AGENTS.md, which the remote ones replace.
        return {
            rel
            for rel in files
            if posixpath.basename(rel) in SIDE_FILES or not (local_root / rel).exists()
        }

    try:
        _, ok = await asyncio.gather(
            fetch("versions.json", "versions"),
            _walk_documents(
                writer,
                [*_catalogs_above([collection]), f"{collection}/collection.json"],
                fetch,
                wanted,
            ),
        )
        await fetch(manifest_rel, "versions")
        writer.record.save(seen)
        return counts["written"], counts["failed"] + int(not ok), changed
    finally:
        writer.finish()


# Catalog-wide Pull (Async)


def _report_one_pull_result(
    result: object,
    coll: str,
    index: int,
    total: int,
    collection_errors: dict[str, list[str]],
    report: Report = silent,
) -> int | None:
    """Print the outcome of one collection pull and record any errors."""
    prefix = f"[{index + 1}/{total}]"

    if isinstance(result, BaseException):
        report("error", f"{prefix} Failed {coll}: {result}")
        collection_errors[coll] = [str(result)]
        return None

    if not isinstance(result, tuple):
        report("error", f"{prefix} Failed {coll}: Unknown error")
        collection_errors[coll] = ["Unknown error"]
        return None

    coll, pull_result, err_msg = result
    if err_msg:
        report("error", f"{prefix} Failed {coll}: {err_msg}")
        collection_errors[coll] = [err_msg]
        return None

    if pull_result is None:
        report("error", f"{prefix} Failed {coll}: Unknown error")
        collection_errors[coll] = ["Unknown error"]
        return None

    if pull_result.success:
        if pull_result.up_to_date:
            report("success", f"{prefix} {coll}: Already up to date")
        else:
            report("success", f"{prefix} Pulled {coll}: {pull_result.files_downloaded} file(s)")
        return int(pull_result.files_downloaded)

    if pull_result.uncommitted_changes:
        errors_list = [f"Uncommitted changes: {', '.join(pull_result.uncommitted_changes)}"]
    else:
        errors_list = ["Pull failed"]
    report("error", f"{prefix} Failed {coll}: {', '.join(errors_list)}")
    collection_errors[coll] = errors_list
    return None


async def pull_all_collections_async(  # noqa: PLR0914, PLR0915 - one ordered transport sequence
    remote_url: str,
    local_root: Path,
    *,
    force: bool = False,
    dry_run: bool = False,
    restore: bool = False,
    profile: str | None = None,
    concurrency: int | None = None,
    file_concurrency: int | None = None,
    report: Report = silent,
    show_progress: bool = False,
) -> PullAllResult:
    """Pull all collections in a catalog from cloud storage asynchronously."""
    # Import here to avoid circular dependency
    from portolan_cli.sync.push import discover_collections
    from portolan_cli.version_ops import try_backend_pull
    from portolan_core.run_state import RunState
    from portolan_core.stac_links import catalog_collections

    # Validate URL and create shared store (connection pooling)
    try:
        bucket_url, _prefix = parse_object_store_url(remote_url)
    except ValueError as e:
        raise ValueError(f"Invalid remote URL: {e}") from e

    shared_store: ObjectStore | None = None

    # discover_collections validates catalog and raises ValueError if invalid
    collections = discover_collections(local_root, report=report)
    state = RunState.open(local_root)
    # Plugin history need not have a local versions.json. Keep file discovery
    # intact and include plugin collections from the STAC tree as well.
    collections = sorted(
        set(collections)
        | {
            c
            for c in catalog_collections(local_root)
            if state.backend(state.collection_dir(c)) != "file"
        }
    )
    total = len(collections)

    if total == 0:
        report("warn", "No initialized collections found in catalog")
        report("warn", "Collections need a versions.json file to be pullable")
        return PullAllResult(
            success=True,  # Empty catalog is not a failure, just nothing to do
            total_collections=0,
            successful_collections=0,
            failed_collections=0,
            total_files_downloaded=0,
        )

    report("info", f"Found {total} collection(s) to pull")

    # Track aggregate stats
    successful = 0
    failed = 0
    total_files = 0
    collection_errors: dict[str, list[str]] = {}
    refused: set[str] = set()

    # Determine concurrency
    max_concurrent = concurrency if concurrency is not None else min(total, DEFAULT_CONCURRENCY)
    max_concurrent = min(max_concurrent, total)  # Don't exceed collection count

    report("info", f"Using concurrency: {max_concurrent}")

    # Semaphore for collection-level concurrency control
    semaphore = asyncio.Semaphore(max_concurrent)

    async def pull_one(collection: str) -> tuple[str, PullResult | None, str | None]:
        """Pull a single collection with semaphore control."""
        nonlocal shared_store
        async with semaphore:
            try:
                # A plugin pull is synchronous. A thread keeps the other
                # collections downloading while it runs.
                backend_result = await asyncio.to_thread(
                    try_backend_pull, local_root, remote_url, collection, dry_run, state=state
                )
                if backend_result.handled:
                    return collection, _from_backend(backend_result, dry_run), None
                if shared_store is None and not dry_run:
                    shared_store, _kwargs = _setup_store_and_kwargs(
                        bucket_url, profile, chunk_concurrency=4, report=report
                    )
                # Build kwargs, only including concurrency if explicitly set
                pull_kwargs: dict[str, Any] = {
                    "remote_url": remote_url,
                    "local_root": local_root,
                    "collection": collection,
                    "force": force,
                    "dry_run": dry_run,
                    "restore": restore,
                    "profile": profile,
                    "store": shared_store,  # Reuse connection across collections
                    "report": report,
                    "show_progress": show_progress,
                    # One refresh after all collections takes the shared documents.
                    "documents": [f"{collection}/collection.json"],
                    "refused": refused,
                }
                if file_concurrency is not None:
                    pull_kwargs["concurrency"] = file_concurrency

                result = await pull_async(**pull_kwargs)
                return (collection, result, None)
            except Exception as e:
                return (collection, None, f"{type(e).__name__}: {e}")

    # Run all collection pulls concurrently
    tasks = [pull_one(coll) for coll in collections]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for i, result in enumerate(results):
        files = _report_one_pull_result(result, collections[i], i, total, collection_errors, report)
        if files is None:
            failed += 1
        else:
            successful += 1
            total_files += files

    if shared_store is not None:
        writer = _PullWriter(
            local_root,
            remote_url,
            RemoteRecord(local_root, remote_url, server_of(shared_store)),
            report,
            refused,
        )
        for collection in collections:
            with suppress(FileNotFoundError, ValueError):
                local_versions = read_versions(
                    writer.destination(f"{collection}/versions.json", "versions")
                )
                writer.asset_paths.update(_known_paths(local_root, local_versions))
            writer.item_paths.update(_local_item_paths(local_root, collection))
        try:
            ok, changed = await _refresh_documents(
                shared_store,
                writer,
                _catalogs_above(collections),
                assets=set(),
                new_version=False,
                force=force,
                concurrency=file_concurrency or DEFAULT_CONCURRENCY,
            )
        finally:
            writer.finish()
        total_files += changed
        if not ok:
            collection_errors["root_files"] = ["Failed to download the catalog documents"]

    _warn_refused(refused, report)
    # Summary report
    report("info", f"\n{'=' * 60}")
    if not collection_errors:
        report("success", f"Pulled {successful} collection(s), {total_files} file(s) total")
    else:
        report("warn", f"Completed with errors: {successful} succeeded, {failed} failed")
        for collection, errors in collection_errors.items():
            report("warn", f" {collection}: {', '.join(errors)}")
    conflicts = _report_conflicts(local_root, None, None, report)

    return PullAllResult(
        success=not collection_errors,
        total_collections=total,
        successful_collections=successful,
        failed_collections=failed,
        total_files_downloaded=total_files,
        collection_errors=collection_errors,
        conflicts=conflicts,
    )


def pull_all_collections(
    remote_url: str,
    local_root: Path,
    *,
    force: bool = False,
    dry_run: bool = False,
    restore: bool = False,
    profile: str | None = None,
    workers: int | None = None,
    file_concurrency: int | None = None,
    report: Report = silent,
    show_progress: bool = False,
) -> PullAllResult:
    """Pull all collections in a catalog from cloud storage (sync wrapper)."""
    return asyncio.run(
        pull_all_collections_async(
            remote_url=remote_url,
            local_root=local_root,
            force=force,
            dry_run=dry_run,
            restore=restore,
            profile=profile,
            concurrency=workers,
            file_concurrency=file_concurrency,
            report=report,
            show_progress=show_progress,
        )
    )


def _from_backend(backend_result: BackendPullResult, dry_run: bool) -> PullResult:
    """Return the PullResult of a pull that a non-file backend ran."""
    return PullResult(
        success=backend_result.success,
        files_downloaded=backend_result.files_downloaded,
        files_skipped=backend_result.files_skipped,
        local_version=backend_result.local_version,
        remote_version=backend_result.remote_version,
        up_to_date=backend_result.up_to_date,
        dry_run=dry_run,
    )


def pull_catalog(
    remote_url: str,
    local_root: Path,
    collection: str | None = None,
    *,
    force: bool = False,
    dry_run: bool = False,
    restore: bool = False,
    profile: str | None = None,
    workers: int | None = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    report: Report = silent,
    show_progress: bool = False,
) -> PullResult | PullAllResult | BackendPull:
    """Run ``portolan pull``: pull one collection, or each collection of the catalog."""
    if collection is None:
        return pull_all_collections(
            remote_url=remote_url,
            local_root=local_root,
            force=force,
            dry_run=dry_run,
            restore=restore,
            profile=profile,
            workers=workers,
            file_concurrency=concurrency,
            report=report,
            show_progress=show_progress,
        )

    from portolan_cli.version_ops import try_backend_pull

    backend_result = try_backend_pull(local_root, remote_url, collection, dry_run)
    if backend_result.handled:
        return BackendPull(_from_backend(backend_result, dry_run))
    return pull(
        remote_url=remote_url,
        local_root=local_root,
        collection=collection,
        force=force,
        dry_run=dry_run,
        restore=restore,
        profile=profile,
        concurrency=concurrency,
        report=report,
        show_progress=show_progress,
    )
