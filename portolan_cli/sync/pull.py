"""Pull updates from remote cloud storage catalogs."""

from __future__ import annotations

import asyncio
import json
import logging
import posixpath
import shutil
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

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
    _setup_store_and_kwargs,
    parse_object_store_url,
    server_of,
    stat_object_async,
)
from portolan_core.checksums import compute_checksum
from portolan_core.json_io import write_json_atomic
from portolan_core.run_state import stat_matches
from portolan_core.stac_links import (
    SIDE_FILES,
    owned_item_hrefs,
    published_files_with_types,
    validate_stac_document,
)
from portolan_core.trace import count, span
from portolan_core.versions import (
    Asset,
    Version,
    VersionsFile,
    _parse_versions_file,
    read_versions,
    write_versions,
)

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from collections.abc import Set as AbstractSet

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


class UnpublishedPathError(ValueError):
    """A remote path that push always excludes."""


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
    if not versions.versions:
        return {}
    current = next(
        (v for v in versions.versions if v.version == versions.current_version),
        versions.versions[-1],
    )
    return current.assets


def detect_uncommitted_changes(
    catalog_root: Path,
    collection: str,
) -> list[str]:
    """Detect local files that differ from what versions.json says they should be."""
    # versions.json at collection root
    versions_path = catalog_root / collection / "versions.json"

    try:
        versions_file = read_versions(versions_path)
    except FileNotFoundError:
        # No versions.json means no tracked files, no uncommitted changes
        return []

    uncommitted = []

    for asset_name, asset in _current_assets(versions_file).items():
        try:
            local_path = _validate_safe_path(catalog_root, asset.href)
        except UnpublishedPathError:
            continue

        if not local_path.exists():
            # File is missing - this is an uncommitted change (deletion)
            uncommitted.append(asset_name)
            continue

        # Fast path: the size and mtime match the record, so the file is unchanged.
        if stat_matches(local_path.stat(), asset.mtime, asset.size_bytes):
            continue

        # Slow path: compute checksum (either mtime not recorded or mtime/size changed)
        actual_checksum = compute_checksum(local_path)
        if actual_checksum != asset.sha256:
            uncommitted.append(asset_name)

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

    missing = []

    for asset_name, asset in _current_assets(versions_file).items():
        # Determine local file path (href is relative to catalog root)
        local_path = catalog_root / asset.href

        if not local_path.exists():
            missing.append(asset_name)

    return missing


# Version Diffing


def _holds_other_data(local: Version, remote: Version) -> bool:
    """Report whether one version number names different bytes on the two sides."""
    return {name: asset.sha256 for name, asset in local.assets.items()} != {
        name: asset.sha256 for name, asset in remote.assets.items()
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
    local_assets = {name: asset.sha256 for name, asset in _current_assets(local_versions).items()}

    # Download new files and files whose checksum differs.
    files_to_download = []
    for name, remote_asset in remote_assets.items():
        if name not in local_assets or local_assets[name] != remote_asset["sha256"]:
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


def _structural_path(path: Path) -> bool:
    return path.name.casefold() in {"catalog.json", "collection.json", "versions.json"} or (
        path.suffix.casefold() == ".json" and path.stem.casefold() == path.parent.name.casefold()
    )


def _local_item_paths(local_root: Path, collection: str) -> set[Path]:
    """The linked item paths, including items whose names differ from their directories."""
    try:
        document = _validate_safe_path(local_root, f"{collection}/collection.json")
        return {path.resolve() for _, path in owned_item_hrefs(document)}
    except (OSError, ValueError, TypeError, AttributeError, RuntimeError):
        return set()


def _asset_destination(
    local_root: Path, href: str, structural_paths: AbstractSet[Path] = frozenset()
) -> Path:
    """A manifest asset cannot replace a structural document of the catalog."""
    target = _validate_safe_path(local_root, href)
    if (
        target in structural_paths
        or _structural_path(Path(href))
        or _structural_path(target.relative_to(local_root.resolve()))
    ):
        raise ValueError(f"Manifest asset names a structural document: {href}")
    return target


def _downloadable_files(
    root: Path, files: list[str], assets: dict[str, dict[str, str | int]], refused: set[str]
) -> list[str]:
    """Leave refused control paths out of download and restoration counts."""
    allowed = []
    for name in files:
        href = str(assets.get(name, {}).get("href", ""))
        try:
            _validate_safe_path(root, href)
        except UnpublishedPathError:
            refused.add(href)
            continue
        except ValueError:
            pass  # The downloader reports other invalid paths as errors.
        allowed.append(name)
    return allowed


def _plan_downloads(
    root: Path, collection: str, diff: VersionDiff, restore: bool, refused: set[str]
) -> list[str]:
    diff.files_to_download = _downloadable_files(
        root, diff.files_to_download, diff.remote_assets, refused
    )
    if not restore:
        return []
    missing = [f for f in find_missing_files(root, collection) if f not in diff.files_to_download]
    return _downloadable_files(root, missing, diff.remote_assets, refused)


def _download_assets(
    remote_url: str,
    local_root: Path,
    files_to_download: list[str],
    remote_assets: dict[str, dict[str, str | int]],
    profile: str | None = None,
    dry_run: bool = False,
    report: Report = silent,
) -> tuple[int, int]:
    """Download assets from remote."""
    downloaded = 0
    failed = 0
    total = len(files_to_download)
    refused: set[str] = set()

    for i, filename in enumerate(files_to_download, 1):
        asset = remote_assets.get(filename)
        if not asset:
            continue

        # Build URLs
        href = str(asset["href"])

        try:
            local_path = _asset_destination(local_root, href)
        except UnpublishedPathError:
            refused.add(href)
            continue

        remote_asset_url = f"{remote_url.rstrip('/')}/{href}"

        if dry_run:
            report("info", f"[DRY RUN] Would download ({i}/{total}): {filename}")
            continue

        # Progress reporting for large downloads
        report("info", f"Downloading ({i}/{total}): {filename}")

        # Ensure parent directory exists
        local_path.parent.mkdir(parents=True, exist_ok=True)

        result = download_file(
            source=remote_asset_url,
            destination=local_path,
            profile=profile,
            overwrite=True,
            report=report,
        )

        if result.success:
            downloaded += 1
        else:
            failed += 1

    _warn_refused(refused, report)
    return downloaded, failed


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

    uncommitted = detect_uncommitted_changes(local_root, collection)
    # A pull that failed late leaves files that already hold the remote bytes.
    conflicts = [
        f
        for f in uncommitted
        if f in diff.files_to_download and not _holds(local_root, diff.remote_assets.get(f))
    ]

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


def _holds(local_root: Path, asset: dict[str, str | int] | None) -> bool:
    """Report whether the local file of a remote asset holds the remote bytes."""
    if asset is None:
        return False
    path = local_root / str(asset["href"])
    return path.is_file() and compute_checksum(path) == asset["sha256"]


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
    local_path: Path,
    *,
    stac_type: str | None = None,
    keep: Callable[[], None] | None = None,
) -> tuple[bool, int]:
    """Download a single file asynchronously."""
    # Use a temp file to avoid corrupting existing files on failure
    temp_path = local_path.with_name(f".{local_path.name}.{uuid4().hex}.part")

    try:
        # Ensure parent directory exists
        local_path.parent.mkdir(parents=True, exist_ok=True)

        # Use obstore's async get
        response = await obs.get_async(store, remote_key)
        content = await response.bytes_async()

        # Write to temp file first
        temp_path.write_bytes(content)
        if stac_type is not None:
            validate_stac_document(json.loads(temp_path.read_bytes()), stac_type)

        if (
            keep is not None
            and local_path.is_file()
            and compute_checksum(local_path) != compute_checksum(temp_path)
        ):
            keep()
        temp_path.replace(local_path)

        return True, len(content)
    except Exception:
        # Clean up temp file only (preserve original if it exists)
        if temp_path.exists():
            temp_path.unlink()
        raise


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
    local_root: Path,
    files_to_download: list[str],
    remote_assets: dict[str, dict[str, str | int]],
    concurrency: int = DEFAULT_CONCURRENCY,
    *,
    tracked: AbstractSet[str] = frozenset(),
    structural_paths: AbstractSet[Path] = frozenset(),
    refused: set[str],
    report: Report = silent,
    # The library draws the bar only when the caller asks. Moving the renderer
    # to the CLI is a follow-up.
    show_progress: bool = False,
) -> tuple[int, int]:
    """Download assets concurrently using asyncio."""
    from portolan_cli.async_utils import AsyncProgressReporter

    if not files_to_download:
        return 0, 0

    # Calculate total bytes for progress bar
    total_bytes = sum(int(remote_assets.get(f, {}).get("size_bytes", 0)) for f in files_to_download)

    # Semaphore for concurrency control
    semaphore = asyncio.Semaphore(concurrency)
    circuit_breaker = CircuitBreaker(failure_threshold=10)

    downloaded = 0
    failed = 0
    total = len(files_to_download)
    pull_id = _pull_id()
    replaced: list[str] = []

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

            try:
                local_path = _asset_destination(local_root, href, structural_paths)
            except UnpublishedPathError:
                refused.add(href)
                progress.advance(0)
                return None
            except ValueError as e:
                return filename, False, str(e), 0

            # Construct remote_key by joining prefix and href
            # Strip leading/trailing slashes for proper normalization
            remote_key = f"{prefix.strip('/')}/{href.lstrip('/')}" if prefix else href.lstrip("/")

            def keep() -> None:
                _keep_replaced(local_root, pull_id, href, local_path)
                replaced.append(href)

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
                            local_path,
                            keep=keep if href not in tracked else None,
                        )
                        circuit_breaker.record_success()
                        logger.debug("Downloaded: %s", filename)
                        return filename, True, None, file_size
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
                downloaded += int(success_flag)
                failed += int(not success_flag)
                progress.advance(bytes_downloaded)
                if err_msg:
                    report("error", f"Failed {filename}: {err_msg}")

    _report_replaced(replaced, pull_id, "asset", report)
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
) -> int:
    """Populate missing file:size values in STAC assets via HTTP HEAD."""
    collection_dir = local_root / collection
    collection_json = collection_dir / "collection.json"

    if not collection_json.exists():
        return 0

    populated = 0
    base_url = f"{remote_url}/{collection}"

    try:
        _validate_safe_path(local_root, collection_json.relative_to(local_root).as_posix())
    except ValueError:
        return 0
    populated += await _process_stac_file_sizes(collection_json, base_url, "")

    # Process item.json files
    for item_json in collection_dir.rglob("*.json"):
        if item_json.name in ("collection.json", "versions.json"):
            continue
        rel_path = item_json.parent.relative_to(local_root).as_posix()
        try:
            _validate_safe_path(local_root, item_json.relative_to(local_root).as_posix())
        except ValueError:
            continue
        item_base = f"{remote_url}/{rel_path}"
        # item_base already includes rel_path, so pass "" to avoid URL duplication
        populated += await _process_stac_file_sizes(item_json, item_base, "")

    return populated


async def _enrich_file_sizes_safe(
    local_root: Path,
    collection: str,
    remote_url: str,
) -> None:
    """Safely enrich STAC assets with file:size metadata."""
    try:
        sizes_populated = await _populate_missing_file_sizes(
            local_root=local_root,
            collection=collection,
            remote_url=remote_url,
        )
        logger.debug("Populated file:size for %d asset(s)", sizes_populated)
    except Exception:
        # File sizes are optional. Record why the enrichment stopped.
        logger.debug("Could not populate file:size for %s", collection, exc_info=True)


async def _process_stac_file_sizes(
    stac_file: Path,
    base_url: str,
    rel_path: str,
) -> int:
    """Process a single STAC file and populate missing file:size values."""
    import json

    try:
        data = json.loads(stac_file.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return 0

    # Skip non-STAC files
    stac_type = data.get("type")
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
        asset_url = _resolve_asset_url(href, base_url, rel_path)

        if await _fetch_and_set_file_size(asset, asset_url):
            modified = True
            populated += 1
            logger.debug("Fetched file:size for %s:%s", stac_file.name, asset_key)

    if modified:
        write_json_atomic(stac_file, data)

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

    versions_path = _validate_safe_path(local_root, f"{collection}/versions.json")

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
    refused_paths = set() if refused is None else refused

    def finish(result: PullResult) -> PullResult:
        _warn_refused(refused_paths if refused is None else None, report)
        return result

    files_to_restore = _plan_downloads(local_root, collection, diff, restore, refused_paths)

    # Check if up to date (considering restore mode)
    versions_match = not diff.is_behind and not diff.is_local_ahead and not diff.is_diverged
    refresh = partial(
        _refresh_collection,
        store,
        remote_url,
        local_root,
        collection,
        diff,
        documents=documents,
        new_version=not versions_match and not diff.is_local_ahead,
        force=force,
        profile=profile,
        concurrency=concurrency,
        report=report,
        refused=refused_paths,
    )
    # An unpushed version is no reason to refuse the documents. --force discards it.
    unpushed = diff.is_local_ahead and not diff.is_diverged and not force
    if (versions_match or unpushed) and not files_to_restore:
        ok, changed = await refresh()
        conflicts = _report_conflicts(local_root, collection, documents, report)
        return finish(_document_result(ok, changed, diff, conflicts, report))

    # Merge restore files into download list
    all_files_to_download = diff.files_to_download + files_to_restore

    # Data loss prevention checks
    sync_conflict = _check_sync_state_conflicts(diff, force, report)
    if sync_conflict is not None:
        return finish(sync_conflict)

    uncommitted_conflict = _check_uncommitted_conflicts(local_root, collection, diff, force, report)
    if uncommitted_conflict is not None:
        return finish(uncommitted_conflict)

    # Report what will be downloaded
    restore_count = len(files_to_restore)
    _report_pull_plan(remote_url, diff.files_to_download, files_to_restore, concurrency, report)

    # Download assets concurrently (reuses store connection)
    with span(
        "pull.download_assets", collection=collection, files=len(all_files_to_download)
    ) as stage:
        downloaded, failed = await _download_assets_async(
            store=store,
            prefix=base_prefix,
            local_root=local_root,
            files_to_download=all_files_to_download,
            remote_assets=diff.remote_assets,
            concurrency=concurrency,
            tracked={asset.href for asset in _current_assets(local_versions).values()},
            structural_paths=_local_item_paths(local_root, collection)
            if all_files_to_download
            else set(),
            refused=refused_paths,
            report=report,
            show_progress=show_progress,
        )
        stage.set(downloaded=downloaded, failed=failed)

    # Handle failures
    if failed > 0:
        report("error", f"Failed to download {failed} file(s)")
        return finish(
            PullResult(
                success=False,
                files_downloaded=downloaded,
                files_skipped=0,
                local_version=diff.local_version,
                remote_version=diff.remote_version,
                files_restored=min(downloaded, restore_count),
            )
        )

    changed = 0
    replaces_version = not versions_match and bool(diff.remote_version)
    if replaces_version or versions_match:
        current, changed = await refresh()
        if not current:
            # The versions.json stays old, so the next pull does this work again.
            return finish(
                PullResult(
                    success=False,
                    files_downloaded=downloaded + changed,
                    files_skipped=0,
                    local_version=diff.local_version,
                    remote_version=diff.remote_version,
                )
            )

    # Populate missing file:size values via HTTP HEAD
    with span("pull.populate_sizes", collection=collection):
        await _enrich_file_sizes_safe(
            local_root=local_root,
            collection=collection,
            remote_url=remote_url,
        )

    # Update local versions.json (only if version actually changed)
    versions_path.parent.mkdir(parents=True, exist_ok=True)
    if replaces_version:
        write_versions(versions_path, remote_versions)
        # The next push must not put the old entry back into the root versions.json.
        latest = remote_versions.versions[-1]
        update_catalog_index(local_root, {collection: CollectionSummary.of(latest)})
        report("success", f"Updated to version {diff.remote_version}")
    elif restore_count > 0:
        report("success", f"Restored {restore_count} missing file(s)")

    return finish(
        PullResult(
            success=True,
            files_downloaded=downloaded + changed,
            files_skipped=len(all_files_to_download) - downloaded,
            local_version=diff.local_version,
            remote_version=diff.remote_version,
            files_restored=restore_count,
            conflicts=_report_conflicts(local_root, collection, documents, report),
        )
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


def _pull_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")


def _keep_replaced(local_root: Path, pull_id: str, rel: str, target: Path) -> None:
    make_local_dir(local_root / REPLACED_DIR)
    kept = local_root / REPLACED_DIR / pull_id / rel
    kept.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(target, kept)


def _report_replaced(replaced: list[str], pull_id: str, kind: str, report: Report) -> None:
    if replaced:
        report(
            "warn",
            f"Replaced {len(replaced)} local {kind}(s) with the remote ones: "
            f"{', '.join(sorted(replaced))}. "
            f"The old files are in {(REPLACED_DIR / pull_id).as_posix()}/",
        )


@dataclass
class _DocumentRefresh:
    """Bring documents to the remote state, and keep a copy of each one that also changed here."""

    store: ObjectStore
    remote_url: str
    local_root: Path
    new_version: bool
    #: An unpushed version describes the local documents, so they stay.
    unpushed: bool
    force: bool
    record: RemoteRecord
    #: Each pull has its own directory, so a later pull cannot overwrite a kept file.
    pull_id: str = field(default_factory=_pull_id)
    seen: dict[str, str] = field(default_factory=dict)
    replaced: list[str] = field(default_factory=list)
    returned: list[str] = field(default_factory=list)
    unknown: list[str] = field(default_factory=list)
    changed: int = 0

    async def fetch(self, rel: str, stac_type: str | None) -> None:
        """Take one document from the remote when the remote copy is the one to keep."""
        target = _validate_safe_path(self.local_root, rel)
        _, prefix = parse_object_store_url(self.remote_url)
        key = f"{prefix}/{rel}".lstrip("/")
        if target.exists() and await self._holds_the_newer(rel, key, target):
            return
        incoming = target.with_name(f".{target.name}.{uuid4().hex}.remote")
        try:
            await _download_file_async(self.store, key, incoming, stac_type=stac_type)
            if stac_type is None and target.suffix.lower() == ".json":
                json.loads(incoming.read_bytes())
            self._take(rel, target, incoming)
        finally:
            incoming.unlink(missing_ok=True)

    def _side(self, rel: str, target: Path, remote: str) -> Side:
        from portolan_cli.sync.push import _published_bytes

        content = _published_bytes(self.local_root.resolve(), self.remote_url, target)
        return changed_side(document_digest(rel, content), remote, self.record.get(rel, remote))

    async def _holds_the_newer(self, rel: str, key: str, target: Path) -> bool:
        """Report whether the SHA-256 of the object shows that the local document stays."""
        if rel == "catalog.json":
            # The digest of the root catalog.json covers its child links, so it cannot decide.
            return False
        remote = (await stat_object_async(self.store, key)).sha256
        if remote is None or not self._keeps_local(side := self._side(rel, target, remote)):
            return False
        self._note_kept(rel, remote, side)
        return True

    def _take(self, rel: str, target: Path, incoming: Path) -> None:
        """Put the downloaded document in place, or beside a local one that stays."""
        remote = document_digest(rel, incoming.read_bytes())
        if not target.exists():
            if self.record.get(rel) is not None:
                self.returned.append(rel)
            incoming.replace(target)
            self.changed += 1
        elif self._keeps_local(side := self._side(rel, target, remote)):
            self._note_kept(rel, remote, side)
            return
        elif side == "both" and self.unpushed:
            make_local_dir(self.local_root / INCOMING_DIR)
            copy = self.record.incoming(self.pull_id) / rel
            copy.parent.mkdir(parents=True, exist_ok=True)
            incoming.replace(copy)
        else:
            self._replace(rel, target, incoming, keep=side != "remote")
        self.seen[rel] = remote

    def _keeps_local(self, side: Side) -> bool:
        if side == "same" or self.force:
            return side == "same"
        return side == "local" or (side == "unknown" and not self.new_version)

    def _note_kept(self, rel: str, remote: str, side: Side) -> None:
        if side == "same":
            self.seen[rel] = remote
        elif side == "unknown":
            self.unknown.append(rel)

    def _replace(self, rel: str, target: Path, incoming: Path, *, keep: bool) -> None:
        if keep:
            _keep_replaced(self.local_root, self.pull_id, rel, target)
            self.replaced.append(rel)
        if rel == "catalog.json":
            # The local child links name the collections that this checkout holds.
            incoming.write_bytes(with_child_links_of(incoming.read_bytes(), target.read_bytes()))
        incoming.replace(target)
        self.changed += 1

    def finish(self, report: Report) -> None:
        """Save the record, and list the documents that changed on both sides."""
        self.record.save(self.seen)
        if self.force:
            self.record.settle(self.seen)
        _report_replaced(self.replaced, self.pull_id, "document", report)
        if self.returned:
            report(
                "warn",
                f"Downloaded {len(self.returned)} document(s) again that this checkout no longer "
                f"had: {', '.join(sorted(self.returned))}",
            )
        if self.unknown:
            report(
                "warn",
                f"{len(self.unknown)} local document(s) differ from the remote, and pull leaves "
                f"them: {', '.join(sorted(self.unknown))}. This checkout has no record of the "
                "remote, so it cannot tell which copy is newer. Use --force to take the remote ones",
            )


async def _refresh_documents(
    store: ObjectStore,
    remote_url: str,
    local_root: Path,
    documents: list[str],
    *,
    assets: set[str],
    new_version: bool,
    force: bool,
    concurrency: int,
    report: Report,
    refused: set[str],
    unpushed: bool = False,
) -> tuple[bool, int]:
    """Bring ``documents`` and the files that they name to the remote state.

    Return whether each download worked, and the number of files that changed.
    """
    semaphore = asyncio.Semaphore(concurrency)
    refresh = _DocumentRefresh(
        store,
        remote_url,
        local_root,
        new_version,
        unpushed,
        force,
        RemoteRecord(local_root, remote_url, server_of(store)),
    )
    failed = False

    async def fetch(rel: str, stac_type: str | None) -> bool:
        nonlocal failed
        async with semaphore:
            try:
                await refresh.fetch(rel, stac_type)
            except UnpublishedPathError:
                refused.add(rel)
                return False
            except FileNotFoundError:
                # The remote has no such object. A local file still names the files below it.
                return (local_root / rel).is_file()
            except Exception as e:
                report("error", f"Failed to download {rel}: {e}")
                failed = True
                return False
        return True

    ok = await _walk_documents(
        local_root, documents, fetch, lambda files: files - assets, refused=refused, report=report
    )
    refresh.finish(report)
    return ok and not failed, refresh.changed


async def _refresh_collection(
    store: ObjectStore,
    remote_url: str,
    local_root: Path,
    collection: str,
    diff: VersionDiff,
    *,
    documents: list[str] | None,
    new_version: bool,
    force: bool,
    profile: str | None,
    concurrency: int,
    report: Report,
    refused: set[str],
) -> tuple[bool, int]:
    """Refresh the documents of one pull. They change without a new version too."""
    if documents is None:
        documents = [*_catalogs_above([collection]), f"{collection}/collection.json"]
    if not documents:
        return True, 0
    with span("pull.documents", collection=collection):
        ok, changed = await _refresh_documents(
            store,
            remote_url,
            local_root,
            documents,
            assets={str(asset["href"]) for asset in diff.remote_assets.values()},
            new_version=new_version,
            unpushed=diff.is_local_ahead and not force,
            force=force,
            concurrency=concurrency,
            report=report,
            refused=refused,
        )
        if ok and changed:
            ok = await _still_current(remote_url, collection, profile, diff.remote_version, report)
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
    local_root: Path,
    documents: list[str],
    fetch: Callable[[str, str | None], Awaitable[bool]],
    wanted: Callable[[set[str]], set[str]],
    *,
    refused: set[str],
    report: Report = silent,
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
                json.loads((local_root / document_rel).read_bytes()), stac_type
            )
        except (OSError, ValueError, RecursionError) as e:
            report("error", f"Failed to read {document_rel}: {e}")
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
            target = _validate_safe_path(local_root, rel)
            if target.name.casefold() in {"catalog.json", "collection.json", "versions.json"}:
                files.remove(rel)
        except UnpublishedPathError:
            refused.add(rel)
            files.remove(rel)
        except ValueError as e:
            report("error", f"Failed to download {rel}: {e}")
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
    semaphore = asyncio.Semaphore(concurrency)
    counts = {"written": 0, "failed": 0}
    seen: dict[str, str] = {}

    async def fetch(rel: str, stac_type: str | None = None) -> bool:
        """Download one object. A missing object is skipped."""
        async with semaphore:
            try:
                target = _validate_safe_path(local_root, rel)
                await _download_file_async(
                    store, f"{prefix}/{rel}".lstrip("/"), target, stac_type=stac_type
                )
                seen[rel] = document_digest(rel, target.read_bytes())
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

    documents = _catalogs_above([collection])
    _, _, ok = await asyncio.gather(
        fetch("versions.json"),
        fetch(f"{collection}/versions.json"),
        _walk_documents(
            local_root,
            [*documents, f"{collection}/collection.json"],
            fetch,
            wanted,
            refused=refused,
            report=report,
        ),
    )
    RemoteRecord(local_root, remote_url, server_of(store)).save(seen)
    return counts["written"], counts["failed"] + int(not ok), False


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
        ok, changed = await _refresh_documents(
            shared_store,
            remote_url,
            local_root,
            _catalogs_above(collections),
            assets=set(),
            new_version=False,
            force=force,
            concurrency=file_concurrency or DEFAULT_CONCURRENCY,
            report=report,
            refused=refused,
        )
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
