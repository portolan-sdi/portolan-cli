"""Push module - sync local catalog changes to cloud object storage."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import fnmatch  # Module-level import for performance (used in hot path)
import hashlib
import json
import os
import posixpath
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, fields
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

import obstore as obs
from obstore.exceptions import (
    AlreadyExistsError,
    NotSupportedError,
    PermissionDeniedError,
    PreconditionError,
)

from portolan_cli.async_utils import (
    AsyncIOExecutor,
    AsyncProgressReporter,
    CircuitBreakerError,
    drain_task,
    gather_ended,
    get_default_concurrency,
)
from portolan_cli.catalog import intermediate_catalog_ids
from portolan_cli.derived_assets import is_optional_derivative
from portolan_cli.logo import LOGO_ASSETS_DIRNAME
from portolan_cli.partitioning import (
    configured_remote,
    missing_partitions,
    reference_published_partitions,
    require_partitions,
)
from portolan_cli.sync.drift import drifted_assets, recording_commands
from portolan_cli.sync.remote_record import (
    RemoteRecord,
    Side,
    changed_side,
    document_digest,
    list_conflicts,
    merge_root_catalog,
    merge_root_index,
    open_conflicts,
    safe_remote_async,
    safe_remote_exception,
    safe_remote_message,
    safe_remote_report,
    safe_remote_url,
    without_dead_links,
)
from portolan_cli.sync.report import Report, silent, tell
from portolan_cli.sync.upload import (
    ObjectStat,
    ObjectStore,
    UnpublishedPathError,
    backup_object_async,
    content_type_drifted,
    content_type_for,
    content_type_writer,
    copy_object_async,
    delete_object_if_match,
    etag_of,
    kept_attributes,
    put_object,
    put_object_async,
    require_conditional_restoration,
    server_of,
    setup_store,
    stat_object_async,
)
from portolan_core.checksums import compute_checksum, normalized_sha256
from portolan_core.errors import (
    ConfigError,
    LinkOutsideCatalogError,
    PartitionFilesMissingError,
    PushDriftError,
    PushVerifyError,
)
from portolan_core.run_state import RunState
from portolan_core.stac_links import (
    STRUCTURAL_FILE_TYPES,
    published_files_with_types,
    published_tree,
    validate_stac_document,
    versioned_collections,
)
from portolan_core.trace import count, span, submit
from portolan_core.versions import _parse_versions_file

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Container, Iterable, Mapping

    from obstore import PutMode, PutResult

_KIB = 1024

__all__ = [
    "PushVersionDiff",
    "UploadMetrics",
    "VerifyReport",
    "VersionDiff",  # Deprecated alias
    "discover_collections",
    "format_file_size",
    "format_speed",
    "get_default_workers",
    "push",
    "push_all_collections",
    "push_async",
    "run_push",
]


def get_default_workers() -> int:
    """Get default number of workers for parallel operations."""
    return get_default_concurrency()


# Exceptions


class PushConflictError(Exception):
    """Raised when push detects conflict with remote state."""


# Data Classes


@dataclass
class VerifyReport:
    """Counts from ``push --verify``.

    ``size_only`` objects record no SHA-256. ``type_unfixed`` ones keep a wrong Content-Type.
    """

    checked: int = 0
    mismatched: int = 0
    size_only: int = 0
    type_fixed: int = 0
    type_unfixed: int = 0

    def merge(self, other: VerifyReport) -> None:
        """Add the counts of another report to this one."""
        for item in fields(self):
            setattr(self, item.name, getattr(self, item.name) + getattr(other, item.name))


def verify_data(verify: VerifyReport | None) -> dict[str, Any]:
    """Return the ``verify`` field of the push JSON data, or no field without a verify."""
    if verify is None:
        return {}
    return {
        "verify": {
            "checked": verify.checked,
            "mismatched": verify.mismatched,
            "size_only": verify.size_only,
            "type_fixed": verify.type_fixed,
            "type_unfixed": verify.type_unfixed,
        }
    }


@dataclass
class PushResult:
    """Result of a push operation."""

    success: bool
    files_uploaded: int
    versions_pushed: int
    conflicts: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    metadata_errors: list[str] = field(default_factory=list)
    dry_run: bool = False
    would_push_versions: int = 0
    would_push_files: int = 0
    metrics: UploadMetrics | None = None
    verify: VerifyReport | None = None
    landed: bool = False

    @property
    def has_metadata_errors(self) -> bool:
        """True if any metadata files failed to upload."""
        return len(self.metadata_errors) > 0

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON data of ``portolan push --collection``."""
        if not self.success:
            if not self.landed:
                return verify_data(self.verify)
            return {
                "landed": True,
                "files_uploaded": self.files_uploaded,
                "versions_pushed": self.versions_pushed,
                **verify_data(self.verify),
            }
        return {
            "files_uploaded": self.files_uploaded,
            "versions_pushed": self.versions_pushed,
            "conflicts": self.conflicts,
            "errors": self.errors,
            **verify_data(self.verify),
        }


@dataclass
class PushVersionDiff:
    """Result of diffing local vs remote versions for push operations."""

    local_only: list[str]
    remote_only: list[str]
    common: list[str]

    @property
    def has_conflict(self) -> bool:
        """True if remote has versions not present locally."""
        return len(self.remote_only) > 0


# Alias for backwards compatibility (deprecated, use PushVersionDiff)
VersionDiff = PushVersionDiff


@dataclass
class UploadMetrics:
    """Tracks upload performance metrics for summary display."""

    total_bytes: int = 0
    total_duration: float = 0.0
    file_count: int = 0
    elapsed_seconds: float = 0.0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_elapsed(self, elapsed: float) -> None:
        """Record wall-clock elapsed time directly (thread-safe)."""
        with self._lock:
            self.elapsed_seconds += elapsed

    def record(self, size_bytes: int, duration_seconds: float) -> None:
        """Record metrics for a single upload (thread-safe)."""
        with self._lock:
            self.total_bytes += size_bytes
            self.total_duration += duration_seconds
            self.file_count += 1

    @property
    def average_speed(self) -> float:
        """Average upload speed in bytes per second."""
        # Prefer wall-clock time for accurate speed calculation
        if self.elapsed_seconds > 0:
            return self.total_bytes / self.elapsed_seconds
        # Fallback to total_duration (sum of individual task times)
        if self.total_duration == 0:
            return 0.0
        return self.total_bytes / self.total_duration

    def to_attrs(self) -> dict[str, float | int]:
        """Return the metrics as span attributes for ``push.assets``."""
        with self._lock:
            return {
                "files": self.file_count,
                "bytes": self.total_bytes,
                "elapsed_seconds": round(self.elapsed_seconds, 6),
                "upload_seconds_sum": round(self.total_duration, 6),
                "mb_per_s": round(self.average_speed / (1024 * 1024), 3),
            }

    def merge(self, other: UploadMetrics) -> None:
        """Merge metrics from another instance (thread-safe)."""
        with self._lock:
            self.elapsed_seconds += other.elapsed_seconds
            self.total_bytes += other.total_bytes
            self.total_duration += other.total_duration
            self.file_count += other.file_count


# Formatting Utilities


def format_file_size(size_bytes: int) -> str:
    """Format file size in human-readable form."""
    if size_bytes < _KIB:
        return f"{size_bytes} B"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    if size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MB"
    return f"{size_bytes / (1024 * 1024 * 1024):.1f} GB"


def format_speed(bytes_per_second: float) -> str:
    """Format upload speed in human-readable form."""
    if bytes_per_second < _KIB:
        return f"{int(bytes_per_second)} B/s"
    if bytes_per_second < 1024 * 1024:
        return f"{bytes_per_second / 1024:.1f} KiB/s"
    if bytes_per_second < 1024 * 1024 * 1024:
        return f"{bytes_per_second / (1024 * 1024):.1f} MiB/s"
    return f"{bytes_per_second / (1024 * 1024 * 1024):.1f} GiB/s"


# Version Diffing


def diff_version_lists(local_versions: list[str], remote_versions: list[str]) -> PushVersionDiff:
    """Compute diff between local and remote version string lists."""
    local_set = set(local_versions)
    remote_set = set(remote_versions)

    # Preserve order from original lists
    local_only = [v for v in local_versions if v not in remote_set]
    remote_only = [v for v in remote_versions if v not in local_set]
    common = [v for v in local_versions if v in remote_set]

    return PushVersionDiff(
        local_only=local_only,
        remote_only=remote_only,
        common=common,
    )


# Local Versions Reading


def _read_local_versions(catalog_root: Path, collection: str) -> dict[str, Any]:
    """Read local versions.json for a collection."""
    # versions.json at collection root
    versions_path = catalog_root / collection / "versions.json"

    if not versions_path.exists():
        raise FileNotFoundError(f"versions.json not found: {versions_path}")

    try:
        count("versions_json.reads")
        data = json.loads(_source_path(catalog_root, versions_path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Invalid versions.json schema: the document is not an object")
        return data
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in versions.json: {e}") from e


# Remote Versions Fetching


def _parse_remote_versions(content_bytes: bytes, meta: Any) -> tuple[dict[str, Any], str | None]:
    """Parse a fetched remote versions.json and read its ETag.

    The ETag comes from the same get() result, which avoids a TOCTOU race.
    """
    etag = etag_of(meta) if meta else None
    count("versions_json.reads")
    versions_data = json.loads(content_bytes)
    if not isinstance(versions_data, dict):
        raise ValueError("Invalid versions.json schema: the document is not an object")
    return versions_data, etag


def _is_not_found(e: Exception) -> bool:
    """Return True for a "not found" error. Cloud providers report it differently."""
    error_str = str(e).lower()
    error_type = type(e).__name__.lower()
    return any(
        x in error_str or x in error_type
        for x in ["notfound", "404", "nosuchkey", "does not exist"]
    )


# Asset Upload


def _current_snapshot(versions_data: dict[str, Any] | None) -> dict[str, Any] | None:
    """Return the current version entry of a versions.json document."""
    if versions_data is None:
        return None

    versions: list[dict[str, Any]] = versions_data.get("versions", [])
    if not versions:
        return None

    current_name = versions_data.get("current_version")
    return next((v for v in versions if v.get("version") == current_name), versions[-1])


def _snapshot_entries(snapshot: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """Map each href in a version snapshot to its asset entry."""
    if snapshot is None:
        return {}

    entries: dict[str, dict[str, Any]] = {}
    assets = snapshot.get("assets", {})
    if not isinstance(assets, dict):
        raise ValueError("Invalid versions.json schema: assets must be an object")
    for asset_name, asset_data in assets.items():
        if not isinstance(asset_data, dict):
            raise ValueError("Invalid versions.json schema: invalid asset entry")
        href = asset_data.get("href", asset_name)
        if not isinstance(href, str) or not href:
            raise ValueError("Invalid versions.json schema: invalid asset href")
        digest = normalized_sha256(asset_data.get("sha256"))
        if href in entries and (
            normalized_sha256(entries[href].get("sha256")) or entries[href].get("sha256")
        ) != (digest or asset_data.get("sha256")):
            raise PushConflictError(f"Conflicting manifest checksums at {href}")
        entries[href] = (
            {**asset_data, "sha256": digest}
            if digest is not None and digest != asset_data.get("sha256")
            else asset_data
        )
    return entries


def _snapshot_hashes(snapshot: dict[str, Any] | None) -> dict[str, str | None]:
    """Map each href in a version snapshot to its sha256."""
    return {href: entry.get("sha256") for href, entry in _snapshot_entries(snapshot).items()}


def _validated_manifest_claims(data: dict[str, Any]) -> dict[str, str | None]:
    _parse_versions_file(data)
    claims = _snapshot_hashes(_current_snapshot(data))
    for href, digest in claims.items():
        path = Path(href)
        if _security_excluded(path):
            continue
        if (
            path.is_absolute()
            or ".." in path.parts
            or "\\" in href
            or normalized_sha256(digest) is None
        ):
            raise ValueError(f"Invalid manifest asset entry: {href}")
    return claims


def _publishable_entries(
    snapshot: dict[str, Any] | None, catalog_root: Path | None = None
) -> dict[str, dict[str, Any]]:
    """The snapshot entries whose files may be published, without changing its history."""
    root = catalog_root.resolve() if catalog_root is not None else None
    return {
        href: entry
        for href, entry in _snapshot_entries(snapshot).items()
        if not _security_excluded(Path(href), root)
    }


def _matches_remote(local_sha256: str | None, remote_sha256: str | None) -> bool:
    """Return True when the remote current snapshot records the local bytes."""
    return bool(local_sha256) and remote_sha256 == local_sha256


def _skipped_entries(
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None,
    catalog_root: Path | None = None,
) -> dict[str, dict[str, Any]]:
    """Return the local current entries that the snapshot diff skips."""
    remote_assets = _snapshot_hashes(_current_snapshot(remote_versions_data))
    return {
        href: entry
        for href, entry in _publishable_entries(
            _current_snapshot(versions_data), catalog_root
        ).items()
        if _matches_remote(entry.get("sha256"), remote_assets.get(href))
    }


async def _verify_skipped_assets_async(
    store: ObjectStore,
    prefix: str,
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None,
    *,
    concurrency: int,
    catalog_root: Path | None = None,
    report: Report | None = None,
) -> tuple[dict[str, str | None], VerifyReport, dict[str, ObjectStat]]:
    """Return the ETags of the skipped assets that differ in the store, the counts, and the rest."""
    entries = _skipped_entries(versions_data, remote_versions_data, catalog_root)
    if not entries:
        return {}, VerifyReport(), {}

    async def read(href: str) -> ObjectStat | None:
        try:
            return await stat_object_async(store, f"{prefix}/{href}".lstrip("/"))
        except FileNotFoundError:
            return None

    executor = AsyncIOExecutor[ObjectStat | None](
        concurrency=concurrency, circuit_breaker_threshold=5
    )
    try:
        results = await executor.execute(items=list(entries), operation=read)
    except CircuitBreakerError as e:
        raise PushVerifyError([f"too many failed HEAD requests: {e}"]) from e

    failures = [f"{r.item}: {r.error}" for r in results if r.error is not None]
    mismatched: dict[str, str | None] = {}
    current: dict[str, ObjectStat] = {}
    for result in results:
        href, stat = result.item, result.result
        if stat is not None and _agrees(stat, entries[href]):
            current[href] = stat
        elif stat is None or stat.etag:
            mismatched[href] = None if stat is None else stat.etag
        else:
            failures.append(f"{href}: cannot safely repair an object without an ETag")
    if failures:
        raise PushVerifyError(failures)

    size_only = sum(1 for stat in current.values() if stat.sha256 is None)
    counts = VerifyReport(checked=len(entries), mismatched=len(mismatched), size_only=size_only)
    tell(
        report,
        "info",
        f"Verified {counts.checked} skipped asset(s) against the store, "
        f"{counts.mismatched} missing or with other bytes",
    )
    if size_only:
        tell(
            report,
            "info",
            f"{size_only} of them record no sha256 in the store, so push compared only their size",
        )
    return mismatched, counts, current


def _agrees(stat: ObjectStat, entry: dict[str, Any]) -> bool:
    """Compare the size of an object, and its digest when it records one, with the manifest."""
    size = entry.get("size_bytes")
    if isinstance(size, int) and stat.size != size:
        return False
    return stat.sha256 is None or stat.sha256 == entry.get("sha256")


async def _repair_content_types_async(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    current: dict[str, ObjectStat],
    counts: VerifyReport,
    *,
    concurrency: int,
    report: Report | None = None,
) -> None:
    """Correct the Content-Type of the verified assets without an upload, or name each one."""
    semaphore = asyncio.Semaphore(concurrency)
    wrong: dict[str, str] = {}

    async def compare(href: str, stat: ObjectStat) -> None:
        path = catalog_root / href
        if path.is_file():
            async with semaphore:
                if await asyncio.to_thread(content_type_drifted, href, path, stat.content_type):
                    wrong[href] = await asyncio.to_thread(content_type_for, href, path)

    await asyncio.gather(*(compare(href, stat) for href, stat in current.items()))
    if not wrong:
        return
    named = ", ".join(f"{href} ({current[href].content_type})" for href in sorted(wrong))
    needs = "Push can correct that without an upload only on S3, with 'portolan-cli[aws]' installed"
    try:
        write = content_type_writer(store)
    except Exception as e:  # a bad endpoint or a failing credential provider
        write, needs = None, f"The S3 client did not start: {e}"
    if write is None:
        counts.type_unfixed = len(wrong)
        tell(
            report,
            "warn",
            f"{len(wrong)} object(s) are served with a wrong Content-Type: {named}. {needs}.",
        )
        return

    async def correct(href: str, content_type: str) -> str | None:
        async with semaphore:
            try:
                key = f"{prefix}/{href}".lstrip("/")
                await asyncio.to_thread(write, key, content_type, current[href])
            except Exception as e:
                return f"{href} ({current[href].content_type}): {e}"
        return None

    outcomes = await asyncio.gather(*(correct(*item) for item in wrong.items()))
    # The bytes are right, so a refused copy does not stop the push.
    refused = [message for message in outcomes if message is not None]
    counts.type_unfixed = len(refused)
    counts.type_fixed = len(wrong) - len(refused)
    for message in refused:
        tell(report, "warn", f"Cannot correct the Content-Type of {message}")
    if counts.type_fixed:
        tell(report, "success", f"Corrected the Content-Type of {counts.type_fixed} object(s)")


def _drifted_assets(catalog_root: Path, collection: str, state: RunState) -> list[str]:
    """Return the drifted assets of the local current version. One run checks a collection once."""

    def check(_versions_path: Path) -> list[str]:
        snapshot = _current_snapshot(_read_local_versions(catalog_root, collection))
        return drifted_assets(
            catalog_root, collection, _publishable_entries(snapshot, catalog_root), state
        )

    return state.memo("push.drift", catalog_root / collection / "versions.json", check)


def _resolve_local_asset(
    catalog_root: Path, href: str, version_str: str | None, *, report: Report | None = None
) -> Path | None:
    """Return the local file of an asset to upload, or None to skip it."""
    asset_path = catalog_root / href
    if Path(href).name.casefold() in STRUCTURAL_FILE_TYPES:
        raise PushConflictError(f"Manifest asset is a structural document: {href}")
    if asset_path.exists():
        _source_path(catalog_root, asset_path)
        # The key comes from the href. A link to another catalog file keeps its own name.
        return Path(os.path.normpath(asset_path))
    # The spec calls visual, thumbnail, style and collection-mirror optional derivatives.
    # An absent one must not fail a push. data and source stay a hard error.
    if is_optional_derivative(catalog_root, href):
        tell(report, "warn", f"Optional asset not found, skipped: {href} (version {version_str})")
        return None
    raise FileNotFoundError(f"Asset referenced in version {version_str} not found: {href}")


def _get_assets_to_upload(
    catalog_root: Path,
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None = None,
    *,
    reupload: frozenset[str] = frozenset(),
    report: Report | None = None,
) -> list[Path]:
    """Get list of asset files that need to be uploaded."""
    local_current = _current_snapshot(versions_data)
    version_str = local_current.get("version") if local_current else None
    has_remote = bool(_snapshot_entries(_current_snapshot(remote_versions_data)))
    # Skip only when the remote current snapshot has the same sha256 at the same href.
    # A renamed file still uploads. ``push --verify`` checks the same set.
    skipped = _skipped_entries(versions_data, remote_versions_data)

    assets_to_upload: list[Path] = []
    skipped_count = 0

    for href in _publishable_entries(local_current, catalog_root):
        if href in skipped and href not in reupload:
            skipped_count += 1
            continue
        asset_path = _resolve_local_asset(catalog_root, href, version_str, report=report)
        if asset_path is not None:
            assets_to_upload.append(asset_path)

    # Log diffing results for user feedback
    new_count = len(assets_to_upload)
    if skipped_count > 0 or (has_remote and new_count > 0):
        tell(
            report,
            "info",
            f"Uploading {new_count} new/changed asset(s), skipping {skipped_count} unchanged",
        )

    return assets_to_upload


def _get_reupload_assets(
    catalog_root: Path,
    versions_data: dict[str, Any],
    reupload: frozenset[str],
    *,
    report: Report | None = None,
) -> list[Path]:
    """Return the local files of the hrefs that ``push --verify`` flagged."""
    local_current = _current_snapshot(versions_data)
    version_str = local_current.get("version") if local_current else None
    paths: list[Path] = []
    for href, entry in _publishable_entries(local_current, catalog_root).items():
        if href in reupload:
            asset_path = _resolve_local_asset(catalog_root, href, version_str, report=report)
            if asset_path is not None:
                if compute_checksum(asset_path) != entry.get("sha256"):
                    raise PushVerifyError([f"{href}: local checksum differs from the manifest"])
                paths.append(asset_path)
    return paths


def _repaired_count(prefix: str, reupload: frozenset[str], uploaded_keys: list[str]) -> int:
    """Count the flagged hrefs that push uploaded."""
    written = set(uploaded_keys)
    return sum(1 for href in reupload if f"{prefix}/{href}".lstrip("/") in written)


def _with_metrics(msg: str, metrics: UploadMetrics) -> str:
    """Append the upload size and speed to a summary line when push sent bytes."""
    if metrics.total_bytes > 0:
        msg += f" ({format_file_size(metrics.total_bytes)}, {format_speed(metrics.average_speed)})"
    return msg


# One push or push --all sends each of these notices once. push --all sets a
# fresh set, and the collection tasks inherit it.
_run_notices: contextvars.ContextVar[set[str] | None] = contextvars.ContextVar(
    "push_run_notices", default=None
)

_KEYS_UNREADABLE_NOTICE = (
    "Cannot read which remote keys exist before the upload, so a failed push "
    "keeps every key it wrote. On S3, grant s3:ListBucket for a full rollback."
)


def _warn_once(message: str, *, report: Report | None = None) -> None:
    """Print ``message`` once for each push run."""
    seen = _run_notices.get()
    if seen is not None:
        if message in seen:
            return
        seen.add(message)
    tell(report, "warn", message)


def _target_key(catalog_root: Path, prefix: str, path: Path) -> str:
    """Return the object key of a local catalog file."""
    return f"{prefix}/{path.relative_to(catalog_root).as_posix()}".lstrip("/")


async def _existing_keys(
    store: ObjectStore,
    keys: list[str],
    list_prefix: str,
    concurrency: int,
    *,
    report: Report | None = None,
) -> dict[str, int | None]:
    """Return the size of each key that exists in the store before the upload."""
    below = f"{list_prefix}/"
    existing: dict[str, int | None] = {}
    try:
        listed = {
            str(m["path"]): int(m["size"])
            async for page in obs.list(store, prefix=list_prefix)
            for m in page
        }
        existing.update((k, listed[k]) for k in keys if k in listed)
        probe = [k for k in keys if not k.startswith(below)]
    except Exception:
        _warn_once(_KEYS_UNREADABLE_NOTICE, report=report)
        probe = keys
    semaphore = asyncio.Semaphore(concurrency)
    unreadable: list[str] = []

    async def size_of(key: str) -> None:
        async with semaphore:
            try:
                existing[key] = int((await obs.head_async(store, key))["size"])
            except Exception as e:
                if not (isinstance(e, FileNotFoundError) or _is_not_found(e)):
                    unreadable.append(key)
                    existing[key] = None

    await asyncio.gather(*(size_of(k) for k in probe))
    if unreadable:
        _warn_once(_KEYS_UNREADABLE_NOTICE, report=report)
    return existing


async def _back_up(
    store: ObjectStore,
    sizes: dict[str, int | None],
    prefix: str,
    concurrency: int,
    *,
    report: Report | None = None,
    generations: dict[str, str | None] | None = None,
) -> dict[str, str]:
    """Copy each key that the push will overwrite to a backup key."""
    base = f"{prefix}/.portolan/push-backup/{uuid.uuid4().hex}".lstrip("/")
    semaphore = asyncio.Semaphore(concurrency)
    stopped = False

    async def copy(key: str) -> str | None:
        async with semaphore:
            if stopped:
                return None
            try:
                if generations is None:
                    await copy_object_async(store, key, f"{base}/{key}", sizes[key])
                else:
                    captured = await backup_object_async(store, key, f"{base}/{key}")
                    if captured is None:
                        generations[key] = None
                        return None
                    sizes[key], generations[key] = captured
                return f"{base}/{key}"
            except Exception as e:
                if generations is not None or not (
                    isinstance(e, FileNotFoundError) or _is_not_found(e)
                ):
                    tell(
                        report,
                        "warn",
                        f"Cannot back up {key}: {e}"
                        if generations is not None
                        else f"Cannot back up {key}, a failed push leaves its new bytes: {e}",
                    )
                return None

    keys = list(sizes)
    tasks = [asyncio.ensure_future(copy(k)) for k in keys]
    try:
        copies = await asyncio.gather(*tasks)
    except BaseException:
        # A started copy lands even when the client stops waiting, and nothing
        # reclaims it. Let started copies finish, start no more, then delete every backup key.
        stopped = True
        await asyncio.gather(*tasks, return_exceptions=True)
        for key in keys:
            try:
                await obs.delete_async(store, f"{base}/{key}")
            except Exception as e:
                # A 404 for the bucket can leave the copy in place (Source
                # Cooperative answers a bulk delete on an account with 404).
                gone = isinstance(e, FileNotFoundError) or _is_not_found(e)
                try:
                    stays = not gone or await _key_exists(store, f"{base}/{key}")
                except Exception:  # A failed HEAD cannot show that the copy is gone.
                    stays = True
                if stays:
                    tell(report, "warn", f"Failed to delete the backup of {key}: {e}")
        raise
    return {key: backup for key, backup in zip(keys, copies, strict=True) if backup}


async def _drop_backups(
    store: ObjectStore,
    backups: dict[str, str],
    sizes: dict[str, int | None],
    *,
    restore_over: dict[str, str | None] | None = None,
    report: Report | None = None,
) -> list[str]:
    """Delete each backup key, and return a message for each key that failed."""
    if restore_over is not None and backups:
        tell(report, "warn", f"Restoring {len(backups)} overwritten key(s) from the backups...")
    problems: list[str] = []
    for key, backup in backups.items():
        step = f"restore {key} from {backup}"
        try:
            if (
                restore_over is not None
                and key in restore_over
                and await _remote_etag(store, key) == restore_over[key]
            ):
                await copy_object_async(store, backup, key, sizes.get(key))
            step = f"delete the backup {backup} of {key}"
            await obs.delete_async(store, backup)
        except Exception as e:
            problems.append(f"Could not {step}: {e}")
            tell(report, "warn", problems[-1])
    return problems


async def _keys_to_restore(
    store: ObjectStore,
    prefix: str,
    collection: str,
    local_data: dict[str, Any],
    written: dict[str, str | None],
) -> dict[str, str | None]:
    """Return the keys that a push restores after it lost the versions.json race."""
    try:
        remote, _ = await _fetch_remote_versions_async(store, prefix, collection)
    except Exception:
        return written
    ours = _snapshot_hashes(_current_snapshot(local_data))
    theirs = _snapshot_hashes(_current_snapshot(remote))
    named = {f"{prefix}/{href}".lstrip("/"): ours.get(href) != sha for href, sha in theirs.items()}
    return {key: etag for key, etag in written.items() if named.get(key, ours != theirs)}


def _cleanup_uploaded_assets(
    store: ObjectStore, uploaded_keys: list[str], *, report: Report | None = None
) -> list[str]:
    """Delete the keys that a failed push created, and report each key that stays."""
    if uploaded_keys:
        tell(report, "warn", f"Rolling back {len(uploaded_keys)} uploaded asset(s)...")
    problems: list[str] = []
    for key in uploaded_keys:
        try:
            obs.delete(store, key)
            tell(report, "detail", f"Deleted: {key}")
        except Exception as e:
            problems.append(f"Could not delete {key}: {e}")
            tell(report, "warn", problems[-1])
    return problems


# STAC Metadata File Discovery and Upload


def _required_source(
    catalog_root: Path, path: Path, kind: str, patterns: list[str] | None = None
) -> Path:
    target = _source_path(catalog_root, path, required=True)
    if patterns is not None and any(
        _matches_exclude_pattern(candidate, pattern, catalog_root)
        for candidate in (path, target)
        for pattern in patterns
    ):
        raise PushConflictError(
            f"Refused excluded structural document: {path.relative_to(catalog_root).as_posix()}"
        )
    for candidate in (path, target):
        expected = STRUCTURAL_FILE_TYPES.get(candidate.name.casefold())
        if expected is not None and expected != kind:
            raise PushConflictError(
                f"Refused structural document {path.relative_to(catalog_root).as_posix()}: "
                f"expected {expected}"
            )
    return target


def _refuse_manifest_source(
    catalog_root: Path, path: Path, target: Path, versioned: Container[str]
) -> None:
    if (
        path.relative_to(catalog_root).as_posix() in versioned
        or target.relative_to(catalog_root.resolve()).as_posix() in versioned
        or (isinstance(versioned, _ProtectedPaths) and target in versioned.sources)
    ):
        raise PushConflictError(f"Manifest asset is a required structural document: {path}")


def _linked_documents(
    catalog_root: Path,
    collection: str,
    versioned: Container[str],
    patterns: list[str],
    *,
    validate_assets: bool = True,
) -> dict[Path, str]:
    documents: dict[Path, str] = {}

    def visit(path: Path, kind: str) -> None:
        _local_required_document(
            catalog_root, path, kind, versioned, patterns, validate_assets=validate_assets
        )
        documents[path] = kind

    published_tree(catalog_root, [f"{collection}/collection.json"], visit_document=visit)
    return documents


def _local_required_document(
    root: Path,
    path: Path,
    kind: str,
    versioned: Container[str],
    patterns: list[str],
    *,
    validate_assets: bool = True,
) -> dict[str, Any] | None:
    target = _required_source(root, path, kind, patterns)
    _refuse_manifest_source(root, path, target, versioned)
    if not target.is_file():
        return None
    try:
        document = json.loads(target.read_bytes())
        if not isinstance(document, dict):
            raise ValueError("STAC document must be a JSON object")
        validate_stac_document(document if validate_assets else {**document, "assets": {}}, kind)
        return document
    except (OSError, ValueError, RecursionError) as error:
        raise PushConflictError(
            f"Invalid required document {path.relative_to(root).as_posix()}: {error}"
        ) from None


async def _verify_missing_documents(
    store: ObjectStore,
    prefix: str,
    root: Path,
    collection: str,
    versioned: Container[str],
    destination: str,
) -> None:
    """Verify the complete remote branch of each required link omitted locally."""
    if not (root / collection / "collection.json").is_file():
        return
    patterns = _get_effective_exclude_patterns(root)
    documents = _linked_documents(root, collection, versioned, patterns)
    pending = [(path, kind, True) for path, kind in documents.items() if not path.is_file()]
    await _verify_remote_documents(store, prefix, root, pending, versioned, patterns, destination)


def _relative_required_children(
    document: dict[str, Any], rel: str, destination: str
) -> dict[str, Any]:
    from portolan_cli.sync.transport import _relative_document_hrefs

    return _relative_document_hrefs(document, rel, remote_url=destination)


async def _verify_remote_documents(
    store: ObjectStore,
    prefix: str,
    root: Path,
    pending: list[tuple[Path, str, bool]],
    versioned: Container[str],
    patterns: list[str],
    destination: str,
) -> None:
    seen: set[tuple[Path, str, bool]] = set()
    while pending:
        path, kind, inside = key = pending.pop()
        if key in seen:
            continue
        seen.add(key)
        target = _required_source(root, path, kind, patterns)
        _refuse_manifest_source(root, path, target, versioned)
        rel = path.relative_to(root).as_posix()
        try:
            content = await _read_object(store, _target_key(root, prefix, path))
            document = validate_stac_document(json.loads(content), kind)
        except ConfigError:
            raise
        except Exception as error:
            raise PushConflictError(
                f"Missing or invalid required document {rel}: {error}"
            ) from None
        inside = inside or kind == "Collection"
        _, below = published_files_with_types(
            _relative_required_children(document, rel, destination),
            rel,
            in_collection=inside,
            catalog_children=not inside,
        )
        pending.extend((root / child, role, inside) for child, role in below.items())


def _canonical_item_files(
    catalog_root: Path, collection: str, versioned: Container[str], report: Report | None
) -> list[Path]:
    # 3. All item STAC files: {item_id}/{item_id}.json, not item.json.
    visited_paths: set[Path] = set()
    found: list[Path] = []

    for item_dir in (catalog_root / collection).iterdir():
        # Skip non-directories and hidden directories
        if not item_dir.is_dir() or item_dir.name.startswith("."):
            continue

        # Symlink safety: resolve and detect cycles (matches discover_collections)
        try:
            resolved = item_dir.resolve()
        except OSError:
            tell(report, "warn", f"Cannot resolve path {item_dir}, skipping")
            continue

        if resolved in visited_paths:
            tell(report, "warn", f"Symlink cycle detected at {item_dir}, skipping")
            continue
        visited_paths.add(resolved)

        # Look for {item_id}.json where item_id = directory name
        item_id = item_dir.name
        item_json = item_dir / f"{item_id}.json"
        if item_json.relative_to(catalog_root).as_posix() in versioned:
            continue
        if item_json.exists() or item_json.is_symlink():
            found.append(item_json)

    return found


def _required_stac_files(stac_files: dict[str, list[Path]]) -> set[Path]:
    return {path for group in ("collection", "items", "groups") for path in stac_files[group]} | {
        path for path in stac_files["catalog"] if path.name == "catalog.json"
    }


def _discover_stac_files(
    catalog_root: Path,
    collection: str,
    *,
    include_catalog: bool = False,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
    validate_assets: bool = True,
) -> dict[str, list[Path]]:
    """Discover STAC metadata files that should be uploaded for a collection."""
    stac_files: dict[str, list[Path]] = {
        "catalog": [],
        "collection": [],
        "items": [],
        # _stale_documents moves the catalogs that group items here.
        "groups": [],
        "readmes": [],
    }

    # 1. Root catalog.json and README.md (only if requested)
    if include_catalog:
        for directory in ("", *intermediate_catalog_ids(collection)):
            _source_path(catalog_root, catalog_root / directory / "catalog.json", required=True)
        catalog_json = catalog_root / "catalog.json"
        if catalog_json.exists():
            stac_files["catalog"].append(catalog_json)
        # Root README.md
        root_readme = catalog_root / "README.md"
        if root_readme.exists():
            stac_files["readmes"].append(root_readme)
        # Intermediate catalog files only for a standalone push (include_catalog=True).
        # A catalog-wide push uploads them once after all collections succeed.
        for inter_file in _discover_intermediate_catalog_files(
            catalog_root, [collection], report=report, asset_paths=asset_paths
        ):
            key = "readmes" if inter_file.name == "README.md" else "catalog"
            stac_files[key].append(inter_file)

    # 2. Collection's collection.json (required) and README.md (optional)
    collection_dir = catalog_root / collection
    collection_json = collection_dir / "collection.json"
    _source_path(catalog_root, collection_json, required=True)
    if not collection_json.exists():
        raise FileNotFoundError(
            f"collection.json not found for '{collection}': {collection_json}. "
            "Run 'portolan add' to create STAC metadata before pushing."
        )
    stac_files["collection"].append(collection_json)
    # Collection-level README.md
    collection_readme = collection_dir / "README.md"
    if collection_readme.exists():
        stac_files["readmes"].append(collection_readme)

    versioned = (
        asset_paths
        if asset_paths is not None
        else _load_versioned_asset_paths(catalog_root, collection)
    )
    stac_files["items"].extend(_canonical_item_files(catalog_root, collection, versioned, report))
    patterns = _get_effective_exclude_patterns(catalog_root)
    linked = _linked_documents(
        catalog_root, collection, versioned, patterns, validate_assets=validate_assets
    )
    for path, kind in linked.items():
        group = _DOCUMENT_GROUPS.get(kind)
        if group is not None and path.is_file():
            stac_files[group].append(path)
    for group in ("items", "groups"):
        stac_files[group] = list(dict.fromkeys(stac_files[group]))
    for path in _required_stac_files(stac_files):
        if path not in linked:
            _local_required_document(
                catalog_root,
                path,
                STRUCTURAL_FILE_TYPES.get(path.name.casefold(), "Feature"),
                versioned,
                patterns,
                validate_assets=validate_assets,
            )
    for group in ("readmes", "catalog"):
        stac_files[group] = [
            path
            for path in stac_files[group]
            if path.relative_to(catalog_root).as_posix() not in versioned
        ]

    return stac_files


# Metadata File Discovery


def _matches_exclude_pattern(path: Path, pattern: str, base_dir: Path) -> bool:
    """Check if a path matches an exclusion pattern."""
    # Get relative path for pattern matching
    try:
        rel_path = path.relative_to(base_dir)
    except ValueError:
        return False

    rel_str = str(rel_path)
    name = path.name

    # ".portolan/" and ".portolan/*" both exclude anything under a directory named .portolan.
    if pattern.endswith(("/", "/*")):
        dir_name = pattern.rstrip("/").rstrip("*").rstrip("/")
        # Check if any path component matches the directory name
        return any(part == dir_name for part in rel_path.parts)

    # Glob pattern (contains *)
    if "*" in pattern:
        # Match against filename
        if fnmatch.fnmatch(name, pattern):
            return True
        # Also match against relative path for patterns like "**/*.py"
        return bool(fnmatch.fnmatch(rel_str, pattern))

    # Exact match against filename
    return name == pattern


def _get_exclude_patterns(catalog_root: Path | None = None) -> list[str]:
    """Get exclusion patterns from config or defaults."""
    from portolan_core.config import DEFAULT_SETTINGS, get_setting

    if catalog_root is None:
        return list(DEFAULT_SETTINGS.get("push.exclude", []))

    patterns = get_setting("push.exclude", catalog_path=catalog_root)
    if patterns is None:
        return list(DEFAULT_SETTINGS.get("push.exclude", []))
    return list(patterns)


# A file at or above this size uploads as a multipart transfer with chunk concurrency.
MULTIPART_THRESHOLD = 5 * 1024 * 1024

# Security: always excluded and merged with user patterns. No config can override them.
_SECURITY_EXCLUDE_PATTERNS: frozenset[str] = frozenset(
    [
        ".env",  # Environment files with secrets
        ".env.*",  # Environment file variants (.env.local, .env.production)
        ".git/",  # Git repository data
        ".portolan/",  # Internal Portolan state
    ]
)


def _security_excluded(path: Path, resolved_root: Path | None = None) -> bool:
    """Report whether a path names local control files, on a disk that ignores case too."""
    if any(
        fnmatch.fnmatchcase(part.casefold(), pattern.rstrip("/").casefold())
        for part in path.parts
        for pattern in _SECURITY_EXCLUDE_PATTERNS
    ):
        return True
    if resolved_root is not None:
        target = (resolved_root / path).resolve()
        return target.is_relative_to(resolved_root) and _security_excluded(
            target.relative_to(resolved_root)
        )
    return False


def _get_effective_exclude_patterns(
    catalog_root: Path | None = None,
    additional_patterns: list[str] | None = None,
) -> list[str]:
    """Get effective exclusion patterns, always including security-critical ones."""
    # Start with security-critical patterns (always included)
    patterns: set[str] = set(_SECURITY_EXCLUDE_PATTERNS)

    # Add config/default patterns
    config_patterns = _get_exclude_patterns(catalog_root)
    patterns.update(config_patterns)

    # Add any additional patterns
    if additional_patterns:
        patterns.update(additional_patterns)

    return list(patterns)


def _load_versioned_asset_paths(catalog_root: Path, collection: str) -> set[str]:
    """Return the hrefs of the current versions.json snapshot, which the asset phase uploads."""
    try:
        return set(
            _snapshot_entries(_current_snapshot(_read_local_versions(catalog_root, collection)))
        )
    except (OSError, ValueError, AttributeError, TypeError):
        # Invalid versions.json - return empty set, don't fail discovery
        return set()


def _catalog_manifest_paths(catalog_root: Path, collections: list[str] | None = None) -> set[str]:
    return {
        Path(href).as_posix()
        for collection in (
            versioned_collections(catalog_root) if collections is None else collections
        )
        for href in _load_versioned_asset_paths(catalog_root, collection)
    }


@dataclass(frozen=True)
class _ProtectedPaths:
    local: set[str]
    sources: set[Path]
    remote: dict[str, dict[str, str | None]]
    released: set[str]
    complete: bool

    def __contains__(self, href: object) -> bool:
        if not isinstance(href, str):
            return False
        owners = self.remote.get(href, {})
        return href in self.local or bool(owners.keys() - self.released)


def _candidate_ancestors(candidates: Callable[[], Iterable[str]] | None) -> set[str]:
    if candidates is None:
        return set()
    return {
        parent.as_posix()
        for href in candidates()
        if not Path(href).is_absolute() and ".." not in Path(href).parts
        for parent in Path(href).parents
        if parent != Path() and not _security_excluded(parent)
    }


async def _remote_collection_ids(
    store: ObjectStore,
    prefix: str,
    destination: str,
    report: Report | None,
    *,
    candidates: Callable[[], Iterable[str]] | None = None,
    missing_catalogs: set[str] | None = None,
) -> tuple[set[str], bool]:
    """Find remote manifest owners and report whether listing succeeded."""
    from portolan_cli.sync.transport import _collection_href_name, list_remote_collections_async

    base = _collection_href_name(destination, destination).rstrip("/")

    async def fetch(url: str) -> dict[str, Any]:
        name = _collection_href_name(destination, url).rstrip("/")
        if name != base and not name.startswith(f"{base}/"):
            return {"type": "Catalog", "links": []}
        directory = name.removeprefix(base).strip("/")
        key = "/".join(filter(None, (prefix, directory, "catalog.json")))
        try:
            content = await _read_object(store, key)
        except FileNotFoundError:
            if directory and missing_catalogs is not None:
                missing_catalogs.add(directory)
            return {"type": "Catalog", "links": []}
        return validate_stac_document(json.loads(content), "Catalog")

    collections = set(
        await list_remote_collections_async(destination, fetch, max_depth=None, contained_only=True)
    )
    try:
        index = json.loads(await _read_object(store, f"{prefix}/versions.json".lstrip("/")))
    except FileNotFoundError:
        pass
    else:
        entries = index.get("collections", ()) if isinstance(index, dict) else ()
        if not isinstance(entries, (dict, type(None))):
            raise ValueError("Invalid remote catalog versions.json")
        collections.update(entries or {})
    below = f"{prefix}/" if prefix else ""
    complete = True
    try:
        async for page in obs.list(store, prefix=prefix):
            for meta in page:
                key = str(meta["path"])
                if key.startswith(below):
                    rel = key.removeprefix(below)
                    if rel.endswith("/versions.json") and not _security_excluded(Path(rel)):
                        collections.add(posixpath.dirname(rel))
    except (PermissionDeniedError, NotSupportedError, NotImplementedError):
        complete = False
        tell(
            report,
            "warn",
            "Could not list remote manifests; ownership discovery is incomplete. "
            "Checking advertised owners and candidate ancestors",
        )
        collections.update(_candidate_ancestors(candidates))
    for collection in collections:
        if Path(collection).is_absolute() or ".." in Path(collection).parts:
            raise ValueError(f"Invalid remote collection path: {collection}")
    return collections, complete


@dataclass
class _CoordinatedPush:
    members: set[str] = field(default_factory=set)
    uploaders: dict[str, str] = field(default_factory=dict)
    prepared: dict[str, _CoordinatedBackup] = field(default_factory=dict)
    document_baseline: dict[str, str | None] = field(default_factory=dict)
    document_cache: dict[str, tuple[dict[str, Any], str, str]] = field(default_factory=dict)

    def add(
        self,
        href: str,
        old: dict[str, str | None],
        final: dict[str, str | None],
        replacing: set[str],
    ) -> None:
        participants = (old.keys() | final.keys()) & replacing
        uploaders = final.keys() & replacing
        if uploaders and len(participants) > 1 and set(old.values()) != set(final.values()):
            self.members.update(participants)
            self.uploaders[href] = min(uploaders)

    async def finish(
        self,
        results: list[Any],
        destination: str,
        original: dict[str, tuple[dict[str, Any] | None, str | None]],
        report: Report | None,
        *,
        aborted: bool = False,
    ) -> dict[str, list[str]]:
        succeeded = {
            outcome[0]
            for outcome in results
            if isinstance(outcome, tuple) and outcome[1] is not None and outcome[1].success
        }
        keep = not aborted and self.members <= succeeded
        errors: dict[str, list[str]] = {}
        if not keep and self.prepared:
            # Restore every manifest before deciding which payloads can be restored.
            for collection, backup in self.prepared.items():
                errors[collection] = await backup.reconcile_attempts()
            for collection, backup in self.prepared.items():
                errors[collection] += await backup.restore({backup.manifest_key})
            claims = partial(self._current_claims, destination, original, report)
            structural = [
                (collection, backup, key, group)
                for collection, backup in reversed(self.prepared.items())
                for key, group in backup.structural.items()
            ]
            for collection, backup, key, _ in sorted(
                structural, key=lambda entry: (entry[3] == "items", entry[2].count("/"), entry[2])
            ):
                errors[collection] += await backup.restore({key}, claims)
            for collection, backup in reversed(self.prepared.items()):
                errors[collection] += await backup.restore(
                    (backup.backups.keys() | backup.written.keys())
                    - {backup.manifest_key}
                    - backup.structural.keys(),
                    claims,
                )
                errors[collection].insert(
                    0, "Shared asset owner failed to push. Snapshot rollback attempted"
                )
        elif keep:
            for collection, backup in self.prepared.items():
                errors[collection] = await backup.finish()

        errors = {
            collection: [safe_remote_message(destination, problem) for problem in problems]
            for collection, problems in errors.items()
        }
        for problems in errors.values():
            for problem in problems:
                tell(report, "warn", problem)
        for outcome in results:
            if not isinstance(outcome, tuple):
                continue
            collection, result, _ = outcome
            if result is not None and errors.get(collection):
                result.errors.extend(errors[collection])
                result.success = False
                if not keep:
                    result.landed = False
                    result.versions_pushed = 0
        return errors

    async def _current_claims(
        self,
        destination: str,
        original: dict[str, tuple[dict[str, Any] | None, str | None]],
        report: Report | None,
    ) -> dict[str, set[str | None]]:
        """Collect current manifest digests and dependencies of surviving document edits."""
        first = next(iter(self.prepared.values()))
        store, prefix = first.store, first.prefix
        written = {key for backup in self.prepared.values() for key in backup.written}
        if not written:
            return {}
        try:
            discovered, complete = await _remote_collection_ids(
                store,
                prefix,
                destination,
                report,
                candidates=lambda: (key.removeprefix(f"{prefix}/") for key in written),
            )
            if not complete:
                raise PushConflictError("remote manifest ownership discovery is incomplete")
            tracked: dict[str, set[str | None]] = {}
            changed_targets: set[str] = set()
            surviving: dict[str, bool] = {}
            absent: set[str] = set()
            for collection in sorted(discovered | original.keys()):
                current, _ = await _fetch_remote_versions_async(store, prefix, collection)
                if current is None:
                    if collection not in original or original[collection][0] is not None:
                        raise PushConflictError(f"Missing manifest during recovery: {collection}")
                    surviving[collection] = False
                    absent.add(collection)
                    continue
                claims = _validated_manifest_claims(current)
                changed = current != original.get(collection, (None, None))[0]
                surviving[collection] = changed
                for href, digest in claims.items():
                    path = Path(href)
                    if _security_excluded(path):
                        continue
                    key = f"{prefix}/{path.as_posix()}".lstrip("/")
                    tracked.setdefault(key, set()).add(normalized_sha256(digest))
                    if changed:
                        changed_targets.add(key)
            documents, named = await self._current_documents(
                store, prefix, surviving, destination, absent=absent
            )
            # A changed manifest can constrain restoring the exact pre-write asset state.
            protected = {key: tracked[key] for key in changed_targets}
            for key in named - tracked.keys():
                protected.setdefault(key, {None})
            for key in documents:
                protected.setdefault(key, set()).add(None)
            return protected
        except Exception as error:
            tell(
                report,
                "warn",
                safe_remote_message(
                    destination,
                    f"Could not recheck current manifest ownership during rollback: {error}",
                ),
            )
            return {key: {None} for key in written}

    async def read_documents(
        self,
        store: ObjectStore,
        prefix: str,
        destination: str,
        original: dict[str, tuple[dict[str, Any] | None, str | None]],
    ) -> None:
        await self._current_documents(
            store,
            prefix,
            dict.fromkeys(original, False),
            destination,
            absent={c for c, (data, _) in original.items() if data is None},
            initial=True,
        )

    async def _observe_document(
        self, store: ObjectStore, key: str, kind: str
    ) -> tuple[dict[str, Any], str, str | None] | None:
        """Reuse only document links verified against their current object generation."""
        cached = self.document_cache.get(key)
        if cached is not None:
            with contextlib.suppress(Exception):
                generation = etag_of(await obs.head_async(store, key))
                if generation is not None and _same_generation(generation, cached[2]):
                    return cached
        self.document_cache.pop(key, None)
        try:
            result = await obs.get_async(store, key)
        except FileNotFoundError:
            return None
        content = bytes(await result.bytes_async())
        document = validate_stac_document(json.loads(content), kind)
        links = {name: document[name] for name in ("type", "links", "assets") if name in document}
        digest = hashlib.sha256(content).hexdigest()
        generation = etag_of(result.meta)
        if generation is not None:
            self.document_cache[key] = links, digest, generation
        return links, digest, generation

    async def _current_documents(  # noqa: PLR0914 - per-scan observations and traversal state
        self,
        store: ObjectStore,
        prefix: str,
        collections: dict[str, bool],
        destination: str,
        *,
        absent: set[str],
        initial: bool = False,
    ) -> tuple[set[str], set[str]]:
        """Walk changed publications, including document edits with unchanged manifests."""
        from portolan_cli.sync.transport import _relative_document_hrefs

        documents: set[str] = set()
        named: set[str] = set()
        written = {
            key: generation
            for backup in self.prepared.values()
            for key, generation in backup.written.items()
            if key not in backup.retained
        }
        pending = [
            (f"{c}/collection.json", "Collection", True, changed)
            for c, changed in collections.items()
        ]
        pending.append(("catalog.json", "Catalog", False, False))
        for collection, changed in collections.items():
            pending.extend(
                (rel, "Catalog", False, changed)
                for rel in (
                    "catalog.json",
                    *(f"{c}/catalog.json" for c in intermediate_catalog_ids(collection)),
                )
            )
        optional = {f"{c}/collection.json" for c in absent}
        retained = {key for backup in self.prepared.values() for key in backup.retained}
        for backup in self.prepared.values():
            for key in backup.retained & backup.structural.keys():
                group = backup.structural[key]
                kind = {"items": "Feature", "collection": "Collection"}.get(group, "Catalog")
                pending.append((key.removeprefix(f"{prefix}/"), kind, group != "catalog", True))
        visited: set[tuple[str, str, bool, bool]] = set()
        observed: dict[str, tuple[dict[str, Any], str, str | None] | None] = {}
        while pending:
            rel, kind, inside, protect = visit = pending.pop()
            if visit in visited or _security_excluded(Path(rel)):
                continue
            visited.add(visit)
            key = f"{prefix}/{rel}".lstrip("/")
            expected = STRUCTURAL_FILE_TYPES.get(Path(rel).name.casefold())
            if expected is not None and expected != kind:
                raise PushConflictError(f"Invalid structural document role: {rel}")
            if key not in observed:
                observed[key] = await self._observe_document(store, key, kind)
            value = observed[key]
            if value is None:
                required = (inside or kind == "Feature") and (rel not in optional or protect)
                if required or self.document_baseline.get(key) is not None:
                    raise PushConflictError(f"Missing required remote document: {rel}")
                if initial:
                    self.document_baseline[key] = None
                continue
            document, digest, generation = value
            validate_stac_document(document, kind)
            if initial:
                self.document_baseline[key] = digest
            changed = (
                not initial
                and digest != self.document_baseline.get(key)
                and (
                    key not in written
                    or generation is None
                    or not _same_generation(generation, written[key])
                )
            )
            protect = protect or changed
            files, below = published_files_with_types(
                _relative_document_hrefs(document, rel, remote_url=destination),
                rel,
                in_collection=inside,
                catalog_children=(changed or key in retained) and not inside,
            )
            pending.extend(
                (name, role, inside or role == "Collection", protect)
                for name, role in below.items()
            )
            if protect:
                documents.add(key)
                named.update(
                    f"{prefix}/{name}".lstrip("/")
                    for name in files
                    if "*" not in name and not _security_excluded(Path(name))
                )
        return documents, named


@dataclass
class _PushOwnership:
    """The actual manifest destinations protected during one push."""

    collections: list[str]
    local_paths: set[str]
    local_sources: set[Path]
    local_versions: dict[str, set[str]]
    local_owners: dict[str, dict[str, str | None]]
    selected: set[str] = field(default_factory=set)
    replacing: set[str] = field(default_factory=set)
    final_owners: dict[str, dict[str, str | None]] = field(default_factory=dict)
    coordinated: _CoordinatedPush = field(default_factory=_CoordinatedPush)
    discovered: bool = False
    complete: bool = False
    remote: dict[str, tuple[dict[str, Any] | None, str | None]] = field(default_factory=dict)
    remote_owners: dict[str, dict[str, str | None]] = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @classmethod
    def read_local(cls, root: Path) -> _PushOwnership:
        collections = versioned_collections(root)
        owners: dict[str, dict[str, str | None]] = {}
        versions: dict[str, set[str]] = {}
        for collection in collections:
            try:
                data = _read_local_versions(root, collection)
                entries = _snapshot_hashes(_current_snapshot(data))
                versions[collection] = set(_version_numbers(data))
            except (OSError, ValueError, AttributeError, TypeError):
                continue
            for href, digest in entries.items():
                target = Path(href).as_posix()
                claims = owners.setdefault(target, {})
                if claims and digest not in claims.values():
                    raise PushConflictError(f"Conflicting local manifest checksums at {target}")
                claims[collection] = digest
        sources: set[Path] = set()
        resolved_root = root.resolve()
        for href in owners:
            with contextlib.suppress(OSError, ValueError, RuntimeError):
                resolved_source = (root / href).resolve()
                if resolved_source.is_relative_to(resolved_root):
                    sources.add(resolved_source)
        return cls(collections, set(owners), sources, versions, owners)

    async def read_remote(
        self,
        store: ObjectStore,
        prefix: str,
        concurrency: int,
        destination: str,
        *,
        force: bool,
        root: Path,
        report: Report | None,
        verify: bool = False,
    ) -> None:
        async with self.lock:
            if self.discovered:
                return
            try:
                ancestors = {
                    ancestor
                    for collection in self.selected
                    for ancestor in intermediate_catalog_ids(collection)
                }
                roots = ["catalog.json", *(f"{c}/catalog.json" for c in ancestors)]
                roots += [f"{c}/collection.json" for c in self.selected]
                missing: set[str] = set()
                discovered, self.complete = await _remote_collection_ids(
                    store,
                    prefix,
                    destination,
                    report,
                    candidates=lambda: self._candidate_paths(root, roots),
                    missing_catalogs=missing,
                )
                for directory in sorted(missing):
                    path = root / directory / "catalog.json"
                    if directory not in ancestors or not path.is_file():
                        raise PushConflictError(
                            f"Missing required remote organizer: {directory}/catalog.json"
                        )
                    _local_required_document(
                        root,
                        path,
                        "Catalog",
                        self.protected(),
                        _get_effective_exclude_patterns(root),
                    )
            except ConfigError:
                raise
            except Exception as error:
                raise PushConflictError(
                    f"Could not discover remote asset owners: {safe_remote_message(destination, str(error))}"
                ) from None
            pending = (set(self.collections) | discovered | self.selected) - self.remote.keys()
            semaphore = asyncio.Semaphore(concurrency)

            async def fetch(collection: str) -> None:
                async with semaphore:
                    try:
                        data, etag = await _fetch_remote_versions_async(store, prefix, collection)
                        paths = _snapshot_hashes(_current_snapshot(data))
                        for href, digest in paths.items():
                            self.remote_owners.setdefault(Path(href).as_posix(), {})[collection] = (
                                digest
                            )
                        self.remote[collection] = data, etag
                    except ConfigError:
                        raise
                    except Exception as error:
                        message = safe_remote_message(destination, str(error))
                        raise PushConflictError(
                            f"Could not determine remote asset ownership for '{collection}': {message}"
                        ) from None

            results = await asyncio.gather(
                *(fetch(collection) for collection in sorted(pending)), return_exceptions=True
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result
            self.replacing = {
                collection
                for collection in self.selected
                if self.will_publish(collection, force)
                and (
                    force
                    or not (
                        set(_version_numbers(self.remote[collection][0]))
                        - self.local_versions.get(collection, set())
                    )
                )
            }
            for href in self.local_owners.keys() | self.remote_owners.keys():
                claims = {
                    owner: digest
                    for owner, digest in self.remote_owners.get(href, {}).items()
                    if owner not in self.replacing
                }
                claims.update(
                    (owner, digest)
                    for owner, digest in self.local_owners.get(href, {}).items()
                    if owner in self.replacing
                )
                if len(set(claims.values())) > 1:
                    raise PushConflictError(
                        f"Conflicting manifest checksums at {href}: {', '.join(sorted(claims))}"
                    )
                self.final_owners[href] = claims
                self.coordinated.add(href, self.remote_owners.get(href, {}), claims, self.replacing)
            await self.preflight_coordinated(
                store, prefix, root, destination, concurrency, force, verify
            )
            self.discovered = True
            held = [
                href
                for href in sorted(self.remote_owners.keys() - self.local_paths)
                if not Path(href).is_absolute()
                and ".." not in Path(href).parts
                and (root / href).is_file()
            ]
            if held:
                tell(
                    report,
                    "warn",
                    f"Not pushed, because a remote collection owns it: {', '.join(held)}",
                )

    def validate_empty_publications(self, root: Path, collections: Iterable[str]) -> None:
        for collection in collections:
            if self.local_versions.get(collection) != set():
                continue
            try:
                local = _read_local_versions(root, collection)
                _parse_versions_file(local)
            except ValueError as error:
                raise PushConflictError(f"{collection}: {error}") from None

    def _candidate_paths(self, root: Path, documents: list[str]) -> set[str]:
        return (
            {href for href, owners in self.local_owners.items() if owners.keys() & self.selected}
            | published_tree(root, documents)
            | {
                path.relative_to(root).as_posix()
                for collection in self.selected
                for path in _canonical_item_files(root, collection, self.local_paths, None)
            }
        )

    def will_publish(self, collection: str, force: bool) -> bool:
        remote, _ = self.remote.get(collection, (None, None))
        return (
            remote is None
            or force
            or bool(self.local_versions.get(collection, set()) - set(_version_numbers(remote)))
        )

    def protected(self, released: set[str] | None = None) -> Container[str]:
        return _ProtectedPaths(
            self.local_paths,
            self.local_sources,
            self.remote_owners,
            released or set(),
            self.complete,
        )

    def validate_assets(self, collection: str, local_data: dict[str, Any]) -> None:
        for href, digest in _snapshot_hashes(_current_snapshot(local_data)).items():
            for owner, remote_digest in self.final_owners.get(Path(href).as_posix(), {}).items():
                if owner != collection and remote_digest != digest:
                    raise PushConflictError(
                        f"Manifest asset {href} holds other data in remote collection '{owner}'"
                    )

    def _validate_remote_baselines(self) -> None:
        for collection, (data, _) in self.remote.items():
            if data is not None:
                try:
                    _validated_manifest_claims(data)
                except ValueError as error:
                    raise PushConflictError(
                        f"Invalid remote manifest '{collection}': {error}"
                    ) from None

    async def preflight_coordinated(
        self,
        store: ObjectStore,
        prefix: str,
        root: Path,
        destination: str,
        concurrency: int,
        force: bool,
        verify: bool,
    ) -> None:
        """Check every participant's restoration requirements before any shared key changes."""
        if self.coordinated.members:
            self._validate_remote_baselines()
            try:
                await self.coordinated.read_documents(store, prefix, destination, self.remote)
            except Exception as error:
                raise PushConflictError(
                    f"Could not establish remote document ownership: {error}"
                ) from None
        root = root.resolve()
        participants = self.coordinated.members | (self.selected if not self.complete else set())
        for collection in sorted(participants):
            shared = collection in self.coordinated.members
            remote, _ = self.remote[collection]
            try:
                local = _read_local_versions(root, collection)
                if not force:
                    _refuse_other_versions(local, remote)
            except (OSError, ValueError, AttributeError, TypeError, PushConflictError) as error:
                if shared:
                    raise PushConflictError(f"Shared asset owner '{collection}': {error}") from None
                continue
            try:
                require_partitions(
                    root, collection, _publishable_entries(_current_snapshot(remote))
                )
                reupload: frozenset[str] = frozenset()
                if verify:
                    flagged, _, _ = await _verify_skipped_assets_async(
                        store,
                        prefix,
                        local,
                        remote,
                        concurrency=concurrency,
                        catalog_root=root,
                        report=silent,
                    )
                    reupload = frozenset(flagged)
                assets = (
                    _get_assets_to_upload(root, local, remote, reupload=reupload, report=silent)
                    if collection in self.replacing
                    else _get_reupload_assets(root, local, reupload, report=silent)
                )
                if not shared:
                    await _preflight_incomplete_asset_limits(store, root, prefix, assets)
                    continue
                if not self.complete:
                    assets, _ = await _incomplete_asset_conditions(store, root, prefix, assets)
                for path in assets:
                    _require_conditional_asset(store, path)
                stac, metadata, _ = await _stale_documents(
                    store,
                    root,
                    prefix,
                    collection,
                    destination=destination,
                    include_catalog=False,
                    concurrency=concurrency,
                    force=force,
                    asset_paths=self.protected({collection}),
                    report=silent,
                    record_comparison=False,
                )
                planned = _planned_upload_keys(
                    root,
                    prefix,
                    assets,
                    stac,
                    metadata,
                    manifest_key=f"{prefix}/{collection}/versions.json".lstrip("/"),
                )
                sizes = await _existing_keys(
                    store, planned, f"{prefix}/{collection}".lstrip("/"), concurrency
                )
                await _require_restorable(store, sizes)
            except (FileNotFoundError, ValueError, PartitionFilesMissingError) as error:
                if shared:
                    raise PushConflictError(f"Shared asset owner '{collection}': {error}") from None
            except PushVerifyError:
                if shared:
                    raise


# A file with one of these names is uploaded by its own phase, in a fixed order
# that keeps the push atomic.
_HANDLED_SEPARATELY = frozenset(
    {
        "versions.json",  # Uploaded last (manifest-last)
        "collection.json",  # Uploaded by _upload_stac_files
        "catalog.json",  # Uploaded by _push_all_upload_root_files
        "README.md",  # Uploaded after versions.json
    }
)


@dataclass(frozen=True)
class _ExcludeContext:
    """What _should_exclude_from_push needs to judge one file."""

    exclude_patterns: list[str]
    versioned_asset_paths: Container[str]
    collection: str | None


def _is_stac_item_file(path: Path, base_dir: Path, ctx: _ExcludeContext) -> bool:
    """Report whether _discover_stac_files already found this ``{item_id}/{item_id}.json``."""
    if ctx.collection is None or path.suffix != ".json" or path.parent.name != path.stem:
        return False
    return path.parent.parent == base_dir / ctx.collection


def _belongs_to_item_group(path: Path, base_dir: Path, ctx: _ExcludeContext) -> bool:
    """Report a document of a catalog that groups the items of a collection.

    No other step uploads the catalog.json and the README.md of such a catalog.
    """
    return (
        ctx.collection is not None
        and path.name in {"catalog.json", "README.md"}
        and path.parent not in {base_dir, base_dir / ctx.collection}
        and (path.parent / "catalog.json").is_file()
    )


def _should_exclude_from_push(path: Path, base_dir: Path, ctx: _ExcludeContext) -> bool:
    """Report whether the catalog-file discovery must skip this file."""
    if _security_excluded(path.relative_to(base_dir)):
        return True
    if path.name in _HANDLED_SEPARATELY and not _belongs_to_item_group(path, base_dir, ctx):
        return True
    if path.relative_to(base_dir).as_posix() in ctx.versioned_asset_paths:
        return True
    if _is_stac_item_file(path, base_dir, ctx):
        return True
    return any(
        _matches_exclude_pattern(path, pattern, base_dir) for pattern in ctx.exclude_patterns
    )


def _discover_collection_dir_files(
    catalog_root: Path, collection: str, ctx: _ExcludeContext
) -> list[Path]:
    """Walk one collection directory for files to sync."""
    collection_dir = catalog_root / collection
    if not collection_dir.exists():
        return []
    return [
        item
        for item in collection_dir.rglob("*")
        if not item.is_symlink()
        and item.is_file()
        and not _should_exclude_from_push(item, catalog_root, ctx)
    ]


def _discover_root_dir_files(catalog_root: Path, ctx: _ExcludeContext) -> list[Path]:
    """Collect the root-level files to sync, and the logo in _assets/."""
    discovered = [
        item
        for item in catalog_root.iterdir()
        if not item.is_dir()
        and not item.is_symlink()
        and item.is_file()
        and not _should_exclude_from_push(item, catalog_root, ctx)
    ]

    assets_dir = catalog_root / LOGO_ASSETS_DIRNAME
    if assets_dir.is_dir() and not assets_dir.is_symlink():
        discovered.extend(
            item
            for item in sorted(assets_dir.rglob("*"))
            if not item.is_symlink()
            and item.is_file()
            and not _should_exclude_from_push(item, catalog_root, ctx)
        )
    return discovered


def _discover_catalog_files(
    catalog_root: Path,
    collection: str | None = None,
    *,
    include_catalog_root: bool = False,
    additional_exclude_patterns: list[str] | None = None,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
) -> list[Path]:
    """Discover the catalog files that should be synced to remote."""
    versioned_asset_paths = asset_paths if asset_paths is not None else set()
    if asset_paths is None and collection is not None:
        # _upload_assets_async already handles every asset versions.json names.
        versioned_asset_paths = _load_versioned_asset_paths(catalog_root, collection)

    ctx = _ExcludeContext(
        # Always use the effective patterns. They include the security ones.
        exclude_patterns=_get_effective_exclude_patterns(catalog_root, additional_exclude_patterns),
        versioned_asset_paths=versioned_asset_paths,
        collection=collection,
    )

    discovered: list[Path] = []
    documents: list[str] = []
    if collection is not None:
        discovered.extend(_discover_collection_dir_files(catalog_root, collection, ctx))
        documents.append(f"{collection}/collection.json")
    if include_catalog_root:
        discovered.extend(_discover_root_dir_files(catalog_root, ctx))
        documents.append("catalog.json")
    return _named_only(catalog_root, discovered, documents, report=report)


def _named_only(
    catalog_root: Path, files: list[Path], documents: list[str], *, report: Report | None = None
) -> list[Path]:
    """Keep the files that ``documents`` or their items name, and warn about the rest."""
    named = published_tree(catalog_root, documents)
    kept = [f for f in files if f.relative_to(catalog_root).as_posix() in named]
    base = catalog_root / (posixpath.dirname(documents[0]) if documents else "")

    def in_nested_collection(path: Path) -> bool:
        """The push of a collection below this one uploads its own files."""
        between = (folder for folder in path.parents if base in folder.parents)
        return any((folder / "versions.json").is_file() for folder in between)

    others = [f for f in files if f not in kept and not in_nested_collection(f)]
    strays = sorted(f.relative_to(catalog_root).as_posix() for f in others)
    if strays:
        _warn_once(
            f"Not pushed, because no STAC document names it: {', '.join(strays)}", report=report
        )
    return kept


def _stat_files_safely(files: list[Path], errors: list[str]) -> tuple[dict[Path, int], list[Path]]:
    """Stat files safely, recording errors for files that can't be stat'd."""
    file_sizes: dict[Path, int] = {}
    for f in files:
        try:
            file_sizes[f] = f.stat().st_size
        except OSError as e:
            errors.append(f"Failed to stat {f}: {e}")
    uploadable = [f for f in files if f in file_sizes]
    return file_sizes, uploadable


def _handle_push_dry_run(
    catalog_root: Path,
    collection: str,
    local_data: dict[str, Any],
    local_versions: list[str],
    *,
    include_catalog: bool = True,
    verify: bool = False,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
    validate_assets: bool = True,
) -> PushResult:
    """Handle push dry-run mode: show what would be pushed without network I/O."""
    # Try to get assets, but don't fail if some are missing (dry-run should be forgiving)
    try:
        assets = _get_assets_to_upload(catalog_root, local_data, report=report)
        asset_count = len(assets)
        listed_assets = [asset.relative_to(catalog_root) for asset in assets]
        missing_assets: list[str] = []
    except FileNotFoundError as e:
        # Asset file is missing - warn but continue with dry-run
        tell(report, "warn", f"[DRY RUN] Warning: {e}")
        asset_count = 0
        listed_assets = []
        missing_assets = [str(e)]

    tell(
        report,
        "info",
        f"[DRY RUN] Would push up to {len(local_versions)} version(s): {local_versions}",
    )
    tell(report, "info", f"[DRY RUN] Would upload up to {asset_count} asset file(s)")
    for asset_path in listed_assets:
        tell(report, "detail", f" {asset_path.as_posix()}")

    absent = missing_partitions(catalog_root, collection, ())
    if absent:
        tell(
            report,
            "warn",
            f"[DRY RUN] No file on disk for {len(absent)} declared partition(s): "
            f"{', '.join(absent)}. The push refuses them unless the remote holds them.",
        )

    # Show metadata files that would be synced
    # A push of the whole catalog lists the files above the collections once, at the end.
    intermediate_files = (
        _discover_intermediate_catalog_files(
            catalog_root, [collection], report=report, asset_paths=asset_paths
        )
        if include_catalog
        else []
    )
    found = _discover_catalog_files(
        catalog_root,
        collection,
        include_catalog_root=include_catalog,
        report=report,
        asset_paths=asset_paths,
    )
    try:
        stac_files = _discover_stac_files(
            catalog_root,
            collection,
            include_catalog=include_catalog,
            asset_paths=asset_paths,
            validate_assets=validate_assets,
        )
    except FileNotFoundError as e:
        tell(report, "warn", f"[DRY RUN] Warning: {e}")
        missing_assets.append(str(e))
        stac_files = {}
    documents = {*found, *(path for group in stac_files.values() for path in group)}
    listed = {*intermediate_files, *(catalog_root / path for path in listed_assets)}
    metadata_files = sorted(documents - listed)
    if metadata_files:
        tell(report, "info", f"[DRY RUN] Would sync {len(metadata_files)} metadata file(s)")
        for f in metadata_files:
            tell(report, "detail", f" {f.relative_to(catalog_root).as_posix()}")

    # Show intermediate catalog files for nested collections
    if intermediate_files:
        tell(
            report,
            "info",
            f"[DRY RUN] Would upload {len(intermediate_files)} intermediate catalog file(s)",
        )
        for f in intermediate_files:
            tell(report, "detail", f" {f.relative_to(catalog_root).as_posix()}")

    tell(report, "warn", "[DRY RUN] Remote conflict detection skipped (requires network)")
    if verify:
        # A HEAD is a network request, so a dry run never sends one.
        tell(report, "warn", "[DRY RUN] --verify skipped (requires network)")
    tell(report, "warn", "[DRY RUN] Actual versions pushed may be fewer if remote already has some")

    return PushResult(
        success=True,
        files_uploaded=0,
        versions_pushed=0,
        conflicts=[],
        errors=missing_assets,
        dry_run=True,
        would_push_versions=len(local_versions),
        would_push_files=asset_count,
    )


# Main Push Function


def push(
    catalog_root: Path,
    collection: str,
    destination: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    profile: str | None = None,
    region: str | None = None,
    workers: int | None = None,
    verify: bool = False,
    verbose: bool = False,
    report: Report | None = None,
    show_progress: bool = False,
) -> PushResult:
    """Push local catalog changes to cloud object storage (sync wrapper)."""
    # Map workers to concurrency (same concept, different naming)
    concurrency = workers if workers is not None else None

    return asyncio.run(
        push_async(
            catalog_root=catalog_root,
            collection=collection,
            destination=destination,
            force=force,
            dry_run=dry_run,
            profile=profile,
            region=region,
            concurrency=concurrency,
            verify=verify,
            verbose=verbose,
            report=report,
            show_progress=show_progress,
        )
    )


# Async Push Implementation


async def _fetch_remote_versions_async(
    store: ObjectStore,
    prefix: str,
    collection: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """Async version of _fetch_remote_versions."""
    key = f"{prefix}/{collection}/versions.json".lstrip("/")

    try:
        # Use obstore's async get
        result = await obs.get_async(store, key)
        return _parse_remote_versions(bytes(await result.bytes_async()), result.meta)
    except FileNotFoundError:
        return None, None


def _require_conditional_asset(store: ObjectStore, path: Path) -> None:
    try:
        require_conditional_restoration(store, path.stat().st_size)
    except NotImplementedError as error:
        raise PushConflictError(f"Cannot conditionally upload {path}: {error}") from None


async def _preflight_incomplete_asset_limits(
    store: ObjectStore, root: Path, prefix: str, assets: list[Path]
) -> None:
    """Refuse oversized conditional creations before any collection starts uploading."""
    for path in assets:
        try:
            _require_conditional_asset(store, path)
        except PushConflictError as error:
            try:
                await stat_object_async(store, _target_key(root, prefix, path))
            except (FileNotFoundError, PermissionDeniedError):
                raise error from None


async def _incomplete_asset_conditions(
    store: ObjectStore, root: Path, prefix: str, assets: list[Path]
) -> tuple[list[Path], dict[str, str | None]]:
    """Only create missing assets when unknown manifests may claim the existing bytes."""
    missing: list[Path] = []
    conditions: dict[str, str | None] = {}
    for path in assets:
        key = _target_key(root, prefix, path)
        try:
            try:
                stat = await stat_object_async(store, key)
            except (FileNotFoundError, PermissionDeniedError):
                _require_conditional_asset(store, path)
                missing.append(path)
                conditions[key] = None
                continue
            if stat.size != path.stat().st_size:
                raise PushConflictError(f"Object size differs at {key}")
            expected = await asyncio.to_thread(compute_checksum, path)
            digest = stat.sha256 if stat.sha256 == expected else await _object_digest(store, key)
        except Exception as error:
            raise PushConflictError(
                f"Cannot compare {key}: remote manifest ownership discovery is incomplete: {error}"
            ) from None
        if digest != expected:
            raise PushConflictError(
                f"Cannot overwrite {key}: remote manifest ownership discovery is incomplete"
            )
    return missing, conditions


async def _object_digest(store: ObjectStore, key: str) -> str:
    source = await obs.get_async(store, key)
    checksum = hashlib.sha256()
    async for chunk in source.stream():
        checksum.update(chunk)
    return checksum.hexdigest()


async def _upload_assets_async(  # noqa: PLR0913, PLR0915 - each transport option is threaded through each layer
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    assets: list[Path],
    *,
    concurrency: int = 50,
    chunk_concurrency: int = 4,
    show_progress: bool = False,
    adaptive: bool = True,
    written: dict[str, str | None] | None = None,
    attempted: dict[str, str | None] | None = None,
    conditions: dict[str, str | None] | None = None,
    replaced: Collection[str] = (),
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str], list[str], UploadMetrics]:
    """Upload asset files with async concurrent uploads. ``replaced`` are the keys that exist."""
    metrics = UploadMetrics()
    written = {} if written is None else written

    if not assets:
        return 0, [], [], metrics

    total = len(assets)
    total_bytes = sum(p.stat().st_size for p in assets)

    # Pre-cache file sizes to avoid double stat() calls
    file_sizes: dict[Path, int] = {p: p.stat().st_size for p in assets}

    uploaded_keys: list[str] = []
    errors_list: list[str] = []

    attempt_options = {} if attempted is None else {"attempted": attempted}

    def put_options(key: str) -> dict[str, Any]:
        mode = {} if conditions is None else {"mode": _manifest_mode(conditions[key], force=False)}
        return {**attempt_options, **mode}

    def _upload_large_file_sync(
        file_path: Path, target_key: str, max_conc: int, kept: Mapping[str, Any]
    ) -> tuple[str, int, float]:
        """Upload a large file in the worker thread."""
        size_bytes = file_sizes[file_path]
        start = time.perf_counter()
        with span(
            "push.upload_file", key=target_key, bytes=size_bytes, multipart=conditions is None
        ):
            put = put_object(
                store,
                target_key,
                _source_path(catalog_root, file_path),
                max_concurrency=max_conc,
                kept=kept,
                **put_options(target_key),
            )
        written[target_key] = etag_of(put)
        duration = time.perf_counter() - start
        return target_key, size_bytes, duration

    async def upload_one(asset_path_str: str) -> tuple[str, int, float]:
        """Upload a single asset, using appropriate method based on size."""
        asset_path = Path(asset_path_str)
        target_key = _target_key(catalog_root, prefix, asset_path)

        size_bytes = file_sizes[asset_path]
        kept = await _kept(store, target_key) if target_key in replaced else {}

        if size_bytes >= MULTIPART_THRESHOLD:
            # Large file: sync multipart put() in a thread, to respect chunk_concurrency.
            # trace.submit hands the open span to the worker thread.
            return await asyncio.wrap_future(
                submit(
                    thread_pool,
                    _upload_large_file_sync,
                    asset_path,
                    target_key,
                    chunk_concurrency,
                    kept,
                )
            )
        # Small file: use put_async (more efficient, no multipart needed)
        start = time.perf_counter()
        with span("push.upload_file", key=target_key, bytes=size_bytes, multipart=False):
            put = await put_object_async(
                store,
                target_key,
                _source_path(catalog_root, asset_path).read_bytes(),
                kept=kept,
                **put_options(target_key),
            )
        written[target_key] = etag_of(put)
        duration = time.perf_counter() - start
        return target_key, size_bytes, duration

    asset_strs = [str(p) for p in assets]

    # Suppress progress bar when verbose (verbose replaces progress bar)
    async with AsyncProgressReporter(
        total_files=total,
        total_bytes=total_bytes,
        json_mode=not show_progress or verbose,
    ) as reporter:

        def on_complete(
            item: str,
            result: tuple[str, int, float] | None,
            err: str | None,
            completed: int,
            total_count: int,
        ) -> None:
            """Track results (called from executor)."""
            rel_path = Path(item).relative_to(catalog_root).as_posix()
            if err:
                errors_list.append(f"Failed to upload {rel_path}: {err}")
                tell(report, "error", f"Failed: {rel_path} - {err}")
            elif result:
                target_key, size_bytes, duration = result
                uploaded_keys.append(target_key)
                metrics.record(size_bytes, duration)
                reporter.advance(bytes_uploaded=size_bytes)
                # Verbose mode: print per-file details
                if verbose:
                    speed = size_bytes / duration if duration > 0 else 0
                    tell(
                        report,
                        "detail",
                        f"Uploaded ({completed}/{total_count}): {rel_path} ({format_file_size(size_bytes)}, {format_speed(speed)})",
                    )

        # Create adaptive concurrency manager for slow-start
        adaptive_manager = None
        if adaptive:
            from portolan_cli.async_utils import AdaptiveConcurrencyManager

            adaptive_manager = AdaptiveConcurrencyManager(
                max_concurrency=concurrency,
                initial_concurrency=min(2, concurrency),
            )

        executor = AsyncIOExecutor[tuple[str, int, float]](
            concurrency=adaptive_manager.current_concurrency if adaptive_manager else concurrency,
            circuit_breaker_threshold=5,
            adaptive_manager=adaptive_manager,
        )

        # Worker threads for the large files. upload_one reads this name.
        thread_pool = ThreadPoolExecutor(max_workers=concurrency)
        try:
            await executor.execute(
                items=asset_strs,
                operation=upload_one,
                on_complete=on_complete,
            )
        except CircuitBreakerError as e:
            errors_list.append(f"Circuit breaker tripped: {e}")
            tell(report, "error", f"Too many consecutive failures, aborting: {e}")
        finally:
            thread_pool.shutdown(wait=True)

        metrics.record_elapsed(reporter.elapsed_seconds)

    return len(uploaded_keys), errors_list, uploaded_keys, metrics


def _published_bytes(
    catalog_root: Path, destination: str, path: Path, *, report: Report | None = None
) -> bytes:
    """Return the bytes that push writes for one catalog file."""
    content = _source_path(catalog_root, path).read_bytes()
    if path.name != "collection.json":
        return content
    content, reference = reference_published_partitions(
        content,
        path.parent,
        path.parent.relative_to(catalog_root).as_posix(),
        destination,
        remote=configured_remote(catalog_root, path.parent),
    )
    # The comparison passes no report, so the lines come once, with the upload.
    for line in reference.messages() if report else ():
        tell(report, "info", line)
    return content


_REPLACED = "Replacing {} remote file(s): {}. "
_OVERWRITTEN = _REPLACED + "Another writer changed them"
_UNKNOWN = _REPLACED + (
    "They differed, and this checkout has no record of the remote that tells which copy is newer"
)
_UNCOMPARED = _REPLACED + "Push could not compare them with the local ones"
_DELETED = "Uploading {} file(s) again that the remote no longer has: {}"


@dataclass
class _Comparison:
    """The published files of a push, compared with the remote and with the last remote state."""

    record: RemoteRecord
    #: The key of the root catalog.json, whose child links push merges.
    root_key: str = "catalog.json"
    force: bool = False
    #: The one collection of this push, or None for all.
    collection: str | None = None
    stale: set[Path] = field(default_factory=set)
    behind: list[str] = field(default_factory=list)
    #: The message for each file whose upload replaces something, or brings something back.
    notices: dict[str, str] = field(default_factory=dict)
    conflicts: list[str] = field(default_factory=list)
    digests: dict[str, str] = field(default_factory=dict)
    #: The ETag of each compared key. None is an object that does not exist.
    etags: dict[str, str | None] = field(default_factory=dict)
    kept: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    current: set[str] = field(default_factory=set)
    ownership_complete: bool = True
    coordinated: bool = False
    attempted: dict[str, str | None] = field(default_factory=dict)

    def _require_known_owner(self, rel: str) -> None:
        if not self.ownership_complete and Path(rel).name.casefold() not in STRUCTURAL_FILE_TYPES:
            raise PushConflictError(
                f"Cannot overwrite {rel}: remote manifest ownership discovery is incomplete"
            )

    async def is_stale(self, store: ObjectStore, rel: str, key: str, content: bytes) -> bool:
        """Report whether push must write ``rel``, and note a side that changed it elsewhere."""
        stat = await stat_object_async(store, key)
        self.kept[key] = stat.kept
        if stat.etag is not None:
            self.etags[key] = stat.etag
        drifted = content_type_drifted(key, content, stat.content_type)
        if stat.sha256 == hashlib.sha256(content).hexdigest():
            return drifted
        if rel in _MERGED_DOCUMENTS:
            held = await _read_object(store, key)
            if rel == "catalog.json":
                self._note(rel, document_digest(rel, held))
            merged = self._merge(rel, content, held)
            return json.loads(merged) != json.loads(held) or drifted or stat.sha256 is None
        # The upload gives the object a SHA-256, so this download happens once.
        remote = stat.sha256 or document_digest(rel, await _read_object(store, key))
        stale = self._note(rel, remote) != "remote"
        if not self.ownership_complete and remote == self.digests[rel]:
            return drifted
        if stale:
            self._require_known_owner(rel)
        return stale

    def _note(self, rel: str, remote: str) -> Side:
        side = changed_side(self.digests[rel], remote, self.record.get(rel, remote))
        if side == "unknown":
            self.notices[rel] = _UNKNOWN
        elif side in {"both", "remote"} and self.force:
            self.notices[rel] = _OVERWRITTEN
        elif side in {"both", "remote"}:
            (self.conflicts if side == "both" else self.behind).append(rel)
        return "local" if self.force else side

    def _merge(self, rel: str, content: bytes, held: bytes) -> bytes:
        if rel == "versions.json":
            return content if self.force else merge_root_index(content, held)
        return self.merge_catalog(content, held)

    def merge_catalog(self, content: bytes, held: bytes) -> bytes:
        """Merge the root catalog.json, or raise when both sides changed more than child links."""
        ours, theirs = (document_digest("catalog.json", side) for side in (content, held))
        seen = None if self.force else self.record.get("catalog.json", theirs)
        if changed_side(ours, theirs, seen) == "both" and "catalog.json" not in self.conflicts:
            raise _other_writer(self.root_key)
        if self.collection is not None:
            content = without_dead_links(content, held, self.collection)
        return merge_root_catalog(content, held, seen)

    def check(self, report: Report | None) -> None:
        """Raise when both sides changed a document, and list the ones that only the remote changed."""
        if self.conflicts:
            newer = (
                f". The remote also has a newer copy of {', '.join(sorted(self.behind))}, "
                "which --force would replace"
                if self.behind
                else ""
            )
            raise PushConflictError(
                "These files changed here and on the remote: "
                f"{', '.join(sorted(self.conflicts))}. Run 'portolan pull'. It keeps both copies "
                "and prints their paths. Merge them as it says, and push again. --force uploads your copies "
                f"without a merge, and replaces each newer remote file{newer}"
            )
        if self.behind:
            tell(
                report,
                "warn",
                f"The remote has a newer copy of {len(self.behind)} file(s), and push leaves them: "
                f"{', '.join(sorted(self.behind))}. Run 'portolan pull' to get them",
            )

    def begin(self, catalog_root: Path, report: Report | None) -> None:
        """Note the stale files, and list the replaced ones, in case the push stops midway."""
        rels = {path.relative_to(catalog_root).as_posix() for path in self.stale}
        for notice in sorted(set(self.notices.values())):
            if names := sorted(rel for rel in rels if self.notices.get(rel) == notice):
                tell(report, "info", notice.format(len(names), ", ".join(names)))
        self.record.begin({rel: self.digests[rel] for rel in rels if rel in self.digests})

    def finish(self, uploaded: set[str]) -> None:
        """Record what the remote holds after the push."""
        held = {rel: d for rel, d in self.digests.items() if rel in self.current or rel in uploaded}
        self.record.save(held)
        if self.force:
            self.record.settle(held)


async def _read_object(store: ObjectStore, key: str) -> bytes:
    return bytes(await (await obs.get_async(store, key)).bytes_async())


def _source_path(catalog_root: Path, path: Path, *, required: bool = False) -> Path:
    """The only local source of an upload: resolved and checked before its bytes are read."""
    root = catalog_root.resolve()
    rel = path.relative_to(catalog_root) if path.is_relative_to(catalog_root) else path
    target = path.resolve()
    if _security_excluded(rel) or (
        target.is_relative_to(root) and _security_excluded(target.relative_to(root))
    ):
        if required or rel.name.casefold() in {"collection.json", "catalog.json", "versions.json"}:
            raise PushConflictError(f"Refused unpublished structural document: {rel.as_posix()}")
        raise UnpublishedPathError(rel.as_posix())
    if not target.is_relative_to(root):
        raise LinkOutsideCatalogError(rel.as_posix(), str(target))
    return target


async def _compare_files(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    files: list[Path],
    *,
    destination: str,
    concurrency: int,
    force: bool = False,
    collection: str | None = None,
    required: set[Path] | None = None,
    asset_paths: Container[str] | None = None,
) -> _Comparison:
    """Compare each file with its remote object by one HEAD.

    An object that records no SHA-256 is read once, and one upload gives it a SHA-256.
    """
    semaphore = asyncio.Semaphore(concurrency)
    found = _Comparison(
        RemoteRecord(catalog_root, destination, server_of(store)),
        root_key=f"{prefix}/catalog.json".lstrip("/"),
        force=force,
        collection=collection,
        ownership_complete=not isinstance(asset_paths, _ProtectedPaths) or asset_paths.complete,
    )

    async def compare(path: Path) -> None:
        rel = path.relative_to(catalog_root).as_posix()
        key = _target_key(catalog_root, prefix, path)
        async with semaphore:
            try:
                content = _published_bytes(catalog_root, destination, path)
                found.digests[rel] = document_digest(rel, content)
                stale = await found.is_stale(store, rel, key, content)
            except UnpublishedPathError as error:
                if required is not None and path in required:
                    raise PushConflictError(
                        f"Refused unpublished structural document: {rel}"
                    ) from error
                return
            except (LinkOutsideCatalogError, PushConflictError):
                raise
            except Exception as error:
                stale = True
                missing = isinstance(error, FileNotFoundError) or _is_not_found(error)
                known = found.record.get(rel) is not None
                if not missing:
                    found._require_known_owner(rel)
                if missing:
                    found.etags[key] = None
                    if known:
                        found.notices[rel] = _DELETED
                elif force or not (known or rel == "versions.json"):
                    found.notices[rel] = _UNCOMPARED
                else:
                    # The object was there, so it can hold the edit of another writer.
                    raise PushConflictError(
                        f"Could not compare {rel} with the remote: {error}. Push again, or use "
                        "--force to upload your copy"
                    ) from error
        if stale:
            if key not in found.etags:
                found._require_known_owner(rel)
            found.stale.add(path)
        elif rel not in found.behind:
            found.current.add(rel)

    await asyncio.gather(*(compare(path) for path in files))
    return found


async def _stale_documents(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    *,
    destination: str,
    include_catalog: bool,
    concurrency: int,
    force: bool = False,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
    record_comparison: bool = True,
) -> tuple[dict[str, list[Path]], list[Path], _Comparison]:
    """Return the stale STAC files, the stale metadata files, and the comparison."""
    stac_files = _discover_stac_files(
        catalog_root,
        collection,
        include_catalog=include_catalog,
        report=report,
        asset_paths=asset_paths,
    )
    metadata_files = _discover_catalog_files(
        catalog_root,
        collection,
        include_catalog_root=include_catalog,
        report=report,
        asset_paths=asset_paths,
    )
    required = _required_stac_files(stac_files)
    handled = {path for paths in stac_files.values() for path in paths}
    metadata_files = [path for path in metadata_files if path not in handled]
    files = [*metadata_files, *(path for group in stac_files.values() for path in group)]
    found = await _compare_files(
        store,
        catalog_root,
        prefix,
        files,
        destination=destination,
        concurrency=concurrency,
        force=force,
        required=required,
        collection=collection if include_catalog else None,
        asset_paths=asset_paths,
    )
    found.check(report)
    if include_catalog:
        await _verify_catalog_children(
            store,
            prefix,
            catalog_root,
            stac_files["catalog"],
            [collection],
            found,
            asset_paths or _catalog_manifest_paths(catalog_root),
            destination,
        )
    if record_comparison:
        found.begin(catalog_root, report)
    stale = {name: [p for p in group if p in found.stale] for name, group in stac_files.items()}
    return stale, [path for path in metadata_files if path in found.stale], found


_DOCUMENT_GROUPS = {"Feature": "items", "Catalog": "groups"}


async def _verify_catalog_children(
    store: ObjectStore,
    prefix: str,
    root: Path,
    parents: list[Path],
    collections: list[str],
    found: _Comparison,
    versioned: Container[str],
    destination: str,
) -> None:
    """Verify every required child of a catalog document that will be published."""
    patterns = _get_effective_exclude_patterns(root)
    planned = {*parents, *(root / c / "collection.json" for c in collections)}
    pending = []
    for path in parents:
        if path.name != "catalog.json" or path not in found.stale:
            continue
        document = _local_required_document(root, path, "Catalog", versioned, patterns)
        if document is None:
            continue
        rel = path.relative_to(root).as_posix()
        if rel == "catalog.json":
            content = json.dumps(document).encode()
            try:
                held = await _read_object(store, found.root_key)
            except FileNotFoundError:
                if found.collection is not None:
                    document = json.loads(without_dead_links(content, b"{}", found.collection))
            else:
                document = json.loads(found.merge_catalog(content, held))
        _, below = published_files_with_types(
            _relative_required_children(document, rel, destination), rel, catalog_children=True
        )
        for href, role in below.items():
            child = root / href
            if child in planned and child.is_file():
                _local_required_document(root, child, role, versioned, patterns)
            else:
                pending.append((child, role, role == "Collection"))
    await _verify_remote_documents(store, prefix, root, pending, versioned, patterns, destination)


async def _upload_stac_files_async(  # noqa: PLR0915 - each transport option is threaded through each layer
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    stac_files: dict[str, list[Path]],
    *,
    destination: str,
    concurrency: int = 50,
    show_progress: bool = False,
    written: dict[str, str | None] | None = None,
    found: _Comparison | None = None,
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str], list[str]]:
    """Upload STAC metadata files asynchronously."""
    written = {} if written is None else written
    errors: list[str] = []
    uploaded_keys: list[str] = []

    # Get file lists by type
    item_files = stac_files.get("items", [])
    group_files = stac_files.get("groups", [])
    collection_files = stac_files.get("collection", [])
    catalog_files = stac_files.get("catalog", [])

    all_files = item_files + group_files + collection_files + catalog_files
    if not all_files:
        return 0, [], []

    # Pre-cache file sizes, handling stat errors for files deleted between discovery and upload
    file_sizes, uploadable_files = _stat_files_safely(all_files, errors)
    if not uploadable_files:
        return 0, errors, []

    total_bytes = sum(file_sizes.values())

    # Filter file lists to only include uploadable files
    item_files = [f for f in item_files if f in file_sizes]
    collection_files = [f for f in collection_files if f in file_sizes]
    catalog_files = [f for f in catalog_files if f in file_sizes]

    # Semaphore for bounded concurrency
    semaphore = asyncio.Semaphore(concurrency)

    async def upload_one(file_path: Path) -> tuple[str, int] | None:
        """Upload a single STAC file with semaphore control."""
        async with semaphore:
            try:
                target_key = _target_key(catalog_root, prefix, file_path)
                file_size = file_sizes[file_path]
                content = _published_bytes(catalog_root, destination, file_path, report=report)
                put = await _put_file(store, target_key, content, found)
                if put is not None:
                    written[target_key] = etag_of(put)
                return target_key, file_size
            except Exception as e:
                error_msg = f"Failed to upload {file_path}: {e}"
                errors.append(error_msg)
                tell(report, "error", error_msg)
                return None

    # Suppress progress bar when verbose (verbose replaces progress bar)
    async with AsyncProgressReporter(
        total_files=len(uploadable_files),
        total_bytes=total_bytes,
        json_mode=not show_progress or verbose,
    ) as reporter:
        completed = 0
        total_count = len(uploadable_files)

        def log_verbose(file_path: Path, size: int) -> None:
            """Report one uploaded STAC file in verbose mode."""
            nonlocal completed
            completed += 1
            if verbose:
                rel_path = file_path.relative_to(catalog_root)
                tell(
                    report,
                    "detail",
                    f"Uploaded STAC ({completed}/{total_count}): {rel_path} ({format_file_size(size)})",
                )

        async def upload_wave(files: list[Path]) -> None:
            """Upload one wave of files in parallel and record each result."""
            # A document must not go live before the documents that it names.
            if not files or errors:
                return
            results = await gather_ended(upload_one(f) for f in files)
            for i, result in enumerate(results):
                if result is None:
                    continue
                key, size = result
                uploaded_keys.append(key)
                reporter.advance(bytes_uploaded=size)
                log_verbose(files[i], size)

        # Wave 1: every item STAC file, in parallel.
        await upload_wave(item_files)
        # The catalogs that group items, and the deepest one first.
        for file_path in sorted(group_files, key=lambda path: -len(path.parts)):
            if file_path in file_sizes:
                await upload_wave([file_path])
        # Wave 2: collection.json, after the items complete.
        await upload_wave(collection_files)
        # Wave 3: catalog.json last, one file at a time (manifest-last pattern).
        for file_path in catalog_files:
            await upload_wave([file_path])

    return len(uploaded_keys), errors, uploaded_keys


async def _upload_versions_json_async(
    store: ObjectStore,
    prefix: str,
    collection: str,
    versions_data: dict[str, Any],
    etag: str | None,
    *,
    force: bool = False,
    attempted: dict[str, str | None] | None = None,
) -> PutResult:
    """Upload versions.json with optimistic locking (async version)."""
    key = f"{prefix}/{collection}/versions.json".lstrip("/")
    # Use compact JSON for remote STAC files (saves bandwidth)
    content = json.dumps(versions_data, separators=(",", ":")).encode("utf-8")
    return await _put_manifest(store, key, content, etag, force=force, attempted=attempted)


def _manifest_mode(etag: str | None, *, force: bool) -> PutMode | None:
    """Return the put mode for a versions.json write."""
    if force:
        return None
    if not etag:
        return "create"
    version = getattr(etag, "version", None)
    return {"e_tag": str(etag), "version": version} if version else {"e_tag": str(etag)}


async def _kept(store: ObjectStore, key: str) -> Mapping[str, Any]:
    """Read the attributes that the next upload of ``key`` repeats."""
    try:
        return (await stat_object_async(store, key)).kept
    except (FileNotFoundError, PermissionDeniedError):
        # S3 answers 403 for an absent key when the caller cannot list the bucket.
        return {}


async def _put_manifest(
    store: ObjectStore,
    key: str,
    content: bytes,
    etag: str | None,
    *,
    force: bool,
    attempted: dict[str, str | None] | None = None,
) -> PutResult:
    """Write a versions.json under its ETag condition."""
    try:
        return await put_object_async(
            store,
            key,
            content,
            mode=_manifest_mode(etag, force=force),
            kept=await _kept(store, key) if etag else None,
            attempted=attempted,
        )
    except (PreconditionError, AlreadyExistsError) as e:
        raise PushConflictError("Remote changed during push, re-run push to try again") from e


# Push merges these two with the remote ones, collection by collection.
_MERGED_DOCUMENTS = ("catalog.json", "versions.json")
# The number of root catalog.json writes before the push gives up.
_ROOT_CATALOG_ATTEMPTS = 3


def _other_writer(key: str) -> PushConflictError:
    return PushConflictError(
        f"Another writer changed {key} during the push. Push again to compare the two"
    )


async def _put_file(
    store: ObjectStore, key: str, content: bytes, found: _Comparison | None
) -> PutResult | None:
    """Write one catalog file, unless another writer changed it after the comparison ``found``."""
    if found is None:
        return await put_object_async(store, key, content)
    if key != found.root_key:
        conditional = key in found.etags and (
            found.coordinated or not found.force or not found.ownership_complete
        )
        mode = _manifest_mode(found.etags[key], force=False) if conditional else None
        try:
            return await put_object_async(
                store,
                key,
                content,
                mode=mode,
                kept=found.kept.get(key),
                attempted=found.attempted if found.coordinated else None,
            )
        except (PreconditionError, AlreadyExistsError) as error:
            raise _other_writer(key) from error
    for _ in range(_ROOT_CATALOG_ATTEMPTS):
        body, etag, kept = content, None, None
        try:
            remote = await obs.get_async(store, key)
            etag = etag_of(remote.meta)
            kept = kept_attributes(remote.attributes)
            body = found.merge_catalog(content, bytes(await remote.bytes_async()))
        except Exception as e:
            if not (isinstance(e, FileNotFoundError) or _is_not_found(e)):
                raise
            if found.collection is not None:
                body = without_dead_links(content, b"{}", found.collection)
        try:
            put = await put_object_async(
                store, key, body, mode=_manifest_mode(etag, force=False), kept=kept
            )
            return put if body is content else None
        except (PreconditionError, AlreadyExistsError):
            continue
    raise _other_writer(key)


async def _upload_metadata_files_async(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    files: list[Path],
    *,
    written: dict[str, str | None] | None = None,
    found: _Comparison | None = None,
    concurrency: int = 50,
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str]]:
    """Upload metadata files (style.json, thumbnails, etc.) to remote."""
    if not files:
        return 0, []

    written = {} if written is None else written
    errors: list[str] = []
    semaphore = asyncio.Semaphore(concurrency)

    async def upload_one(file_path: Path) -> bool:
        """Upload a single metadata file with semaphore control."""
        async with semaphore:
            try:
                rel_path = file_path.relative_to(catalog_root)
                content = _source_path(catalog_root, file_path).read_bytes()
                key = _target_key(catalog_root, prefix, file_path)
                put = await _put_file(store, key, content, found)
                if put is not None:
                    written[key] = etag_of(put)
                if verbose:
                    tell(report, "detail", f" Uploaded {rel_path} ({len(content)} bytes)")
                return True
            except Exception as e:
                error_msg = f"Failed to upload metadata file {file_path.name}: {e}"
                errors.append(error_msg)
                tell(report, "error", error_msg)
                return False

    # Upload all metadata files in parallel
    results = await gather_ended(upload_one(f) for f in files)
    uploaded_count = sum(1 for r in results if r)

    if uploaded_count > 0 and not verbose:
        tell(report, "info", f"Synced {uploaded_count} metadata file(s)")

    return uploaded_count, errors


def _planned_upload_keys(
    root: Path,
    prefix: str,
    assets: list[Path],
    stac: dict[str, list[Path]],
    metadata: list[Path],
    *,
    manifest_key: str | None = None,
) -> list[str]:
    groups: tuple[str, ...] = ("items", "groups", "collection", "catalog")
    if manifest_key is not None:
        groups += ("readmes",)
    paths = [path for group in groups for path in stac[group]]
    planned = [_target_key(root, prefix, path) for path in (*assets, *paths, *metadata)]
    if manifest_key is not None:
        planned.append(manifest_key)
    return planned


def _same_generation(left: str | None, right: str | None) -> bool:
    return left == right and getattr(left, "version", None) == getattr(right, "version", None)


async def _require_restorable(store: ObjectStore, sizes: dict[str, int | None]) -> None:
    for key, size in sizes.items():
        try:
            require_conditional_restoration(store, size)
            meta = await obs.head_async(store, key)
            require_conditional_restoration(store, meta["size"])
            if etag_of(meta) is None:
                raise NotImplementedError("conditional restoration requires an object ETag")
        except Exception as error:
            raise PushConflictError(f"Cannot replace {key}: {error}") from None


async def _prepare_upload_backups(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    assets: list[Path],
    stac_files: dict[str, list[Path]],
    metadata_files: list[Path],
    *,
    concurrency: int,
    coordinated: bool,
    report: Report | None,
) -> tuple[str, dict[str, int | None], dict[str, str], dict[str, str | None] | None]:
    """Back up every object that may need restoration if publication fails."""
    manifest_key = f"{prefix}/{collection}/versions.json".lstrip("/")
    planned = _planned_upload_keys(
        catalog_root,
        prefix,
        assets,
        stac_files,
        metadata_files,
        manifest_key=manifest_key if coordinated else None,
    )
    generations: dict[str, str | None] | None = {} if coordinated else None
    if coordinated:
        for path in assets:
            _require_conditional_asset(store, path)
        sizes: dict[str, int | None] = dict.fromkeys(planned)
    else:
        sizes = await _existing_keys(
            store, planned, f"{prefix}/{collection}".lstrip("/"), concurrency, report=report
        )
    backups = await _back_up(
        store, sizes, prefix, concurrency, report=report, generations=generations
    )
    if generations is not None:
        if set(planned) != generations.keys():
            await _drop_backups(store, backups, sizes, report=report)
            raise PushConflictError(
                f"Could not back up all objects of shared asset owner '{collection}'"
            )
        sizes = {
            key: sizes[key] for key, generation in generations.items() if generation is not None
        }
    return manifest_key, sizes, backups, generations


@dataclass
class _CoordinatedBackup:
    store: ObjectStore
    prefix: str
    manifest_key: str
    backups: dict[str, str]
    sizes: dict[str, int | None]
    written: dict[str, str | None]
    found: _Comparison
    catalogs: list[Path]
    report: Report | None
    structural: dict[str, str]
    generations: dict[str, str | None]
    retained: set[str] = field(default_factory=set)

    async def finish(self) -> list[str]:
        problems = []
        try:
            self.found.finish(_uploaded(self.prefix, self.written, self.catalogs))
        except Exception as error:
            problems.append(f"Could not finish snapshot: {error}")
        return problems + await _drop_backups(
            self.store, self.backups, self.sizes, report=self.report
        )

    async def reconcile_attempts(self) -> list[str]:
        """Resolve unacknowledged writes against their expected bytes and captured generation."""
        problems = []
        for key in self.found.attempted.keys() - self.written.keys():
            backup = self.backups.get(key)
            try:
                try:
                    source = await obs.get_async(self.store, key)
                except FileNotFoundError:
                    if self.generations[key] is not None:
                        raise PushConflictError(
                            "object disappeared after attempted write"
                        ) from None
                    continue
                observed = etag_of(source.meta)
                if observed is None:
                    raise PushConflictError("attempted write has no observable generation")
                if _same_generation(observed, self.generations[key]):
                    continue
                require_conditional_restoration(self.store, source.meta["size"])
                digest = hashlib.sha256(bytes(await source.bytes_async())).hexdigest()
                if digest != self.found.attempted[key]:
                    raise PushConflictError("attempted write outcome could not be verified")
                self.written[key] = observed
            except Exception as error:
                self.retained.add(key)
                problems.append(
                    f"Could not reconcile attempted write {key}: {error}"
                    + (f". Backup: {backup}" if backup else "")
                )
        return problems

    async def _restore_digest(
        self, key: str, current_claims: Callable[[], Awaitable[dict[str, set[str | None]]]] | None
    ) -> str | None:
        # Ownership may change independently of the payload generation; recheck here.
        # A publication after this scan can still race the conditional payload write.
        protected = await current_claims() if current_claims is not None else {}
        claims = protected.get(key, set())
        if None in claims or len(claims) > 1:
            raise PushConflictError("current manifest ownership conflicts or could not be verified")
        if claims and claims == {await _object_digest(self.store, key)}:
            raise PushConflictError("a newer manifest references this asset")
        return next(iter(claims), None)

    async def restore(
        self,
        keys: set[str],
        current_claims: Callable[[], Awaitable[dict[str, set[str | None]]]] | None = None,
    ) -> list[str]:
        problems = []
        for key in sorted(keys - self.retained):
            backup = self.backups.get(key)
            try:
                if key in self.written:
                    etag = self.written[key]
                    observed = await _remote_etag(self.store, key)
                    if etag is None or observed is None or not _same_generation(observed, etag):
                        raise PushConflictError("another writer changed the object")
                    if backup is not None:
                        await copy_object_async(
                            self.store,
                            backup,
                            key,
                            self.sizes.get(key),
                            mode=_manifest_mode(observed, force=False),
                            check_digest=partial(self._restore_digest, key, current_claims),
                        )
                    elif await self._restore_digest(key, current_claims) is not None:
                        raise PushConflictError("no backup matches the newer manifest's digest")
                    else:
                        await delete_object_if_match(self.store, key, observed)
                if backup is not None:
                    await obs.delete_async(self.store, backup)
            except Exception as error:
                self.retained.add(key)
                problems.append(
                    f"Could not roll back {key}: {error}"
                    + (f". Backup: {backup}" if backup else "")
                )
        return problems


async def _execute_push_uploads_async(  # noqa: C901, PLR0912, PLR0913, PLR0914, PLR0915 - ordered upload and rollback
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    local_data: dict[str, Any],
    diff: PushVersionDiff,
    etag: str | None,
    *,
    destination: str,
    concurrency: int,
    chunk_concurrency: int,
    show_progress: bool,
    force: bool,
    include_catalog: bool = True,
    remote_data: dict[str, Any] | None = None,
    adaptive: bool = True,
    reupload: frozenset[str] = frozenset(),
    verbose: bool = False,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
    coordinated: _CoordinatedPush | None = None,
) -> PushResult:
    """Execute the upload phase of push_async."""
    # Get assets to upload (only new/changed)
    assets = _get_assets_to_upload(
        catalog_root, local_data, remote_versions_data=remote_data, reupload=reupload, report=report
    )
    if coordinated is not None:
        assets = [
            path
            for path in assets
            if coordinated.uploaders.get(path.relative_to(catalog_root).as_posix(), collection)
            == collection
        ]
    conditions = None
    if isinstance(asset_paths, _ProtectedPaths) and not asset_paths.complete:
        assets, conditions = await _incomplete_asset_conditions(store, catalog_root, prefix, assets)
    # include_catalog is True for a standalone push, so the remote is a complete
    # clonable catalog. push_all_collections uploads the root files once at the end.
    try:
        stac_files, metadata_files, found = await _stale_documents(
            store,
            catalog_root,
            prefix,
            collection,
            destination=destination,
            include_catalog=include_catalog,
            concurrency=concurrency,
            force=force,
            report=report,
            asset_paths=asset_paths,
        )
    except FileNotFoundError as e:
        tell(report, "error", str(e))
        return PushResult(success=False, files_uploaded=0, versions_pushed=0, errors=[str(e)])

    manifest_key, sizes, backups, generations = await _prepare_upload_backups(
        store,
        catalog_root,
        prefix,
        collection,
        assets,
        stac_files,
        metadata_files,
        concurrency=concurrency,
        coordinated=coordinated is not None,
        report=report,
    )
    if generations is not None:
        asset_keys = {_target_key(catalog_root, prefix, path) for path in assets}
        expected = {**found.etags, manifest_key: etag, **(conditions or {})}
        checked = (generations.keys() - asset_keys) | (conditions or {}).keys()
        for key in checked:
            if key not in expected or not _same_generation(generations[key], expected[key]):
                await _drop_backups(store, backups, sizes, report=report)
                raise _other_writer(key)
        conditions = generations
        found.coordinated = True
    written: dict[str, str | None] = {}
    files_uploaded, metrics = 0, UploadMetrics()
    if coordinated is not None:
        coordinated.prepared[collection] = _CoordinatedBackup(
            store,
            prefix,
            manifest_key,
            backups,
            sizes,
            written,
            found,
            stac_files["catalog"],
            report,
            {
                _target_key(catalog_root, prefix, path): group
                for group in ("catalog", "collection", "groups", "items")
                for path in stac_files[group]
            },
            generations or {},
        )

    async def failed(errors: list[str], metadata_errors: list[str] | None = None) -> PushResult:
        # The rollback reports each key that it could not put back.
        # A new list keeps the caller's list unchanged.
        if coordinated is None:
            errors = [
                *errors,
                *await _drop_backups(store, backups, sizes, restore_over=written, report=report),
            ]
            errors += _cleanup_uploaded_assets(
                store, [k for k in written if k not in sizes], report=report
            )
        return PushResult(
            success=False,
            files_uploaded=files_uploaded,
            versions_pushed=0,
            errors=errors,
            metadata_errors=metadata_errors or [],
            metrics=metrics,
        )

    try:
        with span("push.assets", collection=collection) as stage:
            # Upload assets first (manifest-last: versions.json goes last)
            files_uploaded, upload_errors, _, metrics = await _upload_assets_async(
                store,
                catalog_root,
                prefix,
                assets,
                concurrency=concurrency,
                chunk_concurrency=chunk_concurrency,
                show_progress=show_progress,
                adaptive=adaptive,
                written=written,
                attempted=found.attempted if coordinated is not None else None,
                conditions=conditions,
                replaced=sizes,
                verbose=verbose,
                report=report,
            )
            stage.set(**metrics.to_attrs())

        if upload_errors:
            tell(report, "error", "Asset upload failed, aborting push")
            return await failed(upload_errors)

        # Upload STAC metadata files (async)
        with span("push.stac_files", collection=collection):
            stac_uploaded, stac_errors, _ = await _upload_stac_files_async(
                store,
                catalog_root,
                prefix,
                stac_files,
                destination=destination,
                concurrency=concurrency,
                show_progress=show_progress,
                written=written,
                found=found,
                verbose=verbose,
                report=report,
            )
            files_uploaded += stac_uploaded

            if stac_errors:
                tell(report, "error", "STAC metadata upload failed, aborting push")
                return await failed(stac_errors)

        # Upload metadata files (style.json, thumbnails) after STAC files and
        # before versions.json (manifest-last).
        with span("push.metadata", collection=collection):
            metadata_uploaded, metadata_errors = await _upload_metadata_files_async(
                store,
                catalog_root,
                prefix,
                metadata_files,
                written=written,
                found=found,
                concurrency=concurrency,
                verbose=verbose,
                report=report,
            )
            files_uploaded += metadata_uploaded

        # A metadata error does not stop the push, but the push reports a failure at the end.
        all_metadata_errors: list[str] = list(metadata_errors)

        # Upload versions.json (async, manifest-last)
        with span("push.versions_json", collection=collection):
            tell(report, "info", "Uploading versions.json...")
            try:
                put = await _upload_versions_json_async(
                    store,
                    prefix,
                    collection,
                    local_data,
                    etag,
                    force=force and coordinated is None,
                    attempted=found.attempted if coordinated is not None else None,
                )
                if coordinated is not None:
                    written[manifest_key] = etag_of(put)
            except PushConflictError:
                # Another writer won the race. Delete no key, because that writer can own one.
                # Restore a backup only where the winning manifest does not name our bytes.
                if coordinated is None:
                    restore = await _keys_to_restore(store, prefix, collection, local_data, written)
                    await _drop_backups(store, backups, sizes, restore_over=restore, report=report)
                raise
            except Exception as e:
                tell(report, "error", f"Failed to upload versions.json: {e}")
                return await failed([f"Failed to upload versions.json: {e}"], all_metadata_errors)
    except PushConflictError:
        raise
    except BaseException:
        # An interrupt or an unexpected error stops the push before its
        # versions.json names the new bytes, so the push rolls back.
        await failed([])
        raise

    backup_errors = (
        await _drop_backups(store, backups, sizes, report=report) if coordinated is None else []
    )
    repaired = _repaired_count(prefix, reupload, list(written))
    if diff.local_only:
        msg = f"Pushed {len(diff.local_only)} version(s): {diff.local_only}"
    elif repaired:
        msg = f"Repaired {repaired} asset(s) (no new versions)"
    else:
        # Force re-push with no version delta refreshes metadata only
        msg = "Refreshed metadata (no new versions)"
    tell(report, "success", _with_metrics(msg, metrics))

    # Upload READMEs last (async, parallel)
    with span("push.readmes", collection=collection):
        readme_uploaded, readme_errors = await _upload_metadata_files_async(
            store,
            catalog_root,
            prefix,
            _not_written(stac_files["readmes"], written, catalog_root, prefix),
            written=written,
            found=found,
            concurrency=concurrency,
            verbose=verbose,
            report=report,
        )
        files_uploaded += readme_uploaded
    if coordinated is None:
        found.finish(_uploaded(prefix, written, stac_files["catalog"]))
    all_metadata_errors.extend(readme_errors)
    if all_metadata_errors:
        tell(report, "warn", f"{len(all_metadata_errors)} metadata file(s) failed to upload")

    # The new version is live. A document that did not upload still fails the push.
    errors = [*backup_errors, *all_metadata_errors]
    return PushResult(
        success=not errors,
        files_uploaded=files_uploaded,
        versions_pushed=len(diff.local_only),
        conflicts=[],
        errors=errors,
        metadata_errors=all_metadata_errors,
        metrics=metrics,
        landed=True,
    )


def _not_written(
    files: list[Path], written: Iterable[str], catalog_root: Path, prefix: str
) -> list[Path]:
    """Return the files that this push did not upload yet. An asset can also be a README."""
    keys = set(written)
    return [path for path in files if _target_key(catalog_root, prefix, path) not in keys]


def _uploaded(prefix: str, written: Iterable[str], catalogs: list[Path]) -> set[str]:
    """Return the catalog-relative path of each written key.

    A merged root catalog.json is absent from ``written``, so ``catalogs`` adds it.
    """
    rels = {key.removeprefix(f"{prefix}/") for key in written}
    return rels | ({"catalog.json"} if catalogs else set())


async def _refuse_newer_manifest(
    store: ObjectStore, prefix: str, collection: str, etag: str | None
) -> None:
    """Raise when another writer changed the versions.json since this push read it."""
    key = f"{prefix}/{collection}/versions.json".lstrip("/")
    if await _remote_etag(store, key) != etag:
        raise PushConflictError("Remote changed during push, re-run push to try again")


def _version_numbers(data: dict[str, Any] | None) -> list[str]:
    return [version.get("version") for version in (data or {}).get("versions", [])]


def _refuse_other_versions(local_data: dict[str, Any], remote_data: dict[str, Any] | None) -> None:
    """Raise when the remote has a version that is missing here, or other data under one number."""
    if remote_data is None:
        return
    diff = diff_version_lists(_version_numbers(local_data), _version_numbers(remote_data))
    if diff.has_conflict:
        raise PushConflictError(
            f"Remote has changes not present locally: {diff.remote_only}. "
            "Pull changes first or use --force to overwrite."
        )

    def digests(data: dict[str, Any]) -> dict[Any, set[tuple[str, Any]]]:
        return {
            version.get("version"): {
                (
                    str(asset.get("href")),
                    normalized_sha256(asset.get("sha256")) or asset.get("sha256"),
                )
                for asset in version.get("assets", {}).values()
            }
            for version in data.get("versions", [])
        }

    remote = digests(remote_data)
    for number, ours in digests(local_data).items():
        if hrefs := {href for href, _ in ours ^ remote.get(number, ours)}:
            raise PushConflictError(
                f"Version {number} on the remote holds other data for: "
                f"{', '.join(sorted(hrefs))}. To publish the local data, push with --force. "
                "To take the remote version, copy your changed files to another directory, "
                "run 'portolan pull --force', and add them again"
            )


async def _sync_collection_metadata_only(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    *,
    etag: str | None,
    destination: str,
    include_catalog_root: bool,
    concurrency: int,
    verbose: bool = False,
    repair: Callable[[dict[str, str | None]], Awaitable[list[str]]] | None = None,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
) -> PushResult:
    """Upload the stale documents of a collection when no version changed.

    ``repair`` uploads the flagged assets after the comparison, and it returns the errors.
    """
    stac_files, metadata_files, found = await _stale_documents(
        store,
        catalog_root,
        prefix,
        collection,
        destination=destination,
        include_catalog=include_catalog_root,
        concurrency=concurrency,
        report=report,
        asset_paths=asset_paths,
    )
    written: dict[str, str | None] = {}
    if repair is not None and (errors := await repair(written)):
        return PushResult(success=False, files_uploaded=0, versions_pushed=0, errors=errors)
    if metadata_files or any(stac_files.values()):
        # This path writes no versions.json, so its condition cannot detect another writer.
        await _refuse_newer_manifest(store, prefix, collection, etag)
    uploaded, stac_errors, _ = await _upload_stac_files_async(
        store,
        catalog_root,
        prefix,
        stac_files,
        destination=destination,
        concurrency=concurrency,
        written=written,
        found=found,
        verbose=verbose,
        report=report,
    )
    if stac_errors:
        found.finish(_uploaded(prefix, written, []))
        return PushResult(
            success=False, files_uploaded=uploaded, versions_pushed=0, errors=stac_errors
        )
    if uploaded and not verbose:
        tell(report, "info", f"Synced {uploaded} STAC file(s)")
    metadata_errors: list[str] = []
    # The README files go last, as in a push with a new version.
    for files in (metadata_files, stac_files["readmes"]):
        count_uploaded, errors = await _upload_metadata_files_async(
            store,
            catalog_root,
            prefix,
            _not_written(files, written, catalog_root, prefix),
            written=written,
            found=found,
            concurrency=concurrency,
            verbose=verbose,
            report=report,
        )
        uploaded += count_uploaded
        metadata_errors += errors
    found.finish(_uploaded(prefix, written, stac_files["catalog"]))
    if metadata_errors:
        tell(report, "warn", f"{len(metadata_errors)} metadata file(s) failed to upload")
    if uploaded:
        await _refuse_newer_manifest(store, prefix, collection, etag)
    return PushResult(
        success=not metadata_errors,
        files_uploaded=uploaded,
        versions_pushed=0,
        errors=list(metadata_errors),
        metadata_errors=metadata_errors,
        landed=True,
    )


async def _repair_flagged_assets_async(  # noqa: PLR0913 - each transport option is threaded through each layer
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    local_data: dict[str, Any],
    reupload: frozenset[str],
    *,
    etag: str | None,
    destination: str,
    include_catalog_root: bool,
    concurrency: int,
    chunk_concurrency: int,
    show_progress: bool,
    adaptive: bool,
    verified_etags: dict[str, str | None],
    verbose: bool = False,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
) -> PushResult:
    """Repair the flagged objects when no version is new and there is no force."""
    assets = _get_reupload_assets(catalog_root, local_data, reupload, report=report)
    etags = {f"{prefix}/{href}".lstrip("/"): e for href, e in verified_etags.items()}
    if isinstance(asset_paths, _ProtectedPaths) and not asset_paths.complete:
        assets, etags = await _incomplete_asset_conditions(store, catalog_root, prefix, assets)
    for path in assets:
        _require_conditional_asset(store, path)
    files_uploaded, uploaded_keys, metrics = 0, list[str](), UploadMetrics()

    async def repair(written: dict[str, str | None]) -> list[str]:
        nonlocal files_uploaded, uploaded_keys, metrics
        files_uploaded, errors, uploaded_keys, metrics = await _upload_assets_async(
            store,
            catalog_root,
            prefix,
            assets,
            concurrency=concurrency,
            chunk_concurrency=chunk_concurrency,
            show_progress=show_progress,
            adaptive=adaptive,
            conditions=etags,
            written=written,
            replaced={key for key, e in etags.items() if e},
            verbose=verbose,
            report=report,
        )
        if errors:
            tell(report, "error", "Asset repair failed. The remote versions.json stays as is")
        return errors

    result = await _sync_collection_metadata_only(
        store,
        catalog_root,
        prefix,
        collection,
        etag=etag,
        destination=destination,
        include_catalog_root=include_catalog_root,
        concurrency=concurrency,
        verbose=verbose,
        repair=repair,
        report=report,
        asset_paths=asset_paths,
    )
    repaired = _repaired_count(prefix, reupload, uploaded_keys)
    if repaired and result.landed:
        tell(
            report,
            "success",
            _with_metrics(f"Repaired {repaired} asset(s) (no new versions)", metrics),
        )
    result.files_uploaded += files_uploaded
    result.metrics = metrics
    return result


@safe_remote_async("destination")
async def push_async(  # noqa: PLR0913, PLR0914, PLR0915 - one ordered transport sequence
    catalog_root: Path,
    collection: str,
    destination: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    profile: str | None = None,
    region: str | None = None,
    concurrency: int | None = None,
    chunk_concurrency: int | None = None,
    adaptive: bool = True,
    show_progress: bool = False,
    include_catalog: bool = True,
    verify: bool = False,
    verbose: bool = False,
    report: Report | None = None,
    state: RunState | None = None,
    ownership: _PushOwnership | None = None,
) -> PushResult:
    """Push local catalog changes to cloud object storage (async version)."""
    from portolan_cli.async_utils import get_default_chunk_concurrency

    concurrency = concurrency or get_default_concurrency()
    chunk_concurrency = chunk_concurrency or get_default_chunk_concurrency()

    # Validate catalog exists
    if not catalog_root.exists():
        raise FileNotFoundError(f"Catalog root not found: {catalog_root}")

    catalog_root = catalog_root.resolve()
    collection = Path(collection).as_posix()
    ownership = ownership or _PushOwnership.read_local(catalog_root)
    ownership.selected.add(collection)
    ownership.validate_empty_publications(catalog_root, [collection])
    asset_paths = ownership.protected()
    if report is not None:
        report = safe_remote_report(destination, report)
    if not force:
        _refuse_open_conflicts(catalog_root)

    # Read local versions
    local_data = _read_local_versions(catalog_root, collection)
    local_versions: list[str] = [
        v.get("version") for v in local_data.get("versions", []) if v.get("version") is not None
    ]

    with contextlib.suppress(FileNotFoundError):
        _discover_stac_files(
            catalog_root,
            collection,
            include_catalog=include_catalog,
            asset_paths=asset_paths,
            validate_assets=False,
        )
    state = state or RunState.open(catalog_root)
    drifted = _drifted_assets(catalog_root, collection, state)
    # Dry-run: return early without network I/O
    if dry_run:
        plan = _handle_push_dry_run(
            catalog_root,
            collection,
            local_data,
            local_versions,
            include_catalog=include_catalog,
            verify=verify,
            report=report,
            asset_paths=asset_paths,
            validate_assets=not drifted,
        )
        if not drifted:
            return plan
    if drifted:
        raise PushDriftError(drifted, recording_commands(drifted, state))

    with contextlib.suppress(FileNotFoundError):
        _discover_stac_files(
            catalog_root, collection, include_catalog=include_catalog, asset_paths=asset_paths
        )
    if _run_notices.get() is None:
        _run_notices.set(set())

    # Setup store and fetch remote versions
    with span("push.fetch_remote", collection=collection):
        store, prefix = setup_store(destination, profile=profile, region=region, report=report)
        tell(report, "info", f"Checking remote state: {safe_remote_url(destination)}")
        await ownership.read_remote(
            store,
            prefix,
            concurrency,
            destination,
            force=force,
            root=catalog_root,
            report=report,
            verify=verify,
        )
        remote_data, etag = ownership.remote[collection]
        asset_paths = ownership.protected(
            {collection} if collection in ownership.replacing else None
        )
        ownership.validate_assets(collection, local_data)

    with contextlib.suppress(FileNotFoundError):
        _discover_stac_files(
            catalog_root, collection, include_catalog=include_catalog, asset_paths=asset_paths
        )
    await _verify_missing_documents(
        store, prefix, catalog_root, collection, asset_paths, destination
    )

    if remote_data is None:
        tell(report, "info", "No remote versions.json found (first push)")
    else:
        tell(report, "detail", f"Remote version: {remote_data.get('current_version')}")
    if not force:
        _refuse_other_versions(local_data, remote_data)
    diff = diff_version_lists(local_versions, _version_numbers(remote_data))

    require_partitions(
        catalog_root, collection, _publishable_entries(_current_snapshot(remote_data))
    )

    # With --verify, check each skipped asset against the store.
    # Without the flag, push sends no request for a skipped asset.
    verified_etags: dict[str, str | None] = {}
    verify_report: VerifyReport | None = None
    current: dict[str, ObjectStat] = {}
    if verify:
        verified_etags, verify_report, current = await _verify_skipped_assets_async(
            store,
            prefix,
            local_data,
            remote_data,
            concurrency=concurrency,
            catalog_root=catalog_root,
            report=report,
        )

    async def finish(result: PushResult) -> PushResult:
        # A refused push must leave the store as it was, so the copies come last.
        if verify_report is not None and result.success:
            await _repair_content_types_async(
                store,
                catalog_root,
                prefix,
                current,
                verify_report,
                concurrency=concurrency,
                report=report,
            )
        result.verify = verify_report
        result.errors = [safe_remote_message(destination, error) for error in result.errors]
        result.metadata_errors = [
            safe_remote_message(destination, error) for error in result.metadata_errors
        ]
        result.conflicts = [safe_remote_message(destination, error) for error in result.conflicts]
        return result

    reupload = frozenset(verified_etags)

    # With no new version, upload the stale documents only. The versions.json stays as is.
    if remote_data is not None and not force and not diff.local_only:
        if reupload:
            # --verify found a mismatch, with no new version and no force. Upload
            # the flagged assets only, and leave the remote versions.json as is.
            result = await _repair_flagged_assets_async(
                store,
                catalog_root,
                prefix,
                collection,
                local_data,
                reupload,
                etag=etag,
                destination=destination,
                include_catalog_root=include_catalog,
                asset_paths=asset_paths,
                concurrency=concurrency,
                chunk_concurrency=chunk_concurrency,
                show_progress=show_progress,
                adaptive=adaptive,
                verified_etags=verified_etags,
                verbose=verbose,
                report=report,
            )
        else:
            result = await _sync_collection_metadata_only(
                store,
                catalog_root,
                prefix,
                collection,
                etag=etag,
                destination=destination,
                include_catalog_root=include_catalog,
                asset_paths=asset_paths,
                concurrency=concurrency,
                verbose=verbose,
                report=report,
            )
        return await finish(result)

    # With a new version or --force, flagged hrefs join the normal upload set.

    # Execute uploads (with remote data for sha256 diffing)
    result = await _execute_push_uploads_async(
        store,
        catalog_root,
        prefix,
        collection,
        local_data,
        diff,
        etag,
        destination=destination,
        concurrency=concurrency,
        chunk_concurrency=chunk_concurrency,
        show_progress=show_progress,
        force=force,
        include_catalog=include_catalog,
        asset_paths=asset_paths,
        remote_data=remote_data,
        adaptive=adaptive,
        reupload=reupload,
        verbose=verbose,
        report=report,
        coordinated=ownership.coordinated if collection in ownership.coordinated.members else None,
    )
    return await finish(result)


# Catalog-Wide Push


@dataclass
class PushAllResult:
    """Result of pushing all collections in a catalog."""

    success: bool
    total_collections: int
    successful_collections: int
    failed_collections: int
    total_files_uploaded: int
    total_versions_pushed: int
    dry_run: bool = False
    total_would_push_files: int = 0
    total_would_push_versions: int = 0
    collection_errors: dict[str, list[str]] = field(default_factory=dict)
    verify: VerifyReport | None = None
    collection_exceptions: dict[str, BaseException] = field(default_factory=dict)
    landed_collections: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON data of ``portolan push`` for every collection."""
        return {
            "total_collections": self.total_collections,
            "successful_collections": self.successful_collections,
            "failed_collections": self.failed_collections,
            "landed_collections": self.landed_collections,
            "total_files_uploaded": self.total_files_uploaded,
            "total_versions_pushed": self.total_versions_pushed,
            "dry_run": self.dry_run,
            "total_would_push_files": self.total_would_push_files,
            "total_would_push_versions": self.total_would_push_versions,
            "collection_errors": self.collection_errors,
            **verify_data(self.verify),
        }


def discover_collections(catalog_root: Path, *, report: Report | None = None) -> list[str]:
    """Recursively discover all collections by finding directories with versions.json."""
    if not catalog_root.exists():
        raise ValueError(f"Catalog root does not exist: {catalog_root}")

    # Validate this is actually a catalog (has sentinel file)
    portolan_dir = catalog_root / ".portolan"
    config_yaml = portolan_dir / "config.yaml"
    if not config_yaml.exists():
        raise ValueError(f"Not a portolan catalog (missing .portolan/config.yaml): {catalog_root}")

    collections: list[str] = []
    visited_paths: set[Path] = set()

    # Use rglob to find all versions.json files recursively
    # Wrap in try/except to handle permission errors gracefully
    try:
        versions_files = list(catalog_root.rglob("versions.json"))
    except PermissionError as e:
        tell(report, "warn", f"Permission denied during catalog scan: {e}")
        versions_files = []

    for versions_file in versions_files:
        # Get the collection directory (parent of versions.json)
        collection_dir = versions_file.parent

        # Get path relative to catalog root for checking
        rel_path = collection_dir.relative_to(catalog_root)

        # Skip versions.json at catalog root (not a valid collection location)
        if not rel_path.parts:
            continue

        # Skip hidden directories (starting with '.') at any level in relative path
        # This includes .portolan, .git, .hidden, etc.
        if any(part.startswith(".") for part in rel_path.parts):
            continue

        # Resolve symlinks and detect cycles
        try:
            resolved = collection_dir.resolve()
        except OSError:
            # Cannot resolve (broken symlink or permission error)
            tell(report, "warn", f"Cannot resolve path {collection_dir}, skipping")
            continue

        # Skip if we've already seen this resolved path (symlink cycle)
        if resolved in visited_paths:
            tell(report, "warn", f"Symlink cycle detected at {collection_dir}, skipping")
            continue

        visited_paths.add(resolved)
        collections.append(rel_path.as_posix())

    return sorted(collections)


def _new_push_stats(verify: VerifyReport | None) -> dict[str, Any]:
    """The empty totals that ``_push_all_process_result`` adds each collection to."""
    return {
        "successful": 0,
        "failed": 0,
        "landed": 0,
        "total_files": 0,
        "total_versions": 0,
        "total_would_push_files": 0,
        "total_would_push_versions": 0,
        "metrics": UploadMetrics(),
        "errors": {},
        "exceptions": {},
        "verify": verify,
    }


def _push_all_process_result(
    coll: str,
    result: PushResult | None,
    err_msg: str | BaseException | None,
    current_completed: int,
    total: int,
    stats: dict[str, Any],
    *,
    report: Report | None = None,
) -> None:
    """Process result of a single collection push (helper for push_all_collections)."""
    if isinstance(err_msg, BaseException):
        stats.setdefault("exceptions", {})[coll] = err_msg
        err_msg = f"{type(err_msg).__name__}: {err_msg}"
    if err_msg:
        tell(report, "error", f"[{current_completed}/{total}] Failed {coll}: {err_msg}")
        stats["failed"] += 1
        stats["errors"][coll] = [err_msg]
    elif result and result.success:
        # A dry run reports the local upper-bound estimate as would-push stats.
        # The uploaded stats stay at 0, as in the single-collection path.
        if result.dry_run:
            v = result.would_push_versions
            f = result.would_push_files
            tell(
                report,
                "success",
                f"[{current_completed}/{total}] {coll}: "
                f"would push up to {v} version(s), {f} file(s)",
            )
            stats["total_would_push_files"] += f
            if result.errors:
                stats["errors"][coll] = result.errors
            stats["total_would_push_versions"] += v
        else:
            v = result.versions_pushed
            f = result.files_uploaded
            tell(
                report,
                "success",
                f"[{current_completed}/{total}] {coll}: {v} version(s), {f} file(s)",
            )
            stats["total_files"] += f
            stats["total_versions"] += v
        stats["successful"] += 1
        if result.metrics:
            stats["metrics"].merge(result.metrics)
        if result.verify is not None and stats["verify"] is not None:
            stats["verify"].merge(result.verify)
    elif result:
        errors_list = result.errors + result.conflicts
        tell(
            report,
            "error",
            f"[{current_completed}/{total}] Failed {coll}: {', '.join(errors_list)}",
        )
        stats["failed"] += 1
        stats["landed"] += result.landed
        if result.landed:
            stats["total_files"] += result.files_uploaded
            stats["total_versions"] += result.versions_pushed
        stats["errors"][coll] = errors_list
        # A push can fail after verify. Its counts still describe the store.
        if result.verify is not None and stats["verify"] is not None:
            stats["verify"].merge(result.verify)
    else:
        tell(report, "error", f"[{current_completed}/{total}] Failed {coll}: Unknown error")
        stats["failed"] += 1
        stats["errors"][coll] = ["Unknown error"]


def _discover_intermediate_catalog_files(
    catalog_root: Path,
    collections: list[str],
    *,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
) -> list[Path]:
    """Discover the files of each intermediate catalog for nested collections."""
    seen: set[str] = set()
    for collection in collections:
        seen.update(intermediate_catalog_ids(collection))

    ctx = _ExcludeContext(
        exclude_patterns=_get_effective_exclude_patterns(catalog_root, None),
        versioned_asset_paths=asset_paths or set(),
        collection=None,
    )

    files: list[Path] = []
    for sub in sorted(seen):
        sub_dir = catalog_root / sub
        # _should_exclude_from_push skips these two names, because other phases
        # upload them at the root and collection levels. Here this phase does.
        for name in ("catalog.json",) if sub in collections else ("catalog.json", "README.md"):
            path = sub_dir / name
            if path.exists() and (
                name == "catalog.json"
                or path.relative_to(catalog_root).as_posix() not in ctx.versioned_asset_paths
            ):
                files.append(path)
        if not sub_dir.is_dir() or sub_dir.is_symlink():
            continue
        listed = [
            item
            for item in sorted(sub_dir.iterdir(), key=lambda p: p.name)
            if not item.is_symlink()
            and item.is_file()
            and not _should_exclude_from_push(item, catalog_root, ctx)
        ]
        if (sub_dir / "versions.json").is_file():
            # The push of that collection uploads the files that its collection.json names.
            own = published_tree(catalog_root, [f"{sub}/collection.json"])
            named = published_tree(catalog_root, [f"{sub}/catalog.json"]) - own
            files += [f for f in listed if f.relative_to(catalog_root).as_posix() in named]
            continue
        files.extend(_named_only(catalog_root, listed, [f"{sub}/catalog.json"], report=report))
    return files


def _root_upload_skip_reason(
    catalog_root: Path, catalog_json: Path, stats: dict[str, Any]
) -> str | None:
    """Return why the root-file upload must not run, or None to run it."""
    # A landed collection is live remotely, so the root must link it.
    if stats["failed"] > stats["landed"]:
        return "Skipping root file upload because some collections failed"
    if stats["successful"] + stats["landed"] == 0:
        return "Skipping root file upload because no collections were pushed"
    if not catalog_json.exists():
        # Without the root catalog.json, no child link reaches the intermediate
        # catalogs, so they are skipped too.
        return f"catalog.json not found at {catalog_root} - remote catalog may be incomplete"
    return None


def _report_root_upload_dry_run(
    catalog_root: Path,
    root_metadata: list[Path],
    intermediate_files: list[Path],
    *,
    report: Report | None = None,
    asset_paths: Container[str] | None = None,
) -> None:
    """Print the root files a real run would upload."""
    if (catalog_root / "README.md").exists() and (
        asset_paths is None or "README.md" not in asset_paths
    ):
        tell(report, "info", "[DRY RUN] Would upload README.md")
    if root_metadata:
        tell(report, "info", f"[DRY RUN] Would sync {len(root_metadata)} root metadata file(s)")
        for f in root_metadata:
            tell(report, "detail", f" {f.relative_to(catalog_root).as_posix()}")
    tell(report, "info", "[DRY RUN] Would upload catalog.json")
    if intermediate_files:
        tell(
            report,
            "info",
            f"[DRY RUN] Would upload {len(intermediate_files)} intermediate catalog file(s)",
        )
        for f in intermediate_files:
            tell(report, "detail", f" {f.relative_to(catalog_root).as_posix()}")
    if (catalog_root / "versions.json").exists():
        tell(report, "info", "[DRY RUN] Would upload versions.json")


# The files of the catalog root that the root upload writes by name.
_ROOT_FILES = ("README.md", "catalog.json", "versions.json")


@dataclass
class _RootFiles:
    """The files above the collections, compared with the remote before the first upload."""

    store: ObjectStore
    prefix: str
    metadata: list[Path]
    intermediate: list[Path]
    found: _Comparison


async def _compare_root_files(
    catalog_root: Path,
    destination: str,
    profile: str | None,
    region: str | None,
    collections: list[str],
    *,
    concurrency: int | None,
    force: bool,
    report: Report | None,
    asset_paths: Container[str] | None = None,
    ownership: _PushOwnership | None = None,
    verify: bool = False,
) -> _RootFiles:
    """Compare the files above the collections, and raise when any document changed on both sides."""
    store, prefix = setup_store(destination, profile=profile, region=region, report=report)
    if ownership is not None:
        await ownership.read_remote(
            store,
            prefix,
            concurrency or get_default_concurrency(),
            destination,
            force=force,
            root=catalog_root,
            report=report,
            verify=verify,
        )
        asset_paths = ownership.protected(ownership.replacing)
        for collection in collections:
            await _verify_missing_documents(
                store, prefix, catalog_root, collection, asset_paths, destination
            )
    elif asset_paths is None:
        asset_paths = _catalog_manifest_paths(catalog_root)
    metadata = _discover_catalog_files(
        catalog_root, include_catalog_root=True, report=report, asset_paths=asset_paths
    )
    # These upload after the root catalog.json, before versions.json.
    intermediate = _discover_intermediate_catalog_files(
        catalog_root, collections, report=report, asset_paths=asset_paths
    )
    present = [
        path
        for name in _ROOT_FILES
        if (path := catalog_root / name).exists()
        and (name != "README.md" or name not in asset_paths)
    ]

    for path in [*present, *intermediate]:
        rel = path.relative_to(catalog_root).as_posix()
        if path.name.casefold() in STRUCTURAL_FILE_TYPES and rel in asset_paths:
            raise PushConflictError(f"Manifest asset is a required structural document: {rel}")

    async def compare(files: list[Path]) -> _Comparison:
        return await _compare_files(
            store,
            catalog_root,
            prefix,
            files,
            destination=destination,
            concurrency=concurrency or get_default_concurrency(),
            force=force,
            asset_paths=asset_paths,
        )

    found = await compare([*present, *metadata, *intermediate])
    if not force:
        below: list[Path] = []
        for collection in collections:
            # A collection without a readable document fails in its own push.
            with contextlib.suppress(OSError, ValueError):
                below += _discover_catalog_files(
                    catalog_root, collection, report=report, asset_paths=asset_paths
                )
                for group in _discover_stac_files(
                    catalog_root, collection, asset_paths=asset_paths
                ).values():
                    below += group

        def edited(path: Path) -> bool:
            """A document that equals the record is no conflict, so it needs no request."""
            rel = path.relative_to(catalog_root).as_posix()
            try:
                content = _published_bytes(catalog_root, destination, path)
            except UnpublishedPathError:
                return False
            digest, seen = document_digest(rel, content), found.record.get(rel)
            return seen is not None and seen != digest

        first = await compare([path for path in below if edited(path)])
        for collection in collections:
            if any(rel.startswith(f"{collection}/") for rel in first.conflicts):
                # A version conflict needs other advice, so it comes first.
                remote, _ = await _fetch_remote_versions_async(store, prefix, collection)
                _refuse_other_versions(_read_local_versions(catalog_root, collection), remote)
        found.conflicts += first.conflicts
        found.behind += first.behind
    found.check(report)
    await _verify_catalog_children(
        store,
        prefix,
        catalog_root,
        [*present, *intermediate],
        collections,
        found,
        asset_paths,
        destination,
    )
    return _RootFiles(store, prefix, metadata, intermediate, found)


async def _compare_before_push(*args: Any, **options: Any) -> _RootFiles | None:
    """Return the comparison of the root files, or None when the root upload must repeat it."""
    try:
        return await _compare_root_files(*args, **options)
    except (PushConflictError, LinkOutsideCatalogError):
        raise
    except Exception:
        # The root upload fails in the same way, and it reports the error.
        return None


async def _upload_root_files(
    root: _RootFiles,
    catalog_root: Path,
    stats: dict[str, Any],
    *,
    force: bool = False,
    report: Report | None = None,
) -> None:
    """Upload the stale root files in manifest-last order."""
    store, prefix, found = root.store, root.prefix, root.found
    stale = found.stale
    root_metadata = [path for path in root.metadata if path in stale]
    intermediate_files = [path for path in root.intermediate if path in stale]
    found.begin(catalog_root, report)
    uploaded: set[str] = set()

    async def put(path: Path) -> None:
        # The key is the catalog-relative path, not the basename. `_assets/brand.png`
        # must land under `_assets/` for the catalog's rel="icon" href to resolve.
        await _put_file(
            store,
            _target_key(catalog_root, prefix, path),
            _source_path(catalog_root, path).read_bytes(),
            found,
        )
        uploaded.add(path.relative_to(catalog_root).as_posix())
        stats["total_files"] += 1

    root_readme = catalog_root / "README.md"
    if root_readme in stale:
        await put(root_readme)
        tell(report, "success", "Uploaded README.md")

    for meta_file in root_metadata:
        await put(meta_file)
        tell(report, "detail", f" Synced {meta_file.relative_to(catalog_root).as_posix()}")
    if root_metadata:
        tell(report, "info", f"Synced {len(root_metadata)} root metadata file(s)")

    root_catalog = catalog_root / "catalog.json"
    if root_catalog in stale:
        await put(root_catalog)
        tell(report, "success", "Uploaded catalog.json")

    for inter_file in intermediate_files:
        await put(inter_file)
        tell(report, "detail", f" Uploaded {inter_file.relative_to(catalog_root).as_posix()}")
    if intermediate_files:
        tell(report, "info", f"Uploaded {len(intermediate_files)} intermediate catalog file(s)")

    root_versions = catalog_root / "versions.json"
    if root_versions in stale:
        key = _target_key(catalog_root, prefix, root_versions)
        content = _source_path(catalog_root, root_versions).read_bytes()
        if not force:
            with contextlib.suppress(FileNotFoundError):
                content = merge_root_index(content, await _read_object(store, key))
        await _put_manifest(store, key, content, found.etags.get(key), force=force)
        tell(report, "success", "Uploaded versions.json")
        stats["total_files"] += 1
    found.finish(uploaded)


async def _key_exists(store: ObjectStore, key: str) -> bool:
    """Return True if the remote key exists."""
    try:
        await obs.head_async(store, key)
    except Exception as e:
        if isinstance(e, FileNotFoundError) or _is_not_found(e):
            return False
        raise
    return True


async def _remote_etag(store: ObjectStore, key: str) -> str | None:
    """Return the ETag of a remote key, or None if the key does not exist."""
    try:
        meta = await obs.head_async(store, key)
    except Exception as e:
        if isinstance(e, FileNotFoundError) or _is_not_found(e):
            return None
        raise
    return etag_of(meta)


async def _push_all_upload_root_files(
    catalog_root: Path,
    destination: str,
    profile: str | None,
    region: str | None,
    dry_run: bool,
    stats: dict[str, Any],
    collections: list[str] | None = None,
    root: _RootFiles | None = None,
    *,
    concurrency: int | None = None,
    force: bool = False,
    report: Report | None = None,
    ownership: _PushOwnership | None = None,
) -> bool:
    """Upload root-level files after all collections."""
    catalog_json = catalog_root / "catalog.json"
    asset_paths = ownership.local_paths if ownership is not None else None

    skip_reason = _root_upload_skip_reason(catalog_root, catalog_json, stats)
    if skip_reason is not None:
        tell(report, "warn", skip_reason)
        return True

    if dry_run:
        _preflight_catalog_paths(
            catalog_root, collections or [], asset_paths or set(), validate_assets=True
        )
        root_metadata = _discover_catalog_files(
            catalog_root, include_catalog_root=True, report=report, asset_paths=asset_paths
        )
        intermediate_files = _discover_intermediate_catalog_files(
            catalog_root, collections or [], report=report, asset_paths=asset_paths
        )
        _report_root_upload_dry_run(
            catalog_root, root_metadata, intermediate_files, report=report, asset_paths=asset_paths
        )
        return True

    try:
        root = root or await _compare_root_files(
            catalog_root,
            destination,
            profile,
            region,
            collections or [],
            concurrency=concurrency,
            force=force,
            report=report,
            asset_paths=asset_paths,
            ownership=ownership,
        )
        await _upload_root_files(root, catalog_root, stats, force=force, report=report)
        return True
    except Exception as e:
        tell(report, "error", f"Failed to upload root files: {e}")
        stats["errors"]["root_files"] = [safe_remote_message(destination, str(e))]
        stats.setdefault("exceptions", {})["root_files"] = safe_remote_exception(destination, e)
        return False


def _refuse_open_conflicts(catalog_root: Path) -> None:
    """Raise while a pull waits for the user to merge a remote copy."""
    if conflicts := open_conflicts(catalog_root):
        raise PushConflictError(
            "These files changed here and on the remote, and the remote copies are not merged: "
            f"{list_conflicts(conflicts)}. Merge each remote copy into the local file, and delete "
            "the remote copy. Then push again. --force uploads your files without a merge"
        )


def _refuse_drift(catalog_root: Path, collections: list[str], state: RunState) -> None:
    """Raise when any collection holds a drifted asset. An unreadable one fails in its own push."""
    drifted: list[str] = []
    for collection in collections:
        with contextlib.suppress(OSError, ValueError):
            drifted += _drifted_assets(catalog_root, collection, state)
    if drifted:
        raise PushDriftError(drifted, recording_commands(drifted, state))


def _preflight_catalog_paths(
    catalog_root: Path,
    collections: list[str],
    asset_paths: Container[str],
    *,
    validate_assets: bool,
) -> None:
    _source_path(catalog_root, catalog_root / "versions.json", required=True)
    if "versions.json" in asset_paths:
        raise PushConflictError("Manifest asset is a required structural document: versions.json")
    ancestors = {
        "",
        *(
            ancestor
            for collection in collections
            for ancestor in intermediate_catalog_ids(collection)
        ),
    }
    patterns = _get_effective_exclude_patterns(catalog_root)
    for ancestor in ancestors:
        path = catalog_root / ancestor / "catalog.json"
        _local_required_document(
            catalog_root, path, "Catalog", asset_paths, patterns, validate_assets=validate_assets
        )


def _preflight_required_paths(
    catalog_root: Path,
    collections: list[str],
    asset_paths: Container[str],
    *,
    validate_assets: bool,
) -> None:
    _preflight_catalog_paths(
        catalog_root, collections, asset_paths, validate_assets=validate_assets
    )
    for collection in collections:
        with contextlib.suppress(FileNotFoundError):
            _discover_stac_files(
                catalog_root, collection, asset_paths=asset_paths, validate_assets=validate_assets
            )


@safe_remote_async("destination")
async def push_all_collections_async(  # noqa: C901, PLR0912, PLR0913, PLR0914, PLR0915 - one ordered transport sequence
    catalog_root: Path,
    destination: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    profile: str | None = None,
    region: str | None = None,
    concurrency: int | None = None,
    file_concurrency: int | None = None,
    chunk_concurrency: int | None = None,
    adaptive: bool = True,
    verify: bool = False,
    verbose: bool = False,
    report: Report | None = None,
) -> PushAllResult:
    """Push all collections in a catalog to cloud storage asynchronously."""
    from portolan_cli.version_ops import check_backend_supports_push

    if report is not None:
        report = safe_remote_report(destination, report)
    blocked = check_backend_supports_push(catalog_root)
    if blocked is not None:
        raise NotImplementedError(blocked.message)
    collections = discover_collections(catalog_root, report=report)
    total = len(collections)

    if total == 0:
        tell(report, "warn", "No initialized collections found in catalog")
        tell(report, "warn", "Collections need a versions.json file to be pushable")
        return PushAllResult(
            success=True,
            total_collections=0,
            successful_collections=0,
            failed_collections=0,
            total_files_uploaded=0,
            total_versions_pushed=0,
            dry_run=dry_run,
        )

    tell(report, "info", f"Found {total} collection(s) to push")
    _run_notices.set(set())

    if not force:
        _refuse_open_conflicts(catalog_root)

    ownership = _PushOwnership.read_local(catalog_root)
    ownership.selected.update(collections)
    ownership.validate_empty_publications(catalog_root, collections)
    asset_paths = ownership.protected()
    _preflight_required_paths(catalog_root, collections, asset_paths, validate_assets=False)
    # One drifted asset refuses the whole push, before any collection uploads.
    # A dry run reports the drift of each collection beside its plan.
    state = RunState.open(catalog_root)
    if not dry_run:
        _refuse_drift(catalog_root, collections, state)
        _preflight_required_paths(catalog_root, collections, asset_paths, validate_assets=True)

    # One comparison before any upload serves the refusal and the root upload.
    root = None
    if not dry_run and (catalog_root / "catalog.json").exists():
        root = await _compare_before_push(
            catalog_root,
            destination,
            profile,
            region,
            collections,
            concurrency=file_concurrency,
            force=force,
            asset_paths=asset_paths,
            ownership=ownership,
            report=report,
            verify=verify,
        )

    # A dry run sends no HEAD, so it has no verify counts.
    stats = _new_push_stats(VerifyReport() if verify and not dry_run else None)

    max_concurrent = (
        concurrency if concurrency is not None else min(total, get_default_concurrency())
    )
    max_concurrent = min(max_concurrent, total)

    tell(report, "info", f"Using concurrency: {max_concurrent}")

    # Semaphore for collection-level concurrency control
    semaphore = asyncio.Semaphore(max_concurrent)
    stopped = False

    async def push_one(collection: str) -> tuple[str, PushResult | None, Exception | None]:
        """Push a single collection with semaphore control."""
        async with semaphore:
            if stopped:
                return collection, None, PushConflictError("Push interrupted")
            try:
                result = await push_async(
                    catalog_root=catalog_root,
                    collection=collection,
                    destination=destination,
                    force=force,
                    dry_run=dry_run,
                    profile=profile,
                    region=region,
                    concurrency=file_concurrency,  # Pass file-level concurrency
                    chunk_concurrency=chunk_concurrency,  # Pass chunk-level concurrency
                    adaptive=adaptive,  # Pass adaptive slow-start flag
                    include_catalog=False,  # Uploaded once at end by _push_all_upload_root_files
                    verify=verify,
                    verbose=verbose,
                    report=report,
                    state=state,
                    ownership=ownership,
                )
                return (collection, result, None)
            except Exception as e:
                return (collection, None, e)

    # Run all collection pushes concurrently
    tasks = asyncio.gather(*(push_one(coll) for coll in collections), return_exceptions=True)
    coordinated = ownership.coordinated
    shielded = bool(coordinated.members) or (not dry_run and not ownership.discovered)
    try:
        results = await asyncio.shield(tasks) if shielded else await tasks
    except BaseException:
        if shielded:
            stopped = True
            results = await drain_task(tasks)
            await drain_task(
                asyncio.create_task(
                    coordinated.finish(results, destination, ownership.remote, report, aborted=True)
                )
            )
        raise
    cleanup = asyncio.create_task(
        coordinated.finish(results, destination, ownership.remote, report)
    )
    try:
        cleanup_errors = await asyncio.shield(cleanup)
    except asyncio.CancelledError:
        await drain_task(cleanup)
        raise

    # Process results
    for i, result in enumerate(results):
        if isinstance(result, BaseException):
            coll = collections[i]
            tell(
                report,
                "error",
                safe_remote_message(destination, f"[{i + 1}/{total}] Failed {coll}: {result}"),
            )
            stats["failed"] += 1
            stats["errors"][coll] = [safe_remote_message(destination, str(result))]
            stats["exceptions"][coll] = result
        elif isinstance(result, tuple):
            coll, push_result, err_msg = result
            _push_all_process_result(coll, push_result, err_msg, i + 1, total, stats, report=report)
    for collection, problems in cleanup_errors.items():
        if collection in stats["errors"]:
            errors = stats["errors"][collection]
            errors.extend(problem for problem in problems if problem not in errors)

    catalog_ok = await _push_all_upload_root_files(
        catalog_root,
        destination,
        profile,
        region,
        dry_run,
        stats,
        collections,
        root,
        concurrency=file_concurrency,
        force=force,
        ownership=ownership,
        report=report,
    )

    overall_success = stats["failed"] == 0 and catalog_ok
    tell(report, "info", f"\n{'=' * 60}")
    if overall_success:
        if dry_run:
            wv = stats["total_would_push_versions"]
            wf = stats["total_would_push_files"]
            msg = f"[DRY RUN] Would push {stats['successful']} collection(s), "
            msg += f"{wv} version(s), {wf} file(s)"
        else:
            msg = f"Pushed {stats['successful']} collection(s), "
            msg += f"{stats['total_versions']} version(s), {stats['total_files']} file(s)"
            if stats["metrics"].total_bytes > 0:
                size = format_file_size(stats["metrics"].total_bytes)
                speed = format_speed(stats["metrics"].average_speed)
                msg += f" ({size}, avg {speed})"
        tell(report, "success", msg)
    else:
        tell(
            report,
            "warn",
            f"Completed with errors: {stats['successful']} succeeded, {stats['failed']} failed",
        )
        for coll_name, errs in stats["errors"].items():
            tell(report, "warn", f" {coll_name}: {', '.join(errs)}")

    return PushAllResult(
        success=overall_success,
        total_collections=total,
        successful_collections=stats["successful"],
        failed_collections=stats["failed"],
        total_files_uploaded=stats["total_files"],
        total_versions_pushed=stats["total_versions"],
        dry_run=dry_run,
        total_would_push_files=stats["total_would_push_files"],
        total_would_push_versions=stats["total_would_push_versions"],
        collection_errors=stats["errors"],
        verify=stats["verify"],
        collection_exceptions=stats["exceptions"],
        landed_collections=stats["landed"],
    )


def push_all_collections(  # noqa: PLR0913 - each transport option is threaded through each layer
    catalog_root: Path,
    destination: str,
    *,
    force: bool = False,
    dry_run: bool = False,
    profile: str | None = None,
    region: str | None = None,
    workers: int | None = None,
    file_concurrency: int | None = None,
    chunk_concurrency: int | None = None,
    adaptive: bool = True,
    max_connections: int | None = None,
    verify: bool = False,
    verbose: bool = False,
    report: Report | None = None,
) -> PushAllResult:
    """Push all collections in a catalog to cloud storage (sync wrapper)."""
    from portolan_cli.async_utils import (
        adjust_concurrency_for_max_connections,
        get_default_chunk_concurrency,
        get_default_concurrency,
    )

    # Divide max_connections by the worker count, or 4 workers with 32 each open 128.
    effective_file_conc = file_concurrency or get_default_concurrency()
    effective_chunk_conc = chunk_concurrency or get_default_chunk_concurrency()

    if max_connections is not None:
        # workers=None auto-detects, so estimate with the default concurrency.
        effective_workers = workers if workers is not None else get_default_concurrency()
        effective_workers = max(1, effective_workers)  # Ensure at least 1

        # Divide max_connections by workers to get per-collection budget
        per_collection_budget = max(1, max_connections // effective_workers)

        effective_file_conc, effective_chunk_conc = adjust_concurrency_for_max_connections(
            effective_file_conc, effective_chunk_conc, per_collection_budget
        )

    return asyncio.run(
        push_all_collections_async(
            catalog_root=catalog_root,
            destination=destination,
            force=force,
            dry_run=dry_run,
            profile=profile,
            region=region,
            concurrency=workers,
            file_concurrency=effective_file_conc,
            chunk_concurrency=effective_chunk_conc,
            adaptive=adaptive,
            verbose=verbose,
            report=report,
            verify=verify,
        )
    )


def effective_push_concurrency(
    concurrency: int, chunk_concurrency: int, max_connections: int | None
) -> tuple[int, int]:
    """Apply the ``max_connections`` cap to the push concurrency."""
    from portolan_cli.async_utils import adjust_concurrency_for_max_connections

    if max_connections is None:
        return concurrency, chunk_concurrency
    return adjust_concurrency_for_max_connections(concurrency, chunk_concurrency, max_connections)


def run_push(  # noqa: PLR0913 - each transport option is threaded through each layer
    catalog_root: Path,
    destination: str,
    *,
    collection: str | None = None,
    force: bool = False,
    dry_run: bool = False,
    profile: str | None = None,
    region: str | None = None,
    workers: int | None = None,
    concurrency: int = 8,
    chunk_concurrency: int = 4,
    max_connections: int | None = None,
    adaptive: bool = True,
    verify: bool = False,
    verbose: bool = False,
    report: Report | None = None,
    # The library draws the bar only when the caller asks. Moving the
    # renderer to the CLI is a follow-up.
    show_progress: bool = False,
) -> PushResult | PushAllResult:
    """Run ``portolan push``: push one collection, or every collection."""
    from portolan_cli.version_ops import check_backend_supports_push

    # Another backend has no file manifest to publish, so refuse before any write.
    # A dry run writes nothing, so it skips the check.
    if not dry_run:
        blocked = check_backend_supports_push(catalog_root, collection)
        if blocked is not None:
            raise NotImplementedError(blocked.message)
    file_conc, chunk_conc = effective_push_concurrency(
        concurrency, chunk_concurrency, max_connections
    )
    if collection is None:
        return push_all_collections(
            catalog_root=catalog_root,
            destination=destination,
            force=force,
            dry_run=dry_run,
            profile=profile,
            region=region,
            workers=workers,
            file_concurrency=file_conc,
            chunk_concurrency=chunk_conc,
            max_connections=max_connections,
            adaptive=adaptive,
            verify=verify,
            verbose=verbose,
            report=report,
        )
    # max_connections already applies through file_conc and chunk_conc.
    return asyncio.run(
        push_async(
            catalog_root=catalog_root,
            collection=collection,
            destination=destination,
            force=force,
            dry_run=dry_run,
            profile=profile,
            region=region,
            concurrency=file_conc,
            chunk_concurrency=chunk_conc,
            adaptive=adaptive,
            verify=verify,
            show_progress=show_progress,
            verbose=verbose,
            report=report,
        )
    )
