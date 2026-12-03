"""Push module - sync local catalog changes to cloud object storage.

This module provides the push functionality for Portolan catalogs:
- Read local versions.json
- Fetch remote versions.json (with etag for optimistic locking)
- Diff: find local-only, remote-only, and common versions
- Detect conflicts (remote-only versions indicate divergence)
- Upload changed assets (manifest-last: assets first, then versions.json)
- Use etag-based optimistic locking for atomic updates

Design Principles:
- Manifest-last atomicity: Upload assets first, then versions.json last
- Optimistic locking: Use etag to detect concurrent modifications
- Explicit conflict handling: Fail on conflicts unless --force

Output:
- Push prints nothing (#1005). Each function that sends a message takes a
  ``report`` callback (``portolan_cli.sync.report``). Without one, the
  messages go to the log. ``run_push`` is the entry point of the ``push``
  command, and it returns a result with ``to_dict()``.
"""

from __future__ import annotations

import asyncio
import contextvars
import fnmatch  # Module-level import for performance (used in hot path)
import json
import posixpath
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import obstore as obs
from obstore.exceptions import AlreadyExistsError, PreconditionError

from portolan_cli.async_utils import (
    AsyncIOExecutor,
    AsyncProgressReporter,
    CircuitBreakerError,
    get_default_concurrency,
)
from portolan_cli.catalog import intermediate_catalog_ids
from portolan_cli.derived_assets import is_optional_derivative
from portolan_cli.logo import LOGO_ASSETS_DIRNAME
from portolan_cli.sync.report import Report, tell
from portolan_cli.sync.upload import (
    ObjectStore,
    copy_object_async,
    put_object,
    put_object_async,
    setup_store,
)
from portolan_core.checksums import compute_checksum
from portolan_core.constants import LEGACY_GLOB_FIELD
from portolan_core.errors import PushVerifyError
from portolan_core.stac_links import published_tree
from portolan_core.trace import count, span, submit

if TYPE_CHECKING:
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
    """Get default number of workers for parallel operations.

    This is a backward-compatible wrapper around get_default_concurrency().
    New code should use get_default_concurrency() from async_utils instead.

    Returns:
        Default number of workers (same as concurrency default).
    """
    return get_default_concurrency()


# =============================================================================
# Exceptions
# =============================================================================


class PushConflictError(Exception):
    """Raised when push detects conflict with remote state.

    This occurs when:
    - Remote has versions not present locally (remote diverged)
    - Remote versions.json changed during push (etag mismatch)
    """


# =============================================================================
# Data Classes
# =============================================================================


@dataclass
class VerifyReport:
    """Counts from ``push --verify`` (Issue #966).

    Attributes:
        checked: Number of skipped assets that got a HEAD request.
        mismatched: Number of those objects that were missing or had another
            size, whether or not their repair completed.
    """

    checked: int = 0
    mismatched: int = 0

    def merge(self, other: VerifyReport) -> None:
        """Add the counts of another report to this one."""
        self.checked += other.checked
        self.mismatched += other.mismatched


def verify_data(verify: VerifyReport | None) -> dict[str, Any]:
    """Return the ``verify`` field of the push JSON data, or no field without a verify."""
    if verify is None:
        return {}
    return {"verify": {"checked": verify.checked, "mismatched": verify.mismatched}}


@dataclass
class PushResult:
    """Result of a push operation.

    Attributes:
        success: True if push completed without errors or conflicts.
        files_uploaded: Number of asset files uploaded.
        versions_pushed: Number of new versions pushed (from versions.json).
        conflicts: List of conflict descriptions.
        errors: List of error messages (fatal errors that caused push to fail).
        metadata_errors: List of metadata upload errors (non-fatal, push continues).
            These indicate partial sync - metadata files failed but assets succeeded.
        dry_run: True if this was a dry-run operation (no network calls made).
        would_push_versions: In dry-run mode, max versions that would be pushed
            (upper bound; actual count depends on remote state).
        would_push_files: In dry-run mode, max asset files that would be uploaded
            (upper bound; actual count depends on remote state).
        metrics: Upload performance metrics (bytes, duration, speed).
        verify: Counts from ``--verify``. None when push did not verify.
        landed: True when the remote versions.json names this push. A push
            that leaves a backup behind fails but has landed.
    """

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
        """Return the JSON data of ``portolan push --collection``.

        A failed push reports its errors in the envelope ``errors``, so its
        data holds only the ``--verify`` counts. A failed push that landed
        also holds ``landed`` and its counts, because its version is live.
        """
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
    """Result of diffing local vs remote versions for push operations.

    Attributes:
        local_only: Versions that exist only locally (to be pushed).
        remote_only: Versions that exist only remotely (conflict!).
        common: Versions that exist in both local and remote.
    """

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
    """Tracks upload performance metrics for summary display.

    Thread-safe accumulator for upload statistics.

    Attributes:
        total_bytes: Sum of all uploaded file sizes.
        total_duration: Sum of individual task durations (for per-file stats only).
        file_count: Number of files uploaded.
        elapsed_seconds: Wall-clock time for the batch (used for average_speed).
    """

    total_bytes: int = 0
    total_duration: float = 0.0
    file_count: int = 0
    elapsed_seconds: float = 0.0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_elapsed(self, elapsed: float) -> None:
        """Record wall-clock elapsed time directly (thread-safe).

        Args:
            elapsed: Elapsed wall-clock time in seconds.
        """
        with self._lock:
            self.elapsed_seconds += elapsed

    def record(self, size_bytes: int, duration_seconds: float) -> None:
        """Record metrics for a single upload (thread-safe).

        Note: duration_seconds is per-file timing, not used for average_speed
        when elapsed_seconds is available (parallel uploads overlap).
        """
        with self._lock:
            self.total_bytes += size_bytes
            self.total_duration += duration_seconds
            self.file_count += 1

    @property
    def average_speed(self) -> float:
        """Average upload speed in bytes per second.

        Uses wall-clock elapsed_seconds when available (correct for parallel uploads),
        falls back to total_duration only if elapsed_seconds is not set.
        """
        # Prefer wall-clock time for accurate speed calculation
        if self.elapsed_seconds > 0:
            return self.total_bytes / self.elapsed_seconds
        # Fallback to total_duration (sum of individual task times)
        if self.total_duration == 0:
            return 0.0
        return self.total_bytes / self.total_duration

    def to_attrs(self) -> dict[str, float | int]:
        """Return the metrics as span attributes for ``push.assets`` (issue #991)."""
        with self._lock:
            return {
                "files": self.file_count,
                "bytes": self.total_bytes,
                "elapsed_seconds": round(self.elapsed_seconds, 6),
                "upload_seconds_sum": round(self.total_duration, 6),
                "mb_per_s": round(self.average_speed / (1024 * 1024), 3),
            }

    def merge(self, other: UploadMetrics) -> None:
        """Merge metrics from another instance (thread-safe).

        Used to aggregate metrics across multiple collections.
        """
        with self._lock:
            self.elapsed_seconds += other.elapsed_seconds
            self.total_bytes += other.total_bytes
            self.total_duration += other.total_duration
            self.file_count += other.file_count


# =============================================================================
# Formatting Utilities
# =============================================================================


def format_file_size(size_bytes: int) -> str:
    """Format file size in human-readable form.

    Args:
        size_bytes: Size in bytes.

    Returns:
        Human-readable size string (e.g., "54.2 MB").
    """
    if size_bytes < _KIB:
        return f"{size_bytes} B"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    if size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MB"
    return f"{size_bytes / (1024 * 1024 * 1024):.1f} GB"


def format_speed(bytes_per_second: float) -> str:
    """Format upload speed in human-readable form.

    Uses binary units (KiB, MiB, GiB) which are standard for network transfer rates.

    Args:
        bytes_per_second: Speed in bytes per second.

    Returns:
        Human-readable speed string (e.g., "10.5 MiB/s").
    """
    if bytes_per_second < _KIB:
        return f"{int(bytes_per_second)} B/s"
    if bytes_per_second < 1024 * 1024:
        return f"{bytes_per_second / 1024:.1f} KiB/s"
    if bytes_per_second < 1024 * 1024 * 1024:
        return f"{bytes_per_second / (1024 * 1024):.1f} MiB/s"
    return f"{bytes_per_second / (1024 * 1024 * 1024):.1f} GiB/s"


# =============================================================================
# Glob Asset Transformation (Issue #351)
# =============================================================================


def _transform_collection_glob_assets(
    content: bytes,
    destination: str,
    collection_path: str,
) -> bytes:
    """Transform collection.json to populate the glob field for partitioned assets.

    Per Issue #351: Partitioned GeoParquet collections expose a glob pattern in
    collection-level assets. On push, we populate ``partition:glob`` with the
    full remote URL.

    The transition that emitted ``portolan:glob`` alongside it is over (issue
    #654): the STAC Partition Extension's field is the only one written, and a
    legacy copy found on an asset is dropped as the collection is pushed.

    Args:
        content: Original collection.json bytes.
        destination: The push destination URL with its scheme and bucket, such as
            "s3://bucket/catalog". The key prefix that setup_store returns has
            lost both, so a glob built from it lists nothing (#761).
        collection_path: Relative path to collection (e.g., "buildings").

    Returns:
        Transformed collection.json bytes with the glob field populated.
    """
    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        return content  # Return unchanged if not valid JSON

    assets = data.get("assets", {})
    modified = False

    for asset_data in assets.values():
        href = asset_data.get("href", "")
        # Check if this is a glob pattern (contains *)
        if "*" in href:
            # Build full remote glob URL
            # href is relative to collection.json (e.g., "./kdtree_cell=*/*.parquet")
            # We need to convert to absolute remote URL
            glob_pattern = href.lstrip("./")
            # Build URL preserving protocol separator
            base = destination.rstrip("/")
            remote_glob = f"{base}/{collection_path}/{glob_pattern}"

            # Always overwrite to keep the field in sync with the current remote
            if asset_data.get("partition:glob") != remote_glob:
                asset_data["partition:glob"] = remote_glob
                modified = True
            if LEGACY_GLOB_FIELD in asset_data:
                del asset_data[LEGACY_GLOB_FIELD]
                modified = True

    if modified:
        return json.dumps(data, indent=2).encode("utf-8")
    return content


# =============================================================================
# Version Diffing
# =============================================================================


def diff_version_lists(local_versions: list[str], remote_versions: list[str]) -> PushVersionDiff:
    """Compute diff between local and remote version string lists.

    This is a simple set-based diff for push operations, comparing version
    strings to determine what needs to be pushed.

    Note: pull.py has a separate diff_versions() that works with VersionsFile
    objects and computes files to download.

    Args:
        local_versions: List of version strings from local versions.json.
        remote_versions: List of version strings from remote versions.json.

    Returns:
        PushVersionDiff with local_only, remote_only, and common versions.
    """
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


# =============================================================================
# Local Versions Reading
# =============================================================================


def _read_local_versions(catalog_root: Path, collection: str) -> dict[str, Any]:
    """Read local versions.json for a collection.

    Args:
        catalog_root: Path to catalog root directory.
        collection: Collection identifier.

    Returns:
        Parsed versions.json data as dictionary.

    Raises:
        FileNotFoundError: If versions.json doesn't exist.
        ValueError: If versions.json is invalid JSON.
    """
    # versions.json at collection root
    versions_path = catalog_root / collection / "versions.json"

    if not versions_path.exists():
        raise FileNotFoundError(f"versions.json not found: {versions_path}")

    try:
        count("versions_json.reads")
        data: dict[str, Any] = json.loads(versions_path.read_text(encoding="utf-8"))
        return data
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON in versions.json: {e}") from e


# =============================================================================
# Remote Versions Fetching
# =============================================================================


def _parse_remote_versions(content_bytes: bytes, meta: Any) -> tuple[dict[str, Any], str | None]:
    """Parse a fetched remote versions.json and read its ETag.

    The ETag comes from the same get() result, which avoids a TOCTOU race.
    """
    etag = meta.get("e_tag") if meta else None
    count("versions_json.reads")
    versions_data: dict[str, Any] = json.loads(content_bytes)
    return versions_data, etag


def _is_not_found(e: Exception) -> bool:
    """Return True for a "not found" error. Cloud providers report it differently."""
    error_str = str(e).lower()
    error_type = type(e).__name__.lower()
    return any(
        x in error_str or x in error_type
        for x in ["notfound", "404", "nosuchkey", "does not exist"]
    )


# =============================================================================
# Asset Upload
# =============================================================================


def _current_snapshot(versions_data: dict[str, Any] | None) -> dict[str, Any] | None:
    """Return the current version entry of a versions.json document.

    The entry that ``current_version`` names is the current snapshot. When that
    field is missing or names no entry, the last entry in ``versions`` is used.

    Args:
        versions_data: Local or remote versions.json data, or None.

    Returns:
        The current version entry, or None when there is no data or no version.
    """
    if versions_data is None:
        return None

    versions: list[dict[str, Any]] = versions_data.get("versions", [])
    if not versions:
        return None

    current_name = versions_data.get("current_version")
    return next((v for v in versions if v.get("version") == current_name), versions[-1])


def _snapshot_entries(snapshot: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """Map each href in a version snapshot to its asset entry.

    This is the one per-href view of a snapshot. A malformed snapshot can
    record two entries for the same href. The last entry then wins.

    Args:
        snapshot: One versions.json entry, or None.

    Returns:
        A dict from href to asset entry. The dict is empty when ``snapshot``
        is None.
    """
    if snapshot is None:
        return {}

    entries: dict[str, dict[str, Any]] = {}
    for asset_name, asset_data in snapshot.get("assets", {}).items():
        entries[asset_data.get("href", asset_name)] = asset_data
    return entries


def _snapshot_hashes(snapshot: dict[str, Any] | None) -> dict[str, str | None]:
    """Map each href in a version snapshot to its sha256.

    Args:
        snapshot: One versions.json entry, or None.

    Returns:
        A dict from href to sha256. A malformed asset without a sha256 maps
        to None. The dict is empty when ``snapshot`` is None.
    """
    return {href: entry.get("sha256") for href, entry in _snapshot_entries(snapshot).items()}


def _matches_remote(local_sha256: str | None, remote_sha256: str | None) -> bool:
    """Return True when the remote current snapshot records the local bytes.

    Push skips the upload of an asset only when this is True. A missing local
    sha256 cannot prove a match.
    """
    return bool(local_sha256) and remote_sha256 == local_sha256


def _skipped_entries(
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None,
) -> dict[str, dict[str, Any]]:
    """Return the local current entries that the snapshot diff skips.

    This is the one skip rule. ``_get_assets_to_upload`` skips exactly these
    hrefs, and ``push --verify`` sends a HEAD for exactly these hrefs. Both
    read the per-href view of ``_snapshot_entries``, so they cannot drift.

    Args:
        versions_data: Local versions.json data.
        remote_versions_data: Remote versions.json data, or None.

    Returns:
        A dict from href to local asset entry, in local snapshot order.
    """
    remote_assets = _snapshot_hashes(_current_snapshot(remote_versions_data))
    return {
        href: entry
        for href, entry in _snapshot_entries(_current_snapshot(versions_data)).items()
        if _matches_remote(entry.get("sha256"), remote_assets.get(href))
    }


def _skipped_asset_sizes(
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None,
) -> dict[str, int | None]:
    """Map each href that the snapshot diff skips to its recorded size.

    The size comes from ``size_bytes`` in the local current snapshot. That
    snapshot describes the bytes that the store must hold after the push.

    Args:
        versions_data: Local versions.json data.
        remote_versions_data: Remote versions.json data, or None.

    Returns:
        A dict from href to size in bytes. The size is None when the snapshot
        records no integer ``size_bytes``.
    """
    sizes: dict[str, int | None] = {}
    for href, entry in _skipped_entries(versions_data, remote_versions_data).items():
        size = entry.get("size_bytes")
        sizes[href] = size if isinstance(size, int) else None
    return sizes


async def _verify_skipped_assets_async(
    store: ObjectStore,
    prefix: str,
    versions_data: dict[str, Any],
    remote_versions_data: dict[str, Any] | None,
    *,
    concurrency: int,
    report: Report | None = None,
) -> tuple[dict[str, str | None], VerifyReport]:
    """Find the skipped assets whose remote object disagrees with the manifest.

    The snapshot diff skips an asset from versions.json alone. A store can
    still hold other bytes at that key, for example after Issue #962. This
    function sends one HEAD for each skipped asset (Issue #966). An object
    disagrees when it is missing, or when its size differs from the
    ``size_bytes`` of the local current snapshot.

    A size check cannot see two different files of the same size. When the
    snapshot records no size, only a missing object is found.

    The HEAD requests run through ``AsyncIOExecutor`` with a fixed limit of
    ``concurrency``. The work is one dict lookup per asset.

    Args:
        store: Object store instance.
        prefix: Prefix in object storage.
        versions_data: Local versions.json data.
        remote_versions_data: Remote versions.json data, or None.
        concurrency: Maximum number of HEAD requests at the same time.
        report: Receives each line of the run, with its level.

    Returns:
        The flagged hrefs mapped to their HEAD ETags, and the report counts.
        A missing object maps to None, for a create-only repair.

    Raises:
        PushVerifyError: If a HEAD fails for a reason other than a missing
            object.
    """
    sizes = _skipped_asset_sizes(versions_data, remote_versions_data)
    if not sizes:
        return {}, VerifyReport()

    async def disagrees(href: str) -> tuple[bool, str | None]:
        key = f"{prefix}/{href}".lstrip("/")
        try:
            meta = await obs.head_async(store, key)
        except FileNotFoundError:
            return True, None
        expected = sizes[href]
        mismatched = expected is not None and meta["size"] != expected
        etag = meta.get("e_tag")
        if mismatched and not etag:
            raise PushVerifyError([f"{href}: cannot safely repair an object without an ETag"])
        return mismatched, etag

    executor = AsyncIOExecutor[tuple[bool, str | None]](
        concurrency=concurrency, circuit_breaker_threshold=5
    )
    try:
        results = await executor.execute(items=list(sizes), operation=disagrees)
    except CircuitBreakerError as e:
        raise PushVerifyError([f"too many failed HEAD requests: {e}"]) from e

    failures = [f"{r.item}: {r.error}" for r in results if r.error is not None]
    if failures:
        raise PushVerifyError(failures)

    mismatched = {r.item: r.result[1] for r in results if r.result and r.result[0]}
    counts = VerifyReport(checked=len(sizes), mismatched=len(mismatched))
    tell(
        report,
        "info",
        f"Verified {counts.checked} skipped asset(s) against the store, "
        f"{counts.mismatched} missing or with another size",
    )
    return mismatched, counts


def _resolve_local_asset(
    catalog_root: Path, href: str, version_str: str | None, *, report: Report | None = None
) -> Path | None:
    """Return the local file of an asset to upload, or None to skip it.

    A recorded asset that is absent from disk raises. One exception applies.
    An optional derivative only warns, and the caller skips it (Issue #735).

    Args:
        catalog_root: Path to catalog root.
        href: Catalog-root-relative asset href.
        version_str: Version that records the asset, for the messages.
        report: Receives each line of the run, with its level.

    Returns:
        The resolved absolute path, or None for an absent optional derivative.

    Raises:
        FileNotFoundError: If a ``data`` or ``source`` asset file is absent.
    """
    asset_path = catalog_root / href
    if asset_path.exists():
        return asset_path.resolve()
    # The spec calls four roles optional derivatives, namely `visual`,
    # `thumbnail`, `style` and `collection-mirror`. See portolan-spec
    # specs/portolan/core.md, sections Assets and Single-File Collections.
    # Portolan rebuilds each one from data the catalog still holds. An absent
    # one must not fail a sound push (Issue #735). Conformance gaps belong to
    # `portolan check`. Roles `data` and `source` stay a hard error, because
    # nothing can reconstruct them.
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
    """Get list of asset files that need to be uploaded.

    Compares the local current snapshot with the remote current snapshot by
    href and sha256. Only assets that are new or changed are included. This
    prevents re-uploading unchanged assets when adding a single file to a
    large catalog (Issue #329).

    Both sides use the current snapshot only (Issue #962). Asset hrefs carry no
    version segment, so every version writes the same object key. Only the
    remote current snapshot tells what each key holds now. After the push, the
    remote current version is the local current version, and the disk holds
    the bytes that the local current snapshot records. An older local version
    cannot have its own bytes uploaded, because they share the same key.

    A recorded asset that is absent from disk raises. One exception applies. An
    optional derivative only warns, and this function skips it (Issue #735). The
    asset role in the STAC metadata decides which is which. See
    ``derived_assets.is_optional_derivative``.

    Args:
        catalog_root: Path to catalog root.
        versions_data: Local versions.json data.
        remote_versions_data: Remote versions.json data for sha256 comparison.
            If None, every asset of the local current snapshot is uploaded
            (first push).
        reupload: Hrefs to upload although the snapshots match. These are
            the objects that ``push --verify`` found missing or with another
            size (Issue #966).
        report: Receives each line of the run, with its level.

    Returns:
        List of absolute paths to asset files that need to be uploaded.

    Raises:
        FileNotFoundError: If a referenced ``data`` or ``source`` asset file
            doesn't exist.
    """
    local_current = _current_snapshot(versions_data)
    version_str = local_current.get("version") if local_current else None
    has_remote = bool(_snapshot_entries(_current_snapshot(remote_versions_data)))
    # Skip the upload only if the remote current snapshot records the same
    # sha256 for the same href. A renamed file (same sha256, new href) still
    # uploads. ``push --verify`` checks the same set (Issue #966).
    skipped = _skipped_entries(versions_data, remote_versions_data)

    assets_to_upload: list[Path] = []
    skipped_count = 0

    for href in _snapshot_entries(local_current):
        if href in skipped and href not in reupload:
            skipped_count += 1
            continue
        asset_path = _resolve_local_asset(catalog_root, href, version_str, report=report)
        if asset_path is not None:
            assets_to_upload.append(asset_path)

    # Log diffing results for user feedback (Issue #329)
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
    """Return the local files of the hrefs that ``push --verify`` flagged.

    Only these assets upload in a repair without a new version (Issue #966).
    Each flagged href has the same sha256 in the local and the remote current
    snapshots. Check every selected local file against that hash before any
    upload. An unversioned edit fails the repair before any write. An absent
    optional derivative warns and is skipped, as in ``_get_assets_to_upload``.

    Args:
        catalog_root: Path to catalog root.
        versions_data: Local versions.json data.
        reupload: Hrefs that ``push --verify`` found wrong in the store.
        report: Receives each line of the run, with its level.

    Returns:
        List of absolute paths to upload, in local snapshot order.

    Raises:
        FileNotFoundError: If a flagged ``data`` or ``source`` asset file is
            absent.
        PushVerifyError: If a local file no longer matches its recorded checksum.
    """
    local_current = _current_snapshot(versions_data)
    version_str = local_current.get("version") if local_current else None
    paths: list[Path] = []
    for href, entry in _snapshot_entries(local_current).items():
        if href in reupload:
            asset_path = _resolve_local_asset(catalog_root, href, version_str, report=report)
            if asset_path is not None:
                if compute_checksum(asset_path) != entry.get("sha256"):
                    raise PushVerifyError([f"{href}: local checksum differs from the manifest"])
                paths.append(asset_path)
    return paths


def _repaired_count(prefix: str, reupload: frozenset[str], uploaded_keys: list[str]) -> int:
    """Count the flagged hrefs that push uploaded.

    A flagged optional derivative that is absent from disk does not upload.
    So it does not count as repaired.

    Args:
        prefix: Prefix in object storage.
        reupload: Hrefs that ``push --verify`` found wrong in the store.
        uploaded_keys: Object keys that the asset upload wrote.

    Returns:
        Number of flagged hrefs whose object key push wrote.
    """
    written = set(uploaded_keys)
    return sum(1 for href in reupload if f"{prefix}/{href}".lstrip("/") in written)


def _with_metrics(msg: str, metrics: UploadMetrics) -> str:
    """Append the upload size and speed to a summary line when push sent bytes."""
    if metrics.total_bytes > 0:
        msg += f" ({format_file_size(metrics.total_bytes)}, {format_speed(metrics.average_speed)})"
    return msg


# One push or push --all sends each of these notices once (#972). push --all
# sets a fresh set, and the collection tasks inherit it. A standalone push has
# no set and sends the notice the one time it occurs.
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
    """Return the size of each key that exists in the store before the upload.

    Rollback deletes only the keys that are absent here (#965). A key that
    exists can hold live data of the remote current version, so a failed push
    must not delete it. One LIST of ``list_prefix`` answers for the keys below
    it. A HEAD answers for each other key. A key that neither request can
    answer for counts as existing, with the size None, so rollback keeps it.
    That happens to a credential without s3:ListBucket: S3 refuses the LIST
    and answers 403, not 404, for a HEAD of a missing key. The push then warns
    once for the run (#972).
    """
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
) -> dict[str, str]:
    """Copy each key that the push will overwrite to a backup key.

    Asset hrefs carry no version segment, so a push overwrites the objects of
    the remote current version. After a failed push, each such key must hold
    the bytes that the remote versions.json describes again (#965). PR #968 by
    Youssef Harby designed this backup. Each push uses its own token. A key
    that the copy cannot read keeps the new bytes after a failed push.

    Args:
        store: Object store instance.
        sizes: The size of each key to back up, from ``_existing_keys``.
        prefix: Prefix in object storage. The backups go below it.
        concurrency: Maximum concurrent copies.
        report: Receives each line of the run, with its level.

    Returns:
        The backup key of each key that the copy reached.
    """
    base = f"{prefix}/.portolan/push-backup/{uuid.uuid4().hex}".lstrip("/")
    semaphore = asyncio.Semaphore(concurrency)
    stopped = False

    async def copy(key: str) -> str | None:
        async with semaphore:
            if stopped:
                return None
            try:
                await copy_object_async(store, key, f"{base}/{key}", sizes[key])
                return f"{base}/{key}"
            except Exception as e:
                if not (isinstance(e, FileNotFoundError) or _is_not_found(e)):
                    tell(
                        report,
                        "warn",
                        f"Cannot back up {key}, a failed push leaves its new bytes: {e}",
                    )
                return None

    keys = list(sizes)
    tasks = [asyncio.ensure_future(copy(k)) for k in keys]
    try:
        copies = await asyncio.gather(*tasks)
    except BaseException:
        # A cancellation or an interrupt here runs before the rollback of the
        # push. Each push uses its own backup directory, so a copy that stays
        # behind is never reclaimed. A copy in flight lands on the server even
        # when the client stops waiting, so every started copy runs to its end,
        # no queued copy starts, and then every planned backup key is deleted.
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
    """Delete each backup key, and return a message for each key that failed.

    ``restore_over`` maps each key to restore to the ETag of the write of this
    push. With it, a backup first goes back over its key if the key still
    holds that ETag. Another key keeps its bytes: this push did not write it,
    or another writer wrote it after this push (#971). ``sizes`` holds the
    size of each backed-up key, for the copy above ``upload.COPY_SOURCE_LIMIT``.
    A key that the restore cannot reach keeps its backup, so its old bytes stay.
    """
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
    """Return the keys that a push restores after it lost the versions.json race.

    The winning remote manifest names a sha256 for each of its Assets. This
    push wrote the bytes that the local current snapshot names. A key that
    the winning manifest names is restored only when the two sha256 values
    differ. Another key, such as collection.json, is restored only when the
    winning snapshot is not the local snapshot. A second run of the same push
    that wins the race writes the same bytes, and a restore breaks its
    manifest.
    """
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
    """Delete the keys that a failed push created, and report each key that stays.

    The caller passes only keys that did not exist before the push (#965).
    The PushConflictError path calls nothing, because another writer can own
    a key that this push created (#971).

    Args:
        store: Object store instance.
        uploaded_keys: Object keys to delete.
        report: Receives each line of the run, with its level.

    Returns:
        A message for each key that the delete did not reach.
    """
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


# =============================================================================
# STAC Metadata File Discovery and Upload (Issue #252)
# =============================================================================


def _discover_stac_files(
    catalog_root: Path,
    collection: str,
    *,
    include_catalog: bool = False,
    report: Report | None = None,
) -> dict[str, list[Path]]:
    """Discover STAC metadata files that should be uploaded for a collection.

    Finds collection.json and all item STAC files within the collection's
    directory structure. Optionally includes catalog.json and README.md files.

    Note: Portolan creates item files as {item_id}.json (not item.json).
    The item_id matches the item directory name by convention.

    Args:
        catalog_root: Path to catalog root.
        collection: Collection identifier.
        include_catalog: If True, include catalog.json and root README.md in discovery.
            Default False because catalog.json is a shared resource that
            should be uploaded once after all collections, not per-collection.
        report: Receives each line of the run, with its level.

    Returns:
        Dict with keys 'catalog', 'collection', 'items', 'readmes' mapping to lists of paths.
        - 'catalog': [catalog_root/catalog.json] if include_catalog and exists
        - 'collection': [collection/collection.json] if exists
        - 'items': [collection/item1/item1.json, ...] for each item found
        - 'readmes': [README.md files at catalog and collection level]

    Raises:
        FileNotFoundError: If collection.json doesn't exist (required for push).
    """
    stac_files: dict[str, list[Path]] = {
        "catalog": [],
        "collection": [],
        "items": [],
        "readmes": [],
    }

    # 1. Root catalog.json and README.md (only if requested)
    if include_catalog:
        catalog_json = catalog_root / "catalog.json"
        if catalog_json.exists():
            stac_files["catalog"].append(catalog_json)
        # Root README.md
        root_readme = catalog_root / "README.md"
        if root_readme.exists():
            stac_files["readmes"].append(root_readme)
        # Intermediate catalog files for nested collections (Issue #547, #552, #905).
        # Only relevant for standalone single-collection push (include_catalog=True);
        # catalog-wide push handles these centrally after all collections succeed.
        for inter_file in _discover_intermediate_catalog_files(
            catalog_root, [collection], report=report
        ):
            key = "readmes" if inter_file.name == "README.md" else "catalog"
            stac_files[key].append(inter_file)

    # 2. Collection's collection.json (required) and README.md (optional)
    collection_dir = catalog_root / collection
    collection_json = collection_dir / "collection.json"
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

    # 3. All item STAC files within the collection
    # Portolan naming convention: items are in subdirectories named {item_id}
    # and the STAC file is {item_id}.json (not item.json)
    visited_paths: set[Path] = set()

    for item_dir in collection_dir.iterdir():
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
        if item_json.exists():
            stac_files["items"].append(item_json)

    return stac_files


# =============================================================================
# Metadata File Discovery (Issue #426)
# =============================================================================


def _matches_exclude_pattern(path: Path, pattern: str, base_dir: Path) -> bool:
    """Check if a path matches an exclusion pattern.

    Supports:
    - Directory patterns ending with / (e.g., ".portolan/", "__pycache__/")
      These match if ANY path component equals the directory name.
    - Glob patterns with * (e.g., "*.py", ".env.*")
    - Exact filename matches (e.g., ".env", ".DS_Store")

    Note: fnmatch is imported at module level for performance since this
    function is called O(files × patterns) times during discovery.

    Args:
        path: Absolute path to check.
        pattern: Exclusion pattern.
        base_dir: Base directory for relative path matching.

    Returns:
        True if the path matches the pattern and should be excluded.
    """
    # Get relative path for pattern matching
    try:
        rel_path = path.relative_to(base_dir)
    except ValueError:
        return False

    rel_str = str(rel_path)
    name = path.name

    # Directory pattern (ends with / or /*)
    # Unified handling: ".portolan/" and ".portolan/*" both mean
    # "exclude anything under a directory named .portolan"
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
    """Get exclusion patterns from config or defaults.

    Args:
        catalog_root: Catalog root for loading config. If None, uses defaults.

    Returns:
        List of exclusion patterns.
    """
    from portolan_core.config import DEFAULT_SETTINGS, get_setting

    if catalog_root is None:
        return list(DEFAULT_SETTINGS.get("push.exclude", []))

    patterns = get_setting("push.exclude", catalog_path=catalog_root)
    if patterns is None:
        return list(DEFAULT_SETTINGS.get("push.exclude", []))
    return list(patterns)


# Security-critical patterns that MUST always be excluded.
# These are never overridden by user config - they are merged with user patterns.
# Prevents accidental upload of secrets, git history, or internal state.
# A file at or above this size uploads as a multipart transfer with chunk
# concurrency. A smaller file uses put_async, which avoids the multipart
# overhead.
MULTIPART_THRESHOLD = 5 * 1024 * 1024

_SECURITY_EXCLUDE_PATTERNS: frozenset[str] = frozenset(
    [
        ".env",  # Environment files with secrets
        ".env.*",  # Environment file variants (.env.local, .env.production)
        ".git/",  # Git repository data
        ".portolan/",  # Internal Portolan state
    ]
)


def _get_effective_exclude_patterns(
    catalog_root: Path | None = None,
    additional_patterns: list[str] | None = None,
) -> list[str]:
    """Get effective exclusion patterns, always including security-critical ones.

    This function ensures security patterns (.env, .git/, .portolan/) are ALWAYS
    included, even when custom patterns are provided. This prevents accidental
    upload of secrets or internal state.

    Args:
        catalog_root: Catalog root for loading config. If None, uses defaults.
        additional_patterns: Extra patterns to add (merged with defaults, not replacing).

    Returns:
        List of exclusion patterns including security-critical ones.
    """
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
    """Load versioned asset relative paths from versions.json.

    Args:
        catalog_root: Path to catalog root.
        collection: Collection identifier.

    Returns:
        Set of relative paths (as POSIX strings) for all versioned assets.
        Returns empty set if versions.json doesn't exist or is invalid.
    """
    versions_file = catalog_root / collection / "versions.json"
    if not versions_file.exists():
        return set()

    try:
        count("versions_json.reads")
        data = json.loads(versions_file.read_text(encoding="utf-8"))
        versioned_paths: set[str] = set()

        # Extract asset paths from all versions
        for version_entry in data.get("versions", []):
            assets = version_entry.get("assets", {})
            for asset_key, asset_info in assets.items():
                # asset_key is typically the relative path like "data.parquet"
                # or can be nested like "v1/data.parquet"
                if isinstance(asset_info, dict):
                    # Check for explicit href if available
                    href = asset_info.get("href", asset_key)
                    versioned_paths.add(href)
                versioned_paths.add(asset_key)

        return versioned_paths
    except (json.JSONDecodeError, KeyError, TypeError):
        # Invalid versions.json - return empty set, don't fail discovery
        return set()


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
    """What _should_exclude_from_push needs to judge one file.

    Attributes:
        exclude_patterns: Effective exclusion patterns, security ones included.
        versioned_asset_paths: Asset paths versions.json already names.
        item_level: False at a catalog level, which holds no items.
        collection: Collection identifier, or None for a root-only discovery.
    """

    exclude_patterns: list[str]
    versioned_asset_paths: set[str]
    collection: str | None
    item_level: bool = True


def _is_versioned_asset(path: Path, base_dir: Path, ctx: _ExcludeContext) -> bool:
    """Report whether versions.json already names this file as an asset.

    versions.json may store a catalog-relative path, a collection-relative path,
    or a bare filename. The function accepts all three spellings.

    Args:
        path: Absolute path to the file.
        base_dir: Directory the relative path is measured from.
        ctx: Exclusion context.

    Returns:
        True when the file is a versioned asset.
    """
    if not ctx.versioned_asset_paths:
        return False
    try:
        rel_posix = path.relative_to(base_dir).as_posix()
    except ValueError:
        return False
    if rel_posix in ctx.versioned_asset_paths or path.name in ctx.versioned_asset_paths:
        return True
    if ctx.collection is None:
        return False
    return rel_posix.removeprefix(f"{ctx.collection}/") in ctx.versioned_asset_paths


def _is_stac_item_file(path: Path, ctx: _ExcludeContext) -> bool:
    """Report whether _discover_stac_files already found this file.

    Args:
        path: Absolute path to the file.
        ctx: Exclusion context.

    Returns:
        True when the file is a STAC item JSON.
    """
    # A STAC item lives at collection/item_dir/item_dir.json, so the JSON
    # filename matches its parent directory name.
    return ctx.item_level and path.suffix == ".json" and path.parent.name == path.stem


def _should_exclude_from_push(path: Path, base_dir: Path, ctx: _ExcludeContext) -> bool:
    """Report whether the catalog-file discovery must skip this file.

    Args:
        path: Absolute path to the file.
        base_dir: Directory the relative path is measured from.
        ctx: Exclusion context.

    Returns:
        True when another phase uploads the file, or a pattern excludes it.
    """
    if path.name in _HANDLED_SEPARATELY:
        return True
    if _is_versioned_asset(path, base_dir, ctx):
        return True
    if _is_stac_item_file(path, ctx):
        return True
    return any(
        _matches_exclude_pattern(path, pattern, base_dir) for pattern in ctx.exclude_patterns
    )


def _discover_collection_dir_files(
    catalog_root: Path, collection: str, ctx: _ExcludeContext
) -> list[Path]:
    """Walk one collection directory for files to sync.

    The walk skips a symlink, because its target may sit outside the catalog.

    Args:
        catalog_root: Path to the catalog root.
        collection: Collection identifier.
        ctx: Exclusion context.

    Returns:
        List of absolute file paths.
    """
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
    """Collect the root-level files to sync, and the logo in _assets/.

    A root directory is a collection, which its own walk handles. The one
    exception is _assets/. It holds the catalog logo the rel="icon" link points
    at (PORTO-CORE-077). Skipping every root directory left that image behind,
    so the published link resolved to nothing.

    Args:
        catalog_root: Path to the catalog root.
        ctx: Exclusion context.

    Returns:
        List of absolute file paths.
    """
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
) -> list[Path]:
    """Discover the catalog files that should be synced to remote (Issue #426).

    A file uploads only when a STAC document names it (``published_files``),
    the same rule that clone applies. A stray file stays local, and the push
    names it once in a warning. The walk also skips:
    - Files matching exclusion patterns (ALWAYS includes security patterns)
    - Versioned assets (loaded from versions.json, handled by asset upload)
    - versions.json (uploaded last for atomicity)
    - Files already discovered by _discover_stac_files (collection.json, item/*.json)
    - Symlinks (security: could point outside catalog)

    Security: The security-critical patterns (.env, .git/, .portolan/) are ALWAYS
    applied, even when additional_exclude_patterns is provided. This prevents
    accidental upload of secrets.

    Args:
        catalog_root: Path to catalog root.
        collection: Collection identifier. If None and include_catalog_root=True,
            only discovers root-level files.
        include_catalog_root: If True, include root-level files (not in collection).
        additional_exclude_patterns: Extra patterns to add (merged with defaults,
            never replaces security patterns).
        report: Receives each line of the run, with its level.

    Returns:
        List of absolute paths to files that should be synced.
    """
    versioned_asset_paths: set[str] = set()
    if collection is not None:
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
    strays = sorted(f.relative_to(catalog_root).as_posix() for f in files if f not in kept)
    if strays:
        _warn_once(
            f"Not pushed, because no STAC document names it: {', '.join(strays)}", report=report
        )
    return kept


def _stat_files_safely(files: list[Path], errors: list[str]) -> tuple[dict[Path, int], list[Path]]:
    """Stat files safely, recording errors for files that can't be stat'd.

    This handles the case where files are deleted between discovery and upload.
    Returns both the file sizes dict and the list of successfully stat'd files.

    Args:
        files: List of file paths to stat.
        errors: List to append error messages to.

    Returns:
        Tuple of (file_sizes dict, list of files that were successfully stat'd).
    """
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
    verify: bool = False,
    report: Report | None = None,
) -> PushResult:
    """Handle push dry-run mode: show what would be pushed without network I/O.

    This is extracted from push() to keep cyclomatic complexity manageable.

    Args:
        catalog_root: Resolved catalog root path.
        collection: Collection identifier.
        local_data: Parsed versions.json data.
        local_versions: List of version strings from local data.
        verify: If True, warn that the store check did not run. A HEAD is a
            network request, so a dry run never sends one.
        report: Receives each line of the run, with its level.

    Returns:
        PushResult with dry_run=True and simulated counts.
    """
    # Try to get assets, but don't fail if some are missing (dry-run should be forgiving)
    try:
        assets = _get_assets_to_upload(catalog_root, local_data, report=report)
        asset_count = len(assets)
        asset_paths = [asset.relative_to(catalog_root) for asset in assets]
        missing_assets: list[str] = []
    except FileNotFoundError as e:
        # Asset file is missing - warn but continue with dry-run
        tell(report, "warn", f"[DRY RUN] Warning: {e}")
        asset_count = 0
        asset_paths = []
        missing_assets = [str(e)]

    tell(
        report,
        "info",
        f"[DRY RUN] Would push up to {len(local_versions)} version(s): {local_versions}",
    )
    tell(report, "info", f"[DRY RUN] Would upload up to {asset_count} asset file(s)")
    for rel_path in asset_paths:
        tell(report, "detail", f" {rel_path}")

    # Show metadata files that would be synced (Issue #426)
    metadata_files = _discover_catalog_files(
        catalog_root,
        collection,
        include_catalog_root=True,
        report=report,  # Dry-run shows complete picture
    )
    if metadata_files:
        tell(report, "info", f"[DRY RUN] Would sync {len(metadata_files)} metadata file(s)")
        for f in metadata_files:
            rel_path = f.relative_to(catalog_root)
            tell(report, "detail", f" {rel_path}")

    # Show intermediate catalog files for nested collections (Issue #547, #552, #905)
    intermediate_files = _discover_intermediate_catalog_files(
        catalog_root, [collection], report=report
    )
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


# =============================================================================
# Main Push Function
# =============================================================================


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
    """Push local catalog changes to cloud object storage (sync wrapper).

    This is a thin wrapper around `push_async()` for backward compatibility.
    All logic is in the async implementation.

    Args:
        catalog_root: Path to the local catalog root.
        collection: Collection identifier to push.
        destination: Object store URL (e.g., s3://bucket/prefix).
        force: If True, overwrite remote even if diverged.
        dry_run: If True, show what would be uploaded without uploading.
        profile: AWS profile name (for S3 only).
        region: AWS region (for S3 only). Overrides profile/env config.
        workers: Number of parallel upload workers (maps to concurrency).
        verify: If True, check each skipped asset against the store. A HEAD
            that fails raises PushVerifyError. See ``push_async``.
        show_progress: Passed to ``push_async``.
        verbose: Passed to ``push_async``.
        report: Passed to ``push_async``.

    Returns:
        PushResult with upload statistics.

    Raises:
        FileNotFoundError: If catalog or versions.json doesn't exist.
        ValueError: If destination URL is invalid.
        PushConflictError: If remote diverged and force=False.
    """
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


# =============================================================================
# Async Push Implementation
# =============================================================================


async def _fetch_remote_versions_async(
    store: ObjectStore,
    prefix: str,
    collection: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """Async version of _fetch_remote_versions.

    Uses obstore's async API for non-blocking I/O.

    Args:
        store: Object store instance.
        prefix: Prefix within the bucket.
        collection: Collection identifier.

    Returns:
        Tuple of (versions_data, etag). Both are None if file doesn't exist.
    """
    key = f"{prefix}/{collection}/versions.json".lstrip("/")

    try:
        # Use obstore's async get
        result = await obs.get_async(store, key)
        return _parse_remote_versions(bytes(await result.bytes_async()), result.meta)
    except FileNotFoundError:
        return None, None
    except Exception as e:
        if _is_not_found(e):
            return None, None
        raise


async def _upload_assets_async(  # noqa: PLR0915 - each transport option is threaded through each layer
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
    conditions: dict[str, str | None] | None = None,
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str], list[str], UploadMetrics]:
    """Upload asset files to object storage with async concurrent uploads.

    Uses AsyncIOExecutor for bounded concurrency with circuit breaker.

    A file at or above MULTIPART_THRESHOLD goes through the sync put_object in
    a worker thread, with chunk_concurrency parts in flight. A smaller file goes
    through put_object_async. The function shuts the thread pool down before
    it returns (#1008). For conditional modes, obstore uses a single PUT even
    for a large file; the repair cannot fall back to an unconditional write.

    Args:
        store: Object store instance.
        catalog_root: Path to catalog root (for relative path calculation).
        prefix: Prefix in object storage.
        assets: List of asset file paths to upload.
        concurrency: Maximum concurrent file uploads (default 50).
        chunk_concurrency: Maximum concurrent chunks per file (default 4).
            Only applies to files >5MB using multipart upload.
        show_progress: If True, draw a progress bar on a terminal.
        adaptive: If True, raise concurrency from a slow start while the store
            keeps up (issue #344). False holds ``concurrency`` fixed.
        written: A dict that receives the ETag of each put, by key.
        conditions: Object keys mapped to the ETags captured by verify. None
            overwrites normally; a None entry creates only if the key is absent.
        verbose: If True, print per-file upload details.
        report: Receives each line of the run, with its level.

    Returns:
        Tuple of (files_uploaded, errors, uploaded_keys, metrics).
    """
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

    def put_options(key: str) -> dict[str, Any]:
        return {} if conditions is None else {"mode": _manifest_mode(conditions[key], force=False)}

    def _upload_large_file_sync(
        file_path: Path, target_key: str, max_conc: int
    ) -> tuple[str, int, float]:
        """Upload a large file in the worker thread."""
        size_bytes = file_sizes[file_path]
        start = time.perf_counter()
        with span(
            "push.upload_file", key=target_key, bytes=size_bytes, multipart=conditions is None
        ):
            put = put_object(
                store, target_key, file_path, max_concurrency=max_conc, **put_options(target_key)
            )
        written[target_key] = put.get("e_tag")
        duration = time.perf_counter() - start
        return target_key, size_bytes, duration

    async def upload_one(asset_path_str: str) -> tuple[str, int, float]:
        """Upload a single asset, using appropriate method based on size."""
        asset_path = Path(asset_path_str)
        target_key = _target_key(catalog_root, prefix, asset_path)

        size_bytes = file_sizes[asset_path]

        if size_bytes >= MULTIPART_THRESHOLD:
            # Large file: use sync put() with multipart in thread pool
            # This respects chunk_concurrency for per-file parallelism
            # trace.submit hands the open span to the worker thread.
            return await asyncio.wrap_future(
                submit(
                    thread_pool,
                    _upload_large_file_sync,
                    asset_path,
                    target_key,
                    chunk_concurrency,
                )
            )
        # Small file: use put_async (more efficient, no multipart needed)
        start = time.perf_counter()
        with span("push.upload_file", key=target_key, bytes=size_bytes, multipart=False):
            put = await put_object_async(
                store, target_key, asset_path.read_bytes(), **put_options(target_key)
            )
        written[target_key] = put.get("e_tag")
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

        # Create adaptive concurrency manager for slow-start (Issue #344)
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
    root_etags: dict[str, str | None] | None = None,
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str], list[str]]:
    """Upload STAC metadata files asynchronously.

    Upload order (manifest-last pattern for atomicity):
    1. Item STAC files (parallel)
    2. collection.json (sequential, after items)
    3. catalog.json (last)

    Args:
        store: Object store instance.
        catalog_root: Path to catalog root.
        prefix: Prefix in object storage.
        stac_files: Dict of STAC files from _discover_stac_files().
        destination: The push destination URL, for the partition:glob (#761).
        concurrency: Maximum concurrent uploads.
        show_progress: If True, draw a progress bar on a terminal.
        written: A dict that receives the ETag of each put, by key.
        root_etags: The ETag of each root document that the push read before
            its first upload. None writes the root documents without a condition.
        verbose: If True, print per-file upload details.
        report: Receives each line of the run, with its level.

    Returns:
        Tuple of (files_uploaded, errors, uploaded_keys).
    """
    written = {} if written is None else written
    errors: list[str] = []
    uploaded_keys: list[str] = []

    # Get file lists by type
    item_files = stac_files.get("items", [])
    collection_files = stac_files.get("collection", [])
    catalog_files = stac_files.get("catalog", [])

    all_files = item_files + collection_files + catalog_files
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
                rel_path = file_path.relative_to(catalog_root)
                target_key = _target_key(catalog_root, prefix, file_path)
                file_size = file_sizes[file_path]

                content = file_path.read_bytes()

                # Transform collection.json to populate partition:glob (Issue #351)
                if file_path.name == "collection.json":
                    # Extract collection path (e.g., "buildings" from "buildings/collection.json")
                    collection_path = rel_path.parent.as_posix()
                    content = _transform_collection_glob_assets(
                        content, destination, collection_path
                    )

                put = await _put_file(store, target_key, content, root_etags, report=report)
                if put is not None:
                    written[target_key] = put.get("e_tag")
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
            if not files:
                return
            results = await asyncio.gather(*[upload_one(f) for f in files])
            for i, result in enumerate(results):
                if result is None:
                    continue
                key, size = result
                uploaded_keys.append(key)
                reporter.advance(bytes_uploaded=size)
                log_verbose(files[i], size)

        # Wave 1: every item STAC file, in parallel.
        await upload_wave(item_files)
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
) -> None:
    """Upload versions.json with optimistic locking (async version).

    Args:
        store: Object store instance.
        prefix: Prefix in object storage.
        collection: Collection identifier.
        versions_data: The versions.json data to upload.
        etag: Expected etag for conditional put (None for first push).
        force: If True, use overwrite mode instead of conditional put.

    Raises:
        PushConflictError: If the remote versions.json changed during the push.
    """
    key = f"{prefix}/{collection}/versions.json".lstrip("/")
    # Use compact JSON for remote STAC files (saves bandwidth)
    content = json.dumps(versions_data, separators=(",", ":")).encode("utf-8")
    await _put_manifest(store, key, content, etag, force=force)


def _manifest_mode(etag: str | None, *, force: bool) -> PutMode | None:
    """Return the put mode for a versions.json write.

    A first push writes only if no other writer created the key. A later push
    writes only if the key still holds the ETag that the push read. Force
    overwrites.
    """
    if force:
        return None
    return {"e_tag": etag} if etag else "create"


async def _put_manifest(
    store: ObjectStore, key: str, content: bytes, etag: str | None, *, force: bool
) -> None:
    """Write a versions.json under its ETag condition.

    Raises:
        PushConflictError: If another writer changed or created the key.
    """
    try:
        await put_object_async(store, key, content, mode=_manifest_mode(etag, force=force))
    except (PreconditionError, AlreadyExistsError) as e:
        raise PushConflictError("Remote changed during push, re-run push to try again") from e


# The documents at the catalog root that a push of any collection rewrites.
# Two writers of different collections race on them (#971).
_ROOT_DOCUMENTS = ("catalog.json", "README.md", "AGENTS.md", "versions.json")
# The number of root catalog.json writes before the push gives up.
_ROOT_CATALOG_ATTEMPTS = 3


async def _root_etags(
    store: ObjectStore, prefix: str, keys: list[str], *, report: Report | None = None
) -> dict[str, str | None]:
    """Read the ETag of each root document in ``keys``, before the first upload.

    A key that does not exist maps to None. Its write then takes the "create"
    mode. A key that the credential cannot read is left out, and its write
    takes no condition. The root versions.json is the exception: push --all
    stops before its first upload.
    """
    root = {f"{prefix}/{name}".lstrip("/") for name in _ROOT_DOCUMENTS}
    wanted = sorted(root.intersection(keys))
    read = await asyncio.gather(
        *(_remote_etag(store, key) for key in wanted), return_exceptions=True
    )
    etags: dict[str, str | None] = {}
    for key, etag in zip(wanted, read, strict=True):
        if not isinstance(etag, BaseException):
            etags[key] = etag
        elif posixpath.basename(key) == "versions.json":
            raise etag
        else:
            _warn_once(
                f"Cannot read the ETag of {key}. The push writes it without a condition.",
                report=report,
            )
    return etags


def _merge_child_links(local: bytes, remote: bytes) -> bytes:
    """Add each child link of the remote catalog.json that the local one lacks.

    Returns:
        ``local`` unchanged when it holds every remote child link.
    """
    document = json.loads(local)
    links: list[dict[str, Any]] = document.setdefault("links", [])
    hrefs = {
        posixpath.normpath(str(link.get("href"))) for link in links if link.get("rel") == "child"
    }
    added = 0
    for link in json.loads(remote).get("links", []):
        href = posixpath.normpath(str(link.get("href")))
        if link.get("rel") == "child" and href not in hrefs:
            hrefs.add(href)
            links.append(link)
            added += 1
    return json.dumps(document, indent=2).encode("utf-8") if added else local


async def _put_file(
    store: ObjectStore,
    key: str,
    content: bytes,
    root_etags: dict[str, str | None] | None = None,
    *,
    report: Report | None = None,
) -> PutResult | None:
    """Write one catalog file. A root document takes an ETag condition.

    README.md and AGENTS.md take the ETag that the push read before its first
    upload. On a mismatch the remote bytes stay. The root catalog.json keeps
    the child links of every writer. Each write reads the remote copy, adds
    its child links to the local ones, and writes under the ETag of that
    read. A local catalog that lacks the collection of another writer then
    keeps its link. A mismatch repeats the read and the write.

    Returns:
        The put result. None when the key holds bytes of another writer, so a
        rollback must not touch the key.

    Raises:
        PushConflictError: If the root catalog.json write loses every attempt.
    """
    if root_etags is None or key not in root_etags:
        return await put_object_async(store, key, content)
    if posixpath.basename(key) != "catalog.json":
        try:
            mode = _manifest_mode(root_etags[key], force=False)
            return await put_object_async(store, key, content, mode=mode)
        except (PreconditionError, AlreadyExistsError):
            tell(
                report,
                "warn",
                f"Another writer changed {key} during the push. The remote copy stays.",
            )
            return None
    for _ in range(_ROOT_CATALOG_ATTEMPTS):
        body, etag = content, None
        try:
            remote = await obs.get_async(store, key)
            etag = remote.meta.get("e_tag")
            body = _merge_child_links(content, bytes(await remote.bytes_async()))
        except Exception as e:
            if not (isinstance(e, FileNotFoundError) or _is_not_found(e)):
                raise
        try:
            put = await put_object_async(store, key, body, mode=_manifest_mode(etag, force=False))
            return put if body is content else None
        except (PreconditionError, AlreadyExistsError):
            continue
    raise PushConflictError("Remote changed during push, re-run push to try again")


async def _upload_metadata_files_async(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    files: list[Path],
    *,
    written: dict[str, str | None] | None = None,
    root_etags: dict[str, str | None] | None = None,
    concurrency: int = 50,
    verbose: bool = False,
    report: Report | None = None,
) -> tuple[int, list[str]]:
    """Upload metadata files (style.json, thumbnails, etc.) to remote (Issue #426).

    This uploads ALL catalog files that aren't versioned assets or STAC metadata.
    Happens after assets and STAC files, before versions.json (manifest-last).

    Security: Uses _get_effective_exclude_patterns which always includes
    security-critical patterns (.env, .git/, .portolan/).

    Args:
        store: Object store instance.
        catalog_root: Path to catalog root.
        prefix: Prefix in object storage.
        files: The files to upload, from ``_discover_catalog_files``.
        written: A dict that receives the ETag of each put, by key.
        root_etags: The ETag of each root document that the push read before
            its first upload. None writes the root documents without a condition.
        concurrency: Maximum concurrent uploads.
        verbose: If True, print per-file upload details.
        report: Receives each line of the run, with its level.

    Returns:
        Tuple of (files_uploaded, errors). Errors are returned, not swallowed,
        so callers can decide how to handle partial failures.
    """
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
                content = file_path.read_bytes()
                key = _target_key(catalog_root, prefix, file_path)
                put = await _put_file(store, key, content, root_etags, report=report)
                if put is not None:
                    written[key] = put.get("e_tag")
                if verbose:
                    tell(report, "detail", f" Uploaded {rel_path} ({len(content)} bytes)")
                return True
            except Exception as e:
                error_msg = f"Failed to upload metadata file {file_path.name}: {e}"
                errors.append(error_msg)
                tell(report, "error", error_msg)
                return False

    # Upload all metadata files in parallel
    tasks = [upload_one(f) for f in files]
    results = await asyncio.gather(*tasks)
    uploaded_count = sum(1 for r in results if r)

    if uploaded_count > 0 and not verbose:
        tell(report, "info", f"Synced {uploaded_count} metadata file(s)")

    return uploaded_count, errors


async def _execute_push_uploads_async(  # noqa: PLR0913, PLR0914, PLR0915 - each transport option is threaded through each layer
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
) -> PushResult:
    """Execute the upload phase of push_async.

    Handles assets, STAC files, versions.json, and READMEs in order.
    This is extracted from push_async to reduce cyclomatic complexity.

    Args:
        store: Object store instance the upload writes to.
        catalog_root: Path to the catalog root directory.
        prefix: Prefix in object storage.
        collection: Collection identifier this push covers.
        local_data: Local versions.json content.
        diff: Asset differences between the local and the remote manifest.
        etag: ETag of the remote versions.json, for the conditional write.
        destination: The push destination URL, for the partition:glob of
            collection.json (#761).
        concurrency: Maximum concurrent file uploads.
        chunk_concurrency: Maximum concurrent chunks per file upload.
            For files >5MB, this limits per-file multipart parallelism.
        show_progress: If True, draw a progress bar on a terminal.
        force: If True, write the manifest without the ETag precondition.
        include_catalog: If True, upload catalog.json and root README.md.
        remote_data: Remote versions.json for sha256 diffing (Issue #329).
        adaptive: If True, raise concurrency from a slow start while the store
            keeps up (issue #344). False holds ``concurrency`` fixed.
        reupload: Hrefs that ``--verify`` found wrong in the store. These
            assets upload although the snapshots match (Issue #966).
        verbose: If True, print per-file upload details.
        report: Receives each line of the run, with its level.

    Returns:
        PushResult with success or failure status and metrics.
    """
    # Get assets to upload (only new/changed, per Issue #329)
    assets = _get_assets_to_upload(
        catalog_root, local_data, remote_versions_data=remote_data, reupload=reupload, report=report
    )
    # include_catalog controls whether catalog.json and root README.md are included.
    # - True for standalone push() so remote is a complete clonable catalog
    # - False when called from push_all_collections() (uploads once at end)
    try:
        stac_files = _discover_stac_files(
            catalog_root, collection, include_catalog=include_catalog, report=report
        )
    except FileNotFoundError as e:
        tell(report, "error", str(e))
        return PushResult(success=False, files_uploaded=0, versions_pushed=0, errors=[str(e)])

    # The plan names every key before the first write. Rollback deletes the keys
    # that were absent and restores the ones that existed (#965). The metadata
    # files (styles, thumbnails) upload before versions.json, so they are in it.
    stac_paths = [*stac_files.get("items", []), *stac_files.get("collection", [])]
    stac_paths += stac_files.get("catalog", [])
    metadata_files = _discover_catalog_files(
        catalog_root, collection, include_catalog_root=include_catalog, report=report
    )
    plan_paths = [*assets, *stac_paths, *metadata_files]
    planned = [_target_key(catalog_root, prefix, p) for p in plan_paths]
    list_prefix = f"{prefix}/{collection}".lstrip("/")
    readmes = [_target_key(catalog_root, prefix, p) for p in stac_files["readmes"]]
    root_etags = await _root_etags(store, prefix, [*planned, *readmes], report=report)
    sizes = await _existing_keys(store, planned, list_prefix, concurrency, report=report)
    backups = await _back_up(store, sizes, prefix, concurrency, report=report)
    written: dict[str, str | None] = {}
    files_uploaded, metrics = 0, UploadMetrics()

    async def failed(errors: list[str], metadata_errors: list[str] | None = None) -> PushResult:
        # The rollback reports each key that it could not put back.
        # A new list keeps the caller's list unchanged.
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
            # Upload assets first (async, manifest-last pattern)
            # chunk_concurrency now properly limits per-file multipart parallelism
            # for files >5MB (Issue #344)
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
                root_etags=root_etags,
                verbose=verbose,
                report=report,
            )
            files_uploaded += stac_uploaded

            if stac_errors:
                tell(report, "error", "STAC metadata upload failed, aborting push")
                return await failed(stac_errors)

        # Upload metadata files (style.json, thumbnails, etc.) - Issue #426
        # This happens after STAC files, before versions.json (manifest-last)
        with span("push.metadata", collection=collection):
            metadata_uploaded, metadata_errors = await _upload_metadata_files_async(
                store,
                catalog_root,
                prefix,
                metadata_files,
                written=written,
                root_etags=root_etags,
                concurrency=concurrency,
                verbose=verbose,
                report=report,
            )
            files_uploaded += metadata_uploaded

        # Metadata errors are warnings, not fatal (push continues)
        # But we surface them in PushResult so callers can act on partial sync
        all_metadata_errors: list[str] = list(metadata_errors)

        # Upload versions.json (async, manifest-last)
        with span("push.versions_json", collection=collection):
            tell(report, "info", "Uploading versions.json...")
            try:
                await _upload_versions_json_async(
                    store, prefix, collection, local_data, etag, force=force
                )
            except PushConflictError:
                # Another writer won the race. Rollback deletes no key, because
                # that writer can own a key that this push created (#971). A key
                # that still holds the bytes of this push gets its backup back,
                # unless the winning manifest names those bytes.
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
    # The new versions.json is live, so a backup that stays fails the push but
    # does not roll it back. Each push uses a new backup directory.
    backup_errors = await _drop_backups(store, backups, sizes, report=report)
    repaired = _repaired_count(prefix, reupload, list(written))
    if diff.local_only:
        msg = f"Pushed {len(diff.local_only)} version(s): {diff.local_only}"
    elif repaired:
        msg = f"Repaired {repaired} asset(s) (no new versions)"
    else:
        # Force re-push with no version delta refreshes metadata only (Issue #496)
        msg = "Refreshed metadata (no new versions)"
    tell(report, "success", _with_metrics(msg, metrics))

    # Upload READMEs last (async, parallel)
    with span("push.readmes", collection=collection):
        readme_uploaded, readme_errors = await _upload_metadata_files_async(
            store,
            catalog_root,
            prefix,
            stac_files["readmes"],
            root_etags=root_etags,
            concurrency=concurrency,
            verbose=verbose,
            report=report,
        )
        files_uploaded += readme_uploaded
    # README errors are also non-fatal metadata issues
    all_metadata_errors.extend(readme_errors)

    # Log metadata warnings (after push succeeds, so user sees them)
    if all_metadata_errors:
        tell(report, "warn", f"{len(all_metadata_errors)} metadata file(s) failed to upload:")
        for err in all_metadata_errors:
            tell(report, "warn", f" {err}")

    return PushResult(
        success=not backup_errors,
        files_uploaded=files_uploaded,
        versions_pushed=len(diff.local_only),
        conflicts=[],
        errors=backup_errors,
        metadata_errors=all_metadata_errors,
        metrics=metrics,
        landed=True,
    )


async def _sync_collection_metadata_only(
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    *,
    include_catalog_root: bool,
    concurrency: int,
    verbose: bool = False,
    report: Report | None = None,
) -> PushResult:
    """Sync a collection's non-versioned metadata when no version changed (#816).

    An edited ``AGENTS.md`` changes no data asset, so it bumps no version. The
    version diff is empty and the normal upload path does not run. The catalog
    root re-syncs its non-versioned metadata on every push, so a collection gets
    the same treatment here. This function uploads the non-versioned metadata
    files that ``_discover_catalog_files`` finds, such as ``AGENTS.md``. Without
    it an edited agent guide never reaches the bucket.

    A standalone push (``include_catalog_root``) also uploads the files of the
    intermediate catalogs above a nested collection, such as their AGENTS.md
    (Issue #905). A catalog-wide push leaves them to
    ``_push_all_upload_root_files``, which uploads them once for all collections.

    A push with no new version and no metadata change uploads nothing.
    """
    files = _discover_catalog_files(
        catalog_root, collection, include_catalog_root=include_catalog_root, report=report
    )
    if include_catalog_root:
        files += _discover_intermediate_catalog_files(catalog_root, [collection], report=report)
    keys = [_target_key(catalog_root, prefix, path) for path in files]
    metadata_uploaded, metadata_errors = await _upload_metadata_files_async(
        store,
        catalog_root,
        prefix,
        files,
        root_etags=await _root_etags(store, prefix, keys, report=report),
        concurrency=concurrency,
        verbose=verbose,
        report=report,
    )
    # Warn with a summary count, the same as the normal upload path.
    if metadata_errors:
        tell(report, "warn", f"{len(metadata_errors)} metadata file(s) failed to upload:")
        for err in metadata_errors:
            tell(report, "warn", f" {err}")
    return PushResult(
        success=True,
        files_uploaded=metadata_uploaded,
        versions_pushed=0,
        conflicts=[],
        errors=[],
        metadata_errors=list(metadata_errors),
    )


async def _repair_flagged_assets_async(  # noqa: PLR0913 - each transport option is threaded through each layer
    store: ObjectStore,
    catalog_root: Path,
    prefix: str,
    collection: str,
    local_data: dict[str, Any],
    reupload: frozenset[str],
    *,
    include_catalog_root: bool,
    concurrency: int,
    chunk_concurrency: int,
    show_progress: bool,
    adaptive: bool,
    verified_etags: dict[str, str | None],
    verbose: bool = False,
    report: Report | None = None,
) -> PushResult:
    """Repair the flagged objects when no version is new and there is no force.

    ``push --verify`` flagged each href in ``reupload`` (Issue #966). Each one
    has the same sha256 in the local and the remote current snapshots. Check
    the local bytes before any upload. Each write uses its verification HEAD
    ETag, or create-only mode for a missing object, so a later writer wins.
    Upload exactly those files. Then it syncs the non-versioned metadata, the
    same as a plain push with no new version.

    It does not write versions.json. The local manifest can differ from the
    remote manifest with the same version list, for example in
    ``current_version``. A plain push publishes none of that difference, so a
    repair must not publish it either. Other assets that differ do not upload.

    A failed upload reports failure and deletes nothing. A flagged key held
    wrong bytes or no object before, so a rollback has nothing to restore.

    Returns:
        PushResult with the repair and metadata upload counts.
    """
    assets = _get_reupload_assets(catalog_root, local_data, reupload, report=report)
    files_uploaded, upload_errors, uploaded_keys, metrics = await _upload_assets_async(
        store,
        catalog_root,
        prefix,
        assets,
        concurrency=concurrency,
        chunk_concurrency=chunk_concurrency,
        show_progress=show_progress,
        adaptive=adaptive,
        conditions={f"{prefix}/{href}".lstrip("/"): etag for href, etag in verified_etags.items()},
        verbose=verbose,
        report=report,
    )
    if upload_errors:
        tell(report, "error", "Asset repair failed. The remote versions.json stays as is")
        return PushResult(
            success=False,
            files_uploaded=files_uploaded,
            versions_pushed=0,
            conflicts=[],
            errors=upload_errors,
            metrics=metrics,
        )

    result = await _sync_collection_metadata_only(
        store,
        catalog_root,
        prefix,
        collection,
        include_catalog_root=include_catalog_root,
        concurrency=concurrency,
        verbose=verbose,
        report=report,
    )
    repaired = _repaired_count(prefix, reupload, uploaded_keys)
    if repaired:
        tell(
            report,
            "success",
            _with_metrics(f"Repaired {repaired} asset(s) (no new versions)", metrics),
        )
    result.files_uploaded += files_uploaded
    result.metrics = metrics
    return result


async def push_async(  # noqa: PLR0913 - each transport option is threaded through each layer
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
) -> PushResult:
    """Push local catalog changes to cloud object storage (async version).

    This is the async implementation of push() that uses native asyncio
    for concurrent uploads instead of ThreadPoolExecutor.

    Args:
        catalog_root: Path to the local catalog root.
        collection: Collection identifier to push.
        destination: Object store URL (e.g., s3://bucket/prefix).
        force: If True, overwrite remote even if diverged.
        dry_run: If True, show what would be uploaded without uploading.
        profile: AWS profile name (for S3 only).
        region: AWS region (for S3 only).
        concurrency: Maximum concurrent file uploads (default: 8).
        chunk_concurrency: Maximum concurrent chunks per file (default: 4).
            Total connections = concurrency × chunk_concurrency.
        adaptive: If True, use slow-start ramp-up for network-safe uploads (default: True).
        show_progress: If True, draw a progress bar on a terminal.
        include_catalog: If True, upload catalog.json and root README.md.
            Set to False when called from push_all_collections (uploads them once at end).
        verify: If True, send a HEAD for each asset that the snapshot diff
            skips (Issue #966). Push uploads an asset whose object is missing.
            Push also uploads an asset whose object size differs from
            ``size_bytes`` in the local current snapshot. The check runs also
            when no version is new, so it can repair a damaged store. Without
            a new version and without ``force``, push uploads only the flagged
            assets and does not write versions.json. With a new version or
            ``force``, the flagged assets join the normal upload set. A size
            check cannot find a wrong object of the same size.
        verbose: If True, print per-file upload details.
        report: Receives each line of the run, with its level.

    Returns:
        PushResult with upload statistics.

    Raises:
        FileNotFoundError: If catalog or versions.json doesn't exist.
        ValueError: If destination URL is invalid.
        PushConflictError: If remote diverged and force=False.
        PushVerifyError: If ``verify`` is True and a HEAD fails for a reason
            other than a missing object.
    """
    from portolan_cli.async_utils import get_default_chunk_concurrency

    concurrency = concurrency or get_default_concurrency()
    chunk_concurrency = chunk_concurrency or get_default_chunk_concurrency()

    # Validate catalog exists
    if not catalog_root.exists():
        raise FileNotFoundError(f"Catalog root not found: {catalog_root}")

    catalog_root = catalog_root.resolve()

    # Read local versions
    local_data = _read_local_versions(catalog_root, collection)
    local_versions: list[str] = [
        v.get("version") for v in local_data.get("versions", []) if v.get("version") is not None
    ]

    # Dry-run: return early without network I/O
    if dry_run:
        return _handle_push_dry_run(
            catalog_root, collection, local_data, local_versions, verify=verify, report=report
        )

    if _run_notices.get() is None:
        _run_notices.set(set())

    # Setup store and fetch remote versions
    with span("push.fetch_remote", collection=collection):
        store, prefix = setup_store(destination, profile=profile, region=region, report=report)
        tell(report, "info", f"Checking remote state: {destination}")
        remote_data, etag = await _fetch_remote_versions_async(store, prefix, collection)

    # Extract remote versions
    if remote_data is None:
        tell(report, "info", "No remote versions.json found (first push)")
        remote_versions: list[str] = []
    else:
        remote_versions = [v.get("version") for v in remote_data.get("versions", [])]
        tell(report, "detail", f"Remote version: {remote_data.get('current_version')}")

    # Diff versions and check for conflicts
    diff = diff_version_lists(local_versions, remote_versions)
    if diff.has_conflict and not force:
        raise PushConflictError(
            f"Remote has changes not present locally: {diff.remote_only}. "
            "Pull changes first or use --force to overwrite."
        )

    # With --verify, check each skipped asset against the store (Issue #966).
    # Without the flag, push sends no request for a skipped asset.
    verified_etags: dict[str, str | None] = {}
    verify_report: VerifyReport | None = None
    if verify:
        verified_etags, verify_report = await _verify_skipped_assets_async(
            store, prefix, local_data, remote_data, concurrency=concurrency, report=report
        )

    reupload = frozenset(verified_etags)

    # No new versions to push.
    # With --force, proceed even when the version list is unchanged so that
    # regenerated metadata (collection.json, catalog.json, styles) is re-uploaded
    # (Issue #496). Unchanged data assets are still skipped by the sha256 diff in
    # _get_assets_to_upload, so this refreshes metadata without a full re-push.
    # That diff compares the local and remote current snapshots. So a force push
    # also uploads an asset whose bytes differ from the remote current snapshot
    # (Issue #962).
    if not force and not diff.local_only:
        if reupload:
            # A mismatch that --verify finds, with no new version and no
            # force. Push uploads the flagged assets only and does not write
            # versions.json. So the remote manifest stays as is (Issue #966).
            result = await _repair_flagged_assets_async(
                store,
                catalog_root,
                prefix,
                collection,
                local_data,
                reupload,
                include_catalog_root=include_catalog,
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
                include_catalog_root=include_catalog,
                concurrency=concurrency,
                verbose=verbose,
                report=report,
            )
        result.verify = verify_report
        return result

    # With a new version or --force, the hrefs that --verify flagged join the
    # normal upload set. That path writes the local versions.json last, with
    # the ETag precondition (Issue #966).

    # Execute uploads (with remote data for sha256 diffing, Issue #329)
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
        remote_data=remote_data,
        adaptive=adaptive,
        reupload=reupload,
        verbose=verbose,
        report=report,
    )
    result.verify = verify_report
    return result


# =============================================================================
# Catalog-Wide Push (Issue #224)
# =============================================================================


@dataclass
class PushAllResult:
    """Result of pushing all collections in a catalog.

    Attributes:
        success: True if all collections pushed without errors.
        total_collections: Total number of collections found.
        successful_collections: Number of collections successfully pushed.
        failed_collections: Number of collections that failed to push.
        total_files_uploaded: Aggregate count of files uploaded across all collections.
            A collection that failed after it landed adds its count too.
        total_versions_pushed: Aggregate count of versions pushed across all collections.
            A collection that failed after it landed adds its count too.
        dry_run: True if this was a dry-run operation (no network calls made).
        total_would_push_files: In dry-run mode, max asset files that would be uploaded
            (upper bound; actual count depends on remote state).
        total_would_push_versions: In dry-run mode, max versions that would be pushed
            (upper bound; actual count depends on remote state).
        collection_errors: Dict mapping collection name to error messages.
        collection_exceptions: Original exceptions for failures that raised,
            preserving their class and structured code for CLI reporting.
        verify: Sum of the ``--verify`` counts of all collections that
            returned a result. A collection that raised adds no counts. None
            when push did not verify.
        landed_collections: Number of failed collections whose push landed.
            The remote versions.json of each names the new version, so it is
            live. A cleanup error after the landing failed the collection.
    """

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
    """Recursively discover all collections by finding directories with versions.json.

    Collections can exist at any
    depth within the catalog structure. This function recursively searches for
    versions.json files and returns the relative paths to their parent directories.

    Args:
        catalog_root: Path to the catalog root directory.
        report: Receives each line of the run, with its level.

    Returns:
        Sorted list of collection paths relative to catalog_root (POSIX format).
        Examples: ["collection", "sub-catalog/collection", "a/b/c/collection"]

    Raises:
        ValueError: If catalog_root is not a valid catalog directory.
    """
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
        # A dry-run does no remote check, so the terminal line reports the local
        # upper-bound estimate. The estimate goes to the would-push stats, not the
        # uploaded stats. The uploaded stats stay at 0 to keep the JSON envelope
        # side-effect-honest and consistent with the single-collection path.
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
    catalog_root: Path, collections: list[str], *, report: Report | None = None
) -> list[Path]:
    """Discover the files of each intermediate catalog for nested collections.

    A nested collection ``a/b/c`` has a ``catalog.json`` at each
    intermediate level (``a/``, ``a/b/``) created by ``create_intermediate_catalogs``
    during ``add``. These are neither leaf ``collection.json`` files nor the root
    ``catalog.json``, so every other push discovery path misses them (Issue #547,
    #552). This walks each collection's ancestor sub-catalog ids (shared
    ``intermediate_catalog_ids`` helper), deduped across sibling collections and
    sorted for deterministic output.

    An intermediate level follows the rule of the root level. Every file in the
    directory is published, except the files the push exclusions skip. A fixed
    name list missed the scaffolded AGENTS.md, which the catalog's rel="agents"
    link names (Issue #905, #935). Subdirectories are child catalogs or
    collections, and their own walks handle them.

    Args:
        catalog_root: Path to the catalog root directory.
        collections: Leaf collection ids (from ``discover_collections``).
        report: Receives each line of the run, with its level.

    Returns:
        Existing intermediate file paths. In each directory, ``catalog.json``
        comes first, then ``README.md``, then the other files by name.
    """
    seen: set[str] = set()
    for collection in collections:
        seen.update(intermediate_catalog_ids(collection))

    # A catalog level holds no items, so a file such as a/a.json is a sidecar.
    ctx = _ExcludeContext(
        exclude_patterns=_get_effective_exclude_patterns(catalog_root, None),
        versioned_asset_paths=set(),
        collection=None,
        item_level=False,
    )

    files: list[Path] = []
    for sub in sorted(seen):
        sub_dir = catalog_root / sub
        # _should_exclude_from_push skips these two names, because other phases
        # upload them at the root and collection levels. Here this phase does.
        for name in ("catalog.json", "README.md"):
            path = sub_dir / name
            if path.exists():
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
        files.extend(_named_only(catalog_root, listed, [f"{sub}/catalog.json"], report=report))
    return files


def _root_upload_skip_reason(
    catalog_root: Path, catalog_json: Path, stats: dict[str, Any]
) -> str | None:
    """Return why the root-file upload must not run, or None to run it.

    Args:
        catalog_root: Path to the catalog root directory.
        catalog_json: Path to the root catalog.json.
        stats: Running push counters.

    Returns:
        A message for the user, or None when the upload may proceed.
    """
    # A landed collection is live remotely, so the root must link it.
    if stats["failed"] > stats["landed"]:
        return "Skipping root file upload because some collections failed"
    if stats["successful"] + stats["landed"] == 0:
        return "Skipping root file upload because no collections were pushed"
    if not catalog_json.exists():
        # A missing root catalog.json means the remote root is already broken.
        # The intermediate catalog.json files are reachable only by walking child
        # links from this root, so they are skipped too (Issue #547, #552).
        return f"catalog.json not found at {catalog_root} - remote catalog may be incomplete"
    return None


def _report_root_upload_dry_run(
    catalog_root: Path,
    root_metadata: list[Path],
    intermediate_files: list[Path],
    *,
    report: Report | None = None,
) -> None:
    """Print the root files a real run would upload.

    Args:
        catalog_root: Path to the catalog root directory.
        root_metadata: Root metadata files the run would sync.
        intermediate_files: Intermediate catalog files the run would upload.
        report: Receives each line of the run, with its level.
    """
    if (catalog_root / "README.md").exists():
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


async def _upload_root_files(
    store: ObjectStore,
    prefix: str,
    catalog_root: Path,
    root_metadata: list[Path],
    intermediate_files: list[Path],
    stats: dict[str, Any],
    root_etags: dict[str, str | None] | None = None,
    *,
    force: bool = False,
    report: Report | None = None,
) -> None:
    """Upload the root files in manifest-last order.

    versions.json goes last, so a reader never sees a manifest that names a file
    the store does not hold yet. Each root document is written under the ETag
    that push --all read before the first collection (#971).

    Args:
        store: Object store instance.
        prefix: Prefix in object storage.
        catalog_root: Path to the catalog root directory.
        root_metadata: Root metadata files to sync (Issue #426).
        intermediate_files: Intermediate catalog files (Issue #547, #552).
        stats: Running push counters. The function adds the file count to it.
        root_etags: The ETag of each root document, from ``_root_etags``.
            None writes them without a condition, and versions.json only if absent.
        force: If True, overwrite the root versions.json without a condition.
        report: Receives each line of the run, with its level.

    Raises:
        PushConflictError: If another writer changed the root versions.json.
    """
    root_etags = root_etags or {}

    async def put(path: Path) -> None:
        # The key is the catalog-relative path, not the basename. `_assets/brand.png`
        # must land under `_assets/` for the catalog's rel="icon" href to resolve.
        key = _target_key(catalog_root, prefix, path)
        await _put_file(store, key, path.read_bytes(), root_etags, report=report)
        stats["total_files"] += 1

    root_readme = catalog_root / "README.md"
    if root_readme.exists():
        await put(root_readme)
        tell(report, "success", "Uploaded README.md")

    for meta_file in root_metadata:
        await put(meta_file)
        tell(report, "detail", f" Synced {meta_file.relative_to(catalog_root).as_posix()}")
    if root_metadata:
        tell(report, "info", f"Synced {len(root_metadata)} root metadata file(s)")

    await put(catalog_root / "catalog.json")
    tell(report, "success", "Uploaded catalog.json")

    for inter_file in intermediate_files:
        await put(inter_file)
        tell(report, "detail", f" Uploaded {inter_file.relative_to(catalog_root).as_posix()}")
    if intermediate_files:
        tell(report, "info", f"Uploaded {len(intermediate_files)} intermediate catalog file(s)")

    root_versions = catalog_root / "versions.json"
    if root_versions.exists():
        key = _target_key(catalog_root, prefix, root_versions)
        await _put_manifest(
            store, key, root_versions.read_bytes(), root_etags.get(key), force=force
        )
        tell(report, "success", "Uploaded versions.json")
        stats["total_files"] += 1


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
    return meta.get("e_tag")


async def _push_all_upload_root_files(
    catalog_root: Path,
    destination: str,
    profile: str | None,
    region: str | None,
    dry_run: bool,
    stats: dict[str, Any],
    collections: list[str] | None = None,
    root_etags: dict[str, str | None] | None = None,
    *,
    force: bool = False,
    report: Report | None = None,
) -> bool:
    """Upload root-level files after all collections (Issue #357, #426, #547, #552).

    Uploads from catalog root (in order):
    1. README.md (documentation, optional)
    2. Root metadata files (style.json, thumbnails, etc.) - Issue #426
    3. catalog.json (STAC catalog metadata, required)
    4. Intermediate catalog files (catalog.json, README.md, AGENTS.md, ...) - Issue #547, #552, #905
    5. versions.json (manifest, required - uploaded LAST per manifest-last atomicity)

    These are uploaded AFTER all collections succeed.

    Args:
        catalog_root: Path to the catalog root directory.
        destination: Object storage URL the files go to.
        profile: Named credential profile. None uses the default credentials.
        region: Object store region. None lets the store resolve it.
        dry_run: If True, report the uploads and write nothing.
        stats: Running push counters. The function reads the per-collection
            outcome from it and adds the root-file counts to it.
        collections: Leaf collection ids (from ``discover_collections``), used to
            discover intermediate catalogs. None/empty means no intermediates.
        root_etags: The ETag of each root document before the push.
        force: If True, overwrite the root versions.json without a condition.
        report: Receives each line of the run, with its level.

    Returns True if uploads succeeded or were skipped, False if any failed.
    """
    catalog_json = catalog_root / "catalog.json"

    skip_reason = _root_upload_skip_reason(catalog_root, catalog_json, stats)
    if skip_reason is not None:
        tell(report, "warn", skip_reason)
        return True

    # Discover root metadata files (Issue #426)
    root_metadata = _discover_catalog_files(catalog_root, include_catalog_root=True, report=report)

    # Discover intermediate catalog files for nested collections (Issue #905)
    # (Issue #547, #552). Uploaded after root catalog.json, before versions.json.
    intermediate_files = _discover_intermediate_catalog_files(
        catalog_root, collections or [], report=report
    )

    if dry_run:
        _report_root_upload_dry_run(catalog_root, root_metadata, intermediate_files, report=report)
        return True

    try:
        store, prefix = setup_store(destination, profile=profile, region=region, report=report)
        await _upload_root_files(
            store,
            prefix,
            catalog_root,
            root_metadata,
            intermediate_files,
            stats,
            root_etags,
            force=force,
            report=report,
        )
        return True
    except Exception as e:
        tell(report, "error", f"Failed to upload root files: {e}")
        stats["errors"]["root_files"] = [str(e)]
        stats.setdefault("exceptions", {})["root_files"] = e
        return False


async def push_all_collections_async(  # noqa: PLR0913, PLR0914, PLR0915 - each transport option is threaded through each layer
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
    """Push all collections in a catalog to cloud storage asynchronously.

    Primary async implementation. Uses asyncio.gather() for concurrent
    collection pushes within a single event loop.

    Args:
        catalog_root: Path to the catalog root directory.
        destination: Object store URL (e.g., s3://bucket/prefix).
        force: If True, overwrite remote even if diverged.
        dry_run: If True, show what would be uploaded without uploading.
        profile: AWS profile name (for S3 only).
        region: AWS region (for S3 only). Overrides profile/env config.
        concurrency: Maximum concurrent collection pushes. None = auto-detect.
        file_concurrency: Maximum concurrent file uploads within each collection.
            None = use push_async default. (Maps to --concurrency CLI flag.)
        chunk_concurrency: Maximum concurrent chunks per file upload.
            None = use default (4). Total connections = file_concurrency × chunk_concurrency.
        adaptive: If True, use slow-start ramp-up for network-safe uploads (default: True).
        verbose: If True, show per-file upload details.
        verify: If True, each collection checks its skipped assets against
            the store. See ``push_async``.
        report: Receives each line of the run, with its level.

    Returns:
        PushAllResult with aggregate statistics and per-collection errors.

    Raises:
        ValueError: If catalog_root is not a valid catalog.
    """
    from portolan_cli.version_ops import check_backend_supports_push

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

    # The root document writes are conditional on the ETags read here, before
    # any collection writes (#971).
    root_etags = None
    if not dry_run and (catalog_root / "catalog.json").exists():
        try:
            store, prefix = setup_store(destination, profile=profile, region=region, report=report)
        except Exception:
            # The root upload sets up the store again and reports the error.
            root_etags = None
        else:
            local = [catalog_root / name for name in _ROOT_DOCUMENTS]
            keys = [_target_key(catalog_root, prefix, p) for p in local if p.exists()]
            root_etags = await _root_etags(store, prefix, keys, report=report)

    # A dry run sends no HEAD, so it has no verify counts.
    stats = _new_push_stats(VerifyReport() if verify and not dry_run else None)

    max_concurrent = (
        concurrency if concurrency is not None else min(total, get_default_concurrency())
    )
    max_concurrent = min(max_concurrent, total)

    tell(report, "info", f"Using concurrency: {max_concurrent}")

    # Semaphore for collection-level concurrency control
    semaphore = asyncio.Semaphore(max_concurrent)

    async def push_one(collection: str) -> tuple[str, PushResult | None, Exception | None]:
        """Push a single collection with semaphore control."""
        async with semaphore:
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
                )
                return (collection, result, None)
            except Exception as e:
                return (collection, None, e)

    # Run all collection pushes concurrently
    tasks = [push_one(coll) for coll in collections]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    # Process results
    for i, result in enumerate(results):
        if isinstance(result, BaseException):
            coll = collections[i]
            tell(report, "error", f"[{i + 1}/{total}] Failed {coll}: {result}")
            stats["failed"] += 1
            stats["errors"][coll] = [str(result)]
            stats["exceptions"][coll] = result
        elif isinstance(result, tuple):
            coll, push_result, err_msg = result
            _push_all_process_result(coll, push_result, err_msg, i + 1, total, stats, report=report)

    catalog_ok = await _push_all_upload_root_files(
        catalog_root,
        destination,
        profile,
        region,
        dry_run,
        stats,
        collections,
        root_etags,
        force=force,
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
    """Push all collections in a catalog to cloud storage (sync wrapper).

    This is a thin wrapper around `push_all_collections_async()` for
    backward compatibility. All logic is in the async implementation.

    Args:
        catalog_root: Path to the catalog root directory.
        destination: Object store URL (e.g., s3://bucket/prefix).
        force: If True, overwrite remote even if diverged.
        dry_run: If True, show what would be uploaded without uploading.
        profile: AWS profile name (for S3 only).
        region: AWS region (for S3 only). Overrides profile/env config.
        workers: Number of parallel workers. None = auto-detect, 1 = sequential.
            (Maps to 'concurrency' in async implementation.)
        file_concurrency: Passed to ``push_all_collections_async``.
        chunk_concurrency: Passed to ``push_all_collections_async``.
        adaptive: Passed to ``push_all_collections_async``.
        verbose: Passed to ``push_all_collections_async``.
        max_connections: Maximum total concurrent connections. If set, adjusts
            file_concurrency and chunk_concurrency to stay within limit.
        verify: Passed to ``push_all_collections_async``.
        report: Passed to ``push_all_collections_async``.

    Returns:
        PushAllResult with aggregate statistics and per-collection errors.

    Raises:
        ValueError: If catalog_root is not a valid catalog.
    """
    from portolan_cli.async_utils import (
        adjust_concurrency_for_max_connections,
        get_default_chunk_concurrency,
        get_default_concurrency,
    )

    # Apply max_connections limit if specified
    # CRITICAL (Issue #344): Divide max_connections by worker count to get
    # per-collection budget. Otherwise workers=4 with max_connections=32
    # would actually run 4 × 32 = 128 connections.
    effective_file_conc = file_concurrency or get_default_concurrency()
    effective_chunk_conc = chunk_concurrency or get_default_chunk_concurrency()

    if max_connections is not None:
        # Compute effective worker count for budget calculation
        # workers=None means auto-detect, which uses min(total_collections, default_concurrency)
        # We use default_concurrency (8) as a conservative estimate when workers is None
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
    """Apply the ``max_connections`` cap to the push concurrency (#344).

    Returns:
        The effective file concurrency and chunk concurrency.
    """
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
    """Run ``portolan push``: push one collection, or every collection.

    The options match the command. ``profile`` and ``region`` are the
    resolved settings, not the raw flags.

    Args:
        catalog_root: Path to the catalog root.
        destination: Object store URL (e.g., s3://bucket/prefix).
        collection: Collection to push. None pushes every collection.
        force: If True, overwrite the remote even if it diverged.
        dry_run: If True, list what a push would upload, with no network I/O.
        profile: AWS profile name (for S3 only).
        region: AWS region (for S3 only).
        workers: Parallel collection pushes. Only a catalog-wide push uses it.
        concurrency: Maximum concurrent file uploads within each collection.
        chunk_concurrency: Maximum concurrent chunks per file upload.
        max_connections: Cap on the total concurrent connections.
        adaptive: If True, ramp the concurrency up from a slow start.
        verify: If True, check each skipped asset against the store.
        verbose: If True, report each uploaded file in place of the bar.
        show_progress: If True, draw a progress bar on a terminal.
        report: Receives each line of the run, with its level. Without it,
            the lines go to the log.

    Returns:
        A PushResult for one collection, or a PushAllResult for every
        collection. A failed push returns ``success=False``.

    Raises:
        NotImplementedError: If the backend of a target collection does not
            support a file-based push. A dry run does not check this.
        FileNotFoundError: If the catalog or the versions.json is absent.
        ValueError: If the destination URL is invalid.
        PushConflictError: If the remote diverged and ``force`` is False.
        PushVerifyError: If a ``verify`` HEAD fails.
    """
    from portolan_cli.version_ops import check_backend_supports_push

    # A collection with another backend has no file manifest to publish, or a
    # stale one. Refuse before either push path writes. Only a built backend
    # answers, and an Iceberg backend opens its catalog when it is built. A
    # dry run does no I/O and writes nothing, so it skips the check. The
    # command checks the backend itself first, for a dry run too.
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
