"""Read a remote catalog over the object store and clone it."""

from __future__ import annotations

import asyncio
import json
import posixpath
import tempfile
from dataclasses import dataclass, field
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote, urlsplit, urlunsplit
from urllib.request import url2pathname

from portolan_cli.catalog import init_catalog, intermediate_catalog_ids
from portolan_cli.sync.download import download_file
from portolan_cli.sync.pull import (
    PullResult,
    UnpublishedPathError,
    _PullWriter,
    _update_root_index,
    _warn_refused,
    pull,
)
from portolan_cli.sync.pull_plan import PullPlan
from portolan_cli.sync.pull_plan import safe_path as _validate_safe_path
from portolan_cli.sync.remote_record import (
    RemoteRecord,
    safe_remote_logs,
    safe_remote_message,
    safe_remote_report,
    safe_remote_url,
)
from portolan_cli.sync.report import Report, silent
from portolan_cli.sync.upload import join_remote_url
from portolan_core.errors import ConfigError
from portolan_core.json_io import json_bytes
from portolan_core.stac_links import file_href, validate_stac_document
from portolan_core.versions import read_versions

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

_MIN_URL_PARTS = 3

# URL Parsing Utilities


def infer_local_path_from_url(remote_url: str) -> Path:
    """Infer local directory name from a remote catalog URL."""
    url = safe_remote_url(remote_url)
    if remote_url.casefold().startswith(("http://", "https://")):
        parsed = urlsplit(url)
        url = urlunsplit(parsed._replace(query="", fragment=""))
    url = url.rstrip("/")

    # Split by '/' and get last non-empty component
    parts = url.split("/")

    # Filter out empty parts (from multiple slashes)
    parts = [p for p in parts if p]

    # Need at least scheme://bucket/catalog, such as ['s3:', '', 'bucket', 'catalog'].
    if len(parts) < _MIN_URL_PARTS:
        raise ValueError(
            f"Cannot infer local path from URL: {url}. "
            "URL must include a catalog name (e.g., s3://bucket/catalog-name)."
        )

    catalog_name = parts[-1]

    # The last part should not be empty or just the bucket
    if not catalog_name or catalog_name.endswith(":"):
        raise ValueError(
            f"Cannot infer local path from URL: {url}. "
            "URL must include a catalog name (e.g., s3://bucket/catalog-name)."
        )

    return Path(catalog_name)


# Remote Catalog Fetching


def _fetch_remote_catalog_json(
    remote_url: str,
    *,
    profile: str | None = None,
    report: Report = silent,
) -> dict[str, Any]:
    """Fetch and parse catalog.json from a remote catalog."""
    report = safe_remote_report(remote_url, report)
    # Build remote catalog.json path
    catalog_url = join_remote_url(remote_url, "catalog.json")

    # Download to temp file
    with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tmp:
        tmp_path = Path(tmp.name)

    try:
        with safe_remote_logs(remote_url):
            result = download_file(
                source=catalog_url,
                destination=tmp_path,
                profile=profile,
                report=report,
            )

        if not result.success:
            error_msgs = (
                ", ".join(f"{path}: {exc}" for path, exc in result.errors)
                if result.errors
                else "Unknown error"
            )
            raise CloneError(
                f"Failed to fetch remote catalog.json: {safe_remote_message(remote_url, error_msgs)}"
            )

        # Parse the downloaded file
        with Path(tmp_path).open(encoding="utf-8") as f:
            return validate_stac_document(json.load(f), "Catalog")

    except (ValueError, RecursionError) as e:
        raise CloneError(
            f"Failed to parse {safe_remote_url(catalog_url)}: {safe_remote_message(remote_url, str(e))}"
        ) from None

    except ConfigError:
        raise
    except Exception as error:
        raise CloneError(safe_remote_message(remote_url, str(error))) from None
    finally:
        # Clean up temp file
        if tmp_path.exists():
            tmp_path.unlink()


def list_remote_collections(
    remote_url: str,
    *,
    profile: str | None = None,
    max_depth: int = 10,
    report: Report = silent,
    local_root: Path | None = None,
    refused: set[str] | None = None,
) -> list[str]:
    """List all collections available in a remote catalog."""

    async def fetch(url: str) -> dict[str, Any]:
        return await asyncio.to_thread(
            _fetch_remote_catalog_json, url, profile=profile, report=report
        )

    return asyncio.run(
        list_remote_collections_async(
            remote_url,
            fetch,
            max_depth=max_depth,
            report=report,
            local_root=local_root,
            refused=refused,
        )
    )


async def list_remote_collections_async(
    remote_url: str,
    fetch_catalog: Callable[[str], Awaitable[dict[str, Any]]],
    *,
    max_depth: int | None = 10,
    report: Report = silent,
    local_root: Path | None = None,
    refused: set[str] | None = None,
    contained_only: bool = False,
) -> list[str]:
    """Walk the catalog using the caller's remote document source."""
    # Track visited URLs to detect circular references
    visited_urls: set[str] = set()

    refused_paths = set() if refused is None else refused
    collections = await _list_remote_collections_recursive(
        remote_url=remote_url,
        fetch_catalog=fetch_catalog,
        root_url=remote_url,
        contained_only=contained_only,
        max_depth=max_depth,
        current_depth=0,
        visited_urls=visited_urls,
        path_prefix="",  # Start with empty prefix at root
        report=report,
        local_root=local_root,
        refused=refused_paths,
    )
    if refused is None:
        _warn_refused(refused_paths, report)
    return collections


def _resolve_href(base_url: str, href: str) -> str:
    """Resolve a potentially relative href against a base URL."""
    # If href is already absolute (has scheme), return as-is
    if "://" in href:
        return href

    if base_url.casefold().startswith(("http://", "https://")):
        parts = urlsplit(join_remote_url(base_url, href))
        return urlunsplit(parts._replace(path=posixpath.normpath(parts.path)))

    # Handle relative paths
    # Strip trailing slash from base
    base = base_url.rstrip("/")

    # Handle "./" prefix
    href = posixpath.normpath(href)

    # Handle "../" prefix
    while href.startswith("../"):
        href = href[3:]
        # Go up one directory in base
        if "/" in base:
            base = base.rsplit("/", 1)[0]

    return f"{base}/{href}"


def _extract_catalog_url_from_href(base_url: str, href: str) -> str:
    """Extract the catalog directory URL from a catalog.json href."""
    full_url = _resolve_href(base_url, href)

    if full_url.casefold().startswith(("http://", "https://")):
        parts = urlsplit(full_url)
        path = parts.path.removesuffix("catalog.json").rstrip("/")
        return urlunsplit(parts._replace(path=path))

    # Remove the catalog.json suffix to get the catalog directory
    if full_url.endswith("/catalog.json"):
        return full_url[: -len("/catalog.json")]
    if full_url.endswith("catalog.json"):
        return full_url[: -len("catalog.json")].rstrip("/")

    return full_url


def _collection_href_name(remote_url: str, href: str) -> str:
    """Use URL paths for HTTP names, keeping literal object-store hrefs intact."""
    if href.casefold().startswith(("http://", "https://")):
        parts = urlsplit(safe_remote_url(href))
        return urlunsplit(parts._replace(query="", fragment=""))
    if remote_url.casefold().startswith(("http://", "https://")) and "://" not in href:
        return urlsplit(href).path
    return href


def _relative_child_href(root_url: str, directory: str, href: str) -> str | None:
    name = _collection_href_name(root_url, href)
    if "://" not in name:
        return name
    base = _collection_href_name(root_url, root_url).rstrip("/")
    if not name.startswith(f"{base}/"):
        return None
    return posixpath.relpath(name.removeprefix(f"{base}/"), directory or ".")


def _relative_document_hrefs(
    document: dict[str, Any], rel: str, *, root: Path | None = None, remote_url: str = ""
) -> dict[str, Any]:
    """Normalize absolute hrefs contained by this catalog, leaving external references intact."""
    directory = posixpath.dirname(rel) or "."
    base = urlsplit(safe_remote_url(remote_url))

    def relative(href: str) -> str:
        parts = urlsplit(href)
        if base.scheme in {"s3", "gs", "az"} and parts.scheme == base.scheme and "://" in href:
            if href.rstrip("/") == remote_url.rstrip("/"):
                return href
            contained = _relative_child_href(remote_url, directory, href)
            return contained if contained is not None else href
        if parts.scheme and (parts.scheme, parts.netloc.rsplit("@", 1)[-1].casefold()) == (
            base.scheme,
            base.netloc.casefold(),
        ):
            path = posixpath.normpath(unquote(parts.path))
            prefix = posixpath.normpath(unquote(base.path) or "/").rstrip("/")
            if path.startswith(f"{prefix}/"):
                return quote(
                    posixpath.relpath(path.removeprefix(f"{prefix}/"), directory), safe="/"
                )
        if root is None:
            return href
        local_file = not parts.netloc and (
            (not parts.scheme and parts.path.startswith("/")) or PureWindowsPath(href).is_absolute()
        )
        file_uri = parts.scheme == "file" and parts.netloc in ("", "localhost")
        if local_file or file_uri:
            try:
                path = unquote(href) if local_file else url2pathname(parts.path)
            except OSError:
                return href
            target = Path(path)
            if not target.is_absolute():
                return href
            target = target.resolve()
            if target.is_relative_to(root.resolve()):
                return quote(
                    posixpath.relpath(target.relative_to(root.resolve()).as_posix(), directory),
                    safe="/",
                )
        return href

    def normalize(entry: Any) -> Any:
        if isinstance(entry, dict) and isinstance(entry.get("href"), str):
            try:
                return {**entry, "href": relative(entry["href"])}
            except ValueError:
                return entry
        return entry

    links, assets = document.get("links"), document.get("assets")
    return {
        **document,
        "links": [normalize(link) for link in links] if isinstance(links, list) else links,
        "assets": {name: normalize(asset) for name, asset in assets.items()}
        if isinstance(assets, dict)
        else assets,
    }


async def _list_remote_collections_recursive(
    remote_url: str,
    *,
    fetch_catalog: Callable[[str], Awaitable[dict[str, Any]]],
    root_url: str,
    contained_only: bool,
    max_depth: int | None,
    current_depth: int,
    visited_urls: set[str],
    path_prefix: str = "",
    report: Report = silent,
    local_root: Path | None = None,
    refused: set[str],
) -> list[str]:
    """Recursively list collections from a catalog and its subcatalogs."""
    normalized_url = _collection_href_name(remote_url, remote_url).rstrip("/")
    if normalized_url in visited_urls:
        return []
    if max_depth is not None and current_depth >= max_depth:
        report(
            "warn", f"Maximum catalog depth ({max_depth}) reached at {safe_remote_url(remote_url)}"
        )
        return []
    visited_urls.add(normalized_url)

    catalog_data = await fetch_catalog(remote_url)
    collections: list[str] = []
    for link in catalog_data.get("links", []):
        if link.get("rel") != "child" or not (href := link.get("href")):
            continue
        relative = _relative_child_href(root_url, path_prefix, href)
        if relative is None:
            if contained_only:
                continue
            name = _collection_href_name(remote_url, href).rstrip("/")
            relative = (
                "/".join(name.split("/")[-2:]) if name.endswith(".json") else name.split("/")[-1]
            )
        if remote_url.casefold().startswith(("http://", "https://")):
            relative = unquote(relative)
        rel = posixpath.normpath(posixpath.join(path_prefix, relative))
        try:
            if local_root is not None:
                _validate_safe_path(local_root, unquote(rel))
            elif rel.startswith(("../", "/")) or rel == "..":
                raise ValueError(f"Child link escapes the catalog: {rel}")
        except UnpublishedPathError:
            refused.add(rel)
            continue
        except ValueError as error:
            raise CloneError(f"Invalid child link {rel}: {error}") from None

        if posixpath.basename(rel) == "catalog.json":
            nested = await _list_remote_collections_recursive(
                remote_url=_extract_catalog_url_from_href(remote_url, href),
                fetch_catalog=fetch_catalog,
                root_url=root_url,
                contained_only=contained_only,
                max_depth=max_depth,
                current_depth=current_depth + 1,
                visited_urls=visited_urls,
                path_prefix=posixpath.dirname(rel),
                report=report,
                local_root=local_root,
                refused=refused,
            )
            collections.extend(nested)
        else:
            collection = (
                posixpath.dirname(rel) if posixpath.basename(rel) == "collection.json" else rel
            )
            if collection:
                collections.append(collection)
    return collections


@dataclass
class CloneResult:
    """Result of a clone operation."""

    success: bool
    pull_result: PullResult | None
    local_path: Path
    errors: list[str] = field(default_factory=list)
    collections_cloned: list[str] = field(default_factory=list)
    total_files_downloaded: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of a successful ``portolan clone``."""
        data: dict[str, Any] = {
            "local_path": str(self.local_path),
            "collections_cloned": self.collections_cloned,
            "total_files_downloaded": self.total_files_downloaded,
        }
        if self.pull_result is not None:
            data["pull"] = {
                "files_downloaded": self.pull_result.files_downloaded,
                "remote_version": self.pull_result.remote_version,
            }
        return data


class CloneError(Exception):
    """Exception raised when clone fails."""


def _drop_missing_child_links(writer: _PullWriter, collections: list[str]) -> None:
    """Drop each child link of a cloned catalog.json that the clone cannot resolve."""
    ids = {"", *(i for coll in collections for i in intermediate_catalog_ids(coll))}
    for path in (writer.root / catalog_id / "catalog.json" for catalog_id in sorted(ids)):
        if not path.is_file():
            continue
        document = json.loads(path.read_text(encoding="utf-8"))
        links = document.get("links", [])
        kept = []
        for link in links:
            href = str(link.get("href", ""))
            if link.get("rel") != "child":
                kept.append(link)
                continue
            name = _relative_child_href(
                writer.remote_url, path.parent.relative_to(writer.root).as_posix(), href
            )
            if name is None:
                kept.append({**link, "href": safe_remote_url(href)})
                continue
            if writer.remote_url.casefold().startswith(("http://", "https://")):
                name = unquote(name)
            if (path.parent / name).is_file():
                kept.append({**link, "href": file_href(name)} if name != href else link)
        if kept != links:
            document["links"] = kept
            writer.write(path.relative_to(writer.root).as_posix(), json_bytes(document), "Catalog")
    writer.finish()


def _safe_collections(
    local_path: Path, collections: list[str], errors: list[str], refused: set[str]
) -> list[str]:
    """Keep the collections whose manifests can be written below the clone root."""
    allowed = []
    for collection in collections:
        try:
            _validate_safe_path(local_path, f"{collection}/versions.json")
        except UnpublishedPathError as e:
            refused.add(str(e))
        except ValueError as e:
            errors.append(str(e))
        else:
            allowed.append(collection)
    return allowed


def _finish_clone(
    local_path: Path,
    remote_url: str,
    plan: PullPlan,
    collections: list[str],
    accepted: list[str],
    report: Report,
) -> None:
    writer = _PullWriter(
        local_path, remote_url, RemoteRecord(local_path, remote_url), report, plan=plan
    )
    try:
        _drop_missing_child_links(writer, collections)
        for collection in accepted:
            manifest = local_path / collection / "versions.json"
            if manifest.is_file():
                _update_root_index(writer, collection, read_versions(manifest))
    finally:
        writer.finish()


def clone(  # noqa: PLR0912, PLR0915 - one ordered clone sequence
    remote_url: str,
    local_path: Path,
    collection: str | None = None,
    *,
    profile: str | None = None,
    report: Report = silent,
    show_progress: bool = False,
) -> CloneResult:
    """Clone a remote catalog to a local directory."""
    report = safe_remote_report(remote_url, report)

    errors: list[str] = []
    collections_cloned: list[str] = []
    total_files: int = 0
    refused: set[str] = set()

    if local_path.exists() and (not local_path.is_dir() or any(local_path.iterdir())):
        error_msg = f"Target directory is not empty: {local_path}"
        report("error", error_msg)
        return CloneResult(
            success=False,
            pull_result=None,
            local_path=local_path,
            errors=[error_msg],
        )

    # Determine which collections to clone
    if collection is None:
        # Clone all collections - fetch remote catalog to discover them
        report("info", "Discovering remote collections...")
        try:
            collections_to_clone = list_remote_collections(
                remote_url, profile=profile, report=report, local_root=local_path, refused=refused
            )
        except CloneError as e:
            _warn_refused(refused, report)
            error_msg = str(e)
            report("error", error_msg)
            return CloneResult(
                success=False,
                pull_result=None,
                local_path=local_path,
                errors=[error_msg],
            )

        if not collections_to_clone:
            _warn_refused(refused, report)
            error_msg = f"Remote catalog has no collections to clone: {safe_remote_url(remote_url)}"
            report("error", error_msg)
            return CloneResult(
                success=False,
                pull_result=None,
                local_path=local_path,
                errors=[error_msg],
            )

        report(
            "info",
            f"Found {len(collections_to_clone)} collection(s): {', '.join(collections_to_clone)}",
        )
    else:
        collections_to_clone = [collection]

    collections_to_clone = _safe_collections(local_path, collections_to_clone, errors, refused)
    if not collections_to_clone:
        _warn_refused(refused, report)
        error_msg = "No allowed collections to clone"
        report("error", error_msg)
        return CloneResult(False, None, local_path, [*errors, error_msg])

    # Create target directory
    report("info", f"Cloning to {local_path}...")
    local_path.mkdir(parents=True, exist_ok=True)

    # Initialize catalog
    report("info", "Initializing catalog...")
    try:
        safe_url = safe_remote_url(remote_url)
        init_catalog(
            local_path,
            title=f"Clone of {safe_url}",
            description=f"Cloned from {safe_url}",
            # No license here: each cloned collection.json arrives carrying the
            # license the publisher set, and a local default would misstate it.
            license_id=None,
        )
    except Exception as e:
        _warn_refused(refused, report)
        error_msg = safe_remote_message(remote_url, f"Failed to initialize catalog: {e}")
        errors.append(error_msg)
        report("error", error_msg)
        return CloneResult(
            success=False,
            pull_result=None,
            local_path=local_path,
            errors=errors,
        )

    # Pull each collection
    last_pull_result: PullResult | None = None

    plan = PullPlan(local_path, collections_to_clone, refused)
    for index, coll in enumerate(collections_to_clone):
        plan.collections = collections_to_clone[index:]
        report("info", f"Pulling collection '{coll}' from {safe_remote_url(remote_url)}...")
        try:
            pull_result = pull(
                remote_url=remote_url,
                local_root=local_path,
                collection=coll,
                force=False,  # No local changes to force-overwrite
                dry_run=False,
                profile=profile,
                stac_tree=True,
                refused=refused,
                plan=plan,
                report=report,
                show_progress=show_progress,
            )

            if not pull_result.success:
                # Check if remote doesn't exist
                if pull_result.remote_not_found is True:
                    error_msg = (
                        f"Remote collection '{coll}' not found at {safe_remote_url(remote_url)}"
                    )
                else:
                    detail = f": {pull_result.error}" if pull_result.error else ""
                    error_msg = f"Pull failed for collection '{coll}'{detail}"
                errors.append(error_msg)
                report("error", error_msg)
                # Continue with other collections instead of failing immediately
                continue

            collections_cloned.append(coll)
            total_files += pull_result.files_downloaded
            last_pull_result = pull_result
            report("detail", f"Cloned {pull_result.files_downloaded} file(s) from '{coll}'")

        except ConfigError:
            raise
        except Exception as e:
            error_msg = (
                f"Clone failed for collection '{coll}': {safe_remote_message(remote_url, str(e))}"
            )
            errors.append(error_msg)
            report("error", error_msg)
            # Continue with other collections
            continue

    _warn_refused(refused, report)
    try:
        _finish_clone(
            local_path, remote_url, plan, collections_to_clone, collections_cloned, report
        )
    except (ValueError, OSError) as error:
        message = safe_remote_message(remote_url, str(error))
        errors.append(message)
        report("error", message)

    # Determine overall success
    if not collections_cloned:
        # No collections were successfully cloned
        return CloneResult(
            success=False,
            pull_result=last_pull_result,
            local_path=local_path,
            errors=errors,
            collections_cloned=[],
            total_files_downloaded=0,
        )

    # At least some collections succeeded
    if errors:
        # Partial success
        report(
            "warn",
            f"Cloned {len(collections_cloned)}/{len(collections_to_clone)} collections with errors",
        )
        return CloneResult(
            success=False,  # Partial failure is still failure
            pull_result=last_pull_result,
            local_path=local_path,
            errors=errors,
            collections_cloned=collections_cloned,
            total_files_downloaded=total_files,
        )

    # Full success
    report(
        "success",
        f"Cloned {total_files} file(s) from {len(collections_cloned)} collection(s) to {local_path}",
    )

    return CloneResult(
        success=True,
        pull_result=last_pull_result,
        local_path=local_path,
        errors=[],
        collections_cloned=collections_cloned,
        total_files_downloaded=total_files,
    )
