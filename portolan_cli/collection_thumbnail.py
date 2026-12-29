"""Collection-level thumbnail assets."""

from __future__ import annotations

import json
import logging
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any

from portolan_cli.formats import is_geoparquet, run_scope
from portolan_cli.input_hardening import InputValidationError
from portolan_cli.stac_parquet import sync_file_extension
from portolan_core import extension_registry as _reg
from portolan_core.checksums import compute_checksum, multihash_sha256
from portolan_core.constants import ROLE_THUMBNAIL
from portolan_core.json_io import write_json_atomic
from portolan_core.trace import span
from portolan_core.versions import track_generated_assets

if TYPE_CHECKING:
    from collections.abc import Callable

    from portolan_core.config import ConfigSource
    from portolan_core.run_state import RunState
from portolan_cli.report import emit
from portolan_cli.viz.thumbnail import (
    generate_vector_thumbnail,
    get_thumbnail_config,
    is_generated_thumbnail,
    thumbnail_path_for,
)

logger = logging.getLogger(__name__)

#: The canonical asset key. STAC consumers find a thumbnail by role, but a
#: well-known key keeps collection.json readable and matches the item-level
#: convention in ``preparation._ROLE_KEYS``.
THUMBNAIL_ASSET_KEY = ROLE_THUMBNAIL

#: Extensions that may serve as a thumbnail, per rashid's ``_THUMBNAIL_TYPES``.
#: Sourced from the extension registry so media types stay single-sourced.
_MEDIA_TYPE_MAP: dict[str, str] = _reg.field_map("media_type")
_THUMBNAIL_SUFFIXES = (".png", ".jpg", ".jpeg", ".webp")

#: Filenames we are willing to adopt. Deliberately a short list of conventions
#: rather than "any image": a legend or a logo dropped in a collection directory
#: must never be promoted to the collection's thumbnail.
_ADOPTABLE_STEMS = ("thumbnail", "preview")

#: Media types that make a collection geospatial on sight. A ``.parquet`` needs
#: a schema read instead, because a tabular Parquet carries no geometry and
#: ``PTL-VIZ-001`` skips it.
_SPATIAL_SUFFIXES = (".pmtiles", ".fgb", ".gpkg", ".shp", ".gdb", ".tif", ".tiff", ".copc.laz")


def _load_collection(collection_path: Path) -> dict[str, Any] | None:
    """Read collection.json, or None when it is absent or unreadable."""
    collection_json = collection_path / "collection.json"
    if not collection_json.exists():
        return None
    try:
        data: dict[str, Any] = json.loads(collection_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.debug("Cannot read %s: %s", collection_json, exc)
        return None
    return data


def _media_type_for(path: Path) -> str:
    return _MEDIA_TYPE_MAP.get(path.suffix.lower(), "application/octet-stream")


def _thumbnail_href(collection_path: Path, thumbnail_path: Path) -> str:
    """Return a thumbnail's collection-relative href, requiring collection ownership."""
    try:
        return thumbnail_path.resolve().relative_to(collection_path.resolve()).as_posix()
    except (OSError, ValueError) as error:
        raise InputValidationError(
            f"Thumbnail '{thumbnail_path}' is outside {collection_path}"
        ) from error


def register_collection_thumbnail(
    collection_path: Path,
    thumbnail_path: Path,
    *,
    title: str | None = None,
    state: RunState | None = None,
) -> bool:
    """Register ``thumbnail_path`` as the collection's thumbnail asset."""
    collection_json = collection_path / "collection.json"
    data = _load_collection(collection_path)
    if data is None:
        return False

    # Resolve both sides so a symlinked catalog (macOS /var) passes the containment check.
    try:
        href = _thumbnail_href(collection_path, thumbnail_path)
    except InputValidationError:
        logger.debug("%s is outside %s; not registering", thumbnail_path, collection_path)
        return False

    asset: dict[str, Any] = {
        "href": f"./{href}",
        "type": _media_type_for(thumbnail_path),
        "roles": [ROLE_THUMBNAIL],
    }
    if title:
        asset["title"] = title
    try:
        asset["file:size"] = thumbnail_path.stat().st_size
        checksum = state.checksum(thumbnail_path) if state else compute_checksum(thumbnail_path)
        asset["file:checksum"] = multihash_sha256(checksum)
    except (OSError, ValueError) as exc:
        # Size and checksum are a PTL-AST-003 warning, not an error. Registering
        # the asset without them beats registering nothing.
        logger.debug("Cannot stat or checksum %s: %s", thumbnail_path, exc)

    assets = data.setdefault("assets", {})
    assets[THUMBNAIL_ASSET_KEY] = asset
    sync_file_extension(data, assets, collection_json)
    write_json_atomic(collection_json, data)
    return True


def _has_thumbnail_asset(data: dict[str, Any]) -> bool:
    return any(
        ROLE_THUMBNAIL in asset.get("roles", []) for asset in data.get("assets", {}).values()
    )


def _claimed_hrefs(data: dict[str, Any]) -> set[str]:
    """Every href spoken for by a non-thumbnail asset, collection-relative."""
    claimed: set[str] = set()
    for asset in data.get("assets", {}).values():
        if ROLE_THUMBNAIL in asset.get("roles", []):
            continue
        href = asset.get("href", "")
        if href:
            claimed.add(PurePath(href.removeprefix("./")).as_posix())
    return claimed


def _is_generated(path: Path) -> bool:
    """True for the ``{stem}.thumb.{ext}`` name ``thumbnail_path_for`` writes."""
    return is_generated_thumbnail(path.name)


def _is_adoptable(path: Path) -> bool:
    """True for the filenames the CLI, a human, or the MapLibre skill produce."""
    if path.suffix.lower() not in _THUMBNAIL_SUFFIXES:
        return False
    if _is_generated(path):
        return True
    return path.stem.lower() in _ADOPTABLE_STEMS


def _find_adoptable_image(
    collection_path: Path, data: dict[str, Any], *, skip_generated: bool = False
) -> Path | None:
    """The conventionally named image to adopt, if the collection holds one."""
    claimed = _claimed_hrefs(data)
    candidates = sorted(
        p
        for p in collection_path.iterdir()
        if p.is_file()
        and _is_adoptable(p)
        and not (skip_generated and _is_generated(p))
        and PurePath(p.relative_to(collection_path)).as_posix() not in claimed
    )
    return candidates[0] if candidates else None


def _item_paths(collection_path: Path, data: dict[str, Any]) -> list[Path]:
    """Resolve the collection's item links to paths on disk."""
    items: list[Path] = []
    for link in data.get("links", []):
        if link.get("rel") != "item":
            continue
        href = link.get("href", "")
        if not href:
            continue
        candidate = (collection_path / href.removeprefix("./")).resolve()
        if candidate.exists():
            items.append(candidate)
    return items


def _find_item_thumbnail(collection_path: Path, data: dict[str, Any]) -> Path | None:
    """The sidecar `add` already writes beside a converted COG."""
    for item_json in _item_paths(collection_path, data):
        try:
            item: dict[str, Any] = json.loads(item_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for asset in item.get("assets", {}).values():
            if ROLE_THUMBNAIL not in asset.get("roles", []):
                continue
            href = str(asset.get("href", "")).removeprefix("./")
            candidate = item_json.parent / href
            if candidate.exists():
                return candidate
    return None


def _collection_data_assets(collection_path: Path, data: dict[str, Any]) -> list[Path]:
    paths: list[Path] = []
    for asset in data.get("assets", {}).values():
        roles = asset.get("roles", [])
        if roles and "data" not in roles:
            continue
        href = asset.get("href", "").removeprefix("./")
        if not href:
            continue
        candidate = collection_path / href
        if candidate.exists():
            paths.append(candidate)
    return paths


def _find_geoparquet(collection_path: Path, data: dict[str, Any]) -> Path | None:
    """The GeoParquet to draw, preferring a collection-level asset over an item."""
    for path in _collection_data_assets(collection_path, data):
        if path.suffix.lower() == ".parquet" and is_geoparquet(path):
            return path
    for item_json in _item_paths(collection_path, data):
        try:
            item: dict[str, Any] = json.loads(item_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for asset in item.get("assets", {}).values():
            href = str(asset.get("href", "")).removeprefix("./")
            candidate = item_json.parent / href
            if (
                candidate.suffix.lower() == ".parquet"
                and candidate.exists()
                and is_geoparquet(candidate)
            ):
                return candidate
    return None


def _is_geospatial(collection_path: Path, data: dict[str, Any]) -> bool:
    """Mirror rashid's positive-signal test, cheaply and from disk."""
    for path in _collection_data_assets(collection_path, data):
        suffix = path.suffix.lower()
        if suffix == ".parquet":
            if is_geoparquet(path):
                return True
        elif suffix in _SPATIAL_SUFFIXES:
            return True
    for item_json in _item_paths(collection_path, data):
        try:
            item: dict[str, Any] = json.loads(item_json.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if item.get("geometry") is not None:
            return True
    return False


def _find_source(
    collection_path: Path, data: dict[str, Any], *, force: bool = False
) -> tuple[Path, str] | None:
    """Pick the thumbnail source without drawing anything."""
    adopted = _find_adoptable_image(collection_path, data, skip_generated=force)
    if adopted is not None:
        return adopted, "adopt"

    item_thumb = _find_item_thumbnail(collection_path, data)
    if item_thumb is not None:
        return item_thumb, "item"

    geoparquet = _find_geoparquet(collection_path, data)
    if geoparquet is None:
        return None
    return geoparquet, "render"


def _resolve_for_collection(
    collection_path: Path,
    catalog_root: Path,
    data: dict[str, Any],
    *,
    force: bool = False,
    state: ConfigSource | None = None,
    validate_destination: Callable[[Path], None] | None = None,
) -> tuple[Path, bool] | None:
    """Return (thumbnail path, was_rendered), or None when there is nothing to do."""
    source = _find_source(collection_path, data, force=force)
    if source is None:
        return None
    path, kind = source
    if kind != "render":
        return path, False

    from portolan_cli.viz.pmtiles import _discover_style_for_thumbnail

    destination = thumbnail_path_for(path)
    _thumbnail_href(collection_path, destination)
    if validate_destination is not None:
        validate_destination(destination)
    rendered = generate_vector_thumbnail(
        pmtiles_path=None,
        geoparquet_path=path,
        config=get_thumbnail_config(catalog_root, state=state),
        style_path=_discover_style_for_thumbnail(collection_path),
    )
    if rendered is None:
        emit("warn", f"No thumbnail for {collection_path.name}: {path.name} did not render")
        return None
    return rendered, True


def _thumbnails_wanted(
    catalog_root: Path, generate: bool | None, state: ConfigSource | None = None
) -> bool:
    """Resolve ``--thumbnails/--no-thumbnails`` against the catalog setting."""
    if generate is not None:
        return generate
    return get_thumbnail_config(catalog_root, state=state).enabled


def would_generate_thumbnail(
    collection_path: Path,
    catalog_root: Path,
    *,
    generate: bool | None = None,
    state: ConfigSource | None = None,
) -> bool:
    """True when :func:`ensure_collection_thumbnail` would register something.

    Runs every gate except the render itself, so a dry run and a real run agree.
    """
    if not _thumbnails_wanted(catalog_root, generate, state):
        return False
    data = _load_collection(collection_path)
    if data is None or _has_thumbnail_asset(data):
        return False
    if not _is_geospatial(collection_path, data):
        return False
    return _find_source(collection_path, data) is not None


def ensure_collection_thumbnail(
    collection_path: Path,
    catalog_root: Path,
    *,
    generate: bool | None = None,
    force: bool = False,
    amend_latest: bool = False,
    state: RunState | None = None,
    validate_destination: Callable[[Path], None] | None = None,
) -> Path | None:
    """Give one collection a thumbnail asset, if it needs and can have one."""
    if not _thumbnails_wanted(catalog_root, generate, state):
        return None
    data = _load_collection(collection_path)
    if data is None:
        return None
    if _has_thumbnail_asset(data) and not force:
        return None
    if not _is_geospatial(collection_path, data):
        return None

    try:
        resolved = _resolve_for_collection(
            collection_path,
            catalog_root,
            data,
            force=force,
            state=state,
            validate_destination=validate_destination,
        )
    except Exception as exc:
        if validate_destination is not None and isinstance(exc, InputValidationError):
            raise
        emit("warn", f"Thumbnail generation failed for {collection_path.name}: {exc}")
        return None
    if resolved is None:
        return None

    thumbnail, was_rendered = resolved
    if not register_collection_thumbnail(collection_path, thumbnail, state=state):
        return None

    try:
        track_generated_assets(
            collection_path,
            [thumbnail],
            catalog_root,
            message=f"{'Generated' if was_rendered else 'Registered'} thumbnail: {thumbnail.name}",
            only_if_missing=not force,
            amend_latest=amend_latest,
            state=state,
        )
    except Exception as exc:
        emit("warn", f"Failed to track {thumbnail.name} in versions.json: {exc}")

    # A detail line. The CLI shows it with --verbose only.
    verb = "Rendered" if was_rendered else "Registered existing"
    emit("detail", f"{verb} thumbnail for {collection_path.name}: {thumbnail.name}")
    return thumbnail


def ensure_collection_thumbnails(
    catalog_root: Path,
    affected_collections: set[str],
    *,
    generate: bool | None = None,
    force: bool = False,
    versioned_collections: set[str] | None = None,
    state: RunState | None = None,
    validate_destination: Callable[[Path], None] | None = None,
) -> None:
    """Ensure every affected collection carries a thumbnail asset."""
    # Each footer read goes through the run memo.
    with span("add.thumbnails", collections=len(affected_collections)), run_scope(state):
        if not affected_collections:
            return
        # Resolve the flag against config once, then hand the answer down, so the
        # config read does not repeat per collection.
        if not _thumbnails_wanted(catalog_root, generate, state):
            return

        for collection_id in sorted(affected_collections):
            collection_path = catalog_root / collection_id
            if not (collection_path / "collection.json").exists():
                continue
            with span("thumbnail.collection", collection=collection_id):
                ensure_collection_thumbnail(
                    collection_path,
                    catalog_root,
                    generate=True,
                    force=force,
                    amend_latest=collection_id in (versioned_collections or set()),
                    state=state,
                    validate_destination=validate_destination,
                )


__all__ = [
    "THUMBNAIL_ASSET_KEY",
    "ensure_collection_thumbnail",
    "ensure_collection_thumbnails",
    "register_collection_thumbnail",
    "would_generate_thumbnail",
]
