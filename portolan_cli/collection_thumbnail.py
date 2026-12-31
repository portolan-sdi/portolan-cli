"""Collection-level thumbnail assets."""

from __future__ import annotations

import logging
import stat
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any

from portolan_cli.formats import is_geoparquet, run_scope
from portolan_cli.input_hardening import InputValidationError
from portolan_cli.stac_parquet import sync_file_extension
from portolan_core import extension_registry as _reg
from portolan_core.checksums import compute_checksum, multihash_sha256
from portolan_core.constants import ROLE_THUMBNAIL
from portolan_core.json_io import write_json_atomic
from portolan_core.stac_links import (
    contained_asset_path,
    contained_asset_spellings,
    contained_path,
    file_href,
    owned_item_hrefs,
    read_object,
    writable_document_target,
)
from portolan_core.trace import span
from portolan_core.versions import track_generated_assets

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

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

#: Media types that may serve as a thumbnail, per rashid's ``_THUMBNAIL_TYPES``.
#: Sourced from the extension registry so media types stay single-sourced.
_MEDIA_TYPE_MAP: dict[str, str] = _reg.field_map("media_type")
_THUMBNAIL_MEDIA_TYPES = frozenset({"image/png", "image/jpeg", "image/webp"})

#: Filenames we are willing to adopt. Deliberately a short list of conventions
#: rather than "any image": a legend or a logo dropped in a collection directory
#: must never be promoted to the collection's thumbnail.
_ADOPTABLE_STEMS = ("thumbnail", "preview")

#: Media types that make a collection geospatial on sight. A ``.parquet`` needs
#: a schema read instead, because a tabular Parquet carries no geometry and
#: ``PTL-VIZ-001`` skips it.
_SPATIAL_SUFFIXES = (".pmtiles", ".fgb", ".gpkg", ".shp", ".gdb", ".tif", ".tiff", ".copc.laz")

_Claims = set[Path | tuple[int, int]]


def _asset_roles(asset: dict[str, Any]) -> list[str] | None:
    """Return roles, with None for a malformed role list."""
    roles = asset.get("roles", [])
    if isinstance(roles, list) and all(isinstance(role, str) for role in roles):
        return roles
    return None


def _load_collection(collection_path: Path, catalog_root: Path) -> dict[str, Any] | None:
    """Read a collection document only when it is directly writable."""
    target = writable_document_target(catalog_root, collection_path / "collection.json")
    data = read_object(target) if target is not None else None
    if data is None:
        return None
    assets = data.get("assets")
    if assets is None:
        assets = data["assets"] = {}
    if not isinstance(assets, dict):
        return None
    if THUMBNAIL_ASSET_KEY in assets:
        existing = assets[THUMBNAIL_ASSET_KEY]
        if (
            not isinstance(existing, dict)
            or not isinstance(existing.get("href"), str)
            or not existing["href"]
            or not _thumbnail_only(existing)
        ):
            return None
    return data


def _asset_objects(data: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Yield asset objects with usable hrefs, leaving malformed entries intact."""
    for asset in data["assets"].values():
        if isinstance(asset, dict) and isinstance(asset.get("href"), str) and asset["href"]:
            yield asset


def _is_thumbnail_asset(asset: dict[str, Any]) -> bool:
    return ROLE_THUMBNAIL in (_asset_roles(asset) or [])


def _thumbnail_only(asset: dict[str, Any]) -> bool:
    return set(_asset_roles(asset) or []) == {ROLE_THUMBNAIL}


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


def _thumbnail_metadata(
    collection_path: Path, root: Path, target: Path, data: dict[str, Any]
) -> dict[str, Any]:
    """Keep authored fields when the canonical asset still names the same physical file."""
    existing = data["assets"].get(THUMBNAIL_ASSET_KEY)
    if existing is not None:
        previous = contained_asset_path(root, collection_path, existing["href"])
        try:
            if previous is not None and target.samefile(previous):
                return {
                    key: value
                    for key, value in existing.items()
                    if key not in {"file:size", "file:checksum"}
                }
        except OSError:
            pass
    return {}


def register_collection_thumbnail(
    collection_path: Path,
    thumbnail_path: Path,
    *,
    title: str | None = None,
    catalog_root: Path | None = None,
    state: RunState | None = None,
) -> bool:
    """Register ``thumbnail_path`` as the collection's thumbnail asset."""
    collection_json = collection_path / "collection.json"
    root = catalog_root or (state.catalog_root if state is not None else collection_path)
    data = _load_collection(collection_path, root)
    if data is None:
        return False

    target = _thumbnail_target(
        collection_path, thumbnail_path, _claimed_targets(collection_path, root, data)
    )
    if target is None:
        return False
    href = file_href(target.relative_to(collection_path.resolve()).as_posix())

    asset = _thumbnail_metadata(collection_path, root, target, data)
    asset.update(href=f"./{href}", type=_media_type_for(target))
    asset.setdefault("roles", [ROLE_THUMBNAIL])
    if title is not None:
        asset["title"] = title
    try:
        asset["file:size"] = target.stat().st_size
        checksum = state.checksum(target) if state else compute_checksum(target)
        asset["file:checksum"] = multihash_sha256(checksum)
    except (OSError, ValueError) as exc:
        # Size and checksum are a PTL-AST-003 warning, not an error. Registering
        # the asset without them beats registering nothing.
        logger.debug("Cannot stat or checksum %s: %s", thumbnail_path, exc)

    assets = data["assets"]
    assets[THUMBNAIL_ASSET_KEY] = asset
    sync_file_extension(data, assets, collection_json)
    write_json_atomic(collection_json, data)
    return True


def _has_thumbnail_asset(data: dict[str, Any]) -> bool:
    return any(_is_thumbnail_asset(asset) for asset in _asset_objects(data))


def _claimed_targets(collection_path: Path, catalog_root: Path, data: dict[str, Any]) -> _Claims:
    """Reserve literal and selected paths and identities for non-thumbnail claims."""
    claimed: _Claims = set()
    collection_assets = ((collection_path, asset, False) for asset in _asset_objects(data))
    item_assets = (
        (base, asset, True) for base, asset in _item_asset_objects(collection_path, catalog_root)
    )
    for base, asset, logical in chain(collection_assets, item_assets):
        if _thumbnail_only(asset):
            continue
        literal, path = contained_asset_spellings(
            catalog_root, base, asset["href"], logical=logical, allow_native_absolute=True
        )
        selected = contained_path(catalog_root, path) if path is not None else None
        for target in {literal, selected}:
            if target is None:
                continue
            claimed.add(target)
            try:
                info = target.stat()
            except OSError:
                continue
            claimed.add((info.st_dev, info.st_ino))
    return claimed


def _thumbnail_target(
    collection_path: Path, path: Path, claimed: _Claims, *, render: bool = False
) -> Path | None:
    """A supported, unclaimed physical file or safe future render target."""
    target = contained_path(collection_path, path)
    if target is None or target in claimed or _media_type_for(target) not in _THUMBNAIL_MEDIA_TYPES:
        return None
    if render and path.is_symlink():
        return None
    try:
        info = target.stat()
    except FileNotFoundError:
        if not render:
            return None
    except OSError:
        return None
    else:
        if not stat.S_ISREG(info.st_mode) or (info.st_dev, info.st_ino) in claimed:
            return None
    # A literal filename containing escapes can shadow the encoded href.
    href = file_href(target.relative_to(collection_path.resolve()).as_posix())
    named = contained_asset_path(collection_path, collection_path, f"./{href}")
    return (
        target if named is not None and contained_path(collection_path, named) == target else None
    )


def _is_generated(path: Path) -> bool:
    """True for the ``{stem}.thumb.{ext}`` name ``thumbnail_path_for`` writes."""
    return is_generated_thumbnail(path.name)


def _is_adoptable(path: Path) -> bool:
    """True for the filenames the CLI, a human, or the MapLibre skill produce."""
    if _is_generated(path):
        return True
    return path.stem.lower() in _ADOPTABLE_STEMS


def _find_adoptable_image(
    collection_path: Path, claimed: _Claims, *, skip_generated: bool = False
) -> Path | None:
    """The conventionally named image to adopt, if the collection holds one."""
    for path in sorted(collection_path.iterdir()):
        if not _is_adoptable(path) or (skip_generated and _is_generated(path)):
            continue
        target = _thumbnail_target(collection_path, path, claimed)
        if target is not None:
            return target
    return None


def _item_paths(collection_path: Path, catalog_root: Path) -> list[Path]:
    """The local item documents of a collection."""
    return [
        path
        for _href, path in owned_item_hrefs(
            collection_path / "collection.json",
            catalog_root=catalog_root,
            logical=True,
            tolerate_invalid=True,
        )
    ]


def _item_asset_objects(
    collection_path: Path, catalog_root: Path
) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Asset objects of the collection's owned items, with their logical base directories."""
    for item_json in _item_paths(collection_path, catalog_root):
        item = read_object(item_json, boundary=catalog_root)
        if item is None or not isinstance(item.get("assets"), dict):
            continue
        for asset in _asset_objects(item):
            yield item_json.parent, asset


def _item_assets(
    collection_path: Path, catalog_root: Path
) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Each local asset target of the collection's owned items."""
    for base, asset in _item_asset_objects(collection_path, catalog_root):
        candidate = contained_asset_path(catalog_root, base, asset["href"], logical=True)
        if candidate is not None:
            yield candidate, asset


def _find_item_thumbnail(
    collection_path: Path, catalog_root: Path, claimed: _Claims
) -> Path | None:
    """The sidecar `add` already writes beside a converted COG."""
    for candidate, asset in _item_assets(collection_path, catalog_root):
        if _is_thumbnail_asset(asset):
            target = _thumbnail_target(collection_path, candidate, claimed)
            if target is not None:
                return target
    return None


def _collection_data_assets(
    collection_path: Path, data: dict[str, Any], *, boundary: Path | None = None
) -> list[Path]:
    paths: list[Path] = []
    for asset in _asset_objects(data):
        roles = _asset_roles(asset)
        if roles is None or (roles and "data" not in roles):
            continue
        candidate = contained_asset_path(
            boundary or collection_path, collection_path, asset["href"]
        )
        if candidate is not None and candidate.is_file():
            paths.append(candidate)
    return paths


def _find_geoparquet(
    collection_path: Path,
    catalog_root: Path,
    data: dict[str, Any],
    claimed: _Claims,
    *,
    validate_destination: Callable[[Path], None] | None = None,
) -> Path | None:
    """The GeoParquet to draw, preferring a collection-level asset over an item."""
    boundary = catalog_root if validate_destination is not None else collection_path
    paths = chain(
        _collection_data_assets(collection_path, data, boundary=boundary),
        (
            path
            for path, _asset in _item_assets(collection_path, catalog_root)
            if contained_path(boundary, path) is not None and path.is_file()
        ),
    )
    for path in paths:
        if path.suffix.lower() != ".parquet":
            continue
        destination = thumbnail_path_for(path)
        eligible = _thumbnail_target(collection_path, destination, claimed, render=True)
        if eligible is None and validate_destination is None:
            continue
        if not is_geoparquet(path):
            continue
        if validate_destination is not None:
            _thumbnail_href(collection_path, destination)
            validate_destination(destination)
        if eligible is not None:
            return path
    return None


def _is_geospatial(collection_path: Path, catalog_root: Path, data: dict[str, Any]) -> bool:
    """Mirror rashid's positive-signal test, cheaply and from disk."""
    for path in _collection_data_assets(collection_path, data):
        suffix = path.suffix.lower()
        if suffix == ".parquet":
            if is_geoparquet(path):
                return True
        elif suffix in _SPATIAL_SUFFIXES:
            return True
    for item_json in _item_paths(collection_path, catalog_root):
        item = read_object(item_json, boundary=catalog_root)
        if item is not None and item.get("geometry") is not None:
            return True
    return False


def _find_source(
    collection_path: Path,
    catalog_root: Path,
    data: dict[str, Any],
    *,
    force: bool = False,
    validate_destination: Callable[[Path], None] | None = None,
) -> tuple[Path, str] | None:
    """Pick the thumbnail source without drawing anything."""
    claimed = _claimed_targets(collection_path, catalog_root, data)
    adopted = _find_adoptable_image(collection_path, claimed, skip_generated=force)
    if adopted is not None:
        return adopted, "adopt"

    item_thumb = _find_item_thumbnail(collection_path, catalog_root, claimed)
    if item_thumb is not None:
        return item_thumb, "item"

    geoparquet = _find_geoparquet(
        collection_path, catalog_root, data, claimed, validate_destination=validate_destination
    )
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
    source = _find_source(
        collection_path, catalog_root, data, force=force, validate_destination=validate_destination
    )
    if source is None:
        return None
    path, kind = source
    if kind != "render":
        if validate_destination is not None:
            validate_destination(path)
        return path, False

    from portolan_cli.viz.pmtiles import _discover_style_for_thumbnail

    destination = thumbnail_path_for(path)
    style = _discover_style_for_thumbnail(collection_path)
    rendered = generate_vector_thumbnail(
        pmtiles_path=None,
        geoparquet_path=path,
        config=get_thumbnail_config(catalog_root, state=state),
        style_path=contained_path(catalog_root, style) if style is not None else None,
    )
    if rendered is None:
        emit("warn", f"No thumbnail for {collection_path.name}: {path.name} did not render")
        return None
    if validate_destination is not None and rendered != destination:
        validate_destination(rendered)
    return rendered, True


def _thumbnails_wanted(
    catalog_root: Path, generate: bool | None, state: ConfigSource | None = None
) -> bool:
    """Resolve ``--thumbnails/--no-thumbnails`` against the catalog setting."""
    if generate is not None:
        return generate
    return get_thumbnail_config(catalog_root, state=state).enabled


def _repairable_collection(collection_path: Path, catalog_root: Path) -> dict[str, Any] | None:
    if contained_path(catalog_root, collection_path / "versions.json") is None:
        return None
    return _load_collection(collection_path, catalog_root)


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
    data = _repairable_collection(collection_path, catalog_root)
    if data is None or _has_thumbnail_asset(data):
        return False
    if not _is_geospatial(collection_path, catalog_root, data):
        return False
    return _find_source(collection_path, catalog_root, data) is not None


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
    data = _repairable_collection(collection_path, catalog_root)
    if data is None:
        return None
    if _has_thumbnail_asset(data) and not force:
        return None
    if not _is_geospatial(collection_path, catalog_root, data):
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
    if not register_collection_thumbnail(
        collection_path, thumbnail, catalog_root=catalog_root, state=state
    ):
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
