"""Date a catalog by the markers an older Portolan left in it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from portolan_core.constants import (
    LEGACY_STYLE_MANIFEST_FIELD,
    PORTOLAN_SCHEMA_URI,
    REMOVED_PORTOLAN_FIELDS,
)

if TYPE_CHECKING:
    from pathlib import Path

#: Custom fields whose presence dates a catalog. Every ``portolan:`` field
#: Portolan ever wrote qualifies: the spec defines none of them, so a catalog
#: carrying any was generated before the version that stopped writing it.
LEGACY_FIELDS = REMOVED_PORTOLAN_FIELDS

#: What :func:`detect_removed_fields` looks for. The style manifest is excluded
#: because :func:`detect_style_manifest` reports it with a remedy of its own.
_REMOVED_FIELDS_TO_REPORT = tuple(
    field for field in REMOVED_PORTOLAN_FIELDS if field != LEGACY_STYLE_MANIFEST_FIELD
)

_MESSAGE = (
    "This catalog predates the Portolan profile schema: it declares no schema URI and still "
    "carries portolan: custom fields. Every object will fail PTL-CNF-001 until it is "
    "regenerated. Run `portolan check --fix` to stamp the schema URI and scaffold what the "
    "current generator emits."
)

_STYLE_MANIFEST_MESSAGE = (
    f"A collection still carries {LEGACY_STYLE_MANIFEST_FIELD}, which the spec removed. Clients "
    "read a collection's styles off the 'style' asset role and its default off the 'default' "
    "role, so the manifest is a stale second copy nothing reads. Run `portolan check --fix` to "
    "delete it, or re-run `portolan add --pmtiles` on the affected collections to rewrite their "
    "style assets."
)

_REMOVED_FIELDS_MESSAGE = (
    "This catalog carries portolan: fields the spec does not define. The prefix is reserved and "
    "empty: the profile schema URI dates the catalog, asset roles name what an asset is, and a "
    "consumer sums file:size itself, so nothing reads them. Run `portolan check --fix` to strip "
    "them."
)

#: Depth of the collection scan. Collections sit one level below the root
#: (nests catalogs, never collections), and one legacy marker is
#: enough — this does not walk the whole tree to count them.
_SCAN_GLOB = "*/collection.json"


def _load(path: Path) -> dict[str, Any] | None:
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def _has_schema_uri(doc: dict[str, Any]) -> bool:
    extensions = doc.get("stac_extensions")
    return isinstance(extensions, list) and PORTOLAN_SCHEMA_URI in extensions


def _has_legacy_field(doc: dict[str, Any]) -> bool:
    return any(field in doc for field in LEGACY_FIELDS)


def detect_legacy_generation(root: Path) -> str | None:
    """Return an explanatory note when ``root`` is a pre-schema-URI catalog."""
    catalog = _load(root / "catalog.json")
    if catalog is None or _has_schema_uri(catalog):
        return None

    if _has_legacy_field(catalog):
        return _MESSAGE

    for collection_path in sorted(root.glob(_SCAN_GLOB)):
        collection = _load(collection_path)
        if collection is not None and _has_legacy_field(collection):
            return _MESSAGE

    return None


def detect_style_manifest(root: Path) -> str | None:
    """Return an explanatory note when a collection still lists styles by hand."""
    for collection_path in root.rglob("collection.json"):
        collection = _load(collection_path)
        if collection is not None and LEGACY_STYLE_MANIFEST_FIELD in collection:
            return _STYLE_MANIFEST_MESSAGE
    return None


def _carries_removed_field(doc: dict[str, Any]) -> bool:
    """Whether a STAC object holds a removed field anywhere it could have landed."""
    if any(field in doc for field in _REMOVED_FIELDS_TO_REPORT):
        return True
    properties = doc.get("properties")
    if isinstance(properties, dict) and any(
        field in properties for field in _REMOVED_FIELDS_TO_REPORT
    ):
        return True
    assets = doc.get("assets")
    if not isinstance(assets, dict):
        return False
    return any(
        isinstance(asset, dict) and any(field in asset for field in _REMOVED_FIELDS_TO_REPORT)
        for asset in assets.values()
    )


def _item_paths(collection_path: Path, root: Path) -> list[Path]:
    """The items a collection owns, or nothing when it cannot be read."""
    from portolan_core.stac_links import owned_item_hrefs

    return [
        path
        for _href, path in owned_item_hrefs(
            collection_path, catalog_root=root, tolerate_invalid=True
        )
    ]


def _items_carry_removed_field(collection_path: Path, root: Path) -> bool:
    """Whether an item the collection owns carries a removed field."""
    for item_path in _item_paths(collection_path, root):
        item = _load(item_path)
        if item is not None and _carries_removed_field(item):
            return True
    return False


def detect_removed_fields(root: Path) -> str | None:
    """Return an explanatory note when any object still carries a removed field."""
    catalog = _load(root / "catalog.json")
    if catalog is not None and _carries_removed_field(catalog):
        return _REMOVED_FIELDS_MESSAGE

    collection_paths = sorted(root.rglob("collection.json"))
    for collection_path in collection_paths:
        collection = _load(collection_path)
        if collection is not None and _carries_removed_field(collection):
            return _REMOVED_FIELDS_MESSAGE

    for collection_path in collection_paths:
        if _items_carry_removed_field(collection_path, root):
            return _REMOVED_FIELDS_MESSAGE

    return None


def detect_legacy_notes(root: Path) -> str | None:
    """Every legacy marker `check` found in ``root``, as one note."""
    detectors = (detect_legacy_generation, detect_style_manifest, detect_removed_fields)
    notes = [note for note in (detect(root) for detect in detectors) if note]
    return "\n\n".join(notes) if notes else None
