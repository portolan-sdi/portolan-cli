"""Find tracked assets whose local bytes differ from the size or checksum the catalog records."""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING, Any

from rashid_core.api import SHA2_256, decode_multihash

from portolan_cli.derived_assets import source_for_add
from portolan_core.run_state import stat_matches
from portolan_core.stac_links import (
    contained_asset_spellings,
    guide_stac_path,
    owned_item_hrefs,
    read_object,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from portolan_core.run_state import RunState


def _stac_assets(catalog_root: Path, collection_dir: Path) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Yield contained local asset claims without treating drift detection as structural validation."""
    document = guide_stac_path(collection_dir)
    if document is None:
        return
    items = owned_item_hrefs(document, within=catalog_root, strict=False)
    for path in (document, *(item for _, item in items)):
        assets = (read_object(path, boundary=catalog_root) or {}).get("assets")
        for asset in assets.values() if isinstance(assets, dict) else ():
            href = asset.get("href") if isinstance(asset, dict) else None
            if isinstance(href, str):
                _, target = contained_asset_spellings(
                    catalog_root, path.parent, href, allow_native_absolute=True
                )
                if target is not None:
                    yield target.resolve(), asset


def _recorded_sha256(asset: dict[str, Any]) -> str | None:
    """Return the hex SHA-256 of a ``file:checksum``, or None for another hash or no value."""
    decoded = decode_multihash(asset.get("file:checksum"))
    return decoded[1].hex() if decoded is not None and decoded[0] == SHA2_256 else None


def drifted_assets(
    catalog_root: Path, collection: str, entries: dict[str, dict[str, Any]], state: RunState
) -> list[str]:
    """Return each href of ``entries`` whose local file differs from what the catalog records.

    ``entries`` are the versions.json assets. An absent file and a remote href do not count.
    """
    paths = {href: (catalog_root / href).resolve() for href in entries if "://" not in href}
    paths = {href: path for href, path in paths.items() if path.is_file()}
    claims: dict[Path, tuple[set[int], set[str]]] = {
        path: (set(), set()) for path in paths.values()
    }
    for path, asset in _stac_assets(catalog_root, catalog_root / collection):
        if path in claims:
            sizes, digests = claims[path]
            if isinstance(size := asset.get("file:size"), int):
                sizes.add(size)
            if (digest := _recorded_sha256(asset)) is not None:
                digests.add(digest)

    def drifted(href: str, path: Path) -> bool:
        entry = entries[href]
        size, sha256 = entry.get("size_bytes"), entry.get("sha256")
        st = path.stat()
        sizes, digests = claims[path]
        if any(claim != st.st_size for claim in (*sizes, size) if claim is not None):
            return True
        if sha256:
            digests.add(sha256)
        if not digests:
            return False
        # The file that the manifest recorded, by size and mtime, needs no hash.
        unchanged = sha256 and stat_matches(st, entry.get("mtime"), size)
        return digests != {sha256 if unchanged else state.checksum(path)}

    return sorted(href for href, path in paths.items() if drifted(href, path))


def recording_commands(hrefs: list[str], state: RunState) -> list[str]:
    """Return the commands that record the new bytes of each drifted asset."""
    root = state.catalog_root
    recorded: dict[str, str] = {}
    for directory in {parent for href in hrefs for parent in (root / href).parents}:
        in_catalog = directory != root and directory.is_relative_to(root)
        if in_catalog and (directory / "versions.json").is_file():
            recorded |= {a.href: a.sha256 for a in state.tracked_assets(directory).values()}
    changed: set[str] = set()
    converted: set[str] = set()
    check = False
    for href in hrefs:
        source = source_for_add(root, href)
        if source is None or state.checksum(root / href) == recorded.get(href):
            # The versions.json is right, so only a STAC document differs. add skips such a file.
            check = True
        elif source == href:
            changed.add(href)
        else:
            converted.add(source)
    commands = [
        f"portolan add {option}{shlex.join(sorted(files))}"
        for option, files in (
            ("", changed),
            # Without --reconvert, add keeps the Parquet file with the old attributes.
            ("--force --reconvert ", converted - changed),
        )
        if files
    ]
    return [*commands, "portolan check --fix"] if check else commands
