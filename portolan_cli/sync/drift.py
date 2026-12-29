"""Find tracked assets whose local bytes differ from the size or checksum the catalog records."""

from __future__ import annotations

import json
import shlex
from typing import TYPE_CHECKING, Any

from rashid_core.api import SHA2_256, decode_multihash

from portolan_cli.derived_assets import source_for_add
from portolan_core.run_state import stat_matches
from portolan_core.stac_links import owned_item_hrefs, resolve_href

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

    from portolan_core.run_state import RunState


def _stac_assets(collection_dir: Path) -> Iterator[tuple[Path, dict[str, Any]]]:
    """Yield the local path and the entry of each asset of a collection and its items."""
    document = collection_dir / "collection.json"
    for path in (document, *(item for _, item in owned_item_hrefs(document))):
        try:
            assets = json.loads(path.read_text(encoding="utf-8")).get("assets", {})
        except (OSError, ValueError):
            continue
        for asset in assets.values():
            href = asset.get("href")
            if isinstance(href, str) and "://" not in href:
                yield resolve_href(path.parent, href).resolve(), asset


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
    for path, asset in _stac_assets(catalog_root / collection):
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


def recording_commands(hrefs: Iterable[str], state: RunState) -> list[str]:
    """Return the commands that record the new bytes of each drifted asset."""
    root = state.catalog_root
    changed: set[str] = set()
    forced: set[str] = set()
    check = False
    for href in hrefs:
        source = source_for_add(root, href)
        path = root / href
        tracked = {
            asset.sha256
            for collection in path.parents
            if collection != root
            and collection.is_relative_to(root)
            and (collection / "versions.json").is_file()
            for asset in state.tracked_assets(collection).values()
            if asset.href == href
        }
        if source is None or state.checksum(path) in tracked:
            # The versions.json is right, so only a STAC document differs. add skips such a file.
            check = True
        elif source == href:
            changed.add(href)
        else:
            forced.add(source)
    commands = [
        f"portolan add {option}{shlex.join(sorted(files))}"
        for option, files in (("", changed - forced), ("--force ", forced))
        if files
    ]
    return [*commands, "portolan check --fix"] if check else commands
