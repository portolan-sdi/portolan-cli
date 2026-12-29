"""Shared post-extraction catalog lifecycle for extraction orchestrators."""

from __future__ import annotations

import json
import logging
import stat
from pathlib import Path
from typing import TYPE_CHECKING

from portolan_cli.input_hardening import InputValidationError, validate_safe_path

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from portolan_cli.extract.common.progress import MessageCallback
    from portolan_cli.extract.common.report import ExtractionReport, LayerResult
    from portolan_cli.metadata_extraction import ExtractedMetadata
    from portolan_cli.viz.style import LegendInfo
    from portolan_core.licensing import ResolvedLicense
    from portolan_core.query import ItemInfo
    from portolan_core.run_state import RunState

logger = logging.getLogger(__name__)


def _validate_write_path(
    root: Path, relative: Path, *, directory: bool, private: bool = False
) -> None:
    """Reject linked components and incompatible filesystem entries below the output root."""
    if relative.is_absolute() or ".." in relative.parts:
        raise InputValidationError(f"Extraction destination '{relative}' is outside {root}")
    if relative == Path() and not directory:
        raise InputValidationError(f"Extraction destination '{root}' must be a regular file")
    if not private and ".portolan" in relative.parts:
        raise InputValidationError(
            f"Extraction destination '{relative}' uses the reserved .portolan directory"
        )
    for component in (*reversed(relative.parents), relative):
        if component == Path():
            continue
        path = root / component
        target = validate_safe_path(component, root)
        try:
            entry = path.lstat()
        except FileNotFoundError:
            entry = None
        if target != path or (
            entry is not None
            and (
                stat.S_ISLNK(entry.st_mode)
                or getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            )
        ):
            if not private and ".portolan" in target.relative_to(root).parts:
                raise InputValidationError(
                    f"Extraction destination '{relative}' uses the reserved .portolan directory"
                )
            raise InputValidationError(
                f"Extraction destination '{relative}' aliases '{target}' via '{component}'"
            )
        if entry is None:
            continue
        if component != relative or directory:
            if not stat.S_ISDIR(entry.st_mode):
                raise InputValidationError(
                    f"Extraction destination '{component}' must be a directory"
                )
        elif not stat.S_ISREG(entry.st_mode) or entry.st_nlink != 1:
            raise InputValidationError(
                f"Extraction destination '{relative}' must be a regular file without hard links"
            )


def _validate_stac_path(path: Path) -> None:
    """Require the literal local path to survive PySTAC's URL parsing."""
    from pystac.utils import make_posix_style, safe_urlparse

    if Path(safe_urlparse(make_posix_style(path)).path) != path:
        raise InputValidationError(f"STAC destination '{path}' changes during URL parsing")


def validate_extraction_destinations(
    output_dir: Path,
    relatives: Iterable[Path],
    *,
    known: dict[Path, bool] | None = None,
    reuse: Path | None = None,
    directory: bool = False,
    stac: bool = False,
) -> dict[Path, bool]:
    """Validate file and directory destinations; True in the plan denotes a directory."""
    root = output_dir.resolve()
    destinations: dict[Path, bool] = {}
    for relative in relatives:
        _validate_write_path(root, relative, directory=directory)
        if stac:
            _validate_stac_path(output_dir.absolute() / relative)
            _validate_stac_path(root / relative)
        for path in (*relative.parents, relative):
            is_directory = path != relative or directory
            previous = destinations.get(path, known.get(path) if known is not None else None)
            if previous is not None and previous != is_directory:
                raise InputValidationError(
                    f"Extraction destination '{path}' is both a file and directory"
                )
            if previous is False and (path in destinations or relative != reuse):
                raise InputValidationError(f"Extraction destination '{relative}' aliases '{path}'")
            destinations[path] = is_directory
    if known is not None:
        known.update(destinations)
    return destinations


def validate_extraction_state(
    output_dir: Path, *names: str, directories: tuple[str, ...] = ()
) -> None:
    """Require private state to belong to its root or collection, without aliases."""
    root = output_dir.resolve()
    state = Path(".portolan")
    _validate_write_path(root, state, directory=True, private=True)
    for name in names:
        _validate_write_path(root, state / name, directory=False, private=True)
    for name in directories:
        _validate_write_path(root, state / name, directory=True, private=True)


def validate_extraction_catalog(
    output_dir: Path,
    collections: Iterable[Path],
    *,
    known: dict[Path, bool] | None = None,
    data_paths: Iterable[Path] = (),
) -> None:
    """Check catalog and collection metadata destinations before catalog extraction."""
    from portolan_cli.viz.thumbnail import thumbnail_path_for
    from portolan_core.stac_links import visible_stac_files

    root = output_dir.resolve()
    validate_extraction_state(output_dir, "metadata.yaml", "config.yaml", ".versions.lock")
    paths = {Path("versions.json"), *(thumbnail_path_for(path) for path in data_paths)}
    collection_dirs = set(collections)
    catalogs = {parent for collection in collection_dirs for parent in collection.parents}
    documents = {path.relative_to(root) for path in visible_stac_files(root)}
    for collection in collection_dirs:
        validate_extraction_state(output_dir / collection, "metadata.yaml")
        paths.update(collection / name for name in ("versions.json", "items.parquet"))
        documents.add(collection / "collection.json")
        validate_extraction_json_candidates(root, collection)
    documents.update(catalog / "catalog.json" for catalog in catalogs)
    validate_extraction_destinations(output_dir, sorted(documents), known=known, stac=True)
    guides = {
        directory / name
        for directory in {document.parent for document in documents}
        for name in ("AGENTS.md", "README.md")
        if not (output_dir / directory / name).exists()
    }
    scaffold_dirs = {path.parent for path in guides}
    starting_docs = {collection / "collection.json" for collection in collection_dirs}
    starting_docs.update(doc for doc in documents if doc.parent in scaffold_dirs)
    _validate_linked_documents(output_dir, starting_docs, documents, known)
    validate_extraction_destinations(output_dir, sorted(paths | guides), known=known)


def validate_extraction_json_candidates(output_dir: Path, directory: Path) -> None:
    """Check JSON candidates before item discovery can stat or read them."""
    root = output_dir.resolve()
    _validate_write_path(root, directory, directory=True)
    validate_extraction_destinations(
        root, (path.relative_to(root) for path in (root / directory).glob("*.json"))
    )


def _relative_write_path(output_dir: Path, path: Path) -> Path:
    """Relativize an actual local path while checking any components canceled by '..'."""
    root = output_dir.resolve()
    absolute = path.absolute()
    for base in (output_dir.absolute(), root):
        if absolute.is_relative_to(base):
            relative = Path()
            for part in absolute.relative_to(base).parts:
                if part == "..":
                    if relative == Path():
                        break
                    _validate_write_path(root, relative, directory=True)
                    relative = relative.parent
                else:
                    relative /= part
            else:
                return relative
    raise InputValidationError(f"Extraction destination '{path}' is outside {root}")


def _local_stac_target(output_dir: Path, node: Path, href: str, decoded: Path) -> Path | None:
    """Use the local path PySTAC finalization will resolve, including existing encoded hrefs."""
    from pystac.utils import make_absolute_href, safe_urlparse

    from portolan_cli.utils import local_stac_href

    href = local_stac_href(node.parent, href, decoded)
    parsed = safe_urlparse(href)
    if parsed.scheme not in ("", "file"):
        return None
    if parsed.scheme == "":
        _validate_stac_path(Path(href))
    elif "#" in href or "?" in href or parsed.params:
        raise InputValidationError(f"STAC link '{href}' contains a URL delimiter")
    target = Path(safe_urlparse(make_absolute_href(href, str(node))).path)
    return _relative_write_path(output_dir, target)


def _validate_linked_documents(
    output_dir: Path,
    starting_docs: set[Path],
    validated: set[Path],
    known: dict[Path, bool] | None,
) -> None:
    """Check local documents that finalization saves or scaffolding reads."""
    from portolan_cli.utils import LOCAL_STAC_LINK_RELS
    from portolan_core.stac_links import iter_links

    root = output_dir.resolve()
    pending = sorted(starting_docs)
    visited: set[Path] = set()
    while pending:
        relative = pending.pop()
        if relative in visited:
            continue
        visited.add(relative)
        if relative not in validated:
            validate_extraction_destinations(output_dir, [relative], known=known, stac=True)
            validated.add(relative)
        node = root / relative
        if not node.exists():
            continue
        try:
            data = json.loads(node.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        for link, href, decoded in iter_links(data, node.parent, LOCAL_STAC_LINK_RELS):
            target = _local_stac_target(output_dir, node, href, decoded)
            if target is None:
                continue
            if link["rel"] in ("item", "child"):
                pending.append(target)
            elif target not in validated:
                # Backlinks name documents PySTAC reads without walking their children.
                validate_extraction_destinations(output_dir, [target], known=known, stac=True)
                validated.add(target)


def validate_extraction_thumbnail(output_dir: Path, path: Path) -> None:
    """Validate the actual thumbnail chosen for rendering, including its containing path."""
    validate_extraction_destinations(output_dir, [_relative_write_path(output_dir, path)])


def collect_successful_parquet_files(
    output_dir: Path,
    report: ExtractionReport,
) -> list[Path]:
    """Return absolute paths of every successfully-extracted asset in the report."""
    return [
        output_dir / result.output_path
        for result in report.layers
        if result.status == "success" and result.output_path
    ]


def parquet_row_count(path: Path) -> int:
    """Return the row count of an extracted Parquet file, or 0 when the file is missing."""
    if not path.exists():
        return 0
    import pyarrow.parquet as pq

    from portolan_core.trace import count

    count("parquet.opens")
    return int(pq.read_metadata(path).num_rows)


def init_extracted_catalog(
    output_dir: Path,
    report: ExtractionReport,
    *,
    catalog_id: str | None = None,
    title: str | None,
    description: str | None,
    post_init: Callable[[Path, list[Path], bool], None] | None = None,
    state: RunState | None = None,
    on_message: MessageCallback | None = None,
) -> tuple[list[Path], set[str]] | None:
    """Initialize a catalog and add the extracted assets."""
    from portolan_cli.catalog import CatalogState, detect_state, init_catalog
    from portolan_cli.extract.common.progress import emit_message
    from portolan_cli.formats import run_scope

    output_dir = output_dir.resolve()
    parquet_files = collect_successful_parquet_files(output_dir, report)
    if not parquet_files:
        return None

    relatives = [path.relative_to(output_dir) for path in parquet_files]
    planned = validate_extraction_destinations(output_dir, relatives)
    validate_extraction_catalog(
        output_dir, (path.parent for path in relatives), known=planned, data_paths=relatives
    )

    # An existing catalog gets the new collections added. It already has a license for the add gate.
    fresh = detect_state(output_dir) is not CatalogState.MANAGED
    if fresh:
        # license_id=None: a template would make the seeder's O_EXCL create a no-op.
        # Print what init_catalog had to guess, the way `init` does.
        _, init_warnings = init_catalog(
            output_dir,
            catalog_id=catalog_id,
            title=title,
            description=description,
            license_id=None,
        )
        for message in init_warnings:
            emit_message(on_message, "warn", message)

    elif catalog_id is not None:
        # The catalog already exists and keeps the id it was created with. Say so,
        # rather than accept the flag and change nothing.
        emit_message(
            on_message,
            "warn",
            f"Ignored --id '{catalog_id}'. {output_dir} is already a Portolan "
            "catalog and keeps the id it was created with.",
        )

    if post_init is not None:
        # The hook reads footers. The add reads them again through the run memo.
        with run_scope(state):
            post_init(output_dir, parquet_files, fresh)

    from portolan_cli.report import reporting

    # The add reports each notice here, as `add` prints it.
    with reporting(on_message):
        added = add_extracted_files(parquet_files, output_dir, state=state)
    return parquet_files, {item.collection_id for item in added}


def add_extracted_files(
    paths: list[Path], catalog_root: Path, *, state: RunState | None = None
) -> list[ItemInfo]:
    """Run ``add_files`` and log each file that it leaves out of the catalog."""
    from portolan_cli.add import SKIPS_THAT_TRACK, add_files

    reasons: dict[Path, str] = {}
    added, _skipped, failures = add_files(
        paths=paths, catalog_root=catalog_root, skip_reasons=reasons, state=state
    )
    for path, reason in reasons.items():
        if reason not in SKIPS_THAT_TRACK:
            logger.warning("Skipping %s: %s", path.name, reason)
    for failure in failures:
        logger.warning("Could not add %s: %s", failure.path.name, failure.error)
    return added


def _has_sld(collection_dir: Path) -> bool:
    """Say whether the collection holds an SLD, as a file or as an asset."""
    if any((collection_dir / "styles").glob("*.sld")):
        return True
    path = collection_dir / "collection.json"
    if not path.exists():
        return False
    assets = json.loads(path.read_text(encoding="utf-8")).get("assets", {})
    return any(key.startswith("styles/") and key.endswith(".sld") for key in assets)


def register_collection_styles(
    output_dir: Path,
    report: ExtractionReport,
    *,
    include_legends: bool = False,
    on_message: MessageCallback | None = None,
) -> None:
    """Register discovered style (and optionally legend) sidecars as STAC assets."""
    from portolan_cli.report import reporting
    from portolan_cli.viz.style import (
        discover_legends,
        discover_styles,
        register_legend_assets,
        register_style_assets,
    )

    for result in report.layers:
        if result.status != "success" or not result.output_path:
            continue
        collection_dir = output_dir / Path(result.output_path).parent

        styles = discover_styles(collection_dir)
        # An SLD can be there without a style, and its asset can outlive the file.
        if styles or _has_sld(collection_dir):
            with reporting(on_message):
                register_style_assets(collection_dir, styles)
            logger.debug("Registered %d style(s) for %s", len(styles), result.name)

        if include_legends:
            legends = discover_legends(collection_dir)
            if legends:
                register_legend_assets(collection_dir, legends)
                # Each asset states its size and checksum (PTL-AST-003).
                _stamp_legends(collection_dir, legends)
                logger.debug("Registered %d legend(s) for %s", len(legends), result.name)


def _stamp_legends(collection_dir: Path, legends: list[LegendInfo]) -> None:
    """Write ``file:size`` and ``file:checksum`` on the legend assets (PTL-AST-003)."""
    from portolan_cli.stac_parquet import stamp_file_fields
    from portolan_core.json_io import write_json_atomic

    collection_json = collection_dir / "collection.json"
    if not collection_json.exists():
        return
    data = json.loads(collection_json.read_text(encoding="utf-8"))
    assets = data.get("assets", {})
    keys = [legend.key for legend in legends if legend.key in assets]
    stamped = [stamp_file_fields(assets[key], collection_dir) for key in keys]
    if any(stamped):
        write_json_atomic(collection_json, data)


def add_source_links(
    output_dir: Path,
    report: ExtractionReport,
    *,
    url_builder: Callable[[str, LayerResult], str],
    title_builder: Callable[[LayerResult], str],
) -> None:
    """Add a provenance ``via`` link to each successfully-extracted collection."""
    from portolan_cli.extract.common.urls import sanitize_published_string
    from portolan_cli.stac import add_via_link

    source_url = report.source_url

    for layer in report.layers:
        if layer.status != "success" or not layer.output_path:
            continue

        # Derive the collection directory from the asset's parent so nested
        # layouts like "service/layer/layer.parquet" resolve correctly.
        collection_path = output_dir / Path(layer.output_path).parent / "collection.json"
        if not collection_path.exists():
            continue

        # The link is published, so it carries no credential.
        href = sanitize_published_string(url_builder(source_url, layer))
        if href is not None:
            add_via_link(collection_path, href, title=title_builder(layer))


def seed_catalog_metadata(
    output_dir: Path,
    extracted: ExtractedMetadata | None,
    license_override: ResolvedLicense | None = None,
    *,
    on_message: MessageCallback | None = None,
) -> None:
    """Seed the catalog-level ``metadata.yaml`` from harvested service metadata."""
    from portolan_cli.extract.common.progress import emit_message
    from portolan_cli.metadata_seeding import seed_metadata_yaml

    if extracted is None:
        return

    metadata_path = output_dir / ".portolan" / "metadata.yaml"
    if seed_metadata_yaml(extracted, metadata_path, license_override=license_override):
        emit_message(on_message, "info", f"Seeded metadata.yaml from {extracted.source_type}")
        if not (extracted.producer or extracted.attribution):
            # A producer is a fact of the source. Portolan does not invent one.
            emit_message(
                on_message,
                "warn",
                "No producer provider: the source publishes no author and no attribution. "
                f"Add a provider with the producer role to {metadata_path}. Until then, "
                "check reports PTL-PRV-001.",
            )
        # Only the person who runs extract knows the host. A collection takes an
        # inherited contact only on its first add, so the warning names the collection file.
        emit_message(
            on_message,
            "warn",
            "No host provider: set contact.name and contact.email in "
            f"{output_dir / '<collection>' / '.portolan' / 'metadata.yaml'}, then run "
            "'portolan add --force <collection>'. Until then, check reports PTL-PRV-002.",
        )
