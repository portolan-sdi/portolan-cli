"""Partitioning support for large GeoParquet files."""

from __future__ import annotations

import fnmatch
import json
import re
import shutil
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from portolan_core.collection_facts import read_object
from portolan_core.config import get_setting
from portolan_core.errors import ConversionError
from portolan_core.json_io import write_json_atomic
from portolan_core.stac_links import (
    contained_asset_path,
    contained_link_target,
    contained_path,
    is_glob_href,
    iter_links,
    owned_item_hrefs,
)
from portolan_core.trace import count

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping

    from portolan_core.config import ConfigSource


@dataclass
class SchemaValidationResult:
    """Result of validating schema consistency across partitions."""

    is_consistent: bool
    """True if all partitions have identical schemas."""

    schema: pa.Schema | None
    """The unified schema if consistent, None otherwise."""

    error_message: str
    """Description of schema inconsistency if not consistent."""

    partition_count: int = 0
    """Number of partitions validated."""


# Default partitioning settings (per plan and geoparquet-io defaults)
DEFAULT_THRESHOLD_GB = 2.0
DEFAULT_TARGET_ROWS = 120_000
DEFAULT_STRATEGY = "kdtree"

# The directory walk stops at this depth. The cap prevents unbounded recursion
# through a symlink loop or a deeply nested tree.
MAX_PARTITION_DEPTH = 20

# A Hive-style directory name: column=value
_HIVE_DIR = re.compile(r"^([a-zA-Z_][a-zA-Z0-9_]*)=.+$")

# Partition column names by strategy
PARTITION_COLUMNS = {
    "kdtree": "kdtree_cell",
    "h3": "h3_cell",
    "s2": "s2_cell",
    "quadkey": "quadkey",
    "a5": "a5_cell",
}


@contextmanager
def outside_key_value_directories(source: Path) -> Iterator[Path]:
    """Yield a path to ``source`` that no ``key=value`` directory is part of.

    DuckDB writes the directory value over a column of the file: https://github.com/geoparquet/geoparquet-io/issues/1545
    """
    if not any("=" in part for part in source.parent.parts):
        yield source
        return
    with tempfile.TemporaryDirectory(prefix="portolan-read-") as scratch:
        link = Path(scratch) / source.name
        if "=" in scratch:
            raise ConversionError(f"set TMPDIR to a path with no '=' to read {source.name}")
        try:
            link.symlink_to(source.absolute())
        except OSError:  # Windows refuses a link without the privilege
            shutil.copy2(source, link)
        yield link


def should_partition(
    file_path: Path,
    threshold_gb: float = DEFAULT_THRESHOLD_GB,
    enabled: bool = True,
) -> bool:
    """Check if a file should be partitioned based on size threshold."""
    if not enabled:
        return False

    threshold_bytes = threshold_gb * 1024 * 1024 * 1024
    file_size = file_path.stat().st_size

    return file_size > threshold_bytes


@dataclass
class PartitionPromptDecision:
    """Config-driven decision inputs for the interactive partition prompt."""

    enabled: bool
    """Value of ``partitioning.enabled`` (default True)."""

    prompt: bool
    """Value of ``partitioning.prompt`` (default True)."""

    threshold_gb: float
    """Size threshold in GB (``partitioning.threshold_gb``, default 2.0)."""

    large_files: list[tuple[Path, float]]
    """(path, size_gb) for files exceeding the threshold. Empty when gating is
    off, so the CLI can short-circuit without prompting."""


def find_large_partition_candidates(
    resolved_paths: list[Path],
    catalog_root: Path,
    *,
    state: ConfigSource | None = None,
) -> PartitionPromptDecision:
    """Read partition config and scan paths for files that would be partitioned."""

    def _setting(key: str) -> Any:
        if state is not None:
            return state.setting(key)
        return get_setting(key, catalog_path=catalog_root)

    enabled = _setting("partitioning.enabled")
    if enabled is None:
        enabled = True  # Default: enabled (prompt before partitioning large files)
    prompt = _setting("partitioning.prompt")
    if prompt is None:
        prompt = True  # Default: prompt in interactive mode
    threshold_gb = _setting("partitioning.threshold_gb") or 2.0

    if not (enabled and prompt):
        return PartitionPromptDecision(
            enabled=bool(enabled),
            prompt=bool(prompt),
            threshold_gb=threshold_gb,
            large_files=[],
        )

    large_files = _scan_partition_candidates(resolved_paths, threshold_gb)
    return PartitionPromptDecision(
        enabled=True,
        prompt=True,
        threshold_gb=threshold_gb,
        large_files=large_files,
    )


def _large_parquet(path: Path, threshold_gb: float) -> tuple[Path, float] | None:
    """Return the path and its size in GB when it exceeds ``threshold_gb``, else None."""
    try:
        if should_partition(path, threshold_gb=threshold_gb, enabled=True):
            return (path, path.stat().st_size / (1024 * 1024 * 1024))
    except OSError:
        # Skip files with permission errors or broken symlinks
        return None
    return None


def _scan_partition_candidates(
    resolved_paths: list[Path], threshold_gb: float
) -> list[tuple[Path, float]]:
    """Collect ``.parquet`` files exceeding ``threshold_gb`` from paths/dirs."""
    large_files: list[tuple[Path, float]] = []
    for p in resolved_paths:
        try:
            candidates: Iterable[Path] = []
            if p.is_file() and p.suffix.lower() == ".parquet":
                candidates = [p]
            elif p.is_dir():
                candidates = p.rglob("*.parquet")
            for candidate in candidates:
                found = _large_parquet(candidate, threshold_gb)
                if found is not None:
                    large_files.append(found)
        except OSError:
            # Skip paths with permission errors or broken symlinks
            continue
    return large_files


def partition_geoparquet(
    input_path: Path,
    output_dir: Path,
    strategy: str = DEFAULT_STRATEGY,
    target_rows: int = DEFAULT_TARGET_ROWS,
    verbose: bool = False,
) -> list[Path]:
    """Partition a GeoParquet file using spatial indexing."""
    from geoparquet_io.core.partition.by_kdtree import (
        partition_by_kdtree,
    )

    if strategy != "kdtree":
        raise ValueError(
            f"Strategy '{strategy}' not yet supported. Currently only 'kdtree' is implemented."
        )

    partition_col = PARTITION_COLUMNS.get(strategy, f"{strategy}_cell")

    # The rollback removes partitions, so an unusable source must fail before it.
    with outside_key_value_directories(input_path) as source:
        try:
            # Call geoparquet-io partition function
            # Hive=True (each partition becomes a STAC Item with item.json)
            partition_by_kdtree(
                input_parquet=str(source),
                output_folder=str(output_dir),
                hive=True,
                auto_target_rows=("rows", target_rows),
                keep_kdtree_column=True,  # Enable partition pruning
                verbose=verbose,
                compression="ZSTD",
                compression_level=15,
            )
        except Exception:
            # Rollback: remove any partial partition directories created
            for partition_dir in output_dir.glob(f"{partition_col}=*"):
                if partition_dir.is_dir():
                    shutil.rmtree(partition_dir)
            raise

    # Collect created partition files
    return _collect_partition_files(output_dir, strategy)


def _collect_partition_files(output_dir: Path, strategy: str) -> list[Path]:
    """Collect partition files from Hive-style output directory."""
    partition_col = PARTITION_COLUMNS.get(strategy, f"{strategy}_cell")
    pattern = f"{partition_col}=*"

    partition_files = []
    for partition_dir in output_dir.glob(pattern):
        if partition_dir.is_dir():
            # Find parquet file in partition directory
            parquet_files = list(partition_dir.glob("*.parquet"))
            partition_files.extend(parquet_files)

    return sorted(partition_files)


def get_partition_info(partition_path: Path) -> dict[str, str]:
    """Extract partition information from a partition file path."""
    # Parse Hive-style directory name: "column_name=value"
    parent_name = partition_path.parent.name
    match = re.match(r"^(.+)=(.+)$", parent_name)

    if match:
        return {
            "partition_column": match.group(1),
            "cell_id": match.group(2),
        }

    # Fallback for non-Hive structure
    return {
        "partition_column": "unknown",
        "cell_id": partition_path.stem,
    }


def build_glob_pattern(
    strategy: str = DEFAULT_STRATEGY,
    partition_columns: list[str] | None = None,
) -> str:
    """Build glob pattern for collection-level asset href."""
    if partition_columns:
        # Build multi-level glob pattern from explicit columns
        pattern_parts = [f"{col}=*" for col in partition_columns]
        return "./" + "/".join(pattern_parts) + "/*.parquet"

    # Backwards compatibility: use strategy to determine column name
    partition_col = PARTITION_COLUMNS.get(strategy, f"{strategy}_cell")
    return f"./{partition_col}=*/*.parquet"


# The URL schemes whose objects a client can list (PORTO-FMT-064).
_LISTABLE_SCHEMES = ("s3://", "gs://", "az://")


def _pattern_in(collection_path: str, glob: str) -> str | None:
    """The part of ``glob`` below the collection directory, or None when it points elsewhere."""
    if "://" in glob:
        marker = f"/{collection_path}/"
        start = glob.rfind(marker)
        pattern = glob[start + len(marker) :] if start >= 0 else ""
    else:
        pattern = glob.removeprefix("./")
    return None if pattern.startswith(("/", "../")) else pattern or None


def _layout_pattern(document: dict[str, Any]) -> str | None:
    """The local pattern of every partition file, from the partition keys."""
    keys = document.get("partition:keys")
    names = (
        [key.get("name") for key in keys if isinstance(key, dict)] if isinstance(keys, list) else []
    )
    columns = [name for name in names if isinstance(name, str) and name]
    if not columns:
        return None
    return build_glob_pattern(partition_columns=columns).removeprefix("./")


def _glob_hrefs(document: dict[str, Any]) -> list[str]:
    """The asset hrefs of a collection that are file patterns."""
    assets = document.get("assets")
    hrefs = [
        asset.get("href")
        for asset in (assets.values() if isinstance(assets, dict) else ())
        if isinstance(asset, dict)
    ]
    return [href for href in hrefs if isinstance(href, str) and is_glob_href(href)]


def _matches(collection_dir: Path, pattern: str) -> bool:
    """Whether at least one local file matches ``pattern``."""
    try:
        return any(path.is_file() for path in collection_dir.glob(pattern))
    except (NotImplementedError, ValueError):  # not a relative pattern pathlib accepts
        return False


def is_partitioned(document: dict[str, Any]) -> bool:
    """Whether a collection declares any ``partition:`` field."""
    return any(key.startswith("partition:") for key in document)


def authored_glob(document: dict[str, Any]) -> str | None:
    """A ``partition:glob`` that names files outside the collection directory, such as a URL."""
    glob = document.get("partition:glob")
    outside = isinstance(glob, str) and glob and _pattern_below(glob, None) is None
    return str(glob) if outside else None


def has_listable_glob(document: dict[str, Any]) -> bool:
    """Whether ``partition:glob`` is an absolute URL that a client can list."""
    glob = document.get("partition:glob")
    return isinstance(glob, str) and glob.startswith(_LISTABLE_SCHEMES)


@dataclass(frozen=True)
class PartitionReference:
    """What ``reference_partitions`` did to one collection."""

    collection: str
    changed: bool = False
    removed: tuple[tuple[str, str], ...] = ()
    """The key and href of each glob asset that it removed."""

    kept_glob: str | None = None
    """A ``partition:glob`` that does not start with ``base``."""

    base: str | None = None
    """The URL of the collection below the remote."""

    def messages(self, *, dry_run: bool = False) -> list[str]:
        """One line for the user per removed asset, and one for a glob that stays."""
        verb = "Would remove" if dry_run else "Removed"
        lines = [
            f"{verb} asset '{key}' ({href}) of '{self.collection}': the partition reference "
            "names the same files. No data file changes"
            for key, href in self.removed
        ]
        if self.kept_glob is not None:
            lines.append(
                f"Kept partition:glob of '{self.collection}': {self.kept_glob} is not below "
                f"{self.base}. To point it there, delete the field and run this again"
            )
        return lines


def _files_of(collection_dir: Path, pattern: str) -> set[Path]:
    """The local files that ``pattern`` matches, with symlinks resolved."""
    try:
        return {path.resolve() for path in collection_dir.glob(pattern) if path.is_file()}
    except (NotImplementedError, ValueError):  # not a relative pattern pathlib accepts
        return set()


def _item_files(document: dict[str, Any], collection_dir: Path) -> set[Path]:
    """The partition files that the items of a collection name."""
    root = collection_dir.resolve()
    item_paths: list[Path] = []
    for link, href, _ in iter_links(document, collection_dir, ("item", "child")):
        path = contained_link_target(root, collection_dir, href)
        if path is None:
            continue
        if link["rel"] == "item":
            item_paths.append(path)
        elif path.name == "catalog.json" and path.is_file():
            item_paths.extend(item for _href, item in owned_item_hrefs(path, catalog_root=root))
    return {root / name for path in item_paths for name in _partition_files_of(path, root)}


def _linked_partitions(collection_dir: Path, keys: Iterable[Mapping[str, Any]]) -> set[Path]:
    """Each Parquet file below the directories of ``keys`` that an item or the collection names."""
    pattern = PurePosixPath(_partition_pattern(key["name"] for key in keys))
    root = collection_dir.resolve()
    path = root / "collection.json"
    linked = _item_files(read_object(path) or {}, root)
    linked |= {root / name for name in _partition_files_of(path, root) if "*" not in name}
    return {
        path
        for path in linked
        if len(path.relative_to(root).parts) == len(pattern.parts) and path.match(str(pattern))
    }


def linked_file_count(collection_dir: Path) -> int:
    """How many partition files the collection names. Zero without a ``partition:file_count``."""
    document = read_object(collection_dir / "collection.json") or {}
    if not isinstance(document.get("partition:file_count"), int):
        return 0
    return len(_linked_partitions(collection_dir, document.get("partition:keys") or ()))


def lower_file_count(collection_dir: Path, before: int) -> None:
    """Take the files that left the collection since ``before`` off ``partition:file_count``."""
    gone = before - linked_file_count(collection_dir)
    if not before or gone <= 0:
        return
    path = collection_dir / "collection.json"
    if path.is_file():
        document = json.loads(path.read_text(encoding="utf-8"))
        document["partition:file_count"] = max(document["partition:file_count"] - gone, 0)
        write_json_atomic(path, document)


def _is_data_glob(asset: object) -> bool:
    """Whether an asset is a pattern of Parquet data, the kind of asset that can repeat partitions."""
    if not isinstance(asset, dict):
        return False
    href, roles, media_type = asset.get("href"), asset.get("roles"), asset.get("type")
    return (
        isinstance(href, str)
        and is_glob_href(href)
        and href.lower().endswith(".parquet")
        and isinstance(roles, list)
        and "data" in roles
        and "source" not in roles
        and (media_type is None or "parquet" in str(media_type).lower())
    )


def reference_partitions(
    document: dict[str, Any], collection_dir: Path, collection_path: str, remote: object
) -> PartitionReference:
    """Point ``partition:glob`` below ``remote``, and drop each asset that repeats the partitions.

    An absolute ``partition:glob`` stays, because its author can name another host.
    """
    if not is_partitioned(document):
        return PartitionReference(collection_path)
    base = None
    if isinstance(remote, str) and remote.startswith(_LISTABLE_SCHEMES):
        base = f"{remote.rstrip('/')}/{collection_path}/"
    declared = document.get("partition:glob") or None
    pattern = _layout_pattern(document)
    kept_glob = None
    changed = False
    authored = authored_glob(document)
    if base is not None and authored is not None:
        kept_glob = None if authored.startswith(base) else authored
    elif base is not None and (own := _pattern_below(declared, None) or pattern):
        document["partition:glob"] = base + own
        changed = True

    glob = document.get("partition:glob") if has_listable_glob(document) else None
    published = _pattern_below(glob, base) if glob and base and glob.startswith(base) else None
    item_files: set[Path] | None = None

    def repeats(href: str) -> bool:
        """Whether the partition reference names every file that ``href`` names, and no others."""
        nonlocal item_files
        if href == glob:
            return True
        local = _pattern_below(href, base)
        if local is None or not (published or pattern):
            return False
        files = _files_of(collection_dir, local)
        whole = published or str(pattern)
        if item_files is None:
            item_files = _item_files(document, collection_dir)
        # In a partial checkout, only the items tell of the partitions that are not on disk.
        if local != whole and (
            not files or files != _files_of(collection_dir, whole) or item_files - files
        ):
            return False
        return bool(published) or (bool(item_files) and files <= item_files)

    found = document.get("assets")
    assets: dict[str, Any] = found if isinstance(found, dict) else {}
    removed = []
    for key, asset in list(assets.items()):
        if _is_data_glob(asset) and repeats(asset["href"]):
            del assets[key]
            removed.append((key, asset["href"]))
    return PartitionReference(
        collection_path, changed or bool(removed), tuple(removed), kept_glob, base
    )


def _pattern_below(glob: object, base: str | None) -> str | None:
    """The part of ``glob`` below the collection: a relative glob, or one that starts with ``base``."""
    if not isinstance(glob, str):
        return None
    if base is not None and glob.startswith(base):
        glob = glob[len(base) :]
    pattern = glob.removeprefix("./")
    outside = "://" in pattern or pattern.startswith(("/", "../"))
    return None if outside else pattern or None


def configured_remote(
    catalog_root: Path, collection_dir: Path, *, state: ConfigSource | None = None
) -> str | None:
    """The remote setting of a collection. None for one in ``config.yaml``, which Portolan refuses."""
    try:
        remote = get_setting(
            "remote", catalog_path=catalog_root, collection_path=collection_dir, state=state
        )
    except ValueError:
        return None
    return str(remote) if remote else None


def reference_published_partitions(
    content: bytes,
    collection_dir: Path,
    collection_path: str,
    destination: str,
    *,
    remote: object = None,
) -> tuple[bytes, PartitionReference]:
    """The bytes of a ``collection.json`` with its partition reference below ``destination``.

    The URL that ``add`` built from the configured ``remote`` moves with the copy.
    """
    unchanged = PartitionReference(collection_path)
    try:
        document = json.loads(content)
    except ValueError:
        return content, unchanged
    if not isinstance(document, dict):
        return content, unchanged
    built = [
        f"{str(base).rstrip('/')}/{collection_path}/{_layout_pattern(document)}"
        for base in (remote, destination)
    ]
    if remote and document.get("partition:glob") == built[0] != built[1]:
        document["partition:glob"] = None
    reference = reference_partitions(document, collection_dir, collection_path, destination)
    if reference.changed:
        content = json.dumps(document, indent=2).encode("utf-8")
    return content, reference


def tree_pattern(
    document: dict[str, Any], collection_dir: Path, collection_path: str, remote: object = None
) -> str | None:
    """The local pattern of a bucket ``partition:glob``, or None when no file on disk matches it.

    A glob outside a configured ``remote`` names other files, whatever the tree holds.
    """
    if not has_listable_glob(document):
        return None
    listable = str(remote).startswith(_LISTABLE_SCHEMES)
    if listable and not document["partition:glob"].startswith(f"{str(remote).rstrip('/')}/"):
        return None
    pattern = _pattern_in(collection_path, document["partition:glob"])
    return pattern if pattern and _matches(collection_dir, pattern) else None


def unmatched_patterns(
    document: dict[str, Any], collection_dir: Path, collection_path: str
) -> list[str]:
    """Each local file pattern of a collection that no file matches."""
    found = [
        href.removeprefix("./")
        for href in _glob_hrefs(document)
        if "://" not in href
        and not (collection_dir / href).exists()  # a file name can hold a bracket
    ]
    # Items name their own files. Without items, the partition: fields are the only claim.
    links = document.get("links")
    external = has_listable_glob(document) and not _pattern_in(
        collection_path, document["partition:glob"]
    )
    if (
        is_partitioned(document)
        and not external
        and not found
        and not any(isinstance(k, dict) and k.get("rel") == "item" for k in links or ())
    ):
        declared = document.get("partition:glob")
        pattern = _pattern_in(collection_path, declared) if isinstance(declared, str) else None
        found = [found for found in (pattern or _layout_pattern(document),) if found]
    return [
        pattern
        for pattern in dict.fromkeys(found)
        if not pattern.startswith("/") and not _matches(collection_dir, pattern)
    ]


def missing_partitions(catalog_root: Path, collection: str, published: Iterable[str]) -> list[str]:
    """The partition files a collection declares that neither the disk nor ``published`` holds."""
    collection_dir = catalog_root / collection
    path = collection_dir / "collection.json"
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(document, dict) or not is_partitioned(document):
        return []

    remote = set(published)
    declared: dict[str, bool] = {}
    for _href, item_path in owned_item_hrefs(path, catalog_root=catalog_root):
        for name in _partition_files_of(item_path, catalog_root.resolve()):
            declared[name] = name in remote or (catalog_root / name).exists()
    if declared:
        return sorted(name for name, exists in declared.items() if not exists)
    return [
        name
        for pattern in unmatched_patterns(document, collection_dir, collection)
        if not fnmatch.filter(remote, name := f"{collection}/{pattern}")
    ]


def _partition_files_of(item_path: Path, root: Path) -> list[str]:
    """The data files of an item in a Hive directory, by their paths below root."""
    assets = (read_object(item_path) or {}).get("assets")
    files = []
    for asset in assets.values() if isinstance(assets, dict) else ():
        href = asset.get("href") if isinstance(asset, dict) else None
        if not isinstance(href, str) or "://" in href or "data" not in (asset.get("roles") or ()):
            continue
        path = contained_asset_path(root, item_path.parent, href)
        target = contained_path(root, path) if path is not None else None
        name = target.relative_to(root) if target is not None else None
        if name is not None and any(_HIVE_DIR.match(part) for part in name.parts):
            files.append(name.as_posix())
    return files


def require_partitions(catalog_root: Path, collection: str, published: Iterable[str]) -> None:
    """Refuse to publish a collection that declares partition files nobody holds."""
    missing = missing_partitions(catalog_root, collection, published)
    if missing:
        from portolan_core.errors import PartitionFilesMissingError

        raise PartitionFilesMissingError(collection, missing)


def get_partition_metadata(
    output_dir: Path,
    strategy: str | None = None,
    partition_columns: list[str] | None = None,
    description: str | None = None,
    descriptions: dict[str, str] | None = None,
) -> dict[str, object]:
    """Extract partition metadata from Hive-style output directory."""
    # Auto-detect partition columns if not provided
    if partition_columns is None:
        detected = detect_partitioning(output_dir)
        if detected:
            partition_columns = [k["name"] for k in detected["partition:keys"]]
        else:
            # Fall back to strategy-based column
            strategy = strategy or DEFAULT_STRATEGY
            partition_columns = [PARTITION_COLUMNS.get(strategy, f"{strategy}_cell")]

    # Detect strategy from column names if not provided
    detected_strategy = strategy
    if detected_strategy is None:
        for strategy_name, col in PARTITION_COLUMNS.items():
            if col in partition_columns:
                detected_strategy = strategy_name
                break

    # Count files across all partition directories
    file_count = _count_partition_files(output_dir, partition_columns)

    # Build partition key definitions
    keys: list[dict[str, str]] = []
    for col in partition_columns:
        key_def: dict[str, str] = {"name": col, "type": "string"}

        # Add description if provided
        if descriptions and col in descriptions:
            key_def["description"] = descriptions[col]
        elif description and len(partition_columns) == 1:
            key_def["description"] = description
        elif detected_strategy and col == PARTITION_COLUMNS.get(detected_strategy):
            key_def["description"] = (
                f"{detected_strategy.upper()} spatial partition cell identifier"
            )

        keys.append(key_def)

    result: dict[str, Any] = {
        "partition:scheme": "hive",
        "partition:keys": keys,
        "partition:file_count": file_count,
    }

    # Only include strategy if detected (avoid null in JSON output)
    if detected_strategy is not None:
        result["partition:strategy"] = detected_strategy

    return result


def _partition_pattern(partition_columns: Iterable[str]) -> str:
    """The glob of the Parquet files below the directories of these columns."""
    return "/".join([*(f"{col}=*" for col in partition_columns), "*.parquet"])


def _count_partition_files(directory: Path, partition_columns: list[str]) -> int:
    """Count parquet files across all partition directories."""
    if not partition_columns:
        return 0
    return len(list(directory.glob(_partition_pattern(partition_columns))))


def count_partitions(fields: Mapping[str, Any], collection_dir: Path) -> dict[str, Any]:
    """The partition fields, with a count that covers each linked file that is not here."""
    linked = _linked_partitions(collection_dir, fields["partition:keys"])
    absent = sum(not path.is_file() for path in linked)
    return {**fields, "partition:file_count": fields["partition:file_count"] + absent}


def detect_partitioning(directory: Path) -> dict[str, Any] | None:
    """Detect existing Hive-style partitioning in a directory."""
    # Guard: directory must exist
    if not directory.exists() or not directory.is_dir():
        return None

    # Only a directory that holds a Parquet file below it proves a partition key.
    partition_keys: list[str] = []

    def _scan_level(current_dir: Path, levels: tuple[str, ...] = ()) -> None:
        """Collect the keys above each Parquet file, outermost first."""
        if levels and any(current_dir.glob("*.parquet")):
            partition_keys.extend(key for key in levels if key not in partition_keys)
        if len(levels) >= MAX_PARTITION_DEPTH:
            return  # Prevent unbounded recursion
        for item in sorted(current_dir.iterdir()):
            match = _HIVE_DIR.match(item.name)
            if match and item.is_dir():
                _scan_level(item, (*levels, match.group(1)))

    _scan_level(directory)
    file_count = _count_partition_files(directory, partition_keys)
    if not file_count:
        return None

    # Try to detect strategy from column name
    strategy = None
    for strategy_name, col in PARTITION_COLUMNS.items():
        if col in partition_keys:
            strategy = strategy_name
            break

    result: dict[str, Any] = {
        "partition:scheme": "hive",
        "partition:keys": [{"name": key, "type": "string"} for key in partition_keys],
        "partition:file_count": file_count,
    }
    # Only include strategy if detected (avoid null in JSON output)
    if strategy is not None:
        result["partition:strategy"] = strategy
    return result


def validate_partition_schemas(directory: Path) -> SchemaValidationResult:
    """Validate schema consistency across all partitions in a Hive-partitioned collection."""
    # First detect the partition structure
    partition_info = detect_partitioning(directory)
    if partition_info is None:
        return SchemaValidationResult(
            is_consistent=True,
            schema=None,
            error_message="",
            partition_count=0,
        )

    partition_columns = [k["name"] for k in partition_info["partition:keys"]]

    # Build glob pattern to find all parquet files
    pattern_parts = [f"{col}=*" for col in partition_columns]
    pattern = "/".join(pattern_parts) + "/*.parquet"

    parquet_files = list(directory.glob(pattern))
    if not parquet_files:
        return SchemaValidationResult(
            is_consistent=True,
            schema=None,
            error_message="",
            partition_count=0,
        )

    # Read schema from first file as reference
    reference_file = parquet_files[0]
    try:
        count("parquet.opens")
        reference_schema = pq.read_schema(reference_file)
    except Exception as e:
        return SchemaValidationResult(
            is_consistent=False,
            schema=None,
            error_message=f"Failed to read schema from {reference_file}: {e}",
            partition_count=len(parquet_files),
        )

    # Compare all other files against reference
    for pq_file in parquet_files[1:]:
        try:
            count("parquet.opens")
            file_schema = pq.read_schema(pq_file)
        except Exception as e:
            return SchemaValidationResult(
                is_consistent=False,
                schema=None,
                error_message=f"Failed to read schema from {pq_file}: {e}",
                partition_count=len(parquet_files),
            )

        # Compare schemas
        if not _schemas_equal(reference_schema, file_schema):
            diff = _describe_schema_diff(reference_schema, file_schema, reference_file, pq_file)
            return SchemaValidationResult(
                is_consistent=False,
                schema=None,
                error_message=diff,
                partition_count=len(parquet_files),
            )

    return SchemaValidationResult(
        is_consistent=True,
        schema=reference_schema,
        error_message="",
        partition_count=len(parquet_files),
    )


def _schemas_equal(schema1: pa.Schema, schema2: pa.Schema) -> bool:
    """Check if two PyArrow schemas are equal."""
    if len(schema1) != len(schema2):
        return False

    # Build name->type maps for order-independent comparison
    fields1 = {f.name: f.type for f in schema1}
    fields2 = {f.name: f.type for f in schema2}

    return fields1 == fields2


def _describe_schema_diff(
    schema1: pa.Schema,
    schema2: pa.Schema,
    file1: Path,
    file2: Path,
) -> str:
    """Generate a human-readable description of schema differences."""
    fields1 = {f.name: f.type for f in schema1}
    fields2 = {f.name: f.type for f in schema2}

    diffs: list[str] = []

    # Fields in first but not second
    only_in_first = set(fields1.keys()) - set(fields2.keys())
    if only_in_first:
        diffs.append(f"Columns only in {file1.name}: {sorted(only_in_first)}")

    # Fields in second but not first
    only_in_second = set(fields2.keys()) - set(fields1.keys())
    if only_in_second:
        diffs.append(f"Columns only in {file2.name}: {sorted(only_in_second)}")

    # Fields with different types
    common_fields = set(fields1.keys()) & set(fields2.keys())
    diffs.extend(
        f"Column '{field}' type mismatch: {fields1[field]} vs {fields2[field]}"
        for field in sorted(common_fields)
        if fields1[field] != fields2[field]
    )

    return "; ".join(diffs) if diffs else "Unknown schema difference"


def partition_strategy(
    path: Path, catalog_root: Path | None, *, state: ConfigSource | None = None
) -> str | None:
    """Decide whether and how to partition a converted GeoParquet file."""
    if catalog_root is None:
        return None

    def _setting(key: str) -> Any:
        return _directory_setting(key, path.parent, catalog_root, state)

    if _setting("partitioning.enabled") is False:
        return None
    threshold_gb = float(_setting("partitioning.threshold_gb") or 2.0)
    if not should_partition(path, threshold_gb=threshold_gb):
        return None
    return str(_setting("partitioning.strategy") or DEFAULT_STRATEGY)


def _directory_setting(
    key: str, directory: Path, catalog_root: Path, state: ConfigSource | None
) -> Any:
    """Resolve a setting for the config hierarchy of ``directory``."""
    from portolan_cli.conversion_config import partition_override

    override = partition_override(directory)
    if override is not None and key in override.values:
        return override.values[key]
    if state is not None:
        return state.setting(key, collection_dir=directory)
    return get_setting(key, catalog_path=catalog_root, collection_path=directory)


def partition_vector_file(
    path: Path, catalog_root: Path | None, *, state: ConfigSource | None = None
) -> list[Path]:
    """Partition a converted GeoParquet file when ``partition_strategy`` says so.

    Args:
        path: The converted GeoParquet file.
        catalog_root: Catalog root, for the settings.
        state: The run state, which parses the config once per run.

    Returns:
        The partition files, or an empty list when the file stays whole.

    Raises:
        PartitionCollisionError: The directory already holds partitions.
    """
    strategy = partition_strategy(path, catalog_root, state=state)
    if strategy is None or catalog_root is None:
        return []

    from portolan_core.errors import PartitionCollisionError

    column = PARTITION_COLUMNS.get(strategy, f"{strategy}_cell")
    existing = sorted(p.name for p in path.parent.glob(f"{column}=*") if p.is_dir())
    if existing:
        raise PartitionCollisionError(str(path), str(path.parent), existing)

    target_rows = _directory_setting("partitioning.target_rows", path.parent, catalog_root, state)
    files = partition_geoparquet(
        input_path=path,
        output_dir=path.parent,
        strategy=strategy,
        target_rows=int(target_rows or 120_000),
    )
    if files:
        path.unlink(missing_ok=True)
    return files


def partition_columns_of(files: list[Path]) -> list[str]:
    """Return the Hive partition column names that ``files`` sit under."""
    return sorted({f.parent.name.split("=", 1)[0] for f in files if "=" in f.parent.name})


def strategy_of_column(column: str) -> str:
    """Return the strategy that writes partitions under ``column``."""
    for strategy, name in PARTITION_COLUMNS.items():
        if column in (name, f"{name}_prefix"):
            return strategy
    return column.removesuffix("_cell")


@dataclass(frozen=True)
class PartitionPreview:
    """The result of ``portolan partition --preview``. Nothing is written."""

    file: Path
    size_gb: float
    recommended: bool
    strategy: str
    target_rows: int

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan partition --preview``."""
        return {
            "file": str(self.file),
            "size_gb": round(self.size_gb, 2),
            "recommended_partition": self.recommended,
            "strategy": self.strategy,
            "target_rows": self.target_rows,
        }


@dataclass(frozen=True)
class PartitionOutcome:
    """The result of ``portolan partition``: the partition files it wrote."""

    input: Path
    output_dir: Path
    files: list[Path]

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan partition``."""
        return {
            "input": str(self.input),
            "output_dir": str(self.output_dir),
            "partitions": len(self.files),
            "files": [str(p) for p in self.files],
        }


def partition_file(
    input_file: Path,
    output_dir: Path | None,
    *,
    strategy: str = DEFAULT_STRATEGY,
    target_rows: int = DEFAULT_TARGET_ROWS,
    preview: bool = False,
    verbose: bool = False,
) -> PartitionPreview | PartitionOutcome:
    """Partition a GeoParquet file into ``output_dir``, or preview the partition."""
    if preview:
        threshold_gb = get_setting("partitioning.threshold_gb") or 2.0
        enabled = get_setting("partitioning.enabled")
        return PartitionPreview(
            file=input_file,
            size_gb=input_file.stat().st_size / (1024 * 1024 * 1024),
            recommended=should_partition(
                input_file, threshold_gb=float(threshold_gb), enabled=enabled is not False
            ),
            strategy=strategy,
            target_rows=target_rows,
        )

    from portolan_core.errors import PartitionError

    if output_dir is None:
        raise PartitionError("output_dir is required unless preview is set")
    output_dir.mkdir(parents=True, exist_ok=True)
    try:
        files = partition_geoparquet(
            input_path=input_file,
            output_dir=output_dir,
            strategy=strategy,
            target_rows=target_rows,
            verbose=verbose,
        )
    # geoparquet-io raises many types. The error keeps its message.
    except Exception as e:
        raise PartitionError(str(e)) from e
    return PartitionOutcome(input_file, output_dir, files)
