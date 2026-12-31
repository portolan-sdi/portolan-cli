"""LayerSource: a data source made of layers, and the driver that extracts it."""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import itertools
import logging
import re
import shutil
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

from portolan_cli.extract.common.completeness import (
    COUNT_MISMATCHES,
    IncompleteLayerError,
    RowCheck,
)
from portolan_cli.extract.common.orchestrator_base import (
    validate_extraction_catalog,
    validate_extraction_destinations,
    validate_extraction_state,
    validate_extraction_thumbnail,
)
from portolan_cli.extract.common.report import source_options_digest
from portolan_cli.extract.common.urls import redact_credentials
from portolan_cli.extract.redacted_logging import redacted_logs, still_redacted_logs
from portolan_core.errors import PortolanError
from portolan_core.stac_links import require_flat_collections
from portolan_core.trace import span, submit

if TYPE_CHECKING:
    from collections.abc import Callable

    import click

    from portolan_cli.extract.common.progress import (
        LayerProgressCallback,
        MessageCallback,
    )
    from portolan_cli.extract.common.report import (
        ExtractionReport,
        FolderCoverage,
        LayerResult,
        MetadataExtracted,
    )
    from portolan_cli.metadata_extraction import ExtractedMetadata
    from portolan_core.licensing import ResolvedLicense

logger = logging.getLogger(__name__)

# Collection metadata fetches run in parallel, as WFS ISO record fetches did.
_METADATA_WORKERS = 4


class EmptyLayerError(Exception):
    """Raised by ``fetch`` when the layer has no features."""


class NoLayersSelectedError(PortolanError):
    """Raised when a run selects no layer to extract.

    Error code: PRTLN-EXT003.
    """

    code = "PRTLN-EXT003"


@dataclass(frozen=True)
class LayerRef:
    """One layer that a source serves, and the one identity of that layer.

    Attributes:
        id: Layer id as the source knows it. A numeric filter pattern matches it.
        name: Qualified layer name, such as ``workspace:layer``. Filters match it and its leaf.
        path: Collection directory in the catalog. None uses the name. A collision adds a hash.
        plain_path: The path without the hash of a collision. The driver sets it.
        data: The source's own data for the layer. The driver does not read it.
        notes: Warnings that a dry run reports for the layer.
        skip_reason: Why the layer cannot be fetched, so it is ``skipped``. None fetches it.
        kind: ``layer`` (spatial), ``table`` (no geometry), or ``raster`` (image).
        explicit: True when the user named this layer. A named layer with 0 features fails.
    """

    id: int
    name: str
    path: str | None = None
    data: Any = None
    notes: tuple[str, ...] = ()
    skip_reason: str | None = None
    kind: Literal["layer", "table", "raster"] = "layer"
    explicit: bool = False
    plain_path: str | None = None
    # Service URL and source-native layer identifier.
    source_identity: tuple[str, str] | None = field(default=None, repr=False)
    # Content-changing options in a JSON-compatible form.
    source_options: dict[str, Any] = field(default_factory=dict, repr=False, hash=False)


@dataclass
class Discovery:
    """What ``discover`` found at a source.

    Attributes:
        source_url: URL that the report records and that the other methods receive as ``source``.
        layers: Layers in discovery order.
        metadata: Service metadata for the report. None records the URL only.
        catalog_seed: Metadata that seeds the catalog ``metadata.yaml``.
        license_url: License URL that the source publishes, if any.
        catalog_title: Title for a new catalog, or None for the default.
        catalog_description: Description for a new catalog, or None.
        root_metadata: ``(title, description)`` for a new ``catalog.json``, or None.
        folder_coverage: Folders that a services-root traversal visited.
        empty_reason: Why ``layers`` is empty, for the error that a run with no layers raises.
        filtered: True when ``discover`` already applied the layer filters.
    """

    source_url: str
    layers: list[LayerRef]
    metadata: MetadataExtracted | None = None
    catalog_seed: ExtractedMetadata | None = None
    license_url: str | None = None
    catalog_title: str | None = None
    catalog_description: str | None = None
    root_metadata: tuple[str | None, str | None] | None = None
    folder_coverage: FolderCoverage | None = None
    empty_reason: str | None = None
    filtered: bool = False


@dataclass(frozen=True)
class LayerMetadata:
    """Descriptive metadata for one layer's collection.

    Attributes:
        title: Collection title.
        description: Collection description.
        keywords: Discovery keywords.
        layer_name: Layer name for the processing notes. None uses the name.
        source_type: ``source_type`` in ``metadata.yaml``. None uses the source's name.
        source_url: Layer URL for provenance. None uses the source link.
        record: A full metadata record, such as ISO 19139, that replaces the fields above.
        record_label: Name of the record kind for the progress message.
    """

    title: str | None = None
    description: str | None = None
    keywords: list[str] | None = None
    layer_name: str | None = None
    source_type: str | None = None
    source_url: str | None = None
    record: ExtractedMetadata | None = None
    record_label: str = "metadata record"


@dataclass(frozen=True)
class SourceLink:
    """A provenance ``via`` link from a collection to the original layer."""

    href: str
    title: str


@dataclass(frozen=True)
class LayerSourceOptions:
    """Options for ``run_layer_extraction``.

    Attributes:
        layer_filter: Glob patterns of layer names to include. None includes all.
        layer_exclude: Glob patterns of layer names to exclude.
        resume: Skip layers that succeeded or were empty in the previous report.
        dry_run: Report the layers without writing anything.
        raw: Write the layer files and the report, but no catalog.
        retries: Attempts per layer.
        retry_delay: Seconds before the first retry. Later retries double it.
        workers: Layers to fetch at the same time.
        layer_timeout: Seconds a layer may run with more than one worker. None sets no limit.
        catalog_id: Catalog id. None derives it from the output directory.
        license: SPDX license identifier, or ``other`` with ``license_url``.
        license_url: URL of the license text.
        allow_incomplete: Keep a layer whose ``LayerFetch`` is ``incomplete``, after the retries.
    """

    layer_filter: list[str] | None = None
    layer_exclude: list[str] | None = None
    resume: bool = False
    dry_run: bool = False
    raw: bool = False
    retries: int = 3
    retry_delay: float = 1.0
    workers: int = 1
    layer_timeout: float | None = None
    catalog_id: str | None = None
    license: str | None = None
    license_url: str | None = None
    allow_incomplete: bool = False


@dataclass(frozen=True)
class LayerFetch:
    """What ``fetch`` wrote, with the facts that the extraction report records.

    Attributes:
        rows: Rows in the data file.
        check: Comparison of the rows with the source's own count. None makes no claim.
        request: Request settings to record, such as the CRS. The values must fit in JSON.
        warnings: Messages about the layer for the report.
        incomplete: Error that fails the layer, unless ``allow_incomplete`` keeps it.
    """

    rows: int
    check: RowCheck | None = None
    request: dict[str, Any] | None = None
    warnings: tuple[str, ...] = ()
    incomplete: IncompleteLayerError | None = None


@runtime_checkable
class LayerSource(Protocol):
    """A data source that serves named layers.

    Attributes:
        name: The subcommand name, and the default ``source_type`` in seeded metadata.
        summary: One line that describes the source.
    """

    name: str
    summary: str

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        """Find the layers at ``source`` and the catalog-level metadata."""
        ...

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
        """Write ``layer`` to ``dest`` as Parquet. Return the row count or a ``LayerFetch``."""
        ...

    def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata | None:
        """Return the metadata for the layer's collection, or None to skip it."""
        ...

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> list[str] | None:
        """Write style or legend files next to the layer's data, or do nothing.

        Return what the styles lost in conversion. The extraction report lists it.
        """
        ...

    def source_link(self, source: str, layer: LayerRef) -> SourceLink | None:
        """Return the ``via`` link to the original layer, or None."""
        ...


def slugify(name: str) -> str:
    """Convert a name to a filesystem-safe slug, ``unnamed`` when nothing is left."""
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower())
    slug = re.sub(r"_+", "_", slug).strip("_")
    return slug or "unnamed"


def assign_paths(items: list[tuple[str, str]]) -> list[str]:
    """Return a path for each ``(path, identity)``, with a hash suffix only on collision."""
    counts = Counter(path for path, _ in items)
    taken = set(counts)
    paths: list[str] = []
    for path, identity in items:
        chosen = path
        digest = identity
        while counts[path] > 1 and chosen in taken:
            digest = hashlib.sha256(digest.encode()).hexdigest()
            chosen = f"{path}_{digest[:6]}"
        taken.add(chosen)
        paths.append(chosen)
    return paths


def separate_layers(layers: list[LayerRef]) -> list[LayerRef]:
    """Give each layer that can be fetched its own path. Call it before any filter."""
    fetched = [layer for layer in layers if layer.skip_reason is None]
    plain = [layer.path or slugify(layer.name) for layer in fetched]
    ids = [f"{layer.name}:{layer.id}" for layer in fetched]
    placed = iter(
        [
            replace(layer, path=path, plain_path=layer.plain_path or old)
            for layer, old, path in zip(
                fetched, plain, assign_paths(list(zip(plain, ids, strict=True))), strict=True
            )
        ]
    )
    return [layer if layer.skip_reason else next(placed) for layer in layers]


def _warn_of_old_paths(
    layers: list[LayerRef], output_dir: Path, on_message: MessageCallback | None
) -> None:
    """Name existing collections outside the current layer layout that may hold stale data."""
    from portolan_cli.extract.common.progress import emit_message
    from portolan_core.stac_links import catalog_collections

    moved: dict[str, list[str]] = {}
    for layer in layers:
        if layer.skip_reason is None and layer.plain_path and layer.path:
            moved.setdefault(layer.plain_path, []).append(layer.path)
    used = {layer.path for layer in layers}
    warned: set[str] = set()
    for old, new in moved.items():
        files = ("collection.json", f"{PurePath(old).name}.parquet")
        if old not in used and any((output_dir / old / name).is_file() for name in files):
            emit_message(
                on_message,
                "warn",
                f"{output_dir / old} holds a collection from an earlier run. Several layers of the "
                f"source have that name, so their data now goes to {', '.join(new)}. Nothing updates "
                f"{old} any more. Remove it when you have checked the new collections.",
            )
            warned.add(old)
    if (output_dir / "catalog.json").is_file():
        for old in sorted(set(catalog_collections(output_dir)) - used - warned):
            emit_message(
                on_message,
                "warn",
                f"{output_dir / old} is outside the current extraction paths and may hold stale data. "
                "It remains in the catalog. Check it before publishing.",
            )


def _layers_by_path(discovery: Discovery) -> dict[str, LayerRef]:
    """Map each data file to its layer. A skipped layer writes no file."""
    return {layer_path(layer): layer for layer in discovery.layers if layer.skip_reason is None}


def layer_path(layer: LayerRef) -> str:
    """Return the layer's data file, relative to the catalog."""
    from portolan_cli.input_hardening import InputValidationError

    collection = layer.path or slugify(layer.name)
    segments = collection.split("/")
    if any(char in collection for char in "\\:") or any(
        part in ("", ".", "..") for part in segments
    ):
        raise InputValidationError(
            f"Layer '{layer.name}' has the collection path {collection!r}, which is not "
            "a relative /-separated path inside the catalog."
        )
    return f"{collection}/{segments[-1]}.parquet"


def filter_refs(
    layers: list[LayerRef], include: list[str] | None, exclude: list[str] | None
) -> list[LayerRef]:
    """Keep the layers that the include and exclude patterns select."""
    from portolan_cli.extract.common.filters import is_glob, layer_matches

    include = include or []
    exclude = exclude or []
    sample = ", ".join(layer.name for layer in layers[:3]) or "none"
    for pattern in (*include, *exclude):
        if not any(layer_matches(layer.id, layer.name, pattern) for layer in layers):
            logger.warning(
                "Layer pattern %r matches no layer. Layers at the source include: %s",
                pattern,
                sample,
            )
    kept: list[LayerRef] = []
    for layer in layers:
        hits = [p for p in include if layer_matches(layer.id, layer.name, p)]
        if include and not hits:
            continue
        if any(layer_matches(layer.id, layer.name, p) for p in exclude):
            continue
        named = any(not is_glob(p) for p in hits)
        kept.append(replace(layer, explicit=True) if named else layer)
    return kept


def _select_layers(discovery: Discovery, options: LayerSourceOptions) -> list[LayerRef]:
    """Filter the discovered layers. Raise when the run selects none."""
    layers = discovery.layers
    filters = options.layer_filter or options.layer_exclude
    if not discovery.filtered:
        layers = filter_refs(layers, options.layer_filter, options.layer_exclude)
    if layers:
        return layers
    source = redact_credentials(discovery.source_url)
    if filters and (discovery.layers or discovery.filtered):
        count = len(discovery.layers)
        noun = "layer" if count == 1 else "layers"
        listed = f" The source lists {count} {noun}." if not discovery.filtered else ""
        raise NoLayersSelectedError(
            f"No layer at {source} matches the layer filters.{listed}", source=source
        )
    reason = discovery.empty_reason or "The source lists no layers."
    raise NoLayersSelectedError(f"No layers to extract from {source}. {reason}", source=source)


def _package_version(name: str) -> str:
    try:
        return version(name)
    except PackageNotFoundError:
        return "unknown"


def build_report(
    discovery: Discovery,
    results: list[LayerResult],
    *,
    wall_duration_seconds: float | None = None,
) -> ExtractionReport:
    """Build the extraction report for ``results``."""
    from portolan_cli.extract.common.report import (
        ExtractionReport,
        ExtractionSummary,
        MetadataExtracted,
    )

    # The report keeps a local path, because push never publishes .portolan.
    # ``_result`` already removed the credential of each error.
    source_url = redact_credentials(discovery.source_url)

    summary = ExtractionSummary(
        total_layers=len(results),
        succeeded=sum(1 for r in results if r.status == "success"),
        failed=sum(1 for r in results if r.status == "failed"),
        skipped=sum(1 for r in results if r.status == "skipped"),
        empty=sum(1 for r in results if r.status == "empty"),
        total_features=sum(r.features or 0 for r in results),
        total_size_bytes=sum(r.size_bytes or 0 for r in results),
        total_duration_seconds=sum(r.duration_seconds or 0.0 for r in results),
        wall_duration_seconds=wall_duration_seconds,
    )
    metadata = replace(discovery.metadata, source_url=source_url) if discovery.metadata else None
    metadata = metadata or MetadataExtracted(
        source_url=source_url,
        description=None,
        attribution=None,
        keywords=None,
        producer=None,
        processing_notes=None,
        known_issues=None,
        license_info_raw=None,
    )
    return ExtractionReport(
        extraction_date=datetime.now(UTC).isoformat(),
        source_url=source_url,
        portolan_version=_package_version("portolan-cli"),
        gpio_version=_package_version("geoparquet-io"),
        metadata_extracted=metadata,
        layers=results,
        summary=summary,
        folder_coverage=discovery.folder_coverage,
    )


def _result(layer: LayerRef, status: str, **fields: Any) -> LayerResult:
    from portolan_cli.extract.common.report import LayerResult

    values: dict[str, Any] = {
        "features": None,
        "size_bytes": None,
        "duration_seconds": None,
        "output_path": None,
        "warnings": [],
        "error": None,
        "attempts": 0,
    }
    values.update(fields)
    # The terminal, the JSON envelope, and the report show these messages.
    values["error"] = values["error"] and redact_credentials(values["error"])
    values["warnings"] = [redact_credentials(warning) for warning in values["warnings"]]
    return LayerResult(
        id=layer.id,
        name=layer.name,
        status=status,
        source_identity=layer.source_identity,
        source_options_sha256=source_options_digest(layer.source_options),
        **values,
    )


def _skipped(layer: LayerRef) -> LayerResult:
    return _result(
        layer,
        "skipped",
        features=0,
        size_bytes=0,
        duration_seconds=0.0,
        output_path="",
        error=layer.skip_reason,
    )


def _pending(layer: LayerRef) -> LayerResult:
    if layer.skip_reason:
        return _skipped(layer)
    return _result(
        layer,
        "pending",
        features=0,
        size_bytes=0,
        duration_seconds=0.0,
        output_path="",
        warnings=list(layer.notes),
    )


@dataclass(frozen=True)
class _Staged:
    """A fetched layer before it moves into the catalog."""

    result: LayerResult
    path: Path | None


@dataclass
class _Run:
    """One extraction: the source, its discovery, and where it writes."""

    source: LayerSource
    discovery: Discovery
    output_dir: Path
    options: LayerSourceOptions
    on_progress: LayerProgressCallback | None
    # Index of each layer in the run, by data file, for the progress events of a worker.
    positions: dict[str, int] = field(default_factory=dict)
    total: int = 0
    destinations: dict[Path, bool] = field(default_factory=dict)
    staging_root: Path = field(init=False)
    # Data files of the layers that timed out. Their retries stop.
    abandoned: set[str] = field(default_factory=set)
    # Set after the fetch step. A late worker then removes the staging root.
    ended: threading.Event = field(default_factory=threading.Event)

    def __post_init__(self) -> None:
        self.staging_root = self.output_dir / ".portolan" / "staging" / uuid.uuid4().hex

    def fetch_layer(self, layer: LayerRef) -> LayerResult:
        """Fetch one layer with retry, move it into place, and return its result."""
        return self.promote(self.stage_layer(layer))

    def stage_layer(self, layer: LayerRef) -> _Staged:
        """Stage one layer inside an ``extract.layer`` span."""
        root = self.staging_root / uuid.uuid4().hex
        try:
            with span("extract.layer", layer=layer.name) as stage:
                staged = self._stage_layer(layer, root)
                result = staged.result
                stage.set(
                    status=result.status,
                    features=result.features,
                    duration_seconds=result.duration_seconds,
                    attempts=result.attempts,
                )
                return staged
        finally:
            if layer_path(layer) in self.abandoned or self.ended.is_set():
                shutil.rmtree(root, ignore_errors=True)
                if self.ended.is_set():
                    self.remove_empty_staging()

    def _fetch_once(self, layer: LayerRef, staged: Path, *, last: bool) -> LayerFetch:
        """Fetch one layer. A failure that a retry cannot change becomes a ``PermanentError``."""
        from portolan_cli.extract.common.retry import (
            PERMANENT_NOTE,
            PermanentError,
            permanent_status,
        )

        try:
            fetched = self.source.fetch(self.discovery.source_url, layer, staged)
            if isinstance(fetched, int):
                return LayerFetch(fetched)
            err = fetched.incomplete
            if err and not (self.options.allow_incomplete and (last or not err.retry)):
                raise err
            return fetched
        except IncompleteLayerError as err:
            if err.retry:
                raise
            raise PermanentError(str(err)) from err
        except Exception as err:
            status = permanent_status(err)
            if status is None:
                raise
            # HTTP 401, 403, 404, or a token error: a retry cannot change it.
            raise PermanentError(f"{err} The server answered {status}. {PERMANENT_NOTE}") from err

    def _stage_layer(self, layer: LayerRef, root: Path) -> _Staged:
        """Fetch one layer with retry, and write its styles, into a staging tree."""
        from portolan_cli.extract.common.retry import (
            PermanentError,
            RetryConfig,
            retry_with_backoff,
        )

        relative = layer_path(layer)
        staged = root / relative

        attempts = itertools.count(1)

        def attempt() -> tuple[LayerFetch, float]:
            number = next(attempts)
            last = number >= self.options.retries
            if relative in self.abandoned:
                raise TimeoutError(f"Layer {layer.name} timed out")
            if number > 1:
                with contextlib.suppress(FileNotFoundError):
                    shutil.rmtree(root)
            staged.parent.mkdir(parents=True, exist_ok=True)
            start = time.monotonic()
            fetched = self._fetch_once(layer, staged, last=last)
            if fetched.rows == 0:
                # A source that writes 0 rows has no features, as one that raises.
                raise EmptyLayerError(f"Layer {layer.name} has no features")
            if not staged.is_file():
                raise FileNotFoundError(f"Layer {layer.name} did not write {staged.name}")
            return fetched, time.monotonic() - start

        outcome = retry_with_backoff(
            attempt,
            RetryConfig(
                max_attempts=max(self.options.retries, 1), initial_delay=self.options.retry_delay
            ),
            give_up_on=(EmptyLayerError, PermanentError),
            on_retry=lambda attempt, err: self._report_retry(layer, attempt, err),
        )
        style_losses: list[str] = []
        if outcome.success and outcome.value is not None and relative not in self.abandoned:
            style_losses = self._styles(layer, staged.parent)
        if relative in self.abandoned:
            return _Staged(_result(layer, "failed", error="Timed out"), None)
        if outcome.success and outcome.value is not None:
            fetched, duration = outcome.value
            for warning in fetched.warnings:
                logger.warning("Layer %s: %s", layer.name, redact_credentials(warning))
            result = _result(
                layer,
                "success",
                features=fetched.rows,
                size_bytes=staged.stat().st_size if staged.exists() else 0,
                duration_seconds=duration,
                output_path=relative,
                warnings=[*fetched.warnings, *style_losses],
                attempts=outcome.attempts,
                completeness=fetched.check.to_dict() if fetched.check else None,
                request=fetched.request,
            )
            return _Staged(result, staged)
        shutil.rmtree(root, ignore_errors=True)
        error = str(outcome.error) if outcome.error else "Unknown error"
        if isinstance(outcome.error, EmptyLayerError) and layer.explicit:
            # The user asked for this layer, so no data is a failure.
            error = f"Layer {layer.name} returned 0 features, and the run named it: {error}"
        elif isinstance(outcome.error, EmptyLayerError):
            logger.warning("Layer %s is empty (0 features), skipping", layer.name)
            return _Staged(
                _result(
                    layer,
                    "empty",
                    features=0,
                    size_bytes=0,
                    duration_seconds=0.0,
                    output_path=relative,
                    warnings=["Layer has no features"],
                    error=error,
                    attempts=outcome.attempts,
                ),
                None,
            )
        # A settled download is the cause of a PermanentError.
        causes = (outcome.error, outcome.error and outcome.error.__cause__)
        check = next((e.check for e in causes if isinstance(e, IncompleteLayerError)), None)
        failed = _result(
            layer,
            "failed",
            error=error,
            attempts=outcome.attempts,
            completeness=check.to_dict() if check else None,
        )
        return _Staged(failed, None)

    def promote(self, staged: _Staged) -> LayerResult:
        """Move a successful layer's data file and styles into its collection."""
        result = staged.result
        if staged.path is None or result.output_path is None:
            return result
        collection = (self.output_dir / result.output_path).parent
        # A person can have written the older style, so it stays, and the report says so.
        result.warnings += [
            f"styles/{sld.stem}.json is from before this run, and the new SLD is not converted"
            for sld in sorted((staged.path.parent / "styles").glob("*.sld"))
            if not sld.with_suffix(".json").exists()
            and (collection / "styles" / f"{sld.stem}.json").exists()
        ]
        files = [path for path in sorted(staged.path.parent.rglob("*")) if path.is_file()]
        if staged.path not in files:
            raise FileNotFoundError(f"Missing staged layer file: {staged.path}")
        validate_extraction_destinations(
            self.staging_root, (path.relative_to(self.staging_root) for path in files)
        )
        validate_extraction_destinations(
            self.output_dir,
            (
                (collection / path.relative_to(staged.path.parent)).relative_to(self.output_dir)
                for path in files
            ),
            known=self.destinations,
            reuse=Path(result.output_path),
        )
        for path in files:
            target = collection / path.relative_to(staged.path.parent)
            target.parent.mkdir(parents=True, exist_ok=True)
            path.replace(target)
        collection.mkdir(parents=True, exist_ok=True)
        return result

    def remove_empty_staging(self) -> None:
        """Remove empty staging directories without affecting other runs."""
        for directory in (self.staging_root, self.staging_root.parent):
            with contextlib.suppress(OSError):
                directory.rmdir()

    def _styles(self, layer: LayerRef, collection_dir: Path) -> list[str]:
        """Write the layer's styles, and return what they lost in conversion."""
        try:
            return self.source.styles(self.discovery.source_url, layer, collection_dir) or []
        except Exception as err:  # a missing style must not fail the layer
            logger.warning(
                "Style extraction failed for layer '%s'; skipping style.", layer.name, exc_info=True
            )
            return [f"Style extraction failed: {err}"]

    def _report_retry(self, layer: LayerRef, attempt: int, err: Exception) -> None:
        """Report the failed attempt that a retry follows."""
        relative, error = layer_path(layer), redact_credentials(str(err))
        logger.debug("Retry %d for layer %s: %s", attempt, layer.name, error)
        if relative in self.positions and relative not in self.abandoned:
            index = self.positions[relative]
            self.emit(index, self.total, layer, "retry", error, attempt=attempt)

    def emit(
        self,
        index: int,
        total: int,
        layer: LayerRef,
        status: str,
        error: str | None = None,
        *,
        attempt: int | None = None,
        feature_count: int | None = None,
    ) -> None:
        """Send one progress event of a layer."""
        from portolan_cli.extract.common.progress import emit_progress

        emit_progress(
            self.on_progress,
            index,
            total,
            layer.name,
            status,
            error=error,
            attempt=attempt,
            max_attempts=max(self.options.retries, 1),
            feature_count=feature_count,
        )

    def emit_end(self, index: int, total: int, layer: LayerRef, result: LayerResult) -> None:
        """Send the event that ends a layer, with its rows and attempts."""
        error = result.error if result.status == "failed" else None
        self.emit(
            index,
            total,
            layer,
            result.status,
            error,
            attempt=result.attempts,
            feature_count=result.features,
        )


def _previous_results(report_path: Path, *, allow_incomplete: bool) -> dict[str, LayerResult]:
    """Read completed layers whose report binds their file to a source identity."""
    from portolan_cli.extract.common.report import load_report

    by_path: dict[str, LayerResult] = {}
    for result in load_report(report_path).layers:
        mismatch = (result.completeness or {}).get("outcome") in COUNT_MISMATCHES
        if mismatch and not allow_incomplete:
            # Only --allow-incomplete accepts this layer, so fetch it again.
            continue
        if result.status in ("success", "empty") and result.output_path and result.source_identity:
            output_path = PurePath(result.output_path.replace("\\", "/")).as_posix()
            by_path[output_path] = replace(result, output_path=output_path)
    return by_path


def _resumed_result(
    layer: LayerRef,
    output_dir: Path,
    done_by_path: dict[str, LayerResult],
) -> LayerResult | None:
    """Return the earlier result that a resumed run keeps, or None to fetch."""
    relative = layer_path(layer)
    previous = done_by_path.get(relative)
    if (
        previous is None
        or previous.source_identity != layer.source_identity
        or previous.source_options_sha256 != source_options_digest(layer.source_options)
    ):
        return None
    if previous.status == "empty":
        # A named layer must have data, so a resumed run tries it again.
        if layer.explicit:
            return None
    elif not (output_dir / relative).is_file():
        return None
    return replace(previous, id=layer.id, name=layer.name)


def _fetch_sequential(
    run: _Run, plan: list[tuple[int, LayerRef, LayerResult | None]], total: int
) -> list[tuple[int, LayerResult]]:
    """Fetch the layers in order. A layer with a kept result reports at its own index."""
    results: list[tuple[int, LayerResult]] = []
    for index, layer, kept in plan:
        if kept is not None:
            _report_kept(run, index, total, layer)
            results.append((index, kept))
            continue
        run.emit(index, total, layer, "starting")
        run.emit(index, total, layer, "extracting")
        result = run.fetch_layer(layer)
        run.emit_end(index, total, layer, result)
        results.append((index, result))
    return results


def _report_kept(run: _Run, index: int, total: int, layer: LayerRef) -> None:
    """Report a layer that the run does not fetch: a skip reason, or a resumed result."""
    # "starting" prints the "[i/N] <name>" line that the skip line follows.
    run.emit(index, total, layer, "starting")
    run.emit(index, total, layer, "skipped", layer.skip_reason)


def _fetch_parallel(  # noqa: PLR0914 - one ordered fetch sequence
    run: _Run, jobs: list[tuple[int, LayerRef]], total: int
) -> list[tuple[int, LayerResult]]:
    """Fetch layers on worker threads, with a deadline per started layer."""
    workers = min(run.options.workers, len(jobs))
    timeout = run.options.layer_timeout
    logger.info("Extracting %d layers with %d workers", len(jobs), workers)
    lock = threading.Lock()
    started: dict[int, float] = {}
    results: list[tuple[int, LayerResult]] = []

    def task(index: int, layer: LayerRef) -> _Staged:
        with lock:
            started[index] = time.monotonic()
        with still_redacted_logs():
            return run.stage_layer(layer)

    def deadline(future: Future[_Staged]) -> float | None:
        index = futures[future][0]
        with lock:
            start = started.get(index)
        return None if start is None or timeout is None else start + timeout

    # No context manager: its exit waits for a timed-out thread.
    executor = ThreadPoolExecutor(max_workers=workers)
    timed_out = False
    try:
        futures = {submit(executor, task, index, layer): (index, layer) for index, layer in jobs}
        pending: set[Future[_Staged]] = set(futures)
        while pending:
            now = time.monotonic()
            deadlines = [d for f in pending if (d := deadline(f)) is not None]
            wait_for = max(0.1, min(d - now for d in deadlines)) if deadlines else 0.5
            done, pending = wait(pending, timeout=wait_for, return_when=FIRST_COMPLETED)
            for future in done:
                index, layer = futures[future]
                try:
                    result = run.promote(future.result())
                except Exception as err:  # one layer must not stop the run
                    logger.error("Layer %s failed: %s", layer.name, redact_credentials(str(err)))
                    result = _result(layer, "failed", error=str(err), attempts=1)
                run.emit_end(index, total, layer, result)
                results.append((index, result))
            now = time.monotonic()
            # A future that ended while the main thread was busy counts as done.
            expired = [
                f for f in pending if not f.done() and (d := deadline(f)) is not None and d <= now
            ]
            for future in expired:
                index, layer = futures[future]
                with lock:
                    elapsed = now - started[index]
                error = f"Timeout after {timeout}s"
                logger.error("Layer %s timed out after %ss", layer.name, timeout)
                run.emit(index, total, layer, "failed", error)
                results.append(
                    (
                        index,
                        _result(layer, "failed", duration_seconds=elapsed, error=error, attempts=1),
                    )
                )
                future.cancel()
                pending.discard(future)
                run.abandoned.add(layer_path(layer))
                timed_out = True
    finally:
        executor.shutdown(wait=not timed_out, cancel_futures=timed_out)
    return results


def _resolve_license(discovery: Discovery, options: LayerSourceOptions) -> ResolvedLicense | None:
    from portolan_core.licensing import resolve_harvest_license

    if options.raw:
        return None
    return resolve_harvest_license(
        cli_license=options.license,
        cli_license_url=options.license_url,
        harvested_license_url=discovery.license_url,
    )


def _post_init(
    source_name: str,
    discovery: Discovery,
    resolved_license: ResolvedLicense | None,
    on_message: MessageCallback | None,
) -> Callable[[Path, list[Path], bool], None]:
    def post_init(out: Path, files: list[Path], fresh: bool) -> None:
        from portolan_cli.extract.common.orchestrator_base import seed_catalog_metadata
        from portolan_cli.formats import is_geoparquet
        from portolan_cli.metadata_extraction import ExtractedMetadata
        from portolan_cli.stac import update_stac_metadata
        from portolan_core.config import set_setting

        # A plain Parquet output, from a table with no geometry, becomes a
        # tabular collection. add_files accepts it only with tabular support.
        if any(not is_geoparquet(path) for path in files):
            set_setting(out, "tabular.enabled", True)
        # Overwrite the init defaults only on a new catalog. A second
        # extraction into it must keep the root metadata.
        if fresh and discovery.root_metadata is not None:
            title, description = discovery.root_metadata
            update_stac_metadata(out / "catalog.json", title=title, description=description)
        # Seed metadata.yaml with the license before add_files checks for it.
        seed = discovery.catalog_seed
        if seed is None and resolved_license is not None:
            seed = ExtractedMetadata(source_type=source_name, source_url=discovery.source_url)
        seed_catalog_metadata(out, seed, resolved_license, on_message=on_message)

    return post_init


def _seed_collection(
    layer_source: LayerSource,
    source_url: str,
    collection_dir: Path,
    layer: LayerRef,
    meta: LayerMetadata,
) -> None:
    from portolan_cli.extract.common.metadata_seeding import seed_collection_metadata
    from portolan_cli.metadata_seeding import seed_metadata_yaml
    from portolan_cli.stac import update_stac_metadata

    if meta.record is not None:
        logger.info("Using %s for %s", meta.record_label, layer.name)
        # No placeholder: a collection inherits the catalog's license and contact.
        seed_metadata_yaml(
            meta.record, collection_dir / ".portolan" / "metadata.yaml", placeholders=False
        )
        update_stac_metadata(
            collection_dir / "collection.json", title=meta.title, description=meta.description
        )
        return
    link = layer_source.source_link(source_url, layer)
    seed_collection_metadata(
        collection_dir,
        source_type=meta.source_type or layer_source.name,
        source_url=meta.source_url or (link.href if link else source_url),
        layer_name=meta.layer_name or layer.name,
        title=meta.title,
        description=meta.description,
        keywords=meta.keywords,
    )


def seed_collections(
    layer_source: LayerSource,
    discovery: Discovery,
    output_dir: Path,
    report: ExtractionReport,
) -> None:
    """Seed ``metadata.yaml`` for each successful layer's collection."""
    by_path = _layers_by_path(discovery)
    done = [
        (result, by_path[result.output_path])
        for result in report.layers
        if result.status == "success" and result.output_path in by_path
    ]
    if not done:
        return
    source_url = discovery.source_url
    with ThreadPoolExecutor(max_workers=_METADATA_WORKERS) as executor:
        metadata = list(
            executor.map(lambda item: layer_source.layer_metadata(source_url, item[1]), done)
        )
    for (result, layer), meta in zip(done, metadata, strict=True):
        if meta is not None and result.output_path:
            _seed_collection(
                layer_source,
                source_url,
                output_dir / PurePath(result.output_path).parent,
                layer,
                meta,
            )


def build_catalog(
    layer_source: LayerSource,
    discovery: Discovery,
    output_dir: Path,
    report: ExtractionReport,
    *,
    resolved_license: ResolvedLicense | None = None,
    catalog_id: str | None = None,
    on_message: MessageCallback | None = None,
) -> None:
    """Build or extend the catalog around the layers that succeeded."""
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnails
    from portolan_cli.extract.common.orchestrator_base import (
        add_source_links,
        init_extracted_catalog,
        register_collection_styles,
    )
    from portolan_cli.report import reporting
    from portolan_cli.version_ops import commit_run
    from portolan_core.run_state import RunState

    output_dir = output_dir.resolve()
    # One run state holds the add and the thumbnails. The commit at the end
    # writes one version per collection and the catalog index once.
    state = RunState.open(output_dir)
    added = init_extracted_catalog(
        output_dir,
        report,
        catalog_id=catalog_id,
        title=discovery.catalog_title,
        description=discovery.catalog_description,
        post_init=_post_init(layer_source.name, discovery, resolved_license, on_message),
        state=state,
        on_message=on_message,
    )
    if added is None:
        return
    # A step after the add may raise. The files that the add finalized keep
    # their version, so the commit runs in any case.
    try:
        register_collection_styles(output_dir, report, include_legends=True, on_message=on_message)
        by_path = _layers_by_path(discovery)

        def link(result: LayerResult) -> SourceLink | None:
            layer = by_path.get(result.output_path or "")
            return layer_source.source_link(discovery.source_url, layer) if layer else None

        add_source_links(
            output_dir,
            report,
            url_builder=lambda source, result: found.href if (found := link(result)) else source,
            title_builder=lambda result: found.title if (found := link(result)) else result.name,
        )
        seed_collections(layer_source, discovery, output_dir, report)
        # Thumbnails come last: a Tk object freed by a worker thread aborts the process on Windows.
        files, versioned = added
        collection_ids = {path.parent.relative_to(output_dir).as_posix() for path in files}
        with reporting(_without_detail(on_message)):
            ensure_collection_thumbnails(
                output_dir,
                collection_ids,
                versioned_collections=versioned,
                state=state,
                validate_destination=lambda path: validate_extraction_thumbnail(output_dir, path),
            )
    finally:
        commit_run(state)


def _without_detail(on_message: MessageCallback | None) -> MessageCallback | None:
    """Return ``on_message`` without the detail lines, which only ``add --verbose`` prints."""
    if on_message is None:
        return None
    callback = on_message

    def report(level: str, text: str) -> None:
        if level != "detail":
            callback(level, text)

    return report


def run_layer_extraction(
    layer_source: LayerSource,
    source: str,
    output_dir: Path,
    options: LayerSourceOptions | None = None,
    *,
    on_progress: LayerProgressCallback | None = None,
    on_message: MessageCallback | None = None,
) -> ExtractionReport:
    """Extract the layers of ``source`` into a Portolan catalog.

    Args:
        layer_source: The source implementation.
        source: Service URL or other source locator.
        output_dir: Catalog directory.
        options: Extraction options. None uses the defaults.
        on_progress: Called with progress for each layer.
        on_message: Called as ``on_message(level, text)`` per notice. None logs the notices.

    Returns:
        The extraction report.

    Raises:
        MissingLicenseError: Before any download, when no license resolves outside raw mode.
        InputValidationError: Before any write, when a layer's ``path`` could leave the catalog.
    """
    with redacted_logs(source):
        return _run_layers(
            layer_source,
            source,
            output_dir.resolve(),
            options or LayerSourceOptions(),
            on_progress=on_progress,
            on_message=on_message,
        )


def _validate_layer_destinations(
    output_dir: Path, layers: list[LayerRef], *, raw: bool
) -> dict[Path, bool]:
    """Check selected output paths and catalog state before fetching layers."""
    destinations = [Path(layer_path(layer)) for layer in layers if not layer.skip_reason]
    planned = validate_extraction_destinations(output_dir, destinations)
    validate_extraction_state(output_dir, "extraction-report.json", directories=("staging",))
    if not raw and destinations:
        from portolan_cli.input_hardening import validate_collection_id

        collections = [path.parent for path in destinations]
        for collection in collections:
            validate_collection_id(collection.as_posix())
        validate_extraction_catalog(output_dir, collections, known=planned, data_paths=destinations)
        require_flat_collections(output_dir, (path.as_posix() for path in collections))
    return planned


def _run_layers(
    layer_source: LayerSource,
    source: str,
    output_dir: Path,
    options: LayerSourceOptions,
    *,
    on_progress: LayerProgressCallback | None,
    on_message: MessageCallback | None,
) -> ExtractionReport:
    from portolan_cli.extract.common.report import save_report

    with span("extract.discover") as stage:
        discovery = layer_source.discover(source, options)
        # A plugin source sets LayerRef.path. Check every discovered layer before
        # any write, because the catalog build reads the unfiltered list too.
        refs = []
        for layer in discovery.layers:
            layer_path(layer)
            service, native_id = layer.source_identity or (
                discovery.source_url,
                f"{layer.id}:{layer.name}",
            )
            refs.append(replace(layer, source_identity=(redact_credentials(service), native_id)))
        discovery.layers = separate_layers(refs)
        stage.set(layers=len(discovery.layers))
    with span("extract.filter") as stage:
        layers = _select_layers(discovery, options)
        stage.set(layers=len(layers))
    planned = _validate_layer_destinations(output_dir, layers, raw=options.raw)
    if options.dry_run:
        return build_report(discovery, [_pending(layer) for layer in layers])
    _warn_of_old_paths(layers, output_dir, on_message)

    resolved_license = _resolve_license(discovery, options)
    report_path = output_dir / ".portolan" / "extraction-report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    done_by_path = (
        _previous_results(report_path, allow_incomplete=options.allow_incomplete)
        if options.resume and report_path.exists()
        else {}
    )

    total = len(layers)
    positions = {
        layer_path(layer): index for index, layer in enumerate(layers) if layer.skip_reason is None
    }
    run = _Run(
        layer_source,
        discovery,
        output_dir,
        options,
        on_progress,
        positions,
        total,
        destinations=planned,
    )
    plan = [
        (
            index,
            layer,
            _skipped(layer)
            if layer.skip_reason
            else _resumed_result(layer, output_dir, done_by_path),
        )
        for index, layer in enumerate(layers)
    ]
    jobs = [(index, layer) for index, layer, kept in plan if kept is None]
    if jobs and report_path.is_file():
        # A job can replace a file before the final report is saved.
        save_report(
            build_report(discovery, [kept or _pending(layer) for _, layer, kept in plan]),
            report_path,
        )

    fetch_start = time.monotonic()
    try:
        with span("extract.fetch", layers=len(jobs), workers=options.workers):
            if options.workers > 1 and len(jobs) > 1:
                # Parallel downloads end in any order, so the kept layers report first.
                collected = [(index, kept) for index, _, kept in plan if kept is not None]
                for index, layer, kept in plan:
                    if kept is not None:
                        _report_kept(run, index, total, layer)
                collected += _fetch_parallel(run, jobs, total)
            else:
                collected = _fetch_sequential(run, plan, total)
        wall_duration = time.monotonic() - fetch_start
    finally:
        # A timed-out worker removes its own tree and the empty staging root.
        run.ended.set()
        shutil.rmtree(run.staging_root, ignore_errors=True)
        run.remove_empty_staging()
    collected.sort(key=lambda item: item[0])

    with span("extract.report"):
        report = build_report(
            discovery,
            [result for _, result in collected],
            wall_duration_seconds=round(wall_duration, 3),
        )
        save_report(report, report_path)
    if not options.raw:
        with span("extract.build_catalog"):
            build_catalog(
                layer_source,
                discovery,
                output_dir,
                report,
                resolved_license=resolved_license,
                catalog_id=options.catalog_id,
                on_message=on_message,
            )
    return report


class LayerSourceExtractor:
    """An ``Extractor`` that runs a ``LayerSource`` through the shared driver."""

    def __init__(self, layer_source: LayerSource) -> None:
        self.layer_source = layer_source
        self.name = layer_source.name
        self.summary = layer_source.summary

    def extract(self, source: str, output_dir: Path, **options: Any) -> ExtractionReport:
        """Run ``run_layer_extraction``. ``options`` holds LayerSourceOptions fields."""
        on_progress = options.pop("on_progress", None)
        on_message = options.pop("on_message", None)
        return run_layer_extraction(
            self.layer_source,
            source,
            output_dir,
            LayerSourceOptions(**options),
            on_progress=on_progress,
            on_message=on_message,
        )

    def cli_command(self) -> click.Command:
        """Build ``portolan extract <name>`` for the source."""
        layer_cli = importlib.import_module("portolan_cli.extract.common.layer_cli")
        command: click.Command = layer_cli.build_command(self.layer_source)
        return command


def extractor_from(layer_source: LayerSource) -> LayerSourceExtractor:
    """Wrap a ``LayerSource`` as an ``Extractor`` for ``portolan_extractors``.

    Args:
        layer_source: The source implementation.

    Returns:
        An extractor with the source's name and summary.
    """
    return LayerSourceExtractor(layer_source)
