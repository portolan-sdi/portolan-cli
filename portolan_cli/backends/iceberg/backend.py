"""``IcebergBackend``: a collection is one Iceberg table in a REST catalog.

DuckDB writes the rows (``session.py``). The REST client writes the version record (``rest.py``).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from portolan_cli.api import (
    DriftReport,
    SchemaFingerprint,
    SchemaInfo,
    Version,
    span,
    write_json_atomic,
)
from portolan_cli.backends.iceberg import ddl
from portolan_cli.backends.iceberg.auth import token_provider
from portolan_cli.backends.iceberg.rest import (
    CommitConflictError,
    LoadTableResult,
    NoSuchTableError,
    RestCatalog,
    RestCatalogError,
)
from portolan_cli.backends.iceberg.session import Session
from portolan_cli.backends.iceberg.settings import load_settings
from portolan_cli.backends.iceberg.versioning import (
    MAIN_BRANCH,
    PROPERTY_PREFIX,
    base_version_from_metadata,
    build_assets,
    compute_next_version,
    current_snapshot_id,
    current_version_from_metadata,
    is_legacy_table,
    legacy_current_version,
    legacy_versions_from_metadata,
    property_key,
    snapshot_id_of,
    tag_name,
    version_from_payload,
    version_payload,
    versions_from_metadata,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    import httpx

    from portolan_cli.api import Asset, PostAddContext, PullResult
    from portolan_cli.backends.iceberg.session import Connection
    from portolan_cli.backends.iceberg.settings import IcebergSettings

logger = logging.getLogger(__name__)

#: The table property that marks a table this backend created, and the
#: version of its version record. A reader of a later format checks it.
RECORD_MARKER = ("portolan.record", "1")
#: The stac-geoparquet mirror of the items. A Parquet file, not table data.
ITEMS_MIRROR = "items.parquet"


class LegacyTableError(ValueError):
    """The table holds pyiceberg-era records. It is read-only here."""


@dataclass(frozen=True)
class RefreshResult:
    """The metadata location on ``collection.json`` before and after ``refresh``."""

    previous_location: str | None
    metadata_location: str | None

    @property
    def changed(self) -> bool:
        """Whether ``refresh`` wrote a different metadata location."""
        return self.previous_location != self.metadata_location


class SchemaChangeError(ValueError):
    """A column changed type. History must survive, so the table is not recreated."""


class GeometryCrsError(ValueError):
    """The files give a geometry column no authority code, or more than one CRS."""


class UploadError(RuntimeError):
    """A STAC file did not reach the remote. ``upload_file`` returns this failure, not raises it."""


def _print_line(level: str, message: str) -> None:
    """Print one line of an upload or a download through the output functions."""
    from portolan_cli.api import detail, error, info, success, warn

    {"success": success, "info": info, "warn": warn, "error": error, "detail": detail}[level](
        message
    )


def _merge_into_collection_json(
    path: Path,
    fields: dict[str, Any],
    extensions: tuple[str, ...],
    assets: dict[str, dict[str, Any]],
) -> None:
    """Merge the Iceberg fields, extensions, and assets into ``collection.json``.

    The merge keeps every other field, such as those an enrichment hook wrote after the save.
    """
    document: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    document.update(fields)
    declared = document.setdefault("stac_extensions", [])
    declared.extend(url for url in extensions if url not in declared)
    if assets:
        document.setdefault("assets", {}).update(assets)
    write_json_atomic(path, document)


def _is_fetchable(href: str) -> bool:
    """Can a reader retrieve this href over the web?

    rashid's PTL-AST-002 accepts a relative or https href, so an s3:// or gs:// location fails.
    """
    from urllib.parse import urlparse

    return urlparse(href).scheme in ("", "https")


def _is_data_asset(key: str) -> bool:
    """Whether a versions asset key names Parquet rows of the collection."""
    name = PurePosixPath(key).name
    return name.endswith(".parquet") and name != ITEMS_MIRROR


class IcebergBackend:
    """One REST catalog, one namespace, one table per collection. Hrefs resolve on ``catalog_root``.

    Construction reads the settings, from the environment when None. The first catalog call connects.
    """

    def __init__(
        self,
        catalog_root: Path | None = None,
        *,
        settings: IcebergSettings | None = None,
        http: httpx.Client | None = None,
        connect: Callable[[], Connection] | None = None,
    ) -> None:
        self._catalog_root = catalog_root if catalog_root is not None else Path.cwd()
        self._settings = settings if settings is not None else load_settings()
        self._auth = token_provider(self._settings, http=http)
        self._catalog = RestCatalog(
            self._settings.uri, auth=self._auth, warehouse=self._settings.warehouse, http=http
        )
        self._session = (
            Session(self._settings, self._auth, connect=connect)
            if connect is not None
            else Session(self._settings, self._auth)
        )
        self._namespace_ready = False

    # ------------------------------------------------------------------ naming

    @staticmethod
    def _validate_collection(collection: str) -> str:
        if not collection or not collection.strip():
            raise ValueError("Collection name cannot be empty")
        if ".." in collection or "/" in collection or "\\" in collection:
            raise ValueError(f"Invalid collection name: {collection!r}")
        safe = Path(collection).name
        if safe in ("", ".", ".."):
            raise ValueError(f"Invalid collection name: {collection!r}")
        return safe

    def _table(self, collection: str) -> tuple[str, str]:
        return self._settings.namespace, self._validate_collection(collection)

    def _load(self, namespace: str, name: str) -> LoadTableResult | None:
        try:
            return self._catalog.load_table(namespace, name)
        except NoSuchTableError:
            return None

    def _ensure_namespace(self) -> None:
        if self._namespace_ready:
            return
        namespace = self._settings.namespace
        if not self._catalog.namespace_exists(namespace):
            self._catalog.create_namespace(namespace)
        self._namespace_ready = True

    def _commit(
        self,
        namespace: str,
        name: str,
        loaded: LoadTableResult,
        updates: list[dict[str, Any]],
        *,
        main_at: int | None = None,
    ) -> LoadTableResult:
        """Commit ``updates``, guarded on the table uuid and, when given, on ``main``."""
        requirements: list[dict[str, Any]] = [
            {"type": "assert-table-uuid", "uuid": loaded.metadata["table-uuid"]}
        ]
        if main_at is not None:
            requirements.append(
                {"type": "assert-ref-snapshot-id", "ref": MAIN_BRANCH, "snapshot-id": main_at}
            )
        return self._catalog.commit_table(
            namespace, name, requirements=requirements, updates=updates
        )

    @staticmethod
    def _refuse_legacy(loaded: LoadTableResult, collection: str) -> None:
        if is_legacy_table(loaded.metadata):
            raise LegacyTableError(
                f"Collection '{collection}' is a table the pyiceberg backend wrote. It is "
                "read-only here: publish a new collection with this backend to get a format "
                "version 3 table."
            )

    # ------------------------------------------------------------------ reads

    def list_versions(self, collection: str) -> list[Version]:
        """List all versions of a collection, oldest first."""
        loaded = self._load(*self._table(collection))
        if loaded is None:
            return []
        if is_legacy_table(loaded.metadata):
            return legacy_versions_from_metadata(loaded.metadata)
        return versions_from_metadata(loaded.metadata)

    def _current_version(self, loaded: LoadTableResult, collection: str) -> Version:
        if is_legacy_table(loaded.metadata):
            legacy = legacy_current_version(loaded.metadata)
            if legacy is None:
                raise FileNotFoundError(f"No versions found for collection: {collection}")
            return legacy
        current = current_version_from_metadata(loaded.metadata)
        if current is not None:
            return current
        base = base_version_from_metadata(loaded.metadata)
        if base is None:
            raise FileNotFoundError(f"No versions found for collection: {collection}")
        logger.warning(
            "The current snapshot of '%s' carries no Portolan version tag; another writer "
            "committed after version %s. Reporting that version.",
            collection,
            base.version,
        )
        return base

    def get_current_version(self, collection: str) -> Version:
        """Get the version ``main`` points at."""
        loaded = self._load(*self._table(collection))
        if loaded is None:
            raise FileNotFoundError(f"No versions found for collection: {collection}")
        return self._current_version(loaded, collection)

    def check_drift(self, collection: str) -> DriftReport:
        """Report the current version. The catalog is the one copy, so nothing drifts."""
        current: str | None = None
        loaded = self._load(*self._table(collection))
        if loaded is not None:
            try:
                current = self._current_version(loaded, collection).version
            except FileNotFoundError:
                current = None
        return DriftReport(
            has_drift=False,
            local_version=current,
            remote_version=current,
            message="The catalog holds the one copy of the version history",
        )

    # ------------------------------------------------------------------ publish

    def _partition_keys(self, collection: str) -> list[str]:
        """The ``partition:keys`` names of the collection, from its collection.json."""
        path = self._catalog_root / collection / "collection.json"
        if not path.exists():
            return []
        document = json.loads(path.read_text(encoding="utf-8"))
        return [str(key["name"]) for key in document.get("partition:keys", [])]

    def _data_paths(self, merged: dict[str, Asset], given: dict[str, str]) -> list[str]:
        """The local Parquet files of the merged asset set, in asset order."""
        paths: list[str] = []
        for key, asset in merged.items():
            if not _is_data_asset(key):
                continue
            path = (
                Path(given[key])
                if key in given
                else _local_asset_path(self._catalog_root, asset.href)
            )
            if not path.exists():
                raise ValueError(
                    f"Asset {asset.href} of the current version is missing locally at {path}. "
                    "Pull the collection first, or remove the asset."
                )
            paths.append(str(path))
        return paths

    def _source_with_rows(
        self, collection: str, paths: list[str], partition_keys: list[str], *, first: bool
    ) -> str | None:
        """Return the ``read_parquet`` of ``paths``, or None when they hold no row."""
        source = (
            ddl.read_parquet_sql(paths, hive_partitioning=bool(partition_keys)) if paths else None
        )
        if source is not None and self._has_rows(source):
            return source
        if first:
            # A version is a tag on a snapshot, and DuckDB makes no snapshot for no rows.
            raise ValueError(
                f"Collection '{collection}' has no rows to publish as the first version"
            )
        return None

    def _has_rows(self, source: str) -> bool:
        # S608: the source is a quoted table name or a read_parquet that ddl built.
        return bool(self._session.execute(f"SELECT 1 FROM {source} LIMIT 1"))  # noqa: S608

    def _describe(self, source: str) -> list[tuple[str, str]]:
        return [
            (str(row[0]), str(row[1])) for row in self._session.execute(ddl.describe_sql(source))
        ]

    def _table_columns(
        self, collection: str, paths: list[str], partitioned: bool
    ) -> tuple[list[tuple[str, str]], dict[str, str]]:
        """Return the table columns of the files, and the casts that make the rows match them."""
        if not paths:
            return [], {}
        described = self._describe(ddl.read_parquet_sql(paths, hive_partitioning=partitioned))
        bare = [name for name, kind in described if kind == "GEOMETRY"]
        crs = self._geometry_crs(collection, paths, bare) if bare else {}
        columns: list[tuple[str, str]] = []
        casts: dict[str, str] = {}
        for name, kind in described:
            target = ddl.iceberg_type(kind)
            if name in crs:
                target = f"GEOMETRY({ddl.quote_literal(crs[name])})"
            if target != kind:
                casts[name] = target
            columns.append((name, target))
        return columns, casts

    def _geometry_crs(self, collection: str, paths: list[str], bare: list[str]) -> dict[str, str]:
        """Return the CRS of each bare geometry column whose files give one other than OGC:CRS84.

        DuckDB 1.5.6 reads no ``srid:`` or ``projjson:`` CRS, so the footers give it.
        """
        codes: dict[str, set[str]] = {name: set() for name in bare}
        for path, column, logical_type in self._session.execute(ddl.geometry_crs_sql(paths)):
            if column not in codes:
                continue
            crs = ddl.parquet_crs(logical_type)
            try:
                codes[column].add(ddl.authority_code(crs, self._footer(path, crs)))
            except ValueError as exc:
                raise GeometryCrsError(
                    f"Cannot publish '{collection}': the geometry column {column} of {path} "
                    f"has a CRS the table cannot carry ({exc}). Write the CRS inline in the "
                    "file, for example with `gpio convert geoparquet`, then add the file again."
                ) from exc
        resolved: dict[str, str] = {}
        for column, found in codes.items():
            if len(found) > 1:
                raise GeometryCrsError(
                    f"Cannot publish '{collection}': the files give the geometry column "
                    f"{column} more than one CRS: {', '.join(sorted(found))}"
                )
            if found and found != {"OGC:CRS84"}:
                resolved[column] = found.pop()
        return resolved

    def _footer(self, path: str, crs: str | None) -> dict[str, str]:
        """Return the footer value that a ``projjson:<key>`` CRS names, keyed by the key."""
        if crs is None or not crs.startswith("projjson:"):
            return {}
        key = crs.removeprefix("projjson:")
        row = self._session.fetch_one(ddl.footer_value_sql(path, key))
        return {} if row is None else {key: str(row[0])}

    def _create_table(
        self, namespace: str, name: str, columns: list[tuple[str, str]], partition_keys: list[str]
    ) -> LoadTableResult:
        self._ensure_namespace()
        self._session.execute(ddl.create_table_sql(self._session.table(name), columns))
        loaded = self._catalog.load_table(namespace, name)
        try:
            return self._configure_new_table(namespace, name, loaded, partition_keys)
        except CommitConflictError:
            raise  # Another writer uses the table, so it is not this publish's to drop.
        except Exception:
            self._drop_new_table(namespace, name, str(loaded.metadata.get("table-uuid")))
            raise

    def _configure_new_table(
        self, namespace: str, name: str, loaded: LoadTableResult, partition_keys: list[str]
    ) -> LoadTableResult:
        updates: list[dict[str, Any]] = []
        if partition_keys:
            fields = _current_fields(loaded.metadata)
            missing = [key for key in partition_keys if key not in fields]
            if missing:
                raise ValueError(
                    f"partition:keys name columns the files do not have: {', '.join(missing)}"
                )
            spec = {
                "spec-id": 1,
                "fields": [
                    {
                        "name": key,
                        "transform": "identity",
                        "source-id": fields[key],
                        "field-id": 1000 + index,
                    }
                    for index, key in enumerate(partition_keys)
                ],
            }
            updates.append({"action": "add-spec", "spec": spec})
            updates.append({"action": "set-default-spec", "spec-id": -1})
        updates.append({"action": "set-properties", "updates": dict([RECORD_MARKER])})
        return self._commit(namespace, name, loaded, updates)

    def _drop_new_table(
        self, namespace: str, name: str, table_uuid: str, written: frozenset[int] = frozenset()
    ) -> None:
        """Drop a table this publish created, so its schema and CRS do not lock the next publish.

        It stays on a failed read, another uuid, a tag, a record, or a snapshot not in ``written``.
        """
        try:
            metadata = self._catalog.load_table(namespace, name).metadata
        except NoSuchTableError:
            return
        except RestCatalogError as error:
            logger.warning("Kept the new table %s.%s: %s", namespace, name, error)
            return
        refs = set(metadata.get("refs", {})) - {MAIN_BRANCH}
        records = [key for key in metadata.get("properties", {}) if key.startswith(PROPERTY_PREFIX)]
        snapshots = {int(snapshot["snapshot-id"]) for snapshot in metadata.get("snapshots", [])}
        if metadata.get("table-uuid") != table_uuid or refs or records or snapshots - written:
            logger.warning(
                "Kept the new table %s.%s: it is not only this publish's", namespace, name
            )
            return
        try:
            self._catalog.drop_table(namespace, name)
        except RestCatalogError as error:
            logger.warning("Could not drop the new table %s.%s: %s", namespace, name, error)

    def _evolve_table(self, name: str, columns: list[tuple[str, str]]) -> None:
        """Add the new columns of the files. A changed type refuses the publish."""
        table = self._session.table(name)
        existing = dict(self._describe(table))
        # DuckDB reads an Iceberg geometry column back as GEOMETRY with no
        # CRS, so the comparison is on the type name before the parameter.
        changed = [
            f"{column} is {existing[column]} in the table and {kind} in the files"
            for column, kind in columns
            if column in existing and _base_type(existing[column]) != _base_type(kind)
        ]
        if changed:
            raise SchemaChangeError(
                "A column changed type, and the table keeps its history: " + "; ".join(changed)
            )
        new = [(column, kind) for column, kind in columns if column not in existing]
        for statement in ddl.add_columns_sql(table, new):
            self._session.execute(statement)

    # The protocol fixes this signature, so every backend repeats it.
    # jscpd:ignore-start  # noqa: ERA001 - a jscpd marker, not code
    def publish(
        self,
        collection: str,
        assets: dict[str, str],
        schema: SchemaFingerprint,
        breaking: bool,
        message: str,
        removed: set[str] | None = None,
        version: str | None = None,
    ) -> Version:
        # jscpd:ignore-end  # noqa: ERA001 - a jscpd marker, not code
        """Publish a new version: replace the rows, then record the version."""
        namespace, name = self._table(collection)
        with span("iceberg.metadata", collection=collection):
            loaded = self._load(namespace, name)
            if loaded is not None:
                self._refuse_legacy(loaded, collection)
            versions = versions_from_metadata(loaded.metadata) if loaded else []
            newest = versions[-1].version if versions else None
            next_version = version or compute_next_version(newest, breaking)
            if any(v.version == next_version for v in versions):
                raise ValueError(f"Version {next_version} already exists in '{collection}'")
            current = base_version_from_metadata(loaded.metadata) if loaded else None
            if current is None and versions:
                raise ValueError(
                    f"The current snapshot of '{collection}' has no version below it. "
                    "Roll back to a version, then publish again."
                )
            new_assets, changes = build_assets(assets, collection=collection)
            merged: dict[str, Asset] = {**(current.assets if current else {}), **new_assets}
            for key in removed or ():
                merged.pop(key, None)
            paths = self._data_paths(merged, assets)
            if loaded is None and not paths:
                raise ValueError(
                    f"Collection '{collection}' has no Parquet data asset to publish as a table"
                )
            partition_keys = self._partition_keys(name)
            source = self._source_with_rows(collection, paths, partition_keys, first=loaded is None)

        with span("iceberg.schema", assets=len(paths)):
            columns, casts = self._table_columns(collection, paths, bool(partition_keys))
            created = loaded is None
            if loaded is None:
                loaded = self._create_table(namespace, name, columns, partition_keys)
            elif columns:
                self._evolve_table(name, columns)

        written: set[int] = set()
        try:
            return self._write_and_record(
                collection,
                namespace,
                name,
                loaded,
                written=written,
                paths=paths,
                source=source,
                casts=casts,
                next_version=next_version,
                record=(breaking, message, merged, schema, changes),
            )
        except CommitConflictError:
            raise  # Another writer uses the table, so it is not this publish's to drop.
        except Exception:
            if created:
                table_uuid = str(loaded.metadata.get("table-uuid"))
                self._drop_new_table(namespace, name, table_uuid, frozenset(written))
            raise

    def _write_and_record(
        self,
        collection: str,
        namespace: str,
        name: str,
        loaded: LoadTableResult,
        *,
        written: set[int],
        paths: list[str],
        source: str | None,
        casts: dict[str, str],
        next_version: str,
        record: tuple[bool, str, dict[str, Asset], SchemaFingerprint, Any],
    ) -> Version:
        """Replace the rows, then record ``next_version`` on the new snapshot."""
        breaking, message, merged, schema, changes = record
        before = current_snapshot_id(loaded.metadata)
        expected_snapshots = 0
        with span("iceberg.upload", assets=len(paths)), self._session.transaction():
            table = self._session.table(name)
            # DuckDB makes a snapshot only for a statement that changes rows, so count only those.
            if before is not None and self._has_rows(table):
                self._session.execute(f"TRUNCATE {table}")
                expected_snapshots += 1
            if source is not None:
                self._session.execute(ddl.insert_sql(table, source, casts))
                expected_snapshots += 1

        with span("iceberg.record", version=next_version):
            loaded = self._catalog.load_table(namespace, name)
            snapshot_id = current_snapshot_id(loaded.metadata)
            if snapshot_id is None:
                raise RuntimeError(f"No snapshot after the write of '{collection}'")
            _check_own_snapshots(
                loaded.metadata, before, snapshot_id, expected_snapshots, collection
            )
            written.add(
                snapshot_id
            )  # Proven this publish's, so a failed first publish may drop it.
            schema_info = SchemaInfo(
                type=schema.get("hash", "unknown"),
                fingerprint={
                    "columns": schema.get("columns", []),
                    "types": schema.get("types", {}),
                },
            )
            payload = version_payload(next_version, breaking, message, merged, schema_info, changes)
            loaded = self._record(
                namespace, name, loaded, next_version, payload, before, snapshot_id
            )
        created = _snapshot_time(loaded.metadata, snapshot_id)
        return version_from_payload(next_version, payload, created)

    def _record(
        self,
        namespace: str,
        name: str,
        loaded: LoadTableResult,
        version: str,
        payload: str,
        before: int | None,
        written: int,
    ) -> LoadTableResult:
        """Commit the record of ``version`` on ``written``, the snapshot the publish made.

        After a failed commit that did not land, main moves back to ``before``: rows with no record are not a version.
        """
        record: list[dict[str, Any]] = [
            {"action": "set-properties", "updates": {property_key(version): payload}},
            {
                "action": "set-snapshot-ref",
                "ref-name": tag_name(version),
                "type": "tag",
                "snapshot-id": written,
            },
        ]
        try:
            return self._commit(namespace, name, loaded, record, main_at=written)
        except CommitConflictError:
            raise  # Another writer moved main. Its snapshots stay.
        except RestCatalogError as error:
            reloaded = self._catalog.load_table(namespace, name)
            properties = reloaded.metadata.get("properties") or {}
            if (
                snapshot_id_of(reloaded.metadata, version) == written
                and property_key(version) in properties
            ):
                return reloaded
            if before is not None:
                undo = [
                    {
                        "action": "set-snapshot-ref",
                        "ref-name": MAIN_BRANCH,
                        "type": "branch",
                        "snapshot-id": before,
                    }
                ]
                try:
                    self._commit(namespace, name, reloaded, undo, main_at=written)
                except RestCatalogError as undo_error:
                    logger.warning(
                        "Could not move main of %s.%s back: %s", namespace, name, undo_error
                    )
            raise error

    # ------------------------------------------------------------------ rollback and prune

    def rollback(self, collection: str, target_version: str) -> Version:
        """Move ``main`` back to the snapshot of ``target_version``. No row is copied."""
        namespace, name = self._table(collection)
        loaded = self._load(namespace, name)
        if loaded is None:
            raise FileNotFoundError(f"No versions found for collection: {collection}")
        self._refuse_legacy(loaded, collection)
        target = snapshot_id_of(loaded.metadata, target_version)
        versions = {v.version: v for v in versions_from_metadata(loaded.metadata)}
        if target is None or target_version not in versions:
            raise ValueError(f"Version {target_version} not found in collection: {collection}")
        # DuckDB has no statement to move a ref: https://github.com/duckdb/duckdb-iceberg/issues/1252
        self._commit(
            namespace,
            name,
            loaded,
            [
                {
                    "action": "set-snapshot-ref",
                    "ref-name": MAIN_BRANCH,
                    "type": "branch",
                    "snapshot-id": target,
                }
            ],
            main_at=current_snapshot_id(loaded.metadata),
        )
        return versions[target_version]

    def prune(self, collection: str, keep: int, dry_run: bool) -> list[Version]:
        """Remove old versions, keeping the ``keep`` newest and the current one."""
        namespace, name = self._table(collection)
        loaded = self._load(namespace, name)
        if loaded is None:
            return []
        self._refuse_legacy(loaded, collection)
        versions = versions_from_metadata(loaded.metadata)
        current = current_version_from_metadata(loaded.metadata)
        kept = {v.version for v in versions[-keep:]} if keep > 0 else set()
        if current is not None:
            kept.add(current.version)
        victims = [v for v in versions if v.version not in kept]
        if not victims or dry_run:
            return victims

        victim_ids = _snapshots_to_remove(loaded.metadata, kept, victims)
        location_before = loaded.metadata_location
        updates: list[dict[str, Any]] = [
            {"action": "remove-snapshot-ref", "ref-name": tag_name(v.version)} for v in victims
        ]
        updates.append(
            {"action": "remove-properties", "removals": [property_key(v.version) for v in victims]}
        )
        # DuckDB 1.5.6 has no statement that expires snapshots: https://github.com/duckdb/duckdb-iceberg/pull/1341
        updates.append({"action": "remove-snapshots", "snapshot-ids": victim_ids})
        # Guarded on main: a writer that moved main since the read makes the
        # commit fail with a 409 instead of removing the snapshot it now needs.
        after = self._commit(
            namespace, name, loaded, updates, main_at=current_snapshot_id(loaded.metadata)
        )
        self._delete_orphans(namespace, name, location_before, victim_ids, after)
        return victims

    def _files_of(self, location: str, snapshot_id: int, *, live_only: bool) -> set[str]:
        # S608: the location is a quoted literal and the id an int, both from the catalog.
        rows = self._session.execute(
            "SELECT manifest_content, status, content, file_path FROM iceberg_metadata("  # noqa: S608
            f"{ddl.quote_literal(location)}, snapshot_from_id => {int(snapshot_id)})"
        )
        return {
            str(row[3]) for row in rows if not live_only or str(row[1]) in ("ADDED", "EXISTING")
        }

    def _delete_orphans(
        self,
        namespace: str,
        name: str,
        location_before: str,
        victim_ids: list[int],
        after: LoadTableResult,
    ) -> None:
        """Delete the files only the removed snapshots reached, as the old metadata file lists them.

        A file of any remaining snapshot stays. A failed delete is logged, and the versions go anyway.
        """
        # DuckDB writes merge-on-read, so the catalog's compaction frees the space of a table:
        # https://github.com/duckdb/duckdb-iceberg/issues/1659
        storage = self._settings.storage
        if storage.kind != "s3" or storage.key_id is None:
            logger.info(
                "Prune of %s.%s left the data files of %d snapshot(s) in the warehouse: the "
                "backend has no storage credential to delete with.",
                namespace,
                name,
                len(victim_ids),
            )
            return
        victims: set[str] = set()
        for snapshot_id in victim_ids:
            victims |= self._files_of(location_before, snapshot_id, live_only=True)
        kept: set[str] = set()
        for snapshot in after.metadata.get("snapshots", []):
            kept |= self._files_of(
                after.metadata_location, int(snapshot["snapshot-id"]), live_only=False
            )
        orphans = _inside_table(sorted(victims - kept), after.metadata, namespace, name)
        failed = 0
        from portolan_cli import api

        for url in orphans:
            try:
                api.delete_file(
                    url,
                    profile=None,
                    s3_endpoint=storage.endpoint,
                    s3_region=storage.region,
                    s3_use_ssl=storage.use_ssl,
                )
            except Exception:
                failed += 1
                logger.warning("Could not delete the orphaned file %s", url, exc_info=True)
        logger.info(
            "Prune of %s.%s deleted %d orphaned file(s), %d failed",
            namespace,
            name,
            len(orphans) - failed,
            failed,
        )

    # ------------------------------------------------------------------ STAC

    def write_stac_fields(
        self, collection: str, collection_dir: Path, document: Any = None
    ) -> None:
        """Merge the table's ``table:*`` and ``iceberg:*`` fields into ``collection.json``.

        ``document`` is the in-memory ``pystac.Collection`` of the add, when there is one.
        """
        from portolan_cli.backends.iceberg.stac_generator import (
            STAC_ICEBERG_EXTENSION,
            STAC_TABLE_EXTENSION,
            generate_collection_metadata,
        )

        namespace, name = self._table(collection)
        loaded = self._catalog.load_table(namespace, name)
        row = self._session.fetch_one(f"SELECT count(*) FROM {self._session.table(name)}")  # noqa: S608
        row_count = int(row[0]) if row else 0
        fields = generate_collection_metadata(
            loaded,
            settings=self._settings,
            collection=name,
            prefix=self._catalog.prefix,
            row_count=row_count,
        )
        # The metadata.json asset takes the "metadata" role only. GeoParquet keeps "data".
        # PTL-AST-002 allows a relative or https href only, so an s3:// warehouse gets no asset.
        assets: dict[str, dict[str, Any]] = {}
        location = fields.get("iceberg:metadata_location")
        if location and _is_fetchable(str(location)):
            assets["iceberg"] = {
                "href": str(location),
                "type": "application/vnd.apache.iceberg+json",
                "roles": ["metadata"],
                "title": "Iceberg table metadata",
                "description": "Apache Iceberg table metadata, read with DuckDB iceberg_scan()",
            }
        extensions = (STAC_TABLE_EXTENSION, STAC_ICEBERG_EXTENSION)
        if document is not None:
            import pystac

            for key, value in fields.items():
                document.extra_fields[key] = value
            for url in extensions:
                if url not in document.stac_extensions:
                    document.stac_extensions.append(url)
            for key, asset in assets.items():
                document.assets[key] = pystac.Asset.from_dict(asset)
        _merge_into_collection_json(
            Path(collection_dir) / "collection.json", fields, extensions, assets
        )

    def refresh(self, collection: str, *, remote: str | None = None) -> RefreshResult:
        """Write the current Iceberg fields into ``collection.json``, and upload it to ``remote``.

        Catalog maintenance moves the metadata file. Raises FileNotFoundError with no file or no table.
        """
        namespace, name = self._table(collection)
        path = self._catalog_root / name / "collection.json"
        if not path.is_file():
            raise FileNotFoundError(f"No collection.json of collection '{name}' at {path}")
        if self._load(namespace, name) is None:
            raise FileNotFoundError(f"No Iceberg table {namespace}.{name} in the catalog")
        previous = json.loads(path.read_text(encoding="utf-8")).get("iceberg:metadata_location")
        self.write_stac_fields(name, path.parent)
        current = json.loads(path.read_text(encoding="utf-8")).get("iceberg:metadata_location")
        if remote is not None:
            self._upload(path, f"{remote.rstrip('/')}/{name}/collection.json", name)
        return RefreshResult(previous_location=previous, metadata_location=current)

    def on_post_add(self, context: PostAddContext) -> None:
        """After ``add``: write the Iceberg fields, then upload the STAC files to the remote."""
        collection_id: str = context["collection_id"]
        try:
            self.write_stac_fields(collection_id, context["collection_dir"], context["collection"])
        except Exception:
            logger.warning(
                "Could not update STAC extensions for collection %s", collection_id, exc_info=True
            )
        remote: str | None = context.get("remote")
        if remote is None:
            return
        for item in context.get("items", [{"item_id": context["item_id"]}]):
            self._upload_stac_metadata(
                catalog_root=context["catalog_root"],
                collection_id=collection_id,
                item_id=item["item_id"],
                remote=remote,
            )

    def _upload_stac_metadata(
        self, catalog_root: Path, collection_id: str, item_id: str, remote: str
    ) -> None:
        """Upload the STAC JSON files. The rows live in the warehouse, not on the remote."""
        remote = remote.rstrip("/")
        files = [
            (
                catalog_root / collection_id / item_id / f"{item_id}.json",
                f"{remote}/{collection_id}/{item_id}/{item_id}.json",
            ),
            (
                catalog_root / collection_id / "collection.json",
                f"{remote}/{collection_id}/collection.json",
            ),
            (catalog_root / "catalog.json", f"{remote}/catalog.json"),
        ]
        for source, destination in files:
            if source.exists():
                self._upload(source, destination, collection_id, report=_print_line)

    def _upload(
        self,
        source: Path,
        destination: str,
        collection: str,
        *,
        report: Callable[[str, str], None] | None = None,
    ) -> None:
        """Upload one file with the ``aws_profile`` that ``push`` uses. A failed upload raises."""
        from portolan_cli.api import get_setting, upload_file

        profile = get_setting(
            "aws_profile",
            catalog_path=self._catalog_root,
            collection=collection,
            collection_path=self._catalog_root / collection,
        )
        result = upload_file(source=source, destination=destination, profile=profile, report=report)
        if not result.success:
            causes = "; ".join(str(error) for _, error in result.errors) or "no cause given"
            raise UploadError(f"Could not upload {source} to {destination}: {causes}")

    # ------------------------------------------------------------------ pull and push

    def pull(
        self,
        remote_url: str,
        local_root: Path,
        collection: str,
        *,
        dry_run: bool = False,
    ) -> PullResult:
        """Download the assets of the current version from ``{remote_url}/{href}``."""
        from portolan_cli.api import PullResult, detail, download_file, error, info, success

        remote_url = remote_url.rstrip("/")
        try:
            with span("iceberg.load_table", collection=collection):
                version = self.get_current_version(collection)
        except FileNotFoundError:
            info(f"No versions found for collection '{collection}'")
            return PullResult(
                success=True,
                files_downloaded=0,
                files_skipped=0,
                local_version=None,
                remote_version=None,
                up_to_date=True,
            )
        if dry_run:
            info(f"[DRY RUN] Would pull {len(version.assets)} file(s) from {remote_url}")
            for asset_key in version.assets:
                detail(f"  {asset_key}")
            return PullResult(
                success=True,
                files_downloaded=len(version.assets),
                files_skipped=0,
                local_version=None,
                remote_version=version.version,
                dry_run=True,
            )
        downloaded = 0
        failed = 0
        with span("iceberg.download", assets=len(version.assets)) as stage:
            for asset in version.assets.values():
                dest = _local_asset_path(local_root, asset.href)
                dest.parent.mkdir(parents=True, exist_ok=True)
                with span("iceberg.download_file", href=asset.href):
                    result = download_file(
                        source=f"{remote_url}/{asset.href}", destination=dest, report=_print_line
                    )
                if result.success:
                    downloaded += result.files_downloaded
                else:
                    failed += 1
            stage.set(downloaded=downloaded, failed=failed)
        if failed > 0:
            error(f"Failed to download {failed} file(s)")
            return PullResult(
                success=False,
                files_downloaded=downloaded,
                files_skipped=0,
                local_version=None,
                remote_version=version.version,
            )
        success(f"Pulled {downloaded} file(s) (version {version.version})")
        return PullResult(
            success=True,
            files_downloaded=downloaded,
            files_skipped=0,
            local_version=None,
            remote_version=version.version,
        )

    def supports_push(self) -> bool:
        """``add`` already wrote the rows to the catalog; there is nothing to push."""
        return False

    def push_blocked_message(self, remote: str | None) -> str:
        """The message ``push`` prints on this backend."""
        if remote:
            return (
                "Push is not needed with the 'iceberg' backend. "
                "The `add` command already uploads data to the configured remote."
            )
        return (
            "Push is not supported with the 'iceberg' backend. "
            "The iceberg backend manages versions through its catalog."
        )


def _snapshots_to_remove(
    metadata: dict[str, Any], kept: set[str], victims: list[Version]
) -> list[int]:
    """The snapshots prune removes: the tags of removed versions, and older unreferenced ones.

    A snapshot that any other ref or ``main`` points at stays. The order is the metadata's.
    """
    victim_refs = {tag_name(v.version) for v in victims}
    referenced = {int(ref["snapshot-id"]) for ref in metadata.get("refs", {}).values()}
    # A catalog drops every ref to a removed snapshot, so a ref outside the victims keeps it.
    held = {
        int(ref["snapshot-id"])
        for name, ref in metadata.get("refs", {}).items()
        if name not in victim_refs
    }
    victim_tags = {snapshot_id_of(metadata, v.version) for v in victims}
    kept_ids = {snapshot_id_of(metadata, version) for version in kept}
    timestamps = {
        int(s["snapshot-id"]): int(s["timestamp-ms"]) for s in metadata.get("snapshots", [])
    }
    oldest_kept = min((timestamps[sid] for sid in kept_ids if sid in timestamps), default=None)
    main = current_snapshot_id(metadata)
    removed: list[int] = []
    for snapshot in metadata.get("snapshots", []):
        snapshot_id = int(snapshot["snapshot-id"])
        if snapshot_id == main or snapshot_id in held:
            continue
        if snapshot_id in victim_tags or (
            snapshot_id not in referenced
            and oldest_kept is not None
            and int(snapshot["timestamp-ms"]) < oldest_kept
        ):
            removed.append(snapshot_id)
    return removed


def _check_own_snapshots(
    metadata: dict[str, Any], before: int | None, after: int, expected: int, collection: str
) -> None:
    """Raise when the snapshots since ``before`` are not the ones this publish made.

    A writer between the transaction and ``loadTable`` adds to the chain, and the tag would be wrong.
    """
    parents = {
        int(s["snapshot-id"]): s.get("parent-snapshot-id") for s in metadata.get("snapshots", [])
    }
    steps = 0
    cursor: int | None = after
    while cursor is not None and cursor != before and cursor in parents:
        steps += 1
        parent = parents[cursor]
        cursor = int(parent) if parent is not None else None
    if cursor != before or steps != expected:
        raise CommitConflictError(
            f"Another writer committed to '{collection}' during the publish. Run it again.",
            status=409,
        )


def _split_url(url: str) -> tuple[str, str, list[str]] | None:
    """Return ``(scheme, bucket, key segments)`` of an object URL, or None when odd.

    An empty, ``.``, ``..``, or percent-encoded dot segment is odd, as a store may collapse it.
    """
    from urllib.parse import urlsplit

    parts = urlsplit(url)
    segments = parts.path.strip("/").split("/")
    if (
        not parts.scheme
        or not parts.netloc
        or any(s in ("", ".", "..") or "%2e" in s.lower() for s in segments)
    ):
        return None
    return parts.scheme, parts.netloc, segments


def _inside_table(
    urls: list[str], metadata: dict[str, Any], namespace: str, name: str
) -> list[str]:
    """Keep the URLs in the table bucket under ``<location>/data/``, with no dot segment.

    The location must end with ``<namespace>/<name>``, so a hostile catalog cannot widen a prune.
    """
    # A catalog that names another reachable bucket with a <namespace>/<name>/data/ directory
    # can still make a prune delete there. A configured warehouse prefix would close that.
    location = _split_url(str(metadata.get("location") or ""))
    if location is None or location[2][-2:] != [namespace, name]:
        logger.warning(
            "Prune of %s.%s deleted no file: the table location %r is not <warehouse>/%s/%s",
            namespace,
            name,
            metadata.get("location"),
            namespace,
            name,
        )
        return []
    scheme, bucket, table_key = location
    data_key = [*table_key, "data"]
    inside: list[str] = []
    for url in urls:
        parsed = _split_url(url)
        if (
            parsed is not None
            and parsed[0] == scheme
            and parsed[1] == bucket
            and parsed[2][: len(data_key)] == data_key
            and len(parsed[2]) > len(data_key)
        ):
            inside.append(url)
        else:
            logger.warning(
                "Prune of %s.%s skipped a file outside the table's data directory: %s",
                namespace,
                name,
                url,
            )
    return inside


def _local_asset_path(root: Path, href: str) -> Path:
    """Return ``root / href``, refusing an href that leaves ``root``.

    The catalog supplies the href, so an absolute href, a ``..`` segment, or an outward symlink fails.
    """
    candidate = (root / href).resolve()
    if PurePosixPath(href).is_absolute() or ".." in PurePosixPath(href).parts:
        raise ValueError(f"Asset href {href!r} does not stay inside the catalog")
    if not candidate.is_relative_to(root.resolve()):
        raise ValueError(f"Asset href {href!r} does not stay inside the catalog")
    return candidate


def _base_type(duckdb_type: str) -> str:
    """The DuckDB type name without its parameter: ``GEOMETRY('EPSG:4326')`` -> ``GEOMETRY``."""
    return duckdb_type.split("(", 1)[0].strip().upper()


def _current_fields(metadata: dict[str, Any]) -> dict[str, int]:
    """Column name -> field id of the current schema."""
    current_id = metadata.get("current-schema-id")
    for schema in metadata.get("schemas", []):
        if schema.get("schema-id") == current_id:
            return {str(f["name"]): int(f["id"]) for f in schema.get("fields", [])}
    return {}


def _snapshot_time(metadata: dict[str, Any], snapshot_id: int) -> Any:
    from datetime import UTC, datetime

    for snapshot in metadata.get("snapshots", []):
        if int(snapshot["snapshot-id"]) == snapshot_id:
            return datetime.fromtimestamp(int(snapshot["timestamp-ms"]) / 1000, tz=UTC)
    return None
