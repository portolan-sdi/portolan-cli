"""Library functions of ``portolan version rollback``, ``prune`` and ``refresh``."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from portolan_cli import api

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.api import Version, VersioningBackend
    from portolan_cli.backends.iceberg.backend import IcebergBackend


class BackendRequiredError(Exception):
    """Raised when a required backend is not configured."""

    def __init__(self, command_name: str, required: str, current: str | None) -> None:
        self.command_name = command_name
        self.required = required
        self.current = current or "file"
        super().__init__(
            f"'portolan version {command_name}' requires the '{required}' backend. "
            f"Current backend: '{self.current}'"
        )


class BackendUnavailableError(Exception):
    """Raised when the Iceberg backend cannot start, for example without PORTOLAN_ICEBERG_URI.

    The message is the message of the ``ValueError`` that ``get_backend`` raised.
    """


def require_iceberg_backend(
    catalog_path: Path, command_name: str, collection: str | None = None
) -> VersioningBackend:
    """Load the iceberg backend of ``collection`` or raise BackendRequiredError.

    The backend is a per-collection setting, as ``add``, ``push``, and ``pull`` read it.
    """
    backend_name = api.get_setting("backend", catalog_path=catalog_path, collection=collection)
    if backend_name != "iceberg":
        raise BackendRequiredError(command_name, "iceberg", backend_name)
    try:
        backend: VersioningBackend = api.get_backend("iceberg", catalog_root=catalog_path)
    except ValueError as e:
        raise BackendUnavailableError(str(e)) from e
    return backend


@dataclass(frozen=True)
class RollbackResult:
    """The result of ``portolan version rollback``."""

    collection: str
    restored: Version

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan version rollback``."""
        return {
            "collection": self.collection,
            "restored_version": self.restored.version,
            "created": self.restored.created.isoformat(),
        }


def rollback_collection(
    collection: str, target_version: str, *, catalog_root: Path
) -> RollbackResult:
    """Set the current snapshot of ``collection`` back to ``target_version``."""
    backend = require_iceberg_backend(catalog_root, "rollback", collection)
    return RollbackResult(collection, backend.rollback(collection, target_version))


@dataclass(frozen=True)
class PruneResult:
    """The result of ``portolan version prune``."""

    collection: str
    pruned: list[Version]
    keep: int
    dry_run: bool

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan version prune``."""
        return {
            "collection": self.collection,
            "pruned": [
                {"version": v.version, "created": v.created.isoformat()} for v in self.pruned
            ],
            "kept": self.keep,
            "dry_run": self.dry_run,
        }


def prune_collection(
    collection: str, *, keep: int = 5, dry_run: bool = False, catalog_root: Path
) -> PruneResult:
    """Remove the old versions of ``collection``, keeping the ``keep`` most recent."""
    backend = require_iceberg_backend(catalog_root, "prune", collection)
    pruned = backend.prune(collection, keep=keep, dry_run=dry_run)
    return PruneResult(collection, pruned, keep, dry_run)


@dataclass(frozen=True)
class RefreshCollectionResult:
    """The result of ``portolan version refresh``."""

    collection: str
    previous_location: str | None
    metadata_location: str | None
    remote: str | None

    @property
    def changed(self) -> bool:
        """Whether the refresh wrote a different metadata location."""
        return self.previous_location != self.metadata_location

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope data of ``portolan version refresh``."""
        return {
            "collection": self.collection,
            "previous_location": self.previous_location,
            "metadata_location": self.metadata_location,
            "changed": self.changed,
            "remote": self.remote,
        }


def refresh_collection(collection: str, *, catalog_root: Path) -> RefreshCollectionResult:
    """Write the current Iceberg fields into ``collection.json``, and upload it to the remote."""
    backend = cast("IcebergBackend", require_iceberg_backend(catalog_root, "refresh", collection))
    remote = api.get_setting("remote", catalog_path=catalog_root, collection=collection)
    result = backend.refresh(collection, remote=remote)
    return RefreshCollectionResult(
        collection, result.previous_location, result.metadata_location, remote
    )
