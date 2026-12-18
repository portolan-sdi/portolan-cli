"""Hook implementations of the built-in Iceberg plugin.

The module imports neither DuckDB nor httpx, so ``--help`` and a ``file`` catalog load neither.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from portolan_cli.hookspecs import hookimpl

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


def iceberg_backend(catalog_root: Path | None = None) -> Any:
    """Create an ``IcebergBackend`` from the ``PORTOLAN_ICEBERG_*`` environment.

    A missing variable raises ``IcebergSettingsError``, a ``ValueError`` that names it.
    """
    from portolan_cli.backends.iceberg.backend import IcebergBackend

    return IcebergBackend(catalog_root=catalog_root)


@hookimpl
def portolan_backends() -> dict[str, Callable[..., Any]]:
    """Register the ``iceberg`` versioning backend."""
    return {"iceberg": iceberg_backend}
