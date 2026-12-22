"""``portolan version rollback``, ``prune`` and ``refresh``, which only the Iceberg backend has."""

from __future__ import annotations

from pathlib import Path
from typing import NoReturn

import click

from portolan_cli import api
from portolan_cli.backends.iceberg.commands import (
    BackendRequiredError,
    BackendUnavailableError,
    prune_collection,
    refresh_collection,
    rollback_collection,
)


def _use_json(ctx: click.Context, json_flag: bool) -> bool:
    """Honor the root ``--format json`` option and the command's ``--json`` flag."""
    root_obj = ctx.find_root().obj or {}
    return json_flag or root_obj.get("format", "text") == "json"


def _fail(command: str, error_type: str, message: str, *, use_json: bool) -> NoReturn:
    """Report an error as a JSON envelope or an output line, then exit 1."""
    if use_json:
        detail = api.ErrorDetail(type=error_type, message=message)
        click.echo(api.error_envelope(command, [detail]).to_json())
    else:
        api.error(message)
    raise SystemExit(1)


def _catalog_root(catalog_path: Path | None, command: str, *, use_json: bool) -> Path:
    """Resolve the catalog root, or exit with an error."""
    if catalog_path is None:
        catalog_path = api.find_catalog_root()
        if catalog_path is None:
            _fail(
                command,
                "NotACatalogError",
                "fatal: not a portolan catalog (or any parent up to mount point)",
                use_json=use_json,
            )
    return catalog_path


_CATALOG_OPTION = click.option(
    "--catalog",
    "catalog_path",
    type=click.Path(path_type=Path),
    default=None,
    help="Path to catalog root (default: auto-detect).",
)


@click.command()
@click.argument("collection")
@click.argument("target_version")
@_CATALOG_OPTION
@click.option("--json", "json_output", is_flag=True, help="Output as JSON.")
@click.pass_context
def rollback(
    ctx: click.Context,
    collection: str,
    target_version: str,
    catalog_path: Path | None,
    json_output: bool,
) -> None:
    r"""Rollback a collection to a previous version.

    Uses Iceberg's native snapshot management to set the current snapshot
    pointer back to TARGET_VERSION. No data is copied — this is instant.

    \b
    Examples:
        portolan version rollback boundaries 1.0.0
        portolan version rollback boundaries 2.0.0 --json
    """
    use_json = _use_json(ctx, json_output)
    root = _catalog_root(catalog_path, "version rollback", use_json=use_json)

    try:
        result = rollback_collection(collection, target_version, catalog_root=root)
    except (BackendRequiredError, BackendUnavailableError) as e:
        _fail("version rollback", "BackendError", str(e), use_json=use_json)
    except Exception as e:  # any backend failure is reported
        _fail("version rollback", type(e).__name__, str(e), use_json=use_json)

    if use_json:
        click.echo(api.success_envelope("version rollback", result.to_dict()).to_json())
    else:
        api.success(f"Rolled back '{collection}' to version {result.restored.version}")


@click.command()
@click.argument("collection")
@click.option(
    "--keep",
    "-k",
    type=click.IntRange(min=1),
    default=5,
    show_default=True,
    help="Number of recent versions to keep.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    help="Show what would be pruned without deleting.",
)
@_CATALOG_OPTION
@click.option("--json", "json_output", is_flag=True, help="Output as JSON.")
@click.pass_context
def prune(
    ctx: click.Context,
    collection: str,
    keep: int,
    dry_run: bool,
    catalog_path: Path | None,
    json_output: bool,
) -> None:
    r"""Remove old versions, keeping the N most recent.

    \b
    Examples:
        portolan version prune boundaries                # Keep 5 most recent
        portolan version prune boundaries --keep 3       # Keep 3 most recent
        portolan version prune boundaries --dry-run      # Preview without deleting
    """
    use_json = _use_json(ctx, json_output)
    root = _catalog_root(catalog_path, "version prune", use_json=use_json)

    try:
        result = prune_collection(collection, keep=keep, dry_run=dry_run, catalog_root=root)
    except (BackendRequiredError, BackendUnavailableError) as e:
        _fail("version prune", "BackendError", str(e), use_json=use_json)
    except Exception as e:  # any backend failure is reported
        _fail("version prune", type(e).__name__, str(e), use_json=use_json)

    if use_json:
        click.echo(api.success_envelope("version prune", result.to_dict()).to_json())
        return
    pruned = result.pruned
    prefix = "[DRY RUN] " if dry_run else ""
    if not pruned:
        api.info(f"{prefix}Nothing to prune (≤{keep} versions exist)")
        return
    action = "Would prune" if dry_run else "Pruned"
    api.info(f"{prefix}{action} {len(pruned)} version(s), keeping {keep}:")
    for v in pruned:
        api.detail(f"  {v.version}  {v.created.strftime('%Y-%m-%d %H:%M:%S')}")


@click.command()
@click.argument("collection")
@_CATALOG_OPTION
@click.option("--json", "json_output", is_flag=True, help="Output as JSON.")
@click.pass_context
def refresh(
    ctx: click.Context,
    collection: str,
    catalog_path: Path | None,
    json_output: bool,
) -> None:
    r"""Rewrite the Iceberg fields of a collection from its table.

    The maintenance of a hosted catalog writes a new table metadata file.
    This command reads the table again and writes the current
    iceberg:metadata_location and the other Iceberg fields into
    collection.json. With a remote configured, it also uploads
    collection.json.

    \b
    Examples:
        portolan version refresh boundaries
        portolan version refresh boundaries --json
    """
    use_json = _use_json(ctx, json_output)
    root = _catalog_root(catalog_path, "version refresh", use_json=use_json)

    try:
        result = refresh_collection(collection, catalog_root=root)
    except (BackendRequiredError, BackendUnavailableError) as e:
        _fail("version refresh", "BackendError", str(e), use_json=use_json)
    except Exception as e:  # any backend failure is reported
        _fail("version refresh", type(e).__name__, str(e), use_json=use_json)

    if use_json:
        click.echo(api.success_envelope("version refresh", result.to_dict()).to_json())
        return
    if result.changed:
        api.success(
            f"Refreshed '{collection}'. The metadata location is now {result.metadata_location}"
        )
    else:
        api.info(f"'{collection}' is current. The metadata location is {result.metadata_location}")
    if result.remote is not None:
        api.detail(f"Uploaded {collection}/collection.json to {result.remote}")
