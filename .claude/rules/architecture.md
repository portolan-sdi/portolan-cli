---
paths:
  - "portolan_cli/**/*.py"
  - "packages/portolan-core/**/*.py"
---

# Architecture mindmap (read this first when navigating the code)

Portolan is a thin Click shell over a fat library, with a pluggable versioning
backend underneath (CLI-wraps-API, enforced by import-linter).
Use this map to find where a behavior lives before you start editing. Line
numbers drift, treat them as a starting point and confirm in the file.

## Two distributions

The repo is a uv workspace. The root is `portolan-cli` (`portolan_cli/`, the
Click shell and the geospatial stack). `packages/portolan-core` is
`portolan-core` (`src/portolan_core/`, the library). `portolan-cli` depends on
`portolan-core` at its exact version. `portolan_core` must not import
`portolan_cli`, Click, or the geospatial stack. The import-linter contracts
`core-no-cli` and `core-no-heavy` enforce this.

`portolan_core` holds the writer and the light reader modules: `versions`,
`json_io`, `bbox`, `models`, `query`, `status`, `catalog_list`, `agents_md`,
`run_state`, `config`, `constants`, `errors`, `extension_registry`,
`format_families`, `stac_links`, `checksums` (once `sync.checksums`), `trace`,
and `licensing`. Import them from `portolan_core.<name>`. `portolan_cli` keeps
no shim, so a patch target names the `portolan_core` path. `portolan_cli.api`
still re-exports the plugin names. A function that needs a dependency of
`portolan-cli` stays in `portolan_cli`: `load_dotenv_from_catalog` (python-dotenv)
lives in `cli.py`.

## The layers and how a command flows down them

```mermaid
flowchart TD
    user([User or Agent]) --> CLI
    subgraph CLI["CLI layer (cli.py, thin Click shell)"]
        cmds["commands: init list status info check scan add rm<br/>push pull sync clone clean readme logo stac-geoparquet<br/>groups: config metadata extract version skills"]
    end
    subgraph LIB["Library layer (all logic)"]
        catalog["catalog.py<br/>find_catalog_root, init_catalog"]
        dataset["add.py<br/>add/rm orchestration + STAC build"]
        stac["stac.py, stac_parquet.py<br/>catalog, collection, item"]
        formats["formats.py<br/>detect_format, CloudNativeStatus"]
        convert["convert.py<br/>VECTOR to gpio, RASTER to cogeo"]
        viz["thumbnail, pmtiles, style"]
        scan["scan, check, validation"]
        syncmod["push, pull, sync, upload"]
        vops["version_ops.py backend bridge"]
        config["config.py"]
    end
    subgraph BK["Backends layer"]
        proto["protocol.py<br/>VersioningBackend Protocol"]
        jsonbk["json_file.py JsonFileBackend (default)"]
        iceberg["iceberg IcebergBackend (DuckDB writer, REST catalog)"]
        proto -.implements.-> jsonbk
        proto -.implements.-> iceberg
    end
    subgraph STORE["Storage and source of truth"]
        sentinel[".portolan/config.yaml<br/>catalog-root sentinel"]
        versions["versions.json<br/>truth"]
        stactree["STAC tree<br/>catalog, collection, item + assets"]
        object[("Object storage<br/>S3, GCS, Azure")]
    end
    cmds --> catalog
    cmds --> dataset
    cmds --> scan
    cmds --> syncmod
    cmds --> vops
    cmds --> config
    dataset --> stac
    dataset --> convert
    convert --> formats
    convert --> viz
    dataset --> viz
    dataset --> vops
    vops --> proto
    catalog -.reads.-> sentinel
    config -.reads.-> sentinel
    jsonbk --> versions
    stac --> stactree
    syncmod --> object
    syncmod -.checksums.-> versions
```

## Command surface (entry point cli.py)

`portolan_cli/__init__.py` exports `cli` lazily through `__getattr__`. The Click
group and every command live in `cli.py`. The package root imports nothing at
module level, so `import portolan_cli.stac` does not load `cli.py` or Click.
The `project.scripts` entry point `portolan_cli:cli` resolves the
lazy export. Top-level commands: `init`, `list`, `status`, `info`,
`check`, `scan`, `add`, `rm`, `push`, `pull`, `sync`, `clone`, `clean`,
`readme`, `logo`, `stac-geoparquet`. Command groups with subcommands: `config`
(set/get/list/unset), `metadata` (init/validate), `extract` (arcgis/carto/wfs),
`version` (current/list/bump/rollback/prune), `skills` (list/show). When you add
or rename a command, the AST in `scripts/validate_agents_md.py` re-reads these
decorators, so the root `AGENTS.md` command references must stay accurate.

## Library layer (all logic lives here, never in cli.py)

`cli.py` parses flags, resolves the catalog root, loads `.env`, and delegates.
The big orchestrators are `add.py` (add/rm, the largest module, drives STAC
build + conversion + versioning), `push.py`/`pull.py`/`sync.py` (remote I/O),
`scan*.py` + `check.py` + `validation/` (discovery and validation), and
`version_ops.py` (the only bridge from the library to a backend). See the
subsystem table below and the path-scoped rules for each.

## Backends layer and protocol fidelity

- `backends/protocol.py` defines `@runtime_checkable class VersioningBackend`
  with `get_current_version`, `list_versions`, `publish`, `rollback`, `prune`,
  `check_drift`. `backends/__init__.py` `get_backend(name)` is the factory.
  It resolves names through the `portolan_backends` hook. Two built-in
  hook modules register `"file"` -> `JsonFileBackend` and `"iceberg"` ->
  `IcebergBackend` (in `backends/iceberg/hooks.py`; DuckDB writes the tables
  through the Iceberg REST catalog that `PORTOLAN_ICEBERG_URI` names). A
  plugin can add a name. A built-in name always
  wins a collision. The CLI reaches a backend only through `version_ops.py`,
  which resolves the name CLI flag > config > `"file"`.
- Iceberg is a built-in plugin. `backends/iceberg/` imports only
  `portolan_cli.api` and `portolan_cli.hookspecs` (the boundary test enforces
  it). `version rollback`, `version prune`, and `version refresh` live in
  `backends/iceberg/cli.py` and load through `portolan.commands` entry points
  in `pyproject.toml`.
- **Lifecycle hooks are Protocol methods.** `on_post_add`, `pull`,
  `supports_push`, `push_blocked_message` are members of `VersioningBackend`,
  and the core calls them without `hasattr`, so mypy checks each call.
  `JsonFileBackend` holds the neutral defaults. A new hook goes in the Protocol.
- `PostAddContext.collection` is typed `Any` on purpose, to avoid a hard `pystac`
  import in `protocol.py`. Do not add a pystac import there.
- The file backend is **single-writer** and not thread-safe, it relies on drift
  checking, not locking. Concurrency safety is an Iceberg-only property.
- Import contracts (`uv run lint-imports`): `cli` must not import `backends`.
- Three layer contracts. `layer-read` keeps the read modules
  (`portolan_core.versions`, `json_io`, `bbox`, `models`, `query`, `status`,
  `catalog_list`, `agents_md`, `run_state`) free of Click, rasterio, `cli`, and
  the write modules.
  `layer-manage` keeps every module outside the CLI layer free of Click.
  `layer-cli` lets only the CLI layer (`cli`, `cli_types`, `emit`,
  `add_progress`, `scan.progress`) import a CLI module. Each contract follows
  imports inside function bodies too. `output.py` writes without Click by
  default, and `cli.py` installs `click_writer` at import time. A read module that needs a heavy
  dependency takes it as a parameter. `status.get_collection_status` takes
  `fetch_remote_versions` for this reason.

## One catalog walker (stac_links.py)

`stac_links.py` answers "which collections does this catalog hold?" and
"which items does this collection own?". `catalog_collections` finds every
`collection.json` below the root and skips dot-directories. It applies the
rule of rashid's `CatalogGraph`, so `list`, `status`, and `check` report the
same collections. A collection without a `child` link still counts, and `check`
reports the missing link as PTL-LNK-002. `push` and `pull` find a collection
by its `versions.json` instead (`versioned_collections`). `status` previews
`push`, so `status.status_collections` reports the union of the two sets.
`owned_item_hrefs` follows `item` and
organizing-catalog `child` links. `iter_links` is the primitive both use. Do
not write a new `rglob` or link loop to find collections or items. Two walks
stay apart on purpose. `sync/core.py` lists a remote catalog over HTTP, where
no directory listing exists. `validation/` uses rashid's own graph.

## Format detection and conversion routing (formats.py, convert.py)

`CloudNativeStatus` in `formats.py` is `CLOUD_NATIVE` / `CONVERTIBLE` /
`UNSUPPORTED`. A format **family** is a plain string: `vector` routes to
geoparquet-io and `raster` to rio-cogeo (`format_families.VECTOR`/`RASTER`).
A plugin format brings its own family string, so never treat the families as a
closed set. There is no format enum.

A **format handler** (`plugins/formats.py`) converts one format and reads its
metadata. `handler_for(path, catalog_root)` picks one: a `conversion.handlers`
pin, then a plugin handler, then a built-in handler from
`plugins/builtin/formats.py` (GeoParquet, COG, PMTiles, FlatGeobuf).
`prepare_item` and `convert_file` both ask the registry and call the
handler's `convert` and `read_metadata`. The built-in handlers live in
`formats_builtin/`, one package per format, and import only `portolan_cli.api`.
The handler also owns `describe_item`, `describe_collection`, `inspect`, and
the optional `partition` and `reoptimize`, so core code never branches on the
family for them. The collection depth in `collection_id.py` comes from the
handler's `asset_level`.

`format_families.py` is the dependency-free half: built-in extension routing
and the GeoJSON sniff, for the read modules that must not load a plugin.
`formats.detect_format` adds the plugin handlers. The extension vocabulary
(which set each extension belongs to, plus its media type / role / display
name) is single-sourced in `extension_registry.py` and *derived* into
`format_families.py`, `formats.py`, `constants.py`, `scan/classify.py`, and
`add.py`. Edit the registry rows, not the frozensets.
`CLOUD_NATIVE_EXTENSIONS` is the derived source of truth for "already
cloud-native, skip conversion" (`.fgb`, `.pmtiles`; `.parquet`/`.tif` need
content inspection; `.zarr`/`.copc.laz` are cloud-native via dedicated
branches). `convert.py` orchestrates only: `CLOUD_NATIVE` -> SKIPPED,
`UNSUPPORTED` -> returned with no error (accept with a warning), else route
through the handler. Never put geometry or raster math in our layer.

## Source-of-truth model

- `versions.json` is the single source of truth for versions, checksums, sync
  state, and history. It lives at `{catalog_root}/{collection}/`
  (collection-level).
- `.portolan/config.yaml` is the **only** catalog-root sentinel.
  `find_catalog_root` walks up looking for it, `detect_state` returns MANAGED
  only when it exists, and `init_catalog` writes it LAST for atomicity. Do not
  reintroduce a `state.json` sentinel.
- The STAC tree (`catalog.json`, `collection.json`, `item.json`, assets) is what
  gets published. It is SELF_CONTAINED with relative links.

## Subsystem map (which module owns what, and its rule)

| Subsystem | Modules | Path-scoped rule |
|-----------|---------|------------------|
| CLI shell + agent contract | `cli.py`, `output.py`, `json_output.py`, `errors.py`, `validation/`, `*_progress.py` | `cli-and-output.md` |
| Catalog / STAC build | `catalog.py`, `stac.py`, `add.py`, `stac_parquet.py`, `collection.py`, `item.py`, `models/` | `stac-assets.md` |
| Format detect + convert + viz | `formats.py`, `convert.py`, `crs.py`, `pmtiles.py`, `partitioning.py`, `thumbnail.py`, `style.py` | `conversion-and-visualization.md` |
| Sync / remote | `push.py`, `pull.py`, `sync.py`, `upload.py`, `download.py`, `async_utils.py` | `sync.md` |
| Scan / check / metadata | `scan*.py`, `check.py`, `metadata/`, `clean.py` | `scan-check.md` (the four `metadata/{cog,geoparquet,pmtiles,flatgeobuf}.py` format extractors also load `conversion-and-visualization.md`) |
| Versioning backends | `backends/`, `version_ops.py`, `versions.py` | this file + `stac-assets.md` |
| Plugin system | `hookspecs.py`, `api.py`, `testing.py`, `plugins/`, `stac_enrich.py`, `lazy_exports.py` | `plugins.md` |
| Extract / harvest | `extract/` (`arcgis`, `carto`, and `wfs` are commands from the `portolan_extractors` hook; each command is in `extract/<source>/cli.py`; each source but ArcGIS ImageServer is a `LayerSource` that `extract/common/source.py` `run_layer_extraction` drives; `csw/` is a module dir not yet exposed as a subcommand) | `plugins.md` (reuse `extract/common/`, mock network in tests) |
| Config / leaf utils | `config.py`, `constants.py`, `utils.py` | `python.md` (conventions, import contracts) |

## Where to investigate further

- `pyproject.toml` `[tool.importlinter]` for the exact contracts.
- The per-subsystem rules in the table above for the gotchas in each area.
