# portolan-core

portolan-core is the Portolan library. It holds the catalog logic for library callers.
The `portolan-cli` distribution installs it and adds the `portolan` command and the geospatial stack.

Only `portolan_core.writer` is a supported API.
Every other `portolan_core` module can change in any release.

See the [source repository and documentation](https://github.com/portolan-sdi/portolan-cli).

## Migration from portolan_cli

These modules moved from `portolan-cli` to `portolan-core`, and the old import paths do not work.
Change each import to the new path in the table.

| Old import path | New import path |
|-----------------|-----------------|
| `portolan_cli.agents_md` | `portolan_core.agents_md` |
| `portolan_cli.bbox` | `portolan_core.bbox` |
| `portolan_cli.catalog_list` | `portolan_core.catalog_list` |
| `portolan_cli.config` | `portolan_core.config` |
| `portolan_cli.constants` | `portolan_core.constants` |
| `portolan_cli.errors` | `portolan_core.errors` |
| `portolan_cli.extension_registry` | `portolan_core.extension_registry` |
| `portolan_cli.format_families` | `portolan_core.format_families` |
| `portolan_cli.json_io` | `portolan_core.json_io` |
| `portolan_cli.licensing` | `portolan_core.licensing` |
| `portolan_cli.models` | `portolan_core.models` |
| `portolan_cli.models.catalog` | `portolan_core.models.catalog` |
| `portolan_cli.models.collection` | `portolan_core.models.collection` |
| `portolan_cli.models.item` | `portolan_core.models.item` |
| `portolan_cli.models.schema` | `portolan_core.models.schema` |
| `portolan_cli.query` | `portolan_core.query` |
| `portolan_cli.run_state` | `portolan_core.run_state` |
| `portolan_cli.stac_links` | `portolan_core.stac_links` |
| `portolan_cli.status` | `portolan_core.status` |
| `portolan_cli.sync.checksums` | `portolan_core.checksums` |
| `portolan_cli.trace` | `portolan_core.trace` |
| `portolan_cli.versions` | `portolan_core.versions` |

These modules are not a supported API.
