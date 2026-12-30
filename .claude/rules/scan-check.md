---
paths:
  - "portolan_cli/scan/**"
  - "portolan_cli/validation/**"
  - "portolan_cli/clean.py"
  - "portolan_cli/metadata/**"
---

# Scan, check, and metadata freshness

Two related pipelines live here. `scan` discovers and classifies files and
reports issues (read-only by default). `check` validates the catalog, including
STAC metadata freshness, and with `--fix` reconciles it. They have a long bug
history around **reporting problems that `--fix` cannot resolve** and
**mistaking collection-level rollup assets for missing items**. The rules below
are what keep the two halves in agreement.

## The flow

```mermaid
flowchart TD
    SCLI["scan CLI (cli.py:1840)"] --> SDIR["scan_directory (scan/core.py:1367)"]
    SDIR --> DISC["_discover_files (scan/core.py:1070)"]
    DISC --> PROC["_process_file (scan/core.py:1180)"]
    PROC --> CLS{"classify_file (scan/classify.py:232)"}
    CLS -->|geo asset| READY[ready ScannedFile]
    CLS -->|tabular / sidecar / metadata / junk| SKIP[skipped]
    READY --> MULTI["multi-file checks (scan/core.py:1412)"]
    SKIP --> MULTI
    MULTI --> ISSUES[ScanIssue list]
    ISSUES --> SFIX{--fix?}
    SFIX -->|yes| SAFE["apply_safe_fixes (scan/fix.py:630): rename/sanitize only"]
    SFIX -->|no| SOUT[report]
    SAFE --> SOUT

    CCLI["check CLI (cli.py:1094)"] --> RUN["validation.runner.run_check (runner.py:91)"]
    RUN --> RASHID["rashid_core.validate: metadata + structural + data passes"]
    RUN --> GEO["scan.check.check_directory (scan/check.py:306), --geo-assets"]
    RASHID --> FIND["PTL-* findings"]
    GEO --> GSTAT{cloud-native status}
    FIND --> PAY["build_check_payload (validation/report.py:56)"]
    GSTAT --> PAY
    PAY --> CFIX{--fix?}
    CFIX -->|no| CREPORT[report + exit code]
    CFIX -->|yes| FIXR["validation.workflow._run_fix_and_repairs"]
    FIXR --> AUTO["validation.fixers.apply_fixers: AUTO-bucket registry"]
    FIXR --> LEG["scan.check.run_fix_workflow (scan/check.py:572)"]
    LEG --> MSCAN["scan_catalog_metadata (metadata/scan.py:79)"]
    LEG --> FIXG[convert CONVERTIBLE only]
    MSCAN --> STAT{status per asset}
    STAT --> FRESH
    STAT --> MISSING
    STAT --> STALE[STALE or BREAKING]
    STAT --> ORPHANED
    FRESH --> FIXM["fix_metadata (metadata/fix.py:108)"]
    MISSING --> FIXM
    STALE --> FIXM
    ORPHANED --> FIXM
    AUTO --> RECHK["re-check once, annotate_survivors"]
    FIXM --> POST["fixers.repair_written_items:<br/>links + checksum + mirror refresh"]
    POST --> RECHK
    FIXG --> RECHK
    RECHK --> CREPORT
```

## `check` delegates conformance to rashid

`portolan_cli/validation/` is an adapter, not a rule engine. `run_check` builds
rashid's config, calls `rashid_core.validate`, and returns a `CheckOutcome` of plain
data; rule ids are rashid's `PTL-*`, shown verbatim. Do not add
Portolan-side conformance rules.
What stays on our side is the half rashid cannot see: source files on disk that
are not yet catalog assets (`scan.check.check_directory`) and item freshness
against the filesystem (`run_fix_workflow`).

`--fix` is **check → fix → re-check exactly once**, never a loop
(`validation.workflow.run_check_workflow`). The first check's findings pick fixers:
`validation.remediation` sorts each rule into AUTO / INSTRUCT / EXTERNAL, and
only AUTO rows name a `fixer` key in `validation.fixers.FIXERS`. One finding
departs from its row: `remediation_of` marks a missing or relative
`partition:glob` as INSTRUCT, because the bucket URL is not on disk. It still
selects the `partition` fixer, which writes the URL when a remote is set.
`validation.runner` points the data pass at the partition files on disk, so a
`check` lists the bucket only when no local file matches the glob, or with
`--live`. A fixer takes
`(catalog_root, dry_run)` and sweeps the whole catalog, so findings decide
*whether* it runs, never *where* it looks. `annotate_survivors` then marks any
AUTO finding that outlived the re-check, which is what stops an agent from
calling `--fix` forever.

## The STAC manifest is the canonical scan source for freshness

`check --metadata` and `check --metadata --fix` MUST consume the **same**
`scan_catalog_metadata(catalog_path)` (`metadata/scan.py`). It walks the STAC
**manifest tree** (catalog -> collection.assets -> item dirs), not a filesystem
extension glob. Do not add a parallel filesystem-walk scanner: `check` then reports MISSING
for files that `--fix` never sees.

## The five statuses, and which are auto-fixable

`MetadataStatus` is FRESH / MISSING / STALE / BREAKING / ORPHANED.

- **FRESH**: registered, mtime unchanged or heuristics equal. `--fix` skips it.
- **MISSING**: registered in STAC but the file is gone, or an item dir that holds
  **no STAC Item at all** and whose data file matches the dir name. `--fix`
  creates the item. Counts as an ERROR. A dir that already holds an Item is
  covered by it, whatever that file is named — `add --item-id` names the file
  after the id, not the dir. Asking only for `{dirname}.json` makes `--fix`
  write a second item for one data file.
- **STALE / BREAKING**: mtime changed and bbox/feature-count heuristics changed
  (STALE), or the schema fingerprint changed (BREAKING). `--fix` updates the item
  and versions tracking. BREAKING is an ERROR, STALE is part of the freshness
  message.
- **ORPHANED**: a data file on disk under a collection that is not registered in
  any manifest. Reported as a WARNING and **explicitly not auto-fixable**, `--fix`
  SKIPS it with a message rather than fabricating a wrong `item.json`.

The invariant: **`check` must never report an issue without saying who resolves
it.** On the freshness half it holds structurally, both paths read the same
`MetadataReport` and the non-fixable cases (ORPHANED, collection-level assets)
are reported but marked SKIPPED. On the rashid half the same job is done by the
remediation bucket: every finding is AUTO (a fixer owns it), INSTRUCT (the
output tells the operator what to write), or EXTERNAL (an optional dependency or
a hosting change). If you add a status or a fixer, preserve this, either make it
fixable or label the residue clearly in both halves.

## Find the item of a data file by href

`stac_links.item_of(file)` returns the item beside a data file whose asset href
is that file. `add`, the freshness check, and `--fix` all call it. Never build
`{stem}.json` or `{dirname}.json` to find an item: a Hive partition holds
`state=01/state=01.json` in one catalog and `state=01/01.json` in another, and a
guess writes a second item for the same partition. `add` keeps the file name and
the id of the item it finds.

An asset href with `*` or `[` is a file pattern. The scan does not look for a
file of that name. `partitioning.unmatched_patterns` lists the patterns that
match no file. The `workflow` section of `check` keeps four gaps apart:
`missing` (a registered file is gone), `no_metadata` (a file has no item),
`unmatched_patterns`, and `duplicate_items` (two items have the same primary
data file). `--fix` never deletes a duplicate, because only the publisher knows
which item to keep.

The scan reads the items of a directory once, into a `stac_links.ItemIndex`.
Pass it to `item_of` in a loop over files: without it, each call reads the
directory again, and `tests/perf/test_scan_scaling.py` fails.

## Collection-level assets are NOT items

A registered collection-level asset (e.g. `items.parquet`, or an single
vector file) has no companion `item.json`. Freshness-check it against
`versions.json` directly (`_check_collection_level_asset`), never route it
through the per-file item-JSON lookup, or it falsely reports MISSING. In
`fix_metadata`, STALE/BREAKING on a collection-level asset is SKIPPED with a
"re-run portolan add" message (regenerating it is `add`'s job, not `check`'s).

## mtime + heuristics fast gate

Freshness uses a cheap gate before any expensive hashing. stored mtime is None
means new. mtime unchanged means FRESH (fast path). mtime changed then compare
schema fingerprint (BREAKING) and bbox/feature-count heuristics (STALE), and if
those are equal it is touched-but-unchanged, so FRESH. Without a stored
fingerprint the mtime change proves nothing, so the stored `sha256` decides it
and BREAKING is off the table — the same tiebreaker both halves use.

**Resolve the versions.json entry with `find_versions_asset`, never by bare
filename.** `add` keys a collection-level asset by its file name and an
item-level asset by `{item_id}/{filename}` (`finalization.py`), and it writes
`mtime` where `--fix` writes `source_mtime`. Read both keys and both fields, or every
item-level asset is permanently STALE and `--fix` rewrites every item on every run. The same helper backs `get_stored_metadata` and
`update_versions_tracking`, so the reader and the writer cannot drift apart.

## A pass that writes an item must leave it conformant

The fixer registry is finding-driven, and the findings come from the check that
ran *before* the freshness pass, so an item that pass writes never meets the
registry. Two paths cover the items a pass writes. A missing item is prepared
with `prepare_missing_item`, then one `finalize_items` call writes the batch,
the mirror writer folds `items.parquet` into that version, and
`commit_run` updates the root index. The result matches an item
that `add` wrote, byte for byte. An item the freshness pass updated goes
through `fixers.repair_written_items` afterwards: the `links` and `checksum`
sweeps plus an `items.parquet` refresh for the collections it touched. Without
them, `--fix` publishes items with no structural links, no checksums, and a
stale mirror, so the finding count goes **up**. Any new pass that writes
an item JSON takes one of these two paths.

`fixers.repair_header_facts` runs on every `check --fix`, with no finding. It
corrects facts that an older Portolan recorded wrongly and that no rashid rule
reports: `proj:transform` in GDAL order, a cell size that ignores rotation, an
unsorted `proj:bbox`, a null `nodata`, WKT in `proj:code`, the bbox without
width of a whole-turn raster, and a list under `geoparquet:geometry_type`. It reads the header of the local raster and changes
a value only when it equals what the older code wrote for that header. Leave any
other value alone. An item value that differs from the header of the first raster
came from a person, so no asset states that field. It also gives each raster of an
item its own grid, and widens an item bbox that holds the first raster only. Only
`data` assets with a CRS count for the bbox. It cuts the box of a bbox that crosses
the antimeridian. The terminal counts the files for each kind of correction, for a
dry run too. One warning counts the items it could not check.

A directory can hold `catalog.json` and `collection.json`. rashid gives its items
to the catalog. The fixers use `_Graph`, which gives them to the collection, so
the item links stay. A catalog below that holds items and no collection is part of
the collection too. rashid still reports `PTL-LNK-002` on the catalog, and
`PTL-LNK-006` on the collection and its items, after each `--fix`. The rebuilt
links keep the order of the old ones and each `item` or `child` link to another
host.

A dry run writes nothing. It gives `owned_run` an open state, because that block
otherwise commits and rewrites the root `versions.json`. When
`items.parquet` cannot be written, `FixResult.reason` says why and the terminal
always prints it. Other skips show only with `--verbose`, or when their fixer
changed nothing.

`update_item_metadata` owns bbox, geometry, the raster `bands` array, and the
`proj:` grid fields of a raster. It does **not** own `properties.datetime`, which records when the observation happened
and cannot be read off the bytes. Keep whatever the item carries, including the
`null` `add` writes without `--datetime`. Keep the href's existing spelling when
it already resolves to the same file, or every run rewrites `./x.tif` to `x.tif`
and the mirror drifts.

## scan `--fix` sanitizes names, it does NOT convert formats

`scan --fix` (`apply_safe_fixes`) only renames and sanitizes: lowercase, spaces
to dashes (including the extension), Windows reserved names get an underscore
prefix, long paths get hash-truncated, invalid collection ids get fixed. It is
gated to the FIX_FLAG set. **Format conversion is exclusively
`check --fix --geo-assets`** (vectors to GeoParquet, rasters to COG via
`convert_directory`, only `CONVERTIBLE` files). Keep these separate (
scan-before-import). Shapefile renames move all sidecars together with rollback.

## Classification and discovery gotchas

- A FileGDB `.gdb` directory is one asset, yielded whole and not recursed into.
- Shapefile sidecars (`.dbf`/`.shx`/`.prj`/...) are tracked then skipped, never
  imported directly. An incomplete shapefile (missing `.dbf`/`.shx`) is an ERROR.
- A `.parquet` with no `geo` schema-metadata key is tabular, not GeoParquet, skip
  it as `TABULAR_DATA`/`NOT_GEOSPATIAL` (the spec derives tabular from a geometry-less Parquet).
- An image under 1 MiB is a thumbnail, larger images are raster data.
- Catalogs reach 25k+ item dirs. Any per-directory or per-asset check must be
  O(n), the `_check_mixed_structure` O(n^2) bug hung for minutes on 27k dirs.
  Read bbox and counts from file metadata (O(1)), never parse geometry.
- Detect Hive partitions by the `key=value/` pattern and strip those segments
  before inferring a collection id (see `conversion-and-visualization.md`).

## `--geo-assets` is a different check

`check --geo-assets` (`check_directory`) classifies each geospatial file as
`CLOUD_NATIVE` / `CONVERTIBLE` / `UNSUPPORTED` via `get_cloud_native_status`.
This is "is each asset already cloud-native", distinct from the STAC validation
rules in `validation/`. `--remove-legacy` requires `--fix` and deletes only the
sources of successful conversions whose output exists, plus their sidecars.

## Where to investigate further

- `metadata/scan.py` walks the STAC manifests, not the file system. A file
  under a collection that no manifest registers is ORPHANED. It assumes the
  layout `portolan add` writes, so change both in one commit:
  - A subdirectory is an item only when it holds a data file whose stem is the
    directory name.
  - A collection-level asset with no `versions.json` entry is not STALE.
  - An item JSON next to its data file in the collection root (the flat
    layout) is ORPHANED. `portolan add` migrates it.
- `portolan_cli/validation/`, the adapter in front of rashid, and
  rashid itself for the rules. Rule ids are rashid's `PTL-*`, shown verbatim;
  each cites the `PORTO-*` spec requirements it enforces.
