---
paths:
  - "portolan_cli/stac.py"
  - "portolan_cli/stac_parquet.py"
  - "portolan_cli/add.py"
  - "packages/portolan-core/src/portolan_core/query.py"
  - "portolan_cli/remove.py"
  - "portolan_cli/catalog.py"
  - "portolan_cli/collection.py"
  - "portolan_cli/collection_id.py"
  - "portolan_cli/item.py"
  - "packages/portolan-core/src/portolan_core/models/**"
---

# STAC construction and asset wiring

This is the **highest-churn bug area in the repo.** The same handful of mistakes
(asset key/href shape, collection-vs-item placement, pystac path leaks,
overwrite-on-re-add) have been fixed, reverted, and re-fixed many times. Read
this before touching any module that writes `catalog.json`, `collection.json`,
`item.json`, or asset entries.

The canonical spec lives in the `portolan-spec` repo, and `rashid` is its
executable form: it owns the rule set (`PTL-*` ids citing `PORTO-*` spec
requirements) that `portolan check` reports. What Portolan generates
must satisfy it, so when you change STAC output, run
`tests/integration/test_generated_catalog_conformance.py` — the gate that runs
rashid over a freshly generated catalog.

## The `add` flow (where each artifact is written)

`item.json` is written per item during preparation, but `collection.json`,
`versions.json`, and the parent `catalog.json` links are written **once per
collection** in `finalize_items`, so a prep failure leaves no version entry.

```mermaid
flowchart TD
    A["add_cmd (cli.py)"] --> B[resolve catalog root]
    B --> C[validate item-id, dedup paths]
    C --> D["add_files (add.py)"]
    D --> E[Phase1 collect files]
    E --> F{geospatial ext?}
    F -->|no| G[skip]
    F -->|yes| H[infer nested collection id]
    H --> I{force or changed?}
    I -->|unchanged| G
    I -->|yes| J{multilayer?}
    J -->|yes| K[split layers]
    J -->|no| M["prepare_item"]
    K --> M
    M --> N[detect_format + pre-validate geometry]
    N --> O[derive item-id and asset level]
    O --> P{cloud-native vector?}
    P -->|yes| Q[copy as-is + extract meta]
    P -->|no| R[convert to GeoParquet or COG]
    Q --> S["bbox to WGS84 (crs.py)"]
    R --> S
    S --> T[scan assets + stats]
    T --> U{collection-level vector?}
    U -->|yes| V[PreparedItem, no item.json]
    U -->|no| W[write item.json]
    V --> Y["finalize_items"]
    W --> Y
    Y --> Z[get or create collection]
    Z --> AA[merge assets/items by MergeStrategy]
    AA --> AB[recompute table meta + summaries from disk]
    AB --> AC[save collection.json + catalog links]
    AC --> AD{backend == file?}
    AD -->|no| AE[publish_version + on_post_add hook]
    AD -->|yes| AF[update versions.json then catalog versions.json]
    AE --> AH[Phase3 deferred tabular files]
    AF --> AH
    AH --> AI[parquet + PMTiles + thumbnail side-steps]
    AI --> AJ[output results]
```

## Asset keys vs hrefs are NOT the same shape

This asymmetry is the single most repeated bug. Get it exactly right.

- **Asset key** is collection-relative and MUST NOT repeat the collection dir
  name. Single file `tunnels.parquet`. With items `districts/districts.parquet`.
- **Asset href** is catalog-root-relative and MUST include the collection dir.
  e.g. `tunnels/tunnels.parquet`, `boundaries/districts/districts.parquet`.
- The classic failure is using `tunnels/tunnels.parquet` (or worse,
  `tunnels/tunnels/tunnels.parquet`) as the **key**. Path doubling like
  `collection/collection/data.parquet` is the same bug surfacing in the href.

Derive collection-level asset keys from the **file stem** (`census.parquet` ->
`census`), never a hardcoded literal like `"data"`. Multiple vector assets in one
collection all keyed `"data"` silently overwrite each other.

Two files with one stem must never both get the stem key.
`_stem_group_keys` in `preparation.py` holds the rule. It groups every scanned
file by stem, including the companions of other stems that a single-file add
scans. The lowest rank owns the stem: GeoParquet, then other data files, then
PMTiles, then Parquet without GeoParquet metadata, then files without the
`data` role. A PMTiles beside a
GeoParquet gets `pmtiles_asset_key(stem)` (`<stem>-tiles`, role `visual`), the
same key the PMTiles writer uses. Any other same-stem file, such as a `.shp`
source, takes its filename. The rule reads the files, never the `iterdir`
order or the choice of primary.

`add_asset_to_collection` applies the same ranks to an existing collection,
for assets with the `data` or `visual` role. A same-stem file under the key of
a higher-ranked incoming file moves to the key the rule gives it. That also
repairs catalogs that 0.8.0 damaged. It reads the footer of a competing Parquet
file to tell a plain table from GeoParquet. Any other data file of another media type
under the key raises `AssetKeyCollisionError`. `finalize_items` checks every
collection of the batch for that error before it writes any of them. Hrefs
compare without the `./` prefix.

Before inserting an asset, scan **all** existing assets for one whose resolved
href already matches and reuse that key, so you preserve human-authored keys
instead of generating a duplicate. (See `add_asset_to_collection` in `stac.py`.)

## Single-file vector data is a COLLECTION-level asset, not an item (rashid PTL-COL-001)

- A single GeoParquet / Shapefile / GeoPackage file sitting directly in a
  collection dir becomes an entry in `collection.json["assets"]`. Do **not**
  create an item subdir or `item.json` for it. Tests assert the *absence* of
  `item.json` for these.
- Items exist only for **multiple files**: partitioned vectors (one item per
  Hive partition) and raster mosaics. Rasters (COG/GeoTIFF) are item-level.
- `.gdb` (FileGDB) is a directory but is **one** logical asset. Treat it like a
  single file everywhere you enumerate, scan, status, add, collection-id
  inference. Strip the `.gdb`/dot from the name before deriving a collection id
  (a dot is an invalid collection-id char).
- Asset-type allow-lists in scanners must include **all** vector
  formats, not just parquet/raster/pmtiles, or `.gpkg`/`.shp` collection assets
  get silently dropped and skip freshness/ORPHANED validation.

## `add` MERGES, it never regenerates (MergeStrategy in stac.py)

Re-running `portolan add` on an existing collection must not wipe human metadata
or double-count machine metadata. This caused repeated data-loss bugs.

- **Preserve human-enrichable fields**: `asset.title`, `asset.description`,
  `table:columns[].description`, collection `description`, `providers`,
  `license`, `links`.
- **Only update machine-derivable fields**: `href`, `type` (media type),
  `roles`, `table:row_count`, column `name`/`type`, `proj:epsg`,
  `extent.bbox`, summaries. These travel under known prefixes
  (`file:`, `proj:`, `pmtiles:`, `flatgeobuf:`, `raster:`, `portolan:`).
- **Recompute from disk, do not carry forward aggregates.** Re-read parquet
  metadata from the files actually tracked in `collection.assets`
  (`_collect_parquet_metadata_from_disk`). Carrying the prior collection-level
  `row_count` into the new sum double-counts, counting untracked parquet inflates
  it.
- For `table:row_count` on re-add use prior OR new, never prior + new.
- Detect and fully replace the whole-world placeholder bbox
  `[-180, -90, 180, 90]`, never let it survive as the real extent.
- Honor `merge_strategy` (`smart` default, `keep`, `overwrite`, and `interactive`
  which is defined but not yet implemented) on **both** item-level and
  collection-level extent/asset updates, not just one.

## pystac leaks absolute paths and mis-detects dirs

The catalog type is SELF_CONTAINED, so write `root`/`self`/`parent`/`child`
links relative, with no leading `/`, no `file://`, no `C:\` and no URI scheme.
This keeps the tree portable, which is the reason core.md gives at line 520.

The validator does not enforce it. core.md says "Structural links can be
relative or absolute; Portolan takes no position". rashid 0.1.8 retires
`PTL-LNK-004` and leaves an absolute structural link unreported, because
without a published base it cannot say what the URL points at. `PTL-LNK-006`
checks only that a link resolves. So keep the links relative by construction
here, and do not expect `portolan check` to catch a regression.

pystac fights this in two ways.

- **Absolute-path leak.** `to_dict()`/`save()` can emit absolute local paths.
  Prefer manual JSON construction for link hrefs, and post-verify that no
  absolute filesystem path landed in the output.
- **Trailing-slash dir detection.** `normalize_hrefs()` treats a final path
  segment containing a dot (e.g. a `mktemp` dir like `tmp.xyz`) as a *file* and
  writes `catalog.json` into the parent dir. **Every** `normalize_hrefs()` call
  MUST pass a trailing slash: `catalog.normalize_hrefs(f"{path}/")`.
  `set_self_href` does not protect you, it gets overwritten.

## STAC v1.1.0 conventions (RULE matrix + models/_stac_version.py)

- Generate STAC **v1.1.0**. Use the `STAC_VERSION` constant from
  `constants.py` (models read it through `models/_stac_version.py`)
  everywhere. **Never hardcode `"1.0.0"`**
  in serialization.
- `COGMetadata.transform` and `proj:transform` hold the first two rows of the
  affine matrix (`[a, b, c, d, e, f]`), not the GDAL GeoTransform order.
- STAC writes a non-finite nodata as `"nan"`, `"inf"`, or `"-inf"`. Use
  `nodata_to_json` and `nodata_from_json` (`portolan_core/models/schema.py`).
  `items.parquet` holds each nodata as a float, because an Arrow column has one type.
- One declared geometry type goes in `geoparquet:geometry_type` as a string.
  Several go in `geoparquet:geometry_types` as a sorted list, without the
  singular key. Published catalogs can hold a list under the singular key.
- Raster band metadata (`bands`, not `raster:bands`) goes on the **data
  asset**, never on `item.properties`. Declare the raster extension (v2.0.0)
  only when a `raster:`-prefixed field was actually written — v2.0.0 requires
  a declared item to carry at least one `raster:` field, and the unified
  `bands` array holds only core fields.
- The `proj:` fields and `raster:spatial_resolution` of an item describe its
  first raster. Each other raster asset states the fields that differ, and the
  item bbox holds each data file that has a CRS. `raster_assets.py` writes both,
  for `add` and for `check --fix`.
- Collection CRS is `proj:code` (e.g. `"EPSG:4269"`) on the **data asset**,
  matching the portolan-spec reference catalog. Never write `proj:epsg`
  (removed in projection v2.0.0) or a top-level collection projection field.
  PMTiles metadata contributes no projection field at all.
- `EXTENSION_URLS` versions are pinned by a unit test against the registry
  table in portolan-spec `stac/README.md` — update both in lockstep.
- A collection MUST declare every extension its items use. After building
  summaries, call `build_stac_extensions()` and merge the result into the
  collection's `stac_extensions` (it exists but has been forgotten for
  collections). When STAC output changes, update the fixtures under
  `tests/fixtures/metadata/stac/**` in the **same** change so snapshot/compliance
  tests still compare like-for-like.
- Parquet media type is `application/vnd.apache.parquet` (RULE), never
  `application/x-parquet`. PMTiles is `application/vnd.pmtiles`.
- Tabular (non-geo) status is **derived**, never flagged: a `.parquet` with no
  `geo` schema-metadata key is NOT GeoParquet, route it to the
  tabular pipeline. Do not add `portolan:geospatial`: the spec defines no `portolan:` namespace.
- Every `catalog.json` and `collection.json` declares the versioned Portolan
  profile URI (`constants.PORTOLAN_SCHEMA_URI`) in `stac_extensions`, and
  carries a `README.md` behind a `rel="describedby"` link plus an `AGENTS.md`
  behind `rel="agents"`. `catalog.ensure_schema_uris` / `readme.ensure_readmes`
  / `agents_md.ensure_agents_md` are the single writers, shared by `init`,
  `add`, and `check --fix`.
- `portolan_core.collection_facts` picks the example asset and states the schema,
  CRS, and quick start for both guides. `portolan_core.markdown` encodes every
  href and escapes every table cell. Do not format these facts anywhere else.
- Links between READMEs come from STAC `child` and `item` links, never from a
  directory listing.
- The catalog **logo** is a `rel="icon"` link on the ROOT `catalog.json` only,
  never a collection, with the image copied to `_assets/` and a relative href
  (PORTO-CORE-074..077). `logo.set_catalog_logo` is the single writer, shared by
  `init --logo` and `portolan logo`. Its `type` must be one of the seven
  permitted image media types; anything else is rejected rather than guessed,
  because a client drops an icon whose media type it does not recognize. It is a
  MAY, so nothing scaffolds one by default and `check --fix` does not add one.
  `_assets/` is the one root directory push uploads outside a collection.
- `file:checksum` is a hex **multihash** (`sync.checksums.multihash_sha256`),
  not a bare or `sha256:`-prefixed digest.
- The core v1.1.0 `bands` array (including `bands[].statistics`) does NOT imply
  the raster extension; only `raster:`-prefixed fields do.

## `add` must be atomic

Validate the file (geometry, bbox, CRS) **before** any filesystem mutation, or
stage in a temp dir and atomically move. A failed `add` must leave no item dir,
no copied file, and no `versions.json` entry. Phantom assets in `versions.json`
from a failed generation step are a recurring complaint.

## Catalog root detection is centralized

Every command finds the catalog root through the single `find_catalog_root()` in
`catalog.py`, whose only sentinel is `.portolan/config.yaml`.
Never re-implement root detection locally, divergent logic produces "shadow
catalogs" where `add` succeeds but `list`/`status` see nothing. Do not
reintroduce a `state.json` sentinel.

## The meta-rule for this whole area: fix every parallel call site

The biggest single cause of regressions here is fixing the path in the traceback
and missing its twin. The pystac trailing-slash fix shipped for `init_catalog`
but missed two sites in `add.py`, the asset-key fix shipped for one format
and missed the others. **After any fix in this area, grep the repo for the
function/pattern (`normalize_hrefs(`, `add_asset_to_collection`,
`STAC_VERSION`, the media-type string) and confirm every caller is covered.**
Pair the fix with a regression test that fails before and passes after.

## Where to investigate further

- The portolan-spec repo (structure, core, versions, vector formats), and
  rashid's rule set, which is what `portolan check` enforces.
- pystac self links:
  [concepts](https://pystac.readthedocs.io/en/stable/concepts.html) and
  [pystac#574](https://github.com/stac-utils/pystac/pull/574).
- Tests: `tests/integration/test_add_*`, the STAC snapshot/compliance tests.
