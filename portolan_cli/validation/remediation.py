"""How `portolan check` remediates each rashid rule id."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any

from rashid_core.api import Severity

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


class Bucket(Enum):
    """Who resolves a finding."""

    AUTO = "auto"
    INSTRUCT = "instruct"
    EXTERNAL = "external"


@dataclass(frozen=True)
class Remediation:
    """The remediation policy for one rule id."""

    bucket: Bucket
    fixer: str | None
    requirement: str


#: Fallback for a rule id this table has not mapped — a rule added upstream
#: before the table caught up. Unmapped never means unhandled: the finding still
#: reaches the user, it just carries no fixer and no extra requirement text.
DEFAULT_REMEDIATION = Remediation(Bucket.INSTRUCT, None, "")


def _auto(fixer: str, requirement: str) -> Remediation:
    return Remediation(Bucket.AUTO, fixer, requirement)


def _instruct(requirement: str) -> Remediation:
    return Remediation(Bucket.INSTRUCT, None, requirement)


def _external(requirement: str) -> Remediation:
    return Remediation(Bucket.EXTERNAL, None, requirement)


RULE_REMEDIATION: dict[str, Remediation] = {
    # ---- files: scaffolding and links are mechanical, prose is not ----
    # `required_files` subsumes `agents` and `readme`, so auto_fixer_keys drops those two.
    "PTL-FIL-001": _auto(
        "required_files",
        "Every catalog and collection directory must contain README.md and AGENTS.md.",
    ),
    # fixer `agents` wraps agents_md.ensure_agents_md_tree
    "PTL-FIL-002": _auto(
        "agents",
        "Link AGENTS.md with rel='agents' and type='text/markdown'.",
    ),
    # fixer `readme` wraps readme.ensure_readmes
    "PTL-FIL-003": _auto(
        "readme",
        "Link README.md with rel='describedby' and type='text/markdown'.",
    ),
    "PTL-FIL-004": _instruct(
        "Write README.md content: it must open with a title heading and describe the data."
    ),
    "PTL-FIL-005": _instruct(
        "Extend the collection README with its license terms and where the data came from."
    ),
    # ---- titles: a missing title can be generated, a bad one cannot ----
    # fixer `titles` wraps metadata.fix.repair_titles_and_links
    "PTL-TTL-001": _auto(
        "titles",
        "Give every catalog.json and collection.json a non-empty title and description.",
    ),
    "PTL-TTL-002": _instruct(
        "Replace the machine-generated title with prose a reader recognizes; "
        "a de-slugged identifier is not a title."
    ),
    "PTL-TTL-003": _auto("titles", "Give every child and item link a title."),
    # ---- links: wholly derivable from the file tree ----
    # fixer `links` is new in Phase 3; it rewrites the structural link block
    "PTL-LNK-001": _auto(
        "links",
        "Give every object a root link, non-root objects a parent link, and items a collection link. "
        "The root catalog and roots of alternate-language trees need no parent.",
    ),
    "PTL-LNK-002": _auto(
        "links",
        "Add a child or item link for every object contained in this one.",
    ),
    "PTL-LNK-003": _auto(
        "links",
        "Set structural link types: application/json, or application/geo+json for item links.",
    ),
    "PTL-LNK-006": _auto(
        "links",
        "Repoint the structural link at the object it claims to reference.",
    ),
    # `portolan logo` writes a conformant link, so a defect means a hand edit; the fix needs an image, so instruct.
    "PTL-LNK-007": _instruct(
        "Give the rel:'icon' link a browser-displayable image type: apng, avif, "
        "gif, jpeg, png, svg+xml, or webp. Re-run `portolan logo <file>` to have "
        "the type set from the file."
    ),
    "PTL-LNK-008": _instruct(
        "Title the rel:'icon' link so it has an accessible label; "
        "`portolan logo <file> --title` writes one."
    ),
    "PTL-LNK-009": _instruct(
        "Make the rel:'icon' href relative, so the catalog stays portable. "
        "`portolan logo <file>` publishes the image under _assets/ and links it "
        "relatively."
    ),
    # Dropping the link or moving the object is the publisher's call, so the `links` fixer does not guess.
    "PTL-LNK-010": _instruct(
        "Link the alternate-language object as an alternate, not as a child or an item; "
        "a translated tree stays outside the containment tree."
    ),
    # ---- bbox: derivable from the assets it summarizes ----
    # fixer `bbox` wraps bbox.py's extent computation
    "PTL-BBX-001": _auto(
        "bbox",
        "Recompute the bbox from the collection's assets as finite WGS84 coordinates "
        "with south <= north.",
    ),
    # ---- assets: field backfill and checksums are mechanical, hosting is not ----
    # fixer `assets` is new in Phase 3; it backfills type and roles from the extension registry
    "PTL-AST-001": _auto(
        "assets", "Give every asset an href, a media type, and at least one role."
    ),
    "PTL-AST-002": _instruct(
        "Publish the asset over https and point the href at the public URL; "
        "a browser cannot fetch an s3:// href."
    ),
    # fixer `checksum` wraps sync.checksums
    "PTL-AST-003": _auto(
        "checksum",
        "Omit file:size and file:checksum on self-referencing assets. For other assets, "
        "record them when available; the checksum recommendation does not apply to Zarr stores.",
    ),
    "PTL-AST-004": _auto("checksum", "Encode file:checksum as a multihash, not a bare digest."),
    "PTL-AST-005": _instruct(
        "Move the asset onto a collection or an item; a catalog organizes, it does not carry data."
    ),
    # Not AUTO: the `assets` fixer only backfills a missing media type, and a wrong one needs the bytes read.
    "PTL-AST-006": _instruct(
        "Set the raster data asset's type to "
        "'image/tiff; application=geotiff; profile=cloud-optimized', or convert "
        "the file to a COG if it is not one, with `portolan check --fix --geo-assets`."
    ),
    "PTL-AST-007": _instruct(
        "Link the collection's primary data with an asset that carries the 'data' role."
    ),
    "PTL-AST-008": _instruct("Give the item at least one asset with the 'data' role."),
    "PTL-AST-009": _instruct(
        "Give the PMTiles asset the 'visual' role and link it to the collection's GeoParquet."
    ),
    "PTL-AST-010": _instruct(
        "Give the asset a title and a description that tell a reader what the file holds."
    ),
    # fixer `partition` drops a glob asset that repeats the partition reference
    "PTL-AST-012": _auto(
        "partition",
        "Link each data file in its own asset or item, or move the glob into an absolute "
        "partition:glob URL. A data asset href names one file.",
    ),
    # ---- conformance ----
    # fixer `schema_uri` wraps catalog.ensure_schema_uris
    "PTL-CNF-001": _auto(
        "schema_uri",
        "Declare the versioned Portolan schema URI in stac_extensions.",
    ),
    "PTL-CNF-002": _auto(
        "schema_uri",
        "Align this object's Portolan schema URI with the root catalog's.",
    ),
    "PTL-CNF-003": _instruct(
        "Declare the STAC version extension on the versioned collection, "
        "then populate its version fields."
    ),
    # Warning upstream, instruct here: a catalog behind the registry is not broken, and a URI rewrite changes the schema.
    "PTL-CNF-004": _instruct(
        "Move the declared extension URI to the version the Portolan registry "
        "pins, then re-run generation so the fields match that version's schema."
    ),
    "PTL-CNF-005": _instruct(
        "Declare the newest Portolan profile version rashid bundles, after the catalog meets "
        "its requirements."
    ),
    # ---- visualization ----
    "PTL-VIZ-001": _auto(
        "thumbnail",
        "Register a thumbnail (png, jpeg or webp) asset for the collection.",
    ),
    "PTL-VIZ-002": _instruct(
        "Author style assets for the visual derivative; a style encodes cartographic intent "
        "Portolan cannot guess."
    ),
    # fixer `pmtiles` wraps metadata.fix.repair_pmtiles_links
    "PTL-VIZ-003": _auto(
        "pmtiles",
        "Register the PMTiles asset with a rel='pmtiles' link (web-map-links v1.3.0).",
    ),
    "PTL-VIZ-004": _instruct(
        "Generate a PMTiles derivative for this large vector collection so browsers can render it "
        "; run `portolan add --pmtiles` with tippecanoe on PATH."
    ),
    # fixer `styles` is new in Phase 3; it corrects the style asset media type
    "PTL-VIZ-005": _auto(
        "styles",
        "Type the style asset application/vnd.mapbox.style+json; a PMTiles style is a "
        "MapLibre GL style file.",
    ),
    # Which of several styles is the default is a judgment about presentation,
    # so Portolan states the requirement rather than picking one.
    "PTL-VIZ-006": _instruct(
        "Add 'default' to the roles of exactly one style asset when a collection "
        "registers more than one style."
    ),
    "PTL-VIZ-007": _instruct(
        "Build an 8-bit RGB overview COG of the whole collection and register it as a "
        "collection-level asset with the 'visual' and 'overview' roles."
    ),
    "PTL-VIZ-008": _instruct(
        "Give the overview asset a datetime, or a start_datetime and end_datetime interval."
    ),
    # ---- partitions ----
    # fixer `partition` wraps partitioning.py's schema read
    "PTL-PRT-001": _auto(
        "partition",
        "Populate the partition: fields from the Hive layout on disk.",
    ),
    "PTL-PRT-002": _instruct(
        "Set partition:glob to the absolute bucket URL of the partition files, such as "
        "s3://bucket/data/*.parquet, so clients can list them."
    ),
    # ---- classification: class lists describe the data, so only the publisher knows them ----
    "PTL-CLS-001": _instruct(
        "Declare the classification extension on the object that carries classification:classes."
    ),
    "PTL-CLS-002": _instruct(
        "Give each classification:classes entry a title, in the extension's class object form."
    ),
    "PTL-CLS-003": _instruct(
        "Mark a class as nodata exactly when its value is the band's nodata value."
    ),
    "PTL-CLS-005": _instruct(
        "Move the class list onto a single-band data asset, or onto its band in the bands array."
    ),
    "PTL-CLS-006": _instruct(
        "Put the items' class lists in the same place in the collection's item_assets."
    ),
    # ---- versions: the history is the publisher's record ----
    "PTL-VER-001": _instruct(
        "Repair the version links so each resolves, neighbours agree, and latest names a head."
    ),
    # ---- catalogs: how to group children is the publisher's decision ----
    "PTL-CAT-001": _instruct(
        "Group the children under subcatalogs; twenty or more ungrouped children make "
        "the catalog hard to read."
    ),
    # ---- collections: restructuring a layout is a decision, not an edit ----
    "PTL-COL-001": _instruct(
        "Expose the single file as a collection-level asset rather than an item."
    ),
    "PTL-COL-002": _instruct(
        "Flatten the nesting: a collection may not contain another collection. "
        "Promote the inner collection to a subcatalog."
    ),
    "PTL-COL-003": _instruct(
        "Rename the collection to a slug that matches its directory and is unique in the catalog."
    ),
    "PTL-COL-004": _instruct(
        "Move each raster scene onto its own item; only a single-COG collection carries a scene "
        "itself."
    ),
    "PTL-COL-005": _instruct(
        "Publish the items the collection implies; the item JSON is the normative "
        "representation and a mirror is a derived copy of it."
    ),
    # ---- temporal: an extent is a fact about the data, not about the file ----
    "PTL-TMP-001": _instruct(
        "Record the item's datetime, or its start_datetime/end_datetime interval, "
        "from the source data."
    ),
    "PTL-TMP-002": _instruct(
        "Correct the datetime fields: RFC 3339, with start_datetime no later than end_datetime."
    ),
    # ---- providers: authorship is a human fact ----
    "PTL-PRV-001": _instruct(
        "Name the organization that produced the data as a provider with the producer role."
    ),
    "PTL-PRV-002": _instruct("Declare exactly one provider with the host role and list it last."),
    "PTL-PRV-003": _instruct("Give the host provider a url or an email."),
    # ---- license: a legal fact ----
    "PTL-LIC-001": _instruct(
        "Declare the license as an SPDX identifier, or 'other' with a rel='license' link."
    ),
    "PTL-LIC-002": _instruct("Add a rel='license' link to the license text for license 'other'."),
    "PTL-LIC-003": _instruct(
        "Replace the deprecated 'proprietary' license with an SPDX identifier or 'other'."
    ),
    # ---- provenance: only the publisher knows the upstream ----
    "PTL-PRO-001": _instruct(
        "Add a rel='via' link (type text/html) to the original source this collection mirrors."
    ),
    "PTL-PRO-002": _instruct(
        "Add a rel='canonical' link to the upstream STAC object, when the source publishes one."
    ),
    "PTL-PRO-003": _instruct(
        "Record the sync time in a top-level RFC 3339 'updated' field on the mirror."
    ),
    "PTL-PRO-004": _instruct(
        "Remove the via/canonical upstream links: an official collection is the source, "
        "not a mirror."
    ),
    # ---- item mirror: regenerated wholesale from the items ----
    # fixer `item_mirror` wraps stac_parquet's items.parquet generation
    "PTL-MIR-001": _auto(
        "item_mirror",
        "Generate the items.parquet mirror for this collection.",
    ),
    "PTL-MIR-002": _auto(
        "item_mirror",
        "Register items.parquet as an asset so consumers can find the mirror.",
    ),
    # ---- data pass: recompute or re-convert, except where a choice is implied ----
    "PTL-DAT-000": _instruct(
        "Install the geospatial stack (pyarrow, rasterio, rio-cogeo, pyproj) so the data pass "
        "can read asset bytes; it degraded to this warning instead."
    ),
    "PTL-DAT-001": _auto("checksum", "Recompute file:checksum from the asset's current bytes."),
    "PTL-DAT-002": _auto("checksum", "Recompute file:size from the asset's current bytes."),
    "PTL-DAT-003": _auto("media_type", "Declare the media type that the asset's bytes carry."),
    "PTL-DAT-004": _auto("convert", "Rewrite the raster as a valid COG."),
    "PTL-DAT-005": _instruct(
        "Reconcile the asset's bytes with the metadata describing them; they disagree about the "
        "data itself, which no rewrite can settle."
    ),
    "PTL-DAT-006": _auto("convert", "Rewrite the GeoParquet with spatially ordered row groups."),
    "PTL-DAT-007": _auto(
        "convert", "Rewrite the GeoParquet so every row group carries statistics."
    ),
    "PTL-DAT-008": _auto("convert", "Rewrite the GeoParquet with row groups in the target size."),
    "PTL-DAT-009": _instruct(
        "Recompute the raster statistics from the source data; the COG's stored values are absent "
        "or wrong."
    ),
    "PTL-DAT-010": _instruct(
        "Investigate the raster's valid-data percentage: a nodata-dominated band usually means the "
        "wrong extent or the wrong nodata value, not a conversion setting."
    ),
    "PTL-DAT-011": _auto("convert", "Rebuild the COG's overview pyramid."),
    "PTL-DAT-012": _instruct(
        "Rewrite the file against a supported GeoParquet version; the declared version predates "
        "what consumers read."
    ),
    "PTL-DAT-013": _auto("convert", "Rewrite the COG with the 512x512 tile size."),
    "PTL-DAT-014": _instruct(
        "Align the partition schema with the files on disk; the layout and the declaration "
        "disagree about the partitioning keys."
    ),
    "PTL-DAT-015": _instruct(
        "Declare the non-geo table as tabular data; it carries no geometry column."
    ),
    "PTL-DAT-016": _instruct(
        "Regenerate the items.parquet mirror from the current items; its contents have drifted "
        "from the item files."
    ),
    "PTL-DAT-017": _instruct(
        "Document the vector asset's columns with table:columns, on the collection or in "
        "the item's properties; re-run `portolan add` to have them read from the file."
    ),
    "PTL-DAT-018": _instruct(
        "Rewrite the collection overview COG as 8-bit RGB, with an optional alpha band."
    ),
    "PTL-DAT-019": _instruct(
        "Declare the scene's nodata value, or add an alpha band or a mask, so clients do not "
        "draw empty pixels as black."
    ),
    "PTL-DAT-020": _instruct(
        "Describe each table:columns entry. For a mirror whose source has no descriptions, "
        "say so in the collection README."
    ),
    "PTL-DAT-021": _instruct(
        "Align the class list with the COG, with color_hint values that match its color table "
        "and classes that fit its bands."
    ),
    "PTL-DAT-023": _instruct(
        "Give the native geometry column its CRS as inline PROJJSON or a projjson:<key> reference."
    ),
    # ---- generic, structural, schema: the object is malformed, not misconfigured ----
    "PTL-GEN-000": _instruct(
        "Create catalog.json at the catalog root; without it there is nothing to validate."
    ),
    "PTL-GEN-001": _instruct("Repair the file so it parses as JSON."),
    "PTL-GEN-002": _instruct(
        "Raise the document limit or narrow the check, so rashid reads the whole tree."
    ),
    "PTL-STR-000": _instruct(
        "Reinstall rashid: the STAC schemas it ships could not be loaded, so the structural pass "
        "degraded to this warning."
    ),
    "PTL-STR-001": _instruct(
        "Correct the object against STAC 1.1.0; the structural error names the failing field."
    ),
    "PTL-SCH-000": _instruct(
        "Point the object at a Portolan schema version rashid ships, or re-run with "
        "network access so it can fetch that version."
    ),
    "PTL-SCH-001": _instruct(
        "Correct the object against the Portolan profile schema; the schema error names the "
        "failing field."
    ),
    "PTL-SCH-002": _instruct(
        "Remove or correct the profile schema mapping that matched no validated document."
    ),
    # ---- extensions: the object breaks a STAC extension schema it declares ----
    "PTL-EXT-000": _instruct(
        "Re-run with network access so rashid can fetch the extension schema, or declare an "
        "extension version rashid ships."
    ),
    "PTL-EXT-001": _instruct(
        "Correct the object against the schema of the extension it declares; the schema error "
        "names the failing field."
    ),
    "PTL-EXT-002": _instruct(
        "Declare an extension the Portolan registry lists, or accept that rashid did not "
        "validate the object against this extension's schema."
    ),
    # ---- live: server configuration, except a file the push did not publish ----
    "PTL-LIV-000": _instruct(
        "Re-run the live pass with a reachable host; it could not probe the published assets."
    ),
    "PTL-LIV-001": _external(
        "Configure the host to honor HTTP Range requests; COGs and GeoParquet are unreadable "
        "without them."
    ),
    "PTL-LIV-002": _external(
        "Configure the host to return Content-Length on HEAD requests for asset URLs."
    ),
    "PTL-LIV-003": _external(
        "Configure the host to send Access-Control-Allow-Origin so browsers can read the assets."
    ),
    # No header list here. The required list changes between rashid and spec
    # versions, and rashid's finding message names the headers the host omits.
    "PTL-LIV-004": _external(
        "Configure the host to expose the range response headers that the finding names "
        "via Access-Control-Expose-Headers."
    ),
    "PTL-LIV-005": _external(
        "Configure the host to answer CORS preflight (OPTIONS) requests for asset URLs."
    ),
    # The host lacks a file the catalog links. The fix is a push, so INSTRUCT.
    "PTL-LIV-006": _instruct(
        "Run `portolan push` again so the host serves every file a link names; if the file is "
        "missing locally too, restore it or remove the link."
    ),
    "PTL-LIV-007": _instruct(
        "Point the root self link at the base URL the catalog is published under."
    ),
    "PTL-LIV-008": _external(
        "Configure the host to serve assets and link targets over https with no redirect to http."
    ),
    # ---- zarr: store layout is set when the store is written ----
    "PTL-ZAR-001": _instruct("Point the asset at a readable Zarr v3 store."),
    "PTL-ZAR-002": _instruct(
        "Declare the spatial, proj, and multiscales conventions in the store and conform to them."
    ),
    "PTL-ZAR-003": _external(
        "Configure the host to allow a cross-origin read of the Zarr store metadata."
    ),
    "PTL-ZAR-004": _instruct("Type the asset as Zarr v3 and point its href at a group."),
    "PTL-ZAR-005": _instruct("Give every renderable array an affine spatial:transform."),
    "PTL-ZAR-006": _instruct("Rewrite the arrays with the spatial axes last, Y before X."),
    "PTL-ZAR-007": _instruct("Rewrite the arrays row-major, with no transpose codec."),
    "PTL-ZAR-008": _instruct("Record proj:code, or proj:projjson, in the store attributes."),
    "PTL-ZAR-009": _instruct("Add a pyramid whose coarsest level fits in 4 chunks on each axis."),
    "PTL-ZAR-010": _instruct(
        "Give every multiscales layout entry a spatial:transform and a spatial:shape."
    ),
    "PTL-ZAR-011": _instruct("Rebuild the pyramid so each level steps by a factor of 2."),
    "PTL-ZAR-012": _instruct(
        "Declare cube:variables for a store with more than one data variable."
    ),
    "PTL-ZAR-013": _instruct("Give every renderable array band statistics or a renders rescale."),
    "PTL-ZAR-014": _instruct("Declare nodata on the bands entry of every renderable array."),
    "PTL-ZAR-015": _instruct(
        "Rechunk or add pyramid levels so a client reads no more than 8 samples per drawn sample."
    ),
    "PTL-ZAR-016": _instruct("Rechunk the non-spatial dimensions to a chunk length of 1."),
    "PTL-ZAR-017": _instruct("Rechunk to 256 to 1024 samples on X and Y."),
    "PTL-ZAR-018": _instruct("Shard the non-spatial dimensions by a product of 8 or less."),
    "PTL-ZAR-019": _instruct("Use only codecs that have a JavaScript implementation."),
}


def remediation_for(rule_id: str) -> Remediation:
    """Look up how ``rule_id`` is remediated, never raising on an unknown id."""
    return RULE_REMEDIATION.get(rule_id, DEFAULT_REMEDIATION)


#: The bucket URL is not on disk. The fixer writes it only when a remote is
#: configured, so a finding about it tells the operator what is missing.
PARTITION_URL_REMEDIATION = Remediation(
    Bucket.INSTRUCT,
    "partition",
    "partition:glob is the bucket URL of the partition files. A repair never overwrites another "
    "URL, so delete one that clients cannot list. Then set PORTOLAN_REMOTE and run "
    "`portolan check --fix`, or run `portolan push`, which writes it to the published copy.",
)
SELF_REFERENCE_REMEDIATION = _instruct(
    "Omit file:size and file:checksum on this self-referencing asset."
)


def remediation_of(finding: Any) -> Remediation:
    """How one finding is remediated: its rule's row, except an INFO is never AUTO."""
    pointer = getattr(finding, "json_pointer", None) or ""
    hint = getattr(finding, "fix_hint", None) or ""
    rule_id = finding.rule_id
    if finding.rule_id == "PTL-PRT-002" or (
        finding.rule_id == "PTL-PRT-001" and pointer == "/partition:glob"
    ):
        return PARTITION_URL_REMEDIATION
    if rule_id == "PTL-AST-001" and pointer.endswith("/href"):
        return _instruct("Set the asset href to the file it refers to.")
    if rule_id == "PTL-LNK-006" and pointer.startswith(("/assets/", "/item_assets/")):
        return _instruct("Correct the href to a valid IRI reference.")
    if rule_id == "PTL-LNK-006" and hint.startswith("percent-encode "):
        # The syntax finding does not name the relation, so keep conditional structural repair.
        return Remediation(
            Bucket.INSTRUCT,
            None if finding.severity is Severity.INFO else "links",
            "Correct the href to a valid IRI reference. `portolan check --fix` can rebuild "
            "structural links; edit other links directly.",
        )
    if rule_id == "PTL-LIV-002" and getattr(finding, "expected", None) is not None:
        return _instruct("Regenerate file:size so it matches the hosted bytes.")
    # Real Rashid diagnostics pin this removal hint under both default and overridden severities.
    if rule_id == "PTL-AST-003" and hint.startswith("remove "):
        return SELF_REFERENCE_REMEDIATION
    remediation = remediation_for(rule_id)
    if remediation.bucket is Bucket.AUTO and finding.severity is Severity.INFO:
        return Remediation(Bucket.INSTRUCT, None, remediation.requirement)
    return remediation


def paired_checksum_keys(
    identities: Iterable[tuple[str, str | None, str | None]],
) -> set[tuple[str | None, str | None]]:
    """AST-003 and AST-004 at the same checksum pointer identify a self-reference."""
    omissions: set[tuple[str | None, str | None]] = set()
    malformed: set[tuple[str | None, str | None]] = set()
    for rule_id, path, pointer in identities:
        if not (pointer or "").endswith("/file:checksum"):
            continue
        if rule_id == "PTL-AST-003":
            omissions.add((path, pointer))
        elif rule_id == "PTL-AST-004":
            malformed.add((path, pointer))
    return omissions & malformed


def remediations_of(findings: Iterable[Any]) -> Iterator[tuple[Any, Remediation]]:
    """Resolve effective policies together when multiple findings concern one field."""
    items = list(findings)
    omissions = paired_checksum_keys(
        (f.rule_id, getattr(f, "path", None), getattr(f, "json_pointer", None)) for f in items
    )
    missing_hrefs = {
        (getattr(f, "path", None), pointer.rsplit("/", 1)[0])
        for f in items
        if f.rule_id == "PTL-AST-001"
        and (pointer := getattr(f, "json_pointer", None) or "").endswith("/href")
    }
    for finding in items:
        key = (getattr(finding, "path", None), getattr(finding, "json_pointer", None))
        parent, _, field = (key[1] or "").rpartition("/")
        if key in omissions and finding.rule_id == "PTL-AST-004":
            yield finding, _instruct("Omit file:checksum on this self-referencing asset.")
        elif key in omissions and finding.rule_id == "PTL-AST-003":
            yield finding, SELF_REFERENCE_REMEDIATION
        elif (
            finding.rule_id in {"PTL-AST-001", "PTL-AST-003", "PTL-AST-004"}
            and field in ("type", "roles", "file:size", "file:checksum")
            and (key[0], parent) in missing_hrefs
        ):
            yield (
                finding,
                _instruct(
                    "Set the asset href before running portolan check --fix to fill its metadata."
                ),
            )
        else:
            yield finding, remediation_of(finding)
