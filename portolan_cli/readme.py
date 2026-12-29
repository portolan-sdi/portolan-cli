"""README generation from STAC + metadata.yaml."""

from __future__ import annotations

import os
import posixpath
import re
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote

from portolan_core.agents_md import markdown_link_gap
from portolan_core.bbox import to_2d_bbox
from portolan_core.collection_facts import (
    AssetFile,
    Site,
    asset_files,
    data_files,
    extent_bbox,
    format_size,
    load_collection_stac,
    quick_start_lines,
    quick_start_window,
    schema_lines,
    spatial_lines,
)
from portolan_core.config import load_merged_metadata
from portolan_core.constants import ROLE_COLLECTION_MIRROR
from portolan_core.errors import ConfigInvalidStructureError
from portolan_core.extension_registry import field_map
from portolan_core.json_io import write_json_atomic
from portolan_core.markdown import ABSENT, is_url, summarize, table, table_cell, tidy
from portolan_core.markdown import link as markdown_link
from portolan_core.stac_links import (
    contained_link_target,
    contained_path,
    file_href,
    guide_stac_path,
    guide_walk_root,
    iter_links,
    iter_stac_objects,
    read_object,
    writable_document_target,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence

    from portolan_core.config import ConfigSource

_INTERVAL_LEN = 2
_MAX_CODE_LEN = 8
_MAX_DESCRIPTION_LEN = 200

# A collection with more items than this gets one Files row per item asset key.
MAX_ITEMS_LISTED = 20

NOT_STATED = "not stated"

# A junk-dominated keyword list is a machine dump and is suppressed.
TECHNICAL_KEYWORD_RATIO = 0.6  # >60% technical entries -> non-curated dump -> omit


def _metadata_override(metadata: dict[str, Any], field: str) -> str | None:
    """Return a non-blank human override for ``field`` from metadata.yaml."""
    value = metadata.get(field)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _resolve_title_description(
    stac: dict[str, Any],
    metadata: dict[str, Any],
) -> tuple[str, str]:
    """Resolve title/description with metadata.yaml override precedence."""
    # `or` chains so an explicit null in STAC falls through to the fallback, not "None".
    title = (
        _metadata_override(metadata, "title")
        or stac.get("title")
        or stac.get("id")
        or "Untitled Collection"
    )
    description = _metadata_override(metadata, "description") or stac.get("description") or ""
    return str(title), str(description)


def _add_title_section(
    sections: list[str],
    stac: dict[str, Any],
    metadata: dict[str, Any],
) -> None:
    """Add title and description, preferring metadata.yaml overrides."""
    title, description = _resolve_title_description(stac, metadata)
    sections.append(f"# {title}")
    sections.append("")

    if description:
        sections.append(description.strip())
        sections.append("")


def _add_spatial_section(sections: list[str], stac: dict[str, Any]) -> None:
    """Add the spatial coverage and the CRS facts."""
    _add_section(sections, "Spatial coverage", spatial_lines(stac))


def _add_section(sections: list[str], heading: str, lines: Sequence[str]) -> None:
    """Add a level-two section, unless it has no lines."""
    if lines:
        sections.extend([f"## {heading}", "", *lines, ""])


def _interval(stac: dict[str, Any]) -> tuple[str | None, str | None] | None:
    """The first temporal interval of a collection, or None when it has none."""
    extent = stac.get("extent")
    temporal = extent.get("temporal") if isinstance(extent, dict) else None
    intervals = temporal.get("interval") if isinstance(temporal, dict) else None
    first = intervals[0] if isinstance(intervals, list) and intervals else None
    if not isinstance(first, list) or len(first) < _INTERVAL_LEN:
        return None
    return first[0] or None, first[1] or None


def _temporal_lines(start: str | None, end: str | None) -> list[str]:
    """Both bounds. STAC gives an unknown end and an open one the same null."""
    return [f"- **Start**: {start or NOT_STATED}", f"- **End**: {end or NOT_STATED}"]


def _add_temporal_section(sections: list[str], stac: dict[str, Any]) -> None:
    """Add temporal coverage from STAC extent."""
    interval = _interval(stac)
    if interval is not None:
        _add_section(sections, "Temporal coverage", _temporal_lines(*interval))


def _add_schema_section(sections: list[str], stac: dict[str, Any]) -> None:
    """Add the columns of the table extension."""
    _add_section(sections, "Schema", schema_lines(stac))


# Statistic keys live inside a band's `statistics` object (STAC v1.1.0
# Statistics Object), not on the band itself.
_BAND_STAT_KEYS = frozenset({"minimum", "maximum", "mean", "stddev", "valid_percent"})

# The statistics of many files that combine exactly.
_BAND_RANGE: dict[str, Callable[[list[Any]], Any]] = {"minimum": min, "maximum": max}

# Bands table columns as (header, band key). A column with no values is dropped.
_BAND_COLUMNS: tuple[tuple[str, str], ...] = (
    ("Name", "name"),
    ("Common Name", "eo:common_name"),
    ("Data Type", "data_type"),
    ("Unit", "unit"),
    ("Nodata", "nodata"),
    ("Min", "minimum"),
    ("Max", "maximum"),
    ("Mean", "mean"),
    ("Std Dev", "stddev"),
    ("Valid %", "valid_percent"),
    ("Description", "description"),
)


def _band_field(band: dict[str, Any], key: str) -> Any:
    """Read one band field, reaching into ``statistics`` for statistic keys."""
    if key in _BAND_STAT_KEYS:
        statistics = band.get("statistics")
        return statistics.get(key) if isinstance(statistics, dict) else None
    if key == "eo:common_name":
        # STAC v1.1.0 renamed eo:bands' common_name; read both.
        return band.get("eo:common_name", band.get("common_name"))
    return band.get(key)


def _bands_of(asset: dict[str, Any]) -> list[dict[str, Any]]:
    """The band objects of one asset."""
    bands = asset.get("bands")
    return [band for band in bands if isinstance(band, dict)] if isinstance(bands, list) else []


def _merge_bands(per_file: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Describe the bands of many files: shared fields, and the range that covers all of them."""
    if len({len(bands) for bands in per_file}) != 1:
        return []
    merged = []
    for band in zip(*per_file, strict=True):
        fields: dict[str, Any] = {}
        for _, key in _BAND_COLUMNS:
            values = [_band_field(one, key) for one in band]
            if key not in _BAND_STAT_KEYS:
                # A nodata of NaN is not equal to itself, so compare the text too.
                same = all(value == values[0] or str(value) == str(values[0]) for value in values)
                fields[key] = values[0] if same else "varies"
            elif len(band) == 1:
                fields.setdefault("statistics", {})[key] = values[0]
            elif key in _BAND_RANGE and all(isinstance(value, int | float) for value in values):
                fields.setdefault("statistics", {})[key] = _BAND_RANGE[key](values)
        merged.append(fields)
    return merged


def _find_bands(stac: dict[str, Any], site: Site) -> tuple[list[dict[str, Any]], str | None]:
    """The bands of the collection, and the files they describe when other files differ."""
    files = asset_files(stac)
    banded = [f for f in data_files(stac, site) if _bands_of(f.asset)]
    banded = banded or [f for f in files if _bands_of(f.asset) and "thumbnail" not in f.roles]
    summaries = stac.get("summaries")
    declared: list[dict[str, Any]] = []
    for key in ("bands", "raster:bands", "eo:bands"):
        declared = declared or _bands_of(
            {"bands": summaries.get(key) if isinstance(summaries, dict) else None}
        )
    if not banded:
        return declared, None
    first = banded[0]
    if first.item is not None and len(banded) > 1 and any(b.get("statistics") for b in declared):
        return declared, None
    peers = [f for f in files if (f.item is None, f.kind) == (first.item is None, first.kind)]
    count = 1 if first.item is None else len(stac.get("items", []))
    if len(peers) < count and len({id(f.item) for f in banded}) == len(banded) == count:
        # Each item has one raster, under a key of its own.
        peers = banded
    bands = _merge_bands([_bands_of(file.asset) for file in peers])
    if len(peers) < count:
        bands = [{**band, "statistics": None} for band in bands]
    if not bands:
        return declared, None
    # A file without bands counts too.
    rasters = {f.href for f in data_files(stac, site) if f.family == first.family}
    others = rasters - {file.href for file in peers}
    shown = peers[0].path if len(peers) == 1 else _href_pattern(peers)
    return bands, shown if others else None


def _add_bands_section(sections: list[str], stac: dict[str, Any], site: Site) -> None:
    """Add the bands table of the collection."""
    bands, described = _find_bands(stac, site)
    columns = [
        (header, key)
        for header, key in _BAND_COLUMNS
        if any(_band_field(band, key) is not None for band in bands)
    ]
    rows = [
        [str(index), *(table_cell(_band_field(band, key)) for _, key in columns)]
        for index, band in enumerate(bands, start=1)
    ]
    if rows:
        note = f"This table describes `{described}`. The collection has other data files too."
        lines = [note, ""] if described else []
        lines += table(["Band", *(name for name, _ in columns)], rows)
        _add_section(sections, "Bands", lines)


# ---- Files ----

# The Files table lists the purposes in this order, and any other role after them.
_ROLE_ORDER = ("data", "visual", "style", "legend", "thumbnail", "metadata", ROLE_COLLECTION_MIRROR)
_FILE_HEADERS = ("File", "Role", "Format", "Size", "Checksum prefix")
_CHECKSUM_PREFIX_LEN = 12
_FORMAT_NAMES = {"parquet": "Parquet", "cog": "COG"}


def _role_rank(files: Sequence[AssetFile]) -> int:
    """The position of the first known role of a file or of a group of files."""
    roles = {role for file in files for role in file.roles}
    ranks = [rank for rank, role in enumerate(_ROLE_ORDER) if role in roles]
    return min(ranks, default=len(_ROLE_ORDER))


def _format_name(file: AssetFile) -> str:
    """The name of the file format, for a reader."""
    media = str(file.asset.get("type") or "")
    suffix = file.suffix
    if file.family == "cog" and "cloud-optimized" not in media:
        return "GeoTIFF"
    name = _FORMAT_NAMES.get(file.family or "") or field_map("display_name").get(suffix)
    return name or suffix.removeprefix(".").upper() or media or ABSENT


def _joined(values: Iterable[str]) -> str:
    """Join the distinct values in order, or show that there is none."""
    return ", ".join(dict.fromkeys(values)) or ABSENT


def _is_guide_reference(file: AssetFile) -> bool:
    return not is_url(file.href) and PurePosixPath(file.path).name == README_FILENAME


def _file_row(file: AssetFile, site: Site) -> list[str]:
    """One row for one file."""
    checksum = str(file.asset.get("file:checksum") or "")
    prefix = f"{checksum[:_CHECKSUM_PREFIX_LEN]}..." if checksum else "not recorded"
    size = ABSENT if file.size is None else format_size(file.size)
    if _is_guide_reference(file):
        # Guide bytes can depend on one another, so refer to their recorded fields.
        size = prefix = (
            markdown_link("in STAC", site.data_href(file.document))
            if file.document is not None
            else "in STAC"
        )
    elif checksum and file.document is not None:
        prefix = markdown_link(prefix, site.data_href(file.document))
    # No file has the name of a pattern, so a pattern gets no link.
    shown = (
        f"`{file.path}`"
        if "*" in file.path
        else markdown_link(file.path, site.data_href(file.href))
    )
    return [
        table_cell(shown),
        table_cell(_joined(file.roles)),
        table_cell(_format_name(file)),
        size,
        prefix,
    ]


def _href_pattern(files: Sequence[AssetFile]) -> str:
    """The path that all files of a group share, with ``{item}`` for the item ID."""
    patterns = {file.pattern for file in files}
    if len(patterns) == 1:
        return patterns.pop()
    # Cut the shared end at a separator, so it starts at a directory or a file suffix.
    backwards = os.path.commonprefix([pattern[::-1] for pattern in patterns])[::-1]
    cut = re.search(r"[/._-]", backwards)
    return f"*{backwards[cut.start() :]}" if cut else "*"


def _group_row(kind: str, files: list[AssetFile], index: str, *, guide: bool) -> list[str]:
    """One row for the files that the items hold under one asset key."""
    keys = f"asset `{kind}`" if kind else "each under its own asset key"
    sizes = [file.size for file in files if file.size is not None]
    size = f"{format_size(sum(sizes))} total" if sizes else ABSENT
    if sizes and len(sizes) < len(files):
        size += f" ({len(files) - len(sizes):,} without a size)"
    missing = sum(not file.asset.get("file:checksum") for file in files)
    checksum = f"in {index}"
    if missing:
        checksum = "not recorded" if missing == len(files) else f"{checksum}, {missing:,} missing"
    if guide:
        size = checksum = f"in {index}"
    return [
        table_cell(f"`{_href_pattern(files)}` ({len(files):,} files, {keys})"),
        table_cell(_joined(role for file in files for role in file.roles)),
        table_cell(_joined(_format_name(file) for file in files)),
        size,
        checksum,
    ]


def _file_rows(files: list[AssetFile], site: Site, index: str, *, grouped: bool) -> list[list[str]]:
    """The rows for ``files``, by purpose. ``grouped`` joins the item files of one kind."""
    kinds = Counter(
        (file.kind, file.family, _is_guide_reference(file))
        for file in files
        if file.item is not None
    )
    # Too many one-off keys would give a row per item, so they share one row per format.
    crowded = list(kinds.values()).count(1) > MAX_ITEMS_LISTED
    groups: dict[tuple[str | None, str | None, bool], list[AssetFile]] = {}
    for file in files:
        guide = _is_guide_reference(file)
        group: tuple[str | None, str | None, bool] = (None, file.href, guide)
        if grouped and file.item is not None:
            kind = (file.kind, file.family, guide)
            alone = crowded and kinds[kind] == 1
            group = ("", _format_name(file), guide) if alone else kind
        groups.setdefault(group, []).append(file)
    ordered = sorted(groups.items(), key=lambda pair: _role_rank(pair[1]))
    return [
        _file_row(members[0], site)
        if kind is None
        else _group_row(kind, members, index, guide=guide)
        for (kind, _, guide), members in ordered
    ]


def _add_files_section(sections: list[str], stac: dict[str, Any], site: Site) -> None:
    """Add the published files, then the files on other hosts that STAC names."""
    files = asset_files(stac)
    mirror = next((f for f in files if ROLE_COLLECTION_MIRROR in f.roles), None)
    index = (
        "each item" if mirror is None else markdown_link(mirror.path, site.data_href(mirror.href))
    )
    grouped = len(stac.get("items", [])) > MAX_ITEMS_LISTED
    published = [file for file in files if not site.is_upstream(file.href)]
    upstream = [file for file in files if site.is_upstream(file.href)]
    lines: list[str] = []
    if published:
        lines += table(_FILE_HEADERS, _file_rows(published, site, index, grouped=grouped))
        if grouped and mirror is not None:
            lines += ["", f"{index} lists each item file."]
    if upstream:
        lines += [""] if lines else []
        note = "STAC gives these files a URL that is not below this catalog's published URL."
        lines += ["### Files at other URLs", "", note, ""]
        lines += table(_FILE_HEADERS, _file_rows(upstream, site, index, grouped=grouped))
    if lines and grouped and mirror is None:
        collection = markdown_link("collection.json", site.data_href("collection.json"))
        lines += ["", f"The links in {collection} lead to each item, which lists its files."]
    _add_section(sections, "Files", lines)


def _add_stac_links_section(sections: list[str], stac: dict[str, Any]) -> None:
    """Add STAC metadata links."""
    lines = [
        f"- **{entry['rel']}**: `{entry.get('href', '')}`"
        for entry in stac.get("links", [])
        if isinstance(entry, dict)
        and entry.get("rel") in ("self", "root", "parent", "collection", "items")
    ]
    _add_section(sections, "STAC metadata", lines)


def _add_source_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add source URL from metadata."""
    source_url = metadata.get("source_url")
    if not source_url or not str(source_url).strip():
        return

    _add_section(sections, "Source", [markdown_link(source_url, str(source_url).strip())])


def _add_processing_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add processing notes from metadata."""
    notes = metadata.get("processing_notes")
    if not notes or not str(notes).strip():
        return

    _add_section(sections, "Processing notes", [tidy(notes)])


def _add_authors_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add authors section with ORCID links."""
    authors = metadata.get("authors")
    if not authors or not isinstance(authors, list) or len(authors) == 0:
        return

    sections.append("## Authors")
    sections.append("")

    for author in authors:
        if not isinstance(author, dict):
            continue

        name = author.get("name", "")
        orcid = author.get("orcid")
        affiliation = author.get("affiliation")

        # Build author line
        author_text = f"[{name}](https://orcid.org/{orcid})" if orcid else name

        if affiliation:
            author_text = f"{author_text} ({affiliation})"

        sections.append(f"- {author_text}")

    sections.append("")


def _copy_updated_on(stac: dict[str, Any]) -> str | None:
    """The ``updated`` day of a collection with an upstream link."""
    links = stac.get("links")
    has_source = any(
        isinstance(entry, dict) and entry.get("rel") == "via"
        for entry in (links if isinstance(links, list) else [])
    )
    updated = stac.get("updated")
    return updated[:10] if has_source and isinstance(updated, str) and updated else None


def _add_version_section(
    sections: list[str], metadata: dict[str, Any], copy_updated: str | None = None
) -> None:
    """Add the version of the source and, as a separate fact, the date of this catalog's copy."""
    version = metadata.get("upstream_version")
    version_url = metadata.get("upstream_version_url")
    lines = []
    if version:
        shown = markdown_link(version, str(version_url)) if version_url else version
        lines.append(f"**Upstream Version**: {shown}")
    if copy_updated:
        lines += [""] if lines else []
        lines.append(f"**Last updated in this catalog**: {copy_updated}")
    _add_section(sections, "Version", lines)


def _is_meaningful_keyword(keyword: str) -> bool:
    """Return True if a keyword is a meaningful discovery term, not a slug."""
    text = keyword.strip()
    if not text:
        return False
    # snake_case slugs and WFS layer ids.
    if "_" in text:
        return False
    # field:value summary entries (orden:30) and namespace prefixes (ns:Name).
    if ":" in text:
        return False
    # Short alphanumeric codes (FACC: AP010, DB120, BH020, CA010).
    return not (
        len(text) <= _MAX_CODE_LEN and re.fullmatch(r"[A-Za-z]{1,3}\d{1,4}[A-Za-z0-9]*", text)
    )


def _add_keywords_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add curated keywords as shield.io badges."""
    keywords = metadata.get("keywords")
    if not keywords or not isinstance(keywords, list):
        return
    kws = [str(k).strip() for k in keywords if str(k).strip()]
    if not kws:
        return

    meaningful = [k for k in kws if _is_meaningful_keyword(k)]
    if not meaningful:
        return

    # The junk proportion, not the length, tells a curated list from a machine dump.
    technical_ratio = (len(kws) - len(meaningful)) / len(kws)
    if technical_ratio > TECHNICAL_KEYWORD_RATIO:
        return

    badges = []
    for keyword_str in meaningful:
        # Shields.io needs spaces as underscores, hyphens doubled, other specials URL-encoded.
        safe_keyword = keyword_str.replace("-", "--")
        # Then URL-encode the rest (safe='' encodes everything except alphanumerics)
        safe_keyword = quote(safe_keyword, safe="")
        # Replace %20 (encoded space) with underscore for better readability
        safe_keyword = safe_keyword.replace("%20", "_")
        badge = f"![{keyword_str}](https://img.shields.io/badge/{safe_keyword}-blue)"
        badges.append(badge)

    sections.append(" ".join(badges))
    sections.append("")


def _add_attribution_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add attribution from metadata."""
    attribution = metadata.get("attribution")
    if not attribution or not str(attribution).strip():
        return

    sections.append("## Attribution")
    sections.append("")
    sections.append(str(attribution))
    sections.append("")


def _add_citation_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add citation and DOI from metadata."""
    # Accept a single citation or a citations list.
    citations: list[str] = []
    if metadata.get("citation"):
        citations.append(str(metadata["citation"]))
    citations.extend(metadata.get("citations", []))

    doi = metadata.get("doi")
    related_dois = metadata.get("related_dois", [])

    if not citations and not doi and not related_dois:
        return

    sections.append("## Citation")
    sections.append("")

    for citation in citations:
        sections.append(str(citation))
        sections.append("")

    if doi:
        sections.append(f"**DOI**: [{doi}](https://doi.org/{doi})")
        sections.append("")

    if related_dois:
        sections.append("**Related DOIs**:")
        sections.extend(f"- [{rdoi}](https://doi.org/{rdoi})" for rdoi in related_dois)
        sections.append("")


def _add_license_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add license from metadata."""
    license_id = metadata.get("license")
    if not license_id:
        return

    license_url = metadata.get("license_url")
    sections.append("## License")
    sections.append("")
    if license_url:
        sections.append(f"[{license_id}]({license_url})")
    else:
        sections.append(str(license_id))
    sections.append("")


def _add_contact_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add contact from metadata."""
    contact = metadata.get("contact", {})
    if not isinstance(contact, dict):
        return

    name = contact.get("name")
    email = contact.get("email")
    if not name and not email:
        return

    sections.append("## Contact")
    sections.append("")
    if name and email:
        sections.append(f"{name} <{email}>")
    elif name:
        sections.append(str(name))
    elif email:
        sections.append(str(email))
    sections.append("")


def _add_known_issues_section(sections: list[str], metadata: dict[str, Any]) -> None:
    """Add known issues from metadata."""
    known_issues = metadata.get("known_issues")
    if not known_issues:
        return

    _add_section(sections, "Known issues", [tidy(known_issues)])


def _add_footer_section(sections: list[str]) -> None:
    """Add Portolan attribution footer."""
    sections.append("---")
    sections.append("")
    sections.append(
        "*Generated by [Portolan](https://github.com/portolan-sdi/portolan-cli) "
        "from STAC metadata and .portolan/metadata.yaml*"
    )
    sections.append("")


def generate_readme(
    stac: dict[str, Any],
    metadata: dict[str, Any],
    *,
    site: Site | None = None,
    children: Sequence[Child] = (),
) -> str:
    """Generate README markdown from STAC and metadata.yaml."""
    sections: list[str] = []
    site = site or Site()

    # STAC-sourced sections
    _add_title_section(sections, stac, metadata)
    _add_keywords_section(sections, metadata)  # Visual badges after title
    _add_spatial_section(sections, stac)
    _add_temporal_section(sections, stac)
    _add_schema_section(sections, stac)
    _add_bands_section(sections, stac, site)
    _add_children_sections(sections, children)
    _add_files_section(sections, stac, site)
    _add_section(
        sections, "Quick start", quick_start_lines(stac, site, quick_start_window(metadata))
    )
    _add_stac_links_section(sections, stac)

    # Metadata-sourced sections (human enrichment)
    _add_source_section(sections, metadata)
    _add_processing_section(sections, metadata)
    _add_version_section(sections, metadata, _copy_updated_on(stac))
    _add_authors_section(sections, metadata)
    _add_citation_section(sections, metadata)
    _add_attribution_section(sections, metadata)
    _add_license_section(sections, metadata)
    _add_contact_section(sections, metadata)
    _add_known_issues_section(sections, metadata)

    # Footer
    _add_footer_section(sections)

    return "\n".join(sections)


def check_readme_freshness(
    readme_path: Path,
    stac: dict[str, Any],
    metadata: dict[str, Any],
) -> bool:
    """Check if a README file is up-to-date."""
    if not readme_path.exists():
        return False

    expected = generate_readme(stac=stac, metadata=metadata)
    actual = readme_path.read_text(encoding="utf-8")

    return expected == actual


def generate_readme_for_collection(
    collection_path: Path,
    catalog_root: Path,
    *,
    state: ConfigSource | None = None,
    contain_links: bool = False,
) -> str:
    """Generate README for a collection by loading STAC and metadata from disk.

    With ``contain_links``, every file read must remain within the catalog.
    """
    boundary = catalog_root if contain_links else None
    stac = load_collection_stac(collection_path, catalog_root=catalog_root, boundary=boundary)

    # Load merged metadata from hierarchy
    metadata = load_merged_metadata(collection_path, catalog_root, state=state, boundary=boundary)

    site = Site.of(catalog_root, collection_path, state, boundary=boundary)
    children = _child_objects(
        collection_path, stac, catalog_root, site, state, contain_links=contain_links
    )
    return generate_readme(stac=stac, metadata=metadata, site=site, children=children)


@dataclass(frozen=True)
class Child:
    """A catalog or a collection that a ``child`` link names."""

    is_collection: bool
    title: str
    description: str
    license: str | None
    href: str


def _child_links(
    data: dict[str, Any], directory: Path, catalog_root: Path, *, contain_links: bool
) -> Iterator[tuple[dict[str, Any], str, Path]]:
    """Follow child links within the repair boundary, retaining external URL references."""
    for entry, href, path in iter_links(data, directory, ("child",)):
        if is_url(href):
            yield entry, href, path
            continue
        target = contained_link_target(catalog_root, directory, href, logical=True)
        if target is None and not contain_links:
            target = contained_link_target(
                Path(path.absolute().anchor), directory, href, logical=True
            )
        if target is None:
            continue
        # A contained external alias needs its published location for navigation.
        navigation = target
        logical = Path(posixpath.normpath(target.absolute().as_posix()))
        logical_root = Path(posixpath.normpath(catalog_root.absolute().as_posix()))
        if not logical.is_relative_to(logical_root):
            physical = contained_path(catalog_root, target)
            if physical is not None:
                navigation = catalog_root / physical.relative_to(catalog_root.resolve())
        try:
            relative = Path(os.path.relpath(navigation, directory)).as_posix()
        except ValueError:
            relative = navigation.as_posix()
        yield entry, file_href(relative), target


def _child_objects(
    directory: Path,
    data: dict[str, Any],
    catalog_root: Path,
    site: Site,
    state: ConfigSource | None,
    *,
    contain_links: bool = False,
) -> list[Child]:
    """The children that ``data`` links, by title, each with a link to its own README."""
    children: dict[str, Child] = {}
    boundary = catalog_root if contain_links else None
    for entry, href, path in _child_links(
        data, directory, catalog_root, contain_links=contain_links
    ):
        if is_url(href):
            stac, metadata, target = {}, {}, href
        else:
            stac = read_object(path, boundary=boundary) or {}
            # A malformed metadata.yaml must not abort the parent README; fall back to STAC.
            try:
                metadata = load_merged_metadata(
                    path.parent, catalog_root, state=state, boundary=boundary
                )
            except (ConfigInvalidStructureError, OSError):
                metadata = {}
            readme = posixpath.join(posixpath.dirname(href), README_FILENAME)
            target = site.page_href(posixpath.normpath(readme))
        named = {**stac, "title": stac.get("title") or entry.get("title")}
        named["id"] = stac.get("id") or unquote(PurePosixPath(href).parent.name)
        title, description = _resolve_title_description(named, metadata)
        license_id = stac.get("license")
        children.setdefault(
            target,
            Child(
                is_collection=path.name != "catalog.json",
                title=title,
                description=summarize(description, _MAX_DESCRIPTION_LEN),
                license=license_id if isinstance(license_id, str) else None,
                href=target,
            ),
        )
    return sorted(children.values(), key=lambda child: (child.title.casefold(), child.href))


def _descendant_collections(
    stac_json: Path, active: frozenset[Path], catalog_root: Path, boundary: Path | None
) -> Iterator[dict[str, Any]]:
    """Yield each collection below a catalog, along its ``child`` links."""
    key = stac_json.resolve() if boundary is None else contained_path(boundary, stac_json)
    if key is None or key in active:
        return
    data = read_object(stac_json, boundary=boundary) or {}
    if data.get("type") == "Collection":
        yield data
        return
    for _, href, path in _child_links(
        data, stac_json.parent, catalog_root, contain_links=boundary is not None
    ):
        if not is_url(href):
            yield from _descendant_collections(path, active | {key}, catalog_root, boundary)


def aggregate_catalog_extent(
    catalog_path: Path, *, boundary: Path | None = None, catalog_root: Path | None = None
) -> dict[str, Any]:
    """The bbox and the stated dates that cover every collection the catalog links."""
    from portolan_core.bbox import compute_bbox_union

    collections = list(
        _descendant_collections(
            catalog_path / "catalog.json",
            frozenset(),
            boundary or catalog_root or catalog_path,
            boundary,
        )
    )
    bboxes = [bbox for data in collections if (bbox := extent_bbox(data)) is not None]
    intervals = [interval for data in collections if (interval := _interval(data)) is not None]
    # One child with a single stated bound leaves the other bound of the catalog unknown.
    dated = [(start, end) for start, end in intervals if start or end]
    starts, ends = [start or "" for start, _ in dated], [end or "" for _, end in dated]
    return {
        "bbox": compute_bbox_union(bboxes).bbox if bboxes else None,
        "temporal_start": min(starts) if all(starts) and starts else None,
        "temporal_end": max(ends) if all(ends) and ends else None,
    }


# Catalogs with >= this many collections use <details> tags.
COLLAPSIBLE_COLLECTIONS_THRESHOLD = 10


def _add_children_sections(sections: list[str], children: Sequence[Child]) -> None:
    """Add one list of the linked catalogs and one of the linked collections."""
    for heading, wanted in (("Catalogs", False), ("Collections", True)):
        listed = [child for child in children if child.is_collection is wanted]
        lines: list[str] = []
        for child in listed:
            lines += [f"### {markdown_link(child.title, child.href)}", ""]
            lines += [child.description, ""] if child.description else []
            lines += [f"License: {child.license}", ""] if child.license else []
        if len(listed) >= COLLAPSIBLE_COLLECTIONS_THRESHOLD:
            summary = f"📁 {len(listed)} {heading.lower()} (click to expand)"
            lines = ["<details>", f"<summary>{summary}</summary>", "", *lines, "</details>", ""]
        _add_section(sections, heading, lines[:-1])


def _add_aggregated_extent_section(
    sections: list[str],
    aggregation: dict[str, Any],
) -> None:
    """Add aggregated spatial/temporal extent section for catalog README."""
    bbox = aggregation["bbox"]
    start, end = aggregation["temporal_start"], aggregation["temporal_end"]
    lines: list[str] = []
    if bbox:
        # Reduce to 2D so east/north come from the right indices.
        west, south, east, north = to_2d_bbox(bbox)
        box = f"West: {west:.4f}, South: {south:.4f}, East: {east:.4f}, North: {north:.4f}"
        lines += ["**Spatial extent**", "", f"- {box}", ""]
    if start or end:
        dates = _temporal_lines(start and start[:10], end and end[:10])
        lines += ["**Temporal extent**", "", *dates, ""]
    _add_section(sections, "Coverage", lines[:-1])


def generate_catalog_readme(
    catalog_path: Path,
    *,
    catalog_root: Path | None = None,
    state: ConfigSource | None = None,
    contain_links: bool = False,
) -> str:
    """Generate README for a catalog with aggregated collection info.

    With ``contain_links``, every file read must remain within the catalog.
    """
    sections: list[str] = []
    root = catalog_root or catalog_path
    boundary = root if contain_links else None

    # Load catalog.json
    catalog_json = catalog_path / "catalog.json"
    catalog = read_object(catalog_json, boundary=boundary) or {}

    # Load merged metadata
    metadata = load_merged_metadata(catalog_path, catalog_path, state=state, boundary=boundary)

    # Title and description
    title = (
        _metadata_override(metadata, "title")
        or catalog.get("title")
        or catalog.get("id", "Data Catalog")
    )
    description = _metadata_override(metadata, "description") or catalog.get("description", "")

    sections.append(f"# {title}")
    sections.append("")

    # Keywords right after title
    _add_keywords_section(sections, metadata)

    if description:
        sections.append(description)
        sections.append("")

    # Aggregate from collections
    aggregation = aggregate_catalog_extent(catalog_path, boundary=boundary, catalog_root=root)

    # Child catalogs and collections
    children = _child_objects(
        catalog_path,
        catalog,
        root,
        Site.of(root, catalog_path, state, boundary=boundary),
        state,
        contain_links=contain_links,
    )
    _add_children_sections(sections, children)

    # Aggregated extent
    _add_aggregated_extent_section(sections, aggregation)

    # Metadata sections (from catalog-level metadata.yaml)
    _add_source_section(sections, metadata)
    _add_processing_section(sections, metadata)
    _add_version_section(sections, metadata)
    _add_authors_section(sections, metadata)
    _add_citation_section(sections, metadata)
    _add_attribution_section(sections, metadata)
    _add_license_section(sections, metadata)
    _add_contact_section(sections, metadata)

    # Footer
    _add_footer_section(sections)

    return "\n".join(sections)


#: Canonical filename for the human-readable documentation file.
README_FILENAME = "README.md"

#: STAC link relation that references the human-readable README.
README_LINK_REL = "describedby"

#: Media type the README link MUST declare.
README_MEDIA_TYPE = "text/markdown"

#: Relative href used when README.md sits next to the STAC JSON.
README_LINK_HREF = "./README.md"

#: Human-readable title for the README link.
README_LINK_TITLE = "Human-readable documentation"


def _build_readme_link() -> dict[str, str]:
    """Build a well-formed ``rel="describedby"`` link pointing at README.md."""
    return {
        "rel": README_LINK_REL,
        "href": README_LINK_HREF,
        "type": README_MEDIA_TYPE,
        "title": README_LINK_TITLE,
    }


def _href_targets_readme(directory: Path, href: str) -> bool:
    """True when ``href`` (relative to ``directory``) points at the sibling README."""
    if not href:
        return False
    try:
        resolved = (directory / href).resolve()
    except (OSError, ValueError):
        return PurePosixPath(href).name == README_FILENAME
    return resolved == (directory / README_FILENAME).resolve()


def _ensure_readme_link(directory: Path, data: dict[str, Any]) -> bool:
    """Insert or normalize the README's ``rel="describedby"`` link. True when changed."""
    links = data.get("links")
    if not isinstance(links, list):
        return False
    expected = _build_readme_link()
    for link in links:
        if not isinstance(link, dict) or link.get("rel") != README_LINK_REL:
            continue
        if not _href_targets_readme(directory, str(link.get("href") or "")):
            continue
        if all(link.get(key) == value for key, value in expected.items()):
            return False
        link.update(expected)
        return True
    links.append(expected)
    return True


def readme_link_gap(root: Path, stac_path: Path, data: dict[str, Any]) -> bool:
    """True when ``data``'s README link does not satisfy rashid PTL-FIL-003."""
    return markdown_link_gap(root, stac_path, data, rel=README_LINK_REL, target=README_FILENAME)


def write_readme(readme_path: Path, content: str, *, catalog_root: Path | None = None) -> None:
    """Write a README and re-stamp the collection that holds it."""
    from portolan_cli.stac_parquet import restamp_collection_assets

    collection_json = readme_path.parent / "collection.json"
    read_object(collection_json, strict=True)
    root = guide_walk_root(collection_json, catalog_root)
    readme_path.write_text(content, encoding="utf-8", newline="\n")
    restamp_collection_assets(readme_path.parent, only={readme_path}, guide_root=root)


def ensure_readmes(catalog_root: Path, *, state: ConfigSource | None = None) -> bool:
    """Scaffold README.md and its ``describedby`` link across a catalog tree."""
    from portolan_cli.stac_parquet import _restamp_collection_assets

    changed_any = False
    created: set[Path] = set()
    collections = []
    for stac_file, data in iter_stac_objects(catalog_root):
        directory = stac_file.parent
        readme_path = directory / README_FILENAME
        if contained_path(catalog_root, readme_path) is None:
            continue
        target = writable_document_target(catalog_root, stac_file)
        if stac_file.name == "collection.json":
            collections.append(directory)
        if not readme_path.exists():
            guide_file = guide_stac_path(directory)
            if guide_file is None or (
                guide_file != stac_file and read_object(guide_file, boundary=catalog_root) is None
            ):
                continue
            content = (
                generate_readme_for_collection(
                    directory, catalog_root, state=state, contain_links=True
                )
                if guide_file.name == "collection.json"
                else generate_catalog_readme(
                    directory, catalog_root=catalog_root, state=state, contain_links=True
                )
            )
            readme_path.write_text(content, encoding="utf-8", newline="\n")
            created.add(readme_path)
            changed_any = True

        if target is not None and _ensure_readme_link(directory, data):
            write_json_atomic(target, data)
            changed_any = True

    if created:
        selection = {path.resolve() for path in created}
        for directory in collections:
            _restamp_collection_assets(directory, only=selection, guide_root=catalog_root)
    return changed_any


def resolve_catalog_dir(catalog_root: Path, path: str | None, *, must_exist: bool) -> Path:
    """Resolve the PATH argument of a catalog walk to a directory below the root."""
    from portolan_cli.input_hardening import validate_safe_path

    if not path:
        return catalog_root
    validate_safe_path(Path(path), catalog_root)
    target = catalog_root / path
    if must_exist and not target.exists():
        from portolan_core.errors import PathNotFoundError

        raise PathNotFoundError(f"Path '{path}' does not exist in catalog.")
    if must_exist and not target.is_dir():
        raise NotADirectoryError(f"Path '{path}' is not a directory.")
    return target


class UnsupportedOptionError(ValueError):
    """An option does not apply to the mode the run is in.

    It is not a ``PortolanError`` for the reason that :class:`portolan_core.errors.PathNotFoundError` gives.
    """


@dataclass(frozen=True)
class ReadmeRunResult:
    """The READMEs a ``readme`` run wrote or checked, as catalog-relative paths."""

    recursive: bool
    check: bool
    fresh: list[str] = field(default_factory=list)
    stale: list[str] = field(default_factory=list)
    content: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return the envelope ``data`` of ``readme``."""
        if self.recursive and self.check:
            return {
                "fresh": not self.stale,
                "checked": self.fresh + self.stale,
                "stale": self.stale,
            }
        if self.recursive:
            return {"generated": self.fresh, "count": len(self.fresh)}
        path = (self.fresh + self.stale)[0]
        if self.check:
            return {"fresh": not self.stale, "path": path}
        return {"path": path, "generated": self.content is None}


def _readme_for_dir(directory: Path, catalog_root: Path, say: Callable[[str], None]) -> str:
    """Generate the README text of one catalog or collection directory."""
    rel = "" if directory == catalog_root else f"{directory.relative_to(catalog_root)}/"
    stac_file = guide_stac_path(directory)
    if stac_file is not None:
        say(f"Reading {stac_file.name} from {rel or 'catalog root'}")
    if (directory / ".portolan" / "metadata.yaml").exists():
        say(f"Reading metadata.yaml from {rel}.portolan/")
    if stac_file is not None and stac_file.name == "catalog.json":
        return generate_catalog_readme(directory, catalog_root=catalog_root)
    return generate_readme_for_collection(directory, catalog_root)


def _settle_readme(readme_path: Path, content: str, catalog_root: Path, *, check: bool) -> bool:
    """Write the README, or in check mode compare it. True when it is fresh."""
    if check:
        return readme_path.exists() and readme_path.read_text(encoding="utf-8") == content
    write_readme(readme_path, content, catalog_root=catalog_root)
    return True


def _start_then_subtree(base_dir: Path) -> Iterator[Path]:
    """Yield ``base_dir``, then list and yield everything below it."""
    yield base_dir
    yield from sorted(base_dir.rglob("*"))


def _readme_walk(
    catalog_root: Path, base_dir: Path, *, check: bool, say: Callable[[str], None]
) -> ReadmeRunResult:
    """Write or check the README of each catalog and collection at and below ``base_dir``."""
    result = ReadmeRunResult(recursive=True, check=check)
    for stac_file in _readme_documents(catalog_root, base_dir):
        directory = stac_file.parent
        rel_dir = directory.relative_to(catalog_root)
        if stac_file.name == "collection.json":
            say(f"Processing collection: {rel_dir}/")
        else:
            say(
                "Processing catalog root"
                if directory == catalog_root
                else f"Processing subcatalog: {rel_dir}/"
            )
        readme_path = directory / README_FILENAME
        content = _readme_for_dir(directory, catalog_root, say)
        fresh = _settle_readme(readme_path, content, catalog_root, check=check)
        (result.fresh if fresh else result.stale).append(str(readme_path.relative_to(catalog_root)))
    # The root README comes first.
    for paths in (result.fresh, result.stale):
        if README_FILENAME in paths:
            paths.remove(README_FILENAME)
            paths.insert(0, README_FILENAME)
    return result


def _readme_documents(catalog_root: Path, base_dir: Path) -> list[Path]:
    """Preflight collections before writing guides and omit unreadable descendant organizers."""
    documents = []
    for directory in _start_then_subtree(base_dir):
        if not directory.is_dir():
            continue
        rel_dir = directory.relative_to(catalog_root)
        if directory != base_dir and any(part.startswith(".") for part in rel_dir.parts):
            continue
        stac_file = guide_stac_path(directory)
        if stac_file is None:
            continue
        is_collection = stac_file.name == "collection.json"
        if (directory == base_dir and not is_collection) or read_object(
            stac_file, strict=is_collection
        ) is not None:
            documents.append(stac_file)
    return documents


def generate_readmes(
    catalog_root: Path,
    path: str | None = None,
    *,
    check: bool = False,
    stdout: bool = False,
    recursive: bool = True,
    on_progress: Callable[[str], None] | None = None,
) -> ReadmeRunResult:
    """Generate the README of each catalog and collection from STAC and metadata.yaml."""
    say = on_progress or (lambda _message: None)
    if recursive and stdout:
        raise UnsupportedOptionError("--stdout is not supported in recursive mode")
    base_dir = resolve_catalog_dir(catalog_root, path, must_exist=recursive)
    if recursive:
        return _readme_walk(catalog_root, base_dir, check=check, say=say)

    content = _readme_for_dir(base_dir, catalog_root, say)
    say("Generating README.md")
    readme_path = base_dir / README_FILENAME
    rel_path = [str(readme_path.relative_to(catalog_root))]
    if not check and stdout:
        return ReadmeRunResult(recursive=False, check=False, fresh=rel_path, content=content)
    if _settle_readme(readme_path, content, catalog_root, check=check):
        return ReadmeRunResult(recursive=False, check=check, fresh=rel_path)
    return ReadmeRunResult(recursive=False, check=check, stale=rel_path)
