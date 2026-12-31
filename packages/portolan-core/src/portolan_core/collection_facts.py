"""The collection facts that README.md and AGENTS.md share, read from STAC."""

from __future__ import annotations

import json
import os
import posixpath
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote, urljoin

from rashid_core.api import is_pmtiles_asset

from portolan_core.bbox import BBOX_2D_LEN, LAT_MAX, LAT_MIN, LON_MAX, LON_MIN, to_2d_bbox
from portolan_core.config import load_publish_url
from portolan_core.markdown import code_cell, encode_href, is_url, join_url, table, table_cell
from portolan_core.stac_links import (
    contained_asset_path,
    contained_path,
    file_href,
    guide_item_hrefs,
    guide_walk_root,
)
from portolan_core.stac_links import read_object as read_object

if TYPE_CHECKING:
    from collections.abc import Sequence

    from portolan_core.config import ConfigSource

#: A file above this size gets only a query that reads a part of it.
WHOLE_FILE_LIMIT = 100 * 1024 * 1024
#: The default raster window is about this many pixels wide.
_WINDOW_PIXELS = 256
#: The part of the item bbox that the window takes when STAC gives no ``proj:shape``.
_WINDOW_FRACTION = 0.01
_NOT_STATED = "not stated"

# (family, media type parts, file suffixes), in the order a quick start prefers them.
_FAMILIES: tuple[tuple[str, tuple[str, ...], tuple[str, ...]], ...] = (
    ("parquet", ("parquet",), (".parquet", ".geoparquet")),
    ("cog", ("geotiff", "cloud-optimized", "image/tiff"), (".tif", ".tiff")),
    ("geopackage", ("geopackage",), (".gpkg",)),
    ("geojson", ("geo+json", "geojson"), (".geojson",)),
)
_FAMILY_ORDER = {family: rank for rank, (family, _, _) in enumerate(_FAMILIES)}
_TEXT_TYPE = re.compile(r"\b(large_)?(string|utf8)(_view)?\b")
_VSI_PREFIX = {"http": "/vsicurl/", "https": "/vsicurl/", "s3": "/vsis3/", "gs": "/vsigs/"}


@dataclass(frozen=True)
class AssetFile:
    """One asset of a collection or of its items. ``href`` is encoded and collection-relative."""

    key: str
    href: str
    asset: dict[str, Any]
    item: dict[str, Any] | None = None
    #: The key that the same kind of file has in every item, with ``{item}`` for the item ID.
    kind: str = ""

    @property
    def roles(self) -> list[str]:
        """The STAC roles, or an empty list."""
        roles = self.asset.get("roles")
        return [str(role) for role in roles] if isinstance(roles, list) else []

    @property
    def size(self) -> int | None:
        """``file:size`` in bytes, or None when STAC does not record it."""
        size = self.asset.get("file:size")
        return size if isinstance(size, int) and not isinstance(size, bool) else None

    @property
    def path(self) -> str:
        """The href as a reader types it: decoded, and without ``./``."""
        return self.href if is_url(self.href) else unquote(self.href).removeprefix("./")

    @property
    def suffix(self) -> str:
        """The lower-case file suffix. Only a URL has a query to drop."""
        path = self.path.partition("?")[0] if is_url(self.href) else self.path
        return PurePosixPath(path).suffix.lower()

    @property
    def pattern(self) -> str:
        """The path with ``{item}`` for the item ID."""
        return self.path if self.item is None else with_item_id(self.path, self.item)

    @property
    def document(self) -> str | None:
        """The href of the STAC document that describes the file, when it is known."""
        return "collection.json" if self.item is None else self.item.get("href")

    @property
    def family(self) -> str | None:
        """The reader family of the media type, or of the suffix when the type says nothing."""
        media = str(self.asset.get("type") or "").lower()
        if media.partition(";")[0].strip() in {"application/octet-stream", "binary/octet-stream"}:
            media = ""
        for family, parts, suffixes in _FAMILIES:
            if any(part in media for part in parts) or (not media and self.suffix in suffixes):
                return family
        return None


def with_item_id(text: str, item: dict[str, Any]) -> str:
    """Replace the item ID by ``{item}`` where it is a whole word, so ``a`` leaves ``data`` alone."""
    item_id = str(item.get("id") or "")
    if not item_id:
        return text
    return re.sub(rf"(?<![^\W_]){re.escape(item_id)}(?![^\W_])", "{item}", text)


def rebase_href(href: str, directory: str, *, base: Path | None = None) -> str:
    """Rebase an href that is relative to ``directory`` onto the parent of ``directory``."""
    encoded = encode_href(href)
    if not href or is_url(href) or href.startswith("/"):
        return encoded
    path = posixpath.normpath(f"{quote(directory)}/{encoded}")
    if base is not None:
        origin = quote(base.absolute().as_posix())
        return posixpath.relpath(posixpath.join(origin, path), origin)
    return path


def load_collection_stac(
    collection_path: Path, *, catalog_root: Path | None = None, boundary: Path | None = None
) -> dict[str, Any]:
    """Load ``collection.json`` with its items attached, skipping unreadable organizers.

    Each item gains its own ``href``. That one and the asset hrefs are collection-relative.
    """
    collection_json = collection_path / "collection.json"
    stac = read_object(collection_json, boundary=boundary, strict=True)
    if stac is None:
        return {}
    walk_root = guide_walk_root(collection_json, catalog_root, boundary=boundary)
    stac = _rebase_assets(stac, ".", collection_path, walk_root)
    items = []
    for _href, item_path in guide_item_hrefs(collection_json, walk_root):
        item = read_object(item_path, boundary=walk_root)
        if item is not None:
            try:
                directory = Path(os.path.relpath(item_path.parent, collection_path)).as_posix()
            except ValueError:
                # A native absolute alias on another Windows drive has no relative guide path.
                continue
            document = rebase_href(quote(item_path.name), directory)
            items.append(
                {**_rebase_assets(item, directory, collection_path, walk_root), "href": document}
            )
    if items:
        stac["items"] = items
    return stac


def _guide_asset_href(href: str, directory: str, base: Path, root: Path) -> str:
    """Keep local asset names, canonicalizing references to generated README files."""
    target = contained_asset_path(root, base / directory, href, logical=True)
    if target is not None:
        top = root.resolve()
        physical = contained_path(root, target, physical=top)
        readme = contained_path(root, base / "README.md", physical=top)
        if physical is not None and physical == readme:
            return "README.md"
        if physical is not None and physical.name == "README.md" and target.name != "README.md":
            return file_href(Path(os.path.relpath(physical, base.resolve())).as_posix())
        if target.name == "README.md" or target.exists():
            return encode_href(file_href(Path(os.path.relpath(target, base)).as_posix()))
    return rebase_href(href, directory, base=base)


def _rebase_assets(owner: dict[str, Any], directory: str, base: Path, root: Path) -> dict[str, Any]:
    """Copy the STAC object with its asset hrefs relative to the collection."""
    assets = owner.get("assets")
    if not isinstance(assets, dict):
        return owner
    return {
        **owner,
        "assets": {
            key: {**asset, "href": _guide_asset_href(asset["href"], directory, base, root)}
            if isinstance(asset, dict) and isinstance(asset.get("href"), str)
            else asset
            for key, asset in assets.items()
        },
    }


@dataclass(frozen=True)
class Site:
    """Where one catalog directory is published. The default is a directory with no URL."""

    root_url: str | None = None  # the published catalog root
    url: str | None = None  # this directory, for the data files
    docs_url: str | None = None  # this directory, for the links that a person clicks

    @classmethod
    def of(
        cls,
        catalog_root: Path,
        directory: Path,
        state: ConfigSource | None = None,
        *,
        boundary: Path | None = None,
    ) -> Site:
        """Read ``publish.public_url``, or the root self link, and ``publish.docs_url``."""
        root_url = _http_url(
            load_publish_url(catalog_root, "public_url", state=state, boundary=boundary)
        )
        root_url = root_url or _self_url(catalog_root, boundary=boundary)
        docs_url = _http_url(
            load_publish_url(catalog_root, "docs_url", state=state, boundary=boundary)
        )
        try:
            # The published path follows a symlink's name, not its target.
            relative = directory.relative_to(catalog_root).as_posix()
        except ValueError:
            relative = directory.resolve().relative_to(catalog_root.resolve()).as_posix()
        below = "" if relative == "." else f"/{quote(relative)}"
        return cls(
            root_url,
            None if root_url is None else root_url + below,
            None if docs_url is None else docs_url + below,
        )

    def data_href(self, href: str) -> str:
        """The URL of a data file, or its relative href when the catalog has no URL."""
        return join_url(self.url, href)

    def page_href(self, href: str) -> str:
        """The target of a link to a page, absolute when the catalog has a documentation URL."""
        return join_url(self.docs_url, href)

    def is_upstream(self, href: str) -> bool:
        """True for a file on another host, which this catalog names and does not publish."""
        return is_url(href) and not (self.root_url and href.startswith(f"{self.root_url}/"))


def _http_url(value: str | None) -> str | None:
    """Return a web URL without its trailing slash, or None for anything else."""
    return value.rstrip("/") if value and value.startswith(("https://", "http://")) else None


def _self_url(catalog_root: Path, *, boundary: Path | None = None) -> str | None:
    """The directory URL that the ``self`` link of the root catalog names."""
    links = (read_object(catalog_root / "catalog.json", boundary=boundary) or {}).get("links")
    for link in links if isinstance(links, list) else []:
        if isinstance(link, dict) and link.get("rel") == "self":
            href = _http_url(str(link.get("href") or ""))
            if href is not None:
                return urljoin(href, ".").rstrip("/")
    return None


def _dict(value: Any) -> dict[str, Any]:
    """Return a JSON object, or an empty one for any other value."""
    return value if isinstance(value, dict) else {}


def asset_files(stac: dict[str, Any]) -> list[AssetFile]:
    """Every file the collection and its items name, once, without the README itself."""
    owners: list[tuple[dict[str, Any], dict[str, Any] | None]] = [(stac, None)]
    owners += [(item, item) for item in stac.get("items", []) if isinstance(item, dict)]
    # A key that two items share already names one kind of file.
    uses = Counter(
        key
        for key, _ in {
            (k, str(o.get("id"))) for o, i in owners if i for k in _dict(o.get("assets"))
        }
    )
    files: dict[str, AssetFile] = {}
    for owner, item in owners:
        for key, asset in _dict(owner.get("assets")).items():
            href = asset.get("href") if isinstance(asset, dict) else None
            if not isinstance(href, str) or not href:
                continue
            kind = key if item is None or uses[key] > 1 else with_item_id(key, item)
            file = AssetFile(key, encode_href(href).removeprefix("./"), asset, item, kind)
            if file.path != "README.md":
                files.setdefault(file.href, file)
    return list(files.values())


def data_files(stac: dict[str, Any], site: Site) -> list[AssetFile]:
    """The files a reader can analyze, best first: published, ``data`` role, collection level."""
    ranked = []
    for file in asset_files(stac):
        family = file.family
        if family is None or (file.roles and "data" not in file.roles):
            continue
        rank = (
            site.is_upstream(file.href),
            not file.roles,
            file.item is not None,
            _FAMILY_ORDER[family],
        )
        ranked.append((rank, file))
    return [file for _, file in sorted(ranked, key=lambda pair: pair[0])]


# ---- Schema and CRS ----


def _collection_assets(stac: dict[str, Any]) -> list[dict[str, Any]]:
    """The asset objects of the collection itself."""
    assets = stac.get("assets")
    return [a for a in assets.values() if isinstance(a, dict)] if isinstance(assets, dict) else []


def _data_assets(stac: dict[str, Any]) -> list[dict[str, Any]]:
    """The collection-level assets with the ``data`` role."""
    return [asset for asset in _collection_assets(stac) if "data" in (asset.get("roles") or [])]


def _columns_of(holder: Any) -> list[dict[str, Any]]:
    """The ``table:columns`` of one STAC object."""
    columns = holder.get("table:columns") if isinstance(holder, dict) else None
    return [c for c in columns if isinstance(c, dict)] if isinstance(columns, list) else []


def table_columns(stac: dict[str, Any]) -> list[dict[str, Any]]:
    """The ``table:columns`` of the collection, of its first data asset, or of its summaries."""
    holders = (stac, *_data_assets(stac), stac.get("summaries"))
    return next((columns for holder in holders if (columns := _columns_of(holder))), [])


def schema_lines(stac: dict[str, Any]) -> list[str]:
    """The column table, or no lines when STAC records no columns."""
    rows = [
        (table_cell(c.get("name")), code_cell(c.get("type")), table_cell(c.get("description")))
        for c in table_columns(stac)
    ]
    return table(("Column", "Type", "Description"), rows) if rows else []


def _crs_codes(stac: dict[str, Any]) -> list[str]:
    """Every CRS code the data assets and the summaries give, once each."""
    values: list[Any] = [asset.get("proj:code") for asset in _data_assets(stac)]
    summaries = stac.get("summaries")
    summary = summaries.get("proj:code") if isinstance(summaries, dict) else None
    values += summary if isinstance(summary, list) else [summary]
    return list(dict.fromkeys(str(value) for value in values if value))


def _geometry_text(stac: dict[str, Any]) -> str | None:
    """The primary geometry column with its geometry types and storage type."""
    name = stac.get("table:primary_geometry")
    if not name:
        return None
    text = f"column `{name}`"
    # A collection from an older release can hold a list under the singular key.
    types = stac.get("geoparquet:geometry_types") or stac.get("geoparquet:geometry_type")
    if types:
        text += f", {', '.join(map(str, types)) if isinstance(types, list) else types}"
    stored = next((c.get("type") for c in table_columns(stac) if c.get("name") == name), None)
    return f"{text}, stored as `{stored}`" if stored else text


def stac_bbox(value: Any) -> list[float] | None:
    """Return a STAC bbox as four numbers, or None when it is not one."""
    if not isinstance(value, list) or len(value) < BBOX_2D_LEN:
        return None
    if not all(isinstance(n, int | float) and not isinstance(n, bool) for n in value):
        return None
    return to_2d_bbox(value)


def quick_start_errors(metadata: dict[str, Any]) -> list[str]:
    """Validate the optional ``quick_start.bbox`` window of the raster examples."""
    settings = metadata.get("quick_start")
    if settings is None:
        return []
    if not isinstance(settings, dict):
        return ["Field 'quick_start' must be a mapping"]
    bbox = settings.get("bbox")
    if bbox is None:
        return []
    numbers = isinstance(bbox, list) and all(type(value) in (int, float) for value in bbox)
    if not numbers or len(bbox) != BBOX_2D_LEN:
        return ["Field 'quick_start.bbox' must be four numbers: [west, south, east, north]"]
    west, south, east, north = bbox
    if not (LON_MIN <= west < east <= LON_MAX and LAT_MIN <= south < north <= LAT_MAX):
        return ["Field 'quick_start.bbox' must be [west, south, east, north] in WGS 84 degrees"]
    return []


def quick_start_window(metadata: dict[str, Any]) -> list[float] | None:
    """The valid ``quick_start.bbox`` that metadata.yaml sets for the raster example."""
    if metadata.get("quick_start") is None or quick_start_errors(metadata):
        return None
    return stac_bbox(metadata["quick_start"].get("bbox"))


def extent_bbox(stac: dict[str, Any]) -> list[float] | None:
    """The first bbox of the collection extent as four numbers."""
    extent = stac.get("extent")
    spatial = extent.get("spatial") if isinstance(extent, dict) else None
    boxes = spatial.get("bbox") if isinstance(spatial, dict) else None
    return stac_bbox(boxes[0]) if isinstance(boxes, list) and boxes else None


def spatial_lines(stac: dict[str, Any]) -> list[str]:
    """The extent, geometry, and CRS of the collection, one fact per line."""
    facts: list[tuple[str, str]] = []
    bbox = extent_bbox(stac)
    if bbox is not None:
        west, south, east, north = bbox
        box = f"[{west}, {south}, {east}, {north}]"
        facts.append(("Bounding box", f"{box} (longitude and latitude, WGS 84)"))
    geometry = _geometry_text(stac)
    if geometry:
        facts.append(("Geometry", geometry))
    codes = _crs_codes(stac)
    if codes or geometry:
        text = ", ".join(codes) or _NOT_STATED
        # In GeoParquet, both of these codes mean longitude, then latitude on WGS 84.
        differ = len(codes) > 1 and bool(set(codes) - {"OGC:CRS84", "EPSG:4326"})
        notes = ["the files differ"] if differ else []
        # The projection extension gives null to a file whose CRS is unknown or has no code.
        count = sum(a.get("proj:code", "") is None for a in _data_assets(stac))
        if codes and count:
            notes.append(f"{count} {'file states' if count == 1 else 'files state'} no CRS code")
        if notes:
            text += f" ({', and '.join(notes)})"
        facts.append(("Native CRS", text))
    native = [found for a in _data_assets(stac) if (found := stac_bbox(a.get("proj:bbox")))]
    if len(native) == 1:
        facts.append(("Native extent", str(native[0])))
    if any(is_pmtiles_asset(asset) for asset in _collection_assets(stac)):
        facts.append(("Map tiles", "Web Mercator (EPSG:3857), for display and not for analysis"))
    return [f"- **{name}**: {text}" for name, text in facts]


# ---- Quick start ----


def format_size(size_bytes: int) -> str:
    """Format a file size for a reader."""
    size = float(size_bytes)
    for unit in ("B", "KB", "MB"):
        if size < 1024:  # noqa: PLR2004 - bytes per unit
            return f"{size_bytes} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def quick_start_lines(
    stac: dict[str, Any],
    site: Site,
    window: Sequence[float] | None = None,
) -> list[str]:
    """Examples that read a part of the analytical file, or no lines when there is none."""
    files = data_files(stac, site)
    files = [*_partition_files(stac, files), *files]
    candidates = [f for f in files if _location(stac, f, site) is not None]
    if not candidates:
        return []
    file = candidates[0]
    peers = [c for c in candidates if c.family == file.family]
    if file.family == "cog" and window is not None:
        holders = [c for c in peers if _covers(_file_bbox(c, stac), window)]
        file = min(holders, key=lambda c: c.kind != file.kind, default=file)
    location = _location(stac, file, site) or file.path
    remote = is_url(location)
    lines = [_intro(file, len(peers), remote=remote)]
    if not remote:
        lines += [
            "",
            "The path is relative to this directory. "
            "Get the files with `portolan clone` or `portolan pull`, then run the example here.",
        ]
    if file.family == "parquet":
        blocks = _parquet_blocks(stac, file, location)
    elif file.family == "cog":
        blocks = _cog_blocks(stac, file, location, window)
    else:
        blocks = [("python", _vector_code(location))]
    for language, code in blocks:
        lines += ["", f"```{language}", code, "```"]
    return lines


def _partition_files(stac: dict[str, Any], files: list[AssetFile]) -> list[AssetFile]:
    """One entry for all partitions, when ``partition:keys`` describes them and no asset does."""
    keys = stac.get("partition:keys")
    names = (
        [key.get("name") for key in keys if isinstance(key, dict)] if isinstance(keys, list) else []
    )
    tables = [file for file in files if file.family == "parquet"]
    if not names or not all(names) or any("*" in file.path for file in tables):
        return []
    if files and not tables:
        return []
    glob = stac.get("partition:glob")
    listable = isinstance(glob, str) and is_url(glob) and _http_url(glob) is None
    # The local pattern matches nothing when each partition is on another host.
    if not listable and tables and all(is_url(file.path) for file in tables):
        return []
    hive = stac.get("partition:scheme", "hive") == "hive"
    pattern = "/".join([*(f"{name}=*" if hive else "*" for name in names), "*.parquet"])
    if isinstance(glob, str) and glob and not is_url(glob):
        pattern = glob.removeprefix("./")
    return [AssetFile("partitions", encode_href(pattern), {}, None, "partitions")]


def _location(stac: dict[str, Any], file: AssetFile, site: Site) -> str | None:
    """The URL or the relative path that the example reads, or None when no reader can open it."""
    if "*" not in file.path:
        url = site.data_href(file.href)
        return url if is_url(url) else file.path
    # A web server cannot list the files that match a pattern. A bucket can.
    for pattern in (file.path, file.asset.get("partition:glob"), stac.get("partition:glob")):
        if isinstance(pattern, str) and is_url(pattern) and _http_url(pattern) is None:
            return pattern
    return None if is_url(file.path) else file.path


def _intro(file: AssetFile, count: int, *, remote: bool) -> str:
    """Name the example file, its size, and how much the example reads."""
    if "*" in file.path:
        return f"The example reads the files that match `{file.path}`. The query stops at 10 rows."
    size = format_size(file.size) if file.size is not None else "of unknown size"
    text = f"The example file `{file.path.rsplit('/', 1)[-1]}` is {size}"
    text += f", one of {count:,} data files." if count > 1 else "."
    if file.family == "geojson" and remote:
        return f"{text} GeoJSON has no index, so a reader downloads all of it."
    return f"{text} The first query reads only a part of it."


def _python_string(text: str) -> str:
    """Return ``text`` as a double-quoted Python literal."""
    return json.dumps(text, ensure_ascii=False)


def _has_geometry(stac: dict[str, Any], file: AssetFile) -> bool:
    """False only when STAC describes the columns of the file and none holds a geometry."""
    if file.asset.get("table:primary_geometry") or "proj:code" in file.asset:
        return True
    primary = stac.get("table:primary_geometry")
    columns = _columns_of(file.asset)
    if primary and not columns:
        return True
    types = {
        str(column.get("name")).lower(): str(column.get("type") or "").lower()
        for column in columns or table_columns(stac)
    }
    # A text column with such a name holds WKT, which GeoPandas does not read.
    return not types or any(
        name in types and not _TEXT_TYPE.search(types[name])
        for name in ("geometry", "geom", "wkb_geometry", str(primary or "").lower())
    )


def _parquet_blocks(stac: dict[str, Any], file: AssetFile, location: str) -> list[tuple[str, str]]:
    """A bounded DuckDB query, then a full read when the file is small."""
    sql_path = location.replace("'", "''")
    query = f"SELECT * FROM read_parquet('{sql_path}') LIMIT 10"  # noqa: S608 - text for a guide
    blocks = [("sql", f"-- DuckDB\n{query};")]
    if "*" in location or file.size is None or file.size > WHOLE_FILE_LIMIT:
        code = f"import duckdb\n\nduckdb.sql({_python_string(query)}).show()"
        return [*blocks, ("python", code)]
    module, alias, name = (
        ("geopandas", "gpd", "gdf") if _has_geometry(stac, file) else ("pandas", "pd", "df")
    )
    path = _python_string(location)
    if is_url(location):
        code = (
            f"# pip install {module} fsspec aiohttp pyarrow\n"
            f"import fsspec\nimport {module} as {alias}\n\n"
            f"with fsspec.open({path}) as file:\n"
            f"    {name} = {alias}.read_parquet(file)\nprint({name}.head())"
        )
    else:
        code = f"import {module} as {alias}\n\n{name} = {alias}.read_parquet({path})\nprint({name}.head())"
    return [*blocks, ("python", code)]


def _vector_code(location: str) -> str:
    """A GeoPandas read of the first rows of a GeoPackage or a GeoJSON file."""
    path = _python_string(location)
    return f"import geopandas as gpd\n\ngdf = gpd.read_file({path}, rows=10)\nprint(gdf.head())"


def _file_bbox(file: AssetFile, stac: dict[str, Any]) -> list[float] | None:
    """The WGS 84 bbox of the item that holds the file, or of the collection."""
    return extent_bbox(stac) if file.item is None else stac_bbox(file.item.get("bbox"))


def _covers(bbox: Sequence[float] | None, window: Sequence[float]) -> bool:
    """True when the centre of ``window`` is inside ``bbox``, across the antimeridian too."""
    if bbox is None:
        return False
    lon, lat = (window[0] + window[2]) / 2, (window[1] + window[3]) / 2
    west, south, east, north = bbox
    inside = west <= lon <= east if west <= east else lon >= west or lon <= east
    return inside and south <= lat <= north


def _projection(file: AssetFile, key: str) -> Any:
    """A projection field of the asset, or of the item that holds it."""
    properties = (file.item or {}).get("properties")
    inherited = properties.get(key) if isinstance(properties, dict) else None
    return file.asset.get(key, inherited)


def default_window(bbox: Sequence[float], shape: Any = None) -> tuple[float, ...]:
    """A small longitude and latitude box at the centre of ``bbox``, inside it."""
    west, south, east, north = bbox
    width = east - west if east >= west else east + 360 - west
    height = north - south
    fractions = [_WINDOW_FRACTION, _WINDOW_FRACTION]
    if isinstance(shape, list) and [type(n) for n in shape] == [int, int] and min(shape) > 0:
        fractions = [min(0.5, _WINDOW_PIXELS / shape[1]), min(0.5, _WINDOW_PIXELS / shape[0])]
    lon, lat = west + width / 2, south + height / 2
    if lon > 180:  # noqa: PLR2004 - the antimeridian
        lon -= 360
    half_width, half_height = width * fractions[0] / 2, height * fractions[1] / 2
    digits = _degree_digits(half_width, half_height)
    return (
        round(max(lon - half_width, -180.0), digits),
        round(lat - half_height, digits),
        round(min(lon + half_width, 180.0), digits),
        round(lat + half_height, digits),
    )


def _degree_digits(width: float, height: float) -> int:
    """Seven decimals (1 cm), or more for a box that this rounding would collapse."""
    return 7 if min(width, height) > 1e-6 else 15  # noqa: PLR2004 - ten times the rounding step


def _band_comment(file: AssetFile) -> list[str]:
    """Comment lines that name the band order and a nodata value that only STAC may hold."""
    raw = file.asset.get("bands")
    bands = [band for band in raw if isinstance(band, dict)] if isinstance(raw, list) else []
    names = [" ".join(str(b["name"]).splitlines()) for b in bands if b.get("name")]
    lines = ["    # The array shape is (bands, rows, columns), with the bands in file order."]
    if names:
        shown = ", ".join(names[:8]) + (", ..." if len(names) > 8 else "")  # noqa: PLR2004 - fits a line
        lines.append(f"    # Bands: {shown}.")
    stated = [str(b["nodata"]) for b in bands if b.get("nodata") is not None]
    # A line break would end the comment, and the rest would be code.
    nodata = list(dict.fromkeys(" ".join(value.splitlines()) for value in stated))
    if nodata:
        lines.append(
            f"    # Nodata in STAC: {', '.join(nodata)}. "
            "src.nodata is None when the file itself does not state it."
        )
    return lines


def _cog_blocks(
    stac: dict[str, Any], file: AssetFile, location: str, window: Sequence[float] | None
) -> list[tuple[str, str]]:
    """A windowed read and an overview read, then a point query and a crop with GDAL."""
    bbox = _file_bbox(file, stac)
    overview = (
        "    # An overview read gives the whole extent at low resolution.\n"
        "    step = max(1, max(src.shape) // 512)\n"
        "    shape = (max(1, src.height // step), max(1, src.width // step))\n"
        "    overview = src.read(1, out_shape=shape)\n"
        "    print(overview.shape)"
    )
    head = f"path = {_python_string(location)}\n"
    if bbox is None:
        return [
            ("python", f"import rasterio\n\n{head}with rasterio.open(path) as src:\n{overview}")
        ]
    if window is not None and _covers(bbox, window):
        box = tuple(window)
    else:
        box = default_window(bbox, _projection(file, "proj:shape"))
    python = "\n".join(
        (
            "import rasterio",
            "from rasterio.warp import transform_bounds",
            "from rasterio.windows import from_bounds",
            "",
            f"{head}# West, south, east, north in longitude and latitude (EPSG:4326)",
            f"box = {box}",
            "with rasterio.open(path) as src:",
            '    bounds = transform_bounds("EPSG:4326", src.crs, *box)',
            "    window = from_bounds(*bounds, transform=src.transform)",
            "    data = src.read(window=window)",
            *_band_comment(file),
            "    print(data.shape, src.crs, src.nodata)",
            overview,
        )
    )
    blocks = [("python", python)]
    source = _gdal_path(location)
    if source is not None:
        west, south, east, north = box
        digits = _degree_digits(east - west, north - south)
        lon, lat = round((west + east) / 2, digits), round((south + north) / 2, digits)
        options = "export GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR\n\n" if is_url(location) else ""
        blocks.append(
            (
                "bash",
                f"{options}# The value at one point\n"
                f"gdallocationinfo -wgs84 {source} {lon} {lat}\n\n"
                "# The same box as a GeoTIFF\n"
                "gdal_translate -projwin_srs EPSG:4326 \\\n"
                f"  -projwin {west} {north} {east} {south} \\\n"
                f"  {source} window.tif",
            )
        )
    return blocks


def _gdal_path(location: str) -> str | None:
    """The shell-quoted GDAL path of a file, or None for a scheme GDAL has no reader for."""
    if is_url(location):
        prefix = _VSI_PREFIX.get(location.partition("://")[0].lower())
        if prefix is None:
            return None
        location = prefix + (location if prefix == "/vsicurl/" else location.partition("://")[2])
    escaped = location.replace("'", "'\\''")
    return f"'{escaped}'"
