"""Small WFS, ArcGIS and Carto servers on loopback, with the faults that real servers have."""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlparse

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Self

Row = dict[str, Any]
Answer = tuple[int, str, str]

_NOT_FIELDS = {"x", "y", "id", "geometry"}
WFS_URN = "urn:ogc:def:crs:EPSG::4326"


def moldova_rows(count: int) -> list[Row]:
    """Return ``count`` distinct point rows near lon 28, lat 47."""
    return [
        {"fid": i, "name": f"place {i}", "x": 28.0 + i / 1000, "y": 47.0 + i / 1000}
        for i in range(count)
    ]


class _LoopbackServer:
    """Answer GET requests on a free loopback port through ``respond``."""

    fail: Callable[[dict[str, str]], Answer | None]
    requests: list[dict[str, str]]
    _server: ThreadingHTTPServer

    def respond(self, path: str, query: dict[str, str]) -> Answer:
        raise NotImplementedError

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}"

    def __enter__(self) -> Self:
        outer = self
        self.requests = []

        def answer(handler: BaseHTTPRequestHandler) -> None:
            parsed = urlparse(handler.path)
            query = {k.lower(): v[0] for k, v in parse_qs(parsed.query).items()}
            outer.requests.append(query)
            status, kind, body = outer.fail(query) or outer.respond(parsed.path, query)
            payload = body.encode(errors="surrogateescape")
            handler.send_response(status)
            handler.send_header("Content-Type", kind)
            handler.send_header("Content-Length", str(len(payload)))
            handler.end_headers()
            handler.wfile.write(payload)

        quiet = {"do_GET": answer, "log_message": lambda *_: None}
        handler_type = type("Handler", (BaseHTTPRequestHandler,), quiet)
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), handler_type)
        self._server.daemon_threads = True
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *_: object) -> None:
        self._server.shutdown()
        self._server.server_close()


@dataclass
class WFSType:
    """One feature type of the fake WFS. Its bounds come from ``rows`` unless ``bounds`` is set."""

    name: str
    rows: list[Row]
    title: str = "Places"
    abstract: str = "Named places."
    keywords: tuple[str, ...] = ()
    crs: tuple[str, ...] = (WFS_URN,)
    bounds: tuple[float, float, float, float] | None = None

    def wgs84(self) -> tuple[float, float, float, float]:
        """Return the advertised lon/lat bounds."""
        xs, ys = [r["x"] for r in self.rows] or [0], [r["y"] for r in self.rows] or [0]
        return self.bounds or (min(xs), min(ys), max(xs), max(ys))


@dataclass
class FakeWFS(_LoopbackServer):
    """A WFS whose fields switch on one fault each."""

    types: list[WFSType]
    title: str = "Service"
    abstract: str = "Service abstract."
    keywords: tuple[str, ...] = ()
    formats: tuple[str, ...] = ("application/json",)
    cap: int | None = None  # rows per response
    counts: list[str] = field(default_factory=list)  # hits answers, the last one repeats
    ignore_start_index: bool = False
    ignore_bbox: bool = False
    lat_lon_body: bool = False  # coordinates come back lat,lon
    lat_lon_bbox: bool = False  # the bbox is read lat,lon whatever its label
    declared_crs: str | None = WFS_URN  # the GeoJSON crs member
    feature_ids: bool = True
    fail: Callable[[dict[str, str]], Answer | None] = lambda _: None

    @property
    def url(self) -> str:
        """The service URL."""
        return f"{self.base}/wfs"

    def pages(self) -> list[dict[str, str]]:
        """Return the GetFeature requests that asked for rows."""
        return [
            q
            for q in self.requests
            if q.get("request") == "GetFeature" and q.get("resulttype") != "hits"
        ]

    def respond(self, path: str, query: dict[str, str]) -> Answer:
        """Answer one WFS request."""
        request = query.get("request")
        version = query.get("version", "2.0.0")
        if request == "GetCapabilities":
            return 200, "text/xml", self._capabilities(version)
        name = query.get("typenames") or query.get("typename")
        found = next((t for t in self.types if t.name == name), None)
        if found is None:
            return 404, "text/html", ""
        if request == "DescribeFeatureType":
            return 200, "text/xml", _schema(found)
        rows = self._filter(found.rows, query)
        if query.get("resulttype") == "hits":
            count = str(len(rows))
            if self.counts:
                count = self.counts.pop(0) if len(self.counts) > 1 else self.counts[0]
            attribute = "numberMatched" if version == "2.0.0" else "numberOfFeatures"
            return 200, "text/xml", f'<FeatureCollection {attribute}="{count}"/>'
        if key := query.get("sortby", "").split(" ")[0]:
            rows = sorted(rows, key=lambda row: row[key])
        start = 0 if self.ignore_start_index else int(query.get("startindex", 0))
        wanted = int(query.get("count") or query.get("maxfeatures") or len(rows))
        return self._features(rows[start : start + min(wanted, self.cap or wanted)], query)

    def _filter(self, rows: list[Row], query: dict[str, str]) -> list[Row]:
        if "bbox" not in query or self.ignore_bbox:
            return rows
        a, b, c, d = (float(part) for part in query["bbox"].split(",")[:4])
        label = ",".join(query["bbox"].split(",")[4:])
        if self.lat_lon_bbox or "EPSG::" in label:
            a, b, c, d = b, a, d, c
        return [r for r in rows if a <= r["x"] <= c and b <= r["y"] <= d]

    def _features(self, rows: list[Row], query: dict[str, str]) -> Answer:
        wanted = query.get("outputformat", self.formats[0])
        if wanted not in self.formats:
            return 400, "text/xml", f"<ExceptionReport>outputFormat {wanted}</ExceptionReport>"
        if "json" not in wanted:
            return 200, "application/gml+xml", self._gml(rows)
        features = []
        for row in rows:
            xy = [row["y"], row["x"]] if self.lat_lon_body else [row["x"], row["y"]]
            feature: Row = {
                "type": "Feature",
                "properties": {k: v for k, v in row.items() if k not in _NOT_FIELDS},
                "geometry": row.get("geometry", {"type": "Point", "coordinates": xy}),
            }
            if self.feature_ids:
                feature["id"] = f"t.{row.get('id', row['fid'])}"
            features.append(feature)
        body: Row = {"type": "FeatureCollection", "features": features}
        if self.declared_crs:
            body["crs"] = {"type": "name", "properties": {"name": self.declared_crs}}
        return 200, "application/json", json.dumps(body)

    def _gml(self, rows: list[Row]) -> str:
        def gml_id(value: str) -> str:
            return f' gml:id="{value}"' if self.feature_ids else ""

        members = "".join(
            f"<wfs:member><app:t{gml_id('t.' + str(row.get('id', row['fid'])))}>"
            f"<app:fid>{row['fid']}</app:fid><app:name>{row['name']}</app:name>"
            f'<app:geom><gml:Point{gml_id("g." + str(row["fid"]))} srsName="{WFS_URN}">'
            f"<gml:pos>{row['y']} {row['x']}</gml:pos></gml:Point></app:geom></app:t></wfs:member>"
            for row in rows
        )
        return (
            '<?xml version="1.0"?><wfs:FeatureCollection xmlns:wfs="http://www.opengis.net/wfs/2.0" '
            'xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:app="http://app.example">'
            f"{members}</wfs:FeatureCollection>"
        )

    def _capabilities(self, version: str) -> str:
        two = version == "2.0.0"
        wfs, ows = ("wfs/2.0", "ows/1.1") if two else ("wfs", "ows")
        crs_tag = "CRS" if two else "SRS"
        types = ""
        for t in self.types:
            west, south, east, north = t.wgs84()
            others = "".join(f"<Other{crs_tag}>{crs}</Other{crs_tag}>" for crs in t.crs[1:])
            types += (
                f"<FeatureType><Name>{t.name}</Name><Title>{t.title}</Title>"
                f"<Abstract>{t.abstract}</Abstract>{_keywords(t.keywords)}"
                f"<Default{crs_tag}>{t.crs[0]}</Default{crs_tag}>{others}"
                f"<ows:WGS84BoundingBox><ows:LowerCorner>{west} {south}</ows:LowerCorner>"
                f"<ows:UpperCorner>{east} {north}</ows:UpperCorner></ows:WGS84BoundingBox>"
                "</FeatureType>"
            )
        values = "".join(f"<ows:Value>{f}</ows:Value>" for f in self.formats)
        if two:
            values = f"<ows:AllowedValues>{values}</ows:AllowedValues>"
        operations = "".join(
            f'<ows:Operation name="{name}"><ows:DCP><ows:HTTP>'
            f'<ows:Get xlink:href="{self.url}"/></ows:HTTP></ows:DCP>'
            f'<ows:Parameter name="outputFormat">{values}</ows:Parameter></ows:Operation>'
            for name in ("GetCapabilities", "DescribeFeatureType", "GetFeature")
        )
        return (
            f'<?xml version="1.0"?><WFS_Capabilities version="{version}" '
            f'xmlns="http://www.opengis.net/{wfs}" xmlns:ows="http://www.opengis.net/{ows}" '
            'xmlns:xlink="http://www.w3.org/1999/xlink"><ows:ServiceIdentification>'
            f"<ows:Title>{self.title}</ows:Title><ows:Abstract>{self.abstract}</ows:Abstract>"
            f"{_keywords(self.keywords)}<ows:ServiceType>WFS</ows:ServiceType>"
            f"<ows:ServiceTypeVersion>{version}</ows:ServiceTypeVersion>"
            "</ows:ServiceIdentification><ows:OperationsMetadata>"
            f"{operations}</ows:OperationsMetadata><FeatureTypeList>{types}</FeatureTypeList>"
            "</WFS_Capabilities>"
        )


def _keywords(keywords: tuple[str, ...]) -> str:
    items = "".join(f"<ows:Keyword>{keyword}</ows:Keyword>" for keyword in keywords)
    return f"<ows:Keywords>{items}</ows:Keywords>" if items else ""


def _schema(found: WFSType) -> str:
    leaf = found.name.split(":")[-1]
    return (
        '<?xml version="1.0"?><xsd:schema xmlns:xsd="http://www.w3.org/2001/XMLSchema" '
        'xmlns:gml="http://www.opengis.net/gml/3.2" xmlns:app="http://app.example" '
        f'targetNamespace="http://app.example"><xsd:complexType name="{leaf}Type">'
        '<xsd:complexContent><xsd:extension base="gml:AbstractFeatureType"><xsd:sequence>'
        '<xsd:element name="fid" type="xsd:int"/><xsd:element name="name" type="xsd:string"/>'
        '<xsd:element name="geom" type="gml:PointPropertyType"/></xsd:sequence></xsd:extension>'
        f'</xsd:complexContent></xsd:complexType><xsd:element name="{leaf}" '
        f'type="app:{leaf}Type"/></xsd:schema>'
    )


@dataclass
class FakeArcGIS(_LoopbackServer):
    """One FeatureServer layer whose fields switch on one fault each."""

    rows: list[Row]
    max_record_count: int = 1000
    cap: int | None = None  # rows per response, below max_record_count
    counts: list[int] = field(default_factory=list)  # count answers, the last one repeats
    ignore_offset: bool = False
    object_ids: bool = True
    fail: Callable[[dict[str, str]], Answer | None] = lambda _: None

    @property
    def url(self) -> str:
        """The FeatureServer URL."""
        return f"{self.base}/arcgis/rest/services/Places/FeatureServer"

    def respond(self, path: str, query: dict[str, str]) -> Answer:
        """Answer one ArcGIS REST request."""
        if path.endswith("/query"):
            return 200, "application/json", json.dumps(self._query(query))
        fields = [{"name": "name", "type": "esriFieldTypeString"}]
        if self.object_ids:
            fields.append({"name": "OBJECTID", "type": "esriFieldTypeOID"})
        layer = {
            "id": 0,
            "name": "Places",
            "type": "Feature Layer",
            "geometryType": "esriGeometryPoint",
            "maxRecordCount": self.max_record_count,
            "capabilities": "Query",
            "extent": {"spatialReference": {"wkid": 4326}},
            "fields": fields,
        }
        service = {"layers": [layer], "tables": [], "capabilities": "Query"}
        return 200, "application/json", json.dumps(layer if path.endswith("/0") else service)

    def _query(self, query: dict[str, str]) -> Row:
        if query.get("returncountonly") == "true":
            if self.counts:
                return {"count": self.counts.pop(0) if len(self.counts) > 1 else self.counts[0]}
            return {"count": len(self.rows)}
        start = 0 if self.ignore_offset else int(query.get("resultoffset", 0))
        wanted = int(query.get("resultrecordcount", self.max_record_count))
        rows = self.rows[start : start + min(wanted, self.cap or wanted)]
        ids = ["OBJECTID"] if self.object_ids else []
        return {
            "geometryType": "esriGeometryPoint",
            "spatialReference": {"wkid": 4326},
            "fields": [{"name": "name", "type": "esriFieldTypeString"}]
            + [{"name": name, "type": "esriFieldTypeOID"} for name in ids],
            "features": [
                {
                    "attributes": {"name": r["name"], **dict.fromkeys(ids, r["fid"])},
                    "geometry": {"x": r["x"], "y": r["y"]},
                }
                for r in rows
            ],
        }


@dataclass
class FakeCarto(_LoopbackServer):
    """A Carto account with one table. ``after`` is the count once the rows are sent."""

    rows: list[Row]
    before: int
    after: int
    fail: Callable[[dict[str, str]], Answer | None] = lambda _query: None

    @property
    def url(self) -> str:
        return f"{self.base}/api/v2/sql"

    def respond(self, path: str, query: dict[str, str]) -> Answer:
        sql = query["q"].lower()
        if query.get("format") == "GeoJSON":
            features = [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [row["x"], row["y"]]},
                    "properties": {"fid": row["fid"], "name": row["name"]},
                }
                for row in self.rows
            ]
            return (
                200,
                "application/json",
                json.dumps({"type": "FeatureCollection", "features": features}),
            )
        if "count(*)" in sql:
            sent = any(request.get("format") == "GeoJSON" for request in self.requests)
            count = self.after if sent else self.before
            return 200, "application/json", json.dumps({"rows": [{"count": count}]})
        fields = {"fid": {"type": "number"}, "the_geom": {"type": "geometry", "srid": 4326}}
        row = {"table_name": "places", "srid": 4326, "has_geom": 1}
        return 200, "application/json", json.dumps({"rows": [row], "fields": fields})
