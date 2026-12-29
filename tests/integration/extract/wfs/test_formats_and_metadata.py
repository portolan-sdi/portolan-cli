"""Output formats come from the capabilities, and service text stays out of a catalog of layers."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
import yaml

from portolan_cli.extract.wfs.orchestrator import ExtractionOptions, extract_wfs_catalog
from tests.support.feature_servers import Answer, FakeWFS, WFSType, moldova_rows

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration

GML = "text/xml; subtype=gml/3.2"


@pytest.mark.parametrize(
    ("formats", "sent"),
    [
        (("application/geo+json",), "application/geo+json"),
        (("application/vnd.geo+json", GML), "application/vnd.geo+json"),
        ((GML, "SHAPE-ZIP"), GML),
    ],
)
def test_the_output_format_is_an_advertised_one(
    tmp_path: Path, formats: tuple[str, ...], sent: str
) -> None:
    server = FakeWFS([WFSType("a:places", moldova_rows(25))], formats=formats, cap=10)
    with server:
        report = extract_wfs_catalog(
            server.url, tmp_path, options=ExtractionOptions(raw=True, no_styles=True)
        )

    assert (report.layers[0].status, report.layers[0].features) == ("success", 25)
    assert {query["outputformat"] for query in server.pages()} == {sent}


@pytest.mark.parametrize(
    ("kind", "body"), [("application/zip", "PK junk"), ("text/html", "<html>No GML</html>")]
)
def test_an_unreadable_format_lists_what_was_asked_and_offered(
    tmp_path: Path, kind: str, body: str
) -> None:
    def shapefile(query: dict[str, str]) -> Answer | None:
        rows = query.get("request") == "GetFeature" and query.get("resulttype") != "hits"
        return (200, kind, body) if rows else None

    formats = ("SHAPE-ZIP", "csv")
    server = FakeWFS([WFSType("a:places", moldova_rows(5))], formats=formats, fail=shapefile)
    with server:
        report = extract_wfs_catalog(
            server.url, tmp_path, options=ExtractionOptions(raw=True, no_styles=True, retries=1)
        )

    error = report.layers[0].error or ""
    assert "Requested output format: the server's default format." in error
    assert "Advertised formats: SHAPE-ZIP, csv." in error


def test_a_response_that_is_not_utf_8_says_so(tmp_path: Path) -> None:
    def latin_1(query: dict[str, str]) -> Answer | None:
        if query.get("request") != "GetFeature" or query.get("resulttype") == "hits":
            return None
        rows = [{**moldova_rows(1)[0], "name": "Orhe@"}]
        status, kind, body = FakeWFS([WFSType("a:places", rows)]).respond("", query)
        return status, kind, body.replace("@", "\udce9")

    server = FakeWFS([WFSType("a:places", moldova_rows(1))], fail=latin_1)
    with server:
        report = extract_wfs_catalog(
            server.url, tmp_path, options=ExtractionOptions(raw=True, no_styles=True)
        )

    layer = report.layers[0]
    assert (layer.status, layer.attempts) == ("failed", 1)
    assert "The response for layer a:places is not valid UTF-8" in (layer.error or "")
    assert "output format" not in (layer.error or "")


def _build(tmp_path: Path, types: list[WFSType]) -> tuple[dict[str, Any], dict[str, Any], Path]:
    out = tmp_path / "south-tyrol"
    server = FakeWFS(
        types,
        title="Autonomous Province GeoServer 7",
        abstract="Every layer of the province.",
        keywords=("features", "SDI_P_BZ_LANDSCAPE", "ASTAT", "places"),
    )
    with server:
        extract_wfs_catalog(
            server.url, out, options=ExtractionOptions(no_styles=True, license="CC-BY-4.0")
        )
    catalog = json.loads((out / "catalog.json").read_text())
    metadata = yaml.safe_load((out / ".portolan" / "metadata.yaml").read_text())
    return catalog, metadata, out


def test_the_text_of_a_service_of_many_layers_stays_in_the_report(tmp_path: Path) -> None:
    words = ("features", "LAND_PLAN_LIMITS_VW", "Orte", "places")
    types = [
        WFSType("a:places", moldova_rows(5), title="Places", keywords=words),
        WFSType("a:roads", moldova_rows(5), title="Roads"),
    ]
    catalog, metadata, out = _build(tmp_path, types)

    published = json.dumps(catalog) + json.dumps(metadata)
    collection = json.loads((out / "a_places" / "collection.json").read_text())
    published += json.dumps(collection)
    for text in ("GeoServer 7", "Every layer", "SDI_P", "ASTAT", "LAND_PLAN", "features"):
        assert text not in published
    assert collection["title"] == "Places"
    layer_metadata = yaml.safe_load((out / "a_places" / ".portolan" / "metadata.yaml").read_text())
    assert layer_metadata["keywords"] == ["Orte"]
    report = json.loads((out / ".portolan" / "extraction-report.json").read_text())
    assert report["metadata_extracted"]["description"] == "Every layer of the province."


def test_a_service_of_one_layer_still_describes_the_catalog(tmp_path: Path) -> None:
    catalog, metadata, _ = _build(tmp_path, [WFSType("a:places", moldova_rows(5))])

    assert catalog["title"] == "Autonomous Province GeoServer 7"
    assert catalog["description"] == "Every layer of the province."
    assert metadata["keywords"] == ["ASTAT"]
