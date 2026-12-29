"""A WFS layer lands in the right place and CRS, or the extraction says why not."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from portolan_cli.extract.wfs.orchestrator import ExtractionOptions, extract_wfs_catalog
from portolan_cli.extract.wfs.placement import Placement
from portolan_cli.input_hardening import InputValidationError
from tests.support.feature_servers import WFS_URN, Answer, FakeWFS, WFSType, moldova_rows

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.report import LayerResult

pytestmark = pytest.mark.integration

MERCATOR = "urn:ogc:def:crs:EPSG::3857"
BBOX = (28.0045, 47.0045, 28.0105, 47.0105)  # rows 5 to 10


def _extract(server: FakeWFS, out: Path, **options: Any) -> LayerResult:
    options = {"raw": True, "no_styles": True, "retries": 3, **options}
    with server:
        report = extract_wfs_catalog(server.url, out, options=ExtractionOptions(**options))
    return report.layers[0]


def _places(crs: tuple[str, ...] = (WFS_URN,), **faults: Any) -> FakeWFS:
    return FakeWFS([WFSType("a:places", moldova_rows(40), crs=crs)], **faults)


def test_the_report_records_each_crs(tmp_path: Path) -> None:
    layer = _extract(_places(), tmp_path)

    assert layer.request == {
        "wfs_version": "2.0.0",
        "requested_crs": "EPSG:4326",
        "returned_crs": "OGC:CRS84",
        "published_crs": "OGC:CRS84",
        "axis_order": "xy",
        "placement": "verified",
    }


@pytest.mark.parametrize("declared", [WFS_URN, None])
def test_swapped_coordinates_fail_without_a_retry(tmp_path: Path, declared: str | None) -> None:
    layer = _extract(_places(lat_lon_body=True, declared_crs=declared), tmp_path)

    assert (layer.status, layer.attempts) == ("failed", 1)
    assert "latitude and longitude swapped" in (layer.error or "")
    assert "Try --wfs-version 1.0.0, or --output-crs" in (layer.error or "")
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.mark.parametrize("bbox", [None, (27.9, 46.9, 28.1, 47.1)])
def test_wide_extents_give_one_notice_per_run(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, bbox: tuple[float, float, float, float] | None
) -> None:
    world = (-180.0, -90.0, 180.0, 90.0)
    types = [WFSType(f"a:{name}", moldova_rows(25), bounds=world) for name in ("one", "two")]
    options = ExtractionOptions(raw=True, no_styles=True, bbox=bbox)
    with FakeWFS(types) as server:
        report = extract_wfs_catalog(server.url, tmp_path, options=options)

    assert [(layer.status, layer.warnings) for layer in report.layers] == [("success", [])] * 2
    requests = [layer.request or {} for layer in report.layers]
    assert [request["placement"] for request in requests] == ["unverified"] * 2
    details = [request.get("placement_detail", "") for request in requests]
    notices = [r.getMessage() for r in caplog.records if "position of" in r.getMessage()]
    if bbox:
        assert (details, notices) == (["", ""], [])
    else:
        assert all("(-180, -90, 180, 90)" in detail for detail in details)
        assert len(notices) == 1
        assert notices[0].startswith("The position of 2 layers is not verified")


@pytest.mark.parametrize("offered", [(WFS_URN,), (WFS_URN, MERCATOR)])
def test_output_crs_is_the_published_crs(tmp_path: Path, offered: tuple[str, ...]) -> None:
    """The server answers in EPSG:4326 in both cases, and it says so."""
    layer = _extract(_places(crs=offered), tmp_path, output_crs="EPSG:3857")

    assert layer.request is not None
    assert layer.output_path is not None
    assert layer.request["published_crs"] == "EPSG:3857"
    assert layer.request["returned_crs"] == "OGC:CRS84"
    bounds = Placement.read(tmp_path / layer.output_path).bounds
    assert bounds == pytest.approx((3116945.7, 5942074.1, 3121287.2, 5948441.9), abs=1)


def test_a_bbox_is_logged_and_recorded_as_sent(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="portolan_cli")
    layer = _extract(_places(), tmp_path, bbox=BBOX)

    assert layer.features == 6
    assert layer.request is not None
    sent = layer.request["bbox"]
    assert sent == "28.0045,47.0045,28.0105,47.0105,urn:ogc:def:crs:OGC:1.3:CRS84"
    assert f"sending bbox {sent}" in caplog.text


def test_a_bbox_goes_out_northing_first_for_a_urn(tmp_path: Path) -> None:
    etrs89 = "urn:ogc:def:crs:EPSG::4258"
    layer = _extract(_places(crs=(etrs89,), declared_crs=etrs89), tmp_path, bbox=BBOX)

    assert layer.features == 6
    assert layer.request is not None
    assert layer.request["bbox"] == f"47.0045,28.0045,47.0105,28.0105,{etrs89}"


@pytest.mark.parametrize("faults", [{}, {"counts": ["unknown"]}])
@pytest.mark.parametrize("swapped_area_has_rows", [False, True])
def test_a_server_that_reads_the_bbox_lat_lon_still_gives_the_rows(
    tmp_path: Path, faults: dict[str, Any], swapped_area_has_rows: bool
) -> None:
    rows = moldova_rows(40)
    if swapped_area_has_rows:
        rows += [{**row, "fid": 100 + row["fid"], "x": row["y"], "y": row["x"]} for row in rows]
    server = FakeWFS([WFSType("a:places", rows)], lat_lon_bbox=True, **faults)
    layer = _extract(server, tmp_path, bbox=BBOX)

    assert (layer.status, layer.features) == ("success", 6)


def test_a_bbox_in_an_output_crs_that_the_layer_lacks(tmp_path: Path) -> None:
    bbox = (3117446.7, 5942789.0, 3118115.0, 5943769.0)  # BBOX in EPSG:3857
    layer = _extract(_places(), tmp_path, bbox=bbox, output_crs="EPSG:3857")

    assert (layer.status, layer.features) == ("success", 6)


def test_an_ignored_bbox_fails(tmp_path: Path) -> None:
    layer = _extract(_places(ignore_bbox=True), tmp_path, bbox=BBOX)

    assert layer.status == "failed"
    assert "ignored or misread 28.0045,47.0045" in (layer.error or "")


def test_rows_of_the_swapped_area_are_not_rows_of_the_bbox(tmp_path: Path) -> None:
    rows = [{"fid": 1, "name": "near", "x": 37.7, "y": 36.6}]
    server = FakeWFS([WFSType("a:places", rows)], lat_lon_bbox=True)

    layer = _extract(server, tmp_path, bbox=(36.5, 36.8, 37.5, 37.8))

    assert layer.status == "failed"
    assert "1 rows of a:places lie outside the bbox" in (layer.error or "")


@pytest.mark.parametrize("name", ["EPSG4326", "+proj=laea +lat_0=10 +lon_0=20 +units=m"])
def test_an_unknown_output_crs_stops_before_any_request(tmp_path: Path, name: str) -> None:
    server = _places()
    with pytest.raises(InputValidationError, match="is not a known CRS"):
        _extract(server, tmp_path, output_crs=name)
    assert server.requests == []


def test_a_server_that_rejects_the_other_bbox_label_leaves_the_layer_empty(tmp_path: Path) -> None:
    def rejects_urn(query: dict[str, str]) -> Answer | None:
        return (400, "text/xml", "<bad/>") if "EPSG::" in query.get("bbox", "") else None

    layer = _extract(_places(fail=rejects_urn), tmp_path, bbox=(10.0, 10.0, 11.0, 11.0))

    assert (layer.status, layer.attempts) == ("empty", 1)


def test_a_failure_of_the_form_that_has_rows_is_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("portolan_cli.extract.common.retry.time.sleep", lambda _: None)
    failures = [1]

    def busy_once(query: dict[str, str]) -> Answer | None:
        rows = query.get("request") == "GetFeature" and query.get("resulttype") != "hits"
        if rows and "EPSG::" in query.get("bbox", "") and failures[0]:
            failures[0] -= 1
            return 503, "text/plain", "busy"
        return None

    layer = _extract(_places(lat_lon_bbox=True, fail=busy_once), tmp_path, bbox=BBOX)

    assert (layer.status, layer.features, layer.attempts) == ("success", 6, 2)


def test_a_declared_crs_is_trusted_without_ids_and_without_an_extent(tmp_path: Path) -> None:
    """The server ignores srsName, answers in EPSG:3857, and says so."""
    rows = [{"fid": i, "name": f"p{i}", "x": 3116945.0 + i, "y": 5942074.0} for i in range(5)]
    kind = WFSType("a:places", rows, bounds=(0, 0, 0, 0))
    server = FakeWFS([kind], declared_crs=MERCATOR, feature_ids=False)

    layer = _extract(server, tmp_path)

    assert layer.error is None
    assert layer.request is not None
    assert layer.request["published_crs"] == "EPSG:3857"
    assert layer.request["placement"] == "unverified"


@pytest.mark.parametrize("offered", [(WFS_URN,), (WFS_URN, MERCATOR)])
@pytest.mark.parametrize("output_crs", [None, "EPSG:4326", "EPSG:3857"])
@pytest.mark.parametrize("bounds", [(0, 0, 0, 0), (8.0, 46.0, 9.0, 47.0)])
def test_a_guessed_crs_never_reaches_the_catalog(
    tmp_path: Path,
    offered: tuple[str, ...],
    output_crs: str | None,
    bounds: tuple[float, float, float, float],
) -> None:
    """The server answers in Swiss meters (EPSG:2056) and declares nothing."""
    rows = [
        {"fid": i, "name": f"p{i}", "x": 2600000.0 + 900 * i, "y": 1200000.0 + 900 * i}
        for i in range(5)
    ]
    kind = WFSType("a:places", rows, crs=offered, bounds=bounds)
    server = FakeWFS([kind], declared_crs=None)

    layer = _extract(server, tmp_path, output_crs=output_crs)

    if offered[-1] == MERCATOR and output_crs == "EPSG:3857":
        # Meters look the same in each projected CRS, so only the extent tells.
        assert layer.request is not None
        known = any(bounds)
        assert layer.request["placement"] == ("outside_extent" if known else "unverified")
        assert any("outside the extent" in text for text in layer.warnings) == known
    else:
        assert (layer.status, layer.attempts) == ("failed", 1)


def test_a_declared_crs_wins_over_a_stale_extent(tmp_path: Path) -> None:
    """The server offers EPSG:3857, but answers in EPSG:2056 and says so."""
    rows = [{"fid": i, "name": "p", "x": 2600000.0 + i, "y": 1200000.0} for i in range(500)]
    kind = WFSType("a:places", rows, crs=(WFS_URN, MERCATOR), bounds=(28.0, 47.0, 29.0, 48.0))
    busy = [1]

    def downloads(query: dict[str, str], code: str) -> bool:
        return query.get("srsname", "").endswith(code) and "count" not in query

    def busy_on_the_default(query: dict[str, str]) -> Answer | None:
        if downloads(query, ":4326") and busy[0]:
            busy[0] -= 1
            return 503, "text/plain", "busy"
        return None

    server = FakeWFS([kind], declared_crs="urn:ogc:def:crs:EPSG::2056", fail=busy_on_the_default)
    with patch("portolan_cli.extract.common.retry.time.sleep"):
        layer = _extract(server, tmp_path, output_crs="EPSG:3857")

    assert (layer.error, layer.attempts) == (None, 2)
    assert layer.request is not None
    assert layer.request["returned_crs"] == "EPSG:2056"
    assert layer.request["published_crs"] == "EPSG:3857"
    assert layer.request["placement"] == "outside_extent"
    assert any("outside the extent" in text for text in layer.warnings)
    assert len([query for query in server.requests if downloads(query, ":3857")]) == 1


def test_no_match_keeps_the_previous_file(tmp_path: Path) -> None:
    first = _extract(_places(), tmp_path)
    assert first.output_path is not None
    data = (tmp_path / first.output_path).read_bytes()

    second = _extract(_places(), tmp_path, bbox=(10.0, 10.0, 11.0, 11.0))

    assert second.status == "empty"
    assert "No feature of a:places matches the bbox 10.0,10.0" in (second.error or "")
    assert (tmp_path / first.output_path).read_bytes() == data


def test_a_rejected_urn_says_what_to_do(tmp_path: Path) -> None:
    def urn_rejected(query: dict[str, str]) -> Answer | None:
        if query.get("srsname", "").startswith("urn:"):
            return 400, "text/xml", "<ServiceException>srsName error: not valid.</ServiceException>"
        return None

    layer = _extract(_places(crs=("EPSG:4326",), fail=urn_rejected), tmp_path)

    assert (layer.status, layer.attempts) == ("failed", 1)
    assert "Try --wfs-version 1.0.0" in (layer.error or "")
