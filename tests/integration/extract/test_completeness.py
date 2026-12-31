"""Each source fails a layer that the server delivers short, twice, or while it changes."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import click
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner, Result
from hypothesis import example, given, settings
from hypothesis import strategies as st

from portolan_cli.cli import cli
from portolan_cli.extract.arcgis.orchestrator import ExtractionOptions as ArcGISOptions
from portolan_cli.extract.arcgis.orchestrator import extract_arcgis_catalog
from portolan_cli.extract.carto.orchestrator import ExtractionOptions as CartoOptions
from portolan_cli.extract.carto.orchestrator import extract_carto_catalog
from portolan_cli.extract.wfs.discovery import WFSDiscoveryError, discover_layers
from portolan_cli.extract.wfs.orchestrator import ExtractionOptions as WFSOptions
from portolan_cli.extract.wfs.orchestrator import extract_wfs_catalog
from portolan_cli.extract.wfs.query import WFSQuery
from tests.support.feature_servers import (
    FakeArcGIS,
    FakeCarto,
    FakeWFS,
    Row,
    WFSType,
    moldova_rows,
)

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.report import LayerResult

pytestmark = pytest.mark.integration


def _wfs(server: FakeWFS, out: Path, **options: Any) -> LayerResult:
    options = {"raw": True, "no_styles": True, "retries": 1, **options}
    with server:
        report = extract_wfs_catalog(server.url, out, options=WFSOptions(**options))
    return report.layers[0]


def _arcgis(server: FakeArcGIS, out: Path, **options: Any) -> LayerResult:
    options = {"raw": True, "no_styles": True, "retries": 1, **options}
    with server:
        report = extract_arcgis_catalog(server.url, out, options=ArcGISOptions(**options))
    return report.layers[0]


def _carto(server: FakeCarto, out: Path, **options: Any) -> LayerResult:
    options = {"raw": True, "retries": 1, **options}
    with server:
        report = extract_carto_catalog(server.url, out, options=CartoOptions(**options))
    return report.layers[0]


def _places(rows: list[Row], **faults: Any) -> FakeWFS:
    return FakeWFS([WFSType("a:places", rows)], **faults)


def _names(out: Path, layer: LayerResult) -> list[str]:
    assert layer.output_path is not None
    names = pq.read_table(out / layer.output_path).column("name").to_pylist()
    return sorted(str(name) for name in names)


def _all_names(rows: list[Row]) -> list[str]:
    return sorted(row["name"] for row in rows)


def _counted(layer: LayerResult) -> dict[str, Any]:
    """Return the check without the answer to the request for one more row."""
    return {k: v for k, v in (layer.completeness or {}).items() if k != "next_row"}


GML = "text/xml; subtype=gml/3.2"
VERIFIED = {"outcome": "verified", "matched": 25, "returned": 25, "repeated": 0}


@pytest.mark.parametrize("faults", [{}, {"cap": 10}, {"cap": 7}, {"formats": (GML,)}])
def test_wfs_delivers_every_row(tmp_path: Path, faults: dict[str, Any]) -> None:
    rows = moldova_rows(25)
    layer = _wfs(_places(rows, **faults), tmp_path)

    assert _counted(layer) == VERIFIED
    assert _names(tmp_path, layer) == _all_names(rows)
    assert layer.request is not None
    assert layer.request["wfs_version"] == "2.0.0"


@pytest.mark.parametrize("workers", [1, 3])
@pytest.mark.parametrize(
    "faults",
    [
        {},
        {"cap": 10},  # below the advertised page size, one page
        {"max_record_count": 10, "cap": 6},  # every page short
        {"max_record_count": 10},
    ],
)
def test_arcgis_delivers_every_row(tmp_path: Path, faults: dict[str, Any], workers: int) -> None:
    rows = moldova_rows(25)
    layer = _arcgis(FakeArcGIS(rows, **faults), tmp_path, workers=workers)

    assert _counted(layer) == VERIFIED
    assert _names(tmp_path, layer) == _all_names(rows)


@pytest.mark.parametrize(
    ("faults", "outcome"),
    [
        ({"cap": 10, "ignore_start_index": True}, "repeated"),
        ({"counts": ["30"]}, "short"),
        ({"counts": ["25", "26"]}, "changed"),
    ],
)
def test_wfs_fails_an_incomplete_layer(
    tmp_path: Path, faults: dict[str, Any], outcome: str
) -> None:
    layer = _wfs(_places(moldova_rows(25), **faults), tmp_path)

    assert (layer.status, layer.output_path) == ("failed", None)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome
    assert "is not complete" in (layer.error or "")
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.mark.parametrize(
    ("faults", "outcome"),
    [
        ({"max_record_count": 10, "ignore_offset": True}, "repeated"),
        ({"counts": [30]}, "short"),
        ({"counts": [25, 25, 26]}, "changed"),
    ],
)
def test_arcgis_fails_an_incomplete_layer(
    tmp_path: Path, faults: dict[str, Any], outcome: str
) -> None:
    layer = _arcgis(FakeArcGIS(moldova_rows(25), **faults), tmp_path)

    assert (layer.status, layer.output_path) == ("failed", None)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome
    assert not list(tmp_path.rglob("*.parquet"))


def _with_twins() -> list[Row]:
    """Return rows of which two are equal in every published column."""
    rows = moldova_rows(6)
    return [{**row, "id": i} for i, row in enumerate([*rows, dict(rows[0])])]


def test_wfs_keeps_equal_source_rows_that_have_their_own_ids(tmp_path: Path) -> None:
    layer = _wfs(_places(_with_twins()), tmp_path)

    assert _counted(layer) == {
        "outcome": "verified",
        "matched": 7,
        "returned": 7,
        "repeated": 0,
    }


@pytest.mark.parametrize("output", ["application/json", GML])
def test_wfs_reports_equal_rows_that_no_id_can_explain(tmp_path: Path, output: str) -> None:
    layer = _wfs(_places(_with_twins(), feature_ids=False, formats=(output,)), tmp_path)

    assert (layer.status, layer.error) == ("success", None)
    assert _counted(layer) == {
        "outcome": "unverified",
        "matched": 7,
        "returned": 7,
        "repeated": 1,
    }
    assert "equal source rows or repeated pages" in layer.warnings[0]


@pytest.mark.parametrize("output", ["application/json", GML])
def test_wfs_ids_that_change_per_request_prove_nothing(tmp_path: Path, output: str) -> None:
    rows = [{**row, "id": f"fid-{i}a_7f"} for i, row in enumerate(_with_twins())]
    layer = _wfs(_places(rows, formats=(output,)), tmp_path)

    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "unverified"


def test_gml_without_ids_is_verified_when_every_row_differs(tmp_path: Path) -> None:
    layer = _wfs(_places(moldova_rows(25), feature_ids=False, formats=(GML,)), tmp_path)

    assert _counted(layer) == VERIFIED


def test_the_id_check_repeats_the_request_of_the_download(tmp_path: Path) -> None:
    server = _places([*_with_twins(), *moldova_rows(40)[7:]])
    layer = _wfs(server, tmp_path, limit=7)

    assert (layer.status, layer.features) == ("success", 7)
    assert {query.get("count") for query in server.pages()} <= {"7", "1"}


def test_arcgis_without_object_ids_reports_equal_rows(tmp_path: Path) -> None:
    layer = _arcgis(FakeArcGIS(_with_twins(), object_ids=False), tmp_path)

    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "unverified"


def test_wfs_without_a_count_is_unverified(tmp_path: Path) -> None:
    layer = _wfs(_places(moldova_rows(5), counts=["unknown"]), tmp_path)

    assert layer.status == "success"
    assert _counted(layer) == {
        "outcome": "unverified",
        "matched": None,
        "returned": 5,
        "repeated": 0,
    }
    assert layer.warnings == ["The server gave no row count, so the download is not verified."]


def test_wfs_counts_and_reads_with_the_same_bbox(tmp_path: Path) -> None:
    server = _places(moldova_rows(25))
    layer = _wfs(server, tmp_path, bbox=(28.0045, 47.0, 28.0105, 48.0))

    assert _counted(layer) == {
        "outcome": "verified",
        "matched": 6,
        "returned": 6,
        "repeated": 0,
    }
    assert len({q["bbox"] for q in server.requests if "bbox" in q}) == 1


def test_wfs_limit_is_the_expected_count(tmp_path: Path) -> None:
    layer = _wfs(_places(moldova_rows(25)), tmp_path, limit=10)

    assert _counted(layer) == {
        "outcome": "verified",
        "matched": 10,
        "returned": 10,
        "repeated": 0,
    }


def test_wfs_asks_for_smaller_pages_after_a_gateway_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("portolan_cli.extract.common.retry.time.sleep", lambda _: None)
    rows = moldova_rows(25)

    def slow(query: dict[str, str]) -> tuple[int, str, str] | None:
        reads_rows = query.get("request") == "GetFeature" and query.get("resulttype") != "hits"
        too_many = int(query.get("count", 1000)) > 10
        return (504, "text/plain", "timeout") if reads_rows and too_many else None

    layer = _wfs(_places(rows, fail=slow), tmp_path, retries=3)

    assert (_counted(layer), layer.attempts) == (VERIFIED, 2)
    assert _names(tmp_path, layer) == _all_names(rows)


def test_a_limit_below_the_page_size_still_gives_smaller_pages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("portolan_cli.extract.common.retry.time.sleep", lambda _: None)

    def slow(query: dict[str, str]) -> tuple[int, str, str] | None:
        too_many = int(query.get("count", 0)) > 5
        return (504, "text/plain", "timeout") if too_many else None

    layer = _wfs(_places(moldova_rows(40), fail=slow), tmp_path, retries=2, limit=20)

    assert (layer.status, layer.features) == ("success", 20)


def test_arcgis_keeps_a_row_without_geometry(tmp_path: Path) -> None:
    rows = moldova_rows(5)
    rows[2].update(x=None, y=None)

    assert _counted(_arcgis(FakeArcGIS(rows), tmp_path)) == {
        "outcome": "verified",
        "matched": 5,
        "returned": 5,
        "repeated": 0,
    }


def test_a_capabilities_failure_names_the_endpoint_and_the_version() -> None:
    with (
        _places([], fail=lambda _: (200, "text/html", "<html>oops")) as server,
        pytest.raises(WFSDiscoveryError) as caught,
    ):
        discover_layers(server.url, "2.0.0")

    assert f"{server.url} with WFS 2.0.0" in str(caught.value)
    assert "Try --wfs-version 1.1.0" in str(caught.value)


def _zero_for_2_0_0(query: dict[str, str]) -> tuple[int, str, str] | None:
    hits = query.get("resulttype") == "hits" and query.get("version") == "2.0.0"
    return (200, "text/xml", '<FeatureCollection numberMatched="0"/>') if hits else None


@pytest.mark.parametrize("bbox", [None, (27.9, 46.9, 28.1, 47.1)])
@pytest.mark.parametrize(
    ("faults", "version", "outcome"),
    [
        ({"counts": ["0"]}, "auto", "unverified"),
        ({"fail": _zero_for_2_0_0}, "1.1.0", "verified"),
    ],
)
def test_a_wrong_count_of_zero_never_drops_a_layer(
    tmp_path: Path,
    faults: dict[str, Any],
    version: str,
    outcome: str,
    bbox: tuple[float, float, float, float] | None,
) -> None:
    rows = moldova_rows(25)
    layer = _wfs(_places(rows, **faults), tmp_path, wfs_version=version, bbox=bbox)

    assert layer.status == "success"
    assert _names(tmp_path, layer) == _all_names(rows)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome


def _pairs_share_an_id(key: str) -> list[Row]:
    return [{**row, key: row["fid"] // 2} for row in moldova_rows(25)]


def test_arcgis_keeps_different_rows_that_share_an_object_id(tmp_path: Path) -> None:
    rows = _pairs_share_an_id("fid")
    layer = _arcgis(FakeArcGIS(rows), tmp_path)

    assert _counted(layer) == VERIFIED
    assert _names(tmp_path, layer) == _all_names(rows)
    assert layer.warnings == [
        "12 rows share their OBJECTID with another row that has other values."
    ]


def test_gml_keeps_different_rows_that_share_an_id(tmp_path: Path) -> None:
    rows = _pairs_share_an_id("id")
    layer = _wfs(_places(rows, formats=(GML,)), tmp_path)

    assert _counted(layer) == VERIFIED
    assert layer.warnings == ["12 rows share their gml_id with another row that has other values."]


def test_arcgis_rows_without_an_id_value_prove_nothing(tmp_path: Path) -> None:
    rows = [{**row, "fid": None} for row in _with_twins()]
    layer = _arcgis(FakeArcGIS(rows), tmp_path)

    assert layer.status == "success"
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "unverified"


def test_a_clean_second_read_does_not_clear_a_repeated_page(tmp_path: Path) -> None:
    """The server repeats a page in the download, and not when the run reads the ids."""
    rows = moldova_rows(20)
    server = _places(rows, cap=10)
    seen: list[str] = []

    def repeat_once(query: dict[str, str]) -> tuple[int, str, str] | None:
        if query.get("startindex") != "10":
            return None
        seen.append("page")
        if len(seen) > 1:
            return None
        return server.respond("", {**query, "startindex": "0"})

    server.fail = repeat_once
    layer = _wfs(server, tmp_path)

    assert len(seen) > 1
    assert layer.status == "failed"
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "repeated"


def test_an_error_after_the_extra_row_does_not_verify_the_layer(tmp_path: Path) -> None:
    server = _places(moldova_rows(40), cap=10, counts=["10"])

    def busy(query: dict[str, str]) -> tuple[int, str, str] | None:
        first_row = query.get("count") == "1" and "startindex" not in query
        asked = any(q.get("startindex") == "10" for q in server.requests)
        return (503, "text/plain", "busy") if first_row and asked else None

    server.fail = busy
    layer = _wfs(server, tmp_path)

    assert layer.status == "failed"


def test_an_error_after_a_row_of_the_download_does_not_fail_the_layer(tmp_path: Path) -> None:
    server = _places(_unsorted(moldova_rows(25)), cap=10, counts=["10"])

    def busy(query: dict[str, str]) -> tuple[int, str, str] | None:
        asked = any(q.get("startindex") == "10" for q in server.requests)
        # The sorted request for one more row fails too, so no answer proves the rows.
        check = query.get("count") == "1" and ("startindex" not in query or "sortby" in query)
        return (503, "text/plain", "busy") if check and asked else None

    server.fail = busy
    layer = _wfs(server, tmp_path, page_size=5)

    assert (layer.status, layer.attempts) == ("success", 1)
    assert layer.completeness is not None
    assert (layer.completeness["outcome"], layer.completeness["next_row"]) == (
        "unverified",
        "unclear",
    )


def test_a_limited_layer_with_no_geometry_in_the_next_row_is_not_verified(tmp_path: Path) -> None:
    rows = moldova_rows(25)
    rows[10]["geometry"] = None

    layer = _wfs(_places(rows, cap=10, counts=["10"]), tmp_path)

    assert layer.completeness is not None
    assert (layer.completeness["outcome"], layer.completeness["next_row"]) == (
        "unverified",
        "unclear",
    )


def test_a_repaired_geometry_does_not_look_like_a_row_after_the_last(tmp_path: Path) -> None:
    """The file holds the repaired shape, so the row that comes back is not in the file."""
    rows = moldova_rows(40)
    ring = [[28.0, 47.0], [28.01, 47.01], [28.01, 47.0], [28.0, 47.01], [28.0, 47.0]]
    rows[0]["geometry"] = {"type": "Polygon", "coordinates": [ring]}

    layer = _wfs(_places(rows, ignore_start_index=True), tmp_path)

    assert (layer.status, layer.features, layer.error) == ("success", 40, None)


@pytest.mark.parametrize("allow", [True, False])
def test_a_page_that_is_lost_once_is_read_again(tmp_path: Path, allow: bool) -> None:
    """The rows that are left are a round number, as after a limit of the server."""
    server = _places(moldova_rows(40), cap=10)
    seen: list[str] = []

    def lose_once(query: dict[str, str]) -> tuple[int, str, str] | None:
        if query.get("startindex") != "30" or seen:
            return None
        seen.append("page")
        return server.respond("", {**query, "startindex": "40"})

    server.fail = lose_once
    layer = _wfs(server, tmp_path, retries=3, allow_incomplete=allow)

    assert (layer.status, layer.features, layer.attempts) == ("success", 40, 2)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "verified"


@pytest.mark.parametrize("kind", ["wfs", "arcgis"])
def test_allow_incomplete_keeps_a_changing_source_after_the_last_retry(
    tmp_path: Path, kind: str
) -> None:
    rows, counts = moldova_rows(25), list(range(25, 45))
    if kind == "wfs":
        wfs = _places(rows, counts=[str(count) for count in counts])
        layer = _wfs(wfs, tmp_path, retries=3, allow_incomplete=True)
    else:
        arcgis = FakeArcGIS(rows, counts=counts)
        layer = _arcgis(arcgis, tmp_path, retries=3, allow_incomplete=True)

    assert (layer.status, layer.attempts) == ("success", 3)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "changed"


def _row_requests(requests: list[dict[str, str]]) -> int:
    return sum(
        "resultoffset" in query
        or (query.get("request") == "GetFeature" and "resulttype" not in query)
        for query in requests
    )


@pytest.mark.parametrize("kind", ["wfs", "arcgis"])
def test_a_repeated_page_is_not_downloaded_again(tmp_path: Path, kind: str) -> None:
    rows = moldova_rows(25)
    if kind == "wfs":
        wfs = _places(rows, cap=10, ignore_start_index=True)
        layer, requests = _wfs(wfs, tmp_path, retries=3), wfs.requests
    else:
        arcgis = FakeArcGIS(rows, max_record_count=10, ignore_offset=True)
        layer, requests = _arcgis(arcgis, tmp_path, retries=3), arcgis.requests

    assert (layer.status, layer.attempts) == ("failed", 1)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "repeated"
    assert _row_requests(requests) <= 12


class _UnevenPages(FakeArcGIS):
    """A server that limits a page by bytes: 20 rows first, then 7."""

    def respond(self, path: str, query: dict[str, str]) -> tuple[int, str, str]:
        self.cap = 20 if int(query.get("resultoffset", 0)) < 20 else 7
        return super().respond(path, query)


def test_arcgis_pages_of_different_sizes_fail_once_and_name_the_cause(tmp_path: Path) -> None:
    layer = _arcgis(_UnevenPages(moldova_rows(100), max_record_count=20), tmp_path, retries=3)

    assert (layer.status, layer.attempts) == ("failed", 1)
    assert "counts 100 rows" in (layer.error or "")
    assert "pages of different sizes, geoparquet-io skips rows" in (layer.error or "")


@pytest.mark.parametrize("counts", [["10"], ["11"], ["unknown"]])
def test_a_count_with_the_limit_of_the_pages_is_not_verified(
    tmp_path: Path, counts: list[str]
) -> None:
    cap = 11 if counts == ["11"] else 10
    layer = _wfs(_places(moldova_rows(40), cap=cap, counts=counts), tmp_path, retries=3)

    assert (layer.status, layer.attempts) == ("failed", 1)
    assert f"it has more rows after the {cap} rows" in (layer.error or "")
    assert "--bbox reads one area" in (layer.error or "")


def _unsorted(rows: list[Row]) -> list[Row]:
    """Put the rows in an order in which row 11 is one of the first 10 rows by ``fid``."""
    return [*rows[10:20], *rows[:10], *rows[20:]]


@pytest.mark.parametrize("page_size", [5, 1000])
def test_a_limited_layer_in_another_order_is_not_complete(tmp_path: Path, page_size: int) -> None:
    """geoparquet-io sorts the pages of a download, but not a download in one request."""
    server = _places(_unsorted(moldova_rows(25)), cap=10, counts=["10"])

    layer = _wfs(server, tmp_path, page_size=page_size)

    assert layer.status == "failed"
    assert "it has more rows after the 10 rows" in (layer.error or "")


def _no_start_index(query: dict[str, str]) -> tuple[int, str, str] | None:
    """Reject each request that skips rows, as a server with no primary key does."""
    return (400, "text/plain", "no natural order") if "startindex" in query else None


@pytest.mark.parametrize("faults", [{"fail": _no_start_index}, {"ignore_start_index": True}])
def test_a_capped_wfs_without_end_of_paging_proof_is_unverified(
    tmp_path: Path, faults: dict[str, Any]
) -> None:
    layer = _wfs(_places(moldova_rows(25), cap=10, counts=["10"], **faults), tmp_path)

    assert (layer.status, layer.features) == ("success", 10)
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "unverified"
    assert any("may miss rows" in warning for warning in layer.warnings)


@pytest.mark.parametrize(
    ("page_size", "faults"),
    [(5, {}), (1000, {"ignore_start_index": True}), (1000, {"fail": _no_start_index})],
)
def test_a_layer_in_an_unknown_order_is_not_verified(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, page_size: int, faults: dict[str, Any]
) -> None:
    """geoparquet-io can find a sort attribute that the check does not find."""
    monkeypatch.setattr(WFSQuery, "_sort_attribute", lambda self: self.sort_by)
    server = _places(_unsorted(moldova_rows(25)), cap=10, counts=["10"], **faults)

    layer = _wfs(server, tmp_path, page_size=page_size)

    assert layer.status == "success"
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "unverified"
    assert layer.completeness["next_row"] == "unclear"
    assert any("may miss rows" in warning for warning in layer.warnings)


def _no_paging(query: dict[str, str]) -> tuple[int, str, str] | None:
    """Reject each request that skips rows."""
    message = '{"error": {"code": 400, "message": "Pagination is not supported."}}'
    return (200, "application/json", message) if int(query.get("resultoffset", 0)) else None


@pytest.mark.parametrize(
    ("faults", "outcome", "next_row"),
    [
        ({}, "verified", "none"),
        ({"counts": [30]}, "short", "found"),
        ({"ignore_offset": True}, "unverified", "no_answer"),
        ({"fail": _no_paging}, "unverified", "no_answer"),
        ({"object_ids": False}, "unverified", None),
    ],
)
def test_arcgis_asks_for_the_row_after_the_last_one(
    tmp_path: Path, faults: dict[str, Any], outcome: str, next_row: str | None
) -> None:
    layer = _arcgis(FakeArcGIS(moldova_rows(40), **faults), tmp_path, retries=3)

    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome
    assert layer.completeness["next_row"] == next_row
    assert (layer.status == "failed") == (outcome == "short")
    assert layer.attempts == 1


@pytest.mark.parametrize(
    ("size", "cap", "count", "outcome"),
    [
        (40, None, "39", "extra"),
        (45, None, "39", "extra"),
        (100, 45, "20", "short"),  # a page limit that is no round number
    ],
)
def test_wfs_rows_above_the_count(
    tmp_path: Path, size: int, cap: int | None, count: str, outcome: str
) -> None:
    layer = _wfs(_places(moldova_rows(size), cap=cap, counts=[count]), tmp_path)

    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome
    assert (layer.status == "success") == (outcome == "extra")
    if outcome == "extra":
        assert layer.features == size
        assert any(f"counts 39 rows, and the download has {size}" in w for w in layer.warnings)


@pytest.mark.parametrize("paging", [True, False])
def test_extra_rows_without_an_answer_say_that_rows_may_be_missing(
    tmp_path: Path, paging: bool
) -> None:
    def no_paging(query: dict[str, str]) -> tuple[int, str, str] | None:
        return (400, "text/plain", "no startIndex") if "startindex" in query else None

    server = _places(moldova_rows(45), counts=["20"])
    if not paging:
        server.fail = no_paging
    layer = _wfs(server, tmp_path)

    assert layer.completeness is not None
    assert layer.completeness["outcome"] == "extra"
    assert ("may miss rows" in layer.warnings[0]) == (not paging)


@pytest.mark.usefixtures("no_extract_side_requests")
def test_json_output_has_the_mismatch(tmp_path: Path) -> None:
    result = _cli(_mismatched("wfs"), "wfs", tmp_path, "--allow-incomplete", "--json")

    layer = json.loads(result.stdout)["data"]["layers"][0]
    assert layer["status"] == "success"
    assert layer["completeness"]["outcome"] == "short"
    assert "counts 26 rows, and the download has 25" in layer["warnings"][0]


@pytest.mark.parametrize("output", ["application/json", GML])
def test_a_server_that_ignores_the_offset_still_gives_a_complete_layer(
    tmp_path: Path, output: str
) -> None:
    server = _places(moldova_rows(40), ignore_start_index=True, formats=(output,))
    layer = _wfs(server, tmp_path)

    assert (layer.status, layer.features) == ("success", 40)
    assert "40" in {query.get("startindex") for query in server.pages()}


_any_server = settings(max_examples=25, deadline=None)
_SERVER: dict[str, st.SearchStrategy[Any]] = {
    "size": st.integers(1, 24),
    "cap": st.none() | st.integers(1, 12),
    "page_size": st.integers(1, 30),
    "ids": st.booleans(),
    "ignores_offset": st.booleans(),
}
_LOW = "one below"


@_any_server
@given(**_SERVER, count=st.sampled_from(["right", "0", "unknown", "cap", _LOW]))
@example(size=20, cap=10, page_size=30, count="cap", ids=True, ignores_offset=False)
@example(size=20, cap=10, page_size=30, count="right", ids=True, ignores_offset=True)
def test_wfs_rows_match_the_outcome_for_any_server(
    tmp_path_factory: pytest.TempPathFactory,
    size: int,
    cap: int | None,
    page_size: int,
    count: str,
    ids: bool,
    ignores_offset: bool,
) -> None:
    rows = moldova_rows(size)
    counts = {"right": [], "cap": [str(min(size, cap or size))], _LOW: [str(size - 1)]}.get(
        count, [count]
    )
    server = _places(
        rows, cap=cap, counts=counts, feature_ids=ids, ignore_start_index=ignores_offset
    )
    out = tmp_path_factory.mktemp("wfs")
    layer = _wfs(server, out, page_size=page_size)
    outcome = (layer.completeness or {}).get("outcome")

    whole = layer.status == "success" and _names(out, layer) == _all_names(rows)
    one_page = size <= min(cap or size, page_size)
    pages_work = one_page or (count == "right" and not ignores_offset)
    if pages_work or (count in {"0", "unknown"} and cap is None):
        assert whole
    if count == _LOW and one_page:
        assert whole
        assert outcome == ("extra" if size > 1 else "unverified")
    if outcome == "verified":
        assert whole
        assert layer.completeness is not None
        assert layer.completeness["next_row"] == "none"


@_any_server
@given(**_SERVER, workers=st.integers(1, 3), missed=st.integers(0, 3))
@example(size=20, cap=7, page_size=10, workers=3, ids=True, ignores_offset=False, missed=0)
@example(size=20, cap=None, page_size=30, workers=1, ids=True, ignores_offset=False, missed=1)
def test_arcgis_rows_match_the_outcome_for_any_server(
    tmp_path_factory: pytest.TempPathFactory,
    size: int,
    cap: int | None,
    page_size: int,
    workers: int,
    ids: bool,
    ignores_offset: bool,
    missed: int,
) -> None:
    """The count of the server misses the last rows."""
    rows = moldova_rows(size)
    server = FakeArcGIS(
        rows,
        max_record_count=page_size,
        cap=cap,
        object_ids=ids,
        ignore_offset=ignores_offset,
        counts=[max(size - missed, 0)] if missed else [],
    )
    out = tmp_path_factory.mktemp("arcgis")
    layer = _arcgis(server, out, workers=workers)

    whole = layer.status == "success" and _names(out, layer) == _all_names(rows)
    one_page = size <= min(cap or size, page_size)
    if not missed and (one_page or not ignores_offset):
        assert whole
    if (layer.completeness or {}).get("outcome") == "verified":
        assert whole


def _mismatched(kind: str) -> FakeWFS | FakeArcGIS:
    rows = moldova_rows(25)
    return _places(rows, counts=["26"]) if kind == "wfs" else FakeArcGIS(rows, counts=[26])


def _cli(server: FakeWFS | FakeArcGIS, kind: str, out: Path, *options: str) -> Result:
    with server:
        return _cli_at(server.url, kind, out, *options)


def _cli_at(url: str, kind: str, out: Path, *options: str) -> Result:
    args = ["extract", kind, url, str(out), "--raw", "--auto", "--retries", "1"]
    return CliRunner().invoke(cli, [*args, *options])


def _report(out: Path) -> dict[str, Any]:
    layers = json.loads((out / ".portolan" / "extraction-report.json").read_text())["layers"]
    found: dict[str, Any] = layers[0]
    return found


@pytest.mark.usefixtures("no_extract_side_requests")
@pytest.mark.parametrize("kind", ["wfs", "arcgis"])
def test_allow_incomplete_keeps_the_layer_warns_and_reports(tmp_path: Path, kind: str) -> None:
    strict = _cli(_mismatched(kind), kind, tmp_path / "strict")
    kept = _cli(_mismatched(kind), kind, tmp_path / "kept", "--allow-incomplete")

    assert strict.exit_code == 1
    assert "--allow-incomplete keeps the layer, and the output may miss rows" in strict.output
    assert kept.exit_code == 0, kept.output
    assert "counts 26 rows, and the download has 25" in " ".join(kept.output.split())
    layer = _report(tmp_path / "kept")
    assert layer["completeness"] == {
        "outcome": "short",
        "matched": 26,
        "returned": 25,
        "repeated": 0,
        "next_row": None,
    }
    assert any("counts 26 rows, and the download has 25" in text for text in layer["warnings"])
    assert list((tmp_path / "kept").rglob("*.parquet"))


@pytest.mark.usefixtures("no_extract_side_requests")
@pytest.mark.parametrize("kind", ["wfs", "arcgis"])
@pytest.mark.parametrize("again", [True, False])
def test_resume_keeps_an_incomplete_layer_only_with_the_option(
    tmp_path: Path, kind: str, again: bool
) -> None:
    server = _mismatched(kind)
    with server:
        first = _cli_at(server.url, kind, tmp_path, "--allow-incomplete")
        assert first.exit_code == 0
        data = next(tmp_path.rglob("*.parquet")).read_bytes()
        server.requests.clear()
        resumed = _cli_at(
            server.url, kind, tmp_path, "--resume", *(["--allow-incomplete"] if again else [])
        )

    assert (_row_requests(server.requests) == 0) == again
    assert resumed.exit_code == (0 if again else 1)
    assert _report(tmp_path)["status"] == ("success" if again else "failed")
    # A failed download leaves the earlier file in place.
    assert next(tmp_path.rglob("*.parquet")).read_bytes() == data


@pytest.mark.usefixtures("no_extract_side_requests")
def test_a_failed_check_on_resume_leaves_the_catalog_in_place(tmp_path: Path) -> None:
    server = _places(moldova_rows(25), counts=["26"])
    with server:
        options = WFSOptions(no_styles=True, retries=1, license="CC0-1.0", allow_incomplete=True)
        extract_wfs_catalog(server.url, tmp_path, options=options)
        links = _child_links(tmp_path)
        layer = extract_wfs_catalog(
            server.url, tmp_path, options=replace(options, resume=True, allow_incomplete=False)
        ).layers[0]

    assert layer.status == "failed"
    assert len(links) == 1
    assert _child_links(tmp_path) == links


def _child_links(out: Path) -> list[str]:
    links = json.loads((out / "catalog.json").read_text())["links"]
    return [link["href"] for link in links if link["rel"] == "child"]


def test_allow_incomplete_does_not_keep_repeated_pages_or_swapped_axes(tmp_path: Path) -> None:
    rows = moldova_rows(25)
    pages = _wfs(_places(rows, cap=10, ignore_start_index=True), tmp_path, allow_incomplete=True)
    swapped = _wfs(_places(rows, counts=["26"], lat_lon_body=True), tmp_path, allow_incomplete=True)
    offsets = _arcgis(
        FakeArcGIS(rows, max_record_count=10, ignore_offset=True), tmp_path, allow_incomplete=True
    )

    assert {pages.status, swapped.status, offsets.status} == {"failed"}
    assert "latitude and longitude swapped" in (swapped.error or "")


def test_only_the_commands_that_compare_counts_have_the_option() -> None:
    extract = cli.get_command(click.Context(cli), "extract")
    assert isinstance(extract, click.Group)
    context = click.Context(extract)
    having = {
        name
        for name in extract.list_commands(context)
        if (command := extract.get_command(context, name))
        and "allow_incomplete" in {parameter.name for parameter in command.params}
    }

    assert having == {"arcgis", "carto", "wfs"}


@pytest.mark.parametrize(
    ("before", "after", "outcome"),
    [(100, 100, "short"), (40, 41, "changed"), (40, 40, "verified")],
)
def test_carto_fails_an_incomplete_layer(
    tmp_path: Path, before: int, after: int, outcome: str
) -> None:
    layer = _carto(FakeCarto(moldova_rows(40), before, after), tmp_path)

    assert layer.status == ("success" if outcome == "verified" else "failed")
    assert layer.completeness is not None
    assert layer.completeness["outcome"] == outcome
    assert ("is not complete" in (layer.error or "")) is (outcome != "verified")


@pytest.mark.parametrize("source", ["option", "environment"])
def test_the_carto_count_uses_the_filters_of_the_download(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    server = FakeCarto(moldova_rows(40), 40, 40)
    key = {"api_key": "secret"} if source == "option" else {}
    monkeypatch.setenv("CARTO_API_KEY", "secret" if source == "environment" else "other")
    layer = _carto(server, tmp_path, where="fid >= 0", bbox=(28.0, 47.0, 29.0, 48.0), **key)

    assert layer.completeness is not None
    counts = [query for query in server.requests if "COUNT(*)" in query["q"]]
    assert len(counts) >= 2
    for query in counts:
        assert "fid >= 0" in query["q"]
        assert "ST_MakeEnvelope(28.0, 47.0, 29.0, 48.0, 4326)" in query["q"]
        assert query["api_key"] == "secret"


def test_carto_sends_no_sql_that_the_where_check_refuses(tmp_path: Path) -> None:
    server = FakeCarto(moldova_rows(40), 40, 40)
    layer = _carto(server, tmp_path, where="1=1; DROP TABLE places")

    assert layer.status == "failed"
    assert not [query for query in server.requests if "DROP" in query["q"]]


def test_the_carto_command_can_keep_an_incomplete_layer(tmp_path: Path) -> None:
    with FakeCarto(moldova_rows(40), 100, 100) as server:
        command = ["extract", "carto", server.url, str(tmp_path), "--raw", "--auto"]
        failed = CliRunner().invoke(cli, command)
        kept = CliRunner().invoke(cli, [*command, "--allow-incomplete"])

    assert failed.exit_code == 1
    assert kept.exit_code == 0
    assert "The source counts 100 rows, and the download has 40." in kept.output
