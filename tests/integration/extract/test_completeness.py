"""Each source fails a layer that the server delivers short, twice, or while it changes."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq
import pytest

from portolan_cli.extract.arcgis.orchestrator import ExtractionOptions as ArcGISOptions
from portolan_cli.extract.arcgis.orchestrator import extract_arcgis_catalog
from portolan_cli.extract.wfs.discovery import WFSDiscoveryError, discover_layers
from portolan_cli.extract.wfs.orchestrator import ExtractionOptions as WFSOptions
from portolan_cli.extract.wfs.orchestrator import extract_wfs_catalog
from tests.support.feature_servers import FakeArcGIS, FakeWFS, Row, WFSType, moldova_rows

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


def _places(rows: list[Row], **faults: Any) -> FakeWFS:
    return FakeWFS([WFSType("a:places", rows)], **faults)


def _names(out: Path, layer: LayerResult) -> list[str]:
    assert layer.output_path is not None
    names = pq.read_table(out / layer.output_path).column("name").to_pylist()
    return sorted(str(name) for name in names)


def _all_names(rows: list[Row]) -> list[str]:
    return sorted(row["name"] for row in rows)


GML = "text/xml; subtype=gml/3.2"
VERIFIED = {"outcome": "verified", "matched": 25, "returned": 25, "repeated": 0}


@pytest.mark.parametrize("faults", [{}, {"cap": 10}, {"cap": 7}, {"formats": (GML,)}])
def test_wfs_delivers_every_row(tmp_path: Path, faults: dict[str, Any]) -> None:
    rows = moldova_rows(25)
    layer = _wfs(_places(rows, **faults), tmp_path)

    assert layer.completeness == VERIFIED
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

    assert layer.completeness == VERIFIED
    assert _names(tmp_path, layer) == _all_names(rows)


@pytest.mark.parametrize(
    ("faults", "outcome"),
    [
        ({"cap": 10, "ignore_start_index": True}, "repeated"),
        ({"counts": ["30"]}, "short"),
        ({"counts": ["20"]}, "extra"),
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

    assert layer.completeness == {
        "outcome": "verified",
        "matched": 7,
        "returned": 7,
        "repeated": 0,
    }


@pytest.mark.parametrize("output", ["application/json", GML])
def test_wfs_reports_equal_rows_that_no_id_can_explain(tmp_path: Path, output: str) -> None:
    layer = _wfs(_places(_with_twins(), feature_ids=False, formats=(output,)), tmp_path)

    assert (layer.status, layer.error) == ("success", None)
    assert layer.completeness == {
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

    assert layer.completeness == VERIFIED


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
    assert layer.completeness == {
        "outcome": "unverified",
        "matched": None,
        "returned": 5,
        "repeated": 0,
    }
    assert layer.warnings == ["The server gave no row count, so the download is not verified."]


def test_wfs_counts_and_reads_with_the_same_bbox(tmp_path: Path) -> None:
    server = _places(moldova_rows(25))
    layer = _wfs(server, tmp_path, bbox=(28.0045, 47.0, 28.0105, 48.0))

    assert layer.completeness == {
        "outcome": "verified",
        "matched": 6,
        "returned": 6,
        "repeated": 0,
    }
    assert len({q["bbox"] for q in server.requests if "bbox" in q}) == 1


def test_wfs_limit_is_the_expected_count(tmp_path: Path) -> None:
    layer = _wfs(_places(moldova_rows(25)), tmp_path, limit=10)

    assert layer.completeness == {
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

    assert (layer.completeness, layer.attempts) == (VERIFIED, 2)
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

    assert _arcgis(FakeArcGIS(rows), tmp_path).completeness == {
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
