"""A log handler that the caller set up gets no credential from an extraction."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest

from portolan_cli.extract.arcgis.orchestrator import ExtractionOptions as ArcGISOptions
from portolan_cli.extract.arcgis.orchestrator import extract_arcgis_catalog
from portolan_cli.extract.redacted_logging import redacting_logger
from portolan_cli.extract.wfs.orchestrator import ExtractionOptions as WFSOptions
from portolan_cli.extract.wfs.orchestrator import extract_wfs_catalog
from tests.support.feature_servers import FakeArcGIS, FakeWFS, WFSType, moldova_rows

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration

SECRET = "s3cr3t-value"


@pytest.fixture
def every_record(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    """Capture all records, as ``logging.basicConfig(level=logging.DEBUG)`` does."""
    for name in (None, "httpx", "urllib3", "owslib", "geoparquet_io", "portolan_cli"):
        caplog.set_level(logging.DEBUG, logger=name)
    return caplog


def _loggers(caplog: pytest.LogCaptureFixture) -> set[str]:
    return {record.name for record in caplog.records}


def test_arcgis_token_reaches_no_log(
    tmp_path: Path, every_record: pytest.LogCaptureFixture
) -> None:
    with FakeArcGIS(moldova_rows(5)) as server:
        extract_arcgis_catalog(
            server.url, tmp_path, options=ArcGISOptions(raw=True, retries=1, token=SECRET)
        )
        assert any(query.get("token") == SECRET for query in server.requests)

    assert "httpx" in _loggers(every_record)
    assert SECRET not in every_record.text


@pytest.mark.parametrize("version", ["1.1.0", "2.0.0"])
def test_wfs_token_reaches_no_log(
    tmp_path: Path, every_record: pytest.LogCaptureFixture, version: str
) -> None:
    def busy(query: dict[str, str]) -> tuple[int, str, str] | None:
        return (500, "text/plain", "busy") if query.get("request") == "GetFeature" else None

    with FakeWFS([WFSType("a:places", moldova_rows(5))], fail=busy) as server:
        extract_wfs_catalog(
            f"{server.url}?token={SECRET}",
            tmp_path,
            options=WFSOptions(raw=True, retries=1, wfs_version=version),
        )
        assert any(query.get("token") == SECRET for query in server.requests)

    assert {"httpx", "geoparquet_io"} <= _loggers(every_record)
    assert SECRET not in every_record.text


def test_a_traceback_has_no_credential(every_record: pytest.LogCaptureFixture) -> None:
    logger = redacting_logger("portolan_cli.extract.example")
    try:
        raise ValueError(f"No answer from https://h.example/wfs?token={SECRET}")
    except ValueError:
        logger.exception("Request %d failed", 1)

    assert every_record.records[0].getMessage() == "Request 1 failed"
    assert "No answer from https://h.example/wfs" in every_record.text
    assert SECRET not in every_record.text
