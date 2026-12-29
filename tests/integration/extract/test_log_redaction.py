"""A log handler that the caller set up gets no credential from an extraction."""

from __future__ import annotations

import logging
import threading
import traceback
from http.server import BaseHTTPRequestHandler, HTTPServer
from logging.handlers import BufferingHandler
from typing import TYPE_CHECKING
from urllib.parse import quote

import httpx
import pytest

from portolan_cli.extract.arcgis.discovery import ArcGISClient, ArcGISDiscoveryError
from portolan_cli.extract.arcgis.orchestrator import ExtractionOptions as ArcGISOptions
from portolan_cli.extract.arcgis.orchestrator import extract_arcgis_catalog, list_services
from portolan_cli.extract.csw.client import fetch_metadata_record
from portolan_cli.extract.redacted_logging import redacted_logs, still_redacted_logs
from portolan_cli.extract.wfs.discovery import WFSDiscoveryError, discover_layers, list_layers
from portolan_cli.extract.wfs.orchestrator import ExtractionOptions as WFSOptions
from portolan_cli.extract.wfs.orchestrator import extract_wfs_catalog
from tests.support.feature_servers import FakeArcGIS, FakeWFS, WFSType, moldova_rows
from tests.support.growth import LINEAR, growth

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

pytestmark = pytest.mark.integration

MARKER = "marker-4711"


@pytest.fixture
def every_record(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    """Capture all records, as ``logging.basicConfig(level=logging.DEBUG)`` does."""
    for name in (None, "httpx", "httpcore", "urllib3", "owslib", "geoparquet_io", "portolan_cli"):
        caplog.set_level(logging.DEBUG, logger=name)
    return caplog


def _loggers(caplog: pytest.LogCaptureFixture) -> set[str]:
    return {record.name for record in caplog.records}


def test_arcgis_token_reaches_no_log(
    tmp_path: Path, every_record: pytest.LogCaptureFixture
) -> None:
    with FakeArcGIS(moldova_rows(5)) as server:
        extract_arcgis_catalog(
            server.url, tmp_path, options=ArcGISOptions(raw=True, retries=1, token=MARKER)
        )
        assert any(query.get("token") == MARKER for query in server.requests)

    assert "httpx" in _loggers(every_record)
    assert MARKER not in every_record.text


@pytest.mark.parametrize(
    "encode",
    [
        str,
        lambda path: f"/login?next={quote(path)}%26x%3D1",
        lambda path: f"/login?next={quote(path, safe='/?')}",
        lambda path: f"/login?next={quote(quote(path))}",
    ],
)
def test_a_redirect_that_repeats_the_token_reaches_no_log(
    every_record: pytest.LogCaptureFixture, encode: Callable[[str], str]
) -> None:
    """httpcore logs the headers of the response."""

    def redirect(handler: BaseHTTPRequestHandler) -> None:
        handler.send_response(302)
        handler.send_header("Location", encode(handler.path))
        handler.end_headers()

    methods = {"do_GET": redirect, "log_message": lambda *_: None}
    server = HTTPServer(("127.0.0.1", 0), type("Redirects", (BaseHTTPRequestHandler,), methods))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/wfs?token={MARKER}"
        with redacted_logs(url):
            response = httpx.get(url)
    finally:
        server.shutdown()
        server.server_close()

    assert MARKER in response.headers["Location"]
    assert {"httpx", "httpcore.http11"} <= _loggers(every_record)
    assert MARKER not in every_record.text


@pytest.mark.parametrize("version", ["1.1.0", "2.0.0"])
def test_wfs_token_reaches_no_log(
    tmp_path: Path, every_record: pytest.LogCaptureFixture, version: str
) -> None:
    def busy(query: dict[str, str]) -> tuple[int, str, str] | None:
        return (500, "text/plain", "busy") if query.get("request") == "GetFeature" else None

    with FakeWFS([WFSType("a:places", moldova_rows(5))], fail=busy) as server:
        extract_wfs_catalog(
            f"{server.url}?token={MARKER}",
            tmp_path,
            options=WFSOptions(raw=True, retries=1, wfs_version=version),
        )
        assert any(query.get("token") == MARKER for query in server.requests)

    assert {"httpx", "geoparquet_io"} <= _loggers(every_record)
    assert MARKER not in every_record.text


def test_the_token_of_a_service_list_reaches_no_log(
    every_record: pytest.LogCaptureFixture,
) -> None:
    with FakeArcGIS([]) as server:
        list_services(f"{server.base}/arcgis/rest/services", token=MARKER)
        assert [query.get("token") for query in server.requests] == [MARKER]

    assert "httpx" in _loggers(every_record)
    assert MARKER not in every_record.text


def test_a_key_in_a_metadata_url_reaches_no_log(every_record: pytest.LogCaptureFixture) -> None:
    with FakeArcGIS([]) as server:
        fetch_metadata_record(f"{server.base}/csw?token={MARKER}")
        assert [query.get("token") for query in server.requests] == [MARKER]

    assert "urllib3.connectionpool" in _loggers(every_record)
    assert MARKER not in every_record.text


def _log(message: str, *args: object) -> logging.LogRecord:
    """Return the record that a client logger makes for ``message``."""
    logger = logging.getLogger("any.client.alone")
    logger.propagate = False
    handler = BufferingHandler(capacity=9)
    logger.addHandler(handler)
    try:
        logger.warning(message, *args)
    finally:
        logger.removeHandler(handler)
    return handler.buffer[0]


@pytest.mark.parametrize(
    ("url", "text", "clean"),
    [
        ("https://h/?token=a%2Fb%3D", "/w?b=2&token=a%2Fb%3D&a=1", "/w?b=2&token=***&a=1"),
        ("https://h/?token=a%2Fb%3D", "GET a/b= a%252fb%253D", "GET *** ***"),
        ("https://h/?token=a+bc", "a+bc a%20bc a bc", "*** *** ***"),
        ("https://u:p%40wx@h/", "https://u:p%40wx@h/ p@wx", "https://u:***@h/ ***"),
        ("https://key@h/", "https://key@h/", "https://***@h/"),
        ("https://h/?next=%2Fw%3Ftoken%3Dabc", "token=abc", "token=***"),
        ("https://h/?token=abcdef", "url=/w?token=abcd...", "url=/w?token=***..."),
        ("https://h/?token=a%2Fbcdef", "%3Dx=a%2Fb%2...", "%3Dx=***..."),
        ("https://h/?token=abcdef", "/t?key=fr.json&b=2&sig=o", "/t?key=fr.json&b=2&sig=o"),
        ("https://h/?token=a", "GET /a/data?token=a&x=ab", "GET /a/data?token=***&x=ab"),
        ("https://h/?key=1", "HTTP/1.1 n=10 k%3D1 k%253D1", "HTTP/1.1 n=10 k%3D*** k%253D***"),
        ("https://u@h/", "url https://u@h/ u%40h", "url https://***@h/ ***%40h"),
        ("https://h/?token=abc", "=abcd...", "=abcd..."),
        ("https://h:port/", "https://h:port/", "https://h:port/"),
        ("https://[h/?token=abc", "text", "text"),
    ],
)
def test_only_a_credential_of_the_run_is_masked(url: str, text: str, clean: str) -> None:
    with redacted_logs(url):
        assert _log("%s", text).getMessage() == clean


@pytest.mark.parametrize("text", ["ab12" * 800, "ab12" * 800 + "...", "=abc" * 800 + "..."])
def test_the_time_of_a_long_record_grows_with_its_length(text: str) -> None:
    with redacted_logs("https://u:abca@h.example/?token=ab13"):
        assert growth(lambda value: _log("%s", value), text) < LINEAR


@pytest.mark.parametrize("discover", [discover_layers, list_layers])
def test_the_token_of_a_wfs_discovery_reaches_no_log(
    every_record: pytest.LogCaptureFixture, discover: Callable[[str], object]
) -> None:
    with FakeWFS([WFSType("a:places", moldova_rows(5))]) as server:
        discover(f"{server.url}?token={MARKER}")
        assert any(query.get("token") == MARKER for query in server.requests)

    assert MARKER not in every_record.text
    assert "***" in every_record.text


def test_a_credential_option_is_masked() -> None:
    with redacted_logs("https://h.example/", MARKER, None):
        assert _log(f"got {MARKER}").getMessage() == "got ***"


def test_a_record_without_a_credential_is_unchanged() -> None:
    with redacted_logs(f"https://h.example/?token={MARKER}"):
        record = _log("%d rows", 5)

    assert (record.msg, record.args) == ("%d rows", (5,))


def test_a_bad_format_string_does_not_raise() -> None:
    with redacted_logs(f"https://h.example/?token={MARKER}"):
        record = _log("%d %d", 1)

    assert (record.msg, record.args) == ("%d %d", (1,))


@pytest.mark.parametrize("credential", [MARKER, "other-value"])
def test_only_a_traceback_with_a_credential_loses_its_exception(
    caplog: pytest.LogCaptureFixture, credential: str
) -> None:
    with redacted_logs("https://h.example/", credential):
        try:
            raise ValueError(f"No answer from https://h.example/wfs?token={MARKER}")
        except ValueError:
            logging.getLogger("any.client").exception("Request %d failed", 1)

    record = caplog.records[0]
    assert record.getMessage() == "Request 1 failed"
    masked = credential == MARKER
    assert (record.exc_info is None) == masked
    assert ("token=***" in caplog.text, MARKER in caplog.text) == (masked, not masked)


def test_the_masking_ends_with_the_last_extraction() -> None:
    before = logging.getLogRecordFactory()
    first = redacted_logs("https://h.example/?token=first-one")
    second = redacted_logs("https://h.example/?token=second-one")
    first.__enter__()
    second.__enter__()
    first.__exit__(None, None, None)
    assert _log("first-one second-one").getMessage() == "first-one ***"
    second.__exit__(None, None, None)
    assert logging.getLogRecordFactory() is before


def test_the_masking_ends_after_an_error() -> None:
    before = logging.getLogRecordFactory()
    with pytest.raises(ZeroDivisionError), redacted_logs("https://h.example/"):
        _ = 1 / 0

    assert logging.getLogRecordFactory() is before


def test_a_worker_that_outlives_the_run_stays_masked() -> None:
    run = redacted_logs("https://h.example/", MARKER)
    run.__enter__()
    worker = still_redacted_logs()
    worker.__enter__()
    run.__exit__(None, None, None)
    late = _log(MARKER).getMessage()
    worker.__exit__(None, None, None)

    assert (late, _log(MARKER).getMessage()) == ("***", MARKER)


def test_a_factory_that_the_application_sets_during_a_run_stays() -> None:
    before = logging.getLogRecordFactory()

    try:
        with redacted_logs("https://h.example/", MARKER):
            wrapped = logging.getLogRecordFactory()

            def make(*args: object, **kwargs: object) -> logging.LogRecord:
                return wrapped(*args, **kwargs)

            logging.setLogRecordFactory(make)
        assert logging.getLogRecordFactory() is make
        assert _log(MARKER).getMessage() == MARKER
        with redacted_logs("https://h.example/", MARKER):
            assert _log(MARKER).getMessage() == "***"
        assert logging.getLogRecordFactory() is make
    finally:
        logging.setLogRecordFactory(before)


@pytest.mark.parametrize("kind", ["arcgis", "wfs"])
def test_an_error_of_an_extract_has_no_credential(tmp_path: Path, kind: str) -> None:
    """Port 9 refuses the connection, and the client error quotes the request URL."""
    url = "http://127.0.0.1:9/arcgis/rest/services/a/FeatureServer"
    runs: dict[str, Callable[[], object]] = {
        "arcgis": lambda: extract_arcgis_catalog(
            url, tmp_path, options=ArcGISOptions(raw=True, retries=1, token=MARKER)
        ),
        "wfs": lambda: extract_wfs_catalog(
            f"{url}?token={MARKER}", tmp_path, options=WFSOptions(raw=True, retries=1)
        ),
    }
    with pytest.raises((ArcGISDiscoveryError, WFSDiscoveryError), match=r"127\.0\.0\.1") as caught:
        runs[kind]()

    assert MARKER not in "".join(traceback.format_exception(caught.value))


def test_the_message_of_an_arcgis_server_has_no_credential() -> None:
    body = {"error": {"code": 400, "message": f"Bad URL https://h.example/q?token={MARKER}"}}
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=body))

    with pytest.raises(ArcGISDiscoveryError, match=r"Bad URL https://h\.example/q") as caught:
        ArcGISClient(retries=1, transport=transport).get_json("https://h.example/arcgis")

    assert MARKER not in str(caught.value)
