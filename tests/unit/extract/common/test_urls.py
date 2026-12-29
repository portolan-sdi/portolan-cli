"""Tests for the query-merge helper and the published-string sanitizer."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import pytest

from portolan_cli.extract.common.urls import (
    WFS_REQUEST_PARAMS,
    merge_query,
    redact_credentials,
    sanitize_published_string,
)
from portolan_cli.utils import mask_credentials
from tests.support.growth import LINEAR, growth

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.unit


class TestMergeQuery:
    def test_override_replaces_a_parameter_of_any_case(self) -> None:
        url = "https://h.example/geoserver/wfs?SERVICE=WFS&request=GetCapabilities&apikey=SECRET"

        merged = merge_query(url, {"service": "WFS", "request": "GetFeature", "typename": "ws:lyr"})

        assert merged == (
            "https://h.example/geoserver/wfs?apikey=SECRET&service=WFS"
            "&request=GetFeature&typename=ws%3Alyr"
        )

    def test_drop_removes_wfs_request_parameters_of_any_case(self) -> None:
        url = "https://h.example/geoserver/wfs?apikey=k%2B1&typeNames=x&OUTPUTFORMAT=json"

        merged = merge_query(url, {"service": "WMS"}, drop=WFS_REQUEST_PARAMS)

        assert merged == "https://h.example/geoserver/wfs?apikey=k%2B1&service=WMS"

    def test_path_is_kept(self) -> None:
        assert merge_query("https://h.example/a/b", {"f": "json"}) == "https://h.example/a/b?f=json"


class TestSanitizePublishedString:
    @pytest.mark.parametrize(
        "name",
        [
            "token",
            "api_key",
            "apikey",
            "KEY",
            "access_token",
            "signature",
            "sig",
            "authkey",
            "X-Goog-Signature",
            "subscription-key",
        ],
    )
    def test_credential_parameter_is_removed(self, name: str) -> None:
        url = f"https://h.example/wfs?service=WFS&{name}=SECRET&typename=a"

        assert sanitize_published_string(url) == "https://h.example/wfs?service=WFS&typename=a"

    def test_userinfo_is_removed(self) -> None:
        assert (
            sanitize_published_string("https://user:pw@h.example:8080/wfs?service=WFS")
            == "https://h.example:8080/wfs?service=WFS"
        )

    def test_url_without_credentials_is_unchanged(self) -> None:
        url = "https://h.example/arcgis/rest/services/X/FeatureServer/0"

        assert sanitize_published_string(url) == url

    @pytest.mark.parametrize(
        "value",
        [
            "file:///tmp/catalog/data.geojson",
            "sqlite:////tmp/tmp.4EuYh4nkoq/c/.portolan/iceberg.db",
            "/home/user/catalog/.portolan/iceberg.db",
            "C:\\Users\\me\\catalog",
            "C:/Users/me/catalog",
        ],
    )
    def test_local_location_is_refused(self, value: str) -> None:
        assert sanitize_published_string(value) is None

    def test_plain_text_is_unchanged(self) -> None:
        assert sanitize_published_string("City of Philadelphia") == "City of Philadelphia"

    def test_url_inside_text_loses_its_credential(self) -> None:
        text = "Error page from https://u:pw@h.example/wfs?authkey=SECRET&n=1: blocked. See /tmp/x"

        assert sanitize_published_string(text) == (
            "Error page from https://h.example/wfs?n=1: blocked. See /tmp/x"
        )

    def test_url_inside_text_without_credential_is_unchanged(self) -> None:
        text = "Layer roads at https://h.example/MapServer/0?f=json&a=b%2Fc: HTTP 500"

        assert sanitize_published_string(text) == text


class TestRedactCredentials:
    def test_relative_request_url_loses_its_credential(self) -> None:
        """A requests error quotes the path and query of the request, with no host."""
        text = (
            "HTTPConnectionPool(host='h.example', port=80): Max retries exceeded with url: "
            "/geoserver/wfs?api_key=SECRET&service=WFS (Caused by NewConnectionError())"
        )

        assert redact_credentials(text) == (
            "HTTPConnectionPool(host='h.example', port=80): Max retries exceeded with url: "
            "/geoserver/wfs?service=WFS (Caused by NewConnectionError())"
        )

    def test_text_that_starts_with_a_local_path_keeps_the_path(self) -> None:
        """A message is not a published value. Its local path stays, and the credential goes."""
        text = "/tmp/out/roads.parquet: fetch from https://h.example/wfs?token=SECRET failed"

        assert redact_credentials(text) == (
            "/tmp/out/roads.parquet: fetch from https://h.example/wfs failed"
        )

    @pytest.mark.parametrize(
        ("text", "clean"),
        [
            (
                "Invalid Carto URL (missing scheme): phl.carto.com/api/v2/sql?api_key=K",
                "Invalid Carto URL (missing scheme): phl.carto.com/api/v2/sql?api_key=***",
            ),
            ("host/x?a=1&TOKEN=abc&b=2", "host/x?a=1&TOKEN=***&b=2"),
            ("see 'h/x?X-Amz-Signature=f00'", "see 'h/x?X-Amz-Signature=***'"),
            ("host/x?a=1;token=abc", "host/x?a=1;token=***"),
            ("host/x?a=1&amp;token=abc&amp;b=2", "host/x?a=1&amp;token=***&amp;b=2"),
        ],
    )
    def test_credential_without_scheme_or_slash_loses_its_value(
        self, text: str, clean: str
    ) -> None:
        """A credential parameter goes wherever it stands, also in a URL with no scheme."""
        assert redact_credentials(text) == clean

    def test_local_path_without_query_is_unchanged(self) -> None:
        assert redact_credentials("/home/user/catalog/.portolan") == "/home/user/catalog/.portolan"

    def test_malformed_url_does_not_raise_and_loses_its_credential(self) -> None:
        """An error message can quote a URL that urlparse rejects (roborev 724)."""
        text = "Server said: http://user:pw@[bad/x?token=SECRET failed"

        redacted = redact_credentials(text)

        assert redacted == "Server said: http://[bad/x?token=*** failed"

    @pytest.mark.parametrize(
        ("text", "clean"),
        [
            ("GET https://alice:hun'ter2@h.example/x failed", "GET https://h.example/x failed"),
            ('GET https://alice:hun"ter2@h.example/x failed', "GET https://h.example/x failed"),
            ("GET https://alice:hun`ter2@h.example/x failed", "GET https://h.example/x failed"),
            ('url="https://alice:hun\'ter2@h.example/x"', 'url="https://h.example/x"'),
            ("'https://alice:hun\"ter2@h.example/x'", "'https://h.example/x'"),
            ("'https://alice:hun'ter2@h.example/x'", "'https://h.example/x'"),
            ('"https://alice:hun"ter2@h.example/x"', '"https://h.example/x"'),
            ("Failed 'https://al'ice:pw@h.example/x'", "Failed 'https://h.example/x'"),
            ("'https://alice:12'34@h.example/x'", "'https://h.example/x'"),
            ("'https://alice:12',secret@h.example/x'", "'https://h.example/x'"),
            ("'https://us',er:pw@h.example/x'", "'https://h.example/x'"),
            ("'https://secret'token@h.example/x'", "'https://h.example/x'"),
            ("'https://secret'-token@h.example/x'", "'https://h.example/x'"),
            ("'https://secret'.token@h.example/x'", "'https://h.example/x'"),
            # A host and port before a quote look like a user and password, so they go too.
            ("'https://h.example:443',bob@example.com", "'https://example.com"),
            ("1https://alice:pw@h.example/x", "1https://h.example/x"),
            ("x" * 70 + "https://alice:pw@h.example/x", "x" * 70 + "https://h.example/x"),
        ],
    )
    def test_userinfo_with_a_quote_loses_its_credential(self, text: str, clean: str) -> None:
        """A quote ends a URL in free text, but the userinfo before the @ still goes."""
        assert redact_credentials(text) == clean

    @pytest.mark.parametrize(
        "text",
        [
            "'https://h.example/x' failed for bob@example.com",
            "'https://h.example','bob@example.com'",
            '"https://h.example",bob@example.com',
            "`https://h.example`,bob@example.com",
            "fetch https://h.example failed, mail ops@example.com",
        ],
    )
    def test_quoted_url_before_an_address_is_unchanged(self, text: str) -> None:
        """A quote that closes a quoted URL ends it, so a later @ is not its userinfo."""
        assert redact_credentials(text) == text

    @pytest.mark.parametrize("suffix", [",bob@example.com", ",'bob@example.com'"])
    def test_quoted_url_with_a_login_keeps_the_separate_address(self, suffix: str) -> None:
        text = f"'https://user:p@ssword@h.example'{suffix}"
        clean = f"'https://h.example'{suffix}"
        assert redact_credentials(text) == clean
        assert mask_credentials(text) == clean

    @pytest.mark.parametrize("suffix", ["/x'", "'"])
    def test_a_quote_and_comma_inside_a_login_do_not_end_the_url(self, suffix: str) -> None:
        text = f"'https://user:p@ss',word@h.example{suffix}"
        clean = f"'https://h.example{suffix}"
        assert redact_credentials(text) == clean
        assert mask_credentials(text) == clean


@pytest.mark.parametrize(
    "text",
    [
        "a" * 200_000,
        "a://" + "x" * 200_000,
        "1a" * 100_000,
        "'a://x:" + "'" * 200_000,
        "a://b" * 40_000,
    ],
    ids=["letters", "one-scheme", "digit-letter", "quotes", "many-schemes"],
)
def test_redaction_takes_linear_time_on_a_long_input(text: str) -> None:
    """A scheme scan has a bounded length, so no input makes the regexes quadratic.

    A quadratic scan of these inputs takes more than 30 seconds, so the bound leaves a wide margin.
    """
    start = time.perf_counter()
    redact_credentials(text)
    assert time.perf_counter() - start < 5


@pytest.mark.parametrize(
    ("redact", "length"), [(redact_credentials, 4_000), (mask_credentials, 40_000)]
)
@pytest.mark.parametrize(
    "part",
    [
        "ab12",
        "=/",
        "(/",
        "%3A%2F%2Fu",
        "%3A//u%40",
        "%25",
        "?token=a&",
        "a://b:",
        "a://b@/",
        "&#38;",
        "https://outer/?url=http://inner/https://u:p@ss'word@h&email=ops@example.com ",
    ],
)
def test_the_time_of_a_redaction_grows_with_the_length(
    redact: Callable[[str], str], length: int, part: str
) -> None:
    assert growth(redact, part * (length // len(part))) < LINEAR


@pytest.mark.parametrize(
    "text",
    [
        "url: /proxy/https://{}h.example/x",
        "url: /proxy/https://{}h.example/x?size=1",
        "url: /proxy?url=https://{}h.example/x",
        "https://a.example/proxy?url=https://{}h.example/x",
    ],
)
def test_a_login_with_an_at_sign_in_a_nested_url_is_removed(text: str) -> None:
    assert redact_credentials(text.format("user:p@ss@")) == text.format("")


def test_a_path_before_a_path_with_a_query_loses_only_the_credential() -> None:
    assert redact_credentials("=/a=/b /c?token=K&x=1 /d") == "=/a=/b /c?x=1 /d"


def test_a_credential_in_an_encoded_url_is_masked_in_place() -> None:
    text = '<x href="https://h.example/proxy?url=https%3A%2F%2Fh%2Ficon.png%3Ftoken%3DSECRET%26size%3D1"/>'

    assert mask_credentials(text) == text.replace("SECRET", "***")
    assert mask_credentials("/sql?token=SECRET%26SECRET&size=1") == "/sql?token=***&size=1"


@pytest.mark.parametrize(
    ("text", "clean"),
    [
        ("next=https%3A%2F%2Fu%3Apw%40h.example%2Fwfs", "next=https%3A%2F%2Fh.example%2Fwfs"),
        ("next=https%253a%252f%252fu%253apw%2540h", "next=https%253a%252f%252fh"),
        ("next=https%3A//u%3Apw%40h/wfs", "next=https%3A//h/wfs"),
        ("next=https%3A//h/a%40b", "next=https%3A//h/a%40b"),
        ("next=https%3A%2F%2Fh%2Fa%40b", "next=https%3A%2F%2Fh%2Fa%40b"),
        ("next=https%3A%2F%2Fh&mail=a%40b", "next=https%3A%2F%2Fh&mail=a%40b"),
    ],
)
def test_the_login_of_an_encoded_url_is_removed(text: str, clean: str) -> None:
    assert redact_credentials(text) == clean
    assert mask_credentials(text) == clean
