"""Tests for style extraction orchestration.

Tests the high-level API for extracting styles from WMS and ESRI endpoints.
"""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.extract.common.styles import (
    ExtractedStyle,
    StyleExtractionError,
    _build_wms_getstyles_url,
    _write_source_sld,
    extract_esri_style,
    extract_wms_style,
)

from .converters.sld_builders import both, document, equal, line, rule

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.unit


def _as_references(text: str) -> str:
    return "".join(f"&#{ord(character)};" for character in text)


class TestWMSErrorsKeepNoKey:
    """An error or a warning about a WMS request names the service, not its key."""

    URL = "https://h.example/geoserver/wms?apikey=SECRET&service=WMS"
    CLEAN = "https://h.example/geoserver/wms?service=WMS"

    @staticmethod
    def _refuse(url: str, timeout: float) -> Any:
        raise httpx.ConnectError(f"refused: {url}")

    def test_getstyles_transport_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from portolan_cli.extract.common.styles import _fetch_wms_style

        monkeypatch.setattr("portolan_cli.extract.common.styles._guarded_get", self._refuse)

        with pytest.raises(StyleExtractionError) as caught:
            _fetch_wms_style(self.URL)

        assert str(caught.value) == f"WMS GetStyles request failed: refused: {self.CLEAN}"

    def test_getstyles_error_page(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from portolan_cli.extract.common.styles import _fetch_wms_style

        page = f"<ServiceException>Bad request {self.URL}</ServiceException>"
        monkeypatch.setattr(
            "portolan_cli.extract.common.styles._guarded_get",
            lambda url, timeout: httpx.Response(
                200, text=page, headers={"content-type": "text/plain"}
            ),
        )

        with pytest.raises(StyleExtractionError) as caught:
            _fetch_wms_style(self.URL)

        assert str(caught.value) == (
            f"WMS GetStyles returned error: <ServiceException>Bad request {self.CLEAN}"
            "</ServiceException>"
        )

    def test_legend_warning(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        from portolan_cli.extract.common.styles import _fetch_wms_legend

        monkeypatch.setattr("portolan_cli.extract.common.styles._guarded_get", self._refuse)

        assert _fetch_wms_legend(self.URL) is None
        assert caplog.messages == [f"WMS GetLegendGraphic request failed: refused: {self.CLEAN}"]


class TestRejectCredentialBearingHTTPURL:
    """Tests for the plain-HTTP credential guard (security review)."""

    def test_rejects_http_url_with_apikey(self) -> None:
        """A plain-HTTP URL with an apikey is refused."""
        from portolan_cli.extract.common.styles import (
            StyleExtractionError,
            _reject_credential_bearing_http_url,
        )

        with pytest.raises(StyleExtractionError, match="non-HTTPS"):
            _reject_credential_bearing_http_url("http://example.com/wms?apikey=SECRET123")

    def test_error_message_does_not_leak_the_key(self) -> None:
        """The raised error redacts the query string."""
        from portolan_cli.extract.common.styles import (
            StyleExtractionError,
            _reject_credential_bearing_http_url,
        )

        with pytest.raises(StyleExtractionError) as exc_info:
            _reject_credential_bearing_http_url("http://example.com/wms?apikey=SECRET123")

        assert "SECRET123" not in str(exc_info.value)

    def test_allows_https_url_with_apikey(self) -> None:
        """An HTTPS URL with an apikey is allowed."""
        from portolan_cli.extract.common.styles import _reject_credential_bearing_http_url

        _reject_credential_bearing_http_url("https://example.com/wms?apikey=SECRET123")

    def test_allows_http_url_without_credential_params(self) -> None:
        """A plain-HTTP URL without a credential-like param is allowed."""
        from portolan_cli.extract.common.styles import _reject_credential_bearing_http_url

        _reject_credential_bearing_http_url("http://example.com/wms?service=WMS&layers=test")


class TestBuildWMSGetStylesURL:
    """Tests for WMS URL construction."""

    def test_geoserver_wfs_to_wms(self) -> None:
        """GeoServer WFS URL converts to WMS GetStyles."""
        wfs_url = "https://geonode.example.com/geoserver/wfs"
        result = _build_wms_getstyles_url(wfs_url, "geonode:layer")

        assert "/wms?" in result
        assert "service=WMS" in result
        assert "request=GetStyles" in result
        assert "layers=geonode%3Alayer" in result or "layers=geonode:layer" in result

    def test_geoserver_ows_to_wms(self) -> None:
        """GeoServer OWS URL converts to WMS."""
        wfs_url = "https://example.com/geoserver/ows?service=WFS"
        result = _build_wms_getstyles_url(wfs_url, "layer")

        assert "/wms?" in result
        assert "request=GetStyles" in result

    def test_preserves_host_and_path(self) -> None:
        """Host and base path are preserved."""
        wfs_url = "https://geonode.pergamino.gob.ar/geoserver/wfs"
        result = _build_wms_getstyles_url(wfs_url, "test")

        assert "geonode.pergamino.gob.ar" in result
        assert "/geoserver/wms" in result

    def test_preserves_extra_query_params(self) -> None:
        wfs_url = "https://example.com/geoserver/wfs?apikey=YOUR_API_KEY"
        result = _build_wms_getstyles_url(wfs_url, "geonode:layer")

        assert "apikey=YOUR_API_KEY" in result
        assert "request=GetStyles" in result

    def test_new_params_override_same_named_wfs_params(self) -> None:
        """New WMS parameters override same-named parameters from the WFS URL."""
        wfs_url = "https://example.com/geoserver/wfs?service=WFS&request=GetCapabilities"
        result = _build_wms_getstyles_url(wfs_url, "layer")

        assert "service=WMS" in result
        assert "request=GetStyles" in result
        assert "GetCapabilities" not in result
        assert "service=WFS" not in result

    def test_wfs_request_params_do_not_reach_wms_urls(self) -> None:
        from portolan_cli.extract.common.styles import _build_wms_getlegendgraphic_url

        wfs_url = "https://h.example/geoserver/wfs?apikey=k%2B1&typeNames=x&outputFormat=json"

        assert _build_wms_getstyles_url(wfs_url, "ws:lyr") == (
            "https://h.example/geoserver/wms?apikey=k%2B1&service=WMS&version=1.1.1"
            "&request=GetStyles&layers=ws%3Alyr"
        )
        assert _build_wms_getlegendgraphic_url(wfs_url, "ws:lyr") == (
            "https://h.example/geoserver/wms?apikey=k%2B1&service=WMS&version=1.1.1"
            "&request=GetLegendGraphic&layer=ws%3Alyr&format=image%2Fpng"
        )


class TestFetchWMSStyle:
    """Tests for WMS style fetching."""

    def test_raises_for_http_url_with_apikey(self) -> None:
        """A plain-HTTP URL with an apikey is refused before any request is sent."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import StyleExtractionError, _fetch_wms_style

        with (
            patch("portolan_cli.extract.common.styles.httpx.Client") as mock_client,
            pytest.raises(StyleExtractionError, match="non-HTTPS"),
        ):
            _fetch_wms_style("http://example.com/wms?apikey=SECRET123")

        mock_client.assert_not_called()


class TestExtractWMSStyle:
    """Tests for WMS style extraction."""

    @pytest.fixture
    def sample_sld(self) -> str:
        """Simple SLD for testing."""
        return """<?xml version="1.0" encoding="UTF-8"?>
        <sld:StyledLayerDescriptor xmlns:sld="http://www.opengis.net/sld">
            <sld:NamedLayer>
                <sld:Name>test</sld:Name>
                <sld:UserStyle>
                    <sld:Name>test</sld:Name>
                    <sld:FeatureTypeStyle>
                        <sld:Rule>
                            <sld:PolygonSymbolizer>
                                <sld:Fill>
                                    <sld:CssParameter name="fill">#ff0000</sld:CssParameter>
                                </sld:Fill>
                            </sld:PolygonSymbolizer>
                        </sld:Rule>
                    </sld:FeatureTypeStyle>
                </sld:UserStyle>
            </sld:NamedLayer>
        </sld:StyledLayerDescriptor>
        """

    def test_extracts_and_writes_style(self, tmp_path: Path, sample_sld: str) -> None:
        """Successfully extracts SLD and writes Mapbox GL JSON."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with patch("portolan_cli.extract.common.styles._fetch_wms_style") as mock_fetch:
            mock_fetch.return_value = sample_sld.encode()

            result = extract_wms_style(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
            )

        assert result is not None
        assert result.path is not None
        assert result.path.exists()
        assert result.source_format == "sld"

        # Verify written JSON is valid Mapbox GL
        style = json.loads(result.path.read_text())
        assert style["version"] == 8
        assert len(style["layers"]) >= 1

    def test_does_not_log_api_key(
        self, tmp_path: Path, sample_sld: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An apikey on the WFS URL never reaches the debug log (security review)."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with (
            caplog.at_level("DEBUG", logger="portolan_cli.extract.common.styles"),
            patch("portolan_cli.extract.common.styles._fetch_wms_style") as mock_fetch,
        ):
            mock_fetch.return_value = sample_sld.encode()

            extract_wms_style(
                wfs_url="https://example.com/geoserver/wfs?apikey=SECRET123",
                layer_name="test",
                collection_path=collection_path,
            )

        assert "SECRET123" not in caplog.text

    def test_returns_none_on_fetch_failure(self, tmp_path: Path) -> None:
        """Returns None when WMS request fails."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with patch("portolan_cli.extract.common.styles._fetch_wms_style") as mock_fetch:
            mock_fetch.side_effect = StyleExtractionError("Connection failed")

            result = extract_wms_style(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
            )

        assert result is None

    def test_strips_workspace_prefix(self, tmp_path: Path, sample_sld: str) -> None:
        """Workspace prefix like 'geonode:' is stripped for source-layer."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with patch("portolan_cli.extract.common.styles._fetch_wms_style") as mock_fetch:
            mock_fetch.return_value = sample_sld.encode()

            result = extract_wms_style(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="geonode:mylayer",
                collection_path=collection_path,
            )

        assert result is not None
        assert result.path is not None
        style = json.loads(result.path.read_text())
        # source-layer should be "mylayer" (stripped prefix), not "geonode:mylayer"
        assert style["layers"][0]["source-layer"] == "mylayer"


class TestSourceSLD:
    """The publisher's SLD stays beside the converted style, and each loss is listed."""

    URL = "https://example.com/geoserver/wfs"

    @staticmethod
    def _extract(collection: Path, sld: bytes, monkeypatch: pytest.MonkeyPatch) -> ExtractedStyle:
        monkeypatch.setattr(
            "portolan_cli.extract.common.styles._guarded_get",
            lambda url, timeout: httpx.Response(
                200, content=sld, headers={"content-type": "application/vnd.ogc.sld+xml"}
            ),
        )
        result = extract_wms_style(TestSourceSLD.URL, "ws:roads", collection)
        assert result is not None
        return result

    def test_keeps_the_bytes_of_the_sld(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sld = '<?xml version="1.0" encoding="ISO-8859-1"?>' + document(
            rule(line("#ff0000"), equal("uso", "año"))
        )

        result = self._extract(tmp_path, sld.encode("latin-1"), monkeypatch)

        assert (tmp_path / "styles" / "default.sld").read_bytes() == sld.encode("latin-1")
        assert result.path is not None
        style = json.loads(result.path.read_text(encoding="utf-8"))
        assert style["layers"][0]["filter"] == ["==", ["to-string", ["get", "uso"]], "año"]
        assert "metadata" not in style

    @pytest.mark.parametrize("encoding", ["utf-8", "utf-16"])
    @pytest.mark.parametrize(
        ("query", "kept"),
        [
            ("?apikey=SECRET", "?apikey=***"),
            ("?size=2&amp;apikey=SECRET", "?size=2&amp;apikey=***"),
            ("?apikey=SECRET&amp;size=2&#38;Token=SECRET", "?apikey=***&amp;size=2&#38;Token=***"),
            ("?size=2&#x26;a=b", "?size=2&#x26;a=b"),
            ("?apikey=SEC]RET&amp;size=2", "?apikey=***&amp;size=2"),
            ("?apikey=SECRET&lt;/a&gt;", "?apikey=***&lt;/a&gt;"),
            ("?apikey=&#83;EC&#82;ET&amp;size=2", "?apikey=***&amp;size=2"),
            ("?apikey=SEC&#x52;ET&#38;size=2", "?apikey=***&#38;size=2"),
            ("?apikey=SECRET&#224;&#xE0;&#x3C;b", "?apikey=***&#x3C;b"),
            ("?api&#107;ey&#61;SECRET", "?api&#107;ey&#61;***"),
            ("?apikey=SECRET&#93;&#93;>", "?apikey=***&#93;&#93;>"),
            ("?apikey=SEC&#160;RET&#32;b", "?apikey=***&#32;b"),
            ("?size=&#50;&amp;a=b", "?size=&#50;&amp;a=b"),
        ],
    )
    def test_drops_a_credential_from_a_url_in_the_sld(
        self, query: str, kept: str, encoding: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def sld(query: str) -> bytes:
            icon = f'<ExternalGraphic><OnlineResource href="https://h.example/i.png{query}"/>'
            body = f"<PointSymbolizer><Graphic>{icon}</ExternalGraphic></Graphic></PointSymbolizer>"
            return document(rule(body)).encode(encoding)

        self._extract(tmp_path, sld(query), monkeypatch)

        assert (tmp_path / "styles" / "default.sld").read_bytes() == sld(kept)

    @pytest.mark.parametrize(
        "login",
        [
            "u:SEC&#82;ET@",
            "u:SECR&#224;ET@",
            "u:SEC&#39;RE&#x26;T@",
            "u:SEC&#160;R&#60;ET@",
            "u&#58;SECRET&#64;",
        ],
    )
    def test_drops_a_login_with_a_character_reference(self, login: str, tmp_path: Path) -> None:
        kept = _write_source_sld(f"<a>https://{login}h.example/x</a>".encode(), tmp_path, "default")

        assert kept == b"<a>https://h.example/x</a>"

    @pytest.mark.parametrize(
        ("encoding", "mark"),
        [
            ("utf-8", ""),
            ("latin-1", ""),
            ("utf-16", ""),
            ("UTF-16BE", "\N{BOM}"),
            ("UTF-16LE", "\N{BOM}"),
            ("UTF-16BE", ""),
            ("UTF-16LE", ""),
        ],
    )
    def test_a_mask_does_not_cut_a_character(
        self, encoding: str, mark: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The UTF-8 of a no-break space and of an accent can hold a byte that reads as a space."""

        def sld(login: str, value: str) -> bytes:
            title = f"<Title>https://{login}h.example/x?key={value} \N{NO-BREAK SPACE}año</Title>"
            head = f'<?xml version="1.0" encoding="{encoding}"?>'
            return (mark + head + document(rule(title + line("#ff0000")))).encode(encoding)

        result = self._extract(tmp_path, sld("u:p\u00e0ss@", "SEC\u00e0RET"), monkeypatch)

        assert (tmp_path / "styles" / "default.sld").read_bytes() == sld("", "***")
        assert result.path is not None

    @given(
        before=st.dictionaries(st.sampled_from("abc"), st.text("xyz019", min_size=1)),
        private=st.text("SECRT]._-:@\u00e0\u00c5", min_size=1).map(lambda text: f"SECRET{text}"),
        after=st.dictionaries(st.sampled_from("def"), st.text("xyz019", min_size=1)),
        ampersand=st.sampled_from(["&", "&amp;", "&#38;", "&amp;amp;"]),
        spell=st.sampled_from([str, _as_references]),
        wrap=st.sampled_from(["{}", "<![CDATA[{}]]>", "<!--{}-->", '<a href="{}"/>']),
    )
    def test_only_the_credential_changes_in_the_kept_sld(
        self,
        before: dict[str, str],
        private: str,
        after: dict[str, str],
        ampersand: str,
        spell: Callable[[str], str],
        wrap: str,
    ) -> None:
        """This holds for text, CDATA, comments, and attributes, however the ampersand is written."""

        def sld(login: str, value: str) -> bytes:
            parameters = {**before, "token": value, **after}
            query = ampersand.join(f"{name}={text}" for name, text in parameters.items())
            return wrap.format(f"https://{login}h.example/i.png?{query}").encode()

        with TemporaryDirectory() as folder:
            _write_source_sld(
                sld(f"{spell(f'me:{private}')}@", spell(private)), Path(folder), "default"
            )
            kept = (Path(folder) / "styles" / "default.sld").read_bytes()

        assert kept == sld("", "***")

    def test_the_style_and_its_warnings_hold_no_credential(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A warning quotes the title of a rule, and the style file lists the warning."""
        title = "<Title>https://u:SECRET@h.example/x?a=1&amp;token=SECRET</Title>"
        sld = document(rule(title + "<RasterSymbolizer/>" + line("#ff0000")))

        result = self._extract(tmp_path, sld.encode(), monkeypatch)

        assert result.path is not None
        assert len(result.warnings) == 1
        assert "https://h.example/x" in result.warnings[0]
        assert "SECRET" not in result.path.read_text() + str(result.warnings) + caplog.text

    @pytest.mark.parametrize(
        ("kinds", "lossy"),
        [
            (["Point"], False),
            (["Point Z", "MultiPolygon"], True),
            (["Point", "MultiPolygon", "GeometryCollection"], True),
            (["GeometryCollection"], False),
            ([], False),
        ],
    )
    def test_a_mark_on_polygons_in_the_data_is_reported(
        self, kinds: list[str], lossy: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        geo = {"primary_column": "geometry", "columns": {"geometry": {"geometry_types": kinds}}}
        table = pa.table({"geometry": pa.array([b""])})
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
        pq.write_table(table, tmp_path / "roads.parquet")
        mark = "<Mark><WellKnownName>circle</WellKnownName></Mark>"
        sld = document(rule(f"<PointSymbolizer><Graphic>{mark}</Graphic></PointSymbolizer>"))

        result = self._extract(tmp_path, sld.encode(), monkeypatch)

        loss = "PointSymbolizer draws on point features only, and not on lines or polygons"
        assert result.warnings == [loss] * lossy

    def test_a_filter_on_a_timestamp_in_the_data_is_reported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        table = pa.table({"t": pa.array([0], pa.timestamp("ms")), "d": pa.array([0], pa.date32())})
        pq.write_table(table, tmp_path / "roads.parquet")
        test = both(equal("t", "2020-01-01T00:00:00Z"), equal("d", "2020-01-01"))

        result = self._extract(
            tmp_path, document(rule(line("#ff0000"), test)).encode(), monkeypatch
        )

        loss = "rule '1': the filter compares the time in column 't' as text, and can miss"
        assert result.warnings == [loss]

    def test_labels_follow_the_types_of_the_extracted_data(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        table = pa.table({"code": pa.array(["227"]), "size": pa.array([1], pa.int64())})
        pq.write_table(table, tmp_path / "roads.parquet")
        sld = document(
            rule(line("#ff0000"), equal("code", 227)), rule(line("#ff0000"), equal("size", 1))
        )

        result = self._extract(tmp_path, sld.encode(), monkeypatch)

        assert result.path is not None
        layers = json.loads(result.path.read_text())["layers"]
        assert [layer["filter"] for layer in layers] == [
            ["==", ["get", "code"], "227"],
            ["==", ["get", "size"], 1],
        ]

    def test_the_style_lists_what_it_lost(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sld = document(rule(line("#ff0000") + "<RasterSymbolizer/>"))

        result = self._extract(tmp_path, sld.encode(), monkeypatch)

        assert result.path is not None
        losses = ["rule '1': RasterSymbolizer is not supported"]
        assert result.warnings == losses
        metadata = json.loads(result.path.read_text())["metadata"]
        assert metadata == {"portolan:conversion_warnings": losses}

    def test_an_sld_that_nothing_converts_is_kept_and_reported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sld = document(rule("<RasterSymbolizer/>")).encode()

        result = self._extract(tmp_path, sld, monkeypatch)

        assert result.path is None
        assert result.warnings == [
            "The style is not converted: No valid symbolizers found in SLD rules; "
            "rule '1': RasterSymbolizer is not supported"
        ]
        assert [path.name for path in (tmp_path / "styles").iterdir()] == ["default.sld"]

    def test_an_sld_can_name_an_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sld = document(rule("<Title>ServiceException</Title>" + line("#ff0000")))

        assert self._extract(tmp_path, sld.encode(), monkeypatch).path is not None

    @pytest.mark.parametrize(
        "page",
        [
            b"<ServiceExceptionReport><ServiceException/></ServiceExceptionReport>",
            b"<ogc:ServiceExceptionReport/>",
            b'<ows:ExceptionReport xmlns:ows="http://www.opengis.net/ows"/>',
        ],
    )
    def test_an_xml_error_page_is_not_a_style(
        self, page: bytes, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "portolan_cli.extract.common.styles._guarded_get",
            lambda url, timeout: httpx.Response(
                200, content=page, headers={"content-type": "application/xml"}
            ),
        )

        assert extract_wms_style(self.URL, "roads", tmp_path) is None
        assert not (tmp_path / "styles").exists()


class TestExtractESRIStyle:
    """Tests for ESRI style extraction."""

    @pytest.fixture
    def sample_layer_json(self) -> dict[str, Any]:
        """Simple ESRI layer JSON with renderer."""
        return {
            "name": "TestLayer",
            "drawingInfo": {
                "renderer": {
                    "type": "simple",
                    "symbol": {
                        "type": "esriSFS",
                        "style": "esriSFSSolid",
                        "color": [255, 0, 0, 255],
                    },
                }
            },
        }

    def test_extracts_and_writes_style(
        self, tmp_path: Path, sample_layer_json: dict[str, Any]
    ) -> None:
        """Successfully extracts renderer and writes Mapbox GL JSON."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        result = extract_esri_style(sample_layer_json, collection_path)

        assert result is not None
        assert result.path is not None
        assert result.path.exists()
        assert result.source_format == "esri"

        # Verify written JSON is valid Mapbox GL
        style = json.loads(result.path.read_text())
        assert style["version"] == 8
        assert len(style["layers"]) >= 1
        assert style["layers"][0]["type"] == "fill"

    def test_returns_none_when_no_renderer(self, tmp_path: Path) -> None:
        """Returns None when layer has no drawingInfo."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        result = extract_esri_style({"name": "TestLayer"}, collection_path)

        assert result is None

    def test_uses_layer_name_as_source_layer(
        self, tmp_path: Path, sample_layer_json: dict[str, Any]
    ) -> None:
        """Layer name from JSON is used as source-layer."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        result = extract_esri_style(sample_layer_json, collection_path)

        assert result is not None
        assert result.path is not None
        style = json.loads(result.path.read_text())
        assert style["layers"][0]["source-layer"] == "TestLayer"

    def test_returns_none_on_unexpected_converter_error(
        self, tmp_path: Path, sample_layer_json: dict[str, Any]
    ) -> None:
        """Returns None when the renderer converter raises an unexpected exception."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with patch("portolan_cli.extract.common.styles.convert_esri_renderer") as mock_convert:
            mock_convert.side_effect = ValueError("Unexpected internal error")

            result = extract_esri_style(sample_layer_json, collection_path)

        assert result is None


_BLUE_FILL_LAYER: dict[str, Any] = {
    "name": "Test",
    "drawingInfo": {
        "renderer": {"type": "simple", "symbol": {"type": "esriSFS", "color": [0, 0, 255, 255]}}
    },
}


class TestStyleFileOutput:
    """Tests for style file writing."""

    def test_creates_styles_directory(self, tmp_path: Path) -> None:
        """styles/ directory is created if it doesn't exist."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        result = extract_esri_style(_BLUE_FILL_LAYER, collection_path)

        assert result is not None
        assert (collection_path / "styles").is_dir()
        assert result.path == collection_path / "styles" / "default.json"

    def test_custom_style_name(self, tmp_path: Path) -> None:
        """Custom style name is used for output file."""
        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        result = extract_esri_style(_BLUE_FILL_LAYER, collection_path, style_name="original")

        assert result is not None
        assert result.path is not None
        assert result.path.name == "original.json"


# Legend Extraction Tests


class TestBuildWMSGetLegendGraphicURL:
    """Tests for WMS GetLegendGraphic URL construction."""

    def test_geoserver_wfs_to_wms_legend(self) -> None:
        """GeoServer WFS URL converts to WMS GetLegendGraphic."""
        from portolan_cli.extract.common.styles import _build_wms_getlegendgraphic_url

        wfs_url = "https://geonode.example.com/geoserver/wfs"
        result = _build_wms_getlegendgraphic_url(wfs_url, "geonode:layer")

        assert "/wms?" in result
        assert "service=WMS" in result
        assert "request=GetLegendGraphic" in result
        assert "layer=geonode%3Alayer" in result or "layer=geonode:layer" in result
        assert "format=image%2Fpng" in result or "format=image/png" in result

    def test_geoserver_ows_to_wms_legend(self) -> None:
        """GeoServer OWS URL converts to WMS GetLegendGraphic."""
        from portolan_cli.extract.common.styles import _build_wms_getlegendgraphic_url

        wfs_url = "https://example.com/geoserver/ows?service=WFS"
        result = _build_wms_getlegendgraphic_url(wfs_url, "layer")

        assert "/wms?" in result
        assert "request=GetLegendGraphic" in result

    def test_preserves_host_and_path(self) -> None:
        """Host and base path are preserved."""
        from portolan_cli.extract.common.styles import _build_wms_getlegendgraphic_url

        wfs_url = "https://geonode.pergamino.gob.ar/geoserver/wfs"
        result = _build_wms_getlegendgraphic_url(wfs_url, "test")

        assert "geonode.pergamino.gob.ar" in result
        assert "/geoserver/wms" in result

    def test_preserves_extra_query_params(self) -> None:
        from portolan_cli.extract.common.styles import _build_wms_getlegendgraphic_url

        wfs_url = "https://example.com/geoserver/wfs?apikey=YOUR_API_KEY"
        result = _build_wms_getlegendgraphic_url(wfs_url, "geonode:layer")

        assert "apikey=YOUR_API_KEY" in result
        assert "request=GetLegendGraphic" in result


class TestFetchWMSLegend:
    """Tests for WMS legend fetching."""

    def test_returns_none_for_http_url_with_apikey(self) -> None:
        """A plain-HTTP URL with an apikey is refused before any request is sent."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import _fetch_wms_legend

        with patch("portolan_cli.extract.common.styles.httpx.Client") as mock_client:
            result = _fetch_wms_legend("http://example.com/wms?apikey=SECRET123")

        assert result is None
        mock_client.assert_not_called()

    def test_returns_bytes_on_success(self) -> None:
        """Returns PNG bytes when request succeeds."""
        from unittest.mock import MagicMock, patch

        from portolan_cli.extract.common.styles import _fetch_wms_legend

        # Create a mock response with PNG content
        mock_response = MagicMock()
        mock_response.headers = {"content-type": "image/png"}
        mock_response.content = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100

        with patch("portolan_cli.extract.common.styles.httpx.Client") as mock_client:
            mock_client.return_value.__enter__.return_value.get.return_value = mock_response

            result = _fetch_wms_legend("https://example.com/wms?request=GetLegendGraphic")

        assert result is not None
        assert result.startswith(b"\x89PNG")

    def test_returns_none_on_http_error(self) -> None:
        """Returns None on HTTP errors."""
        from unittest.mock import MagicMock, patch

        import httpx

        from portolan_cli.extract.common.styles import _fetch_wms_legend

        # Create proper mock request and response for HTTPStatusError
        mock_request = MagicMock()
        mock_response = MagicMock()
        mock_response.status_code = 404

        with patch("portolan_cli.extract.common.styles.httpx.Client") as mock_client:
            mock_client.return_value.__enter__.return_value.get.side_effect = httpx.HTTPStatusError(
                "Not found", request=mock_request, response=mock_response
            )

            result = _fetch_wms_legend("https://example.com/wms")

        assert result is None

    def test_returns_none_on_non_image_content(self) -> None:
        """Returns None when response is not an image."""
        from unittest.mock import MagicMock, patch

        from portolan_cli.extract.common.styles import _fetch_wms_legend

        mock_response = MagicMock()
        mock_response.headers = {"content-type": "text/xml"}
        mock_response.content = b"<ServiceException>Error</ServiceException>"

        with patch("portolan_cli.extract.common.styles.httpx.Client") as mock_client:
            mock_client.return_value.__enter__.return_value.get.return_value = mock_response

            result = _fetch_wms_legend("https://example.com/wms")

        assert result is None


class TestExtractWMSLegend:
    """Tests for WMS legend extraction."""

    def test_extracts_and_writes_legend(self, tmp_path: Path) -> None:
        """Successfully extracts legend PNG and writes to legends/ directory."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import extract_wms_legend

        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        # Valid PNG bytes (minimal valid PNG header)
        png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100

        with patch("portolan_cli.extract.common.styles._fetch_wms_legend") as mock_fetch:
            mock_fetch.return_value = png_bytes

            result = extract_wms_legend(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
            )

        assert result is not None
        assert result.path is not None
        assert result.path.exists()
        assert result.path.suffix == ".png"
        assert result.media_type == "image/png"
        assert result.name == "source"
        assert (collection_path / "legends").is_dir()

    def test_returns_none_on_fetch_failure(self, tmp_path: Path) -> None:
        """Returns None when legend fetch fails."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import extract_wms_legend

        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        with patch("portolan_cli.extract.common.styles._fetch_wms_legend") as mock_fetch:
            mock_fetch.return_value = None

            result = extract_wms_legend(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
            )

        assert result is None

    def test_custom_legend_name(self, tmp_path: Path) -> None:
        """Custom legend name is used for output file."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import extract_wms_legend

        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100

        with patch("portolan_cli.extract.common.styles._fetch_wms_legend") as mock_fetch:
            mock_fetch.return_value = png_bytes

            result = extract_wms_legend(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
                legend_name="original",
            )

        assert result is not None
        assert result.path is not None
        assert result.path.name == "original.png"
        assert result.name == "original"

    def test_creates_legends_directory(self, tmp_path: Path) -> None:
        """legends/ directory is created if it doesn't exist."""
        from unittest.mock import patch

        from portolan_cli.extract.common.styles import extract_wms_legend

        collection_path = tmp_path / "test-collection"
        collection_path.mkdir()

        assert not (collection_path / "legends").exists()

        png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100

        with patch("portolan_cli.extract.common.styles._fetch_wms_legend") as mock_fetch:
            mock_fetch.return_value = png_bytes

            extract_wms_legend(
                wfs_url="https://example.com/geoserver/wfs",
                layer_name="test",
                collection_path=collection_path,
            )

        assert (collection_path / "legends").is_dir()
