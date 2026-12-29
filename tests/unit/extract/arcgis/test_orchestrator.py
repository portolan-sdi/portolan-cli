"""Tests for ArcGIS extraction orchestrator."""

from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, patch

import pytest

from portolan_cli.conversion_config import VectorSettings
from portolan_cli.extract.arcgis.discovery import (
    ArcGISClient,
    FolderTraversal,
    LayerInfo,
    ServiceDiscoveryResult,
    ServiceInfo,
)
from portolan_cli.extract.arcgis.orchestrator import (
    ArcGISLayer,
    ArcGISLayerSource,
    ExtractionOptions,
    ServicesRootDiscoveryResult,
    _discover_and_filter_services,
    _ensure_geoparquet_crs,
    _is_wgs84_crs,
    _service_dirs,
    extract_arcgis_catalog,
    list_services,
)
from portolan_cli.extract.common.progress import ExtractionProgress
from portolan_cli.extract.common.report import save_report
from portolan_cli.extract.common.source import (
    Discovery,
    LayerRef,
    LayerSourceOptions,
    NoLayersSelectedError,
    seed_collections,
    separate_layers,
    slugify,
)
from tests.support.extract import make_layer_result, make_report

if TYPE_CHECKING:
    from collections.abc import Callable

    from portolan_cli.extract.common.report import ExtractionReport

pytestmark = pytest.mark.unit

# Valid test URL that passes URL parser validation
TEST_FEATURE_SERVER_URL = (
    "https://services.arcgis.com/abc123/ArcGIS/rest/services/Census/FeatureServer"
)
TEST_SERVICES_ROOT_URL = "https://services.arcgis.com/abc123/ArcGIS/rest/services"


def _fake_fetch(rows: int = 100, size: int = 2048) -> Callable[..., int]:
    """Build a stand-in for ArcGISLayerSource.fetch that writes ``size`` bytes."""

    def fetch(self: ArcGISLayerSource, source: str, layer: LayerRef, dest: Path) -> int:
        dest.write_bytes(b"x" * size)
        return rows

    return fetch


def _extract_root(
    output_dir: Path,
    services: list[ServiceInfo],
    layers: ServiceDiscoveryResult | list[ServiceDiscoveryResult],
    *,
    resume: bool = False,
    **kwargs: Any,
) -> tuple[ExtractionReport, MagicMock, MagicMock]:
    """Extract a fake services root in raw mode."""
    traversal = FolderTraversal(visited=[], skipped=[], service_count=len(services))
    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive",
            return_value=(services, traversal),
        ),
        patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover_layers,
        patch.object(
            ArcGISLayerSource, "fetch", autospec=True, side_effect=_fake_fetch(100, 2048)
        ) as mock_fetch,
    ):
        if isinstance(layers, list):
            mock_discover_layers.side_effect = layers
        else:
            mock_discover_layers.return_value = layers
        # raw=True skips the catalog build, which the integration tests cover.
        report = extract_arcgis_catalog(
            url=TEST_SERVICES_ROOT_URL,
            output_dir=output_dir,
            options=ExtractionOptions(raw=True, resume=resume),
            **kwargs,
        )
    return report, mock_discover_layers, mock_fetch


@pytest.mark.usefixtures("no_extract_side_requests")
def test_resume_checks_the_service_identity_of_a_colliding_layer(tmp_path: Path) -> None:
    found = ServiceDiscoveryResult(layers=[LayerInfo(id=0, name="L", layer_type="Feature Layer")])
    prior, _, _ = _extract_root(tmp_path, [ServiceInfo("Flood Risk", "MapServer")], found)
    again, _, fetch = _extract_root(
        tmp_path, [ServiceInfo("flood_risk", "MapServer")], found, resume=True
    )

    assert again.layers[0].output_path == prior.layers[0].output_path
    assert fetch.call_count == 1
    assert again.layers[0].to_dict()["source_identity"] == [
        f"{TEST_SERVICES_ROOT_URL}/flood_risk/MapServer",
        "0",
    ]


@pytest.mark.usefixtures("no_extract_side_requests")
def test_resume_refetches_with_changed_output_crs(tmp_path: Path) -> None:
    found = ServiceDiscoveryResult(
        layers=[LayerInfo(id=0, name="roads", layer_type="Feature Layer")]
    )
    with (
        patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found),
        patch.object(ArcGISLayerSource, "fetch", autospec=True, side_effect=_fake_fetch()) as fetch,
    ):
        first = extract_arcgis_catalog(
            TEST_FEATURE_SERVER_URL,
            tmp_path,
            options=ExtractionOptions(raw=True, output_crs="EPSG:4326"),
        )
        extract_arcgis_catalog(
            TEST_FEATURE_SERVER_URL,
            tmp_path,
            options=ExtractionOptions(raw=True, resume=True, output_crs="EPSG:4326"),
        )
        assert fetch.call_count == 1
        report = extract_arcgis_catalog(
            TEST_FEATURE_SERVER_URL, tmp_path, options=ExtractionOptions(raw=True, resume=True)
        )

    assert fetch.call_count == 2
    assert report.layers[0].source_options_sha256 != first.layers[0].source_options_sha256


@pytest.mark.usefixtures("no_extract_side_requests")
def test_resume_refetches_layers_overwritten_by_a_legacy_table(tmp_path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = tmp_path / "roads/roads.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": [2]}), path)
    prior = make_report(
        [
            make_layer_result(layer_id=i, name="roads", output_path="roads/roads.parquet")
            for i in (0, 2)
        ],
        TEST_FEATURE_SERVER_URL,
    )
    save_report(prior, tmp_path / ".portolan/extraction-report.json")
    found = ServiceDiscoveryResult(
        layers=[
            LayerInfo(id=i, name=name, layer_type="Feature Layer")
            for i, name in enumerate(("roads", "roads_table"))
        ],
        tables=[LayerInfo(id=2, name="roads", layer_type="Table")],
    )

    def fetch(self: ArcGISLayerSource, source: str, layer: LayerRef, dest: Path) -> int:
        pq.write_table(pa.table({"id": [layer.id]}), dest)
        return 1

    with (
        patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found),
        patch.object(ArcGISLayerSource, "fetch", autospec=True, side_effect=fetch),
    ):
        report = extract_arcgis_catalog(
            TEST_FEATURE_SERVER_URL,
            tmp_path,
            options=ExtractionOptions(raw=True, resume=True, include_tables=True),
        )

    assert [layer.id for layer in report.layers] == [0, 1, 2]
    for layer in report.layers:
        assert layer.output_path is not None
        assert pq.read_table(tmp_path / layer.output_path)["id"].to_pylist() == [layer.id]
        assert layer.source_identity == (TEST_FEATURE_SERVER_URL, str(layer.id))


def _fetch_layer(url: str, layer: LayerInfo, dest: Path, options: ExtractionOptions) -> int:
    """Write one layer with the gpio double, without the row checks, and return its row count."""
    ref = LayerRef(id=layer.id, name=layer.name, data=ArcGISLayer(layer, url))
    return ArcGISLayerSource(options)._write(ref, dest)


def _install_gpio(monkeypatch: pytest.MonkeyPatch, extract_arcgis: Callable[..., object]) -> None:
    """Install a fake geoparquet_io module whose extract_arcgis is ``extract_arcgis``."""
    fake_gpio = types.ModuleType("geoparquet_io")
    fake_gpio.extract_arcgis = extract_arcgis  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "geoparquet_io", fake_gpio)


def _fetch_test_layer(dest: Path, options: ExtractionOptions) -> int:
    """Fetch layer 0, named L, of a test FeatureServer into ``dest``."""
    layer = LayerInfo(id=0, name="L", layer_type="Feature Layer")
    return _fetch_layer("https://x/rest/services/F/FeatureServer", layer, dest, options)


def _seed_collections(output_dir: Path, report: ExtractionReport) -> None:
    """Seed collection metadata for ``report`` through the shared driver seam."""
    from pathlib import PurePath

    layers = [
        LayerRef(
            id=r.id,
            name=r.name,
            path=PurePath(r.output_path).parent.as_posix() if r.output_path else None,
            data=ArcGISLayer(
                LayerInfo(id=r.id, name=r.name, layer_type="Feature Layer"), report.source_url
            ),
        )
        for r in report.layers
    ]
    discovery = Discovery(source_url=report.source_url, layers=layers)
    seed_collections(ArcGISLayerSource(), discovery, output_dir, report)


def _staged_relative(path: Path, catalog: Path) -> Path:
    """Return the path a fetch wrote, relative to its .portolan/staging/<id> tree."""
    return Path(*path.relative_to(catalog / ".portolan" / "staging").parts[1:])


# slugify tests


class TestSlugify:
    """Tests for the shared slugify helper."""

    def test_converts_spaces_to_underscores(self) -> None:
        """Should convert spaces to underscores."""
        assert slugify("Census Block Groups") == "census_block_groups"

    def test_lowercases_text(self) -> None:
        """Should convert to lowercase."""
        assert slugify("CENSUS_TRACTS") == "census_tracts"

    def test_replaces_special_chars(self) -> None:
        """Should replace special characters with underscores."""
        assert slugify("Layer (2024)") == "layer_2024"
        assert slugify("Data-Set/Version.1") == "data_set_version_1"

    def test_strips_leading_trailing_underscores(self) -> None:
        """Should strip underscores from ends."""
        assert slugify("  Layer  ") == "layer"
        assert slugify("__test__") == "test"

    def test_returns_unnamed_for_empty_string(self) -> None:
        """Should return 'unnamed' for empty input."""
        assert slugify("") == "unnamed"
        assert slugify("___") == "unnamed"

    def test_handles_complex_names(self) -> None:
        """Should handle complex layer names from real services."""
        assert slugify("2020 Census - Block Groups (PA)") == "2020_census_block_groups_pa"


# Fixtures


@pytest.fixture
def mock_discovery_result() -> ServiceDiscoveryResult:
    """Create a mock discovery result with test layers."""
    return ServiceDiscoveryResult(
        layers=[
            LayerInfo(id=0, name="Census_Block_Groups", layer_type="Feature Layer"),
            LayerInfo(id=1, name="Census_Tracts", layer_type="Feature Layer"),
            LayerInfo(id=2, name="School_Districts", layer_type="Feature Layer"),
        ],
        service_description="Test Census Service",
        description="Test description",
        copyright_text="Test copyright",
        author="Test Author",
        keywords="test, census",
    )


@pytest.fixture
def mock_gpio() -> MagicMock:
    """Create a mock gpio module."""
    mock = MagicMock()
    mock_table = MagicMock()
    mock_table.__len__ = MagicMock(return_value=100)
    mock_table.sort_hilbert.return_value = mock_table
    mock_table.add_bbox.return_value = mock_table
    mock.extract_arcgis.return_value = mock_table
    return mock


# extract_arcgis_catalog tests


@pytest.mark.usefixtures("no_extract_side_requests")
class TestExtractArcgisCatalog:
    """Tests for extract_arcgis_catalog function."""

    def test_dry_run_returns_pending_layers(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Dry run should return layers without extracting."""
        with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(dry_run=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

            assert len(result.layers) == 3
            assert all(r.status == "pending" for r in result.layers)
            assert result.summary.total_layers == 3
            # Should not create output files
            assert not (tmp_path / ".portolan").exists()

    def test_dry_run_with_filter_applies_filter(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Dry run with filter should only include matching layers."""
        with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(dry_run=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                layer_filter=["Census*"],
                options=options,
            )

            # Only Census_Block_Groups and Census_Tracts should match
            assert len(result.layers) == 2
            layer_names = [r.name for r in result.layers]
            assert "Census_Block_Groups" in layer_names
            assert "Census_Tracts" in layer_names
            assert "School_Districts" not in layer_names

    def test_dry_run_with_exclude_filter(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Dry run with exclude filter should exclude matching layers."""
        with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(dry_run=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                layer_exclude=["*Tracts*"],
                options=options,
            )

            # Census_Tracts should be excluded
            assert len(result.layers) == 2
            layer_names = [r.name for r in result.layers]
            assert "Census_Tracts" not in layer_names

    def test_progress_callback_called(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Progress callback should be called for each layer."""
        progress_events: list[ExtractionProgress] = []

        def on_progress(progress: ExtractionProgress) -> None:
            progress_events.append(progress)

        with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(dry_run=True)
            extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
                on_progress=on_progress,
            )

            # Dry run doesn't call progress callbacks - only real extraction does
            assert len(progress_events) == 0

    def test_extraction_creates_output_structure(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path, mock_gpio: MagicMock
    ) -> None:
        """Extraction should create proper output directory structure."""
        # Create a parquet file for the mock to simulate
        test_parquet = tmp_path / "test.parquet"
        test_parquet.write_bytes(b"test content")

        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch("portolan_cli.extract.arcgis.orchestrator.geoparquet_io", mock_gpio, create=True),
            patch.object(
                ArcGISLayerSource, "fetch", autospec=True, side_effect=_fake_fetch(100, 1024)
            ),
        ):
            mock_discover.return_value = mock_discovery_result
            # Return (feature_count, file_size, duration) for each extraction

            # Use raw=True to skip auto-init (tested separately in integration tests)
            options = ExtractionOptions(raw=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

            # Should create .portolan directory with report
            assert (tmp_path / ".portolan").exists()
            assert (tmp_path / ".portolan" / "extraction-report.json").exists()

            # Check report summary
            assert result.summary.total_layers == 3
            assert result.summary.succeeded == 3

    def test_services_root_dry_run_lists_services_and_layers(self, tmp_path: Path) -> None:
        """Services root dry run should list all services and their layers."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Transportation", service_type="MapServer"),
        ]
        mock_census_layers = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="Block_Groups", layer_type="Feature Layer"),
                LayerInfo(id=1, name="Tracts", layer_type="Feature Layer"),
            ],
        )
        mock_transport_layers = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="Roads", layer_type="Feature Layer"),
            ],
        )

        mock_traversal = FolderTraversal(visited=[], skipped=[], service_count=2)

        with (
            patch(
                "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive"
            ) as mock_discover_services,
            patch(
                "portolan_cli.extract.arcgis.orchestrator.discover_layers"
            ) as mock_discover_layers,
        ):
            mock_discover_services.return_value = (mock_services, mock_traversal)
            # Return different layers for each service
            mock_discover_layers.side_effect = [mock_census_layers, mock_transport_layers]

            options = ExtractionOptions(dry_run=True)
            result = extract_arcgis_catalog(
                url=TEST_SERVICES_ROOT_URL,
                output_dir=tmp_path,
                options=options,
            )

            # Should discover services first
            mock_discover_services.assert_called_once()

            # Should probe each service for layers
            assert mock_discover_layers.call_count == 2

            # Result should contain all layers from all services
            assert result.summary.total_layers == 3
            layer_names = [r.name for r in result.layers]
            assert "Block_Groups" in layer_names
            assert "Tracts" in layer_names
            assert "Roads" in layer_names

    def test_report_contains_metadata(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Report should contain extracted metadata."""
        with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(dry_run=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

            assert result.source_url == TEST_FEATURE_SERVER_URL
            assert result.metadata_extracted is not None
            # Keywords come from service metadata
            assert result.metadata_extracted.keywords == ["test", "census"]


class TestExtractionOptions:
    """Tests for ExtractionOptions dataclass."""

    def test_default_values(self) -> None:
        """Should have sensible defaults."""
        options = ExtractionOptions()

        assert options.workers == 3
        assert options.retries == 3
        assert options.timeout == 60.0
        assert options.resume is False
        assert options.dry_run is False
        assert options.vector == VectorSettings()

    def test_custom_values(self) -> None:
        """Should accept custom values."""
        options = ExtractionOptions(
            workers=5,
            retries=5,
            timeout=120.0,
            resume=True,
            dry_run=True,
            vector=VectorSettings(sort="none", add_bbox=False),
        )

        assert options.workers == 5
        assert options.retries == 5
        assert options.timeout == 120.0
        assert options.resume is True
        assert options.dry_run is True
        assert options.vector == VectorSettings(sort="none", add_bbox=False)


class TestExtractionProgress:
    """Tests for ExtractionProgress dataclass."""

    def test_creates_progress_event(self) -> None:
        """Should create progress event with all fields."""
        progress = ExtractionProgress(
            layer_index=0,
            total_layers=5,
            layer_name="Test_Layer",
            status="extracting",
        )

        assert progress.layer_index == 0
        assert progress.total_layers == 5
        assert progress.layer_name == "Test_Layer"
        assert progress.status == "extracting"


# Integration tests (with mocked gpio)


@pytest.mark.usefixtures("no_extract_side_requests")
class TestOrchestratorIntegration:
    """Integration tests for orchestrator with mocked external dependencies."""

    def test_full_extraction_flow(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Test full extraction flow with mocked gpio."""
        progress_events: list[ExtractionProgress] = []

        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch.object(
                ArcGISLayerSource, "fetch", autospec=True, side_effect=_fake_fetch(100, 2048)
            ) as mock_extract,
        ):
            mock_discover.return_value = mock_discovery_result

            # Use raw=True to skip auto-init (tested separately in integration tests)
            options = ExtractionOptions(raw=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
                on_progress=progress_events.append,
            )

            # Verify extraction was called for each layer
            assert mock_extract.call_count == 3

            # Verify report structure
            assert result.summary.total_layers == 3
            assert result.summary.succeeded == 3
            assert result.summary.failed == 0
            assert result.summary.total_features == 300  # 100 * 3 layers
            assert result.summary.total_size_bytes == 6144  # 2048 * 3 layers

            # Verify progress events
            assert len(progress_events) == 9  # 3 events per layer (starting, extracting, success)
            starting_events = [e for e in progress_events if e.status == "starting"]
            assert len(starting_events) == 3

    def test_extraction_failure_recorded(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Failed extractions should be recorded in report."""
        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch.object(
                ArcGISLayerSource, "fetch", side_effect=ConnectionError("Connection timeout")
            ),
            patch("portolan_cli.extract.common.retry.time.sleep"),
        ):
            mock_discover.return_value = mock_discovery_result

            progress_events: list[ExtractionProgress] = []

            # Use raw=True to skip auto-init (tested separately in integration tests)
            options = ExtractionOptions(raw=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
                on_progress=progress_events.append,
            )

            # All layers should fail
            assert result.summary.succeeded == 0
            assert result.summary.failed == 3
            assert all(r.status == "failed" for r in result.layers)
            assert all("Connection timeout" in (r.error or "") for r in result.layers)

            # Failed progress events must carry the diagnostic error text so the
            # CLI callback can render it (parity with WFS/Carto).
            failed_events = [e for e in progress_events if e.status == "failed"]
            assert failed_events
            assert all(e.error == "Connection timeout" for e in failed_events)

    def test_style_extraction_exception_does_not_fail_layer(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """Unexpected exceptions from extract_esri_style are caught; layer still succeeds."""

        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch.object(ArcGISLayerSource, "fetch", _fake_fetch(50, 512)),
            patch("portolan_cli.extract.arcgis.orchestrator.extract_esri_style") as mock_style,
        ):
            mock_discover.return_value = mock_discovery_result
            mock_style.side_effect = RuntimeError("Unexpected style error")

            options = ExtractionOptions(raw=True, no_styles=False)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

        # Layers should still succeed despite style extraction failure
        assert result.summary.succeeded == 3
        assert result.summary.failed == 0
        assert all(r.status == "success" for r in result.layers)

    def test_style_extraction_success_is_logged(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """A successful style extraction result is logged and does not affect the layer."""
        from portolan_cli.extract.common.styles import ExtractedStyle

        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch.object(ArcGISLayerSource, "fetch", _fake_fetch(50, 512)),
            patch("portolan_cli.extract.arcgis.orchestrator.extract_esri_style") as mock_style,
        ):
            mock_discover.return_value = mock_discovery_result
            mock_style.return_value = ExtractedStyle(
                path=tmp_path / "styles" / "layer.json",
                name="layer",
                source_format="esri",
                warnings=[],
            )

            options = ExtractionOptions(raw=True, no_styles=False)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

        assert result.summary.succeeded == 3
        assert result.summary.failed == 0
        assert all(r.status == "success" for r in result.layers)

    def test_no_styles_option_skips_style_extraction(
        self, mock_discovery_result: ServiceDiscoveryResult, tmp_path: Path
    ) -> None:
        """When no_styles is set, style extraction is skipped entirely."""

        with (
            patch("portolan_cli.extract.arcgis.orchestrator.discover_layers") as mock_discover,
            patch.object(ArcGISLayerSource, "fetch", _fake_fetch(50, 512)),
            patch("portolan_cli.extract.arcgis.orchestrator.extract_esri_style") as mock_style,
        ):
            mock_discover.return_value = mock_discovery_result

            options = ExtractionOptions(raw=True, no_styles=True)
            result = extract_arcgis_catalog(
                url=TEST_FEATURE_SERVER_URL,
                output_dir=tmp_path,
                options=options,
            )

        mock_style.assert_not_called()
        assert result.summary.succeeded == 3
        assert result.summary.failed == 0


# Services root support tests


class TestListServices:
    """Tests for list_services function (--list-services mode)."""

    def test_list_services_returns_services_only(self) -> None:
        """list_services should return services without probing for layers."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Transportation", service_type="MapServer"),
            ServiceInfo(name="Basemap", service_type="MapServer"),
        ]
        mock_traversal = FolderTraversal(
            visited=["Archived", "Internal"], skipped=[], service_count=3
        )

        with patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive"
        ) as mock_discover:
            mock_discover.return_value = (mock_services, mock_traversal)

            result = list_services(TEST_SERVICES_ROOT_URL)

            # Should call discover_services_recursive
            mock_discover.assert_called_once()

            # Should return all services
            assert len(result.services) == 3
            assert result.services[0].name == "Census_2020"
            assert result.services[1].name == "Transportation"

            # Should include folders from traversal
            assert result.folders == ["Archived", "Internal"]

    def test_list_services_filters_by_type(self) -> None:
        """list_services should filter by service type."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Transportation", service_type="MapServer"),
        ]
        mock_traversal = FolderTraversal(visited=[], skipped=[], service_count=2)

        with patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive"
        ) as mock_discover:
            mock_discover.return_value = (mock_services, mock_traversal)

            result = list_services(
                TEST_SERVICES_ROOT_URL,
                service_types=["FeatureServer"],
            )

            # discover_services_recursive should be called with service_types filter
            mock_discover.assert_called_once()
            call_kwargs = mock_discover.call_args.kwargs
            assert call_kwargs.get("service_types") == ["FeatureServer"]

            # Result should contain the services
            assert len(result.services) == 2

    def test_list_services_applies_glob_filter(self) -> None:
        """list_services should apply glob pattern filters."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Census_2010", service_type="FeatureServer"),
            ServiceInfo(name="Transportation", service_type="MapServer"),
        ]
        mock_traversal = FolderTraversal(visited=[], skipped=[], service_count=3)

        with patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive"
        ) as mock_discover:
            mock_discover.return_value = (mock_services, mock_traversal)

            result = list_services(
                TEST_SERVICES_ROOT_URL,
                service_filter=["Census*"],
            )

            # Should only return Census services
            assert len(result.services) == 2
            assert all("Census" in s.name for s in result.services)

    def test_list_services_raises_for_non_services_root(self) -> None:
        """list_services should raise error for non-services-root or folder URLs."""
        with pytest.raises(ValueError, match="not a services root or folder URL"):
            list_services(TEST_FEATURE_SERVER_URL)


class TestServicesRootDiscoveryResult:
    """Tests for ServicesRootDiscoveryResult dataclass."""

    def test_creates_with_services_and_folders(self) -> None:
        """Should create result with services and folders."""
        services = [
            ServiceInfo(name="Test", service_type="FeatureServer"),
        ]
        result = ServicesRootDiscoveryResult(
            services=services,
            folders=["Archived"],
            base_url=TEST_SERVICES_ROOT_URL,
        )

        assert len(result.services) == 1
        assert result.folders == ["Archived"]
        assert result.base_url == TEST_SERVICES_ROOT_URL

    def test_to_dict_for_json_output(self) -> None:
        """Should convert to dict for JSON serialization."""
        services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Roads", service_type="MapServer"),
        ]
        result = ServicesRootDiscoveryResult(
            services=services,
            folders=["Archived"],
            base_url=TEST_SERVICES_ROOT_URL,
        )

        d = result.to_dict()

        assert d["base_url"] == TEST_SERVICES_ROOT_URL
        services_out = cast("list[dict[str, str]]", d["services"])
        assert len(services_out) == 2
        assert services_out[0]["name"] == "Census_2020"
        assert services_out[0]["type"] == "FeatureServer"
        assert services_out[0]["url"].endswith("Census_2020/FeatureServer")
        assert d["folders"] == ["Archived"]
        assert d["total_services"] == 2


@pytest.mark.usefixtures("no_extract_side_requests")
class TestServicesRootExtraction:
    """Tests for services root extraction (full extraction mode)."""

    def test_services_root_extracts_all_services(self, tmp_path: Path) -> None:
        """Services root extraction should extract all services and layers."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
        ]
        mock_census_layers = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="Block_Groups", layer_type="Feature Layer"),
            ],
        )

        result, _mock_discover_layers, mock_extract = _extract_root(
            tmp_path, mock_services, mock_census_layers
        )

        # Should extract layers
        assert mock_extract.call_count == 1
        assert result.summary.succeeded == 1

        # Should create .portolan directory with report
        assert (tmp_path / ".portolan").exists()
        assert (tmp_path / ".portolan" / "extraction-report.json").exists()

        # Single-layer service is FLATTENED: census_2020/census_2020.parquet
        # (not nested: census_2020/block_groups/block_groups.parquet)
        call_args = mock_extract.call_args
        output_path = call_args[0][3]  # Fourth positional arg (after self) is dest
        # The driver fetches into .portolan/staging/<id>, then moves the file into place.
        relative_path = _staged_relative(output_path, tmp_path)
        assert relative_path.as_posix() == "census_2020/census_2020.parquet"

    def test_services_root_applies_service_filter(self, tmp_path: Path) -> None:
        """Services root should apply service filter."""
        mock_services = [
            ServiceInfo(name="Census_2020", service_type="FeatureServer"),
            ServiceInfo(name="Transportation", service_type="MapServer"),
        ]
        mock_census_layers = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="Block_Groups", layer_type="Feature Layer"),
            ],
        )

        result, mock_discover_layers, _mock_extract = _extract_root(
            tmp_path, mock_services, mock_census_layers, service_filter=["Census*"]
        )

        # Should only probe Census service for layers
        assert mock_discover_layers.call_count == 1

        # Should only extract Census layers
        assert result.summary.total_layers == 1

    def test_single_layer_service_flattened(self, tmp_path: Path) -> None:
        mock_services = [
            ServiceInfo(name="BAG_Woonfunctie", service_type="FeatureServer"),
        ]
        mock_single_layer = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="BAG_Woonfunctie", layer_type="Feature Layer"),
            ],
        )

        result, _mock_discover_layers, mock_extract = _extract_root(
            tmp_path, mock_services, mock_single_layer
        )

        # Should extract the layer
        assert mock_extract.call_count == 1
        assert result.summary.succeeded == 1

        # Output path should be FLATTENED: service_name/service_name.parquet
        # NOT nested: service_name/layer_name/layer_name.parquet
        call_args = mock_extract.call_args
        output_path = call_args[0][3]  # Fourth positional arg (after self) is dest
        # The driver fetches into .portolan/staging/<id>, then moves the file into place.
        relative_path = _staged_relative(output_path, tmp_path)

        # Should be: bag_woonfunctie/bag_woonfunctie.parquet (flattened)
        # NOT: bag_woonfunctie/bag_woonfunctie/bag_woonfunctie.parquet (nested)
        assert relative_path.as_posix() == "bag_woonfunctie/bag_woonfunctie.parquet"

        # Verify the result output_path in report
        layer_result = result.layers[0]
        assert layer_result.output_path == "bag_woonfunctie/bag_woonfunctie.parquet"

    def test_multi_layer_service_keeps_nesting(self, tmp_path: Path) -> None:
        mock_services = [
            ServiceInfo(name="Woontypering", service_type="FeatureServer"),
        ]
        mock_multi_layers = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="Woontypering_2020", layer_type="Feature Layer"),
                LayerInfo(id=1, name="Woontypering_2021", layer_type="Feature Layer"),
                LayerInfo(id=2, name="Woontypering_2022", layer_type="Feature Layer"),
            ],
        )

        result, _mock_discover_layers, mock_extract = _extract_root(
            tmp_path, mock_services, mock_multi_layers
        )

        # Should extract all 3 layers
        assert mock_extract.call_count == 3
        assert result.summary.succeeded == 3

        # Output paths should be NESTED: service_name/layer_name/layer_name.parquet
        # First layer: woontypering/woontypering_2020/woontypering_2020.parquet
        first_call_output = mock_extract.call_args_list[0][0][3]
        relative_first = _staged_relative(first_call_output, tmp_path)
        assert (
            relative_first.as_posix() == "woontypering/woontypering_2020/woontypering_2020.parquet"
        )

        # Verify all layers have nested structure
        for layer_result in result.layers:
            parts = (layer_result.output_path or "").split("/")
            # Should have 3 parts: service/layer/file.parquet
            assert len(parts) == 3, f"Expected nested path, got: {layer_result.output_path}"

    def test_mixed_services_flatten_and_nest_appropriately(self, tmp_path: Path) -> None:
        mock_services = [
            ServiceInfo(name="SingleLayer", service_type="FeatureServer"),
            ServiceInfo(name="MultiLayer", service_type="FeatureServer"),
        ]
        mock_single = ServiceDiscoveryResult(
            layers=[LayerInfo(id=0, name="OnlyLayer", layer_type="Feature Layer")],
        )
        mock_multi = ServiceDiscoveryResult(
            layers=[
                LayerInfo(id=0, name="LayerA", layer_type="Feature Layer"),
                LayerInfo(id=1, name="LayerB", layer_type="Feature Layer"),
            ],
        )

        result, _mock_discover_layers, _mock_extract = _extract_root(
            tmp_path, mock_services, [mock_single, mock_multi]
        )

        assert result.summary.succeeded == 3

        # Find results by output path
        output_paths = [r.output_path or "" for r in result.layers]

        # Single-layer service should be flattened
        # Expected: singlelayer/singlelayer.parquet (2 parts)
        single_path = next(p for p in output_paths if "singlelayer" in p)
        assert single_path.count("/") == 1, f"Single-layer should be flat: {single_path}"

        # Multi-layer service should keep nesting
        # Expected: multilayer/layer_a/layer_a.parquet (3 parts)
        multi_paths = [p for p in output_paths if "multilayer" in p]
        for path in multi_paths:
            assert path.count("/") == 2, f"Multi-layer should be nested: {path}"


class TestArcGISCollectionMetadataSeeding:
    """Tests for ArcGIS collection-level metadata seeding."""

    def test_seed_collection_metadata_creates_file(self, tmp_path: Path) -> None:
        """Collection metadata seeding creates .portolan/metadata.yaml."""

        # Create collection directory structure
        collection_dir = tmp_path / "test_layer"
        collection_dir.mkdir()
        (collection_dir / ".portolan").mkdir()

        report = make_report(
            [make_layer_result(name="Test Layer")], "https://services.arcgis.com/test/FeatureServer"
        )

        with patch("portolan_cli.extract.arcgis.discovery.fetch_layer_details") as mock_fetch:
            mock_fetch.return_value = {
                "name": "Test Layer",
                "description": "A test layer with buildings",
            }

            _seed_collections(tmp_path, report)

        metadata_path = collection_dir / ".portolan" / "metadata.yaml"
        assert metadata_path.exists()
        content = metadata_path.read_text()
        assert "A test layer with buildings" in content

    def test_seed_collection_metadata_graceful_on_fetch_failure(self, tmp_path: Path) -> None:
        """Collection seeding continues even if layer details fetch fails."""

        # Create collection directory
        collection_dir = tmp_path / "test_layer"
        collection_dir.mkdir()
        (collection_dir / ".portolan").mkdir()

        report = make_report(
            [make_layer_result(name="Test Layer")], "https://services.arcgis.com/test/FeatureServer"
        )

        with patch("portolan_cli.extract.arcgis.discovery.fetch_layer_details") as mock_fetch:
            mock_fetch.side_effect = Exception("Network error")

            # Should not raise
            _seed_collections(tmp_path, report)

        # Metadata file should still be created with basic info
        metadata_path = collection_dir / ".portolan" / "metadata.yaml"
        assert metadata_path.exists()
        content = metadata_path.read_text()
        assert "Test Layer" in content

    def test_seed_collection_metadata_skips_failed_layers(self, tmp_path: Path) -> None:
        """Collection seeding skips layers that failed extraction."""

        report = make_report(
            [
                make_layer_result(
                    name="Failed Layer", status="failed", output_path="", error="Connection timeout"
                )
            ],
            "https://services.arcgis.com/test/FeatureServer",
        )

        with patch("portolan_cli.extract.arcgis.discovery.fetch_layer_details") as mock_fetch:
            # Should not be called for failed layers
            _seed_collections(tmp_path, report)
            mock_fetch.assert_not_called()

    def test_seed_collection_metadata_arcgis_nested_output_path(self, tmp_path: Path) -> None:
        """Collection seeding handles nested output paths correctly."""

        # Create nested collection directory structure (like services-root extract)
        nested_dir = tmp_path / "MyService" / "layer_abc123"
        nested_dir.mkdir(parents=True)
        (nested_dir / ".portolan").mkdir()

        report = make_report(
            [
                make_layer_result(
                    layer_id=5,
                    name="Nested Layer",
                    # Nested output path from services-root extract
                    output_path="MyService/layer_abc123/layer_abc123.parquet",
                )
            ],
            "https://example.com/arcgis/rest/services",
        )

        with patch("portolan_cli.extract.arcgis.discovery.fetch_layer_details") as mock_fetch:
            mock_fetch.return_value = {
                "name": "Nested Layer",
                "description": "Description from ArcGIS API",
            }
            _seed_collections(tmp_path, report)

        # Metadata should be in the nested collection directory (parent of parquet)
        metadata_path = nested_dir / ".portolan" / "metadata.yaml"
        assert metadata_path.exists()
        content = metadata_path.read_text()
        assert "Description from ArcGIS API" in content


# list_services folder recursion + coverage tests


@pytest.mark.unit
def test_list_services_recurses_and_reports_coverage(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    def fake_recursive(
        url: str,
        *,
        client: ArcGISClient | None = None,
        service_types: list[str] | None = None,
        max_depth: int = 2,
    ) -> tuple[list[ServiceInfo], FolderTraversal]:
        captured["token"] = client.token if client else None
        services = [
            ServiceInfo("Top", "MapServer"),
            ServiceInfo("NationalDatasets/Property", "MapServer"),
        ]
        traversal = FolderTraversal(
            visited=["NationalDatasets"], skipped=[("Locked", "499")], service_count=2
        )
        return services, traversal

    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive", fake_recursive
    )
    result = list_services("https://x/rest/services", token="TKN")
    assert captured["token"] == "TKN"
    names = [s.name for s in result.services]
    assert "NationalDatasets/Property" in names
    assert result.coverage is not None
    assert result.coverage.folders_visited == ["NationalDatasets"]
    assert result.coverage.folders_skipped == [("Locked", "499")]
    d = result.to_dict()
    folder_coverage = d["folder_coverage"]
    assert isinstance(folder_coverage, dict)
    assert folder_coverage["folders_skipped"] == [{"folder": "Locked", "reason": "499"}]


@pytest.mark.unit
def test_list_services_no_recurse_skips_coverage(monkeypatch: pytest.MonkeyPatch) -> None:
    """recurse=False calls discover_services (not recursive), returns coverage=None."""

    def fake_discover(
        url: str,
        *,
        service_types: list[str] | None = None,
        return_folders: bool = False,
        client: ArcGISClient | None = None,
    ) -> tuple[list[ServiceInfo], list[str]]:
        assert return_folders is True
        return [ServiceInfo("Top", "MapServer")], ["SomeFolder"]

    monkeypatch.setattr("portolan_cli.extract.arcgis.orchestrator.discover_services", fake_discover)
    result = list_services("https://x/rest/services", recurse=False)
    assert [s.name for s in result.services] == ["Top"]
    assert result.coverage is None
    assert "folder_coverage" not in result.to_dict()


# Task 9: nested-by-folder output paths


@pytest.mark.unit
def test_service_dirs_nest_folders() -> None:
    names = ["ecml/active_faults", "Top", "RDH_hazard/Flood Risk"]
    assert _service_dirs([ServiceInfo(name, "MapServer") for name in names]) == [
        "ecml/active_faults",
        "top",
        "rdh_hazard/flood_risk",
    ]


@pytest.mark.unit
@pytest.mark.usefixtures("no_extract_side_requests")
def test_root_gives_each_colliding_service_its_own_directory(tmp_path: Path) -> None:
    services = [
        ServiceInfo("Flood Risk", "FeatureServer"),
        ServiceInfo("flood_risk", "FeatureServer"),
        ServiceInfo("Parks", "FeatureServer"),
        ServiceInfo("Parks", "MapServer"),
        ServiceInfo("Roads", "MapServer"),
    ]
    found = [
        ServiceDiscoveryResult(layers=[LayerInfo(id=0, name="L", layer_type="Feature Layer")])
        for _ in services
    ]

    report, _, _ = _extract_root(tmp_path, services, found)

    paths = [layer.output_path or "" for layer in report.layers]
    # One published service has both types. The FeatureServer keeps the plain path.
    assert paths[2:] == [
        "parks/parks.parquet",
        "parks_mapserver/parks_mapserver.parquet",
        "roads/roads.parquet",
    ]
    assert len(set(paths)) == len(services)
    assert [path.split("/")[0].rpartition("_")[0] for path in paths[:2]] == ["flood_risk"] * 2
    assert all((tmp_path / path).is_file() for path in paths)


@pytest.mark.unit
@pytest.mark.usefixtures("no_extract_side_requests")
@pytest.mark.parametrize("service_filter", [None, ["flood_risk"]])
def test_a_collection_at_the_old_path_of_a_collision_is_named(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, service_filter: list[str] | None
) -> None:
    services = [
        ServiceInfo("Flood Risk", "FeatureServer"),
        ServiceInfo("flood_risk", "FeatureServer"),
        ServiceInfo("Parks", "FeatureServer"),
        ServiceInfo("Parks", "MapServer"),
    ]
    one_layer = ServiceDiscoveryResult(
        layers=[LayerInfo(id=0, name="L", layer_type="Feature Layer")]
    )
    for name in ("flood_risk", "parks"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "collection.json").write_text("{}")

    report, _, _ = _extract_root(tmp_path, services, one_layer, service_filter=service_filter)

    named = [text for text in caplog.messages if "from an earlier run" in text]
    assert len(named) == 1
    assert named[0].startswith(f"{tmp_path / 'flood_risk'} holds")
    new = {
        (r.output_path or "").split("/")[0] for r in report.layers if "flood" in str(r.output_path)
    }
    assert new
    assert all(path in named[0] for path in new)
    assert (tmp_path / "flood_risk" / "collection.json").read_text() == "{}"


@pytest.mark.unit
@pytest.mark.usefixtures("no_extract_side_requests")
def test_service_filter_does_not_change_a_colliding_directory(tmp_path: Path) -> None:
    services = [ServiceInfo("Flood Risk", "MapServer"), ServiceInfo("flood_risk", "MapServer")]
    one_layer = ServiceDiscoveryResult(
        layers=[LayerInfo(id=0, name="L", layer_type="Feature Layer")]
    )

    both, _, _ = _extract_root(tmp_path / "both", services, one_layer)
    second, _, _ = _extract_root(
        tmp_path / "one", services, one_layer, service_filter=["flood_risk"]
    )

    assert [layer.output_path for layer in second.layers] == [both.layers[1].output_path]


@pytest.mark.unit
@pytest.mark.usefixtures("no_extract_side_requests")
def test_layers_that_slugify_alike_in_one_service_keep_their_own_files(tmp_path: Path) -> None:
    found = ServiceDiscoveryResult(
        layers=[
            LayerInfo(id=0, name="Labels", layer_type="Feature Layer"),
            LayerInfo(id=4, name="labels", layer_type="Feature Layer"),
            LayerInfo(id=5, name="Roads", layer_type="Feature Layer"),
        ],
        skipped_layers=[LayerInfo(id=6, name="Roads", layer_type="Raster Layer")],
        skip_reason="no query",
    )

    report, _, _ = _extract_root(tmp_path, [ServiceInfo("Base", "MapServer")], found)

    paths = [layer.output_path for layer in report.layers if layer.status == "success"]
    assert len(set(paths)) == 3
    assert paths[2] == "base/roads/roads.parquet"


@pytest.mark.unit
def test_a_style_names_the_tile_layer_of_a_colliding_layer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    renderer = {"type": "simple", "symbol": {"type": "esriSFS", "color": [1, 2, 3, 255]}}
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.discovery.fetch_layer_details",
        lambda *a, **k: {"name": "L", "drawingInfo": {"renderer": renderer}},
    )
    found = ServiceDiscoveryResult(
        layers=[
            LayerInfo(id=0, name="Labels", layer_type="Feature Layer"),
            LayerInfo(id=4, name="labels", layer_type="Feature Layer"),
        ]
    )

    report, _, _ = _extract_root(tmp_path, [ServiceInfo("Base", "MapServer")], found)

    for layer in report.layers:
        data_file = tmp_path / (layer.output_path or "")
        style = json.loads((data_file.parent / "styles" / "default.json").read_text())
        assert {entry["source-layer"] for entry in style["layers"]} == {data_file.stem}


@pytest.mark.unit
def test_colliding_layer_urls_keep_the_paths_of_a_whole_service_run() -> None:
    found = ServiceDiscoveryResult(
        layers=[
            LayerInfo(id=0, name="Labels", layer_type="Feature Layer"),
            LayerInfo(id=4, name="labels", layer_type="Feature Layer"),
        ]
    )
    service = "https://x.example/arcgis/rest/services/Base/MapServer"

    with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found):
        paths = [
            ArcGISLayerSource().discover(f"{service}/{i}", LayerSourceOptions()).layers[0].path
            for i in (0, 4)
        ]

    assert paths == [
        ref.path for ref in separate_layers([LayerRef(0, "Labels"), LayerRef(4, "labels")])
    ]
    assert paths[0] != paths[1]


# Tasks 8 + 10: recursive folder discovery, scoping, routing, coverage


@pytest.mark.unit
def test_discover_and_filter_scopes_to_folder(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_recursive(url: str, **_: object) -> tuple[list[ServiceInfo], FolderTraversal]:
        services = [
            ServiceInfo("ecml/active_faults", "MapServer"),
            ServiceInfo("water/rivers", "MapServer"),
        ]
        return services, FolderTraversal(visited=["ecml", "water"], skipped=[], service_count=2)

    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive", fake_recursive
    )
    services, coverage = _discover_and_filter_services(
        "https://x/rest/services", None, None, client=ArcGISClient(), folder="ecml"
    )
    assert [s.name for s, _ in services] == ["ecml/active_faults"]
    assert coverage is not None


@pytest.mark.unit
def test_extract_routes_folder_url_and_attaches_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def fake_recursive(url: str, **_: object) -> tuple[list[ServiceInfo], FolderTraversal]:
        return (
            [ServiceInfo("ecml/active_faults", "MapServer")],
            FolderTraversal(visited=["ecml"], skipped=[], service_count=1),
        )

    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive", fake_recursive
    )
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.orchestrator.discover_layers",
        lambda url, client=None: ServiceDiscoveryResult(
            layers=[LayerInfo(id=0, name="faults", layer_type="Feature Layer")]
        ),
    )
    report = extract_arcgis_catalog(
        url="https://x/server/rest/services/ecml",
        output_dir=tmp_path / "out",
        options=ExtractionOptions(dry_run=True),
    )
    assert report.folder_coverage is not None
    assert report.folder_coverage.folders_visited == ["ecml"]


@pytest.mark.unit
def test_discover_and_filter_no_recurse_uses_flat_discovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def fake_flat(
        url: str,
        *,
        client: ArcGISClient | None = None,
        service_types: list[str] | None = None,
        return_folders: bool = False,
    ) -> tuple[list[ServiceInfo], list[str]]:
        assert return_folders is True
        captured["token"] = client.token if client else None
        return [ServiceInfo("Top", "MapServer")], ["SomeFolder"]

    monkeypatch.setattr("portolan_cli.extract.arcgis.orchestrator.discover_services", fake_flat)
    services, coverage = _discover_and_filter_services(
        "https://x/rest/services", None, None, client=ArcGISClient(token="TKN"), recurse=False
    )
    assert [s.name for s, _ in services] == ["Top"]
    assert coverage is None
    assert captured["token"] == "TKN"


# ArcGISLayerSource.fetch token-forwarding test


@pytest.mark.unit
def test_fetch_passes_token(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Token must be forwarded to gpio.extract_arcgis when the param is supported."""
    captured: dict[str, object] = {}

    def fake_extract_arcgis(
        url: str, max_workers: int | None = None, token: str | None = None
    ) -> object:
        captured["token"] = token
        captured["max_workers"] = max_workers

        class _BboxTable(_StubTable):
            def add_bbox(self) -> _StubTable:
                captured["bbox"] = True
                return self

        return _BboxTable()

    _install_gpio(monkeypatch, fake_extract_arcgis)

    _fetch_test_layer(
        tmp_path / "out.parquet", ExtractionOptions(token="TKN", vector=VectorSettings(sort="none"))
    )
    assert captured["token"] == "TKN"
    assert captured["max_workers"] == 3  # ExtractionOptions.workers, gpio's page concurrency
    assert captured["bbox"] is True


# ArcGISLayerSource.fetch timeout-forwarding tests


class _StubTable:
    """Minimal stand-in for gpio.Table used by the timeout-forwarding fakes."""

    num_rows = 1

    def add_bbox(self) -> _StubTable:
        return self

    def write(self, path: str) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_bytes(b"PAR1")


# A source that needs longer than gpio's 60s default.
_SLOW_LAYER_OPTIONS = ExtractionOptions(timeout=180.0, vector=VectorSettings(sort="none"))


def _extract_through_fake_gpio(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    fake_extract_arcgis: Callable[..., object],
    options: ExtractionOptions,
) -> int:
    """Install a fake geoparquet_io, then extract one layer through it."""
    _install_gpio(monkeypatch, fake_extract_arcgis)
    return _fetch_test_layer(tmp_path / "out.parquet", options)


@pytest.mark.unit
def test_fetch_forwards_timeout(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    seen: dict[str, object] = {}

    def gpio_with_timeout(url: str, timeout: float = 60.0, **rest: object) -> object:
        seen["timeout"] = timeout
        return _StubTable()

    _extract_through_fake_gpio(monkeypatch, tmp_path, gpio_with_timeout, _SLOW_LAYER_OPTIONS)

    assert seen["timeout"] == 180.0


@pytest.mark.unit
def test_fetch_omits_timeout_when_gpio_lacks_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: dict[str, object] = {}

    def gpio_without_timeout(url: str, **rest: object) -> object:
        seen.update(rest)
        return _StubTable()

    rows = _extract_through_fake_gpio(
        monkeypatch, tmp_path, gpio_without_timeout, _SLOW_LAYER_OPTIONS
    )

    assert rows == 1
    assert "timeout" not in seen


# ArcGISLayerSource.fetch output-CRS forwarding tests


def _capturing_extract(captured: dict[str, object]) -> Callable[..., object]:
    """Build a fake gpio.extract_arcgis that records output_crs."""

    def fake_extract_arcgis(url: str, output_crs: str | None = None) -> object:
        captured["output_crs"] = output_crs
        return _StubTable()

    return fake_extract_arcgis


class _NullCrsTable(_StubTable):
    """A gpio.Table stand-in with a CRS, whose write tags the file crs: null."""

    def __init__(self, crs: object) -> None:
        self.crs = crs

    def write(self, path: str) -> None:
        _write_geoparquet_with_null_crs(Path(path))


def test_output_crs_defaults_to_native() -> None:
    assert ExtractionOptions().output_crs == "native"


def test_fetch_forwards_native_output_crs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The default keeps the service CRS by passing output_crs='native' to gpio."""
    captured: dict[str, object] = {}
    _install_gpio(monkeypatch, _capturing_extract(captured))

    _fetch_test_layer(
        tmp_path / "out.parquet", ExtractionOptions(vector=VectorSettings(sort="none"))
    )
    assert captured["output_crs"] == "native"


def test_fetch_forwards_explicit_output_crs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An explicit --output-crs value reaches gpio.extract_arcgis unchanged."""
    captured: dict[str, object] = {}
    _install_gpio(monkeypatch, _capturing_extract(captured))

    _fetch_test_layer(
        tmp_path / "out.parquet",
        ExtractionOptions(output_crs="EPSG:28992", vector=VectorSettings(sort="none")),
    )
    assert captured["output_crs"] == "EPSG:28992"


def test_fetch_warns_when_gpio_lacks_output_crs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """An older gpio without output_crs must warn that it reprojects to WGS84."""

    def fake_extract_arcgis(url: str) -> object:
        return _StubTable()

    _install_gpio(monkeypatch, fake_extract_arcgis)

    with caplog.at_level("WARNING", logger="portolan_cli.extract.arcgis.orchestrator"):
        _fetch_test_layer(
            tmp_path / "out.parquet", ExtractionOptions(vector=VectorSettings(sort="none"))
        )
    assert caplog.messages == [
        (
            "Installed geoparquet-io does not support output CRS selection. "
            "Output uses WGS84 (EPSG:4326), not 'native'."
        )
    ]


def test_fetch_restamps_projected_source_crs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from pyproj import CRS

    rd_new = CRS.from_epsg(28992).to_json_dict()

    def fake_extract_arcgis(url: str, output_crs: str | None = None) -> object:
        return _NullCrsTable(rd_new)

    _install_gpio(monkeypatch, fake_extract_arcgis)

    out = tmp_path / "out.parquet"
    _fetch_test_layer(out, ExtractionOptions(vector=VectorSettings(sort="none")))

    stamped = _read_crs(out)
    assert isinstance(stamped, dict)
    assert stamped["id"] == {"authority": "EPSG", "code": 28992}


def test_fetch_ignores_string_source_crs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def fake_extract_arcgis(url: str, output_crs: str | None = None) -> object:
        return _NullCrsTable("EPSG:28992")

    _install_gpio(monkeypatch, fake_extract_arcgis)

    out = tmp_path / "out.parquet"
    _fetch_test_layer(out, ExtractionOptions(vector=VectorSettings(sort="none")))

    assert _read_crs(out) is None


# _ensure_geoparquet_crs tests


def _write_geoparquet_with_null_crs(path: Path) -> None:
    """Write a minimal GeoParquet whose primary column declares crs: null."""
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq
    from shapely import Point, to_wkb

    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "crs": None, "geometry_types": ["Point"]}},
    }
    table = pa.table({"geometry": pa.array([to_wkb(Point(155000.0, 463000.0))])})
    table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, path)


def _read_crs(path: Path) -> object:
    """Return the PROJJSON CRS of the primary geometry column."""
    import json

    import pyarrow.parquet as pq

    # Close the reader before returning. Windows blocks a replace on the file
    # while a handle stays open.
    with pq.ParquetFile(path) as parquet_file:
        file_metadata = parquet_file.metadata.metadata
        assert file_metadata is not None
        geo = json.loads(file_metadata[b"geo"])
    return geo["columns"][geo["primary_column"]].get("crs")


def test_ensure_geoparquet_crs_stamps_projected_crs(tmp_path: Path) -> None:
    from pyproj import CRS

    path = tmp_path / "rd.parquet"
    _write_geoparquet_with_null_crs(path)
    assert _read_crs(path) is None

    rd_new = CRS.from_epsg(28992).to_json_dict()
    _ensure_geoparquet_crs(path, rd_new)

    stamped = _read_crs(path)
    assert isinstance(stamped, dict)
    assert stamped["id"] == {"authority": "EPSG", "code": 28992}


def test_ensure_geoparquet_crs_leaves_wgs84_null(tmp_path: Path) -> None:
    """A WGS84 source CRS keeps the null tag, which already means CRS84."""
    from pyproj import CRS

    path = tmp_path / "wgs84.parquet"
    _write_geoparquet_with_null_crs(path)

    _ensure_geoparquet_crs(path, CRS.from_epsg(4326).to_json_dict())

    assert _read_crs(path) is None


def test_ensure_geoparquet_crs_ignores_missing_crs(tmp_path: Path) -> None:
    """A None source CRS must not rewrite the file."""
    path = tmp_path / "none.parquet"
    _write_geoparquet_with_null_crs(path)
    before = path.read_bytes()

    _ensure_geoparquet_crs(path, None)

    assert path.read_bytes() == before


def test_ensure_geoparquet_crs_leaves_crs84_null(tmp_path: Path) -> None:
    """An OGC:CRS84 source CRS keeps the null tag, which already means CRS84."""
    from pyproj import CRS

    path = tmp_path / "crs84.parquet"
    _write_geoparquet_with_null_crs(path)

    _ensure_geoparquet_crs(path, CRS("OGC:CRS84").to_json_dict())

    assert _read_crs(path) is None


def test_is_wgs84_crs_matches_epsg_4326() -> None:
    """_is_wgs84_crs must treat EPSG:4326 as the null-equivalent CRS."""
    from pyproj import CRS

    assert _is_wgs84_crs(CRS.from_epsg(4326).to_json_dict()) is True


def test_is_wgs84_crs_matches_ogc_crs84() -> None:
    """_is_wgs84_crs must treat OGC:CRS84 as the null-equivalent CRS."""
    from pyproj import CRS

    assert _is_wgs84_crs(CRS("OGC:CRS84").to_json_dict()) is True


def test_is_wgs84_crs_rejects_projected_crs() -> None:
    """_is_wgs84_crs must return False for a projected CRS."""
    from pyproj import CRS

    assert _is_wgs84_crs(CRS.from_epsg(28992).to_json_dict()) is False


# bbox covering column


def _recording_ops_extract(calls: list[str]) -> Callable[..., object]:
    """A fake gpio.extract_arcgis whose Table records the ops applied to it."""

    class _Table(_StubTable):
        def add_bbox(self) -> _Table:
            calls.append("add_bbox")
            return self

        def sort_hilbert(self) -> _Table:
            calls.append("sort_hilbert")
            return self

    return lambda url, **kwargs: _Table()


@pytest.mark.unit
def test_fetch_adds_bbox_before_sorting(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[str] = []
    _install_gpio(monkeypatch, _recording_ops_extract(calls))

    _fetch_test_layer(tmp_path / "out.parquet", ExtractionOptions())

    assert calls == ["add_bbox", "sort_hilbert"]


@pytest.mark.unit
def test_fetch_honours_add_bbox_false(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An operator who turns the column off gets a file without it."""
    calls: list[str] = []
    _install_gpio(monkeypatch, _recording_ops_extract(calls))

    _fetch_test_layer(
        tmp_path / "out.parquet", ExtractionOptions(vector=VectorSettings(add_bbox=False))
    )

    assert calls == ["sort_hilbert"]


def _no_geometry_extract(calls: list[str]) -> Callable[..., object]:
    """A geoparquet_io stand-in whose Table reports no geometry column."""

    class _Table(_StubTable):
        geometry_column = None

        def add_bbox(self) -> _Table:
            calls.append("add_bbox")
            raise AssertionError("add_bbox must not run on a table with no geometry")

        def sort_hilbert(self) -> _Table:
            calls.append("sort_hilbert")
            raise AssertionError("sort_hilbert must not run on a table with no geometry")

    return lambda url, **kwargs: _Table()


@pytest.mark.unit
def test_fetch_skips_spatial_ops_without_geometry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[str] = []
    _install_gpio(monkeypatch, _no_geometry_extract(calls))

    _fetch_layer(
        "https://x/rest/services/F/FeatureServer",
        LayerInfo(id=1, name="Attributes", layer_type="Table"),
        tmp_path / "out.parquet",
        ExtractionOptions(),
    )

    assert calls == []
    assert (tmp_path / "out.parquet").exists()


# Layers without Query capability

NO_QUERY_REASON = "skipped: no Query capability (tiles-only)"


def _tiles_only_discovery() -> ServiceDiscoveryResult:
    return ServiceDiscoveryResult(
        layers=[],
        skipped_layers=[LayerInfo(id=0, name="punten", layer_type="Feature Layer")],
        skip_reason=NO_QUERY_REASON,
    )


def test_single_service_reports_no_query_layers_as_skipped(tmp_path: Path) -> None:
    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers",
            return_value=_tiles_only_discovery(),
        ),
        patch.object(ArcGISLayerSource, "fetch") as mock_extract,
    ):
        report = extract_arcgis_catalog(
            url=TEST_FEATURE_SERVER_URL,
            output_dir=tmp_path,
            options=ExtractionOptions(raw=True),
        )

    mock_extract.assert_not_called()
    assert [r.status for r in report.layers] == ["skipped"]
    assert report.layers[0].error == NO_QUERY_REASON
    assert report.summary.skipped == 1
    assert report.summary.failed == 0


def test_single_service_skipped_layers_respect_layer_filter(tmp_path: Path) -> None:
    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers",
            return_value=_tiles_only_discovery(),
        ),
        pytest.raises(NoLayersSelectedError, match="matches the layer filters"),
    ):
        extract_arcgis_catalog(
            url=TEST_FEATURE_SERVER_URL,
            output_dir=tmp_path,
            layer_exclude=["punten"],
            options=ExtractionOptions(raw=True),
        )


def test_services_root_keeps_the_service_order_with_skipped_layers(tmp_path: Path) -> None:
    results = {
        "https://x/rest/services/Tiles/MapServer": _tiles_only_discovery(),
        "https://x/rest/services/Good/FeatureServer": ServiceDiscoveryResult(
            layers=[LayerInfo(id=0, name="roads", layer_type="Feature Layer")]
        ),
    }
    services = [ServiceInfo("Tiles", "MapServer"), ServiceInfo("Good", "FeatureServer")]

    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive",
            return_value=(services, FolderTraversal(visited=[], skipped=[], service_count=2)),
        ),
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers",
            side_effect=lambda url, client=None: results[url],
        ),
    ):
        found = ArcGISLayerSource().discover("https://x/rest/services", LayerSourceOptions())

    assert [(ref.name, ref.path, ref.skip_reason) for ref in found.layers] == [
        ("punten", "tiles/punten", f"Tiles: {NO_QUERY_REASON}"),
        ("roads", "good", None),
    ]


@pytest.mark.parametrize(
    ("copyrights", "producer"),
    [
        (("City of Philadelphia", "City of Philadelphia "), "City of Philadelphia"),
        (("A", "B"), None),
    ],
)
def test_services_root_names_the_producer_the_services_share(
    copyrights: tuple[str, str], producer: str | None
) -> None:
    roads = [LayerInfo(id=0, name="roads", layer_type="Feature Layer")]
    services = [ServiceInfo("A", "FeatureServer"), ServiceInfo("B", "FeatureServer")]
    results = iter(ServiceDiscoveryResult(layers=roads, copyright_text=text) for text in copyrights)

    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive",
            return_value=(services, FolderTraversal(visited=[], skipped=[], service_count=2)),
        ),
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers",
            side_effect=lambda url, client=None: next(results),
        ),
    ):
        found = ArcGISLayerSource().discover("https://x/rest/services", LayerSourceOptions())

    assert found.catalog_seed is not None
    assert found.catalog_seed.attribution == producer


def test_services_root_reports_no_query_layers_as_skipped_not_failed(tmp_path: Path) -> None:
    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive",
            return_value=(
                [ServiceInfo("Tiles", "MapServer")],
                FolderTraversal(visited=[], skipped=[], service_count=1),
            ),
        ),
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers",
            return_value=_tiles_only_discovery(),
        ),
    ):
        report = extract_arcgis_catalog(
            url="https://services-eu1.arcgis.com/abc/ArcGIS/rest/services",
            output_dir=tmp_path,
            options=ExtractionOptions(raw=True),
        )

    assert [r.status for r in report.layers] == ["skipped"]
    assert report.layers[0].error == f"Tiles: {NO_QUERY_REASON}"
    assert report.summary.failed == 0
    assert report.summary.skipped == 1


def test_services_root_filters_skipped_layers_and_keeps_each_reason(tmp_path: Path) -> None:
    root = "https://services-eu1.arcgis.com/abc/ArcGIS/rest/services"
    tiles = {
        f"{root}/A/MapServer": ("A", "punten"),
        f"{root}/B/MapServer": ("B", "lijnen"),
    }

    def fake_discover(url: str, client: ArcGISClient | None = None) -> ServiceDiscoveryResult:
        return ServiceDiscoveryResult(
            layers=[],
            skipped_layers=[LayerInfo(id=0, name=tiles[url][1], layer_type="Feature Layer")],
            skip_reason=NO_QUERY_REASON,
        )

    with (
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_services_recursive",
            return_value=(
                [ServiceInfo("A", "MapServer"), ServiceInfo("B", "MapServer")],
                FolderTraversal(visited=[], skipped=[], service_count=2),
            ),
        ),
        patch(
            "portolan_cli.extract.arcgis.orchestrator.discover_layers", side_effect=fake_discover
        ),
    ):
        report = extract_arcgis_catalog(
            url=root,
            output_dir=tmp_path,
            layer_exclude=["punten"],
            options=ExtractionOptions(raw=True),
        )

    assert [(r.name, r.error) for r in report.layers] == [("lijnen", f"B: {NO_QUERY_REASON}")]


# Layer URLs, tables, and the layer identity in errors

_PARKS_AND_ROADS = ServiceDiscoveryResult(
    layers=[
        LayerInfo(id=0, name="Parks", layer_type="Feature Layer"),
        LayerInfo(id=1, name="Roads", layer_type="Feature Layer"),
    ],
    tables=[LayerInfo(id=2, name="zoning_descriptions", layer_type="Table")],
)


def _discover(source: str, found: ServiceDiscoveryResult, **options: Any) -> Discovery:
    with patch(
        "portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found
    ) as mock:
        discovery = ArcGISLayerSource(ExtractionOptions(**options)).discover(
            source, LayerSourceOptions()
        )
    assert mock.call_args.args[0] == TEST_FEATURE_SERVER_URL
    return discovery


@pytest.mark.unit
def test_layer_url_discovers_that_one_layer_as_named() -> None:
    discovery = _discover(f"{TEST_FEATURE_SERVER_URL}/1", _PARKS_AND_ROADS)

    assert [(ref.id, ref.name, ref.explicit) for ref in discovery.layers] == [(1, "Roads", True)]
    assert discovery.source_url == TEST_FEATURE_SERVER_URL


@pytest.mark.unit
def test_service_url_with_a_query_builds_layer_urls_without_it() -> None:
    """A pasted ``?f=json&token=T`` URL gives ``.../FeatureServer/0``, and T works as --token."""
    layer_source = ArcGISLayerSource(ExtractionOptions())
    with patch(
        "portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=_PARKS_AND_ROADS
    ) as mock:
        discovery = layer_source.discover(
            f"{TEST_FEATURE_SERVER_URL}?f=json&token=T", LayerSourceOptions()
        )

    assert [ref.data.url for ref in discovery.layers] == [
        f"{TEST_FEATURE_SERVER_URL}/0",
        f"{TEST_FEATURE_SERVER_URL}/1",
    ]
    assert (mock.call_args.args[0], mock.call_args.args[1].token) == (TEST_FEATURE_SERVER_URL, "T")
    assert layer_source.options.token == "T"


@pytest.mark.unit
def test_layer_url_can_name_a_table() -> None:
    discovery = _discover(f"{TEST_FEATURE_SERVER_URL}/2", _PARKS_AND_ROADS)

    assert [(ref.name, ref.kind, ref.explicit) for ref in discovery.layers] == [
        ("zoning_descriptions", "table", True)
    ]


@pytest.mark.unit
def test_layer_url_for_a_missing_layer_fails() -> None:
    from portolan_cli.extract.arcgis.discovery import ArcGISDiscoveryError

    with pytest.raises(ArcGISDiscoveryError) as caught:
        _discover(f"{TEST_FEATURE_SERVER_URL}/7", _PARKS_AND_ROADS)

    assert str(caught.value) == (
        f"The service {TEST_FEATURE_SERVER_URL} has no layer 7. "
        "Its layers and tables: 0 (Parks), 1 (Roads), 2 (zoning_descriptions)"
    )


@pytest.mark.unit
def test_tables_join_the_layers_only_with_include_tables() -> None:
    without = _discover(TEST_FEATURE_SERVER_URL, _PARKS_AND_ROADS)
    with_tables = _discover(TEST_FEATURE_SERVER_URL, _PARKS_AND_ROADS, include_tables=True)

    assert [ref.name for ref in without.layers] == ["Parks", "Roads"]
    assert [(ref.name, ref.kind) for ref in with_tables.layers] == [
        ("Parks", "layer"),
        ("Roads", "layer"),
        ("zoning_descriptions", "table"),
    ]


@pytest.mark.unit
def test_tables_only_service_fails_and_names_the_flag(tmp_path: Path) -> None:
    tables_only = ServiceDiscoveryResult(
        layers=[], tables=[LayerInfo(id=0, name="zoning_descriptions", layer_type="Table")]
    )

    with (
        patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=tables_only),
        pytest.raises(NoLayersSelectedError) as caught,
    ):
        extract_arcgis_catalog(
            url=TEST_FEATURE_SERVER_URL, output_dir=tmp_path, options=ExtractionOptions(raw=True)
        )

    assert caught.value.message == (
        f"No layers to extract from {TEST_FEATURE_SERVER_URL}. The service lists 1 table and "
        "no layers. Pass --include-tables to extract tables."
    )


@pytest.mark.unit
def test_include_tables_flag_reaches_the_extraction(tmp_path: Path) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    with patch(
        "portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=_PARKS_AND_ROADS
    ):
        result = CliRunner().invoke(
            cli,
            [
                "extract",
                "arcgis",
                TEST_FEATURE_SERVER_URL,
                str(tmp_path / "o"),
                "--dry-run",
                "--include-tables",
            ],
        )

    assert result.exit_code == 0, result.output
    assert "zoning_descriptions (ID: 2)" in result.output


@pytest.mark.unit
def test_fetch_error_keeps_the_layer_identity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from portolan_cli.extract.arcgis.orchestrator import ArcGISLayerError

    def failing_gpio(url: str, **_: object) -> object:
        raise OSError("IO Error: Failed to read GeoJSON data")

    _install_gpio(monkeypatch, failing_gpio)

    with pytest.raises(ArcGISLayerError) as caught:
        _fetch_test_layer(
            tmp_path / "out.parquet", ExtractionOptions(vector=VectorSettings(sort="none"))
        )

    assert str(caught.value) == (
        "Layer L (id 0) at https://x/rest/services/F/FeatureServer/0: "
        "OSError: IO Error: Failed to read GeoJSON data"
    )


@pytest.mark.unit
def test_a_table_with_the_name_of_a_layer_does_not_move_the_layer() -> None:
    found = ServiceDiscoveryResult(
        layers=[LayerInfo(id=0, name="Roads", layer_type="Feature Layer")],
        tables=[LayerInfo(id=1, name="Roads", layer_type="Table")],
    )
    service = "https://x.example/arcgis/rest/services/Base/MapServer"

    def paths(url: str, *, include_tables: bool = False) -> list[str | None]:
        source = ArcGISLayerSource(ExtractionOptions(include_tables=include_tables))
        found_layers = source.discover(url, LayerSourceOptions()).layers
        return [ref.path for ref in separate_layers(found_layers)]

    with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found):
        assert paths(service) == ["roads"]
        assert paths(f"{service}/0") == ["roads"]
        assert paths(f"{service}/1") == ["roads_table"]
        assert paths(service, include_tables=True) == ["roads", "roads_table"]
        assert paths(f"{service}/0", include_tables=True) == ["roads"]


@pytest.mark.unit
def test_a_table_does_not_take_the_path_of_another_layer() -> None:
    names = ["Roads", "Roads table"]
    found = ServiceDiscoveryResult(
        layers=[LayerInfo(id=i, name=n, layer_type="Feature Layer") for i, n in enumerate(names)],
        tables=[LayerInfo(id=2, name="Roads", layer_type="Table")],
    )
    source = ArcGISLayerSource(ExtractionOptions(include_tables=True))

    with patch("portolan_cli.extract.arcgis.orchestrator.discover_layers", return_value=found):
        refs = source.discover("https://x.example/rest/services/B/MapServer", LayerSourceOptions())

    paths = [ref.path for ref in separate_layers(refs.layers)]
    assert paths == ["roads", "roads_table", "roads_table_table"]
