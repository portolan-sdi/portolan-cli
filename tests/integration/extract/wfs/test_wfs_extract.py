"""Integration tests for WFS extraction."""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from portolan_cli.extract.common.report import source_options_digest
from portolan_cli.extract.common.source import (
    LayerRef,
    build_catalog,
)
from portolan_cli.extract.wfs.discovery import LayerInfo, WFSDiscoveryResult
from portolan_cli.extract.wfs.orchestrator import (
    ExtractionOptions,
    WFSLayerSource,
    extract_wfs_catalog,
)
from portolan_core.licensing import ResolvedLicense
from tests.support.extract import (
    make_layer_result,
    make_report,
    make_wfs_discovery,
    make_wfs_layer,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from portolan_cli.extract.common.report import (
        ExtractionReport,
        LayerResult,
    )

make_layer_info = make_wfs_layer
make_discovery_result = make_wfs_discovery

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("no_extract_side_requests")]

FIXTURES_DIR = Path(__file__).parent.parent.parent.parent / "fixtures"


def copy_fixture_fetch(
    rows: int, calls: list[Any] | None = None, *, names: bool = False
) -> Callable[[str, LayerRef, Path], int]:
    """Build a WFSLayerSource.fetch fake that copies the fixture GeoParquet."""

    def fetch(service_url: str, layer: LayerRef, output_path: Path) -> int:
        if calls is not None:
            calls.append(layer.name if names else layer)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(FIXTURES_DIR / "simple.parquet", output_path)
        return rows

    return fetch


# Building the catalog directly skips the license resolution the driver does
# before its download, so the license is passed in here.
TEST_LICENSE = ResolvedLicense(license_id="CC-BY-4.0", license_url=None)


def _auto_init_catalog(
    output_dir: Path,
    report: ExtractionReport,
    discovery: WFSDiscoveryResult | None,
    resolved_license: ResolvedLicense,
) -> None:
    """Build the catalog for ``report`` through the shared driver seam."""
    found = discovery or make_discovery_result(
        [make_layer_info(r.name, r.id) for r in report.layers], service_url=report.source_url
    )
    built = WFSLayerSource().discovery_from(report.source_url, found, "1.1.0")
    paths = {
        r.name: PurePath(r.output_path).parent.as_posix() for r in report.layers if r.output_path
    }
    built.layers = [replace(ref, path=paths.get(ref.name, ref.path)) for ref in built.layers]
    build_catalog(WFSLayerSource(), built, output_dir, report, resolved_license=resolved_license)


def _extract_one_layer(output_dir: Path, options: ExtractionOptions) -> None:
    """Extract one fake layer named 'test' into ``output_dir``."""
    discovery = make_discovery_result([make_layer_info("test", 0)])
    with (
        patch("portolan_cli.extract.wfs.orchestrator.discover_layers", return_value=discovery),
        patch.object(WFSLayerSource, "fetch", side_effect=copy_fixture_fetch(rows=100)),
    ):
        extract_wfs_catalog(url="https://example.com/wfs", output_dir=output_dir, options=options)


class TestWFSAutoInitCatalog:
    """Tests for automatic catalog initialization after WFS extraction."""

    def test_auto_init_creates_catalog_json(self, tmp_path: Path) -> None:
        """_auto_init_catalog creates catalog.json at output root."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "buildings"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "buildings.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="buildings",
                    output_path="buildings/buildings.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        _auto_init_catalog(output_dir, report, None, TEST_LICENSE)

        assert (output_dir / "catalog.json").exists(), "catalog.json should be created"

    def test_auto_init_creates_config_yaml(self, tmp_path: Path) -> None:
        """_auto_init_catalog creates .portolan/config.yaml sentinel."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "roads"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "roads.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="roads",
                    output_path="roads/roads.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        _auto_init_catalog(output_dir, report, None, TEST_LICENSE)

        assert (output_dir / ".portolan" / "config.yaml").exists(), "config.yaml should exist"

    def test_auto_init_creates_collection_per_layer(self, tmp_path: Path) -> None:
        """Each extracted WFS layer becomes a STAC collection."""
        output_dir = tmp_path / "multi_layer"
        output_dir.mkdir()

        layers: list[LayerResult] = []
        for layer_name in ["buildings", "roads"]:
            layer_dir = output_dir / layer_name
            layer_dir.mkdir()

            fixture_path = FIXTURES_DIR / "simple.parquet"
            output_parquet = layer_dir / f"{layer_name}.parquet"
            shutil.copy(fixture_path, output_parquet)

            layers.append(
                make_layer_result(
                    layer_id=len(layers),
                    name=layer_name,
                    output_path=f"{layer_name}/{layer_name}.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            )

        report = make_report(layers=layers)

        _auto_init_catalog(output_dir, report, None, TEST_LICENSE)

        assert (output_dir / "buildings" / "collection.json").exists()
        assert (output_dir / "roads" / "collection.json").exists()

    def test_auto_init_skipped_when_no_successful_layers(self, tmp_path: Path) -> None:
        """No catalog created when all layers failed."""
        output_dir = tmp_path / "failed_extraction"
        output_dir.mkdir()

        report = make_report(
            layers=[
                make_layer_result(
                    status="failed",
                    output_path=None,
                    error="WFS service unavailable",
                )
            ],
        )

        _auto_init_catalog(output_dir, report, None, TEST_LICENSE)

        assert not (output_dir / "catalog.json").exists()
        assert not (output_dir / ".portolan").exists()


class TestWFSViaLinks:
    """Tests for WFS provenance via links."""

    def test_via_link_uses_getfeature_url(self, tmp_path: Path) -> None:
        """Via links use GetFeature-style WFS URLs."""
        output_dir = tmp_path / "via_test"
        output_dir.mkdir()

        layer_dir = output_dir / "parcels"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "parcels.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="ns:parcels",
                    output_path="parcels/parcels.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
            source_url="https://geoserver.example.com/wfs",
        )

        _auto_init_catalog(output_dir, report, None, TEST_LICENSE)

        collection_path = output_dir / "parcels" / "collection.json"
        assert collection_path.exists()

        collection = json.loads(collection_path.read_text())
        via_links = [link for link in collection.get("links", []) if link.get("rel") == "via"]

        assert len(via_links) == 1
        via_link = via_links[0]
        assert "service=WFS" in via_link["href"]
        assert "request=GetFeature" in via_link["href"]
        # URL-encoded colon: ns:parcels → ns%3Aparcels
        assert "typename=ns%3Aparcels" in via_link["href"]


class TestWFSExtractOrchestrator:
    """Integration tests for extract_wfs_catalog orchestrator."""

    def test_dry_run_does_not_create_files(self, tmp_path: Path) -> None:
        """Dry run lists layers without creating output."""
        output_dir = tmp_path / "dry_run_output"

        layers = [
            make_layer_info("buildings", 0),
            make_layer_info("roads", 1),
        ]
        discovery = make_discovery_result(layers)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            report = extract_wfs_catalog(
                url="https://example.com/wfs",
                output_dir=output_dir,
                options=ExtractionOptions(dry_run=True),
            )

        assert len(report.layers) == 2
        assert all(layer.status == "pending" for layer in report.layers)
        assert not output_dir.exists(), "dry run should not create output directory"

    def test_raw_mode_skips_catalog_init(self, tmp_path: Path) -> None:
        """raw=True creates files but skips STAC catalog."""
        output_dir = tmp_path / "raw_output"
        _extract_one_layer(output_dir, ExtractionOptions(raw=True))

        assert not (output_dir / "catalog.json").exists(), "raw mode should not create catalog"
        assert (output_dir / ".portolan" / "extraction-report.json").exists()

    def test_default_mode_creates_catalog(self, tmp_path: Path) -> None:
        """Default extraction creates STAC catalog."""
        output_dir = tmp_path / "catalog_output"
        _extract_one_layer(output_dir, ExtractionOptions(raw=False, license="CC-BY-4.0"))

        assert (output_dir / "catalog.json").exists(), "default extraction should create catalog"
        assert (output_dir / ".portolan" / "config.yaml").exists()

    def test_layer_filter_reduces_extraction(self, tmp_path: Path) -> None:
        """Layer filter limits which layers are extracted."""
        output_dir = tmp_path / "filtered_output"

        layers = [
            make_layer_info("buildings", 0),
            make_layer_info("roads", 1),
            make_layer_info("water", 2),
        ]
        discovery = make_discovery_result(layers)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            report = extract_wfs_catalog(
                url="https://example.com/wfs",
                output_dir=output_dir,
                layer_filter=["buildings"],
                options=ExtractionOptions(dry_run=True),
            )

        assert len(report.layers) == 1
        assert report.layers[0].name == "buildings"

    def test_layer_exclude_removes_matching(self, tmp_path: Path) -> None:
        """Layer exclude removes matching layers."""
        output_dir = tmp_path / "excluded_output"

        layers = [
            make_layer_info("buildings", 0),
            make_layer_info("test_data", 1),
        ]
        discovery = make_discovery_result(layers)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            report = extract_wfs_catalog(
                url="https://example.com/wfs",
                output_dir=output_dir,
                layer_exclude=["test_*"],
                options=ExtractionOptions(dry_run=True),
            )

        assert len(report.layers) == 1
        assert report.layers[0].name == "buildings"


class TestParallelExtraction:
    """Tests for parallel layer extraction with workers > 1."""

    def test_parallel_workers_extract_concurrently(self, tmp_path: Path) -> None:
        """Multiple workers extract layers in parallel."""
        output_dir = tmp_path / "parallel_output"
        layers = [
            make_layer_info("layer_a", 0),
            make_layer_info("layer_b", 1),
            make_layer_info("layer_c", 2),
            make_layer_info("layer_d", 3),
        ]
        discovery = make_discovery_result(layers)

        extracted_layers: list[str] = []

        mock_extract_side_effect = copy_fixture_fetch(rows=100, calls=extracted_layers, names=True)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            with patch.object(WFSLayerSource, "fetch", side_effect=mock_extract_side_effect):
                report = extract_wfs_catalog(
                    url="https://example.com/wfs",
                    output_dir=output_dir,
                    options=ExtractionOptions(raw=True, workers=2),
                )

        # All 4 layers should be extracted
        assert len(extracted_layers) == 4
        assert report.summary.succeeded == 4
        assert set(extracted_layers) == {"layer_a", "layer_b", "layer_c", "layer_d"}

    def test_single_worker_extracts_sequentially(self, tmp_path: Path) -> None:
        """Single worker extracts layers in order."""
        output_dir = tmp_path / "sequential_output"
        layers = [
            make_layer_info("layer_a", 0),
            make_layer_info("layer_b", 1),
        ]
        discovery = make_discovery_result(layers)

        extraction_order: list[str] = []

        mock_extract_side_effect = copy_fixture_fetch(rows=100, calls=extraction_order, names=True)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            with patch.object(WFSLayerSource, "fetch", side_effect=mock_extract_side_effect):
                extract_wfs_catalog(
                    url="https://example.com/wfs",
                    output_dir=output_dir,
                    options=ExtractionOptions(raw=True, workers=1),
                )

        # Sequential extraction should preserve order
        assert extraction_order == ["layer_a", "layer_b"]


class TestWFSResume:
    """Tests for WFS extraction resume functionality."""

    @pytest.mark.parametrize(
        "changed",
        [
            {"limit": 10},
            {"bbox": (1.0, 2.0, 3.0, 4.0)},
            {"output_crs": "EPSG:4326"},
            {"sort_by": "id"},
            {"page_size": 5},
            {"auto_tile": False},
        ],
    )
    def test_resume_refetches_with_changed_content_options(
        self, tmp_path: Path, changed: dict[str, Any]
    ) -> None:
        discovery = make_discovery_result([make_layer_info("roads", 0)])
        with (
            patch("portolan_cli.extract.wfs.orchestrator.discover_layers", return_value=discovery),
            patch.object(WFSLayerSource, "fetch", side_effect=copy_fixture_fetch(rows=10)) as fetch,
        ):
            first = extract_wfs_catalog(
                "https://example.com/wfs", tmp_path, options=ExtractionOptions(raw=True, **changed)
            )
            extract_wfs_catalog(
                "https://example.com/wfs",
                tmp_path,
                options=ExtractionOptions(raw=True, resume=True, **changed),
            )
            assert fetch.call_count == 1
            report = extract_wfs_catalog(
                "https://example.com/wfs",
                tmp_path,
                options=ExtractionOptions(raw=True, resume=True),
            )

        assert fetch.call_count == 2
        assert report.layers[0].source_options_sha256 != first.layers[0].source_options_sha256

    def test_resume_skips_completed_layers(self, tmp_path: Path) -> None:
        """Resume mode skips layers that already succeeded."""
        output_dir = tmp_path / "resume_test"
        output_dir.mkdir()
        (output_dir / ".portolan").mkdir()

        fixture_src = FIXTURES_DIR / "simple.parquet"
        layer_dir = output_dir / "buildings"
        layer_dir.mkdir()
        shutil.copy(fixture_src, layer_dir / "buildings.parquet")

        existing_report = make_report(
            layers=[
                make_layer_result(
                    layer_id=0,
                    name="buildings",
                    status="success",
                    output_path="buildings/buildings.parquet",
                ),
                make_layer_result(
                    layer_id=1,
                    name="roads",
                    status="failed",
                    output_path=None,
                    error="Network error",
                ),
            ],
        )
        existing_report.layers[0].source_identity = ("https://example.com/wfs", "buildings")
        existing_report.layers[0].source_options_sha256 = source_options_digest(
            {
                "limit": None,
                "bbox": None,
                "output_crs": None,
                "sort_by": None,
                "wfs_version": "1.1.0",
                "page_size": 100000,
                "auto_tile": True,
            }
        )
        report_path = output_dir / ".portolan" / "extraction-report.json"
        report_path.write_text(json.dumps(existing_report.to_dict()))

        layers = [
            make_layer_info("roads", 0),
            make_layer_info("buildings", 1),
        ]
        discovery = make_discovery_result(layers)

        extract_calls: list[LayerRef] = []

        mock_extract_side_effect = copy_fixture_fetch(rows=50, calls=extract_calls, names=False)

        with patch("portolan_cli.extract.wfs.orchestrator.discover_layers") as mock_discover:
            mock_discover.return_value = discovery

            with patch.object(WFSLayerSource, "fetch", side_effect=mock_extract_side_effect):
                report = extract_wfs_catalog(
                    url="https://example.com/wfs",
                    output_dir=output_dir,
                    options=ExtractionOptions(resume=True, raw=True),
                )

        assert len(extract_calls) == 1, "Should only extract failed layer"
        assert extract_calls[0].name == "roads"
        assert [(layer.name, layer.id) for layer in report.layers] == [
            ("roads", 0),
            ("buildings", 1),
        ]
        assert report.summary.succeeded == 2
        assert report.summary.failed == 0


class TestWFSMetadataPropagation:
    """WFS extraction --auto puts GetCapabilities and ISO 19139 metadata in the STAC files."""

    def test_service_title_propagates_to_catalog(self, tmp_path: Path) -> None:
        """WFS service title from GetCapabilities populates catalog.json title."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "buildings"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "buildings.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="buildings",
                    output_path="buildings/buildings.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        # Discovery result with rich service metadata
        discovery = WFSDiscoveryResult(
            service_url="https://example.com/wfs",
            layers=[make_layer_info("buildings", 0)],
            service_title="INSPIRE Buildings Service",
            service_abstract="This service provides building footprints compliant with INSPIRE directive",
            provider="National Mapping Agency",
            keywords=["inspire", "buildings", "cadastre"],
            access_constraints=None,
            fees=None,
        )

        _auto_init_catalog(output_dir, report, discovery, TEST_LICENSE)

        catalog_json = json.loads((output_dir / "catalog.json").read_text())
        assert catalog_json.get("title") == "INSPIRE Buildings Service", (
            "Catalog title should be set from WFS service title"
        )
        assert "building footprints" in catalog_json.get("description", "").lower(), (
            "Catalog description should contain service abstract"
        )

    def test_service_abstract_propagates_to_catalog_description(self, tmp_path: Path) -> None:
        """WFS service abstract from GetCapabilities populates catalog.json description."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "roads"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "roads.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="roads",
                    output_path="roads/roads.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        discovery = WFSDiscoveryResult(
            service_url="https://example.com/wfs",
            layers=[make_layer_info("roads", 0)],
            service_title="Transport Network Service",
            service_abstract="Comprehensive road network data including highways, local roads, and paths",
            provider=None,
            keywords=None,
            access_constraints=None,
            fees=None,
        )

        _auto_init_catalog(output_dir, report, discovery, TEST_LICENSE)

        catalog_json = json.loads((output_dir / "catalog.json").read_text())
        assert "road network" in catalog_json.get("description", "").lower()

    def test_layer_metadata_propagates_to_collection(self, tmp_path: Path) -> None:
        """WFS layer title/abstract from GetCapabilities populates collection.json."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "parcels"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "parcels.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="parcels",
                    output_path="parcels/parcels.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        # Create layer with rich metadata
        layer_info = LayerInfo(
            name="parcels",
            typename="ns:Parcels",
            title="Land Parcels",
            abstract="Cadastral parcel boundaries with ownership and land use information",
            keywords=["cadastre", "parcels", "land use"],
            bbox=None,
            id=0,
        )

        discovery = WFSDiscoveryResult(
            service_url="https://example.com/wfs",
            layers=[layer_info],
            service_title="Cadastre Service",
            service_abstract="Cadastral data",
            provider=None,
            keywords=None,
            access_constraints=None,
            fees=None,
        )

        _auto_init_catalog(output_dir, report, discovery, TEST_LICENSE)

        collection_json = json.loads((layer_dir / "collection.json").read_text())
        assert collection_json.get("title") == "Land Parcels", (
            "Collection title should be set from layer title"
        )
        assert "parcel boundaries" in collection_json.get("description", "").lower(), (
            "Collection description should contain layer abstract"
        )

    def test_technical_service_title_filtered(self, tmp_path: Path) -> None:
        """Technical service titles like 'wfs_service_v2' are filtered out."""
        output_dir = tmp_path / "test_catalog"
        output_dir.mkdir()

        layer_dir = output_dir / "test"
        layer_dir.mkdir()
        fixture_path = FIXTURES_DIR / "simple.parquet"
        output_parquet = layer_dir / "test.parquet"
        shutil.copy(fixture_path, output_parquet)

        report = make_report(
            layers=[
                make_layer_result(
                    name="test",
                    output_path="test/test.parquet",
                    size_bytes=output_parquet.stat().st_size,
                )
            ],
        )

        # Technical/identifier-like service title should be filtered
        discovery = WFSDiscoveryResult(
            service_url="https://example.com/wfs",
            layers=[make_layer_info("test", 0)],
            service_title="wfs_service_internal_v2",  # Technical name
            service_abstract="A meaningful service description with proper explanation",
            provider=None,
            keywords=None,
            access_constraints=None,
            fees=None,
        )

        _auto_init_catalog(output_dir, report, discovery, TEST_LICENSE)

        catalog_json = json.loads((output_dir / "catalog.json").read_text())
        # Technical title should be filtered
        title = catalog_json.get("title")
        assert title is None or "wfs_service_internal_v2" not in title, (
            f"Technical service title leaked into catalog: {title}"
        )
        # Description should be set from the meaningful abstract
        assert "meaningful service description" in catalog_json.get("description", "").lower()


class TestProjectedCRSBBoxRegression:
    """A projected-CRS extraction writes a pure WGS84 collection extent bbox.

    Regression for https://github.com/portolan-sdi/portolan-cli/issues/377
    """

    def test_portolan_transforms_projected_bbox_to_wgs84(self, tmp_path: Path) -> None:
        """Portolan's CRS module transforms projected bbox to WGS84."""
        from portolan_cli.crs import transform_bbox_to_wgs84

        # Bbox in EPSG:3035 (European projected CRS) - roughly Belgium
        projected_bbox = (3800000.0, 3000000.0, 4100000.0, 3200000.0)

        # Transform to WGS84
        wgs84_bbox = transform_bbox_to_wgs84(projected_bbox, "EPSG:3035")

        minx, miny, maxx, maxy = wgs84_bbox

        # All values must be in WGS84 range
        assert -180 <= minx <= 180, f"minx {minx} not in WGS84 longitude range"
        assert -90 <= miny <= 90, f"miny {miny} not in WGS84 latitude range"
        assert -180 <= maxx <= 180, f"maxx {maxx} not in WGS84 longitude range"
        assert -90 <= maxy <= 90, f"maxy {maxy} not in WGS84 latitude range"

        # Sanity check: bbox should be roughly Belgium/Netherlands region
        # EPSG:3035 coords (3.8M-4.1M, 3.0M-3.2M) map to roughly lon 2-10, lat 48-54
        assert 0 < minx < 15, f"minx {minx} not in expected region"
        assert 45 < miny < 60, f"miny {miny} not in expected region"
        assert 0 < maxx < 15, f"maxx {maxx} not in expected region"
        assert 45 < maxy < 60, f"maxy {maxy} not in expected region"

    def test_wgs84_passthrough_unchanged(self, tmp_path: Path) -> None:
        """Data already in WGS84 passes through unchanged."""
        from portolan_cli.crs import transform_bbox_to_wgs84

        # Bbox already in WGS84 (Belgium approx)
        wgs84_bbox = (2.5, 49.5, 6.5, 51.5)

        # Transform should return unchanged
        result = transform_bbox_to_wgs84(wgs84_bbox, "EPSG:4326")

        assert abs(result[0] - 2.5) < 0.01, f"minx {result[0]} drifted from 2.5"
        assert abs(result[1] - 49.5) < 0.01, f"miny {result[1]} drifted from 49.5"
        assert abs(result[2] - 6.5) < 0.01, f"maxx {result[2]} drifted from 6.5"
        assert abs(result[3] - 51.5) < 0.01, f"maxy {result[3]} drifted from 51.5"

    def test_mixed_coordinates_obviously_invalid(self) -> None:
        """Mixed WGS84/projected coordinates are detected as invalid."""
        from portolan_cli.crs import is_likely_wgs84_bbox

        # The bug produced this mixed bbox
        mixed_bbox = (2.84, 49.50, 4065342.57, 3100515.54)

        # Validation should detect this is NOT a valid WGS84 bbox
        # because maxx (4065342.57) > 180 and maxy (3100515.54) > 90
        assert is_likely_wgs84_bbox(mixed_bbox) is False, (
            "Mixed CRS bbox should be detected as invalid WGS84"
        )
