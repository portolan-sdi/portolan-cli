"""Tests for ImageServer extraction orchestrator."""

from __future__ import annotations

from datetime import UTC
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from portolan_cli.extract.arcgis.imageserver.discovery import ImageServerMetadata
from portolan_cli.extract.arcgis.imageserver.extractor import (
    ExtractionConfig,
    ExtractionResult,
    ImageServerExtractionError,
    download_tile,
    extract_imageserver,
)
from portolan_cli.extract.arcgis.imageserver.tiling import TileSpec
from tests.unit.extract.arcgis.imageserver import requires_lerc

if TYPE_CHECKING:
    from collections.abc import Callable

# Fixtures


@pytest.fixture
def sample_metadata() -> ImageServerMetadata:
    """Standard ImageServer metadata for testing."""
    return ImageServerMetadata(
        name="TestImageServer",
        band_count=1,
        pixel_type="F32",
        pixel_size_x=10.0,
        pixel_size_y=10.0,
        full_extent={
            "xmin": 0,
            "ymin": 0,
            "xmax": 10000,
            "ymax": 10000,
            "spatialReference": {"wkid": 4326},
        },
        max_image_width=4096,
        max_image_height=4096,
        capabilities=["Image", "Metadata"],
        description="Test service",
    )


@pytest.fixture
def small_extent_metadata() -> ImageServerMetadata:
    """Metadata with small extent (single tile)."""
    return ImageServerMetadata(
        name="SmallService",
        band_count=1,
        pixel_type="U8",
        pixel_size_x=1.0,
        pixel_size_y=1.0,
        full_extent={
            "xmin": 0,
            "ymin": 0,
            "xmax": 100,
            "ymax": 100,
            "spatialReference": {"wkid": 4326},
        },
        max_image_width=4096,
        max_image_height=4096,
        capabilities=["Image"],
    )


@pytest.fixture
def sample_tile() -> TileSpec:
    """Sample tile for download tests."""
    return TileSpec(
        x=0,
        y=0,
        bbox=(0.0, 0.0, 4096.0, 4096.0),
        width_px=4096,
        height_px=4096,
    )


# ExtractionConfig Tests


@pytest.mark.unit
class TestLoadEffectiveConfig:
    """COG settings from config.yaml must not reset other options."""

    def test_catalog_cog_settings_keep_the_other_options(self, tmp_path: Path) -> None:
        from portolan_cli.conversion_config import CogSettings
        from portolan_cli.extract.arcgis.imageserver.extractor import _load_effective_config

        config = ExtractionConfig(
            tile_size=1024, raw=True, catalog_id="my-catalog", coarse_scan=True
        )
        catalog_settings = CogSettings(compression="JPEG")

        with patch(
            "portolan_cli.extract.arcgis.imageserver.extractor.get_cog_settings",
            return_value=catalog_settings,
        ):
            effective = _load_effective_config(config, tmp_path)

        assert effective.cog_settings == catalog_settings
        assert effective.tile_size == 1024
        assert effective.raw is True
        assert effective.catalog_id == "my-catalog"
        assert effective.coarse_scan is True


@pytest.mark.unit
class TestExtractionConfig:
    """Tests for ExtractionConfig dataclass."""

    def test_default_tile_size(self) -> None:
        """Default tile size is 4096."""
        config = ExtractionConfig()
        assert config.tile_size == 4096

    def test_default_compression(self) -> None:
        """Default compression is DEFLATE (via cog_settings)."""
        config = ExtractionConfig()
        # compression is now in cog_settings
        assert config.cog_settings.compression == "DEFLATE"
        # Legacy field is None when using cog_settings
        assert config.compression is None

    def test_default_max_retries(self) -> None:
        """Default max retries is 3."""
        config = ExtractionConfig()
        assert config.max_retries == 3

    def test_default_dry_run_false(self) -> None:
        """Default dry_run is False."""
        config = ExtractionConfig()
        assert config.dry_run is False

    def test_default_raw_false(self) -> None:
        """Default raw is False (auto-init catalog by default)."""
        config = ExtractionConfig()
        assert config.raw is False

    def test_custom_values(self) -> None:
        """Custom config values are preserved."""
        from portolan_cli.conversion_config import CogSettings

        config = ExtractionConfig(
            tile_size=2048,
            cog_settings=CogSettings(compression="JPEG", quality=85),
            max_retries=5,
            dry_run=True,
        )
        assert config.tile_size == 2048
        assert config.cog_settings.compression == "JPEG"
        assert config.cog_settings.quality == 85
        assert config.max_retries == 5
        assert config.dry_run is True


# ExtractionResult Tests


@pytest.mark.unit
class TestExtractionResult:
    """Tests for ExtractionResult dataclass."""

    def test_result_attributes(self) -> None:
        """ExtractionResult has expected attributes."""
        result = ExtractionResult(
            output_dir=Path("/output"),
            tiles_downloaded=10,
            tiles_skipped=0,
            total_bytes=1024000,
            catalog_initialized=True,
        )
        assert result.output_dir == Path("/output")
        assert result.tiles_downloaded == 10
        assert result.tiles_skipped == 0
        assert result.total_bytes == 1024000
        assert result.catalog_initialized is True

    def test_result_defaults(self) -> None:
        """ExtractionResult has sensible defaults."""
        result = ExtractionResult(
            output_dir=Path("/output"),
            tiles_downloaded=5,
            tiles_skipped=0,
        )
        assert result.tiles_failed == 0
        assert result.total_bytes == 0
        assert result.catalog_initialized is False


# Error Handling Tests


@pytest.mark.unit
class TestErrorHandling:
    """Tests for error handling in extraction."""

    def test_extraction_error_is_exception(self) -> None:
        """ImageServerExtractionError is an Exception."""
        error = ImageServerExtractionError("Test error")
        assert isinstance(error, Exception)
        assert str(error) == "Test error"

    def test_extraction_error_with_cause(self) -> None:
        """ImageServerExtractionError can wrap another exception."""
        cause = ValueError("Original error")
        error = ImageServerExtractionError("Wrapped error")
        error.__cause__ = cause
        assert error.__cause__ is cause


# Async Function Tests (proper pytest-asyncio)


@pytest.mark.unit
class TestDownloadTile:
    """Tests for download_tile async function."""

    # Valid TIFF header (little-endian) for mock responses
    # Magic bytes II (0x4949) + version 42 (0x002A) + offset to first IFD
    VALID_TIFF_HEADER = b"II\x2a\x00" + b"\x08\x00\x00\x00" + b"\x00" * 100

    @pytest.mark.asyncio
    async def test_download_builds_correct_url(self, sample_tile: TileSpec, tmp_path: Path) -> None:
        """Download constructs correct exportImage URL."""
        mock_client = AsyncMock()
        mock_response = AsyncMock()
        # Use valid TIFF header to pass validation
        mock_response.content = self.VALID_TIFF_HEADER
        mock_response.raise_for_status = MagicMock()
        mock_client.get.return_value = mock_response

        output_path = tmp_path / "out.tif"
        url = "https://example.com/ImageServer"
        await download_tile(url, sample_tile, output_path, mock_client)

        # Verify URL was called
        mock_client.get.assert_called_once()
        call_args = mock_client.get.call_args
        called_url = call_args[0][0] if call_args[0] else str(call_args)
        # URL should contain exportImage
        assert "exportImage" in called_url

    @pytest.mark.asyncio
    async def test_download_returns_bytes_count(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        """Download returns number of bytes downloaded."""
        mock_client = AsyncMock()
        mock_response = AsyncMock()
        # Use valid TIFF header + padding to get 1000 bytes
        content = self.VALID_TIFF_HEADER + b"x" * (1000 - len(self.VALID_TIFF_HEADER))
        mock_response.content = content
        mock_response.raise_for_status = MagicMock()
        mock_client.get.return_value = mock_response

        output_path = tmp_path / "out.tif"
        result = await download_tile(
            "https://example.com/ImageServer",
            sample_tile,
            output_path,
            mock_client,
        )

        assert result == 1000
        # Verify file was actually written
        assert output_path.exists()
        assert output_path.read_bytes() == content


@pytest.mark.unit
class TestExtractImageserver:
    """Tests for extract_imageserver async function."""

    @pytest.mark.asyncio
    async def test_dry_run_returns_result(
        self, tmp_path: Path, small_extent_metadata: ImageServerMetadata
    ) -> None:
        """Dry run returns ExtractionResult without downloads."""
        with patch(
            "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
            new_callable=AsyncMock,
        ) as mock_discover:
            mock_discover.return_value = small_extent_metadata

            config = ExtractionConfig(dry_run=True)
            result = await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=config,
            )

        assert isinstance(result, ExtractionResult)
        assert result.tiles_downloaded == 0

    @pytest.mark.asyncio
    async def test_extraction_with_bbox_filter(
        self, tmp_path: Path, sample_metadata: ImageServerMetadata
    ) -> None:
        """Extraction accepts bbox filter parameter."""
        with patch(
            "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
            new_callable=AsyncMock,
        ) as mock_discover:
            mock_discover.return_value = sample_metadata

            config = ExtractionConfig(dry_run=True)
            result = await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=config,
                bbox=(0, 0, 100, 100),
            )

        assert isinstance(result, ExtractionResult)

    @pytest.mark.asyncio
    async def test_discovery_error_propagates(self, tmp_path: Path) -> None:
        """Discovery errors propagate correctly."""
        from portolan_cli.extract.arcgis.imageserver.discovery import (
            ImageServerDiscoveryError,
        )

        with patch(
            "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
            new_callable=AsyncMock,
        ) as mock_discover:
            mock_discover.side_effect = ImageServerDiscoveryError("Connection failed")

            with pytest.raises((ImageServerExtractionError, ImageServerDiscoveryError)):
                await extract_imageserver(
                    "https://invalid.example.com/ImageServer",
                    tmp_path,
                )


# Integration-style Tests (still unit, but test module interactions)


@pytest.mark.unit
class TestModuleImports:
    """Tests verifying module structure and imports."""

    def test_all_exports_importable(self) -> None:
        """All __all__ exports are importable."""
        from portolan_cli.extract.arcgis.imageserver import (
            ExtractionConfig,
            ExtractionResult,
            ImageServerExtractionError,
            download_tile,
            extract_imageserver,
        )

        # Just verify they're the right types
        assert ExtractionConfig is not None
        assert ExtractionResult is not None
        assert ImageServerExtractionError is not None
        assert callable(download_tile)
        assert callable(extract_imageserver)

    def test_extraction_config_is_dataclass(self) -> None:
        """ExtractionConfig is a proper dataclass."""
        from dataclasses import is_dataclass

        assert is_dataclass(ExtractionConfig)

    def test_extraction_result_is_dataclass(self) -> None:
        """ExtractionResult is a proper dataclass."""
        from dataclasses import is_dataclass

        assert is_dataclass(ExtractionResult)


@pytest.mark.unit
class TestBboxCrsDetection:
    """Tests for WGS84 bbox detection and reprojection."""

    def test_is_likely_wgs84_with_lat_lon_coords(self) -> None:
        """Bbox with WGS84-range coordinates is detected."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _is_likely_wgs84

        # Philadelphia area in WGS84
        bbox = (-75.17, 39.95, -75.15, 39.97)
        assert _is_likely_wgs84(bbox) is True

    def test_is_likely_wgs84_with_web_mercator_coords(self) -> None:
        """Bbox with Web Mercator coordinates is NOT detected as WGS84."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _is_likely_wgs84

        # Philadelphia area in Web Mercator (large numbers)
        bbox = (-8367886, 4858679, -8365659, 4861583)
        assert _is_likely_wgs84(bbox) is False

    def test_is_likely_wgs84_edge_case_poles(self) -> None:
        """Bbox at edge of WGS84 range is detected."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _is_likely_wgs84

        # Global extent
        bbox = (-180, -90, 180, 90)
        assert _is_likely_wgs84(bbox) is True

    def test_reproject_bbox_wgs84_to_web_mercator(self) -> None:
        """Bbox is correctly reprojected from WGS84 to Web Mercator."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _reproject_bbox

        # Philadelphia. Expected Web Mercator (approximately):
        # minx: -8367886, miny: 4858679, maxx: -8365659, maxy: 4861583
        bbox = (-75.17, 39.95, -75.15, 39.97)
        result = _reproject_bbox(bbox, "EPSG:4326", "EPSG:3857")

        # Verify against known correct values (within 100m tolerance)
        assert -8368000 < result[0] < -8367000  # minx ~ -8367886
        assert 4858000 < result[1] < 4859000  # miny ~ 4858679
        assert -8366000 < result[2] < -8365000  # maxx ~ -8365659
        assert 4861000 < result[3] < 4862000  # maxy ~ 4861583

    def test_reproject_bbox_if_needed_passthrough_for_wgs84_service(self) -> None:
        """Bbox is not reprojected if service is already WGS84."""
        from portolan_cli.extract.arcgis.imageserver.extractor import reproject_bbox_if_needed

        bbox = (-75.17, 39.95, -75.15, 39.97)
        result = reproject_bbox_if_needed(bbox, "EPSG:4326")

        # Should be unchanged
        assert result == bbox

    def test_reproject_bbox_if_needed_converts_wgs84_to_service_crs(self) -> None:
        """WGS84 bbox is auto-reprojected to service CRS."""
        from portolan_cli.extract.arcgis.imageserver.extractor import reproject_bbox_if_needed

        # WGS84 coords (Philadelphia)
        bbox = (-75.17, 39.95, -75.15, 39.97)
        result = reproject_bbox_if_needed(bbox, "EPSG:3857")

        # Verify against known correct Web Mercator values
        assert -8368000 < result[0] < -8367000  # minx ~ -8367886
        assert 4858000 < result[1] < 4859000  # miny ~ 4858679
        assert -8366000 < result[2] < -8365000  # maxx ~ -8365659
        assert 4861000 < result[3] < 4862000  # maxy ~ 4861583

    def test_reproject_bbox_if_needed_explicit_bbox_crs(self) -> None:
        """Explicit bbox_crs parameter overrides auto-detection."""
        from portolan_cli.extract.arcgis.imageserver.extractor import reproject_bbox_if_needed

        # State Plane coords that happen to be in WGS84 range (would trigger false positive)
        bbox = (100.0, 50.0, 150.0, 80.0)

        # Without explicit bbox_crs, this would be detected as WGS84 and reprojected
        # With explicit bbox_crs matching service CRS, no reprojection happens
        result = reproject_bbox_if_needed(bbox, "EPSG:3857", bbox_crs="EPSG:3857")

        # Should be unchanged (same CRS)
        assert result == bbox

    def test_reproject_bbox_if_needed_explicit_bbox_crs_different(self) -> None:
        """Explicit bbox_crs triggers reprojection when different from service CRS."""
        from portolan_cli.extract.arcgis.imageserver.extractor import reproject_bbox_if_needed

        # Explicit WGS84 bbox
        bbox = (-75.17, 39.95, -75.15, 39.97)
        result = reproject_bbox_if_needed(bbox, "EPSG:3857", bbox_crs="EPSG:4326")

        # Should be reprojected to Web Mercator
        assert -8368000 < result[0] < -8367000


@pytest.mark.unit
class TestCollectionNameValidation:
    """Tests for collection name validation (path traversal prevention)."""

    def test_validate_collection_name_simple(self) -> None:
        """Simple collection names pass validation."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _validate_collection_name

        assert _validate_collection_name("tiles") == "tiles"
        assert _validate_collection_name("naip-2024") == "naip-2024"
        assert _validate_collection_name("my_collection") == "my_collection"

    def test_validate_collection_name_strips_path_components(self) -> None:
        """Path traversal attempts are sanitized."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _validate_collection_name

        # Path traversal attempts get stripped to just the base name
        assert _validate_collection_name("../../../etc") == "etc"
        assert _validate_collection_name("/etc/passwd") == "passwd"
        assert _validate_collection_name("foo/bar/baz") == "baz"

    def test_validate_collection_name_rejects_empty(self) -> None:
        """Empty names are rejected."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _validate_collection_name

        with pytest.raises(ValueError, match="cannot be empty"):
            _validate_collection_name("")

        with pytest.raises(ValueError, match="cannot be empty"):
            _validate_collection_name(".")

        with pytest.raises(ValueError, match="cannot be empty"):
            _validate_collection_name("..")

    def test_validate_collection_name_rejects_invalid_chars(self) -> None:
        """Names with invalid characters are rejected."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _validate_collection_name

        with pytest.raises(ValueError, match="cannot contain"):
            _validate_collection_name("foo<bar")

        with pytest.raises(ValueError, match="cannot contain"):
            _validate_collection_name("foo|bar")

        with pytest.raises(ValueError, match="cannot contain"):
            _validate_collection_name("foo?bar")


@pytest.mark.unit
class TestJsonErrorParsing:
    """Tests for JSON error response parsing."""

    @pytest.mark.asyncio
    async def test_download_tile_parses_arcgis_json_error(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        """JSON error responses from ArcGIS are parsed correctly."""
        from portolan_cli.extract.arcgis.imageserver.extractor import (
            ImageServerExtractionError,
            download_tile,
        )

        mock_client = AsyncMock()
        mock_response = AsyncMock()
        # Simulate ArcGIS JSON error response (not a TIFF)
        error_json = (
            b'{"error":{"code":400,"message":"The requested image exceeds the size limit."}}'
        )
        mock_response.content = error_json
        mock_response.status_code = 200  # ArcGIS returns 200 with error in body
        mock_response.raise_for_status = MagicMock()
        mock_client.get.return_value = mock_response

        output_path = tmp_path / "out.tif"
        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer",
                sample_tile,
                output_path,
                mock_client,
            )

        # Error message should contain the ArcGIS error details
        assert "400" in str(exc_info.value)
        assert "exceeds the size limit" in str(exc_info.value)


@pytest.mark.unit
def _recording_add(events: list[str]) -> Callable[..., tuple[list[Any], list[Path], list[Path]]]:
    """Return a stand-in for ``add_files`` that records each call in ``events``."""
    from portolan_core.query import ItemInfo

    def fake_add(
        *, paths: list[Path], **_kwargs: object
    ) -> tuple[list[Any], list[Path], list[Path]]:
        events.append("add")
        return [ItemInfo("tile", "tiles", "raster", [], [str(path) for path in paths])], [], []

    return fake_add


class TestAutoInitCatalogExistingCatalog:
    """Tests for _auto_init_catalog on an existing catalog."""

    def _make_tile(self, output_dir: Path, collection_name: str = "tiles") -> None:
        """Write a placeholder COG so _auto_init_catalog finds a file to add."""
        item_dir = output_dir / collection_name / "tile_0_0"
        item_dir.mkdir(parents=True)
        (item_dir / "tile_0_0.tif").write_bytes(b"fake-cog")

    def test_first_extraction_initializes_catalog(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A fresh directory calls init_catalog, then add_files."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

        self._make_tile(tmp_path)
        events: list[str] = []

        import portolan_cli.add as add_mod
        import portolan_cli.catalog as catalog_mod

        def _fake_init(output_dir: Path, **kwargs: object) -> tuple[Path, list[str]]:
            events.append("init")
            return output_dir / "catalog.json", []

        monkeypatch.setattr(catalog_mod, "init_catalog", _fake_init)
        monkeypatch.setattr(add_mod, "add_files", _recording_add(events))

        result = _auto_init_catalog(tmp_path, service_name="svc")

        assert result is True
        assert events == ["init", "add"]

    def test_second_extraction_skips_init_on_existing_catalog(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

        # Mark the directory as an existing Portolan catalog. detect_state reads
        # config.yaml alone to return MANAGED.
        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text("# Portolan configuration\n")

        self._make_tile(tmp_path, collection_name="naip-2024")
        events: list[str] = []

        import portolan_cli.add as add_mod
        import portolan_cli.catalog as catalog_mod

        monkeypatch.setattr(
            catalog_mod, "init_catalog", lambda *a, **k: (tmp_path / "catalog.json", [])
        )
        monkeypatch.setattr(add_mod, "add_files", _recording_add(events))

        result = _auto_init_catalog(tmp_path, service_name="svc", collection_name="naip-2024")

        assert result is True
        # init_catalog is skipped for an existing catalog; the tiles are added.
        assert events == ["add"]

    def test_reports_init_catalog_warnings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

        self._make_tile(tmp_path)

        import portolan_cli.add as add_mod
        import portolan_cli.catalog as catalog_mod

        def _fake_init(output_dir: Path, **kwargs: object) -> tuple[Path, list[str]]:
            return output_dir / "catalog.json", ["Derived catalog id 'publish'"]

        monkeypatch.setattr(catalog_mod, "init_catalog", _fake_init)
        monkeypatch.setattr(add_mod, "add_files", lambda **k: ([], [], []))

        _auto_init_catalog(tmp_path, service_name="svc")

        assert "Derived catalog id 'publish'" in caplog.text

    def test_warns_when_id_cannot_apply_to_an_existing_catalog(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An existing catalog keeps its id, so a passed --id must not go silent."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text("# Portolan configuration\n")
        self._make_tile(tmp_path)

        import portolan_cli.add as add_mod

        monkeypatch.setattr(add_mod, "add_files", lambda **k: ([], [], []))

        _auto_init_catalog(tmp_path, service_name="svc", catalog_id="phl-housing")

        assert "Ignored --id 'phl-housing'" in caplog.text


# HTTP error messages


def _mock_client_with_status(status_code: int, content: bytes) -> AsyncMock:
    """Build an httpx client mock whose GET fails raise_for_status with a body."""
    request = httpx.Request("GET", "https://example.com/ImageServer/exportImage")
    response = httpx.Response(status_code, content=content, request=request)
    mock_response = AsyncMock()
    mock_response.status_code = status_code
    mock_response.content = content
    mock_response.raise_for_status = MagicMock(
        side_effect=httpx.HTTPStatusError("server error", request=request, response=response)
    )
    client = AsyncMock()
    client.get.return_value = mock_response
    return client


@pytest.mark.unit
class TestHttpErrorMessages:
    """A failed exportImage request reports the reason and the request URL."""

    EXPORT_URL = (
        "https://example.com/ImageServer/exportImage"
        "?bbox=0.0%2C0.0%2C4096.0%2C4096.0&size=4096%2C4096&format=tiff&f=image"
    )

    @pytest.mark.asyncio
    async def test_http_500_json_error_reports_message_details_and_url(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        body = (
            b'{"error":{"code":500,"message":"Unable to complete operation.",'
            b'"details":["Image export failed.","Timeout reading raster."]}}'
        )
        client = _mock_client_with_status(500, body)

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        assert str(exc_info.value) == (
            "ArcGIS error for tile tile_0_0: HTTP 500 [500] Unable to complete operation. "
            "Details: Image export failed.; Timeout reading raster. "
            f"Request: {self.EXPORT_URL}"
        )

    @pytest.mark.asyncio
    async def test_http_500_text_body_is_quoted(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        client = _mock_client_with_status(500, b"  Internal Server Error\n")

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        assert str(exc_info.value) == (
            "Tile download failed (tile_0_0): HTTP 500. Response: Internal Server Error. "
            f"Request: {self.EXPORT_URL}"
        )

    @pytest.mark.asyncio
    async def test_http_500_empty_body_names_request_url(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        client = _mock_client_with_status(500, b"")

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        assert str(exc_info.value) == (
            "Tile download failed (tile_0_0): HTTP 500 (empty response body). "
            f"Request: {self.EXPORT_URL}"
        )

    @pytest.mark.asyncio
    async def test_http_500_html_body_reports_its_title_only(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        body = (
            b"<!DOCTYPE html><html><head><style>"
            + b"body{font-family:sans-serif}" * 20
            + b"</style><title>500 Internal Server Error</title></head>"
            + b"<body><h1>Server Error</h1></body></html>"
        )
        client = _mock_client_with_status(500, body)

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        message = str(exc_info.value)
        assert message == (
            "Tile download failed (tile_0_0): HTTP 500. Response: an HTML error page "
            f"titled '500 Internal Server Error'. Request: {self.EXPORT_URL}"
        )
        assert "font-family" not in message

    @pytest.mark.asyncio
    async def test_http_500_html_body_without_a_title_says_so(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        client = _mock_client_with_status(500, b"<html>" + b"x" * 500 + b"</html>")

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        message = str(exc_info.value)
        assert message == (
            "Tile download failed (tile_0_0): HTTP 500. Response: an HTML error page. "
            f"Request: {self.EXPORT_URL}"
        )
        assert "xxx" not in message

    @pytest.mark.asyncio
    async def test_http_200_json_error_reports_details_and_url(
        self, sample_tile: TileSpec, tmp_path: Path
    ) -> None:
        body = (
            b'{"error":{"code":400,"message":"The requested image exceeds the size limit.",'
            b'"details":[]}}'
        )
        mock_response = AsyncMock()
        mock_response.status_code = 200
        mock_response.content = body
        mock_response.raise_for_status = MagicMock()
        client = AsyncMock()
        client.get.return_value = mock_response

        with pytest.raises(ImageServerExtractionError) as exc_info:
            await download_tile(
                "https://example.com/ImageServer", sample_tile, tmp_path / "out.tif", client
            )

        assert str(exc_info.value) == (
            "ArcGIS error for tile tile_0_0: HTTP 200 [400] "
            "The requested image exceeds the size limit. "
            f"Request: {self.EXPORT_URL}"
        )


@pytest.mark.unit
class TestFailedTileOutput:
    """The per-tile failure line shows the reason."""

    def test_failed_tile_line_includes_reason(
        self, tmp_path: Path, sample_tile: TileSpec, caplog: pytest.LogCaptureFixture
    ) -> None:
        from datetime import datetime

        from portolan_cli.extract.arcgis.imageserver.extractor import (
            _ProcessingStats,
            _update_stats_and_state,
        )
        from portolan_cli.extract.arcgis.imageserver.resume import ImageServerResumeState

        stats = _ProcessingStats()
        state = ImageServerResumeState(
            succeeded_tiles=set(),
            failed_tiles=set(),
            service_url="https://example.com/ImageServer",
            started_at=datetime.now(UTC),
        )

        _update_stats_and_state(
            tile=sample_tile,
            succeeded=False,
            bytes_downloaded=0,
            stats=stats,
            resume_state=state,
            index=0,
            total=1,
            duration=1.0,
            error_msg="Tile download failed (tile_0_0): HTTP 500 (empty response body)",
            attempts=3,
        )

        assert (
            "Tile tile_0_0: failed [1/1]: "
            "Tile download failed (tile_0_0): HTTP 500 (empty response body)"
        ) in caplog.text
        assert stats.tiles_failed == 1
        assert stats.tile_results[0].error == (
            "Tile download failed (tile_0_0): HTTP 500 (empty response body)"
        )


# License resolution on the raster path


@pytest.mark.unit
class TestLicenseResolution:
    """The raster path honors --license and stops early without one."""

    def _run(
        self,
        tmp_path: Path,
        metadata: ImageServerMetadata,
        *,
        license_id: str | None = None,
        license_url: str | None = None,
    ) -> tuple[AsyncMock, Path]:
        """Run extract_imageserver with discovery, download, and init mocked."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _ProcessingStats

        stats = _ProcessingStats()
        mock_tiles = AsyncMock(return_value=stats)
        with (
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
                new_callable=AsyncMock,
                return_value=metadata,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor._extract_all_tiles",
                mock_tiles,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor._auto_init_catalog",
                return_value=True,
            ),
        ):
            import asyncio

            asyncio.run(
                extract_imageserver(
                    "https://example.com/ImageServer",
                    tmp_path,
                    config=ExtractionConfig(raw=False),
                    license_id=license_id,
                    license_url=license_url,
                )
            )
        return mock_tiles, tmp_path / ".portolan" / "metadata.yaml"

    def test_license_flag_seeds_metadata_yaml(
        self, tmp_path: Path, small_extent_metadata: ImageServerMetadata
    ) -> None:
        import yaml

        mock_tiles, metadata_path = self._run(
            tmp_path, small_extent_metadata, license_id="CC-BY-4.0"
        )

        assert mock_tiles.await_count == 1
        seeded = yaml.safe_load(metadata_path.read_text())
        assert seeded["license"] == "CC-BY-4.0"
        assert "license_url" not in seeded

    def test_license_flag_with_url_seeds_both(
        self, tmp_path: Path, small_extent_metadata: ImageServerMetadata
    ) -> None:
        import yaml

        _, metadata_path = self._run(
            tmp_path,
            small_extent_metadata,
            license_id="other",
            license_url="https://example.com/terms.html",
        )

        seeded = yaml.safe_load(metadata_path.read_text())
        assert seeded["license"] == "other"
        assert seeded["license_url"] == "https://example.com/terms.html"

    def test_harvested_license_url_seeds_other(
        self, tmp_path: Path, small_extent_metadata: ImageServerMetadata
    ) -> None:
        import yaml

        small_extent_metadata.license_info = (
            "Data licensed under https://creativecommons.org/licenses/by/4.0/"
        )

        _, metadata_path = self._run(tmp_path, small_extent_metadata)

        seeded = yaml.safe_load(metadata_path.read_text())
        assert seeded["license"] == "other"
        assert seeded["license_url"] == "https://creativecommons.org/licenses/by/4.0/"

    def test_missing_license_stops_before_download(
        self, tmp_path: Path, small_extent_metadata: ImageServerMetadata
    ) -> None:
        from portolan_core.errors import MissingLicenseError

        assert small_extent_metadata.license_info is None

        with pytest.raises(MissingLicenseError, match="publishes no license URL"):
            self._run(tmp_path, small_extent_metadata)

        assert not (tmp_path / "tiles").exists() or not any((tmp_path / "tiles").iterdir())
        assert not (tmp_path / ".portolan" / "imageserver-resume.json").exists()


@pytest.mark.unit
class TestResumeSplitRunsBeforeTheCoarseScan:
    """A completed tile stays skipped, and the coarse scan never sees it."""

    @staticmethod
    async def _run(
        tmp_path: Path,
        metadata: ImageServerMetadata,
        resume_state: Any,
    ) -> tuple[Any, list[list[TileSpec]]]:
        """Extract with the scan and the downloader replaced by recorders."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _ProcessingStats

        scanned: list[list[TileSpec]] = []

        async def fake_scan(
            url: str, tiles: list[TileSpec], plan: Any, config: ExtractionConfig, **_: Any
        ) -> tuple[list[TileSpec], list[TileSpec]]:
            scanned.append(list(tiles))
            return list(tiles), []

        async def fake_extract_all(*args: Any, **kwargs: Any) -> _ProcessingStats:
            return _ProcessingStats()

        with (
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
                new_callable=AsyncMock,
                return_value=metadata,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor._load_or_create_resume_state",
                return_value=resume_state,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor._scan_for_empty_blocks",
                fake_scan,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor._extract_all_tiles",
                fake_extract_all,
            ),
        ):
            result = await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=ExtractionConfig(tile_size=4096, raw=True, coarse_scan=True),
                resume=True,
            )
        return result, scanned

    @pytest.mark.asyncio
    async def test_a_completed_tile_is_not_scanned_and_stays_skipped(
        self, tmp_path: Path, sample_metadata: ImageServerMetadata
    ) -> None:
        from datetime import datetime

        from portolan_cli.extract.arcgis.imageserver.resume import ImageServerResumeState

        state = ImageServerResumeState(
            succeeded_tiles={(0, 0)},
            failed_tiles=set(),
            service_url="https://example.com/ImageServer",
            started_at=datetime.now(UTC),
        )

        result, scanned = await self._run(tmp_path, sample_metadata, state)

        assert len(scanned) == 1
        assert (0, 0) not in {(t.x, t.y) for t in scanned[0]}
        assert result.tiles_skipped == 1
        assert result.tiles_empty == 0
        assert result.report is not None
        assert [t.status for t in result.report.tiles if t.tile_id == "tile_0_0"] == ["skipped"]


# Tile cache routing

TILE_ORIGIN_X = -12060495.1357351
TILE_ORIGIN_Y = 5110175.25118694
LERC_FIXTURES = Path(__file__).parents[4] / "fixtures" / "imageserver" / "tilecache"


@pytest.fixture
def tiles_only_metadata() -> ImageServerMetadata:
    """Metadata for a hosted tiled imagery layer, which rejects exportImage."""
    from portolan_cli.extract.arcgis.imageserver.tilecache import parse_tile_info

    cache = parse_tile_info(
        {
            "tileInfo": {
                "rows": 256,
                "cols": 256,
                "format": "LERC2D",
                "origin": {"x": TILE_ORIGIN_X, "y": TILE_ORIGIN_Y},
                "spatialReference": {"wkid": 102100, "latestWkid": 3857},
                "lods": [
                    {"level": level, "resolution": 15360.0 / (2**level)} for level in range(10)
                ],
            }
        }
    )
    assert cache is not None
    return ImageServerMetadata(
        name="Atlantic_Marine_Mammals",
        band_count=1,
        pixel_type="U4",
        pixel_size_x=30.0,
        pixel_size_y=30.0,
        full_extent={
            "xmin": TILE_ORIGIN_X,
            "ymin": TILE_ORIGIN_Y - 512 * 30.0,
            "xmax": TILE_ORIGIN_X + 512 * 30.0,
            "ymax": TILE_ORIGIN_Y,
            "spatialReference": {"wkid": 102100, "latestWkid": 3857},
        },
        max_image_width=15000,
        max_image_height=4100,
        capabilities=["Image", "TilesOnly"],
        license_info="https://creativecommons.org/licenses/by/4.0/",
        tile_cache=cache,
    )


@pytest.mark.unit
class TestTilePlanning:
    """Choosing between exportImage and the tile cache."""

    def test_normal_service_uses_the_export_image_grid(
        self, sample_metadata: ImageServerMetadata
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        # 10000 map units at 10 units per pixel is 1000 px, so 256 px tiles
        # make a 4 x 4 grid.
        plan = _plan_tiles(
            sample_metadata, sample_metadata.full_extent, ExtractionConfig(tile_size=256)
        )

        assert plan.cache is None
        assert plan.lod is None
        assert len(plan.tiles) == 16

    @requires_lerc
    def test_tiles_only_service_uses_the_cache_grid(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        plan = _plan_tiles(
            tiles_only_metadata,
            tiles_only_metadata.full_extent,
            ExtractionConfig(tile_size=512),
        )

        assert plan.cache is tiles_only_metadata.tile_cache
        assert plan.lod is not None
        assert plan.lod.level == 9
        assert len(plan.tiles) == 1
        assert (plan.tiles[0].width_px, plan.tiles[0].height_px) == (512, 512)

    @requires_lerc
    def test_cache_grid_ignores_the_export_image_size_limit(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        # maxImageHeight is 4100, which would clamp exportImage tiles. The cache
        # has no such limit, so a 512 px request stays 512 px.
        plan = _plan_tiles(
            tiles_only_metadata,
            tiles_only_metadata.full_extent,
            ExtractionConfig(tile_size=512),
        )

        assert plan.tiles[0].width_px == 512

    def test_tiles_only_service_without_a_cache_explains_the_failure(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from dataclasses import replace as dc_replace

        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        no_cache = dc_replace(tiles_only_metadata, tile_cache=None)

        with pytest.raises(ImageServerExtractionError, match="TilesOnly"):
            _plan_tiles(no_cache, no_cache.full_extent, ExtractionConfig())

    @requires_lerc
    def test_cache_grid_reprojects_a_service_extent_in_another_crs(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from dataclasses import replace as dc_replace

        from pyproj import Transformer

        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        # The service reports its extent in EPSG:4326, but the cache grid is in
        # EPSG:3857. The plan must match the plan for the same area in 3857.
        extent = tiles_only_metadata.full_extent
        to_wgs84 = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)
        xmin, ymin, xmax, ymax = to_wgs84.transform_bounds(
            extent["xmin"], extent["ymin"], extent["xmax"], extent["ymax"]
        )
        wgs84_extent = {
            "xmin": xmin,
            "ymin": ymin,
            "xmax": xmax,
            "ymax": ymax,
            "spatialReference": {"wkid": 4326},
        }
        pixel_deg = 30.0 * (xmax - xmin) / (extent["xmax"] - extent["xmin"])
        wgs84 = dc_replace(
            tiles_only_metadata,
            full_extent=wgs84_extent,
            pixel_size_x=pixel_deg,
            pixel_size_y=pixel_deg,
        )

        expected = _plan_tiles(tiles_only_metadata, extent, ExtractionConfig(tile_size=512))
        plan = _plan_tiles(wgs84, wgs84_extent, ExtractionConfig(tile_size=512))

        assert plan.lod == expected.lod
        assert [(t.x, t.y, t.width_px, t.height_px) for t in plan.tiles] == [
            (t.x, t.y, t.width_px, t.height_px) for t in expected.tiles
        ]
        for got, want in zip(plan.tiles, expected.tiles, strict=True):
            assert got.bbox == pytest.approx(want.bbox, abs=1e-3)

    @requires_lerc
    def test_cache_grid_fails_when_the_extent_cannot_be_reprojected(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from dataclasses import replace as dc_replace

        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        cache = tiles_only_metadata.tile_cache
        assert cache is not None
        unknown = dc_replace(
            tiles_only_metadata,
            tile_cache=dc_replace(cache, spatial_reference={"wkid": 999999}),
        )

        with pytest.raises(ImageServerExtractionError, match="cache CRS"):
            _plan_tiles(unknown, unknown.full_extent, ExtractionConfig(tile_size=512))


@pytest.mark.unit
class TestTilesOnlyExtraction:
    """End-to-end extraction against a cache-only service."""

    @staticmethod
    def _transport(body: bytes) -> httpx.MockTransport:
        """Serve the same cache tile for every request."""

        def handler(request: httpx.Request) -> httpx.Response:
            if "/tile/" in request.url.path:
                return httpx.Response(200, content=body)
            return httpx.Response(404, text="not found")

        return httpx.MockTransport(handler)

    @staticmethod
    def _client_factory(transport: httpx.MockTransport) -> Any:
        """Build a replacement for httpx.AsyncClient that uses a transport."""
        real_client = httpx.AsyncClient

        def _build(**kwargs: Any) -> httpx.AsyncClient:
            kwargs.pop("transport", None)
            return real_client(transport=transport, **kwargs)

        return _build

    @classmethod
    async def _extract(
        cls,
        transport: httpx.MockTransport,
        metadata: ImageServerMetadata,
        tmp_path: Path,
        config: ExtractionConfig,
    ) -> Any:
        """Run one extraction against a mock transport and mock discovery."""
        with (
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
                new_callable=AsyncMock,
                return_value=metadata,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.httpx.AsyncClient",
                cls._client_factory(transport),
            ),
        ):
            return await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=config,
            )

    @requires_lerc
    @pytest.mark.asyncio
    async def test_writes_a_cog_from_the_tile_cache(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        import rasterio

        body = (LERC_FIXTURES / "lerc2d_level0_0_0.bin").read_bytes()
        transport = self._transport(body)

        result = await self._extract(
            transport, tiles_only_metadata, tmp_path, ExtractionConfig(tile_size=512, raw=True)
        )

        assert result.tiles_downloaded == 1
        assert result.tiles_failed == 0
        cog = tmp_path / "tiles" / "tile_0_0" / "tile_0_0.tif"
        assert cog.exists()
        with rasterio.open(cog) as src:
            assert (src.width, src.height) == (512, 512)
            assert src.crs.to_string() == "EPSG:3857"
            assert int((src.dataset_mask() > 0).sum()) == 2851 * 4

    @requires_lerc
    @pytest.mark.asyncio
    async def test_a_float32_cache_keeps_its_mask_in_the_cog(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        import numpy as np
        import rasterio

        body = (LERC_FIXTURES / "lerc2d_float32.bin").read_bytes()
        transport = self._transport(body)

        result = await self._extract(
            transport, tiles_only_metadata, tmp_path, ExtractionConfig(tile_size=512, raw=True)
        )

        assert result.tiles_downloaded == 1
        cog = tmp_path / "tiles" / "tile_0_0" / "tile_0_0.tif"
        with rasterio.open(cog) as src:
            assert src.dtypes[0] == "float32"
            # The fixture holds 43,887 valid pixels, and the mock serves it for
            # each of the 4 cache tiles that cover the 512 x 512 output tile.
            assert int((src.dataset_mask() > 0).sum()) == 43887 * 4
            values = src.read(1, masked=True)
            assert float(values.min()) == pytest.approx(741.4, abs=0.01)
            assert float(values.max()) == pytest.approx(741.4, abs=0.01)
            # A masked pixel holds nan, so a reader that ignores the mask
            # still cannot read it as a valid 0.
            raw = src.read(1)
            assert np.isnan(raw[src.dataset_mask() == 0]).all()

    @requires_lerc
    @pytest.mark.asyncio
    async def test_empty_tiles_write_no_file_and_do_not_fail(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        body = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()
        transport = self._transport(body)

        result = await self._extract(
            transport, tiles_only_metadata, tmp_path, ExtractionConfig(tile_size=512, raw=True)
        )

        assert result.tiles_empty == 1
        assert result.tiles_downloaded == 0
        assert result.tiles_failed == 0
        assert not (tmp_path / "tiles" / "tile_0_0" / "tile_0_0.tif").exists()
        assert result.report is not None
        assert [t.status for t in result.report.tiles] == ["empty"]

    @requires_lerc
    @pytest.mark.asyncio
    async def test_a_cache_error_fails_the_tile_with_the_reason(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(403, text="token required")

        transport = httpx.MockTransport(handler)

        result = await self._extract(
            transport,
            tiles_only_metadata,
            tmp_path,
            ExtractionConfig(tile_size=512, raw=True, max_retries=1),
        )

        assert result.tiles_failed == 1
        assert result.report is not None
        assert "HTTP 403" in (result.report.tiles[0].error or "")


@pytest.mark.unit
class TestCacheRequestCountWarning:
    """A full-extent cache read must report its own cost."""

    @staticmethod
    def _blocks(count: int) -> list[TileSpec]:
        """Build `count` output blocks of 16 x 16 cache tiles each."""
        return [
            TileSpec(
                x=index,
                y=0,
                bbox=(0.0, 0.0, 1.0, 1.0),
                width_px=4096,
                height_px=4096,
            )
            for index in range(count)
        ]

    def test_counts_only_the_blocks_that_remain_after_the_scan(
        self, tiles_only_metadata: ImageServerMetadata, caplog: pytest.LogCaptureFixture
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import (
            _warn_on_cache_request_count,
        )

        assert tiles_only_metadata.tile_cache is not None
        # 64 blocks of 16 x 16 cache tiles is 16,384 requests.
        _warn_on_cache_request_count(self._blocks(64), tiles_only_metadata.tile_cache)

        assert "16,384 cache tiles" in caplog.text

    def test_stays_quiet_for_a_small_run(
        self, tiles_only_metadata: ImageServerMetadata, caplog: pytest.LogCaptureFixture
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import (
            _warn_on_cache_request_count,
        )

        assert tiles_only_metadata.tile_cache is not None
        _warn_on_cache_request_count(self._blocks(4), tiles_only_metadata.tile_cache)

        assert "cache tiles" not in caplog.text


@pytest.mark.unit
class TestCoarseScan:
    """Skipping empty blocks after a coarse probe."""

    @staticmethod
    def _wide(metadata: ImageServerMetadata) -> ImageServerMetadata:
        """Widen the extent to 2 x 1 blocks of 4096 px at level 9."""
        from dataclasses import replace as dc_replace

        return dc_replace(
            metadata,
            full_extent={
                "xmin": TILE_ORIGIN_X,
                "ymin": TILE_ORIGIN_Y - 4096 * 30.0,
                "xmax": TILE_ORIGIN_X + 2 * 4096 * 30.0,
                "ymax": TILE_ORIGIN_Y,
                "spatialReference": {"wkid": 102100, "latestWkid": 3857},
            },
        )

    @staticmethod
    def _recording_handler(body: bytes) -> tuple[list[str], Any]:
        """Serve one body for every request and record the paths it asked for."""
        seen: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.url.path)
            return httpx.Response(200, content=body)

        return seen, handler

    @staticmethod
    async def _run(
        metadata: ImageServerMetadata,
        tmp_path: Path,
        handler: Any,
        coarse_scan: bool,
        resume: bool = False,
    ) -> ExtractionResult:
        transport = httpx.MockTransport(handler)
        with (
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
                new_callable=AsyncMock,
                return_value=metadata,
            ),
            patch(
                "portolan_cli.extract.arcgis.imageserver.extractor.httpx.AsyncClient",
                TestTilesOnlyExtraction._client_factory(transport),
            ),
        ):
            return await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=ExtractionConfig(tile_size=4096, raw=True, coarse_scan=coarse_scan),
                resume=resume,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("coarse_scan", "requests", "level"),
        [
            # The scan asks level 5 once per block, and reads no tile at level 9.
            (True, 2, "/tile/5/"),
            # Without the scan each of the 2 blocks reads its 16 x 16 cache tiles.
            (False, 512, "/tile/9/"),
        ],
        ids=["scan-on", "scan-off"],
    )
    @requires_lerc
    async def test_the_scan_decides_how_many_cache_tiles_the_reader_asks_for(
        self,
        tmp_path: Path,
        tiles_only_metadata: ImageServerMetadata,
        coarse_scan: bool,
        requests: int,
        level: str,
    ) -> None:
        empty = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()
        seen, handler = self._recording_handler(empty)

        result = await self._run(self._wide(tiles_only_metadata), tmp_path, handler, coarse_scan)

        assert result.tiles_empty == 2
        assert result.tiles_downloaded == 0
        assert len(seen) == requests
        assert all(level in path for path in seen)

    @requires_lerc
    @pytest.mark.asyncio
    async def test_reads_a_block_whose_coarse_tile_holds_data(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        data = (LERC_FIXTURES / "lerc2d_level0_0_0.bin").read_bytes()
        empty = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()

        def handler(request: httpx.Request) -> httpx.Response:
            # Only the first block holds data at the coarse level.
            first_block = "/tile/5/0/0" in request.url.path
            if "/tile/5/" in request.url.path:
                return httpx.Response(200, content=data if first_block else empty)
            return httpx.Response(200, content=data)

        result = await self._run(self._wide(tiles_only_metadata), tmp_path, handler, True)

        assert result.tiles_downloaded == 1
        assert result.tiles_empty == 1
        assert (tmp_path / "tiles" / "tile_0_0" / "tile_0_0.tif").exists()
        assert not (tmp_path / "tiles" / "tile_1_0" / "tile_1_0.tif").exists()

    @requires_lerc
    @pytest.mark.asyncio
    async def test_a_failed_probe_reads_the_block_in_full(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        # A probe that errors must never skip a block, because that would drop
        # data without saying so.
        data = (LERC_FIXTURES / "lerc2d_level0_0_0.bin").read_bytes()

        def handler(request: httpx.Request) -> httpx.Response:
            if "/tile/5/" in request.url.path:
                return httpx.Response(500, text="boom")
            return httpx.Response(200, content=data)

        result = await self._run(self._wide(tiles_only_metadata), tmp_path, handler, True)

        assert result.tiles_downloaded == 2
        assert result.tiles_empty == 0


@pytest.mark.unit
class TestCoarseScanResume:
    """A coarse verdict must not become a completed tile."""

    @requires_lerc
    @pytest.mark.asyncio
    async def test_a_coarse_empty_block_stays_out_of_the_succeeded_tiles(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        import json

        empty = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()
        _seen, handler = TestCoarseScan._recording_handler(empty)

        await TestCoarseScan._run(
            TestCoarseScan._wide(tiles_only_metadata), tmp_path, handler, True
        )

        state = json.loads((tmp_path / ".portolan" / "imageserver-resume.json").read_text())
        assert state["tiles"]["succeeded"] == []
        assert state["tiles"]["coarse_empty"] == [[0, 0], [1, 0]]
        assert state["grid"] == {
            "tile_size": 4096,
            "extent": [
                TILE_ORIGIN_X,
                TILE_ORIGIN_Y - 4096 * 30.0,
                TILE_ORIGIN_X + 2 * 4096 * 30.0,
                TILE_ORIGIN_Y,
            ],
        }

    @requires_lerc
    @pytest.mark.asyncio
    async def test_no_coarse_scan_reads_a_block_the_scan_dropped(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        data = (LERC_FIXTURES / "lerc2d_level0_0_0.bin").read_bytes()
        empty = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()
        wide = TestCoarseScan._wide(tiles_only_metadata)

        def coarse_says_empty(request: httpx.Request) -> httpx.Response:
            if "/tile/5/" in request.url.path:
                return httpx.Response(200, content=empty)
            return httpx.Response(200, content=data)

        first = await TestCoarseScan._run(wide, tmp_path, coarse_says_empty, True)
        assert first.tiles_empty == 2
        assert first.tiles_downloaded == 0

        second = await TestCoarseScan._run(
            wide,
            tmp_path,
            lambda request: httpx.Response(200, content=data),
            coarse_scan=False,
            resume=True,
        )

        assert second.tiles_downloaded == 2
        assert second.tiles_skipped == 0

    @requires_lerc
    @pytest.mark.asyncio
    async def test_resume_with_the_scan_on_keeps_skipping_those_blocks(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        empty = (LERC_FIXTURES / "lerc2d_empty.bin").read_bytes()
        wide = TestCoarseScan._wide(tiles_only_metadata)
        seen, handler = TestCoarseScan._recording_handler(empty)

        await TestCoarseScan._run(wide, tmp_path, handler, True)
        first_requests = len(seen)

        second = await TestCoarseScan._run(wide, tmp_path, handler, coarse_scan=True, resume=True)

        # The second run asks for nothing, because the saved verdict stands.
        assert len(seen) == first_requests
        assert second.tiles_empty == 2


@pytest.mark.unit
class TestResumeGridGuard:
    """A resumed run must extract the grid the saved state describes."""

    @staticmethod
    def _state(tmp_path: Path, tile_size: int) -> Path:
        from datetime import datetime

        from portolan_cli.extract.arcgis.imageserver.resume import (
            ImageServerResumeState,
            TileGrid,
            save_resume_state,
        )

        path = tmp_path / "imageserver-resume.json"
        save_resume_state(
            ImageServerResumeState(
                succeeded_tiles={(0, 0), (1, 0)},
                failed_tiles=set(),
                service_url="https://example.com/ImageServer",
                started_at=datetime(2026, 9, 22, tzinfo=UTC),
                grid=TileGrid(tile_size=tile_size, extent=(0.0, 0.0, 100.0, 100.0)),
            ),
            path,
        )
        return path

    @staticmethod
    def _load(path: Path, tile_size: int, extent: tuple[float, float, float, float]) -> Any:
        """Load the saved state against the grid a new run would extract."""
        from portolan_cli.extract.arcgis.imageserver.extractor import (
            _load_or_create_resume_state,
        )
        from portolan_cli.extract.arcgis.imageserver.resume import TileGrid

        return _load_or_create_resume_state(
            True,
            path,
            "https://example.com/ImageServer",
            TileGrid(tile_size=tile_size, extent=extent),
        )

    def test_a_different_tile_size_starts_a_fresh_state(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = self._state(tmp_path, tile_size=3000)

        state = self._load(path, 1024, (0.0, 0.0, 100.0, 100.0))

        assert state.succeeded_tiles == set()
        message = caplog.text
        assert "--tile-size 3000" in message
        assert "--tile-size 1024" in message

    def test_a_different_extent_starts_a_fresh_state(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        path = self._state(tmp_path, tile_size=1024)

        state = self._load(path, 1024, (0.0, 0.0, 200.0, 100.0))

        assert state.succeeded_tiles == set()
        assert "covered another area" in caplog.text

    def test_the_same_grid_resumes(self, tmp_path: Path) -> None:
        path = self._state(tmp_path, tile_size=1024)

        state = self._load(path, 1024, (0.0, 0.0, 100.0, 100.0))

        assert state.succeeded_tiles == {(0, 0), (1, 0)}

    def test_a_state_without_a_grid_still_resumes(self, tmp_path: Path) -> None:
        import json

        from portolan_cli.extract.arcgis.imageserver.resume import TileGrid

        path = tmp_path / "imageserver-resume.json"
        path.write_text(
            json.dumps(
                {
                    "extraction_type": "imageserver",
                    "service_url": "https://example.com/ImageServer",
                    "started_at": "2026-09-22T00:00:00Z",
                    "tiles": {"succeeded": [[0, 0]], "failed": []},
                }
            )
        )

        state = self._load(path, 1024, (0.0, 0.0, 100.0, 100.0))

        assert state.succeeded_tiles == {(0, 0)}
        assert state.grid == TileGrid(tile_size=1024, extent=(0.0, 0.0, 100.0, 100.0))


@pytest.mark.unit
class TestCachePreflight:
    """A cache the reader cannot decode must fail before the first request."""

    @staticmethod
    def _with_format(metadata: ImageServerMetadata, tile_format: str) -> ImageServerMetadata:
        from dataclasses import replace as dc_replace

        cache = metadata.tile_cache
        assert cache is not None
        return dc_replace(metadata, tile_cache=dc_replace(cache, tile_format=tile_format))

    def test_an_unknown_format_stops_the_plan(
        self, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        unknown = self._with_format(tiles_only_metadata, "BUNDLE")

        with pytest.raises(ImageServerExtractionError, match="BUNDLE"):
            _plan_tiles(unknown, unknown.full_extent, ExtractionConfig(tile_size=512))

    def test_a_jpegplus_cache_plans_tiles(self, tiles_only_metadata: ImageServerMetadata) -> None:
        """JPEGPlus names a plain JPEG payload, which rasterio reads."""
        from portolan_cli.extract.arcgis.imageserver.extractor import _plan_tiles

        jpegplus = self._with_format(tiles_only_metadata, "JPEGPLUS")

        plan = _plan_tiles(jpegplus, jpegplus.full_extent, ExtractionConfig(tile_size=512))

        assert len(plan.tiles) == 1

    @pytest.mark.asyncio
    async def test_the_reader_sends_no_request_for_an_unknown_format(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        seen: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.url.path)
            return httpx.Response(200, content=b"")

        unknown = self._with_format(tiles_only_metadata, "BUNDLE")

        with pytest.raises(ImageServerExtractionError, match="BUNDLE"):
            await TestTilesOnlyExtraction._extract(
                httpx.MockTransport(handler),
                unknown,
                tmp_path,
                ExtractionConfig(tile_size=512, raw=True),
            )

        assert seen == []


@pytest.mark.unit
class TestCacheRateLimit:
    """HTTP 429 from the cache must back off, not fail the tile."""

    @requires_lerc
    @pytest.mark.asyncio
    async def test_a_429_becomes_a_rate_limit_error(
        self, tmp_path: Path, tiles_only_metadata: ImageServerMetadata
    ) -> None:
        from portolan_cli.extract.arcgis.imageserver.extractor import (
            RateLimitError,
            _download_one_tile,
            _plan_tiles,
        )

        plan = _plan_tiles(
            tiles_only_metadata,
            tiles_only_metadata.full_extent,
            ExtractionConfig(tile_size=512),
        )
        transport = httpx.MockTransport(
            lambda request: httpx.Response(429, headers={"Retry-After": "7"})
        )

        async with httpx.AsyncClient(transport=transport) as client:
            with pytest.raises(RateLimitError) as exc_info:
                await _download_one_tile(
                    tile=plan.tiles[0],
                    url="https://example.com/ImageServer",
                    raw_path=tmp_path / "raw.tif",
                    client=client,
                    plan=plan,
                )

        assert exc_info.value.retry_after == 7.0


@pytest.mark.parametrize(("compression", "tag"), [("WEBP", "WEBP_LEVEL"), ("JPEG", "JPEG_QUALITY")])
async def test_cog_quality_reaches_the_codec_option(
    tmp_path: Path, compression: str, tag: str
) -> None:
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from portolan_cli.conversion_config import CogSettings
    from portolan_cli.extract.arcgis.imageserver.extractor import _convert_to_cog

    source = tmp_path / "tile.tif"
    profile = {
        "driver": "GTiff",
        "width": 64,
        "height": 64,
        "count": 3,
        "dtype": "uint8",
        "crs": "EPSG:4326",
        "transform": from_origin(0, 64, 1, 1),
    }
    with rasterio.open(source, "w", **profile) as dst:
        dst.write(np.random.default_rng(0).integers(0, 255, (3, 64, 64), dtype="uint8"))

    out = tmp_path / "tile_cog.tif"
    await _convert_to_cog(source, out, CogSettings(compression=compression, quality=40))

    with rasterio.open(out) as src:
        assert src.compression.name.upper() == compression
        assert src.tags(ns="IMAGE_STRUCTURE")[tag] == "40"


@pytest.mark.asyncio
async def test_tile_download_error_names_the_request_without_its_userinfo(
    sample_tile: TileSpec, tmp_path: Path
) -> None:
    from portolan_cli.extract.arcgis.imageserver.extractor import ImageServerExtractionError

    mock_client = AsyncMock()
    mock_client.get.side_effect = httpx.ConnectError("refused")

    with pytest.raises(ImageServerExtractionError) as caught:
        await download_tile(
            "https://u:SECRET@h.example/X/ImageServer", sample_tile, tmp_path / "t.tif", mock_client
        )

    assert str(caught.value) == (
        "Tile download failed (tile_0_0): refused. Request: https://h.example/X/ImageServer/"
        "exportImage?bbox=0.0%2C0.0%2C4096.0%2C4096.0&size=4096%2C4096&format=tiff&f=image"
    )


_NOTE = "A retry cannot fix this failure."
_EXPORT = (
    "https://h.example/X/ImageServer/exportImage?"
    "bbox=0.0%2C0.0%2C4096.0%2C4096.0&size=4096%2C4096&format=tiff&f=image"
)
_TOKEN_REQUIRED = b'{"error":{"code":499,"message":"Token Required","details":[]}}'
_EXPORT_FAILED = b'{"error":{"code":500,"message":"Error exporting image","details":[]}}'


def _http(status: int) -> str:
    return (
        f"Tile download failed (tile_0_0): HTTP {status} (empty response body). Request: {_EXPORT}"
    )


def _arcgis(code: int, message: str) -> str:
    return f"ArcGIS error for tile tile_0_0: HTTP 200 [{code}] {message}. Request: {_EXPORT}"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "body", "requests", "error"),
    [
        (401, b"", 1, f"{_http(401)} The server answered HTTP 401. {_NOTE}"),
        (403, b"", 1, f"{_http(403)} The server answered HTTP 403. {_NOTE}"),
        (404, b"", 1, f"{_http(404)} The server answered HTTP 404. {_NOTE}"),
        (
            200,
            _TOKEN_REQUIRED,
            1,
            f"{_arcgis(499, 'Token Required')} The server answered ArcGIS error 499. {_NOTE}",
        ),
        (408, b"", 3, _http(408)),
        (503, b"", 3, _http(503)),
        (200, _EXPORT_FAILED, 3, _arcgis(500, "Error exporting image")),
    ],
)
async def test_tile_retries_only_a_transient_failure(
    sample_tile: TileSpec,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    body: bytes,
    requests: int,
    error: str,
) -> None:
    import asyncio

    from portolan_cli.extract.arcgis.imageserver.extractor import ExtractionConfig, _process_tile

    async def no_wait(seconds: float) -> None:
        return None

    monkeypatch.setattr("portolan_cli.extract.arcgis.imageserver.extractor.asyncio.sleep", no_wait)
    sent: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(status, content=body)

    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
        result = await _process_tile(
            sample_tile,
            "https://h.example/X/ImageServer",
            tmp_path,
            ExtractionConfig(max_retries=3, rate_limit_delay=0.0),
            client,
            asyncio.Semaphore(1),
            asyncio.Lock(),
            {},
        )

    assert (len(sent), result.success, result.attempts) == (requests, False, requests)
    assert result.error_msg == error


_TOKEN_SERVICE = "https://h.example/X/ImageServer?token=SECRET"


def test_report_holds_no_token(sample_metadata: ImageServerMetadata, tmp_path: Path) -> None:
    from portolan_cli.extract.arcgis.imageserver.report import (
        build_imageserver_report,
        save_imageserver_report,
    )

    report = build_imageserver_report(_TOKEN_SERVICE, sample_metadata, [], 1.0)
    path = tmp_path / "extraction-report.json"
    save_imageserver_report(report, path)

    assert report.source_url == "https://h.example/X/ImageServer"
    assert report.metadata_extracted.source_url == "https://h.example/X/ImageServer"
    assert "SECRET" not in repr(report)
    assert "SECRET" not in path.read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_non_tiff_answer_error_holds_no_token(sample_tile: TileSpec, tmp_path: Path) -> None:
    """An HTTP 200 answer that is not a TIFF names the request without its token."""
    mock_response = AsyncMock()
    mock_response.status_code = 200
    mock_response.content = _EXPORT_FAILED
    mock_response.raise_for_status = MagicMock()
    client = AsyncMock()
    client.get.return_value = mock_response

    with pytest.raises(ImageServerExtractionError) as caught:
        await download_tile(_TOKEN_SERVICE, sample_tile, tmp_path / "t.tif", client)

    assert str(caught.value).startswith("ArcGIS error for tile tile_0_0: HTTP 200 [500]")
    assert "SECRET" not in str(caught.value)


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("existing", ["outer", "outer/tiles/sub"])
async def test_nested_target_refused_before_discovery(
    tmp_path: Path, dry_run: bool, existing: str
) -> None:
    collection = tmp_path / existing / "collection.json"
    collection.parent.mkdir(parents=True)
    collection.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="subdirectory"):
        await extract_imageserver(
            "https://example.com/ImageServer",
            tmp_path / "outer",
            config=ExtractionConfig(dry_run=dry_run),
        )
    assert list(tmp_path.rglob("*.json")) == [collection]
    assert not (tmp_path / "outer" / ".portolan").exists()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("reserved", [False, True])
async def test_raw_imageserver_rejects_unsafe_destination_before_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reserved: bool
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    out.mkdir()
    destination = out / ".portolan" if reserved else tmp_path / "external"
    destination.mkdir()
    (out / "tiles").symlink_to(destination, target_is_directory=True)
    discover = AsyncMock(side_effect=AssertionError("Unexpected discovery"))
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver", discover
    )
    with pytest.raises(InputValidationError, match=r"reserved|outside"):
        await extract_imageserver(
            "https://example.com/ImageServer", out, config=ExtractionConfig(raw=True)
        )
    discover.assert_not_awaited()
    assert list(destination.iterdir()) == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_raw_imageserver_rejects_off_tree_tile_before_fetch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, small_extent_metadata: ImageServerMetadata
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    (out / "tiles").mkdir(parents=True)
    external = tmp_path / "external"
    external.mkdir()
    (out / "tiles/tile_0_0").symlink_to(external, target_is_directory=True)
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
        AsyncMock(return_value=small_extent_metadata),
    )
    fetch = AsyncMock(side_effect=AssertionError("Unexpected fetch"))
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor._extract_all_tiles", fetch
    )
    with pytest.raises(InputValidationError, match="outside"):
        await extract_imageserver(
            "https://example.com/ImageServer", out, config=ExtractionConfig(raw=True)
        )
    fetch.assert_not_awaited()
    assert list(external.iterdir()) == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_raw_imageserver_rejects_aliased_metadata_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    state = tmp_path / "out/.portolan"
    state.mkdir(parents=True)
    (state / "metadata.yaml").symlink_to(tmp_path / "external.yaml")
    discover = AsyncMock(side_effect=AssertionError("Unexpected discovery"))
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver", discover
    )
    with pytest.raises(InputValidationError, match="outside"):
        await extract_imageserver(
            "https://example.com/ImageServer", state.parent, config=ExtractionConfig(raw=True)
        )
    discover.assert_not_awaited()


@pytest.mark.unit
def test_tile_directories_cannot_alias(tmp_path: Path) -> None:
    from portolan_cli.extract.arcgis.imageserver.extractor import _validate_tile_destinations
    from portolan_cli.extract.arcgis.imageserver.tiling import TileSpec
    from portolan_cli.input_hardening import InputValidationError

    tiles = [TileSpec(x, 0, (0, 0, 1, 1), 1, 1) for x in range(2)]
    directory = tmp_path / "tiles/tile_0_0"
    directory.mkdir(parents=True)
    (directory.parent / "tile_1_0").symlink_to(directory, target_is_directory=True)
    with pytest.raises(InputValidationError, match="aliases"):
        _validate_tile_destinations(tmp_path, "tiles", tiles)


@pytest.mark.unit
def test_tile_raw_and_cog_destinations_cannot_alias(tmp_path: Path) -> None:
    from portolan_cli.extract.arcgis.imageserver.extractor import _validate_tile_destinations
    from portolan_cli.extract.arcgis.imageserver.tiling import TileSpec
    from portolan_cli.input_hardening import InputValidationError

    tile = TileSpec(0, 0, (0, 0, 1, 1), 1, 1)
    directory = tmp_path / "tiles/tile_0_0"
    directory.mkdir(parents=True)
    target = directory / "tile_0_0.tif"
    target.write_bytes(b"operator data")
    (directory / "tile_0_0_raw.tif").symlink_to(target)
    with pytest.raises(InputValidationError, match="aliases"):
        _validate_tile_destinations(tmp_path, "tiles", [tile])
    assert target.read_bytes() == b"operator data"


def _mock_discovery_without_fetch(
    monkeypatch: pytest.MonkeyPatch, metadata: ImageServerMetadata
) -> AsyncMock:
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver",
        AsyncMock(return_value=metadata),
    )
    fetch = AsyncMock(side_effect=AssertionError("Unexpected fetch"))
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor._extract_all_tiles", fetch
    )
    return fetch


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "destination", ["item", "reused-item", "hardlink", "raw-alias", "sidecar", "earlier-lead"]
)
async def test_imageserver_refuses_aliased_write_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
    destination: str,
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    item = out / "tiles/tile_0_0"
    item.mkdir(parents=True)
    operator = tmp_path / "operator.json"
    original = b"{}"
    if destination == "reused-item":
        original = b'{"type":"Feature","stac_version":"1.0.0","id":"old","assets":{"data":{"href":"tile_0_0.tif"}}}'
    if destination == "raw-alias":
        operator = out / "versions.json"
    operator.write_bytes(original)
    if destination == "sidecar":
        other = out / "other/scene"
        other.mkdir(parents=True)
        raster = other / "scene.tif"
        raster.write_bytes(b"raster")
        (item / "tile_0_0.tfw").symlink_to(raster)
        (other / "scene.json").symlink_to(operator)
    elif destination == "earlier-lead":
        (item / "old.tiff").symlink_to(operator)
        (item / "old.json").write_text(
            '{"type":"Feature","stac_version":"1.0.0","id":"old","assets":{"data":{"href":"old.tiff"}}}'
        )
        _register_owned_tile_item(out, item / "old.json")
    elif destination == "hardlink":
        (item / "tile_0_0_raw.tif").hardlink_to(operator)
    elif destination == "raw-alias":
        (item / "tile_0_0_raw.tif").symlink_to(operator)
    else:
        name = "old.json" if destination == "reused-item" else "tile_0_0.json"
        (item / name).symlink_to(operator)
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match=r"outside|alias|hard link"):
        await extract_imageserver(
            "https://example.com/ImageServer",
            out,
            config=ExtractionConfig(raw=destination in {"hardlink", "raw-alias"}),
            license_id="CC0-1.0",
        )
    fetch.assert_not_awaited()
    assert operator.read_bytes() == original


@pytest.mark.unit
def test_catalog_init_validates_actual_item_destination(
    tmp_path: Path, valid_rgb_cog: Path
) -> None:
    import shutil

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    item = out / "tiles/tile_0_0"
    item.mkdir(parents=True)
    shutil.copyfile(valid_rgb_cog, item / "tile_0_0.tif")
    operator = tmp_path / "operator.json"
    operator.write_bytes(b"{}")
    (item / "tile_0_0.json").symlink_to(operator)
    with pytest.raises(InputValidationError, match="outside"):
        _auto_init_catalog(out)
    assert operator.read_bytes() == b"{}"
    assert not (out / "catalog.json").exists()


def _catalog_with_tile(tmp_path: Path, valid_rgb_cog: Path) -> tuple[Path, Path]:
    import shutil

    from portolan_cli.catalog import init_catalog

    out = tmp_path / "out"
    init_catalog(out, license_id="CC0-1.0")
    raster = out / "tiles/tile_0_0/tile_0_0.tif"
    raster.parent.mkdir(parents=True)
    shutil.copyfile(valid_rgb_cog, raster)
    return out, raster


def _register_owned_tile_item(root: Path, item: Path) -> None:
    import json

    from portolan_cli.stac import create_collection
    from portolan_core.stac_links import file_href

    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["links"].append(
        {"rel": "item", "href": file_href(item.relative_to(root / "tiles").as_posix())}
    )
    (root / "tiles/collection.json").write_text(json.dumps(collection))


@pytest.mark.integration
def test_catalog_root_alias_uses_canonical_relative_links(
    tmp_path: Path, valid_rgb_cog: Path
) -> None:
    import json

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.stac import create_collection, create_item

    out, _ = _catalog_with_tile(tmp_path / "data", valid_rgb_cog)
    work = tmp_path / "work"
    (work / "out").mkdir(parents=True)
    alias = work / "alias"
    alias.symlink_to(out, target_is_directory=True)
    item = create_item(item_id="old", bbox=[0, 0, 1, 1])
    original = json.dumps(item.to_dict()).encode()
    item_path = out / "old.json"
    item_path.write_bytes(original)
    operator = work / "out/old.json"
    operator.write_bytes(original)
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["links"].append({"rel": "item", "href": "../../out/old.json"})
    (out / "tiles/collection.json").write_text(json.dumps(collection))

    assert _auto_init_catalog(alias)
    assert operator.read_bytes() == original
    saved = json.loads(item_path.read_text())
    assert any(link["rel"] == "collection" for link in saved["links"])
    assert (out / "tiles/tile_0_0/tile_0_0.json").is_file()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("rel", ["root", "parent", "collection"])
@pytest.mark.parametrize("kind", ["fifo", "directory"])
async def test_catalog_refuses_nonregular_structural_link_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
    rel: str,
    kind: str,
) -> None:
    import json
    import os

    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection, create_item

    if kind == "fifo" and not hasattr(os, "mkfifo"):
        pytest.skip("Named pipes require POSIX")
    tiles = tmp_path / "tiles"
    tiles.mkdir()
    blocked = tmp_path / "blocked.json"
    if kind == "fifo":
        os.mkfifo(blocked)
    else:
        blocked.mkdir()
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    link = {"rel": rel, "href": "../blocked.json"}
    if rel == "collection":
        item = create_item(item_id="old", bbox=[0, 0, 1, 1]).to_dict()
        item["links"].append(link)
        (tiles / "old.json").write_text(json.dumps(item))
        collection["links"].append({"rel": "item", "href": "old.json"})
    else:
        collection["links"].append(link)
    (tiles / "collection.json").write_text(json.dumps(collection))
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match=r"blocked\.json.*regular file"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_imageserver_refuses_occupied_geojson_item_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
) -> None:
    from portolan_core.errors import ItemFileTakenError

    item = tmp_path / "tiles/tile_0_0/tile_0_0.json"
    item.parent.mkdir(parents=True)
    original = b'{"type":"FeatureCollection","features":[]}'
    item.write_bytes(original)
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(ItemFileTakenError, match=r"tile_0_0\.json.*catalog does not own"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()
    assert item.read_bytes() == original
    assert not item.with_suffix(".tif").exists()


@pytest.mark.integration
def test_tile_preflight_allows_conflict_for_optional_earlier_asset(
    tmp_path: Path, valid_rgb_cog: Path
) -> None:
    import json
    import shutil

    import pystac

    from portolan_cli.convert import claim_output
    from portolan_cli.extract.arcgis.imageserver.extractor import _validate_catalog_tile_items
    from portolan_cli.stac import create_item
    from portolan_core.errors import OutputExistsError

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    earlier = raster.with_name("old.tiff")
    shutil.copyfile(valid_rgb_cog, earlier)
    item = create_item(item_id="tile_0_0", bbox=[0, 0, 1, 1])
    item.add_asset("data", pystac.Asset(href=earlier.name, roles=["data"]))
    raster.with_suffix(".json").write_text(json.dumps(item.to_dict()))
    _register_owned_tile_item(out, raster.with_suffix(".json"))
    occupied = [earlier.with_suffix(".tif"), earlier.with_name("old-tiff.tif")]
    for path in occupied:
        path.write_bytes(b"operator data")
    with pytest.raises(OutputExistsError):
        claim_output(earlier, occupied[0])

    _validate_catalog_tile_items(out, [raster.relative_to(out)])
    assert [path.read_bytes() for path in occupied] == [b"operator data", b"operator data"]


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["regular", "hardlink", "fragment", "encoded", "encoded-alias"])
def test_catalog_init_preserves_real_item_and_raster_destinations(
    tmp_path: Path, valid_rgb_cog: Path, kind: str
) -> None:
    import json

    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection, create_item

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    item_dir = raster.parent
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    item = create_item(item_id="old", bbox=[0, 0, 1, 1])
    operator = tmp_path / "operator.json"
    if kind == "fragment":
        item.add_asset("data", pystac.Asset(href=raster.name, roles=["data"]))
        item_path = item_dir / "tile_0_0.tif#old.json"
        collection["links"].append({"rel": "item", "href": "tile_0_0/tile_0_0.tif%23old.json"})
    elif kind == "encoded-alias":
        external = tmp_path / "external"
        (external / "sub").mkdir(parents=True)
        (out / "jump").symlink_to(external / "sub", target_is_directory=True)
        item_path = external / "old item.json"
        collection["links"].append({"rel": "item", "href": "../jump/../old%20item.json"})
    else:
        name = "old item.json" if kind == "encoded" else "old.json"
        item_path = out / "tiles/old" / name
        item_path.parent.mkdir()
        collection["links"].append({"rel": "item", "href": f"old/{name.replace(' ', '%20')}"})
    original_item = json.dumps(item.to_dict()).encode()
    if kind == "hardlink":
        operator.write_bytes(original_item)
        item_path.hardlink_to(operator)
    else:
        item_path.write_bytes(original_item)
    (out / "tiles/collection.json").write_text(json.dumps(collection))

    if kind in {"regular", "encoded"}:
        alias = tmp_path / "alias"
        alias.symlink_to(out, target_is_directory=True)
        assert _auto_init_catalog(alias)
        saved = json.loads((out / "tiles/collection.json").read_text())
        assert {
            link["href"].removeprefix("./") for link in saved["links"] if link["rel"] == "item"
        } == {
            "old/old%20item.json" if kind == "encoded" else "old/old.json",
            "tile_0_0/tile_0_0.json",
        }
        assert json.loads(item_path.read_text())["id"] == "old"
    else:
        with pytest.raises(InputValidationError, match=r"hard link|URL parsing|outside"):
            _auto_init_catalog(out)
        assert item_path.read_bytes() == original_item
        assert raster.read_bytes() == valid_rgb_cog.read_bytes()
        if kind == "hardlink":
            assert operator.read_bytes() == original_item


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["linked", "fragment", "query", "backslash", "dangling", "fifo", "thumbnail"]
)
async def test_catalog_refuses_unsafe_item_write_paths_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
    kind: str,
) -> None:
    import json
    import os

    from portolan_cli.input_hardening import InputValidationError
    from portolan_core.stac_links import ItemFile

    if kind == "fifo" and not hasattr(os, "mkfifo"):
        pytest.skip("Named pipes require POSIX")
    if kind in {"query", "backslash"} and os.name == "nt":
        pytest.skip("Windows does not support literal query delimiters or separators in filenames")
    out = tmp_path / "out"
    item_dir = out / "tiles/tile_0_0"
    item_dir.mkdir(parents=True)
    operator = tmp_path / "operator.json"
    document = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "old",
        "assets": {"data": {"href": "tile_0_0.tif"}},
    }
    original = json.dumps(document).encode()
    if kind == "linked":
        old = out / "tiles/old"
        old.mkdir()
        operator.write_bytes(original)
        (old / "old.json").hardlink_to(operator)
        (out / "tiles/collection.json").write_text(
            json.dumps({"type": "Collection", "links": [{"rel": "item", "href": "old/old.json"}]})
        )
    elif kind in {"fragment", "query", "backslash"}:
        delimiter = {"fragment": "#", "query": "?", "backslash": "\\"}[kind]
        item_path = item_dir / f"tile_0_0.tif{delimiter}old.json"
        item_path.write_bytes(original)
        _register_owned_tile_item(out, item_path)
    elif kind == "fifo":
        path = item_dir / "tile_0_0.json"
        os.mkfifo(path)
        read = ItemFile.read

        def guarded_read(candidate: Path) -> ItemFile | None:
            assert candidate != path, "Attempted to read a named pipe"
            return read(candidate)

        monkeypatch.setattr(ItemFile, "read", guarded_read)
    else:
        name = "tile_0_0.thumb.jpg" if kind == "thumbnail" else "tile_0_0.json"
        (item_dir / name).symlink_to(operator)

    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match=r"outside|hard link|regular file|URL"):
        await extract_imageserver(
            "https://example.com/ImageServer",
            out,
            config=ExtractionConfig(),
            license_id="CC0-1.0",
        )
    fetch.assert_not_awaited()
    if kind == "linked":
        assert operator.read_bytes() == original
    else:
        assert not operator.exists()


@pytest.mark.integration
@pytest.mark.parametrize(
    "kind", ["sidecar", "earlier-lead", "earlier-output", "earlier-thumbnail", "regular"]
)
def test_catalog_init_validates_all_raster_preparation_paths(
    tmp_path: Path, valid_rgb_cog: Path, kind: str
) -> None:
    import json
    import shutil

    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_item

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    item_dir = raster.parent
    operator = tmp_path / "operator"
    foreign_thumbnail = tmp_path / "foreign.jpg"
    if kind == "sidecar":
        other = out / "other/scene"
        other.mkdir(parents=True)
        shutil.copyfile(valid_rgb_cog, other / "scene.tif")
        (item_dir / "tile_0_0.tfw").symlink_to(other / "scene.tif")
        operator.write_bytes(b"{}")
        (other / "scene.json").symlink_to(operator)
    else:
        item = create_item(item_id="tile_0_0", bbox=[0, 0, 1, 1])
        item.add_asset("data", pystac.Asset(href="old.tiff", roles=["data"]))
        (item_dir / "tile_0_0.json").write_text(json.dumps(item.to_dict()))
        _register_owned_tile_item(out, item_dir / "tile_0_0.json")
        shutil.copyfile(valid_rgb_cog, operator)
        if kind == "earlier-lead":
            (item_dir / "old.tiff").symlink_to(operator)
        else:
            shutil.copyfile(valid_rgb_cog, item_dir / "old.tiff")
            if kind == "earlier-output":
                (item_dir / "old.tif").symlink_to(operator)
            elif kind == "earlier-thumbnail":
                (item_dir / "old.thumb.jpg").symlink_to(foreign_thumbnail)
    original = operator.read_bytes()
    collection_path = out / "tiles/collection.json"
    before_collection = collection_path.read_bytes() if collection_path.exists() else None
    if kind == "regular":
        assert _auto_init_catalog(out)
        assert (item_dir / "old.tif").is_file()
        assert (out / "tiles/collection.json").is_file()
    else:
        with pytest.raises(InputValidationError, match=r"outside|alias"):
            _auto_init_catalog(out)
        assert (
            collection_path.read_bytes() if collection_path.exists() else None
        ) == before_collection
        assert raster.read_bytes() == valid_rgb_cog.read_bytes()
    assert operator.read_bytes() == original
    assert not foreign_thumbnail.exists()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["year=2024", "Tiles"])
@pytest.mark.parametrize("raw", [False, True])
async def test_catalog_mode_validates_collection_id_before_discovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, raw: bool
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    discover = AsyncMock(side_effect=RuntimeError("discovery reached"))
    monkeypatch.setattr(
        "portolan_cli.extract.arcgis.imageserver.extractor.discover_imageserver", discover
    )
    if raw:
        with pytest.raises(RuntimeError, match="discovery reached"):
            await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=ExtractionConfig(raw=True),
                collection_name=name,
            )
        discover.assert_awaited_once()
    else:
        with pytest.raises(InputValidationError, match="Collection ID"):
            await extract_imageserver(
                "https://example.com/ImageServer",
                tmp_path,
                config=ExtractionConfig(),
                collection_name=name,
            )
        discover.assert_not_awaited()


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["fifo", "array", "null"])
def test_catalog_link_title_handles_unrelated_target(
    tmp_path: Path, valid_rgb_cog: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    import json
    import os
    import shutil

    from pystac.stac_io import DefaultStacIO

    from portolan_cli.catalog import init_catalog, update_catalog_links_for_nested
    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.stac import create_collection

    if kind == "fifo" and not hasattr(os, "mkfifo"):
        pytest.skip("Named pipes require POSIX")
    init_catalog(tmp_path, license_id="CC0-1.0")
    directory = tmp_path / "tiles/tile_0_0"
    directory.mkdir(parents=True)
    shutil.copyfile(valid_rgb_cog, directory / "tile_0_0.tif")
    tiles = create_collection(collection_id="tiles", description="Tiles").to_dict()
    tiles["links"].extend({"rel": rel, "href": "../catalog.json"} for rel in ("root", "parent"))
    (directory.parent / "collection.json").write_text(json.dumps(tiles))
    update_catalog_links_for_nested(tmp_path, "tiles")
    unrelated = tmp_path / "other"
    (unrelated / "old").mkdir(parents=True)
    for name in ("README.md", "AGENTS.md"):
        (unrelated / name).write_text("Existing guide")
    target = unrelated / "old/old.json"
    if kind == "fifo":
        os.mkfifo(target)
    else:
        target.write_text("[]" if kind == "array" else "null")
    document = create_collection(collection_id="other", description="Other").to_dict()
    document["links"].append({"rel": "item", "href": "old/old.json"})
    (unrelated / "collection.json").write_text(json.dumps(document))
    update_catalog_links_for_nested(tmp_path, "other")
    read = Path.read_text
    stac_read = DefaultStacIO.read_text_from_href

    def guarded_read(path: Path, *args: Any, **kwargs: Any) -> str:
        assert kind != "fifo" or path != target, "Attempted to read a named pipe"
        return read(path, *args, **kwargs)

    def guarded_stac_read(io: DefaultStacIO, href: str) -> str:
        assert kind != "fifo" or Path(href).resolve() != target, "Attempted to read a named pipe"
        return stac_read(io, href)

    monkeypatch.setattr(Path, "read_text", guarded_read)
    monkeypatch.setattr(DefaultStacIO, "read_text_from_href", guarded_stac_read)
    assert _auto_init_catalog(tmp_path)
    assert (directory / "tile_0_0.json").is_file()


@pytest.mark.integration
@pytest.mark.parametrize("decoded_exists", [True, False])
@pytest.mark.parametrize("child_name", ["child", "old child"])
def test_file_uri_child_uses_same_encoded_item_as_preflight(
    tmp_path: Path, valid_rgb_cog: Path, decoded_exists: bool, child_name: str
) -> None:
    import json

    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection, create_item

    out, _ = _catalog_with_tile(tmp_path, valid_rgb_cog)
    child_dir = out / "old" / child_name
    child_dir.mkdir(parents=True)
    original = json.dumps(create_item(item_id="old", bbox=[0, 0, 1, 1]).to_dict())
    operator = tmp_path / "operator.json"
    operator.write_text(original)
    (child_dir / "old%20item.json").hardlink_to(operator)
    decoded = child_dir / "old item.json"
    if decoded_exists:
        decoded.write_text(original)
    child = pystac.Catalog(id="old", description="Old").to_dict()
    child["links"].append({"rel": "item", "href": "old%20item.json"})
    child_path = child_dir / "catalog.json"
    child_path.write_text(json.dumps(child))
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["links"].append({"rel": "child", "href": child_path.as_uri()})
    (out / "tiles/collection.json").write_text(json.dumps(collection))

    if decoded_exists:
        assert _auto_init_catalog(out)
        assert operator.read_text() == original
        assert any(link["rel"] == "parent" for link in json.loads(decoded.read_text())["links"])
    else:
        with pytest.raises(InputValidationError, match="hard link"):
            _auto_init_catalog(out)
    assert operator.read_text() == original


@pytest.mark.unit
@pytest.mark.parametrize("authority", ["localhost", "elsewhere.example", "[invalid"])
@pytest.mark.parametrize("bounded", [False, True])
def test_extraction_file_uri_authority(tmp_path: Path, authority: str, bounded: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac_io import LocalStacIO

    document = tmp_path / "old child.json"
    document.write_text("{}")
    href = document.as_uri().replace("file://", f"file://{authority}")
    io = LocalStacIO(tmp_path if bounded else None)
    if authority == "localhost":
        assert io.read_json(href) == {}
        io.write_text_to_href(href, '{"updated": true}')
        assert document.read_text() == '{"updated": true}'
        assert not (tmp_path / "old%20child.json").exists()
    else:
        with pytest.raises(InputValidationError, match=r"authority|URI"):
            io.read_json(href)
        with pytest.raises(InputValidationError, match=r"authority|URI"):
            io.write_text_to_href(href, "wrong")
        assert document.read_text() == "{}"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_extraction_checks_remote_children_of_scaffolded_backlink_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
) -> None:
    import json

    from portolan_cli.catalog import init_catalog
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    init_catalog(tmp_path, license_id="CC0-1.0")
    root = tmp_path / "catalog.json"
    catalog = json.loads(root.read_text())
    catalog["links"].append({"rel": "child", "href": "https://example.com/child.json"})
    root.write_text(json.dumps(catalog))
    assert all((tmp_path / name).is_file() for name in ("README.md", "AGENTS.md"))
    tiles = tmp_path / "tiles"
    tiles.mkdir()
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["links"].extend(
        {"rel": rel, "href": "../catalog.json"} for rel in ("root", "parent")
    )
    (tiles / "collection.json").write_text(json.dumps(collection))
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match="remote"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind",
    [
        "remote",
        "self",
        "two-node",
        "file-authority",
        "malformed",
        "encoded-nul",
        "relative-nul",
        "parent-nul",
    ],
)
async def test_extraction_rejects_unverifiable_child_branch_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
    kind: str,
) -> None:
    import json

    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    tiles = tmp_path / "tiles"
    tiles.mkdir()
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    href = {
        "remote": "https://example.com/child.json",
        "malformed": "file://[invalid/child.json",
        "encoded-nul": (tiles / "child.json").as_uri().replace("child.json", "%00child.json"),
        "relative-nul": "%00child.json",
        "parent-nul": "../%00child.json",
        "self": "collection.json",
        "two-node": "child.json",
        "file-authority": (tiles / "child.json")
        .as_uri()
        .replace("file://", "file://remote.example"),
    }[kind]
    collection["links"].append({"rel": "child", "href": href})
    (tiles / "collection.json").write_text(json.dumps(collection))
    if kind in ("two-node", "file-authority"):
        child = create_collection(collection_id="child", description="Child").to_dict()
        child["links"].append({"rel": "child", "href": "collection.json"})
        (tiles / "child.json").write_text(json.dumps(child))
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match=r"remote|cycle|authority|URI"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_extraction_rejects_malformed_version_link_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
) -> None:
    import json

    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    tiles = tmp_path / "tiles"
    tiles.mkdir()
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["stac_extensions"] = ["https://stac-extensions.github.io/version/v1.2.0/schema.json"]
    collection["links"].append({"rel": "latest-version", "href": "file://[invalid/child.json"})
    (tiles / "collection.json").write_text(json.dumps(collection))
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match="Malformed STAC URI"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()


@pytest.mark.unit
def test_catalog_preflight_accepts_shared_children_and_backlinks(tmp_path: Path) -> None:
    import json

    from portolan_cli.extract.common.orchestrator_base import validate_extraction_catalog
    from portolan_cli.stac import create_collection

    tiles = tmp_path / "tiles"
    tiles.mkdir()
    for name, targets in (
        ("collection", ["left", "right"]),
        ("left", ["shared"]),
        ("right", ["shared"]),
        ("shared", []),
    ):
        document = create_collection(collection_id=name, description=name).to_dict()
        document["links"].extend({"rel": "child", "href": f"{target}.json"} for target in targets)
        if name != "collection":
            document["links"].append({"rel": "parent", "href": "collection.json"})
        else:
            document["links"].append({"rel": "root", "href": "https://example.com/catalog.json"})
        (tiles / f"{name}.json").write_text(json.dumps(document))
    validate_extraction_catalog(tmp_path, [Path("tiles")])


@pytest.mark.integration
def test_extraction_io_refuses_nonregular_version_link(
    tmp_path: Path, valid_rgb_cog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import builtins
    import json
    import os

    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    if not hasattr(os, "mkfifo"):
        pytest.skip("Named pipes require POSIX")
    out, _ = _catalog_with_tile(tmp_path, valid_rgb_cog)
    pipe = out / "blocked.json"
    os.mkfifo(pipe)
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["stac_extensions"] = ["https://stac-extensions.github.io/version/v1.2.0/schema.json"]
    collection["links"].append({"rel": "latest-version", "href": "../blocked.json"})
    (out / "tiles/collection.json").write_text(json.dumps(collection))
    original_open = builtins.open

    def reject_fifo(file: Any, *args: Any, **kwargs: Any) -> Any:
        if isinstance(file, (str, Path)) and Path(file).resolve() == pipe:
            raise AssertionError("PySTAC tried to open a named pipe")
        return original_open(file, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", reject_fifo)
    with pytest.raises((InputValidationError, pystac.STACError)) as caught:
        _auto_init_catalog(out)
    assert isinstance(caught.value, InputValidationError) or isinstance(
        caught.value.__cause__, InputValidationError
    ), caught.value


@pytest.mark.integration
def test_catalog_init_reports_only_tracked_tiles(tmp_path: Path, valid_rgb_cog: Path) -> None:
    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    config = out / ".portolan/config.yaml"
    original = config.read_text()
    config.write_text(original + "\nignored_files: ['*.tif']\n")
    assert not _auto_init_catalog(out)
    assert not (out / "tiles/collection.json").exists()
    assert raster.is_file()

    config.write_text(original)
    assert _auto_init_catalog(out)
    assert (out / "tiles/collection.json").is_file()
    assert _auto_init_catalog(out)


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["file-uri", "hardlink"])
def test_extraction_stac_writer_rechecks_actual_destination(
    tmp_path: Path, valid_rgb_cog: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.input_hardening import InputValidationError

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    operator = tmp_path / "operator.json"
    original = b'{"operator":"keep"}'
    operator.write_bytes(original)
    normalize = pystac.Collection.normalize_hrefs

    def redirect_item(collection: pystac.Collection, *args: Any, **kwargs: Any) -> None:
        normalize(collection, *args, **kwargs)
        item = next(collection.get_items())
        if kind == "file-uri":
            item.set_self_href(operator.as_uri())
        else:
            destination = raster.with_suffix(".json")
            destination.unlink()
            destination.hardlink_to(operator)

    monkeypatch.setattr(pystac.Collection, "normalize_hrefs", redirect_item)
    with pytest.raises(InputValidationError, match=r"outside|hard link"):
        _auto_init_catalog(out)
    assert operator.read_bytes() == original


@pytest.mark.integration
def test_extraction_preparation_uses_guarded_stac_writer(
    tmp_path: Path, valid_rgb_cog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pystac

    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    operator = tmp_path / "operator.json"
    original = b'{"operator":"keep"}'
    operator.write_bytes(original)
    set_href = pystac.Item.set_self_href

    def redirect_item(item: pystac.Item, href: str | None) -> None:
        if href == str(raster.with_suffix(".json")):
            href = operator.as_uri()
        set_href(item, href)

    monkeypatch.setattr(pystac.Item, "set_self_href", redirect_item)
    assert not _auto_init_catalog(out)
    assert operator.read_bytes() == original
    assert not (out / "tiles/collection.json").exists()


@pytest.mark.integration
@pytest.mark.parametrize("bounded", [True, False])
def test_version_link_roundtrips_literal_percent_filename(
    tmp_path: Path, valid_rgb_cog: Path, bounded: bool
) -> None:
    import json

    from portolan_cli.add import add_files
    from portolan_cli.extract.arcgis.imageserver.extractor import _auto_init_catalog
    from portolan_cli.stac import create_collection
    from portolan_cli.stac_io import LocalStacIO

    out, raster = _catalog_with_tile(tmp_path, valid_rgb_cog)
    history = out / "history"
    history.mkdir()
    for name, identifier in (("v%201.json", "literal"), ("v 1.json", "space")):
        version = create_collection(collection_id=identifier, description=identifier).to_dict()
        (history / name).write_text(json.dumps(version))
    other = history / "v 1.json"
    original = other.read_bytes()
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["stac_extensions"] = ["https://stac-extensions.github.io/version/v1.2.0/schema.json"]
    collection["links"].append({"rel": "latest-version", "href": "../history/v%25201.json"})
    path = out / "tiles/collection.json"
    path.write_text(json.dumps(collection))

    if bounded:
        assert _auto_init_catalog(out)
    else:
        added, _, failures = add_files(paths=[raster], catalog_root=out)
        assert failures == []
        assert [info.collection_id for info in added] == ["tiles"]
    saved = json.loads(path.read_text())
    assert [link["href"] for link in saved["links"] if link["rel"] == "latest-version"] == [
        "../history/v%25201.json"
    ]
    io = LocalStacIO(out if bounded else None)
    obj = io.read_stac_object(str(path))
    link = obj.get_single_link("latest-version")
    assert link is not None
    target = link.resolve_stac_object().target
    assert not isinstance(target, str)
    assert target.id == "literal"
    assert other.read_bytes() == original


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["remote-child", "null-extension", "extension-cycle"])
async def test_extraction_validates_version_documents_before_fetch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    small_extent_metadata: ImageServerMetadata,
    kind: str,
) -> None:
    import json

    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac import create_collection

    tiles = tmp_path / "tiles"
    tiles.mkdir()
    history = tmp_path / "history"
    history.mkdir()
    extension = "https://stac-extensions.github.io/version/v1.2.0/schema.json"
    collection = create_collection(collection_id="tiles", description="Tiles").to_dict()
    collection["stac_extensions"] = [extension]
    collection["links"].append({"rel": "latest-version", "href": "../history/v2.json"})
    (tiles / "collection.json").write_text(json.dumps(collection))
    version = create_collection(collection_id="version", description="Version").to_dict()
    version["stac_extensions"] = [None] if kind == "null-extension" else [extension]
    version["links"].append({"rel": "predecessor-version", "href": "../tiles/collection.json"})
    if kind == "remote-child":
        version["links"].append({"rel": "child", "href": "https://example.com/child.json"})
    (history / "v2.json").write_text(json.dumps(version))
    if kind == "extension-cycle":
        from portolan_cli.extract.common.orchestrator_base import validate_extraction_catalog

        validate_extraction_catalog(tmp_path, [Path("tiles")])
        return
    fetch = _mock_discovery_without_fetch(monkeypatch, small_extent_metadata)
    with pytest.raises(InputValidationError, match=r"remote|stac_extensions"):
        await extract_imageserver("https://example.com/ImageServer", tmp_path, license_id="CC0-1.0")
    fetch.assert_not_awaited()


@pytest.mark.unit
def test_encoded_alias_is_rejected_if_resolve_normalizes_parent_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import json
    import os

    from portolan_cli.input_hardening import InputValidationError
    from portolan_cli.stac_io import LocalStacIO

    root = tmp_path / "out"
    collection = root / "tiles/collection.json"
    collection.parent.mkdir(parents=True)
    external = tmp_path / "external"
    (external / "sub").mkdir(parents=True)
    (root / "jump").symlink_to(external / "sub", target_is_directory=True)
    item = external / "old item.json"
    item.write_bytes(b"operator item")
    collection.write_text(
        json.dumps(
            {"type": "Collection", "links": [{"rel": "item", "href": "../jump/../old%20item.json"}]}
        ),
        encoding="utf-8",
    )
    original_resolve = Path.resolve

    def windows_resolve(path: Path, strict: bool = False) -> Path:
        if "jump" in path.parts and ".." in path.parts:
            return Path(os.path.abspath(path))  # noqa: PTH100 - emulate Windows lexical resolve
        return original_resolve(path, strict=strict)

    monkeypatch.setattr(Path, "resolve", windows_resolve)
    with pytest.raises(InputValidationError, match="outside"):
        LocalStacIO(root).read_json(str(collection))
    assert item.read_bytes() == b"operator item"
