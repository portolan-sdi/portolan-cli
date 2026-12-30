"""Tests for metadata update functions."""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import rasterio

from portolan_cli.catalog import init_catalog
from portolan_cli.collection import (
    create_collection,
    write_collection_json,
)
from portolan_cli.item import create_item, read_item_json, write_item_json
from portolan_cli.metadata.cog import COGMetadata
from portolan_cli.metadata.update import (
    prepare_missing_item,
    update_item_metadata,
    update_versions_tracking,
)
from portolan_core.versions import (
    Asset,
    Version,
    VersionsFile,
    read_versions,
    write_versions,
)

# Path to test fixtures
FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"
REALDATA_FIXTURES = FIXTURES_DIR / "realdata"

# The band-refresh rasters. A 4-band int16 COG, and the 1-band uint8 COG that replaces it on disk.
FOUR_BAND_RASTER = REALDATA_FIXTURES / "rapidai4eo-sample.tif"
ONE_BAND_RASTER = FIXTURES_DIR / "raster" / "valid" / "singleband.tif"

# The statistics formats.md requires on every COG band ("Raster statistics"),
# under the STAC field names the raster extension defines.
REQUIRED_BAND_STATISTICS = frozenset({"minimum", "maximum", "mean", "stddev"})

# The 4-band raster's band 1 statistics, as `add` records them.
STALE_BAND_1_STATISTICS = {
    "minimum": 302.0,
    "maximum": 1015.0,
    "mean": 460.38215000000383,
    "stddev": 51.76964613919496,
}


def _raster_item(root: Path, source: Path) -> tuple[Path, Path]:
    """Copy `source` into a collection under `root` and write its item.json."""
    if not source.exists():
        pytest.skip(f"Raster fixture not available: {source.name}")
    init_catalog(root, license_id="CC-BY-4.0")
    collection_dir = root / "imagery"
    collection_dir.mkdir(exist_ok=True)
    data_file = collection_dir / "scene1.tif"
    shutil.copy(source, data_file)
    item = create_item(item_id="scene1", data_path=data_file, collection_id="imagery")
    return write_item_json(item, collection_dir), data_file


def _record_bands(item_path: Path, bands: list[dict[str, Any]]) -> None:
    """Write `bands` onto the item's data asset, as a previous `add` would have."""
    item_json = json.loads(item_path.read_text(encoding="utf-8"))
    item_json["assets"]["data"]["bands"] = bands
    item_path.write_text(json.dumps(item_json, indent=2), encoding="utf-8")


def _read_bands(item_path: Path) -> list[dict[str, Any]]:
    """The data asset's bands array as it stands on disk."""
    bands: list[dict[str, Any]] = json.loads(item_path.read_text(encoding="utf-8"))["assets"][
        "data"
    ]["bands"]
    return bands


class TestUpdateItemMetadata:
    """Tests for update_item_metadata function."""

    @pytest.mark.unit
    def test_update_item_metadata_updates_bbox(self, tmp_path: Path) -> None:
        """Test that update_item_metadata re-extracts bbox from file."""
        # Setup: Create collection directory with a GeoParquet file
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        # Use WGS84 fixture
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        # Create initial item
        item = create_item(
            item_id="data",
            data_path=data_file,
            collection_id="my-collection",
        )
        item_path = write_item_json(item, collection_dir)

        # Read original bbox
        original_item = read_item_json(item_path)
        original_bbox = original_item.bbox.copy()

        # Update item metadata (should re-extract from file)
        updated_item = update_item_metadata(item_path, data_file)

        # Verify bbox was extracted (should match since file unchanged)
        assert updated_item.bbox is not None
        assert len(updated_item.bbox) == 4
        # Since file didn't change, bbox should be same
        assert updated_item.bbox == original_bbox

    @pytest.mark.unit
    def test_update_item_metadata_preserves_user_fields(self, tmp_path: Path) -> None:
        """Test that update_item_metadata preserves user-added fields like title, description."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        # Create initial item with user-provided title and description
        item = create_item(
            item_id="data",
            data_path=data_file,
            collection_id="my-collection",
            title="User Title",
            description="User Description",
        )
        item_path = write_item_json(item, collection_dir)

        # Update item metadata
        updated_item = update_item_metadata(item_path, data_file)

        # Verify user fields are preserved
        assert updated_item.title == "User Title"
        assert updated_item.description == "User Description"

    @pytest.mark.unit
    def test_update_item_metadata_keeps_the_recorded_datetime(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(
            item_id="data",
            data_path=data_file,
            collection_id="my-collection",
        )
        item.properties["datetime"] = "2020-01-01T00:00:00+00:00"
        item_path = write_item_json(item, collection_dir)

        updated_item = update_item_metadata(item_path, data_file)

        assert updated_item.properties.get("datetime") == "2020-01-01T00:00:00+00:00"

    @pytest.mark.unit
    def test_update_item_metadata_keeps_a_null_datetime(self, tmp_path: Path) -> None:
        """`add` writes ``datetime: null`` without ``--datetime``. It survives."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(
            item_id="data",
            data_path=data_file,
            collection_id="my-collection",
        )
        item.properties["datetime"] = None
        item_path = write_item_json(item, collection_dir)

        update_item_metadata(item_path, data_file)

        on_disk = json.loads(item_path.read_text(encoding="utf-8"))
        assert on_disk["properties"]["datetime"] is None

    @pytest.mark.unit
    def test_update_item_metadata_file_not_found(self, tmp_path: Path) -> None:
        """Test that update_item_metadata raises FileNotFoundError for missing file."""
        item_path = tmp_path / "nonexistent_item.json"
        file_path = tmp_path / "nonexistent.parquet"

        with pytest.raises(FileNotFoundError):
            update_item_metadata(item_path, file_path)

    @pytest.mark.unit
    def test_update_item_metadata_item_not_found(self, tmp_path: Path) -> None:
        """Test that update_item_metadata raises FileNotFoundError for missing item."""
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = tmp_path / "data.parquet"
        shutil.copy(source_file, data_file)
        item_path = tmp_path / "nonexistent_item.json"

        with pytest.raises(FileNotFoundError):
            update_item_metadata(item_path, data_file)

    @pytest.mark.unit
    def test_update_item_metadata_writes_to_disk(self, tmp_path: Path) -> None:
        """Test that update_item_metadata writes updated item to disk."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(
            item_id="data",
            data_path=data_file,
            collection_id="my-collection",
        )
        # A stale bbox on disk, so only a written update can replace it
        item.bbox = [0.0, 0.0, 1.0, 1.0]
        item_path = write_item_json(item, collection_dir)

        # Update item metadata
        updated_item = update_item_metadata(item_path, data_file)

        # Verify file was updated on disk
        updated_from_disk = read_item_json(item_path)
        assert updated_from_disk.bbox != [0.0, 0.0, 1.0, 1.0]
        assert updated_from_disk.bbox == updated_item.bbox

    @pytest.mark.unit
    def test_update_item_metadata_preserves_thumbnail_asset(self, tmp_path: Path) -> None:
        """Non-data assets (e.g. the thumbnail) survive the refresh."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(item_id="data", data_path=data_file, collection_id="my-collection")
        item_path = write_item_json(item, collection_dir)

        # Inject a thumbnail asset alongside the data asset, as `add` does for COGs.
        item_json = json.loads(item_path.read_text())
        item_json["assets"]["thumbnail"] = {
            "href": "./data.thumb.jpg",
            "type": "image/jpeg",
            "roles": ["thumbnail"],
        }
        item_path.write_text(json.dumps(item_json, indent=2))

        update_item_metadata(item_path, data_file)

        # Read the raw JSON, the ItemModel round-trip is itself lossy for these.
        result = json.loads(item_path.read_text())
        assert "thumbnail" in result["assets"], "thumbnail asset was destroyed by the refresh"
        assert result["assets"]["thumbnail"]["href"] == "./data.thumb.jpg"
        assert result["assets"]["thumbnail"]["roles"] == ["thumbnail"]
        assert "data" in result["assets"]

    @pytest.mark.unit
    def test_update_item_metadata_preserves_stac_extensions(self, tmp_path: Path) -> None:
        """stac_extensions (projection, raster, ...) survive the refresh."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(item_id="data", data_path=data_file, collection_id="my-collection")
        item_path = write_item_json(item, collection_dir)

        extensions = [
            "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
            "https://stac-extensions.github.io/raster/v2.0.0/schema.json",
        ]
        item_json = json.loads(item_path.read_text())
        item_json["stac_extensions"] = extensions
        item_path.write_text(json.dumps(item_json, indent=2))

        update_item_metadata(item_path, data_file)

        result = json.loads(item_path.read_text())
        assert result.get("stac_extensions") == extensions

    @pytest.mark.unit
    def test_update_item_metadata_preserves_data_asset_bands(self, tmp_path: Path) -> None:
        """The data asset's bands / statistics survive the refresh."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        item = create_item(item_id="data", data_path=data_file, collection_id="my-collection")
        item_path = write_item_json(item, collection_dir)

        bands = [{"name": "b1", "statistics": {"minimum": 0.0, "maximum": 255.0}}]
        item_json = json.loads(item_path.read_text())
        item_json["assets"]["data"]["bands"] = bands
        item_path.write_text(json.dumps(item_json, indent=2))

        update_item_metadata(item_path, data_file)

        result = json.loads(item_path.read_text())
        assert result["assets"]["data"].get("bands") == bands

    @pytest.mark.unit
    def test_update_item_metadata_preserves_cog_media_type(self, tmp_path: Path) -> None:
        cog_file = REALDATA_FIXTURES / "rapidai4eo-sample.tif"
        if not cog_file.exists():
            pytest.skip("COG fixture not available")

        collection_dir = tmp_path / "cog-collection"
        collection_dir.mkdir()

        data_file = collection_dir / "image.tif"
        shutil.copy(cog_file, data_file)

        item = create_item(item_id="image", data_path=data_file, collection_id="cog-collection")
        item_path = write_item_json(item, collection_dir)

        # Write the spec-correct media type that `add` registers for a COG.
        cog_media_type = "image/tiff; application=geotiff; profile=cloud-optimized"
        item_json = json.loads(item_path.read_text())
        item_json["assets"]["data"]["type"] = cog_media_type
        item_path.write_text(json.dumps(item_json, indent=2))

        update_item_metadata(item_path, data_file)

        result = json.loads(item_path.read_text())
        assert result["assets"]["data"]["type"] == cog_media_type

    @pytest.mark.unit
    @pytest.mark.realdata
    def test_update_item_metadata_reextracts_reshaped_raster_bands(self, tmp_path: Path) -> None:
        item_path, data_file = _raster_item(tmp_path, FOUR_BAND_RASTER)
        _record_bands(
            item_path,
            [
                {
                    "name": f"band_{index}",
                    "data_type": "int16",
                    "statistics": dict(STALE_BAND_1_STATISTICS),
                }
                for index in range(1, 5)
            ],
        )

        # Re-shape the raster in place: 4-band int16 becomes 1-band uint8.
        shutil.copy(ONE_BAND_RASTER, data_file)

        update_item_metadata(item_path, data_file)

        bands = _read_bands(item_path)
        assert [band["name"] for band in bands] == ["band_1"]
        assert bands[0]["data_type"] == "uint8"
        statistics = bands[0]["statistics"]
        # The full set formats.md requires, describing the uint8 file. Every
        # value sits inside the type's range, not the int16 raster's 302..1015.
        assert statistics.keys() >= REQUIRED_BAND_STATISTICS
        assert 0 <= statistics["minimum"] <= statistics["maximum"] <= 255
        assert 0 <= statistics["mean"] <= 255

    @pytest.mark.unit
    def test_update_item_metadata_keeps_hand_authored_band_fields(self, tmp_path: Path) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        _record_bands(
            item_path,
            [
                {
                    "name": "red",
                    "description": "Surface reflectance, hand authored",
                    "data_type": "int16",
                }
            ],
        )

        update_item_metadata(item_path, data_file)

        bands = _read_bands(item_path)
        assert len(bands) == 1
        assert bands[0]["name"] == "red"
        assert bands[0]["description"] == "Surface reflectance, hand authored"
        assert bands[0]["data_type"] == "uint8"
        assert bands[0]["statistics"].keys() >= REQUIRED_BAND_STATISTICS

    @pytest.mark.unit
    @pytest.mark.realdata
    def test_update_item_metadata_drops_band_labels_when_count_changes(
        self, tmp_path: Path
    ) -> None:
        item_path, data_file = _raster_item(tmp_path, FOUR_BAND_RASTER)
        _record_bands(
            item_path,
            [
                {"name": name, "description": f"{name} band", "data_type": "int16"}
                for name in ("red", "green", "blue", "nir")
            ],
        )

        shutil.copy(ONE_BAND_RASTER, data_file)

        update_item_metadata(item_path, data_file)

        bands = _read_bands(item_path)
        assert [band["name"] for band in bands] == ["band_1"]
        assert "description" not in bands[0]

    @pytest.mark.unit
    def test_update_item_metadata_ignores_statistics_sidecar(self, tmp_path: Path) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        _record_bands(
            item_path,
            [{"name": "band_1", "data_type": "int16", "statistics": STALE_BAND_1_STATISTICS}],
        )

        # The sidecar `add` left when it read the int16 raster this uint8 file
        # replaced.
        (data_file.parent / f"{data_file.name}.aux.xml").write_text(
            '<PAMDataset><PAMRasterBand band="1"><Metadata>'
            '<MDI key="STATISTICS_MINIMUM">302</MDI>'
            '<MDI key="STATISTICS_MAXIMUM">1015</MDI>'
            '<MDI key="STATISTICS_MEAN">460.38215</MDI>'
            '<MDI key="STATISTICS_STDDEV">51.769646139195</MDI>'
            '<MDI key="STATISTICS_VALID_PERCENT">100</MDI>'
            "</Metadata></PAMRasterBand></PAMDataset>"
        )

        update_item_metadata(item_path, data_file)

        statistics = _read_bands(item_path)[0]["statistics"]
        assert statistics.keys() >= REQUIRED_BAND_STATISTICS
        assert statistics["minimum"] != STALE_BAND_1_STATISTICS["minimum"]
        assert statistics["maximum"] <= 255

    @pytest.mark.unit
    @pytest.mark.parametrize("failure", ["raises", "empty"])
    def test_update_item_metadata_preserves_bands_when_reextraction_fails(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        failure: str,
    ) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        bands = [{"name": "band_1", "data_type": "int16", "statistics": STALE_BAND_1_STATISTICS}]
        _record_bands(item_path, bands)

        def broken(self: COGMetadata) -> dict[str, Any]:
            if failure == "raises":
                raise OSError("band extraction failed")
            return {}

        monkeypatch.setattr(COGMetadata, "to_stac_properties", broken)

        update_item_metadata(item_path, data_file)

        assert _read_bands(item_path) == bands

    @pytest.mark.unit
    def test_update_item_metadata_computes_statistics_from_pixels(self, tmp_path: Path) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        _record_bands(item_path, [{"name": "band_1", "data_type": "int16"}])

        # The precondition that makes this a real assertion: nothing to read.
        with rasterio.Env(GDAL_PAM_ENABLED="NO"), rasterio.open(data_file) as src:
            assert "STATISTICS_MINIMUM" not in src.tags(bidx=1)
        assert not (data_file.parent / f"{data_file.name}.aux.xml").exists()

        update_item_metadata(item_path, data_file)

        band = _read_bands(item_path)[0]
        assert band["data_type"] == "uint8"
        assert band["statistics"].keys() >= REQUIRED_BAND_STATISTICS
        assert 0 <= band["statistics"]["minimum"] <= band["statistics"]["maximum"] <= 255

    @pytest.mark.unit
    def test_update_item_metadata_keeps_statistics_extraction_cannot_recompute(
        self, tmp_path: Path
    ) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        (tmp_path / ".portolan" / "config.yaml").write_text(
            "statistics:\n  enabled: true\n  raster_mode: cached\n"
        )
        _record_bands(
            item_path,
            [{"name": "band_1", "data_type": "int16", "statistics": dict(STALE_BAND_1_STATISTICS)}],
        )

        update_item_metadata(item_path, data_file)

        band = _read_bands(item_path)[0]
        # Derivable from the file, so the refresh owns it.
        assert band["data_type"] == "uint8"
        # Not derivable in this mode, so the recorded object survives intact.
        assert band["statistics"] == STALE_BAND_1_STATISTICS

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("role", "extension"), [("visual", ".tif"), ("reflectance", ".tif"), ("data", ".jp2")]
    )
    def test_update_item_metadata_refreshes_raster_missing_from_data_headers(
        self, tmp_path: Path, role: str, extension: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from rasterio.shutil import copy

        from portolan_cli.metadata import cog
        from portolan_core.run_state import RunState

        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        if extension == ".jp2":
            with rasterio.Env() as env:
                if "JP2OpenJPEG" not in env.drivers():
                    pytest.skip("JPEG 2000 driver unavailable")
            jp2 = data_file.with_suffix(extension)
            copy(data_file, jp2, driver="JP2OpenJPEG")
            data_file = jp2
        document = json.loads(item_path.read_text())
        document["assets"]["data"].update(
            href=data_file.name,
            roles=[role],
            title="Authored raster",
            bands=[{"name": "red", "description": "Authored band", "data_type": "int16"}],
        )
        document["properties"].update({"proj:shape": [1, 1], "raster:spatial_resolution": 3.0})
        item_path.write_text(json.dumps(document))
        reads: list[Path] = []
        extract = cog.extract_cog_metadata

        def counted(path: Path) -> COGMetadata:
            reads.append(path)
            return extract(path)

        monkeypatch.setattr(cog, "extract_cog_metadata", counted)
        update_item_metadata(item_path, data_file, state=RunState.open(tmp_path))

        after = json.loads(item_path.read_text())
        asset = after["assets"]["data"]
        assert asset["roles"] == [role]
        assert asset["title"] == "Authored raster"
        assert asset["bands"][0]["data_type"] == "uint8"
        assert asset["bands"][0]["name"] == "red"
        assert asset["bands"][0]["description"] == "Authored band"
        assert after["properties"]["proj:shape"] == [64, 64]
        assert after["properties"]["raster:spatial_resolution"] == pytest.approx(0.15 / 64)
        if extension == ".tif":
            assert reads == [data_file]

    @pytest.mark.unit
    def test_update_item_metadata_refreshes_unreferenced_jp2(self, tmp_path: Path) -> None:
        from rasterio.shutil import copy

        with rasterio.Env() as env:
            if "JP2OpenJPEG" not in env.drivers():
                pytest.skip("JPEG 2000 driver unavailable")
        item_path, source = _raster_item(tmp_path, ONE_BAND_RASTER)
        with rasterio.open(
            source, "w", driver="GTiff", width=128, height=128, count=1, dtype="uint8"
        ):
            pass
        jp2 = source.with_suffix(".jp2")
        copy(source, jp2, driver="JP2OpenJPEG")
        document = json.loads(item_path.read_text())
        document["assets"]["data"].update(href=jp2.name, bands=[{"data_type": "int16"}])
        item_path.write_text(json.dumps(document))

        update_item_metadata(item_path, jp2)

        after = json.loads(item_path.read_text())
        assert after["bbox"] == [-180.0, -90.0, 180.0, 90.0]
        assert after["assets"]["data"]["bands"][0]["data_type"] == "uint8"

    @pytest.mark.unit
    def test_update_item_metadata_preserves_bands_for_unreadable_raster(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        unreadable = data_file.with_suffix(".jp2")
        data_file.rename(unreadable)
        unreadable.write_bytes(b"not a JPEG 2000 codestream")

        bands = [{"name": "band_1", "data_type": "uint16"}]
        _record_bands(item_path, bands)

        update_item_metadata(item_path, unreadable)

        assert _read_bands(item_path) == bands
        assert "keeping the recorded array" in caplog.text

    @pytest.mark.unit
    @pytest.mark.realdata
    def test_update_item_metadata_refreshes_the_grid(self, tmp_path: Path) -> None:
        """A raster replaced on disk has another CRS, shape, and transform."""
        item_path, data_file = _raster_item(tmp_path, FOUR_BAND_RASTER)
        item = json.loads(item_path.read_text(encoding="utf-8"))
        item["properties"] |= {
            "proj:projjson": {"type": "ProjectedCRS"},
            "proj:transform": [364800.0, 3.0, 0.0, 4824000.0, 0.0, -3.0],
            "raster:spatial_resolution": 3.0,
        }
        item_path.write_text(json.dumps(item), encoding="utf-8")
        shutil.copy(ONE_BAND_RASTER, data_file)

        update_item_metadata(item_path, data_file)

        properties = json.loads(item_path.read_text(encoding="utf-8"))["properties"]
        pixel = 0.15 / 64
        assert properties["proj:code"] == "EPSG:4326"
        assert "proj:projjson" not in properties
        assert properties["proj:shape"] == [64, 64]
        assert properties["proj:transform"] == pytest.approx([pixel, 0, -122.5, 0, -pixel, 37.85])
        assert properties["raster:spatial_resolution"] == pytest.approx(pixel)

    @pytest.mark.unit
    def test_update_item_metadata_keeps_a_crs_that_a_person_wrote(self, tmp_path: Path) -> None:
        """Portolan writes no proj: field for a raster with no CRS, so a lone code is not its own."""
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        with rasterio.open(data_file) as src:
            profile, pixels = src.profile, src.read()
        with rasterio.open(data_file, "w", **(profile | {"crs": None})) as dst:
            dst.write(pixels)
        item = json.loads(item_path.read_text(encoding="utf-8"))
        item["properties"] = {"datetime": None, "proj:code": "EPSG:4326"}
        item_path.write_text(json.dumps(item), encoding="utf-8")

        update_item_metadata(item_path, data_file)

        properties = json.loads(item_path.read_text(encoding="utf-8"))["properties"]
        assert properties["proj:code"] == "EPSG:4326"

    @pytest.mark.unit
    def test_update_item_metadata_drops_the_grid_of_a_raster_with_no_crs(
        self, tmp_path: Path
    ) -> None:
        item_path, data_file = _raster_item(tmp_path, ONE_BAND_RASTER)
        update_item_metadata(item_path, data_file)
        before = json.loads(item_path.read_text(encoding="utf-8"))
        assert before["properties"]["proj:code"] == "EPSG:4326"
        with rasterio.open(data_file) as src:
            profile, pixels = src.profile, src.read()
        with rasterio.open(data_file, "w", **(profile | {"crs": None})) as dst:
            dst.write(pixels)

        update_item_metadata(item_path, data_file)

        after = json.loads(item_path.read_text(encoding="utf-8"))
        assert not [key for key in after["properties"] if key.startswith("proj:")]
        assert not [url for url in after["stac_extensions"] if "projection" in url]
        assert after["bbox"] == before["bbox"]


class TestPrepareMissingItem:
    """Tests for prepare_missing_item function."""

    @pytest.mark.unit
    def test_prepare_missing_item_writes_the_item(self, tmp_path: Path) -> None:
        """prepare_missing_item writes the item JSON and names the catalog root."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        # Create collection first
        collection = create_collection(
            collection_id="my-collection",
            data_path=data_file,
            description="Test collection",
        )
        write_collection_json(collection, collection_dir)

        catalog_root, prepared = prepare_missing_item(data_file, collection_dir)

        assert catalog_root == tmp_path
        assert prepared.collection_id == "my-collection"
        assert prepared.item_json_path is not None
        assert json.loads(prepared.item_json_path.read_text())["id"] == "data"

    @pytest.mark.unit
    def test_prepare_missing_item_extracts_metadata(self, tmp_path: Path) -> None:
        """Test that prepare_missing_item extracts metadata from file."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        collection = create_collection(
            collection_id="my-collection",
            data_path=data_file,
            description="Test collection",
        )
        write_collection_json(collection, collection_dir)

        _root, prepared = prepare_missing_item(data_file, collection_dir)
        assert prepared.item_json_path is not None
        item = json.loads(prepared.item_json_path.read_text())

        # Verify metadata was extracted
        assert len(item["bbox"]) == 4
        assert item["geometry"] is not None
        # The datetime is unknown, as in the item that add writes.
        assert item["properties"]["datetime"] is None
        assert item["properties"]["start_datetime"] == "1900-01-01T00:00:00Z"

    @pytest.mark.unit
    def test_prepare_missing_item_file_not_found(self, tmp_path: Path) -> None:
        """Test that prepare_missing_item raises FileNotFoundError for missing file."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()
        file_path = collection_dir / "nonexistent.parquet"

        with pytest.raises(FileNotFoundError):
            prepare_missing_item(file_path, collection_dir)

    @pytest.mark.unit
    def test_prepare_missing_item_uses_filename_as_id(self, tmp_path: Path) -> None:
        """Test that prepare_missing_item uses filename stem as item ID."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "my_custom_name.parquet"
        shutil.copy(source_file, data_file)

        collection = create_collection(
            collection_id="my-collection",
            data_path=data_file,
            description="Test collection",
        )
        write_collection_json(collection, collection_dir)

        _root, prepared = prepare_missing_item(data_file, collection_dir)

        assert prepared.item_id == "my_custom_name"


class TestUpdateVersionsTracking:
    """Tests for update_versions_tracking function."""

    @pytest.mark.unit
    def test_update_versions_tracking_updates_mtime(self, tmp_path: Path) -> None:
        """Test that update_versions_tracking updates source_mtime."""
        # Create a data file
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = tmp_path / "data.parquet"
        shutil.copy(source_file, data_file)

        # Create versions.json
        versions_path = tmp_path / "versions.json"
        versions_file = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[
                Version(
                    version="1.0.0",
                    created=datetime.now(UTC),
                    breaking=False,
                    assets={
                        "data.parquet": Asset(
                            sha256="abc123",
                            size_bytes=1000,
                            href="data.parquet",
                            source_mtime=1000.0,  # Old mtime
                        )
                    },
                    changes=["data.parquet"],
                )
            ],
        )
        write_versions(versions_path, versions_file)

        # Update versions tracking
        update_versions_tracking(data_file, versions_path)

        # Verify mtime was updated
        updated_versions = read_versions(versions_path)
        current_version = updated_versions.versions[-1]
        asset = current_version.assets.get("data.parquet")
        assert asset is not None
        assert asset.source_mtime != 1000.0  # Should be updated
        assert asset.source_mtime == data_file.stat().st_mtime

    @pytest.mark.unit
    def test_update_versions_tracking_file_not_found(self, tmp_path: Path) -> None:
        """Test that update_versions_tracking raises FileNotFoundError for missing file."""
        file_path = tmp_path / "nonexistent.parquet"
        versions_path = tmp_path / "versions.json"

        with pytest.raises(FileNotFoundError):
            update_versions_tracking(file_path, versions_path)

    @pytest.mark.unit
    def test_update_versions_tracking_versions_not_found(self, tmp_path: Path) -> None:
        """Test that update_versions_tracking raises FileNotFoundError for missing versions.json."""
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = tmp_path / "data.parquet"
        shutil.copy(source_file, data_file)
        versions_path = tmp_path / "nonexistent_versions.json"

        with pytest.raises(FileNotFoundError):
            update_versions_tracking(data_file, versions_path)

    @pytest.mark.unit
    def test_update_versions_tracking_asset_not_in_versions(self, tmp_path: Path) -> None:
        """Test update_versions_tracking when asset doesn't exist in versions.json."""
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = tmp_path / "new_data.parquet"
        shutil.copy(source_file, data_file)

        # Create versions.json without this asset
        versions_path = tmp_path / "versions.json"
        versions_file = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[
                Version(
                    version="1.0.0",
                    created=datetime.now(UTC),
                    breaking=False,
                    assets={
                        "other.parquet": Asset(
                            sha256="abc123",
                            size_bytes=1000,
                            href="other.parquet",
                        )
                    },
                    changes=["other.parquet"],
                )
            ],
        )
        write_versions(versions_path, versions_file)

        # Should raise KeyError for asset not found
        with pytest.raises(KeyError):
            update_versions_tracking(data_file, versions_path)

    @pytest.mark.unit
    def test_update_versions_tracking_preserves_other_fields(self, tmp_path: Path) -> None:
        """Test that update_versions_tracking preserves other asset fields."""
        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = tmp_path / "data.parquet"
        shutil.copy(source_file, data_file)

        versions_path = tmp_path / "versions.json"
        versions_file = VersionsFile(
            spec_version="1.0.0",
            current_version="1.0.0",
            versions=[
                Version(
                    version="1.0.0",
                    created=datetime.now(UTC),
                    breaking=False,
                    assets={
                        "data.parquet": Asset(
                            sha256="abc123",
                            size_bytes=1000,
                            href="data.parquet",
                            source_path="original.geojson",
                            source_mtime=1000.0,
                        )
                    },
                    changes=["data.parquet"],
                )
            ],
        )
        write_versions(versions_path, versions_file)

        # Update versions tracking
        update_versions_tracking(data_file, versions_path)

        # Verify other fields are preserved
        updated_versions = read_versions(versions_path)
        current_version = updated_versions.versions[-1]
        asset = current_version.assets.get("data.parquet")
        assert asset is not None
        assert asset.sha256 == hashlib.sha256(data_file.read_bytes()).hexdigest()
        assert asset.size_bytes == data_file.stat().st_size
        assert asset.source_path == "original.geojson"


class TestEdgeCases:
    """Edge case tests for update functions."""

    @pytest.mark.unit
    def test_update_item_metadata_cog_file(self, tmp_path: Path) -> None:
        """Test update_item_metadata with COG file."""
        # Use real COG fixture
        cog_file = REALDATA_FIXTURES / "rapidai4eo-sample.tif"
        if not cog_file.exists():
            pytest.skip("COG fixture not available")

        collection_dir = tmp_path / "cog-collection"
        collection_dir.mkdir()

        data_file = collection_dir / "image.tif"
        shutil.copy(cog_file, data_file)

        item = create_item(
            item_id="image",
            data_path=data_file,
            collection_id="cog-collection",
        )
        original_bbox = list(item.bbox)
        item_path = write_item_json(item, collection_dir)

        # Update should work for COG files too
        updated_item = update_item_metadata(item_path, data_file)
        # The file did not change, so the re-extracted bbox matches
        assert updated_item.bbox == original_bbox

    @pytest.mark.unit
    def test_prepare_missing_item_collection_json_missing(self, tmp_path: Path) -> None:
        """Test prepare_missing_item when collection.json doesn't exist."""
        collection_dir = tmp_path / "my-collection"
        collection_dir.mkdir()

        source_file = REALDATA_FIXTURES / "open-buildings.parquet"
        if not source_file.exists():
            pytest.skip("Test fixture not available")

        data_file = collection_dir / "data.parquet"
        shutil.copy(source_file, data_file)

        # Don't create collection.json
        # Should raise FileNotFoundError
        with pytest.raises(FileNotFoundError):
            prepare_missing_item(data_file, collection_dir)


@pytest.mark.integration
def test_the_item_module_imports_first() -> None:
    """``item`` -> ``metadata`` -> ``fix`` -> ``update`` -> ``item`` was a cycle.

    Run alone, this test module stopped at collection with an ImportError.
    """
    import subprocess
    import sys

    result = subprocess.run(
        [sys.executable, "-c", "import portolan_cli.item"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert (result.returncode, result.stderr) == (0, "")
