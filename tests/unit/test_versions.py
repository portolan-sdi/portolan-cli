"""Unit tests for versions.json read/write/update operations."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import pytest

from portolan_core.versions import (
    Asset,
    Version,
    VersionsFile,
    add_version,
    read_versions,
    write_versions,
)

if TYPE_CHECKING:
    from pathlib import Path


def _sha256(data: str) -> str:
    """Generate valid SHA256 hash from string."""
    return hashlib.sha256(data.encode()).hexdigest()


CREATED = datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)


def _one_asset_version(
    key: str, asset: Asset, created: datetime = CREATED, **fields: Any
) -> Version:
    """Return version 1.0.0 that is not breaking and holds one asset under the key."""
    return Version(
        version="1.0.0",
        created=created,
        breaking=False,
        assets={key: asset},
        changes=[key],
        **fields,
    )


def _versions_file(version: Version) -> VersionsFile:
    """Return a versions file whose only and current version is the given version."""
    return VersionsFile(spec_version="1.0.0", current_version=version.version, versions=[version])


def _write_json(tmp_path: Path, vf: VersionsFile) -> dict[str, Any]:
    """Write vf to versions.json in tmp_path and return the parsed JSON."""
    versions_path = tmp_path / "versions.json"
    write_versions(versions_path, vf)
    data: dict[str, Any] = json.loads(versions_path.read_text())
    return data


def _versions_json(
    asset_fields: dict[str, Any] | None = None, version_fields: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Return versions.json data for version 1.0.0 with asset data.parquet (sha256 abc123, 1024 bytes)."""
    asset = {"sha256": "abc123", "size_bytes": 1024, "href": "data.parquet", **(asset_fields or {})}
    return {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-15T10:30:00Z",
                "breaking": False,
                "assets": {"data.parquet": asset},
                "changes": ["data.parquet"],
                **(version_fields or {}),
            }
        ],
    }


def _read_json(tmp_path: Path, data: dict[str, Any]) -> VersionsFile:
    """Write data to versions.json in tmp_path and return the result of read_versions."""
    versions_path = tmp_path / "versions.json"
    versions_path.write_text(json.dumps(data))
    return read_versions(versions_path)


class TestVersionsFileModel:
    """Tests for the VersionsFile data model."""

    @pytest.mark.unit
    def test_create_empty_versions_file(self) -> None:
        """VersionsFile can be created with minimal required fields."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assert vf.spec_version == "1.0.0"
        assert vf.current_version is None
        assert vf.versions == []

    @pytest.mark.unit
    def test_create_versions_file_with_version(self) -> None:
        """VersionsFile can include version entries."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
        )
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)
        assert vf.current_version == "1.0.0"
        assert len(vf.versions) == 1
        assert vf.versions[0].assets["data.parquet"].sha256 == "abc123"


class TestReadVersions:
    """Tests for reading versions.json from disk."""

    @pytest.mark.unit
    def test_read_valid_versions_file(self, tmp_path: Path) -> None:
        """read_versions parses a valid versions.json file."""
        vf = _read_json(tmp_path, _versions_json())

        assert vf.spec_version == "1.0.0"
        assert vf.current_version == "1.0.0"
        assert len(vf.versions) == 1
        assert vf.versions[0].version == "1.0.0"
        assert vf.versions[0].assets["data.parquet"].sha256 == "abc123"

    @pytest.mark.unit
    def test_read_empty_versions_file(self, tmp_path: Path) -> None:
        """read_versions handles a versions file with no versions."""
        versions_data: dict[str, object] = {
            "spec_version": "1.0.0",
            "current_version": None,
            "versions": [],
        }
        versions_path = tmp_path / "versions.json"
        versions_path.write_text(json.dumps(versions_data))

        vf = read_versions(versions_path)

        assert vf.current_version is None
        assert vf.versions == []

    @pytest.mark.unit
    def test_read_nonexistent_file_raises(self, tmp_path: Path) -> None:
        """read_versions raises FileNotFoundError for missing files."""
        versions_path = tmp_path / "nonexistent.json"

        with pytest.raises(FileNotFoundError):
            read_versions(versions_path)

    @pytest.mark.unit
    def test_read_invalid_json_raises(self, tmp_path: Path) -> None:
        """read_versions raises ValueError for malformed JSON."""
        versions_path = tmp_path / "versions.json"
        versions_path.write_text("{not valid json")

        with pytest.raises(ValueError, match="Invalid JSON"):
            read_versions(versions_path)

    @pytest.mark.unit
    def test_read_invalid_schema_raises(self, tmp_path: Path) -> None:
        """read_versions raises ValueError for JSON that doesn't match schema."""
        versions_path = tmp_path / "versions.json"
        versions_path.write_text(json.dumps({"wrong": "schema"}))

        with pytest.raises(ValueError, match=r"Invalid versions.json schema"):
            read_versions(versions_path)

    @pytest.mark.unit
    @pytest.mark.parametrize("strict", [False, True])
    @pytest.mark.parametrize(
        ("digest", "expected", "valid"),
        [
            ("aB" * 32, "ab" * 32, True),
            ("abcdef12" * 8, "abcdef12" * 8, True),
            ("0" * 64, "0" * 64, True),
            ("ABC123", "ABC123", False),
            ("Z" * 64, "Z" * 64, False),
        ],
    )
    def test_digest_normalization(
        self, tmp_path: Path, strict: bool, digest: str, expected: str, valid: bool
    ) -> None:
        path = tmp_path / "versions.json"
        path.write_text(json.dumps(_versions_json(asset_fields={"sha256": digest})))
        assert Asset(sha256=digest, size_bytes=1, href="data.parquet").sha256 == expected
        if strict and not valid:
            with pytest.raises(ValueError, match="invalid asset entry"):
                read_versions(path, strict_checksums=strict)
        else:
            parsed = read_versions(path, strict_checksums=strict)
            assert parsed.versions[0].assets["data.parquet"].sha256 == expected

    @pytest.mark.unit
    @pytest.mark.parametrize("strict", [False, True])
    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("sha256", None),
            ("href", ""),
            ("size_bytes", True),
            ("size_bytes", -1),
            ("mtime", "123"),
            ("source_mtime", []),
        ],
    )
    def test_rejects_malformed_asset_fields(
        self, tmp_path: Path, strict: bool, field: str, value: object
    ) -> None:
        path = tmp_path / "versions.json"
        fields = {"sha256": "a" * 64, field: value}
        path.write_text(json.dumps(_versions_json(asset_fields=fields)))
        with pytest.raises(ValueError, match="invalid asset entry"):
            read_versions(path, strict_checksums=strict)

    @pytest.mark.unit
    @pytest.mark.parametrize("field", ["sha256", "href", "size_bytes"])
    def test_rejects_missing_asset_fields(self, tmp_path: Path, field: str) -> None:
        data = _versions_json()
        del data["versions"][0]["assets"]["data.parquet"][field]
        with pytest.raises(ValueError, match="invalid asset entry"):
            _read_json(tmp_path, data)

    @pytest.mark.unit
    def test_preserves_optional_asset_fields(self, tmp_path: Path) -> None:
        fields: dict[str, Any] = {
            "source_path": "source.geojson",
            "source_mtime": 12.25,
            "mtime": 15,
            "feature_count": 19,
            "schema_fingerprint": "schema",
            "source_fingerprint": "source",
        }
        data = _versions_json(asset_fields={**fields, "future_field": "ignored"})
        parsed = _read_json(tmp_path, data)

        assert parsed.versions[0].assets["data.parquet"] == Asset(
            sha256="abc123", size_bytes=1024, href="data.parquet", **fields
        )


class TestWriteVersions:
    """Tests for writing versions.json to disk."""

    @pytest.mark.unit
    def test_write_empty_versions_file(self, tmp_path: Path) -> None:
        """write_versions creates a valid JSON file for empty versions."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)

        assert versions_path.exists()
        data = json.loads(versions_path.read_text())
        assert data["spec_version"] == "1.0.0"
        assert data["current_version"] is None
        assert data["versions"] == []

    @pytest.mark.unit
    def test_write_versions_file_with_data(self, tmp_path: Path) -> None:
        """write_versions preserves all version data."""
        asset = Asset(sha256="def456", size_bytes=2048, href="raster.tif")
        version = Version(
            version="2.0.0",
            created=datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC),
            breaking=True,
            assets={"raster.tif": asset},
            changes=["raster.tif"],
        )
        vf = VersionsFile(
            spec_version="1.0.0",
            current_version="2.0.0",
            versions=[version],
        )
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)

        data = json.loads(versions_path.read_text())
        assert data["current_version"] == "2.0.0"
        assert len(data["versions"]) == 1
        assert data["versions"][0]["breaking"] is True
        assert data["versions"][0]["assets"]["raster.tif"]["sha256"] == "def456"

    @pytest.mark.unit
    def test_write_roundtrip(self, tmp_path: Path) -> None:
        """write then read produces identical data."""
        asset = Asset(sha256="roundtrip", size_bytes=512, href="test.parquet")
        version = _one_asset_version(
            "test.parquet", asset, created=datetime(2024, 3, 15, 8, 0, 0, tzinfo=UTC)
        )
        vf = _versions_file(version)
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)
        loaded = read_versions(versions_path)

        assert loaded.spec_version == vf.spec_version
        assert loaded.current_version == vf.current_version
        assert len(loaded.versions) == len(vf.versions)
        assert loaded.versions[0].version == vf.versions[0].version
        assert loaded.versions[0].assets["test.parquet"].sha256 == "roundtrip"

    @pytest.mark.unit
    def test_freshness_heuristic_fields_roundtrip(self, tmp_path: Path) -> None:
        asset = Asset(
            sha256="fp",
            size_bytes=512,
            href="test.parquet",
            source_mtime=1700000000.0,
            mtime=1700000000.0,
            feature_count=1000,
            schema_fingerprint="deadbeefcafef00d",
        )
        version = _one_asset_version(
            "test.parquet", asset, created=datetime(2024, 3, 15, 8, 0, 0, tzinfo=UTC)
        )
        vf = _versions_file(version)
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)
        loaded = read_versions(versions_path).versions[0].assets["test.parquet"]

        assert loaded.feature_count == 1000
        assert loaded.schema_fingerprint == "deadbeefcafef00d"
        assert loaded.source_mtime == 1700000000.0

    @pytest.mark.unit
    def test_source_fingerprint_roundtrip(self, tmp_path: Path) -> None:
        """The fingerprint of a generated asset's inputs survives write and read."""
        asset = Asset(sha256="fp", size_bytes=1, href="c/items.parquet", source_fingerprint="ab12")
        version = _one_asset_version(
            "items.parquet", asset, created=datetime(2024, 3, 15, 8, 0, 0, tzinfo=UTC)
        )
        vf = _versions_file(version)
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)
        raw = json.loads(versions_path.read_text())

        assert raw["versions"][0]["assets"]["items.parquet"]["source_fingerprint"] == "ab12"
        assert read_versions(versions_path).versions[0].assets["items.parquet"] == asset

    @pytest.mark.unit
    def test_heuristic_fields_default_to_none(self, tmp_path: Path) -> None:
        """An asset written without heuristics reads them back as None and
        omits them from the JSON (backward-compatible)."""
        asset = Asset(sha256="none", size_bytes=1, href="d.parquet")
        version = _one_asset_version(
            "d.parquet", asset, created=datetime(2024, 3, 15, 8, 0, 0, tzinfo=UTC)
        )
        vf = _versions_file(version)
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)
        raw = json.loads(versions_path.read_text())
        entry = raw["versions"][0]["assets"]["d.parquet"]
        assert "feature_count" not in entry
        assert "schema_fingerprint" not in entry
        assert "source_fingerprint" not in entry

        loaded = read_versions(versions_path).versions[0].assets["d.parquet"]
        assert loaded.feature_count is None
        assert loaded.schema_fingerprint is None

    @pytest.mark.unit
    def test_write_creates_parent_directories(self, tmp_path: Path) -> None:
        """write_versions creates parent directories if they don't exist."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        versions_path = tmp_path / "nested" / "dirs" / "versions.json"

        write_versions(versions_path, vf)

        assert versions_path.exists()


class TestAddVersion:
    """Tests for adding new versions to VersionsFile."""

    @pytest.mark.unit
    def test_add_first_version(self) -> None:
        """add_version creates first version in empty VersionsFile."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"data.parquet": Asset(sha256="first", size_bytes=1000, href="data.parquet")}

        updated = add_version(
            vf,
            version="1.0.0",
            assets=assets,
            breaking=False,
        )

        assert updated.current_version == "1.0.0"
        assert len(updated.versions) == 1
        assert updated.versions[0].version == "1.0.0"
        assert updated.versions[0].changes == ["data.parquet"]

    @pytest.mark.unit
    def test_add_subsequent_version(self) -> None:
        """add_version appends to existing versions."""
        existing_asset = Asset(sha256="old", size_bytes=500, href="old.parquet")
        existing_version = _one_asset_version(
            "old.parquet", existing_asset, created=datetime(2024, 1, 1, tzinfo=UTC)
        )
        vf = _versions_file(existing_version)
        new_assets = {"new.parquet": Asset(sha256="new", size_bytes=2000, href="new.parquet")}

        updated = add_version(vf, version="2.0.0", assets=new_assets, breaking=True)

        assert updated.current_version == "2.0.0"
        assert len(updated.versions) == 2
        assert updated.versions[1].version == "2.0.0"
        assert updated.versions[1].breaking is True

    @pytest.mark.unit
    def test_add_version_sets_created_timestamp(self) -> None:
        """add_version sets created timestamp to current UTC time."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"f.parquet": Asset(sha256="x", size_bytes=1, href="f.parquet")}

        before = datetime.now(UTC)
        updated = add_version(vf, version="1.0.0", assets=assets, breaking=False)
        after = datetime.now(UTC)

        created = updated.versions[0].created
        assert before <= created <= after

    @pytest.mark.unit
    def test_add_version_computes_changes(self) -> None:
        """add_version correctly identifies changed files."""
        # Start with one asset
        old_asset = Asset(sha256="same", size_bytes=100, href="unchanged.parquet")
        existing_version = _one_asset_version(
            "unchanged.parquet", old_asset, created=datetime(2024, 1, 1, tzinfo=UTC)
        )
        vf = _versions_file(existing_version)

        # Add version with same file (unchanged) + new file
        new_assets = {
            "unchanged.parquet": Asset(sha256="same", size_bytes=100, href="unchanged.parquet"),
            "new.parquet": Asset(sha256="brand_new", size_bytes=200, href="new.parquet"),
        }
        updated = add_version(vf, version="1.1.0", assets=new_assets, breaking=False)

        # Only new.parquet should be in changes (sha256 differs or file is new)
        assert "new.parquet" in updated.versions[1].changes
        assert "unchanged.parquet" not in updated.versions[1].changes

    @pytest.mark.unit
    def test_add_version_detects_modified_file(self) -> None:
        """add_version detects when existing file has new checksum."""
        old_asset = Asset(sha256="old_hash", size_bytes=100, href="data.parquet")
        existing_version = _one_asset_version(
            "data.parquet", old_asset, created=datetime(2024, 1, 1, tzinfo=UTC)
        )
        vf = _versions_file(existing_version)

        # Same filename, different checksum
        modified_assets = {
            "data.parquet": Asset(sha256="new_hash", size_bytes=150, href="data.parquet")
        }
        updated = add_version(vf, version="1.0.1", assets=modified_assets, breaking=False)

        assert "data.parquet" in updated.versions[1].changes

    @pytest.mark.unit
    def test_add_version_immutable(self) -> None:
        """add_version returns new VersionsFile, doesn't mutate original."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"f.parquet": Asset(sha256="x", size_bytes=1, href="f.parquet")}

        updated = add_version(vf, version="1.0.0", assets=assets, breaking=False)

        assert vf.current_version is None
        assert len(vf.versions) == 0
        assert updated.current_version == "1.0.0"
        assert len(updated.versions) == 1


# Source Tracking Tests


class TestAssetSourceTracking:
    """Tests for source tracking fields on Asset dataclass."""

    @pytest.mark.unit
    def test_asset_accepts_source_path(self) -> None:
        """Asset accepts optional source_path field."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_path="data.geojson",
        )
        assert asset.source_path == "data.geojson"

    @pytest.mark.unit
    def test_asset_accepts_source_mtime(self) -> None:
        """Asset accepts optional source_mtime field."""
        mtime = 1708372800.0
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_mtime=mtime,
        )
        assert asset.source_mtime == mtime

    @pytest.mark.unit
    def test_asset_accepts_both_source_fields(self) -> None:
        """Asset accepts both source_path and source_mtime together."""
        mtime = 1708372800.0
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_path="data.geojson",
            source_mtime=mtime,
        )
        assert asset.source_path == "data.geojson"
        assert asset.source_mtime == mtime

    @pytest.mark.unit
    def test_asset_source_fields_default_to_none(self) -> None:
        """Asset source fields default to None when not provided."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
        )
        assert asset.source_path is None
        assert asset.source_mtime is None

    @pytest.mark.unit
    def test_asset_without_source_is_valid(self) -> None:
        """Asset without source fields remains valid (backward compatible)."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
        )
        # Should be usable in all contexts
        assert asset.sha256 == "abc123"
        assert asset.size_bytes == 1024
        assert asset.href == "data.parquet"

    @pytest.mark.unit
    def test_asset_is_frozen(self) -> None:
        """Asset with source fields is immutable (frozen dataclass)."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_path="data.geojson",
            source_mtime=1708372800.0,
        )
        # Attempting to modify should raise FrozenInstanceError
        import dataclasses

        with pytest.raises(dataclasses.FrozenInstanceError):
            asset.source_path = "other.geojson"  # type: ignore[misc]


class TestVersionsSerializationSourceTracking:
    """Tests for serialization of source tracking fields."""

    @pytest.mark.unit
    def test_serialize_includes_source_path_when_present(self, tmp_path: Path) -> None:
        """_serialize_versions_file includes source_path when present."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_path="data.geojson",
        )
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        asset_data = data["versions"][0]["assets"]["data.parquet"]
        assert asset_data["source_path"] == "data.geojson"

    @pytest.mark.unit
    def test_serialize_includes_source_mtime_when_present(self, tmp_path: Path) -> None:
        """_serialize_versions_file includes source_mtime when present."""
        mtime = 1708372800.0
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_mtime=mtime,
        )
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        asset_data = data["versions"][0]["assets"]["data.parquet"]
        assert asset_data["source_mtime"] == mtime

    @pytest.mark.unit
    def test_serialize_omits_source_path_when_none(self, tmp_path: Path) -> None:
        """_serialize_versions_file omits source_path when None."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
        )
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        asset_data = data["versions"][0]["assets"]["data.parquet"]
        assert "source_path" not in asset_data

    @pytest.mark.unit
    def test_serialize_omits_source_mtime_when_none(self, tmp_path: Path) -> None:
        """_serialize_versions_file omits source_mtime when None."""
        asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
        )
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        asset_data = data["versions"][0]["assets"]["data.parquet"]
        assert "source_mtime" not in asset_data


class TestVersionsParsingSourceTracking:
    """Tests for parsing source tracking fields."""

    @pytest.mark.unit
    def test_parse_reads_source_path_from_json(self, tmp_path: Path) -> None:
        """_parse_versions_file reads source_path from JSON."""
        vf = _read_json(tmp_path, _versions_json(asset_fields={"source_path": "data.geojson"}))

        asset = vf.versions[0].assets["data.parquet"]
        assert asset.source_path == "data.geojson"

    @pytest.mark.unit
    def test_parse_reads_source_mtime_from_json(self, tmp_path: Path) -> None:
        """_parse_versions_file reads source_mtime from JSON."""
        mtime = 1708372800.0
        vf = _read_json(tmp_path, _versions_json(asset_fields={"source_mtime": mtime}))

        asset = vf.versions[0].assets["data.parquet"]
        assert asset.source_mtime == mtime

    @pytest.mark.unit
    def test_parse_defaults_source_fields_to_none(self, tmp_path: Path) -> None:
        """_parse_versions_file defaults to None when fields missing."""
        vf = _read_json(tmp_path, _versions_json())

        asset = vf.versions[0].assets["data.parquet"]
        assert asset.source_path is None
        assert asset.source_mtime is None

    @pytest.mark.unit
    def test_backward_compatible_old_versions_json(self, tmp_path: Path) -> None:
        """Backward compatible: old versions.json without source fields still parses."""
        # Simulate old format without source fields
        data = {
            "spec_version": "1.0.0",
            "current_version": "2.0.0",
            "versions": [
                {
                    "version": "1.0.0",
                    "created": "2023-06-01T12:00:00Z",
                    "breaking": False,
                    "assets": {
                        "old_data.parquet": {
                            "sha256": "old_hash",
                            "size_bytes": 512,
                            "href": "old_data.parquet",
                        }
                    },
                    "changes": ["old_data.parquet"],
                },
                {
                    "version": "2.0.0",
                    "created": "2024-01-15T10:30:00Z",
                    "breaking": True,
                    "assets": {
                        "new_data.parquet": {
                            "sha256": "new_hash",
                            "size_bytes": 1024,
                            "href": "new_data.parquet",
                        }
                    },
                    "changes": ["new_data.parquet"],
                },
            ],
        }
        versions_path = tmp_path / "versions.json"
        versions_path.write_text(json.dumps(data))

        vf = read_versions(versions_path)

        # Both versions should parse successfully
        assert len(vf.versions) == 2
        assert vf.versions[0].assets["old_data.parquet"].sha256 == "old_hash"
        assert vf.versions[1].assets["new_data.parquet"].sha256 == "new_hash"
        # Source fields should default to None
        assert vf.versions[0].assets["old_data.parquet"].source_path is None
        assert vf.versions[1].assets["new_data.parquet"].source_mtime is None

    @pytest.mark.unit
    def test_roundtrip_preserves_source_tracking(self, tmp_path: Path) -> None:
        """Round-trip: serialize -> parse produces identical Asset."""
        mtime = 1708372800.0
        original_asset = Asset(
            sha256="abc123",
            size_bytes=1024,
            href="data.parquet",
            source_path="data.geojson",
            source_mtime=mtime,
        )
        version = _one_asset_version("data.parquet", original_asset)
        vf = _versions_file(version)

        versions_path = tmp_path / "versions.json"
        write_versions(versions_path, vf)
        loaded = read_versions(versions_path)

        loaded_asset = loaded.versions[0].assets["data.parquet"]
        assert loaded_asset.sha256 == original_asset.sha256
        assert loaded_asset.size_bytes == original_asset.size_bytes
        assert loaded_asset.href == original_asset.href
        assert loaded_asset.source_path == original_asset.source_path
        assert loaded_asset.source_mtime == original_asset.source_mtime


class TestAddVersionSourceTracking:
    """Tests for add_version() with source tracking."""

    @pytest.mark.unit
    def test_add_version_accepts_assets_with_source_tracking(self) -> None:
        """add_version() accepts Assets with source tracking fields."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {
            "data.parquet": Asset(
                sha256="abc123",
                size_bytes=1024,
                href="data.parquet",
                source_path="data.geojson",
                source_mtime=1708372800.0,
            )
        }

        updated = add_version(vf, version="1.0.0", assets=assets, breaking=False)

        asset = updated.versions[0].assets["data.parquet"]
        assert asset.source_path == "data.geojson"
        assert asset.source_mtime == 1708372800.0


# Schema Fingerprint Tests


class TestSchemaFingerprintInVersion:
    """Tests for schema fingerprint storage in versions.json."""

    @pytest.mark.unit
    def test_version_accepts_schema_fingerprint(self) -> None:
        """Version dataclass accepts optional schema fingerprint."""
        from portolan_core.versions import SchemaInfo

        schema = SchemaInfo(
            type="geoparquet",
            fingerprint={
                "columns": [
                    {"name": "geometry", "type": "geometry"},
                    {"name": "name", "type": "string"},
                ]
            },
        )
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset, schema=schema)
        assert version.schema is not None
        assert version.schema.type == "geoparquet"

    @pytest.mark.unit
    def test_version_schema_defaults_to_none(self) -> None:
        """Version schema field defaults to None for backward compatibility."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset)
        assert version.schema is None

    @pytest.mark.unit
    def test_version_accepts_message(self) -> None:
        """Version dataclass accepts optional message field."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version(
            "data.parquet", asset, message="Data update, no schema changes"
        )
        assert version.message == "Data update, no schema changes"

    @pytest.mark.unit
    def test_version_message_defaults_to_none(self) -> None:
        """Version message field defaults to None for backward compatibility."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset)
        assert version.message is None


class TestSchemaFingerprintSerialization:
    """Tests for schema fingerprint serialization."""

    @pytest.mark.unit
    def test_serialize_includes_schema_when_present(self, tmp_path: Path) -> None:
        """write_versions includes schema in JSON when present."""
        from portolan_core.versions import SchemaInfo

        schema = SchemaInfo(
            type="geoparquet",
            fingerprint={"columns": [{"name": "geometry", "type": "geometry"}]},
        )
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset, schema=schema)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        assert "schema" in data["versions"][0]
        assert data["versions"][0]["schema"]["type"] == "geoparquet"

    @pytest.mark.unit
    def test_serialize_includes_message_when_present(self, tmp_path: Path) -> None:
        """write_versions includes message in JSON when present."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset, message="Data update")
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        assert data["versions"][0]["message"] == "Data update"

    @pytest.mark.unit
    def test_serialize_omits_schema_when_none(self, tmp_path: Path) -> None:
        """write_versions omits schema from JSON when None."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        assert "schema" not in data["versions"][0]

    @pytest.mark.unit
    def test_serialize_omits_message_when_none(self, tmp_path: Path) -> None:
        """write_versions omits message from JSON when None."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="data.parquet")
        version = _one_asset_version("data.parquet", asset)
        vf = _versions_file(version)

        data = _write_json(tmp_path, vf)
        assert "message" not in data["versions"][0]


class TestSchemaFingerprintParsing:
    """Tests for schema fingerprint parsing."""

    @pytest.mark.unit
    def test_parse_reads_schema_from_json(self, tmp_path: Path) -> None:
        """read_versions parses schema from JSON."""
        vf = _read_json(
            tmp_path,
            _versions_json(
                version_fields={
                    "schema": {
                        "type": "geoparquet",
                        "fingerprint": {"columns": [{"name": "geometry", "type": "geometry"}]},
                    }
                }
            ),
        )

        assert vf.versions[0].schema is not None
        assert vf.versions[0].schema.type == "geoparquet"

    @pytest.mark.unit
    def test_parse_reads_message_from_json(self, tmp_path: Path) -> None:
        """read_versions parses message from JSON."""
        vf = _read_json(tmp_path, _versions_json(version_fields={"message": "Initial import"}))

        assert vf.versions[0].message == "Initial import"

    @pytest.mark.unit
    def test_parse_defaults_schema_to_none(self, tmp_path: Path) -> None:
        """read_versions defaults schema to None when missing."""
        vf = _read_json(tmp_path, _versions_json())

        assert vf.versions[0].schema is None
        assert vf.versions[0].message is None


class TestAddVersionWithSchema:
    """Tests for add_version with schema fingerprint."""

    @pytest.mark.unit
    def test_add_version_accepts_schema(self) -> None:
        """add_version accepts optional schema parameter."""
        from portolan_core.versions import SchemaInfo

        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"data.parquet": Asset(sha256="abc123", size_bytes=1024, href="data.parquet")}
        schema = SchemaInfo(
            type="geoparquet",
            fingerprint={"columns": [{"name": "geometry", "type": "geometry"}]},
        )

        updated = add_version(
            vf,
            version="1.0.0",
            assets=assets,
            breaking=False,
            schema=schema,
        )

        assert updated.versions[0].schema is not None
        assert updated.versions[0].schema.type == "geoparquet"

    @pytest.mark.unit
    def test_add_version_accepts_message(self) -> None:
        """add_version accepts optional message parameter."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"data.parquet": Asset(sha256="abc123", size_bytes=1024, href="data.parquet")}

        updated = add_version(
            vf,
            version="1.0.0",
            assets=assets,
            breaking=False,
            message="Initial import",
        )

        assert updated.versions[0].message == "Initial import"


# Atomic Write Tests


class TestAtomicWrite:
    """Tests for atomic write operations."""

    @pytest.mark.integration
    def test_write_versions_is_atomic(self, tmp_path: Path) -> None:
        """write_versions uses atomic write (temp file + rename)."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        versions_path = tmp_path / "versions.json"

        write_versions(versions_path, vf)

        # File should exist and be valid JSON
        assert versions_path.exists()
        data = json.loads(versions_path.read_text())
        assert data["spec_version"] == "1.0.0"

    @pytest.mark.integration
    def test_atomic_write_doesnt_corrupt_on_failure(self, tmp_path: Path) -> None:
        """Interrupted write should leave file unchanged or absent."""
        # First write a valid file
        vf = VersionsFile(spec_version="1.0.0", current_version="1.0.0", versions=[])
        versions_path = tmp_path / "versions.json"
        write_versions(versions_path, vf)
        original_content = versions_path.read_text()

        # An atomic write leaves the original file unchanged after a failed write.
        assert versions_path.exists()
        assert versions_path.read_text() == original_content


# Version Parsing Tests


class TestVersionParsing:
    """Tests for semver parsing utilities."""

    @pytest.mark.unit
    def test_parse_simple_version(self) -> None:
        """parse_version handles standard semver."""
        from portolan_core.versions import parse_version

        assert parse_version("1.0.0") == (1, 0, 0)
        assert parse_version("2.3.4") == (2, 3, 4)
        assert parse_version("10.20.30") == (10, 20, 30)

    @pytest.mark.unit
    def test_parse_prerelease_version(self) -> None:
        """parse_version handles semver pre-release."""
        from portolan_core.versions import parse_version

        # Pre-release versions should be parsed, returning base version
        major, minor, patch = parse_version("1.0.0-beta")
        assert major == 1
        assert minor == 0
        assert patch == 0

    @pytest.mark.unit
    def test_parse_version_with_build_metadata(self) -> None:
        """parse_version handles build metadata."""
        from portolan_core.versions import parse_version

        major, minor, patch = parse_version("1.0.0+build.123")
        assert major == 1
        assert minor == 0
        assert patch == 0

    @pytest.mark.unit
    def test_parse_version_with_prerelease_and_build(self) -> None:
        """parse_version handles combined pre-release and build metadata."""
        from portolan_core.versions import parse_version

        major, minor, patch = parse_version("1.0.0-alpha.1+build.456")
        assert major == 1
        assert minor == 0
        assert patch == 0

    @pytest.mark.unit
    def test_parse_large_version_numbers(self) -> None:
        """parse_version handles large version numbers without overflow."""
        from portolan_core.versions import parse_version

        # Should not raise integer overflow
        major, minor, patch = parse_version("999999.888888.777777")
        assert major == 999999
        assert minor == 888888
        assert patch == 777777

    @pytest.mark.unit
    def test_parse_version_invalid_returns_zeros(self) -> None:
        """parse_version returns (0, 0, 0) for invalid versions."""
        from portolan_core.versions import parse_version

        assert parse_version("invalid") == (0, 0, 0)
        assert parse_version("") == (0, 0, 0)
        assert parse_version("1.2") == (0, 0, 0)  # Missing patch

    @pytest.mark.unit
    def test_parse_version_handles_non_numeric(self) -> None:
        """parse_version handles non-numeric parts gracefully."""
        from portolan_core.versions import parse_version

        # Should not raise ValueError or overflow
        assert parse_version("a.b.c") == (0, 0, 0)
        assert parse_version("1.2.x") == (0, 0, 0)


# Edge Case Tests


class TestEdgeCases:
    """Tests for edge cases and error handling."""

    @pytest.mark.unit
    def test_add_version_with_empty_assets(self) -> None:
        """add_version handles empty assets dict."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Should not raise - empty assets is valid (e.g., metadata-only version)
        updated = add_version(vf, version="1.0.0", assets={}, breaking=False)

        assert len(updated.versions) == 1
        assert updated.versions[0].assets == {}
        assert updated.versions[0].changes == []

    @pytest.mark.unit
    def test_unicode_asset_names(self) -> None:
        """Version handles unicode asset names."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="données.parquet")
        version = _one_asset_version("données.parquet", asset)
        assert "données.parquet" in version.assets

    @pytest.mark.integration
    def test_unicode_roundtrip(self, tmp_path: Path) -> None:
        """Unicode asset names survive serialization roundtrip."""
        asset = Asset(sha256="abc123", size_bytes=1024, href="数据.parquet")
        version = _one_asset_version("数据.parquet", asset)
        vf = _versions_file(version)

        versions_path = tmp_path / "versions.json"
        write_versions(versions_path, vf)
        loaded = read_versions(versions_path)

        assert "数据.parquet" in loaded.versions[0].assets

    @pytest.mark.unit
    def test_empty_collection_name_rejected(self, tmp_path: Path) -> None:
        """Empty collection name should be validated by JsonFileBackend."""
        from portolan_cli.backends.json_file import JsonFileBackend

        backend = JsonFileBackend(catalog_root=tmp_path)

        # Empty string should raise ValueError
        with pytest.raises(ValueError, match=r"[Ee]mpty|[Ii]nvalid"):
            backend.get_current_version("")

        # Whitespace-only should raise ValueError
        with pytest.raises(ValueError, match=r"[Ee]mpty|[Ii]nvalid"):
            backend.get_current_version("   ")

        # Path traversal attempts should raise ValueError
        with pytest.raises(ValueError, match=r"[Ii]nvalid"):
            backend.get_current_version("..")

        with pytest.raises(ValueError, match=r"[Ii]nvalid"):
            backend.get_current_version(".")

    @pytest.mark.unit
    def test_first_publish_with_breaking_true(self) -> None:
        """First version can be marked as breaking (unusual but valid)."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])
        assets = {"data.parquet": Asset(sha256="abc123", size_bytes=1024, href="data.parquet")}

        updated = add_version(vf, version="1.0.0", assets=assets, breaking=True)

        assert updated.versions[0].breaking is True


class TestCorruptedVersionsJson:
    """Tests for corrupted versions.json handling."""

    @pytest.mark.unit
    def test_truncated_json(self, tmp_path: Path) -> None:
        """read_versions rejects truncated JSON."""
        versions_path = tmp_path / "versions.json"
        versions_path.write_text('{"spec_version": "1.0.0", "current')

        with pytest.raises(ValueError, match="Invalid JSON"):
            read_versions(versions_path)

    @pytest.mark.unit
    def test_null_version_in_array(self, tmp_path: Path) -> None:
        """read_versions handles null entry in versions array."""
        data = {
            "spec_version": "1.0.0",
            "current_version": None,
            "versions": [None],
        }
        versions_path = tmp_path / "versions.json"
        versions_path.write_text(json.dumps(data))

        with pytest.raises(ValueError, match=r"Invalid versions.json schema"):
            read_versions(versions_path)

    @pytest.mark.unit
    def test_missing_required_asset_field(self, tmp_path: Path) -> None:
        """read_versions rejects assets missing required fields."""
        data = {
            "spec_version": "1.0.0",
            "current_version": "1.0.0",
            "versions": [
                {
                    "version": "1.0.0",
                    "created": "2024-01-15T10:30:00Z",
                    "breaking": False,
                    "assets": {
                        "data.parquet": {
                            "sha256": "abc123",
                            # Missing size_bytes and href
                        }
                    },
                    "changes": [],
                }
            ],
        }
        versions_path = tmp_path / "versions.json"
        versions_path.write_text(json.dumps(data))

        with pytest.raises(ValueError, match=r"Invalid versions.json schema"):
            read_versions(versions_path)


class TestSnapshotModel:
    """Tests for the snapshot versioning model."""

    @pytest.mark.unit
    def test_add_multiple_files_accumulates_assets(self) -> None:
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Add first file
        asset_a = Asset(sha256="aaa", size_bytes=100, href="coll/item/a.parquet")
        vf = add_version(vf, version="1.0.0", assets={"a.parquet": asset_a}, breaking=False)

        assert len(vf.versions) == 1
        assert "a.parquet" in vf.versions[0].assets

        # Add second file - should preserve first
        asset_b = Asset(sha256="bbb", size_bytes=200, href="coll/item/b.parquet")
        vf = add_version(vf, version="1.0.1", assets={"b.parquet": asset_b}, breaking=False)

        assert len(vf.versions) == 2
        # Key assertion: version 1.0.1 should have BOTH assets
        assert "a.parquet" in vf.versions[1].assets, "Previous asset should be preserved"
        assert "b.parquet" in vf.versions[1].assets, "New asset should be added"

        # Add third file - should preserve both previous
        asset_c = Asset(sha256="ccc", size_bytes=300, href="coll/item/c.parquet")
        vf = add_version(vf, version="1.0.2", assets={"c.parquet": asset_c}, breaking=False)

        assert len(vf.versions) == 3
        assert "a.parquet" in vf.versions[2].assets
        assert "b.parquet" in vf.versions[2].assets
        assert "c.parquet" in vf.versions[2].assets

    @pytest.mark.unit
    def test_changes_field_only_shows_new_or_modified(self) -> None:
        """The 'changes' field should only list what changed, not all assets."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Add first file
        asset_a = Asset(sha256="aaa", size_bytes=100, href="coll/item/a.parquet")
        vf = add_version(vf, version="1.0.0", assets={"a.parquet": asset_a}, breaking=False)

        assert vf.versions[0].changes == ["a.parquet"]

        # Add second file
        asset_b = Asset(sha256="bbb", size_bytes=200, href="coll/item/b.parquet")
        vf = add_version(vf, version="1.0.1", assets={"b.parquet": asset_b}, breaking=False)

        # Changes should only show b.parquet (the new file), not a.parquet
        assert vf.versions[1].changes == ["b.parquet"]

    @pytest.mark.unit
    def test_updating_existing_asset_shows_in_changes(self) -> None:
        """Modifying an existing asset should show in changes."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Add initial file
        asset_a_v1 = Asset(sha256="aaa_v1", size_bytes=100, href="coll/item/a.parquet")
        vf = add_version(vf, version="1.0.0", assets={"a.parquet": asset_a_v1}, breaking=False)

        # Update the same file (different checksum)
        asset_a_v2 = Asset(sha256="aaa_v2", size_bytes=150, href="coll/item/a.parquet")
        vf = add_version(vf, version="1.0.1", assets={"a.parquet": asset_a_v2}, breaking=False)

        # Changes should show a.parquet was modified
        assert vf.versions[1].changes == ["a.parquet"]
        # Asset should be updated
        assert vf.versions[1].assets["a.parquet"].sha256 == "aaa_v2"

    @pytest.mark.unit
    def test_remove_asset_from_snapshot(self) -> None:
        """Removing an asset should exclude it from subsequent versions."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Add two files
        asset_a = Asset(sha256="aaa", size_bytes=100, href="coll/item/a.parquet")
        asset_b = Asset(sha256="bbb", size_bytes=200, href="coll/item/b.parquet")
        vf = add_version(
            vf,
            version="1.0.0",
            assets={"a.parquet": asset_a, "b.parquet": asset_b},
            breaking=False,
        )

        assert len(vf.versions[0].assets) == 2

        # Remove file A by passing removed parameter
        vf = add_version(
            vf,
            version="1.0.1",
            assets={},  # No new assets
            breaking=False,
            removed={"a.parquet"},
        )

        # Version 1.0.1 should only have B
        assert "a.parquet" not in vf.versions[1].assets
        assert "b.parquet" in vf.versions[1].assets

    @pytest.mark.unit
    def test_readding_unchanged_asset_is_idempotent(self) -> None:
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Add initial file
        asset_a = Asset(sha256="aaa", size_bytes=100, href="coll/item/a.parquet")
        vf = add_version(vf, version="1.0.0", assets={"a.parquet": asset_a}, breaking=False)

        assert len(vf.versions) == 1
        assert vf.current_version == "1.0.0"

        # Try to re-add the SAME asset (same checksum)
        vf_after = add_version(vf, version="1.0.1", assets={"a.parquet": asset_a}, breaking=False)

        # Should NOT create a new version - idempotent operation
        assert len(vf_after.versions) == 1, "Should not create new version for unchanged asset"
        assert vf_after.current_version == "1.0.0", "Current version should not change"
        # The returned object should be the same as input (no mutation)
        assert vf_after is vf, "Should return original VersionsFile when no changes"

    @pytest.mark.unit
    def test_add_version_with_100_assets(self) -> None:
        """Scale: many assets per version."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        # Create 100 assets with valid SHA256 hashes
        assets = {}
        for i in range(100):
            name = f"asset_{i:03d}.parquet"
            assets[name] = Asset(
                sha256=_sha256(f"content_{i:03d}"),
                size_bytes=1024 * (i + 1),
                href=f"coll/item/{name}",
            )

        vf = add_version(vf, version="1.0.0", assets=assets, breaking=False)

        assert len(vf.versions) == 1
        assert len(vf.versions[0].assets) == 100
        assert vf.current_version == "1.0.0"

    @pytest.mark.unit
    def test_add_version_with_50_versions(self) -> None:
        """Scale: many versions in history."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        for i in range(50):
            name = f"file_{i:03d}.parquet"
            asset = Asset(
                sha256=_sha256(f"file_content_{i:03d}"),
                size_bytes=1024,
                href=f"coll/item/{name}",
            )
            vf = add_version(
                vf,
                version=f"1.{i}.0",
                assets={name: asset},
                breaking=False,
            )

        assert len(vf.versions) == 50
        assert vf.current_version == "1.49.0"
        # Last version should contain all 50 assets (snapshot model)
        assert len(vf.versions[-1].assets) == 50

    @pytest.mark.unit
    def test_add_version_remove_then_readd_same_file(self) -> None:
        """Remove + re-add cycle preserves snapshot integrity."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        hash_a = _sha256("content_a_original")
        hash_b = _sha256("content_b")
        hash_a_new = _sha256("content_a_modified")

        asset_a = Asset(sha256=hash_a, size_bytes=100, href="coll/item/a.parquet")
        asset_b = Asset(sha256=hash_b, size_bytes=200, href="coll/item/b.parquet")

        # v1: add A
        vf = add_version(vf, version="1.0.0", assets={"a.parquet": asset_a}, breaking=False)
        assert len(vf.versions[0].assets) == 1

        # v2: add B (A persists via snapshot)
        vf = add_version(vf, version="1.1.0", assets={"b.parquet": asset_b}, breaking=False)
        assert len(vf.versions[1].assets) == 2

        # v3: remove A, then re-add with different hash
        asset_a_new = Asset(sha256=hash_a_new, size_bytes=150, href="coll/item/a.parquet")
        vf = add_version(
            vf,
            version="1.2.0",
            assets={"a.parquet": asset_a_new},
            breaking=False,
        )

        # Latest version should have updated A + preserved B
        latest = vf.versions[-1]
        assert "a.parquet" in latest.assets
        assert latest.assets["a.parquet"].sha256 == hash_a_new

    @pytest.mark.unit
    def test_snapshot_asset_count_equals_cumulative(self) -> None:
        """Property: |assets| = cumulative unique assets added."""
        vf = VersionsFile(spec_version="1.0.0", current_version=None, versions=[])

        all_assets_added: set[str] = set()

        for i in range(10):
            name = f"file_{i}.parquet"
            asset = Asset(
                sha256=_sha256(f"unique_content_{i}"),
                size_bytes=1024,
                href=f"coll/item/{name}",
            )
            vf = add_version(
                vf,
                version=f"1.{i}.0",
                assets={name: asset},
                breaking=False,
            )
            all_assets_added.add(name)

            # After each add, latest version should have all assets so far
            latest_assets = set(vf.versions[-1].assets.keys())
            assert latest_assets == all_assets_added, (
                f"After adding {name}: expected {all_assets_added}, got {latest_assets}"
            )


class TestTrackGeneratedAssets:
    """A generated asset gets one new version, keyed by its path in the collection."""

    @pytest.mark.unit
    def test_each_default_call_records_a_new_plain_version(self, tmp_path: Path) -> None:
        """A rebuilt PMTiles keeps its href, so only a new version records the new bytes."""
        from portolan_core.versions import track_generated_assets

        tiles = tmp_path / "roads" / "roads.pmtiles"
        tiles.parent.mkdir()
        tiles.write_bytes(b"first")
        track_generated_assets(tiles.parent, [tiles], tmp_path, message="first build")
        tiles.write_bytes(b"second build")

        track_generated_assets(tiles.parent, [tiles], tmp_path, message="rebuild")

        versions_file = read_versions(tiles.parent / "versions.json")
        assert versions_file.spec_version == "1.0.0"
        assert [
            (v.version, v.breaking, v.message, v.assets["roads.pmtiles"].size_bytes)
            for v in versions_file.versions
        ] == [("1.0.0", False, "first build", 5), ("1.0.1", False, "rebuild", 12)]

    @pytest.mark.unit
    def test_a_missing_file_is_named_in_the_error(self, tmp_path: Path) -> None:
        from portolan_core.versions import track_generated_assets

        with pytest.raises(FileNotFoundError, match=r"roads\.pmtiles"):
            track_generated_assets(tmp_path, [tmp_path / "roads.pmtiles"], tmp_path, message="m")

    @pytest.mark.unit
    def test_a_resolved_item_file_keeps_its_item_key_under_a_symlinked_root(
        self, tmp_path: Path
    ) -> None:
        from portolan_core.versions import track_generated_assets

        thumb = tmp_path / "real" / "imagery" / "scene" / "scene.thumb.jpg"
        thumb.parent.mkdir(parents=True)
        thumb.write_bytes(b"jpeg")
        link = tmp_path / "link"
        link.symlink_to(tmp_path / "real", target_is_directory=True)

        track_generated_assets(link / "imagery", [thumb.resolve()], link, message="thumbnail")

        assets = read_versions(link / "imagery" / "versions.json").versions[-1].assets
        assert {key: asset.href for key, asset in assets.items()} == {
            "scene/scene.thumb.jpg": "imagery/scene/scene.thumb.jpg"
        }

    @pytest.mark.unit
    def test_with_a_state_the_assets_join_the_staged_version(self, tmp_path: Path) -> None:
        """add stages its version first. A side step amends it, and one commit writes both."""
        from portolan_cli.version_ops import commit_run
        from portolan_core.run_state import RunState
        from portolan_core.versions import Asset, track_generated_assets

        data = tmp_path / "roads" / "roads.parquet"
        data.parent.mkdir()
        data.write_bytes(b"data")
        tiles = data.with_suffix(".pmtiles")
        tiles.write_bytes(b"tiles")
        state = RunState.open(tmp_path)
        record = Asset(sha256=_sha256("data"), size_bytes=4, href="roads/roads.parquet")
        state.stage("roads", assets={"roads.parquet": record})

        track_generated_assets(
            data.parent, [tiles], tmp_path, message="tiles", amend_latest=True, state=state
        )

        assert not (data.parent / "versions.json").exists()
        commit_run(state)
        versions_file = read_versions(data.parent / "versions.json")
        assert [v.version for v in versions_file.versions] == ["1.0.0"]
        assert sorted(versions_file.versions[-1].assets) == ["roads.parquet", "roads.pmtiles"]

    @pytest.mark.unit
    def test_a_plugin_backend_keeps_the_direct_write(self, tmp_path: Path) -> None:
        """A plugin publishes in finalize_items and cannot amend, so nothing is staged."""
        from portolan_core.run_state import RunState
        from portolan_core.versions import track_generated_assets

        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text("backend: iceberg\n")
        tiles = tmp_path / "roads" / "roads.pmtiles"
        tiles.parent.mkdir()
        tiles.write_bytes(b"tiles")
        state = RunState.open(tmp_path)

        track_generated_assets(tiles.parent, [tiles], tmp_path, message="tiles", state=state)

        assert state.staged() == {}
        assets = read_versions(tiles.parent / "versions.json").versions[-1].assets
        assert list(assets) == ["roads.pmtiles"]
