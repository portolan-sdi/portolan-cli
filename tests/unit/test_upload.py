"""Unit tests for upload module."""

from __future__ import annotations

import hashlib
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import obstore as obs
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from obstore.store import MemoryStore

from tests.conftest import aws_files_environ, cleared_environ

if TYPE_CHECKING:
    from collections.abc import Generator

    from obstore.store import S3Credential


# Test fixtures


@pytest.fixture
def temp_file(tmp_path: Path) -> Path:
    """Create a temporary file for testing."""
    file_path = tmp_path / "test_data.parquet"
    file_path.write_bytes(b"x" * 1024)  # 1KB file
    return file_path


@pytest.fixture
def temp_dir_with_files(tmp_path: Path) -> Path:
    """Create a temporary directory with multiple files for testing."""
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    # Create some parquet files
    (data_dir / "file1.parquet").write_bytes(b"x" * 1024)
    (data_dir / "file2.parquet").write_bytes(b"y" * 2048)
    (data_dir / "nested").mkdir()
    (data_dir / "nested" / "file3.parquet").write_bytes(b"z" * 512)

    # Create a non-parquet file
    (data_dir / "readme.txt").write_text("test readme")

    return data_dir


@pytest.fixture
def mock_aws_credentials(tmp_path: Path) -> Generator[Path, None, None]:
    """Create mock AWS credentials file."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    creds_file = aws_dir / "credentials"
    creds_file.write_text("""[default]
aws_access_key_id = AKIADEFAULTKEY
aws_secret_access_key = defaultsecret

[myprofile]
aws_access_key_id = AKIAPROFILEKEY
aws_secret_access_key = profilesecret

[temp-sts]
aws_access_key_id = ASIATEMPKEY
aws_secret_access_key = tempsecret
aws_session_token = temp-session-token-value
""")

    config_file = aws_dir / "config"
    config_file.write_text("""[default]
region = us-east-1

[profile myprofile]
region = eu-west-1
""")

    with patch.object(Path, "home", return_value=tmp_path), aws_files_environ(aws_dir):
        yield aws_dir


# URL Parsing Tests


class TestParseObjectStoreUrl:
    """Tests for parse_object_store_url function."""

    @pytest.mark.unit
    def test_s3_url_simple(self) -> None:
        """S3 URL with bucket only."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket")
        assert bucket_url == "s3://mybucket"
        assert prefix == ""

    @pytest.mark.unit
    def test_s3_url_with_prefix(self) -> None:
        """S3 URL with bucket and prefix."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket/data/output")
        assert bucket_url == "s3://mybucket"
        assert prefix == "data/output"

    @pytest.mark.unit
    def test_gs_url_simple(self) -> None:
        """GCS URL with bucket only."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("gs://mybucket")
        assert bucket_url == "gs://mybucket"
        assert prefix == ""

    @pytest.mark.unit
    def test_gs_url_with_prefix(self) -> None:
        """GCS URL with bucket and prefix."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("gs://mybucket/path/to/data")
        assert bucket_url == "gs://mybucket"
        assert prefix == "path/to/data"

    @pytest.mark.unit
    def test_az_url_with_container(self) -> None:
        """Azure URL with account and container."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("az://myaccount/mycontainer")
        assert bucket_url == "az://myaccount/mycontainer"
        assert prefix == ""

    @pytest.mark.unit
    def test_az_url_with_path(self) -> None:
        """Azure URL with account, container, and path."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("az://myaccount/mycontainer/data/path")
        assert bucket_url == "az://myaccount/mycontainer"
        assert prefix == "data/path"

    @pytest.mark.unit
    def test_az_url_missing_container_raises(self) -> None:
        """Azure URL with only account (no container) should raise ValueError."""
        from portolan_cli.sync.upload import parse_object_store_url

        with pytest.raises(ValueError, match="Invalid Azure URL"):
            parse_object_store_url("az://myaccount")

    @pytest.mark.unit
    def test_unsupported_scheme_raises(self) -> None:
        """Unsupported URL scheme should raise ValueError."""
        from portolan_cli.sync.upload import parse_object_store_url

        with pytest.raises(ValueError, match="Unsupported URL scheme"):
            parse_object_store_url("ftp://server/path")

    # HTTP/HTTPS URL Handling Tests

    @pytest.mark.unit
    def test_http_url_returned_unchanged(self) -> None:
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("http://example.com/data/file.parquet")
        assert bucket_url == "http://example.com/data/file.parquet"
        assert prefix == ""

    @pytest.mark.unit
    def test_https_url_returned_unchanged(self) -> None:
        """HTTPS URLs are returned unchanged with empty prefix."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("https://example.com/path/to/data/")
        assert bucket_url == "https://example.com/path/to/data/"
        assert prefix == ""

    @pytest.mark.unit
    def test_http_url_no_trailing_slash_normalization(self) -> None:
        from portolan_cli.sync.upload import parse_object_store_url

        # Trailing slash preserved (not normalized)
        bucket_url, prefix = parse_object_store_url("https://api.example.com/v1/")
        assert bucket_url == "https://api.example.com/v1/"  # Preserved as-is
        assert prefix == ""

    # Trailing Slash Normalization Tests

    @pytest.mark.unit
    def test_s3_url_trailing_slash_normalized(self) -> None:
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket/prefix/")
        assert bucket_url == "s3://mybucket"
        assert prefix == "prefix"  # NOT "prefix/"

    @pytest.mark.unit
    def test_s3_url_multiple_trailing_slashes_normalized(self) -> None:
        """S3 URL with multiple trailing slashes should have all stripped."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket/prefix///")
        assert bucket_url == "s3://mybucket"
        assert prefix == "prefix"  # NOT "prefix///"

    @pytest.mark.unit
    def test_gs_url_trailing_slash_normalized(self) -> None:
        """GCS URL with trailing slash should have it stripped from prefix."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("gs://mybucket/path/to/data/")
        assert bucket_url == "gs://mybucket"
        assert prefix == "path/to/data"  # NOT "path/to/data/"

    @pytest.mark.unit
    def test_az_url_trailing_slash_normalized(self) -> None:
        """Azure URL with trailing slash should have it stripped from prefix."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("az://myaccount/mycontainer/data/")
        assert bucket_url == "az://myaccount/mycontainer"
        assert prefix == "data"  # NOT "data/"

    @pytest.mark.unit
    def test_s3_bucket_only_with_trailing_slash(self) -> None:
        """S3 URL with bucket and trailing slash but no prefix.

        s3://bucket/ should result in empty prefix, not "/".
        """
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket/")
        assert bucket_url == "s3://mybucket"
        assert prefix == ""  # NOT "/"

    @pytest.mark.unit
    def test_s3_internal_double_slashes_preserved(self) -> None:
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("s3://mybucket/a//b/")
        assert bucket_url == "s3://mybucket"
        assert prefix == "a//b"  # Internal // preserved, trailing / stripped

    @pytest.mark.unit
    def test_gs_internal_double_slashes_preserved(self) -> None:
        """GCS internal double slashes preserved."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("gs://mybucket/path//to//data/")
        assert bucket_url == "gs://mybucket"
        assert prefix == "path//to//data"

    @pytest.mark.unit
    def test_az_internal_double_slashes_preserved(self) -> None:
        """Azure internal double slashes preserved."""
        from portolan_cli.sync.upload import parse_object_store_url

        bucket_url, prefix = parse_object_store_url("az://account/container/a//b/")
        assert bucket_url == "az://account/container"
        assert prefix == "a//b"

    # Hypothesis Property-Based Tests

    @pytest.mark.unit
    @given(
        scheme=st.sampled_from(["s3", "gs", "az"]),
        bucket=st.text(
            alphabet=st.characters(
                whitelist_categories=("Ll", "Lu", "Nd"), whitelist_characters="-"
            ),
            min_size=3,
            max_size=20,
        ).filter(lambda s: s and not s.startswith("-") and not s.endswith("-")),
        path_segments=st.lists(
            st.text(
                alphabet=st.characters(
                    whitelist_categories=("Ll", "Lu", "Nd"), whitelist_characters="-_"
                ),
                min_size=1,
                max_size=10,
            ).filter(lambda s: s and s[0].isalnum()),
            min_size=0,
            max_size=3,
        ),
        num_trailing_slashes=st.integers(min_value=0, max_value=5),
    )
    @settings(max_examples=100)
    def test_prefix_never_ends_with_slash(
        self,
        scheme: str,
        bucket: str,
        path_segments: list[str],
        num_trailing_slashes: int,
    ) -> None:
        """Property: prefix should NEVER end with a slash."""
        from portolan_cli.sync.upload import parse_object_store_url

        # Build URL with optional trailing slashes
        # Azure requires account/container structure, so add a container for Azure
        path = "/".join(path_segments) if path_segments else ""
        trailing = "/" * num_trailing_slashes

        if scheme == "az":
            # Azure: az://account/container/path - use bucket as account, add container
            container = "container"
            if path:
                url = f"{scheme}://{bucket}/{container}/{path}{trailing}"
            else:
                url = f"{scheme}://{bucket}/{container}{trailing}"
        else:
            # S3/GCS: scheme://bucket/path
            url = (
                f"{scheme}://{bucket}/{path}{trailing}"
                if path
                else f"{scheme}://{bucket}{trailing}"
            )

        _bucket_url, prefix = parse_object_store_url(url)

        # The invariant: prefix never ends with slash
        assert not prefix.endswith("/"), f"Prefix {prefix!r} should not end with '/'"
        # Also: prefix should not contain double slashes (from trailing slash normalization)
        # Note: Internal double slashes in user-provided paths are preserved
        assert "//" not in prefix, f"Prefix {prefix!r} should not contain '//'"

    @pytest.mark.unit
    @given(
        scheme=st.sampled_from(["s3", "gs", "az"]),
        bucket=st.text(
            alphabet=st.characters(
                whitelist_categories=("Ll", "Lu", "Nd"), whitelist_characters="-"
            ),
            min_size=3,
            max_size=10,
        ).filter(lambda s: s and not s.startswith("-") and not s.endswith("-")),
        prefix_path=st.text(
            alphabet=st.characters(
                whitelist_categories=("Ll", "Lu", "Nd"), whitelist_characters="-_/"
            ),
            min_size=1,
            max_size=30,
        ).filter(lambda s: s and s[0].isalnum() and "//" not in s),
    )
    @settings(max_examples=50)
    def test_path_construction_no_double_slashes(
        self,
        scheme: str,
        bucket: str,
        prefix_path: str,
    ) -> None:
        from portolan_cli.sync.upload import parse_object_store_url

        # Build URL - Azure requires account/container structure
        if scheme == "az":
            container = "container"
            url = f"{scheme}://{bucket}/{container}/{prefix_path}/"
        else:
            url = f"{scheme}://{bucket}/{prefix_path}/"  # With trailing slash

        _, prefix = parse_object_store_url(url)

        # Simulate the path construction from push.py
        collection = "my-collection"
        constructed_path = f"{prefix}/{collection}/versions.json".lstrip("/")

        # No double slashes should exist
        assert "//" not in constructed_path, (
            f"Path {constructed_path!r} contains '//' "
            f"(from prefix={prefix!r}, collection={collection!r})"
        )


# Credential Checking Tests


class TestCheckCredentials:
    """Tests for check_credentials function."""

    @pytest.mark.unit
    def test_s3_with_env_vars(self) -> None:
        """S3 credentials should be found from environment variables."""
        from portolan_cli.sync.upload import check_credentials

        with patch.dict(
            os.environ,
            {"AWS_ACCESS_KEY_ID": "AKIATEST", "AWS_SECRET_ACCESS_KEY": "testsecret"},
        ):
            valid, hint = check_credentials("s3://mybucket/path")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_s3_missing_credentials_gives_hint(self) -> None:
        """Missing S3 credentials should return helpful hints."""
        from portolan_cli.sync.upload import check_credentials

        with (
            cleared_environ(),
            patch("portolan_cli.sync.upload._load_aws_credentials_from_profile") as mock_load,
        ):
            mock_load.return_value = (None, None, None, None)
            valid, hint = check_credentials("s3://mybucket/path")

        assert valid is False
        assert "AWS_ACCESS_KEY_ID" in hint
        assert "aws configure" in hint.lower() or "configure" in hint.lower()

    @pytest.mark.unit
    def test_s3_with_profile(self, mock_aws_credentials: Path) -> None:
        """S3 credentials should be loaded from AWS profile."""
        from portolan_cli.sync.upload import check_credentials

        # Fixture patches Path.home() - assert it exists to mark as used
        assert mock_aws_credentials.exists()
        with cleared_environ():
            valid, hint = check_credentials("s3://mybucket/path", profile="myprofile")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_s3_with_missing_profile(self, mock_aws_credentials: Path) -> None:
        """Missing AWS profile should return error with hints."""
        from portolan_cli.sync.upload import check_credentials

        # Fixture patches Path.home() - assert it exists to mark as used
        assert mock_aws_credentials.exists()
        with cleared_environ():
            valid, hint = check_credentials("s3://mybucket/path", profile="nonexistent")
            assert valid is False
            assert "nonexistent" in hint

    @pytest.mark.unit
    def test_gcs_with_credentials_file(self, tmp_path: Path) -> None:
        """GCS credentials should be found from GOOGLE_APPLICATION_CREDENTIALS."""
        from portolan_cli.sync.upload import check_credentials

        creds_file = tmp_path / "service_account.json"
        creds_file.write_text("{}")  # Minimal valid JSON

        with patch.dict(os.environ, {"GOOGLE_APPLICATION_CREDENTIALS": str(creds_file)}):
            valid, hint = check_credentials("gs://mybucket/path")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_gcs_missing_credentials(self) -> None:
        """Missing GCS credentials should return helpful hints."""
        from pathlib import Path

        from portolan_cli.sync.upload import check_credentials

        # Mock ADC file check - don't clear env vars completely as it breaks
        # Path.home() on Windows (needs HOME or USERPROFILE)
        with (
            patch.dict(
                os.environ,
                {
                    "GOOGLE_APPLICATION_CREDENTIALS": "",
                    "GOOGLE_SERVICE_ACCOUNT": "",
                    "GOOGLE_SERVICE_ACCOUNT_PATH": "",
                    "GOOGLE_SERVICE_ACCOUNT_KEY": "",
                },
            ),
            patch.object(Path, "exists", return_value=False),
        ):
            valid, hint = check_credentials("gs://mybucket/path")
            assert valid is False
            assert "GOOGLE_APPLICATION_CREDENTIALS" in hint

    @pytest.mark.unit
    def test_gcs_with_service_account_key_env(self) -> None:
        """GCS credentials should be found from inline GOOGLE_SERVICE_ACCOUNT_KEY."""
        from portolan_cli.sync.upload import check_credentials

        with patch.dict(os.environ, {"GOOGLE_SERVICE_ACCOUNT_KEY": '{"type": "service_account"}'}):
            valid, hint = check_credentials("gs://mybucket/path")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_gcs_with_adc_file(self, tmp_path: Path) -> None:
        """GCS credentials should be found from ADC file in default location."""
        from portolan_cli.sync.upload import check_credentials

        # Mock Path.home() to use tmp_path and create ADC file
        adc_dir = tmp_path / ".config" / "gcloud"
        adc_dir.mkdir(parents=True)
        adc_file = adc_dir / "application_default_credentials.json"
        adc_file.write_text('{"type": "authorized_user"}')

        with (
            cleared_environ(),
            patch("pathlib.Path.home", return_value=tmp_path),
        ):
            valid, hint = check_credentials("gs://mybucket/path")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_azure_with_access_key_alias(self) -> None:
        """Azure credentials should be found from AZURE_STORAGE_ACCESS_KEY alias."""
        from portolan_cli.sync.upload import check_credentials

        with patch.dict(os.environ, {"AZURE_STORAGE_ACCESS_KEY": "testkey"}):
            valid, hint = check_credentials("az://myaccount/container")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_azure_with_account_key(self) -> None:
        """Azure credentials should be found from account key env var."""
        from portolan_cli.sync.upload import check_credentials

        with patch.dict(os.environ, {"AZURE_STORAGE_ACCOUNT_KEY": "testkey"}):
            valid, hint = check_credentials("az://myaccount/container")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_azure_with_sas_token(self) -> None:
        """Azure credentials should be found from SAS token env var."""
        from portolan_cli.sync.upload import check_credentials

        with patch.dict(os.environ, {"AZURE_STORAGE_SAS_TOKEN": "sastoken"}):
            valid, hint = check_credentials("az://myaccount/container")
            assert valid is True
            assert hint == ""

    @pytest.mark.unit
    def test_azure_missing_credentials(self) -> None:
        """Missing Azure credentials should return helpful hints."""
        from portolan_cli.sync.upload import check_credentials

        with cleared_environ():
            valid, hint = check_credentials("az://myaccount/container")
            assert valid is False
            assert "AZURE_STORAGE_ACCOUNT_KEY" in hint

    @pytest.mark.unit
    def test_http_url_always_valid(self) -> None:
        """HTTP URLs should always return valid (no auth needed)."""
        from portolan_cli.sync.upload import check_credentials

        valid, hint = check_credentials("https://example.com/data.parquet")
        assert valid is True
        assert hint == ""


# Upload Result Tests


class TestUploadResult:
    """Tests for UploadResult dataclass."""

    @pytest.mark.unit
    def test_upload_result_success(self) -> None:
        """UploadResult should capture successful upload stats."""
        from portolan_cli.sync.upload import UploadResult

        result = UploadResult(
            success=True,
            files_uploaded=5,
            files_failed=0,
            total_bytes=10240,
            errors=[],
        )

        assert result.success is True
        assert result.files_uploaded == 5
        assert result.files_failed == 0
        assert result.total_bytes == 10240
        assert result.errors == []

    @pytest.mark.unit
    def test_upload_result_partial_failure(self) -> None:
        """UploadResult should capture partial failures."""
        from portolan_cli.sync.upload import UploadResult

        fake_error = Exception("Upload failed")
        result = UploadResult(
            success=False,
            files_uploaded=3,
            files_failed=2,
            total_bytes=5120,
            errors=[(Path("file1.txt"), fake_error), (Path("file2.txt"), fake_error)],
        )

        assert result.success is False
        assert result.files_uploaded == 3
        assert result.files_failed == 2
        assert len(result.errors) == 2


# Single File Upload Tests


class TestUploadFile:
    """Tests for upload_file function."""

    @pytest.mark.unit
    def test_upload_file_success(self, temp_file: Path) -> None:
        """Single file upload should succeed and return result."""
        from portolan_cli.sync.upload import upload_file

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                result = upload_file(
                    source=temp_file,
                    destination="s3://mybucket/data.parquet",
                )

            assert result.success is True
            assert result.files_uploaded == 1
            assert result.files_failed == 0
            mock_obs.put.assert_called_once()

    @pytest.mark.unit
    def test_upload_file_dry_run(self, temp_file: Path) -> None:
        """Dry-run should not perform actual upload."""
        from portolan_cli.sync.upload import upload_file

        with patch("portolan_cli.sync.upload.obs") as mock_obs:
            result = upload_file(
                source=temp_file,
                destination="s3://mybucket/data.parquet",
                dry_run=True,
            )

        assert result.success is True
        assert result.files_uploaded == 0  # No actual upload in dry-run
        mock_obs.put.assert_not_called()

    @pytest.mark.unit
    def test_upload_file_nonexistent_raises(self, tmp_path: Path) -> None:
        """Uploading nonexistent file should raise FileNotFoundError."""
        from portolan_cli.sync.upload import upload_file

        with pytest.raises(FileNotFoundError):
            upload_file(
                source=tmp_path / "nonexistent.parquet",
                destination="s3://mybucket/data.parquet",
            )

    @pytest.mark.unit
    def test_upload_file_with_custom_endpoint(self, temp_file: Path) -> None:
        """Custom S3 endpoint (MinIO) should be passed to store."""
        from portolan_cli.sync.upload import upload_file

        with (
            patch("portolan_cli.sync.upload.obs"),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                upload_file(
                    source=temp_file,
                    destination="s3://mybucket/data.parquet",
                    s3_endpoint="minio.example.com:9000",
                    s3_region="us-east-1",
                )

            # Verify endpoint was passed to S3Store
            call_kwargs = mock_s3_store.call_args[1]
            assert call_kwargs["endpoint"] == "https://minio.example.com:9000"

    @pytest.mark.unit
    def test_upload_file_strips_existing_scheme_from_endpoint(self, temp_file: Path) -> None:
        """S3 endpoint with existing scheme should not double-prepend protocol."""
        from portolan_cli.sync.upload import upload_file

        with (
            patch("portolan_cli.sync.upload.obs"),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                # Pass endpoint with scheme already included
                upload_file(
                    source=temp_file,
                    destination="s3://mybucket/data.parquet",
                    s3_endpoint="https://minio.example.com:9000",
                    s3_region="us-east-1",
                )

            # Verify the endpoint doesn't have double protocol (https://https://)
            call_kwargs = mock_s3_store.call_args[1]
            endpoint = call_kwargs["endpoint"]
            assert endpoint == "https://minio.example.com:9000"
            assert "https://https://" not in endpoint

    @pytest.mark.unit
    def test_upload_file_preserves_target_key(self, temp_file: Path) -> None:
        """Upload should use exact destination key when not ending with /."""
        from portolan_cli.sync.upload import upload_file

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                upload_file(
                    source=temp_file,
                    destination="s3://mybucket/custom/key.parquet",
                )

            # Verify the target key in obs.put call
            call_args = mock_obs.put.call_args
            target_key = call_args[0][1]  # Second positional arg
            assert target_key == "custom/key.parquet"

    @pytest.mark.unit
    def test_upload_file_appends_filename_to_dir(self, temp_file: Path) -> None:
        """Upload to directory (ending with /) should append filename."""
        from portolan_cli.sync.upload import upload_file

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                upload_file(
                    source=temp_file,
                    destination="s3://mybucket/data/",
                )

            call_args = mock_obs.put.call_args
            target_key = call_args[0][1]
            assert target_key.endswith(temp_file.name)


# Directory Upload Tests


class TestUploadDirectory:
    """Tests for upload_directory function."""

    @pytest.mark.unit
    def test_upload_directory_all_files(self, temp_dir_with_files: Path) -> None:
        """Directory upload should upload all files."""
        from portolan_cli.sync.upload import upload_directory

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                result = upload_directory(
                    source=temp_dir_with_files,
                    destination="s3://mybucket/data/",
                )

            assert result.success is True
            assert result.files_uploaded == 4  # 3 parquet + 1 txt
            assert mock_obs.put.call_count == 4

    @pytest.mark.unit
    def test_upload_directory_with_pattern(self, temp_dir_with_files: Path) -> None:
        """Directory upload with pattern should filter files."""
        from portolan_cli.sync.upload import upload_directory

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                result = upload_directory(
                    source=temp_dir_with_files,
                    destination="s3://mybucket/data/",
                    pattern="*.parquet",
                )

            assert result.success is True
            assert result.files_uploaded == 3  # Only parquet files
            assert mock_obs.put.call_count == 3

    @pytest.mark.unit
    def test_upload_directory_dry_run(self, temp_dir_with_files: Path) -> None:
        """Dry-run should not perform actual uploads."""
        from portolan_cli.sync.upload import upload_directory

        with patch("portolan_cli.sync.upload.obs") as mock_obs:
            result = upload_directory(
                source=temp_dir_with_files,
                destination="s3://mybucket/data/",
                dry_run=True,
            )

        assert result.success is True
        assert result.files_uploaded == 0
        mock_obs.put.assert_not_called()

    @pytest.mark.unit
    def test_upload_directory_empty(self, tmp_path: Path) -> None:
        """Empty directory should return appropriate result."""
        from portolan_cli.sync.upload import upload_directory

        empty_dir = tmp_path / "empty"
        empty_dir.mkdir()

        result = upload_directory(
            source=empty_dir,
            destination="s3://mybucket/data/",
        )

        assert result.success is True
        assert result.files_uploaded == 0
        assert result.files_failed == 0

    @pytest.mark.unit
    def test_upload_directory_fail_fast_true(self, temp_dir_with_files: Path) -> None:
        """fail_fast=True should stop on first error and report failure."""
        from portolan_cli.sync.upload import upload_directory

        def mock_put_fails_first(*args: object, **kwargs: object) -> None:
            # Always fail to ensure we catch the fail_fast behavior
            # Mark args/kwargs as used (vulture) - they're passed by obstore.put()
            _ = (args, kwargs)
            raise OSError("Upload failed")

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store
            mock_obs.put.side_effect = mock_put_fails_first

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                result = upload_directory(
                    source=temp_dir_with_files,
                    destination="s3://mybucket/data/",
                    fail_fast=True,
                    max_files=1,  # Single worker to test sequential fail_fast
                )

            assert result.success is False
            assert result.files_failed >= 1
            # With max_files=1 and fail_fast=True, should stop before processing all files
            # The fixture creates 4 files, so we verify we stopped early
            total_files = 4
            assert mock_obs.put.call_count < total_files

    @pytest.mark.unit
    def test_upload_directory_fail_fast_false(self, temp_dir_with_files: Path) -> None:
        """fail_fast=False should continue and collect all errors."""
        from portolan_cli.sync.upload import upload_directory

        def mock_put_fails_all(*args: object, **kwargs: object) -> None:
            # Mark args/kwargs as used (vulture) - they're passed by obstore.put()
            _ = (args, kwargs)
            raise OSError("Upload failed")

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store
            mock_obs.put.side_effect = mock_put_fails_all

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                result = upload_directory(
                    source=temp_dir_with_files,
                    destination="s3://mybucket/data/",
                    fail_fast=False,
                )

            assert result.success is False
            assert result.files_failed == 4  # All files failed
            assert len(result.errors) == 4

    @pytest.mark.unit
    def test_upload_directory_preserves_structure(self, temp_dir_with_files: Path) -> None:
        """Directory upload should preserve relative path structure."""
        from portolan_cli.sync.upload import upload_directory

        target_keys: list[str] = []

        def capture_target_key(store: object, key: str, source: object, **kwargs: object) -> None:
            target_keys.append(key)

        with (
            patch("portolan_cli.sync.upload.obs") as mock_obs,
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            mock_store = MagicMock()
            mock_s3_store.return_value = mock_store
            mock_obs.put.side_effect = capture_target_key

            with patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ):
                upload_directory(
                    source=temp_dir_with_files,
                    destination="s3://mybucket/output/",
                )

        # Check that nested structure is preserved
        nested_keys = [k for k in target_keys if "nested" in k]
        assert len(nested_keys) == 1
        assert "nested/file3.parquet" in nested_keys[0]


# AWS Profile Loading Tests


class TestLoadAwsCredentials:
    """Tests for AWS credentials loading from profile."""

    @pytest.mark.unit
    def test_load_default_profile(self, mock_aws_credentials: Path) -> None:
        """Should load credentials from default profile."""
        from portolan_cli.sync.upload import _load_aws_credentials_from_profile

        # Fixture patches Path.home() - assert it exists to mark as used
        assert mock_aws_credentials.exists()
        access_key, secret_key, session_token, region = _load_aws_credentials_from_profile(
            "default"
        )

        assert access_key == "AKIADEFAULTKEY"
        assert secret_key == "defaultsecret"
        assert session_token is None
        assert region == "us-east-1"

    @pytest.mark.unit
    def test_load_named_profile(self, mock_aws_credentials: Path) -> None:
        """Should load credentials from named profile."""
        from portolan_cli.sync.upload import _load_aws_credentials_from_profile

        # Fixture patches Path.home() - assert it exists to mark as used
        assert mock_aws_credentials.exists()
        access_key, secret_key, session_token, region = _load_aws_credentials_from_profile(
            "myprofile"
        )

        assert access_key == "AKIAPROFILEKEY"
        assert secret_key == "profilesecret"
        assert session_token is None
        assert region == "eu-west-1"

    @pytest.mark.unit
    def test_load_temporary_credentials_with_session_token(
        self, mock_aws_credentials: Path
    ) -> None:
        """Should load the session token for temporary (STS) credentials."""
        from portolan_cli.sync.upload import _load_aws_credentials_from_profile

        assert mock_aws_credentials.exists()
        access_key, secret_key, session_token, _region = _load_aws_credentials_from_profile(
            "temp-sts"
        )

        assert access_key == "ASIATEMPKEY"
        assert secret_key == "tempsecret"
        assert session_token == "temp-session-token-value"

    @pytest.mark.unit
    def test_load_missing_profile(self, mock_aws_credentials: Path) -> None:
        """Missing profile should return None values."""
        from portolan_cli.sync.upload import _load_aws_credentials_from_profile

        # Fixture patches Path.home() - assert it exists to mark as used
        assert mock_aws_credentials.exists()
        access_key, secret_key, session_token, region = _load_aws_credentials_from_profile(
            "nonexistent"
        )

        assert access_key is None
        assert secret_key is None
        assert session_token is None
        assert region is None


class TestSetupStoreSessionToken:
    """Tests that temporary (STS) session tokens are forwarded to the S3 store."""

    @pytest.mark.unit
    def test_session_token_forwarded_to_s3store(self, mock_aws_credentials: Path) -> None:
        """A profile with aws_session_token must pass it through to S3Store."""
        from portolan_cli.sync.upload import _setup_store_and_kwargs

        assert mock_aws_credentials.exists()
        with patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _setup_store_and_kwargs(
                "s3://us-west-2.opendata.source.coop",
                profile="temp-sts",
                chunk_concurrency=4,
            )

        _args, kwargs = mock_s3_store.call_args
        assert kwargs["access_key_id"] == "ASIATEMPKEY"
        assert kwargs["secret_access_key"] == "tempsecret"
        assert kwargs["aws_session_token"] == "temp-session-token-value"

    @pytest.mark.unit
    def test_no_session_token_for_long_term_credentials(self, mock_aws_credentials: Path) -> None:
        """Long-term credentials (no token) must not set aws_session_token."""
        from portolan_cli.sync.upload import _setup_store_and_kwargs

        assert mock_aws_credentials.exists()
        with patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _setup_store_and_kwargs(
                "s3://us-west-2.opendata.source.coop",
                profile="myprofile",
                chunk_concurrency=4,
            )

        _args, kwargs = mock_s3_store.call_args
        assert "aws_session_token" not in kwargs

    @pytest.mark.unit
    def test_session_token_from_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """AWS_SESSION_TOKEN env var is forwarded when no profile is given."""
        from portolan_cli.sync.upload import _setup_store_and_kwargs

        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ASIAENVKEY")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
        monkeypatch.setenv("AWS_SESSION_TOKEN", "env-session-token")
        with patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _setup_store_and_kwargs(
                "s3://us-west-2.opendata.source.coop",
                profile=None,
                chunk_concurrency=4,
            )

        _args, kwargs = mock_s3_store.call_args
        assert kwargs["aws_session_token"] == "env-session-token"


# Region Inference Tests


class TestRegionInference:
    """Tests for AWS region inference from bucket name."""

    @pytest.mark.unit
    def test_infer_us_west_2(self) -> None:
        """Should infer us-west-2 from bucket name."""
        from portolan_cli.sync.upload import _try_infer_region_from_bucket

        region = _try_infer_region_from_bucket("us-west-2.opendata.source.coop")
        assert region == "us-west-2"

    @pytest.mark.unit
    def test_infer_eu_central_1(self) -> None:
        """Should infer eu-central-1 from bucket name."""
        from portolan_cli.sync.upload import _try_infer_region_from_bucket

        region = _try_infer_region_from_bucket("eu-central-1.example.com")
        assert region == "eu-central-1"

    @pytest.mark.unit
    def test_infer_ap_northeast_1(self) -> None:
        """Should infer ap-northeast-1 from bucket name."""
        from portolan_cli.sync.upload import _try_infer_region_from_bucket

        region = _try_infer_region_from_bucket("ap-northeast-1.data.example.com")
        assert region == "ap-northeast-1"

    @pytest.mark.unit
    def test_no_region_in_bucket(self) -> None:
        """Should return None for bucket without region pattern."""
        from portolan_cli.sync.upload import _try_infer_region_from_bucket

        region = _try_infer_region_from_bucket("mybucket")
        assert region is None

    @pytest.mark.unit
    def test_partial_region_pattern(self) -> None:
        """Should return None for partial region pattern."""
        from portolan_cli.sync.upload import _try_infer_region_from_bucket

        region = _try_infer_region_from_bucket("us-west.example.com")
        assert region is None


# Target Key Building Tests


class TestBuildTargetKey:
    """Tests for target key building."""

    @pytest.mark.unit
    def test_build_key_with_prefix(self, tmp_path: Path) -> None:
        """Should build target key with prefix."""
        from portolan_cli.sync.upload import _build_target_key

        source_dir = tmp_path / "data"
        source_dir.mkdir()
        file_path = source_dir / "file.parquet"
        file_path.touch()

        key = _build_target_key(file_path, source_dir, "output/dataset")
        assert key == "output/dataset/file.parquet"

    @pytest.mark.unit
    def test_build_key_nested_file(self, tmp_path: Path) -> None:
        """Should preserve nested directory structure in key."""
        from portolan_cli.sync.upload import _build_target_key

        source_dir = tmp_path / "data"
        nested_dir = source_dir / "subdir"
        nested_dir.mkdir(parents=True)
        file_path = nested_dir / "file.parquet"
        file_path.touch()

        key = _build_target_key(file_path, source_dir, "output")
        assert key == "output/subdir/file.parquet"

    @pytest.mark.unit
    def test_build_key_no_prefix(self, tmp_path: Path) -> None:
        """Should work without prefix."""
        from portolan_cli.sync.upload import _build_target_key

        source_dir = tmp_path / "data"
        source_dir.mkdir()
        file_path = source_dir / "file.parquet"
        file_path.touch()

        key = _build_target_key(file_path, source_dir, "")
        assert key == "file.parquet"

    @pytest.mark.unit
    def test_build_key_strips_trailing_slash(self, tmp_path: Path) -> None:
        """Should strip trailing slash from prefix."""
        from portolan_cli.sync.upload import _build_target_key

        source_dir = tmp_path / "data"
        source_dir.mkdir()
        file_path = source_dir / "file.parquet"
        file_path.touch()

        key = _build_target_key(file_path, source_dir, "output/")
        assert key == "output/file.parquet"
        assert "//" not in key


# Integration with output.py Tests


class TestOutputIntegration:
    """Tests for the notices that an upload sends."""

    @pytest.mark.unit
    def test_upload_file_sends_notices(
        self, temp_file: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Upload reports each step through the report callback and prints nothing."""
        from portolan_cli.sync.upload import upload_file

        notices: list[tuple[str, str]] = []
        with (
            patch("portolan_cli.sync.upload.obs"),
            patch("portolan_cli.sync.upload.S3Store"),
            patch.dict(
                os.environ,
                {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"},
            ),
        ):
            result = upload_file(
                source=temp_file,
                destination="s3://mybucket/data.parquet",
                report=lambda level, message: notices.append((level, message)),
            )

        assert result.success is True
        assert capsys.readouterr() == ("", "")
        assert notices[0] == ("info", "Uploading test_data.parquet (0.00 MB) -> data.parquet")
        assert notices[1][0] == "success"
        assert notices[1][1].startswith("Upload complete (")


# Profile endpoint_url Tests


@pytest.fixture
def mock_profile_endpoint(tmp_path: Path) -> Generator[Path, None, None]:
    """Create an ~/.aws/config whose profiles set endpoint_url."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    (aws_dir / "config").write_text(
        """[profile proxy]
endpoint_url = https://data.source.coop
region = us-west-2

[profile plaintext]
endpoint_url = http://minio.example.com:9000

[profile bare]
region = eu-west-1
"""
    )

    (aws_dir / "credentials").write_text(
        """[plaintext]
aws_access_key_id = AKIAPLAINKEY
aws_secret_access_key = plainsecret
"""
    )

    with patch.object(Path, "home", return_value=tmp_path), aws_files_environ(aws_dir):
        yield aws_dir


class TestReadProfileEndpointUrl:
    """Tests for reading endpoint_url from ~/.aws/config."""

    @pytest.mark.unit
    def test_reads_named_profile(self, mock_profile_endpoint: Path) -> None:
        """Should return the endpoint a profile sets."""
        from portolan_cli.sync.upload import _read_profile_endpoint_url

        assert mock_profile_endpoint.exists()
        assert _read_profile_endpoint_url("proxy") == "https://data.source.coop"

    @pytest.mark.unit
    def test_profile_without_endpoint(self, mock_profile_endpoint: Path) -> None:
        """A profile that sets no endpoint should return None."""
        from portolan_cli.sync.upload import _read_profile_endpoint_url

        assert _read_profile_endpoint_url("bare") is None

    @pytest.mark.unit
    def test_no_home_directory_returns_none(self) -> None:
        """An unknown home directory should not raise."""
        from portolan_cli.sync.upload import _read_profile_endpoint_url

        with patch.object(Path, "home", side_effect=RuntimeError("no home")):
            assert _read_profile_endpoint_url("proxy") is None


@pytest.fixture
def default_profile_endpoint(tmp_path: Path) -> Generator[Path, None, None]:
    """Create an AWS config whose default profile sets an endpoint and a region."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    (aws_dir / "config").write_text(
        """[default]
endpoint_url = https://data.source.coop
region = us-west-2
"""
    )

    with patch.object(Path, "home", return_value=tmp_path), aws_files_environ(aws_dir):
        yield aws_dir


class TestProfileEndpointRegion:
    """Tests that the profile endpoint keeps the profile signing region."""

    @pytest.mark.unit
    def test_environment_keys_keep_the_profile_region(self, default_profile_endpoint: Path) -> None:
        """Environment keys must not drop the region beside the endpoint."""
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(
                AWS_ACCESS_KEY_ID="AKIAENVKEY",
                AWS_SECRET_ACCESS_KEY="envsecret",
                AWS_CONFIG_FILE=str(default_profile_endpoint / "config"),
            ),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", None, None, None, None)

        kwargs = mock_s3_store.call_args.kwargs
        assert kwargs["endpoint"] == "https://data.source.coop"
        assert kwargs["region"] == "us-west-2"

    @pytest.mark.unit
    def test_profile_endpoint_names_its_source(self, default_profile_endpoint: Path) -> None:
        """The upload must name the profile that supplies the endpoint."""
        from portolan_cli.sync.upload import _create_s3_store

        notices: list[tuple[str, str]] = []
        with (
            cleared_environ(),
            patch("portolan_cli.sync.upload.S3Store"),
        ):
            _create_s3_store(
                "s3://mybucket",
                None,
                None,
                None,
                None,
                report=lambda level, message: notices.append((level, message)),
            )

        assert notices == [
            ("detail", "Endpoint https://data.source.coop from AWS profile 'default'")
        ]

    @pytest.mark.unit
    def test_explicit_region_wins(self, default_profile_endpoint: Path) -> None:
        """An explicit region must win over the profile region."""
        from portolan_cli.sync.upload import _create_s3_store

        with cleared_environ(), patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _create_s3_store("s3://mybucket", None, None, "eu-central-1", None)

        assert mock_s3_store.call_args.kwargs["region"] == "eu-central-1"


@pytest.fixture
def ambient_profile(tmp_path: Path) -> Generator[Path, None, None]:
    """Create an AWS config with a default profile and a named profile."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    (aws_dir / "config").write_text(
        """[default]
endpoint_url = https://default.example.com
region = us-east-2

[profile work]
endpoint_url = https://work.example.com
region = eu-west-1
"""
    )

    with patch.object(Path, "home", return_value=tmp_path), aws_files_environ(aws_dir):
        yield aws_dir


class TestAmbientProfile:
    """Tests that AWS_PROFILE picks the profile settings."""

    @pytest.mark.unit
    def test_aws_profile_supplies_endpoint_and_region(self, ambient_profile: Path) -> None:
        """AWS_PROFILE must pick the endpoint and the region of that profile."""
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(AWS_PROFILE="work", AWS_CONFIG_FILE=str(ambient_profile / "config")),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", None, None, None, None)

        kwargs = mock_s3_store.call_args.kwargs
        assert kwargs["endpoint"] == "https://work.example.com"
        assert kwargs["region"] == "eu-west-1"

    @pytest.mark.unit
    def test_explicit_profile_beats_aws_profile(self, ambient_profile: Path) -> None:
        """An explicit profile must win over AWS_PROFILE."""
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(AWS_PROFILE="work", AWS_CONFIG_FILE=str(ambient_profile / "config")),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", "default", None, None, None)

        kwargs = mock_s3_store.call_args.kwargs
        assert kwargs["endpoint"] == "https://default.example.com"
        assert kwargs["region"] == "us-east-2"


class TestProfileEndpointStore:
    """Tests that a profile endpoint_url reaches the S3 store."""

    @pytest.mark.unit
    def test_profile_endpoint_used(self, mock_profile_endpoint: Path) -> None:
        """Without PORTOLAN_S3_ENDPOINT the profile endpoint should apply."""
        from portolan_cli.sync.upload import _create_s3_store

        with cleared_environ(), patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _create_s3_store("s3://mybucket", "proxy", None, None, None)

        kwargs = mock_s3_store.call_args.kwargs
        assert kwargs["endpoint"] == "https://data.source.coop"
        assert kwargs["virtual_hosted_style_request"] is False

    @pytest.mark.unit
    def test_environment_beats_profile(self, mock_profile_endpoint: Path) -> None:
        """PORTOLAN_S3_ENDPOINT should win over the profile endpoint."""
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(PORTOLAN_S3_ENDPOINT="other.example.com"),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", "proxy", None, None, None)

        assert mock_s3_store.call_args.kwargs["endpoint"] == "https://other.example.com"

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("environment", "expected"),
        [
            # obstore reads AWS_ENDPOINT_URL itself, so the store gets no endpoint.
            ({"AWS_ENDPOINT_URL": "https://generic.example.com"}, None),
            (
                {
                    "AWS_ENDPOINT_URL": "https://generic.example.com",
                    "AWS_ENDPOINT_URL_S3": "https://s3.example.com",
                },
                "https://s3.example.com",
            ),
            (
                {
                    "AWS_ENDPOINT_URL_S3": "https://s3.example.com",
                    "PORTOLAN_S3_ENDPOINT": "portolan.example.com",
                },
                "https://portolan.example.com",
            ),
        ],
        ids=["generic-beats-profile", "s3-beats-generic", "portolan-beats-aws"],
    )
    def test_aws_endpoint_environment_order(
        self, mock_profile_endpoint: Path, environment: dict[str, str], expected: str | None
    ) -> None:
        """The AWS endpoint variables beat the profile, as they do for the AWS CLI."""
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(**environment),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", "proxy", None, None, None)

        assert mock_s3_store.call_args.kwargs.get("endpoint") == expected

    @pytest.mark.unit
    def test_explicit_argument_beats_profile(self, mock_profile_endpoint: Path) -> None:
        """An explicit endpoint should win over the profile endpoint."""
        from portolan_cli.sync.upload import _create_s3_store

        with cleared_environ(), patch("portolan_cli.sync.upload.S3Store") as mock_s3_store:
            _create_s3_store("s3://mybucket", "proxy", "explicit.example.com", None, None)

        assert mock_s3_store.call_args.kwargs["endpoint"] == "https://explicit.example.com"

    @pytest.mark.unit
    def test_plaintext_profile_endpoint_is_refused(self, mock_profile_endpoint: Path) -> None:
        """An http profile endpoint with credentials should raise."""
        from portolan_cli.sync.upload import _create_s3_store
        from portolan_core.errors import InsecureS3EndpointError

        with cleared_environ(), pytest.raises(InsecureS3EndpointError):
            _create_s3_store("s3://mybucket", "plaintext", None, None, None)


# Delegated profile credential Tests


@pytest.fixture
def mock_botocore_profile(tmp_path: Path) -> Generator[Path, None, None]:
    """Create an ~/.aws/config whose profile resolves through a real command."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    helper = tmp_path / "creds_helper.py"
    helper.write_text(
        "import json\n"
        "print(json.dumps({\n"
        '    "Version": 1,\n'
        '    "AccessKeyId": "ASIAPROCESSKEY",\n'
        '    "SecretAccessKey": "processsecret",\n'
        '    "SessionToken": "process-session-token",\n'
        '    "Expiration": "2099-01-01T00:00:00Z",\n'
        "}))\n"
    )

    (aws_dir / "config").write_text(
        f"""[profile source]
credential_process = {sys.executable} {helper}
endpoint_url = https://data.source.coop
region = us-west-2
"""
    )

    with patch.object(Path, "home", return_value=tmp_path):
        yield aws_dir


@pytest.fixture
def failing_credential_process(tmp_path: Path) -> Generator[Path, None, None]:
    """Create an AWS config whose credential_process exits nonzero."""
    aws_dir = tmp_path / ".aws"
    aws_dir.mkdir()

    helper = tmp_path / "broken_helper.py"
    helper.write_text("import sys\nprint('vault is locked', file=sys.stderr)\nsys.exit(1)\n")

    (aws_dir / "config").write_text(
        f"""[profile broken]
credential_process = {sys.executable} {helper}
region = us-west-2
"""
    )

    with patch.object(Path, "home", return_value=tmp_path), aws_files_environ(aws_dir):
        yield aws_dir


class TestFailingCredentialProcess:
    """Tests that a broken profile stops the upload."""

    @pytest.mark.unit
    def test_credential_process_failure_raises(self, failing_credential_process: Path) -> None:
        """A credential_process that fails must stop with its message."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _create_s3_store
        from portolan_core.errors import ProfileCredentialsError

        with (
            cleared_environ(AWS_CONFIG_FILE=str(failing_credential_process / "config")),
            patch("portolan_cli.sync.upload.S3Store"),
            pytest.raises(ProfileCredentialsError) as error,
        ):
            _create_s3_store("s3://mybucket", "broken", None, None, None)

        assert "broken" in str(error.value)

    @pytest.mark.unit
    def test_missing_profile_still_returns_none(self, failing_credential_process: Path) -> None:
        """A profile that does not exist must not raise."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _resolve_credential_provider

        with cleared_environ(AWS_CONFIG_FILE=str(failing_credential_process / "config")):
            assert _resolve_credential_provider("absent") is None


class TestGuardedCredentialProvider:
    """Tests that a refresh failure names the profile."""

    @pytest.mark.unit
    def test_refresh_failure_raises_profile_error(self) -> None:
        """A provider that fails on a later call must report the profile."""
        from portolan_cli.sync.upload import _GuardedCredentialProvider
        from portolan_core.errors import ProfileCredentialsError

        def failing_provider() -> S3Credential:
            raise RuntimeError("credential_process returned nonzero")

        guarded = _GuardedCredentialProvider(failing_provider, "work")

        with pytest.raises(ProfileCredentialsError) as error:
            guarded()

        assert "work" in str(error.value)
        assert "credential_process returned nonzero" in str(error.value)

    @pytest.mark.unit
    def test_credentials_pass_through(self) -> None:
        """A working provider must return its credentials unchanged."""
        from portolan_cli.sync.upload import _GuardedCredentialProvider

        credential: S3Credential = {
            "access_key_id": "AKIAKEY",
            "secret_access_key": "secret",
            "expires_at": None,
        }
        guarded = _GuardedCredentialProvider(lambda: credential, "work")

        assert guarded() == credential

    @pytest.mark.unit
    def test_config_passes_through(self) -> None:
        """obstore reads the region from the provider, so keep the attribute."""
        from portolan_cli.sync.upload import _GuardedCredentialProvider

        provider = MagicMock(return_value={})
        provider.config = {"region": "us-west-2"}

        assert _GuardedCredentialProvider(provider, "work").config == {"region": "us-west-2"}


class TestDelegatedCredentialProvider:
    """Tests that botocore resolves the profile through obstore."""

    @pytest.mark.unit
    def test_credential_process_resolves(self, mock_botocore_profile: Path) -> None:
        """A credential_process profile should produce obstore credentials."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _resolve_credential_provider

        with cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")):
            provider = _resolve_credential_provider("source")
            assert provider is not None
            credential = provider()

        assert isinstance(credential, dict)
        assert credential["access_key_id"] == "ASIAPROCESSKEY"
        assert credential["token"] == "process-session-token"

    @pytest.mark.unit
    def test_config_file_env_var_drives_endpoint_and_credentials(
        self, mock_botocore_profile: Path
    ) -> None:
        """AWS_CONFIG_FILE should supply the endpoint and the credentials."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _create_s3_store

        # The profile lives outside ~/.aws, so only AWS_CONFIG_FILE finds it.
        with (
            cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")),
            patch.object(Path, "home", return_value=Path("/nonexistent-home")),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", "source", None, None, None)
            kwargs = mock_s3_store.call_args.kwargs
            credential = kwargs["credential_provider"]()

        assert kwargs["endpoint"] == "https://data.source.coop"
        assert kwargs["virtual_hosted_style_request"] is False
        assert credential["access_key_id"] == "ASIAPROCESSKEY"

    @pytest.mark.unit
    def test_provider_is_built_once_per_profile(self, mock_botocore_profile: Path) -> None:
        """A second call must reuse the provider of the first call."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _resolve_credential_provider

        with cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")):
            first = _resolve_credential_provider("source")
            second = _resolve_credential_provider("source")

        assert first is not None
        assert first is second

    @pytest.mark.unit
    def test_unknown_profile_returns_none(self, mock_botocore_profile: Path) -> None:
        """A profile botocore cannot find should not raise."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _resolve_credential_provider

        with cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")):
            assert _resolve_credential_provider("missing") is None

    @pytest.mark.unit
    def test_static_keys_skip_the_session(self, mock_aws_credentials: Path) -> None:
        """A profile with a static key pair should not build a session."""
        from portolan_cli.sync.upload import _resolve_credential_provider

        assert _resolve_credential_provider("myprofile") is None

    @pytest.mark.unit
    def test_absent_boto3_returns_none(self, mock_botocore_profile: Path) -> None:
        """Without boto3 the resolver should fall back, not raise."""
        import builtins

        from portolan_cli.sync.upload import _resolve_credential_provider

        real_import = builtins.__import__

        def no_boto3(name: str, *args: object, **kwargs: object) -> object:
            if name.startswith("boto3") or name == "obstore.auth.boto3":
                raise ImportError("no boto3")
            return real_import(name, *args, **kwargs)  # type: ignore[arg-type]

        with patch.object(builtins, "__import__", no_boto3):
            assert _resolve_credential_provider("source") is None

    @pytest.mark.unit
    def test_store_gets_credential_provider(self, mock_botocore_profile: Path) -> None:
        """The resolved provider should reach S3Store, not a key pair."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import _create_s3_store

        with (
            cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")),
            patch("portolan_cli.sync.upload.S3Store") as mock_s3_store,
        ):
            _create_s3_store("s3://mybucket", "source", None, None, None)

        kwargs = mock_s3_store.call_args.kwargs
        assert kwargs["credential_provider"] is not None
        assert "access_key_id" not in kwargs

    @pytest.mark.unit
    def test_check_credentials_accepts_profile(self, mock_botocore_profile: Path) -> None:
        """The preflight check should pass for a resolvable profile."""
        pytest.importorskip("boto3")
        from portolan_cli.sync.upload import check_credentials

        with cleared_environ(AWS_CONFIG_FILE=str(mock_botocore_profile / "config")):
            valid, hint = check_credentials("s3://mybucket/path", profile="source")

        assert valid is True
        assert hint == ""


# put_object: one helper for every write

MIB = 1024 * 1024


def _stored_content_type(store: Any, key: str) -> str:
    import obstore as obs

    return str(obs.get(store, key).attributes["Content-Type"])


class TestPutObject:
    """put_object sets Content-Type and the part size on every write."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("key", "expected"),
        [
            ("catalog.json", "application/json"),
            ("col/item/item.JSON", "application/json"),
            ("col/boundary.geojson", "application/geo+json"),
            ("col/data.parquet", "application/vnd.apache.parquet"),
            ("col/dem.tif", "image/tiff; application=geotiff; profile=cloud-optimized"),
            ("col/dem.TIFF", "image/tiff; application=geotiff; profile=cloud-optimized"),
            ("col/map.pmtiles", "application/vnd.pmtiles"),
            ("col/thumbnail.png", "image/png"),
            ("README.md", "text/markdown; charset=utf-8"),
            ("llms.txt", "text/plain; charset=utf-8"),
            ("a/index.html", "text/html; charset=utf-8"),
            ("a/table.csv", "text/csv; charset=utf-8"),
            ("roads/styles/default.json", "application/vnd.mapbox.style+json"),
            ("roads/style.json", "application/vnd.mapbox.style+json"),
            ("roads/styles/sprite@2x.json", "application/json"),
            ("styles/collection.json", "application/json"),
            ("roads/styles/styles.json", "application/json"),
            ("a/features.jsonl", "application/x-ndjson"),
            ("a/features.ndjson", "application/x-ndjson"),
            ("a/crs.projjson", "application/json"),
            ("col/photo.jpg", "image/jpeg"),
            ("col/scene/rgb.tif.aux.xml", "application/xml"),
            ("col/blob.unknownext", "application/octet-stream"),
            ("col/noextension", "application/octet-stream"),
        ],
    )
    def test_content_type_comes_from_the_key(self, key: str, expected: str) -> None:
        """The stored object carries the type of its extension."""
        from obstore.store import MemoryStore

        from portolan_cli.sync.upload import put_object

        store = MemoryStore()
        put_object(store, key, b"{}")

        assert _stored_content_type(store, key) == expected

    @pytest.mark.unit
    @pytest.mark.parametrize("key", ["roads/style/style.json", "roads/styles/a.json"])
    def test_item_with_the_name_of_a_style_is_json(self, key: str) -> None:
        from portolan_cli.sync.upload import content_type_for

        assert content_type_for(key, b'{"stac_version": "1.1.0"}') == "application/json"
        assert content_type_for(key, b'{"version": 8}') == "application/vnd.mapbox.style+json"

    @pytest.mark.unit
    def test_xml_type_does_not_come_from_the_platform_registry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import mimetypes

        from portolan_cli.sync.upload import content_type_for

        monkeypatch.setattr(mimetypes, "guess_type", lambda key: ("text/xml", None))

        assert content_type_for("col/scene/rgb.tif.aux.xml", b"") == "application/xml"

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("size", "expected"),
        [
            (0, 5 * MIB),
            (9000 * 5 * MIB, 5 * MIB),
            (9000 * 5 * MIB + 1, 5 * MIB + 1),
            (60 * 1024 * MIB, 7158279),
        ],
    )
    def test_multipart_chunk_size_boundaries(self, size: int, expected: int) -> None:
        """The part size stays at 5 MiB up to 9000 parts, then grows."""
        from portolan_cli.sync.upload import multipart_chunk_size

        assert multipart_chunk_size(size) == expected

    @pytest.mark.unit
    @given(size=st.integers(min_value=0, max_value=5 * 1024**4))
    def test_multipart_part_count_stays_under_the_limit(self, size: int) -> None:
        """S3 and GCS allow 10000 parts. The helper never needs more than 9000."""
        from portolan_cli.sync.upload import multipart_chunk_size

        chunk = multipart_chunk_size(size)
        assert chunk >= 5 * MIB
        assert -(-size // chunk) <= 9000

    @pytest.mark.unit
    def test_file_put_passes_part_size_and_concurrency(self, tmp_path: Path) -> None:
        """A file put sends chunk_size from the file size."""
        from portolan_cli.sync.upload import put_object

        src = tmp_path / "dem.tif"
        src.write_bytes(b"x" * 1000)
        with (
            patch("portolan_cli.sync.upload.obs.put") as mock_put,
            patch("portolan_cli.sync.upload.multipart_chunk_size", return_value=7 * MIB) as m,
        ):
            put_object(MagicMock(), "k/dem.tif", src, max_concurrency=3)

        m.assert_called_once_with(1000)
        kwargs = mock_put.call_args.kwargs
        assert kwargs["chunk_size"] == 7 * MIB
        assert kwargs["max_concurrency"] == 3
        assert kwargs["attributes"] == {
            "Content-Type": "image/tiff; application=geotiff; profile=cloud-optimized",
            "sha256": hashlib.sha256(b"x" * 1000).hexdigest(),
        }

    @pytest.mark.unit
    @pytest.mark.parametrize("size", [0, 3, 11 * MIB], ids=["empty", "small", "multipart"])
    @pytest.mark.parametrize("from_file", [True, False], ids=["file", "bytes"])
    async def test_every_put_records_the_digest_of_all_bytes(
        self, tmp_path: Path, size: int, from_file: bool
    ) -> None:
        from portolan_cli.sync.upload import put_object, put_object_async, stat_object_async

        content = b"x" * size
        (tmp_path / "a.parquet").write_bytes(content)
        data = tmp_path / "a.parquet" if from_file else content
        store = MemoryStore()
        put_object(store, "sync", data)
        await put_object_async(store, "async", data)
        for key in ("sync", "async"):
            stat = await stat_object_async(store, key)
            assert (stat.size, stat.sha256) == (size, hashlib.sha256(content).hexdigest())

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "recorded", [None, "", "abc", "0" * 63 + "g", "0" * 64 + "-3", "x3nMz1Yr+A0=-2"]
    )
    async def test_a_value_that_is_no_full_digest_is_ignored(self, recorded: str | None) -> None:
        """A composite multipart checksum covers the part digests, so it cannot match the bytes."""
        from portolan_cli.sync.upload import stat_object_async

        store = MemoryStore()
        attributes = {} if recorded is None else {"sha256": recorded}
        obs.put(store, "a", b"data", attributes=attributes)
        stat = await stat_object_async(store, "a")
        assert (stat.size, stat.sha256, stat.content_type) == (4, None, None)
        assert stat.etag == obs.head(store, "a")["e_tag"]

    @pytest.mark.unit
    @given(content=st.one_of(st.binary(max_size=8), st.text(max_size=8).map(str.encode)))
    @example(content="Métropole".encode("latin-1"))
    @example(content="é".encode()[:1])
    def test_charset_is_stated_for_utf8_bytes_only(self, content: bytes) -> None:
        """A wrong charset stops the browser from detecting the real one."""
        from portolan_cli.sync.upload import content_type_for

        try:
            content.decode("utf-8")
            expected = "text/html; charset=utf-8"
        except UnicodeDecodeError:
            expected = "text/html"
        assert content_type_for("a.html", content) == expected

    @pytest.mark.unit
    def test_character_across_two_chunks_is_utf8(self, tmp_path: Path) -> None:
        from portolan_cli.sync.upload import content_type_for

        path = tmp_path / "a.csv"
        path.write_bytes(b"x" * (MIB - 1) + "é".encode())
        assert content_type_for("a.csv", path) == "text/csv; charset=utf-8"

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("served", "drifted"),
        [
            (None, False),
            ("text/markdown; charset=utf-8", False),
            ("text/markdown;charset=UTF-8", False),
            ("text/markdown", True),
            ("text/plain; charset=utf-8", True),
        ],
    )
    def test_content_type_drift(self, served: str | None, drifted: bool) -> None:
        from portolan_cli.sync.upload import content_type_drifted

        assert content_type_drifted("README.md", b"", served) is drifted

    @pytest.mark.unit
    async def test_async_put_passes_the_mode(self) -> None:
        """mode="create" refuses to overwrite, so the condition reaches the store."""
        from obstore.exceptions import AlreadyExistsError
        from obstore.store import MemoryStore

        from portolan_cli.sync.upload import put_object_async

        store = MemoryStore()
        await put_object_async(store, "v/versions.json", b"{}", mode="create")
        with pytest.raises(AlreadyExistsError):
            await put_object_async(store, "v/versions.json", b"[]", mode="create")

        assert _stored_content_type(store, "v/versions.json") == "application/json"
        assert _stored_bytes(store, "v/versions.json") == b"{}"


def _stored_bytes(store: Any, key: str) -> bytes:
    import obstore as obs

    return bytes(obs.get(store, key).bytes())


@pytest.mark.unit
def test_server_of_an_azure_store_is_its_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The URL gives the container only, and the account can come from the environment."""
    from obstore.store import from_url

    from portolan_cli.sync.upload import server_of

    servers = []
    for account in ("staging", "production"):
        monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_NAME", account)
        servers.append(server_of(from_url("az://container")))
    assert servers == ["staging", "production"]
