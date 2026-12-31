"""Upload files to cloud object storage (S3, GCS, Azure)."""

from __future__ import annotations

import asyncio
import codecs
import configparser
import hashlib
import json
import mimetypes
import os
import re
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import lru_cache
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

import obstore as obs
from obstore.exceptions import AlreadyExistsError, PreconditionError
from obstore.store import (
    AzureStore,
    GCSStore,
    HTTPStore,
    LocalStore,
    MemoryStore,
    S3Store,
)

from portolan_cli.sync.report import Report, tell
from portolan_core.checksums import compute_checksum, normalized_sha256
from portolan_core.errors import InsecureS3EndpointError, ProfileCredentialsError
from portolan_core.trace import submit

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator, Mapping

    from obstore import PutMode, PutResult
    from obstore.store import S3Credential, S3CredentialProvider

_AZURE_MIN_PARTS = 2
_AZURE_PREFIX_INDEX = 2
_MAX_FILES_LISTED = 10

# Type alias for all supported object stores
ObjectStore = S3Store | GCSStore | AzureStore | HTTPStore | LocalStore | MemoryStore

# One upload result: the path, the error if the upload failed, and the byte
# count.
UploadResultFuture = Future[tuple[Path, Exception | None, int]]

# Data Classes


@dataclass
class UploadResult:
    """Result of an upload operation."""

    success: bool
    files_uploaded: int
    files_failed: int
    total_bytes: int
    errors: list[tuple[Path, Exception]] = field(default_factory=list)


# URL Parsing


class UnpublishedPathError(ValueError):
    """A path reserved for local control state."""


def join_remote_url(base: str, path: str) -> str:
    """Append an object path before an HTTP URL's query and fragment."""
    if base.casefold().startswith(("http://", "https://")):
        from urllib.parse import urlsplit, urlunsplit

        parts = urlsplit(base)
        href = urlsplit(path)
        return urlunsplit(
            parts._replace(
                path=f"{parts.path.rstrip('/')}/{href.path.lstrip('/')}",
                query=href.query or parts.query,
                fragment=href.fragment or parts.fragment,
            )
        )
    return f"{base.rstrip('/')}/{path}"


def parse_object_store_url(url: str) -> tuple[str, str]:
    """Parse object store URL into (bucket_url, prefix)."""
    if url.startswith("s3://"):
        parts = url[5:].split("/", 1)
        bucket = parts[0]
        # Strip trailing slashes to prevent double-slash in path construction
        prefix = parts[1].rstrip("/") if len(parts) > 1 else ""
        return f"s3://{bucket}", prefix

    if url.startswith("gs://"):
        parts = url[5:].split("/", 1)
        bucket = parts[0]
        # Strip trailing slashes to prevent double-slash in path construction
        prefix = parts[1].rstrip("/") if len(parts) > 1 else ""
        return f"gs://{bucket}", prefix

    if url.startswith("az://"):
        # Azure: az://account/container/path
        parts = url[5:].split("/", 2)
        if len(parts) < _AZURE_MIN_PARTS:
            raise ValueError(f"Invalid Azure URL: {url}. Expected az://account/container/path")
        account, container = parts[0], parts[1]
        # Strip trailing slashes to prevent double-slash in path construction
        prefix = parts[_AZURE_PREFIX_INDEX].rstrip("/") if len(parts) > _AZURE_PREFIX_INDEX else ""
        return f"az://{account}/{container}", prefix

    if url.startswith(("https://", "http://")):
        # HTTP stores - return as-is
        return url, ""

    raise ValueError(f"Unsupported URL scheme: {url}")


# Credential Loading


def _load_aws_credentials_from_profile(
    profile: str = "default",
) -> tuple[str | None, str | None, str | None, str | None]:
    """Load AWS credentials from the shared AWS credentials file."""
    creds_file = _aws_shared_file("AWS_SHARED_CREDENTIALS_FILE", "credentials")
    config_file = _aws_shared_file("AWS_CONFIG_FILE", "config")

    access_key: str | None = None
    secret_key: str | None = None
    session_token: str | None = None
    region: str | None = None

    # Read credentials
    if creds_file is not None and creds_file.exists():
        parser = configparser.ConfigParser()
        parser.read(creds_file)

        if profile in parser.sections():
            section = parser[profile]
            access_key = section.get("aws_access_key_id")
            secret_key = section.get("aws_secret_access_key")
            session_token = section.get("aws_session_token")
        elif profile == "default" and "DEFAULT" in parser:
            access_key = parser["DEFAULT"].get("aws_access_key_id")
            secret_key = parser["DEFAULT"].get("aws_secret_access_key")
            session_token = parser["DEFAULT"].get("aws_session_token")

    # Read region from config
    if config_file is not None and config_file.exists():
        config = configparser.ConfigParser()
        config.read(config_file)

        # Profile sections in config are named "profile <name>" except for default
        profile_section = profile if profile == "default" else f"profile {profile}"
        if profile_section in config.sections():
            region = config[profile_section].get("region")
        elif profile == "default" and "DEFAULT" in config:
            region = config["DEFAULT"].get("region")

    return access_key, secret_key, session_token, region


def _aws_shared_file(env_var: str, name: str) -> Path | None:
    """Return the path of a shared AWS file."""
    configured = os.environ.get(env_var)
    if configured:
        return Path(configured).expanduser()
    try:
        return Path.home() / ".aws" / name
    except RuntimeError:
        # Path.home() raises when the environment names no home directory.
        return None


def _read_profile_setting(profile: str, key: str) -> str | None:
    """Read one key of a profile from the AWS config file."""
    config_file = _aws_shared_file("AWS_CONFIG_FILE", "config")
    if config_file is None or not config_file.exists():
        return None

    config = configparser.ConfigParser()
    config.read(config_file)

    # Profile sections in config are named "profile <name>" except for default
    profile_section = profile if profile == "default" else f"profile {profile}"
    if profile_section in config.sections():
        return config[profile_section].get(key)
    if profile == "default" and "DEFAULT" in config:
        return config["DEFAULT"].get(key)
    return None


def _effective_profile(profile: str | None) -> str:
    """Return the profile the AWS tools read when the caller names none."""
    return profile or os.environ.get("AWS_PROFILE") or "default"


def _read_profile_endpoint_url(profile: str) -> str | None:
    """Read the ``endpoint_url`` a profile sets in the AWS config file."""
    return _read_profile_setting(profile, "endpoint_url")


def _try_infer_region_from_bucket(bucket: str) -> str | None:
    """Try to infer AWS region from bucket name."""
    # Pattern matches AWS region format at start of bucket name
    region_pattern = (
        r"^(us|eu|ap|sa|ca|me|af)-"
        r"(north|south|east|west|central|northeast|southeast|northwest|southwest)-\d"
    )
    match = re.match(region_pattern, bucket)
    if match:
        # Extract full region (e.g., "us-west-2" from "us-west-2.opendata.source.coop")
        region_end = bucket.find(".")
        if region_end > 0:
            return bucket[:region_end]
    return None


# Credential Checking


def _check_s3_credentials(profile: str | None = None) -> tuple[bool, str]:
    """Check if S3 credentials are available."""
    if _env_flag("AWS_SKIP_SIGNATURE"):
        return True, ""
    # With profile credentials, check the file, then credential_process.
    # `_should_load_profile` decides, as the upload does: env keys beat the default profile.
    if profile and _should_load_profile(profile):
        access_key, secret_key, _, _ = _load_aws_credentials_from_profile(profile)
        if access_key and secret_key:
            return True, ""
        if _resolve_credential_provider(profile) is not None:
            return True, ""
        hints = []
        hints.append(f"AWS profile '{profile}' not found or incomplete.")
        hints.append("")
        hints.append("Ensure your ~/.aws/credentials file has this profile:")
        hints.append(f"  [{profile}]")
        hints.append("  aws_access_key_id = YOUR_ACCESS_KEY")
        hints.append("  aws_secret_access_key = YOUR_SECRET_KEY")
        hints.append("")
        hints.append("Or let botocore resolve the profile:")
        hints.append("  pip install 'portolan-cli[aws]'")
        hints.append("  Then credential_process, an assumed role, a web")
        hints.append("  identity token, and IAM Identity Center all work.")
        hints.append("")
        hints.append("Or do not name a profile, and use environment variables:")
        hints.append("  export AWS_ACCESS_KEY_ID=your_access_key")
        hints.append("  export AWS_SECRET_ACCESS_KEY=your_secret_key")
        return False, "\n".join(hints)

    # Check environment variables first
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")

    if access_key and secret_key:
        return True, ""

    # Fall back to the profile the AWS tools read
    access_key, secret_key, _, _ = _load_aws_credentials_from_profile(_effective_profile(None))
    if access_key and secret_key:
        return True, ""

    # Then to anything botocore resolves from the default profile
    if _resolve_credential_provider(None) is not None:
        return True, ""

    hints = []
    hints.append("S3 credentials not found. To configure credentials:")
    hints.append("")
    hints.append("Option 1: Set environment variables")
    hints.append("  export AWS_ACCESS_KEY_ID=your_access_key")
    hints.append("  export AWS_SECRET_ACCESS_KEY=your_secret_key")
    hints.append("  export AWS_REGION=us-west-2  # required for most buckets")
    hints.append("")
    hints.append("Option 2: Use --profile flag with AWS credentials file")
    hints.append("  portolan sync --profile myprofile")
    hints.append("")
    hints.append("Option 2b: Install the aws extra to use any AWS profile type")
    hints.append("  pip install 'portolan-cli[aws]'")
    hints.append("")
    hints.append("Option 3: Configure AWS CLI")
    hints.append("  aws configure")

    return False, "\n".join(hints)


def _check_gcs_credentials() -> tuple[bool, str]:
    """Check if GCS credentials are available."""
    # Check for application default credentials file
    gcloud_creds = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if gcloud_creds and Path(gcloud_creds).exists():
        return True, ""

    # Check for service account path (alias)
    sa_path = os.environ.get("GOOGLE_SERVICE_ACCOUNT") or os.environ.get(
        "GOOGLE_SERVICE_ACCOUNT_PATH"
    )
    if sa_path and Path(sa_path).exists():
        return True, ""

    # Check for inline service account key JSON
    if os.environ.get("GOOGLE_SERVICE_ACCOUNT_KEY"):
        return True, ""

    # Check for ADC in default location (~/.config/gcloud/application_default_credentials.json)
    adc_path = Path.home() / ".config" / "gcloud" / "application_default_credentials.json"
    if adc_path.exists():
        return True, ""

    hints = []
    hints.append("GCS credentials not found. To configure credentials:")
    hints.append("")
    hints.append("Option 1: Set service account key file")
    hints.append("  export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json")
    hints.append("")
    hints.append("Option 2: Set inline service account key")
    hints.append("  export GOOGLE_SERVICE_ACCOUNT_KEY='{...json...}'")
    hints.append("")
    hints.append("Option 3: Use application default credentials")
    hints.append("  gcloud auth application-default login")

    return False, "\n".join(hints)


def _check_azure_credentials() -> tuple[bool, str]:
    """Check if Azure credentials are available."""
    # Check for storage account key (multiple aliases)
    if any(
        os.environ.get(key)
        for key in [
            "AZURE_STORAGE_ACCOUNT_KEY",
            "AZURE_STORAGE_ACCESS_KEY",
            "AZURE_STORAGE_MASTER_KEY",
        ]
    ):
        return True, ""

    # Check for SAS token
    if os.environ.get("AZURE_STORAGE_SAS_TOKEN") or os.environ.get("AZURE_STORAGE_SAS_KEY"):
        return True, ""

    # Check for service principal / managed identity credentials
    if os.environ.get("AZURE_CLIENT_ID"):
        return True, ""

    # Check for federated token (workload identity)
    federated_token = os.environ.get("AZURE_FEDERATED_TOKEN_FILE")
    if federated_token and Path(federated_token).exists():
        return True, ""

    hints = []
    hints.append("Azure credentials not found. To configure credentials:")
    hints.append("")
    hints.append("Option 1: Set storage account key")
    hints.append("  export AZURE_STORAGE_ACCOUNT_KEY=your_key")
    hints.append("")
    hints.append("Option 2: Set SAS token")
    hints.append("  export AZURE_STORAGE_SAS_TOKEN=your_token")
    hints.append("")
    hints.append("Option 3: Use Azure CLI")
    hints.append("  az login")

    return False, "\n".join(hints)


def check_credentials(destination: str, profile: str | None = None) -> tuple[bool, str]:
    """Check if credentials are available for the destination."""
    if destination.startswith("s3://"):
        return _check_s3_credentials(profile)
    if destination.startswith("gs://"):
        return _check_gcs_credentials()
    if destination.startswith("az://"):
        return _check_azure_credentials()
    # HTTP or other - assume ok
    return True, ""


# Store Setup


# obstore reads these two itself, and its own opt-ins apply to them.
_OBSTORE_ENDPOINTS = ("AWS_ENDPOINT_URL", "AWS_ENDPOINT")


def _env_flag(name: str) -> bool:
    """Read an AWS switch the way obstore does."""
    return os.environ.get(name, "").lower() in {"1", "true", "on", "yes", "y"}


def _resolve_s3_endpoint_settings(
    s3_endpoint: str | None,
    s3_use_ssl: bool | None,
    profile: str | None = None,
    *,
    report: Report | None = None,
) -> tuple[str | None, bool, str | None]:
    """Resolve the S3 endpoint, its TLS setting, and the AWS source that named it."""
    from portolan_core.config import resolve_s3_endpoint_settings

    environment_settings = resolve_s3_endpoint_settings()
    use_ssl = s3_use_ssl if s3_use_ssl is not None else environment_settings.use_ssl
    if endpoint := s3_endpoint or environment_settings.endpoint:
        return endpoint, use_ssl, None

    # The profile applies even when the caller names none, as it does for
    # the AWS CLI. AWS_ENDPOINT is no AWS name, so it comes last.
    effective_profile = _effective_profile(profile)
    candidates = {
        "AWS_ENDPOINT_URL_S3": os.environ.get("AWS_ENDPOINT_URL_S3"),
        "AWS_ENDPOINT_URL": os.environ.get("AWS_ENDPOINT_URL"),
        f"AWS profile '{effective_profile}'": _read_profile_endpoint_url(effective_profile),
        "AWS_ENDPOINT": os.environ.get("AWS_ENDPOINT"),
    }
    source, aws_endpoint = next(((k, v) for k, v in candidates.items() if v), (None, None))
    if aws_endpoint is None:
        return None, use_ssl, None

    # Name the source, so a redirected upload is never silent.
    # The caller may print this line, so it holds no credential of the URL.
    tell(report, "detail", f"Endpoint {_redact_endpoint(aws_endpoint)} from {source}")

    # Each source writes a full URL, so its scheme carries the TLS setting.
    # An explicit setting wins, except over the variables that obstore reads.
    explicit = s3_use_ssl is not None or os.environ.get("PORTOLAN_S3_USE_SSL") is not None
    if source in _OBSTORE_ENDPOINTS or not explicit:
        use_ssl = not aws_endpoint.startswith("http://")
    return aws_endpoint, use_ssl, source


def _should_load_profile(profile: str) -> bool:
    """Return whether a named profile should override environment credentials."""
    has_environment_credentials = os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get(
        "AWS_SECRET_ACCESS_KEY"
    )
    return profile != "default" or not has_environment_credentials


S3Credentials = tuple[str | None, str | None, str | None, str | None]


def _environment_credentials() -> S3Credentials | None:
    """Return the key pair of the environment and its token. AWS_TOKEN is an obstore name."""
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    if not (access_key and secret_key):
        return None
    token = os.environ.get("AWS_SESSION_TOKEN") or os.environ.get("AWS_TOKEN")
    return access_key, secret_key, token, None


def _resolve_s3_credentials(profile: str | None) -> S3Credentials:
    """Load credentials from an explicit profile or the process environment."""
    if profile is not None and _should_load_profile(profile):
        return _load_aws_credentials_from_profile(profile)

    environment = _environment_credentials()
    if environment is not None:
        return environment
    return _load_aws_credentials_from_profile(_effective_profile(profile))


class _GuardedCredentialProvider:
    """Report a credential failure of a later call with its profile."""

    def __init__(self, provider: S3CredentialProvider, profile: str) -> None:
        self._provider = provider
        self._profile = profile
        config = getattr(provider, "config", None)
        if config is not None:
            # obstore reads the region of the session from this attribute.
            self.config = config

    def __call__(self) -> S3Credential:
        """Fetch the credentials, or report the profile that fails."""
        try:
            return self._provider()  # type: ignore[return-value]
        except ProfileCredentialsError:
            raise
        except Exception as error:
            raise ProfileCredentialsError(self._profile, str(error)) from error


# shortcut: keyed on the profile name only, so a later AWS env var change keeps the first
# provider. Key on the config file paths too if a process changes them.
@lru_cache(maxsize=8)
def _boto3_credential_provider(profile: str | None) -> S3CredentialProvider | None:
    """Build the provider that botocore backs, once for each profile."""
    try:
        import boto3
        from botocore.exceptions import ProfileNotFound
        from obstore.auth.boto3 import Boto3CredentialProvider
    except ImportError:
        return None

    try:
        built = Boto3CredentialProvider(boto3.Session(profile_name=profile))
    except (ProfileNotFound, ValueError):
        # A missing profile, or a profile that resolves to no credentials.
        # obstore raises ValueError for the second case.
        return None
    except Exception as error:
        # A credential_process that fails, an assume-role that is refused, or
        # an expired SSO token. The store must not go out unauthenticated.
        raise ProfileCredentialsError(_effective_profile(profile), str(error)) from error

    return _GuardedCredentialProvider(built, _effective_profile(profile))


def _resolve_credential_provider(profile: str | None) -> S3CredentialProvider | None:
    """Build a credential provider that botocore backs, through obstore."""
    if profile is not None and not _should_load_profile(profile):
        return None

    access_key, secret_key, _, _ = _load_aws_credentials_from_profile(_effective_profile(profile))
    if access_key and secret_key:
        return None

    return _boto3_credential_provider(profile)


def _resolve_s3_region(
    s3_region: str | None, profile_region: str | None, bucket: str
) -> str | None:
    """Resolve a region from explicit, environment, profile, or bucket settings."""
    from portolan_core.config import get_setting

    if configured := get_setting("region", s3_region):
        return str(configured)
    environment_region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if environment_region:
        return environment_region
    if profile_region:
        return profile_region
    return _try_infer_region_from_bucket(bucket)


def _redact_endpoint(endpoint: str) -> str:
    """Return the endpoint with no credential and no query. An endpoint with no scheme gets one."""
    from portolan_cli.utils import redact_credentials, sanitize_url

    # An endpoint needs no query. The rest is one URL, so the parse takes it whole.
    has_scheme = re.match(r"[A-Za-z][A-Za-z0-9+.-]*://", endpoint) is not None
    url = (endpoint if has_scheme else f"http://{endpoint}").partition("?")[0]
    clean = redact_credentials(sanitize_url(url))
    return clean if has_scheme else clean.removeprefix("http://")


def _normalize_s3_endpoint(endpoint: str) -> str:
    """Remove an optional scheme from an S3-compatible endpoint."""
    if endpoint.startswith("https://"):
        return endpoint[8:]
    if endpoint.startswith("http://"):
        return endpoint[7:]
    return endpoint


def _s3_credential_kwargs(profile: str | None) -> tuple[dict[str, Any], str | None]:
    """Return the store options for one credential source, and the region of the profile."""
    profile = profile or None
    access_key, secret_key, session_token, region = _resolve_s3_credentials(profile)
    # Environment keys skip the profile credentials, but the endpoint still
    # comes from the profile. Read the region the profile signs with.
    region = region or _read_profile_setting(_effective_profile(profile), "region")
    if _env_flag("AWS_SKIP_SIGNATURE"):
        # An unsigned request uses no account.
        return {}, region
    if not (access_key and secret_key):
        provider = _resolve_credential_provider(profile)
        if provider is not None:
            config: Mapping[str, Any] = getattr(provider, "config", {})
            return {"credential_provider": provider}, region or config.get("region")
        # Other credentials can write to another account. "default" can be a caller's default.
        if profile is not None and profile != "default":
            raise ProfileCredentialsError(
                profile,
                "it has none. Add keys to the profile, install 'portolan-cli[aws]' for SSO "
                "and role profiles, or do not name a profile. For public data, set "
                "AWS_SKIP_SIGNATURE=true.",
            )
        return {}, region

    keys = {"access_key_id": access_key, "secret_access_key": secret_key}
    if session_token:
        return {**keys, "aws_session_token": session_token}, region
    if os.environ.keys() & {"AWS_SESSION_TOKEN", "AWS_TOKEN"}:
        # obstore adds this token to a bare key pair, but not to a provider.
        return {"credential_provider": lambda: {**keys, "expires_at": None}}, region
    return keys, region


def _create_s3_store(
    bucket_url: str,
    profile: str | None,
    s3_endpoint: str | None,
    s3_region: str | None,
    s3_use_ssl: bool | None,
    *,
    report: Report | None = None,
) -> ObjectStore:
    """Create an S3 store. obstore reads AWS_* for a setting that is absent, so name each one."""
    endpoint, use_ssl, source = _resolve_s3_endpoint_settings(
        s3_endpoint, s3_use_ssl, profile, report=report
    )
    bucket = bucket_url.replace("s3://", "").split("/")[0]
    store_kwargs, profile_region = _s3_credential_kwargs(profile)
    region = _resolve_s3_region(s3_region, profile_region, bucket) or "us-east-1"

    obstore_endpoint = source in _OBSTORE_ENDPOINTS
    plaintext = endpoint is not None and not use_ssl
    unsigned = plaintext and not (obstore_endpoint and _env_flag("AWS_ALLOW_HTTP"))
    if endpoint and unsigned and store_kwargs:
        opt_in = "Set AWS_ALLOW_HTTP=true to allow it." if obstore_endpoint else ""
        raise InsecureS3EndpointError(
            _normalize_s3_endpoint(_redact_endpoint(endpoint)), opt_in=opt_in
        )

    virtual_hosted = (
        "." not in bucket
        and (endpoint is None or obstore_endpoint)
        and _env_flag("AWS_VIRTUAL_HOSTED_STYLE_REQUEST")
    )
    store_kwargs |= {"region": region, "virtual_hosted_style_request": virtual_hosted}
    if endpoint is not None:
        url = f"{'https' if use_ssl else 'http'}://{_normalize_s3_endpoint(endpoint)}"
        # obstore takes the second name first, and reads both from AWS_*.
        store_kwargs |= {"endpoint": url, "aws_endpoint_url_s3": url}
    elif os.environ.keys() & {"AWS_ENDPOINT_URL_S3", *_OBSTORE_ENDPOINTS}:
        # An empty variable panics in obstore, so give the address it would build.
        host = f"{bucket}.s3" if virtual_hosted else "s3"
        store_kwargs["aws_endpoint_url_s3"] = f"https://{host}.{region}.amazonaws.com"

    if unsigned or _env_flag("AWS_SKIP_SIGNATURE"):
        store_kwargs["skip_signature"] = True
    if plaintext:
        store_kwargs["client_options"] = {"allow_http": True}
    return S3Store(bucket, **store_kwargs)


def _setup_store_and_kwargs(
    bucket_url: str,
    profile: str | None,
    chunk_concurrency: int,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool | None = None,
    *,
    report: Report | None = None,
) -> tuple[ObjectStore, dict[str, int]]:
    """Setup object store and upload kwargs."""
    if bucket_url.startswith("s3://"):
        store = _create_s3_store(
            bucket_url, profile, s3_endpoint, s3_region, s3_use_ssl, report=report
        )
    else:
        # Non-S3 stores (GCS, Azure, HTTP)
        store = obs.store.from_url(bucket_url)

    return store, {"max_concurrency": chunk_concurrency}


def setup_store(
    destination: str,
    *,
    profile: str | None = None,
    region: str | None = None,
    report: Report | None = None,
) -> tuple[ObjectStore, str]:
    """Setup object store from a destination URL."""
    bucket_url, prefix = parse_object_store_url(destination)
    store, _ = _setup_store_and_kwargs(
        bucket_url,
        profile=profile,
        chunk_concurrency=4,  # Default, not used for non-upload operations
        s3_region=region,
        report=report,
    )
    return store, prefix


# Target Key Building


def _build_target_key(file_path: Path, source: Path, prefix: str) -> str:
    """Build target key preserving directory structure."""
    rel_path = file_path.relative_to(source)
    # Always use POSIX separators for object store keys (forward slashes)
    rel_posix = rel_path.as_posix()
    if prefix:
        return f"{prefix.rstrip('/')}/{rel_posix}"
    return rel_posix


def _get_target_key(source: Path, prefix: str, is_dir_destination: bool) -> str:
    """Determine the target key for a single file upload."""
    if is_dir_destination:
        # Destination is a directory, append filename
        return f"{prefix}/{source.name}".strip("/")
    # Destination is the exact key
    return prefix.strip("/")


# The one put helper

# Azure serves an object sent without a type as application/octet-stream.
# The stdlib table lacks or disagrees on these types.
_CONTENT_TYPES: dict[str, str] = {
    ".json": "application/json",
    ".geojson": "application/geo+json",
    ".parquet": "application/vnd.apache.parquet",
    ".tif": "image/tiff; application=geotiff; profile=cloud-optimized",
    ".tiff": "image/tiff; application=geotiff; profile=cloud-optimized",
    ".pmtiles": "application/vnd.pmtiles",
    ".png": "image/png",
    ".md": "text/markdown",
    ".txt": "text/plain",
    ".html": "text/html",
    ".csv": "text/csv",
    ".jsonl": "application/x-ndjson",
    ".ndjson": "application/x-ndjson",
    # PROJJSON has no media type of its own.
    ".projjson": "application/json",
    # The stdlib reads the Windows registry, which maps .xml to text/xml.
    ".xml": "application/xml",
}

# S3 and GCS accept at most 10000 parts, and obstore sends 5 MiB parts by
# default. The part size grows so that no file needs more than 9000 parts.
MIN_PART_SIZE = 5 * 1024 * 1024
_MAX_PARTS = 9000


_STYLE_CONTENT_TYPE = "application/vnd.mapbox.style+json"
_STAC_DOCUMENTS = frozenset({"catalog.json", "collection.json", "versions.json"})


def _is_style_key(path: PurePosixPath) -> bool:
    """Report whether a key holds a MapLibre style: ``style.json`` or ``styles/<name>.json``."""
    if path.name == "style.json":
        return True
    # A collection or an item can have the id "styles", and a sprite index is plain JSON.
    return (
        path.suffix == ".json"
        and path.parent.name == "styles"
        and path.name not in _STAC_DOCUMENTS
        and path.stem != "styles"
        and not path.name.startswith("sprite")
    )


def _is_stac(data: bytes | Path) -> bool:
    """Report whether a JSON document is STAC. An item can have the ID ``style``."""
    try:
        document = json.loads(data if isinstance(data, bytes) else data.read_bytes())
    except ValueError:
        return False
    return isinstance(document, dict) and "stac_version" in document


def _is_utf8(data: bytes | Path) -> bool:
    """Report whether all bytes decode as UTF-8, in 1 MiB chunks."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    with BytesIO(data) if isinstance(data, bytes) else data.open("rb") as stream:
        try:
            while chunk := stream.read(1 << 20):
                decoder.decode(chunk)
            decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            return False
    return True


def content_type_for(key: str, data: bytes | Path) -> str:
    """Return the Content-Type of an object. A text type states UTF-8 when the bytes are UTF-8."""
    path = PurePosixPath(key)
    if _is_style_key(path) and not _is_stac(data):
        return _STYLE_CONTENT_TYPE
    guessed = _CONTENT_TYPES.get(path.suffix.lower()) or mimetypes.guess_type(key)[0]
    if guessed is not None and guessed.startswith("text/") and _is_utf8(data):
        return f"{guessed}; charset=utf-8"
    return guessed or "application/octet-stream"


def content_type_drifted(key: str, data: bytes | Path, served: str | None) -> bool:
    """Report whether a store serves another Content-Type than a put writes. No type is no drift."""

    def parts(value: str) -> set[str]:
        return {part.strip().lower() for part in value.split(";")}

    return served is not None and parts(served) != parts(content_type_for(key, data))


def multipart_chunk_size(size: int) -> int:
    """Return the multipart part size for an object of ``size`` bytes."""
    return max(MIN_PART_SIZE, -(-size // _MAX_PARTS))


# The object metadata name for the SHA-256 of all bytes, such as x-amz-meta-sha256 on S3.
# Azure takes C# identifiers only, so the name has no hyphen.
SHA256_ATTRIBUTE = "sha256"


class ETag(str):
    """The ETag of an object, with the version that GCS needs for a conditional write."""

    __slots__ = ("version",)
    version: str | None


def etag_of(meta: Mapping[str, Any]) -> ETag | None:
    """Return the ETag in the metadata of an object or in the result of a put."""
    if not meta.get("e_tag"):
        return None
    etag = ETag(meta["e_tag"])
    etag.version = meta.get("version")
    return etag


@dataclass(frozen=True)
class ObjectStat:
    """What one HEAD tells about an object. ``sha256`` is None when the object does not record it."""

    size: int
    etag: str | None
    content_type: str | None
    sha256: str | None
    #: The headers and the user metadata that the next upload of the object repeats.
    kept: Mapping[str, Any] = field(default_factory=dict)


# These attributes describe the old bytes. A new upload keeps every other one.
_REWRITTEN_ATTRIBUTES = {"content-type", "content-encoding", SHA256_ATTRIBUTE}


def kept_attributes(attributes: Mapping[str, Any]) -> dict[str, Any]:
    """Return the headers and the user metadata that a new upload of an object repeats."""
    return {k: v for k, v in attributes.items() if k.lower() not in _REWRITTEN_ATTRIBUTES}


async def stat_object_async(store: ObjectStore, key: str) -> ObjectStat:
    """Read the size, the ETag, the Content-Type, and the recorded SHA-256 with one HEAD."""
    # obs.head returns no attributes. A get with this option sends a HEAD and returns them.
    result = await obs.get_async(store, key, options={"head": True})
    attributes = result.attributes
    recorded = normalized_sha256(attributes.get(SHA256_ATTRIBUTE))
    return ObjectStat(
        size=result.meta["size"],
        etag=etag_of(result.meta),
        content_type=attributes.get("Content-Type"),
        # A composite multipart checksum ("<value>-<parts>") does not match, so it is no digest.
        sha256=recorded,
        kept=kept_attributes(attributes),
    )


def _put_kwargs(
    key: str,
    data: bytes | Path,
    mode: PutMode | None,
    max_concurrency: int | None,
    kept: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Build the obstore put arguments. The parameters are those of ``put_object``."""
    if isinstance(data, Path):
        size, sha256 = data.stat().st_size, compute_checksum(data)
    else:
        size, sha256 = len(data), hashlib.sha256(data).hexdigest()
    kwargs: dict[str, Any] = {
        "attributes": {
            **(kept or {}),
            "Content-Type": content_type_for(key, data),
            SHA256_ATTRIBUTE: sha256,
        },
        "chunk_size": multipart_chunk_size(size),
    }
    if mode is not None:
        kwargs["mode"] = mode
    if max_concurrency is not None:
        kwargs["max_concurrency"] = max_concurrency
    return kwargs


@contextmanager
def _track_put(
    attempted: dict[str, str | None] | None, key: str, kwargs: dict[str, Any]
) -> Iterator[None]:
    """Record the submitted digest before a PUT and retain uncertainty on a conflict."""
    if attempted is not None:
        attempted[key] = kwargs["attributes"][SHA256_ATTRIBUTE]
    try:
        yield
    except (PreconditionError, AlreadyExistsError):
        if attempted is not None:
            attempted[key] = None
        raise


def put_object(
    store: ObjectStore,
    key: str,
    data: bytes | Path,
    *,
    mode: PutMode | None = None,
    max_concurrency: int | None = None,
    kept: Mapping[str, Any] | None = None,
    attempted: dict[str, str | None] | None = None,
) -> PutResult:
    """Write one object. Every write in portolan goes through this function.

    ``kept`` are attributes of the object that this one replaces (``kept_attributes``).
    """
    kwargs = _put_kwargs(key, data, mode, max_concurrency, kept)
    with _track_put(attempted, key, kwargs):
        return obs.put(store, key, data, **kwargs)


async def put_object_async(
    store: ObjectStore,
    key: str,
    data: bytes | Path,
    *,
    kept: Mapping[str, Any] | None = None,
    mode: PutMode | None = None,
    max_concurrency: int | None = None,
    attempted: dict[str, str | None] | None = None,
) -> PutResult:
    """Write one object without blocking the event loop.

    The arguments are those of ``put_object``.
    """
    if isinstance(data, Path):
        # The hash of a large file must not block the other uploads.
        kwargs = await asyncio.to_thread(_put_kwargs, key, data, mode, max_concurrency, kept)
    else:
        kwargs = _put_kwargs(key, data, mode, max_concurrency, kept)
    with _track_put(attempted, key, kwargs):
        return await obs.put_async(store, key, data, **kwargs)


# S3 CopyObject refuses a source above 5 GiB. A larger object streams through
# the client, in the multipart part size of an upload of the same size.
COPY_SOURCE_LIMIT = 5 * 2**30
CONDITIONAL_RESTORE_LIMIT = 64 * 2**20


def require_conditional_restoration(store: ObjectStore, size: int | None) -> None:
    """Reject stores without conditional updates and bound the non-multipart put."""
    if isinstance(store, (LocalStore, HTTPStore)):
        raise NotImplementedError("the store does not support conditional restoration")
    if size is None or size > min(COPY_SOURCE_LIMIT, CONDITIONAL_RESTORE_LIMIT):
        raise NotImplementedError(
            "conditional restoration is unavailable for unknown or large sizes"
        )


async def backup_object_async(store: ObjectStore, src: str, dst: str) -> tuple[int, str] | None:
    """Copy the exact generation returned by GET, or record that the source is absent."""
    try:
        source = await obs.get_async(store, src)
    except FileNotFoundError:
        return None
    size = int(source.meta["size"])
    require_conditional_restoration(store, size)
    generation = etag_of(source.meta)
    if generation is None:
        raise ValueError("conditional restoration requires an object ETag")
    await obs.put_async(
        store,
        dst,
        source.stream(),
        attributes=source.attributes,
        chunk_size=multipart_chunk_size(size),
    )
    return size, generation


async def copy_object_async(
    store: ObjectStore,
    src: str,
    dst: str,
    size: int | None,
    *,
    mode: PutMode | None = None,
    check_digest: Callable[[], Awaitable[str | None]] | None = None,
) -> None:
    """Copy an object, checking its ownership and generation just before a conditional put."""
    if mode is not None:
        source = await obs.get_async(store, src)
        require_conditional_restoration(store, source.meta["size"])
        content = bytes(await source.bytes_async())
        required_digest = await check_digest() if check_digest is not None else None
        if required_digest is not None and hashlib.sha256(content).hexdigest() != required_digest:
            raise ValueError("backup does not match the newer manifest's digest")
        await obs.put_async(store, dst, content, attributes=source.attributes, mode=mode)
        return
    if size is None or size <= COPY_SOURCE_LIMIT:
        await obs.copy_async(store, src, dst)
        return
    source = await obs.get_async(store, src)
    chunk = multipart_chunk_size(size)
    await obs.put_async(
        store,
        dst,
        source.stream(min_chunk_size=chunk),
        attributes=source.attributes,
        chunk_size=chunk,
    )


# Metadata-only Change

# A copy that replaces the metadata drops each of these unless the request repeats it.
_KEPT_FIELDS = (
    "BucketKeyEnabled",
    "CacheControl",
    "ContentDisposition",
    "ContentEncoding",
    "ContentLanguage",
    "Expires",
    "Metadata",
    "ServerSideEncryption",
    "SSEKMSKeyId",
    "StorageClass",
    "WebsiteRedirectLocation",
)


def _s3_client(store: S3Store) -> Any:
    """Build a boto3 client with the endpoint and the credentials of ``store``."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    config: dict[str, Any] = dict(store.config)
    provider = store.credential_provider
    credential: Any = provider() if provider is not None else config
    # obstore ignores the endpoint_url of an AWS profile that the store does not use.
    settings: dict[str, Any] = {"ignore_configured_endpoint_urls": True}
    endpoint = config.get("endpoint")
    virtual = str(config.get("virtual_hosted_style_request", "")).lower() == "true"
    settings["s3"] = {"addressing_style": "virtual" if virtual else "path"}
    if endpoint and virtual:
        # obstore uses this address as it is, and boto3 always adds the bucket to it.
        scheme, bucket_host, host = endpoint.partition(f"://{config['bucket']}.")
        if not bucket_host:
            address = _redact_endpoint(endpoint)
            raise NotImplementedError(f"boto3 cannot send a request to the bucket at {address}")
        endpoint = f"{scheme}://{host}"
    if str(config.get("skip_signature", "")).lower() == "true":
        settings["signature_version"] = UNSIGNED
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=config.get("region"),
        aws_access_key_id=credential.get("access_key_id"),
        aws_secret_access_key=credential.get("secret_access_key"),
        aws_session_token=credential.get("token") or credential.get("session_token"),
        config=Config(**settings),
    )


async def delete_object_if_match(store: ObjectStore, key: str, etag: str) -> None:
    """Delete only the observed object, or refuse if conditional deletion is unavailable."""
    if not isinstance(store, S3Store):
        raise NotImplementedError("the store does not support conditional deletion")
    try:
        client = _s3_client(store)
    except ImportError:
        raise NotImplementedError("conditional deletion requires the aws extra") from None
    await asyncio.to_thread(
        client.delete_object, Bucket=store.config["bucket"], Key=key, IfMatch=etag
    )


def server_of(store: ObjectStore) -> str:
    """Return the endpoint or the account of a store, which its URL does not give."""
    config: dict[str, Any] = dict(getattr(store, "config", {}))
    endpoint = config.get("endpoint")
    if type(store).__name__ == "AzureStore":
        # obstore reads the account from the environment and leaves it out of the config.
        names = ("STORAGE_ENDPOINT", "ENDPOINT", "STORAGE_ACCOUNT_NAME", "ACCOUNT_NAME")
        given = [os.environ.get(f"AZURE_{name}") for name in names]
        endpoint = next(filter(None, [endpoint, config.get("account_name"), *given]), None)
    return str(endpoint or "").rstrip("/")


def content_type_writer(store: ObjectStore) -> Callable[[str, str, ObjectStat], None] | None:
    """Return ``write(key, content_type, stat)``, or None when no copy can change the type.

    obstore cannot change metadata in a copy. boto3 can, on S3, and the ``aws`` extra installs it.
    """
    if not isinstance(store, S3Store):
        return None
    try:
        client = _s3_client(store)
    except ImportError:
        return None
    bucket = store.config["bucket"]
    locks: list[bool] = []

    def bucket_has_locks() -> bool:
        if not locks:
            locks.append(_bucket_has_locks(client, bucket))
        return locks[0]

    def write(key: str, content_type: str, stat: ObjectStat) -> None:
        if stat.size > COPY_SOURCE_LIMIT:
            # A larger copy takes several requests, and none of them can refuse another writer.
            raise ValueError("S3 cannot copy an object above 5 GiB in one request")
        if stat.etag is None:
            raise ValueError("the store returns no ETag for the object")
        if _has_custom_acl(client, bucket, key):
            raise ValueError("the copy would drop the ACL of the object")
        head = client.head_object(Bucket=bucket, Key=key, IfMatch=stat.etag)
        # The HEAD omits a lock that the caller may not read, so the bucket decides.
        if head.get("VersionId") and bucket_has_locks():
            raise ValueError("the bucket has Object Lock, and the copy would drop a lock")
        client.copy_object(
            **{name: head[name] for name in _KEPT_FIELDS if head.get(name)},
            Bucket=bucket,
            Key=key,
            CopySource={"Bucket": bucket, "Key": key},
            CopySourceIfMatch=stat.etag,
            ContentType=content_type,
            MetadataDirective="REPLACE",
        )

    return write


def _bucket_has_locks(client: Any, bucket: str) -> bool:
    from botocore.exceptions import ClientError

    try:
        client.get_object_lock_configuration(Bucket=bucket)
    except ClientError as error:
        absent = {"ObjectLockConfigurationNotFoundError", "NotImplemented", "MethodNotAllowed"}
        if error.response["Error"]["Code"] in absent:
            return False
        raise
    return True


def _has_custom_acl(client: Any, bucket: str, key: str) -> bool:
    """Report whether an object grants access to anyone but its owner. A copy resets the ACL."""
    from botocore.exceptions import ClientError

    try:
        acl = client.get_object_acl(Bucket=bucket, Key=key)
    except ClientError as error:
        if error.response["Error"]["Code"] in {"NotImplemented", "MethodNotAllowed", "501"}:
            return False
        raise
    # MinIO sends one grant without an ID, and an owner with an empty ID.
    owner = acl.get("Owner", {}).get("ID") or None
    grantees = [grant["Grantee"] for grant in acl.get("Grants", [])]
    return any(
        grantee.get("URI") or grantee.get("EmailAddress") or (grantee.get("ID") or None) != owner
        for grantee in grantees
    )


# Upload Functions


def _upload_one_file(
    store: ObjectStore,
    file_path: Path,
    source: Path,
    prefix: str,
    verbose: bool = False,
    *,
    report: Report | None = None,
    **kwargs: int,
) -> tuple[Path, Exception | None, int]:
    """Upload a single file and return result tuple for parallel processing."""
    try:
        target_key = _build_target_key(file_path, source, prefix)
        file_size = file_path.stat().st_size
        size_mb = file_size / (1024 * 1024)
        start_time = time.time()

        # Per-file output only in verbose mode
        if verbose:
            tell(report, "info", f"Uploading {file_path.name} ({size_mb:.2f} MB) -> {target_key}")

        put_object(store, target_key, file_path, max_concurrency=kwargs.get("max_concurrency", 4))

        elapsed = time.time() - start_time
        speed_mbps = size_mb / elapsed if elapsed > 0 else 0

        # Per-file output only in verbose mode
        if verbose:
            tell(report, "success", f"{file_path.name} ({speed_mbps:.2f} MB/s)")
        return file_path, None, file_size
    except Exception as e:
        # Errors are always shown
        tell(report, "error", f"{file_path.name}: {e}")
        return file_path, e, 0


def upload_file(
    source: Path,
    destination: str,
    *,
    profile: str | None = None,
    dry_run: bool = False,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool | None = None,
    chunk_concurrency: int = 4,
    report: Report | None = None,
) -> UploadResult:
    """Upload a single file to S3/GCS/Azure.

    Args:
        source: Local file path
        destination: Object store URL (e.g., s3://bucket/key)
        profile: AWS profile name (for S3 only)
        dry_run: If True, show what would be uploaded without actually uploading
        s3_endpoint: Custom S3-compatible endpoint (e.g., "minio.example.com:9000")
        s3_region: S3 region (default: auto-detected)
        s3_use_ssl: Whether to use HTTPS for S3 endpoint (default: True)
        chunk_concurrency: Max concurrent chunks per file (default: 4)
        report: Receives each line of the upload. Without it, the lines go to the log.

    Returns:
        UploadResult with upload statistics

    Raises:
        FileNotFoundError: If source file does not exist
    """
    if not source.exists():
        raise FileNotFoundError(f"Source file not found: {source}")

    if not source.is_file():
        raise ValueError(f"Source is not a file: {source}")

    bucket_url, prefix = parse_object_store_url(destination)
    target_key = _get_target_key(source, prefix, destination.endswith("/"))
    file_size = source.stat().st_size
    size_mb = file_size / (1024 * 1024)

    if dry_run:
        tell(
            report,
            "info",
            f"[DRY RUN] Would upload: {source.name} ({size_mb:.2f} MB) -> {target_key}",
        )
        return UploadResult(
            success=True,
            files_uploaded=0,
            files_failed=0,
            total_bytes=0,
            errors=[],
        )

    store, kwargs = _setup_store_and_kwargs(
        bucket_url, profile, chunk_concurrency, s3_endpoint, s3_region, s3_use_ssl, report=report
    )

    try:
        start_time = time.time()
        tell(report, "info", f"Uploading {source.name} ({size_mb:.2f} MB) -> {target_key}")

        put_object(store, target_key, source, max_concurrency=kwargs.get("max_concurrency", 4))

        elapsed = time.time() - start_time
        speed_mbps = size_mb / elapsed if elapsed > 0 else 0

        tell(report, "success", f"Upload complete ({speed_mbps:.2f} MB/s)")

        return UploadResult(
            success=True,
            files_uploaded=1,
            files_failed=0,
            total_bytes=file_size,
            errors=[],
        )
    except Exception as e:
        tell(report, "error", f"Upload failed: {e}")
        return UploadResult(
            success=False,
            files_uploaded=0,
            files_failed=1,
            total_bytes=0,
            errors=[(source, e)],
        )


def _find_files_to_upload(source: Path, pattern: str | None) -> list[Path]:
    """Find files to upload from a source directory."""
    files = list(source.rglob(pattern)) if pattern else list(source.rglob("*"))
    return [f for f in files if f.is_file()]


def _print_dry_run_directory(
    files: list[Path],
    source: Path,
    prefix: str,
    total_size_mb: float,
    *,
    report: Report | None = None,
) -> None:
    """Print dry-run information for directory upload."""
    tell(
        report,
        "info",
        f"[DRY RUN] Would upload {len(files)} file(s) ({total_size_mb:.2f} MB total)",
    )
    for f in files[:10]:
        target_key = _build_target_key(f, source, prefix)
        tell(report, "detail", f"  {f.name} -> {target_key}")
    if len(files) > _MAX_FILES_LISTED:
        tell(report, "detail", f"  ... and {len(files) - _MAX_FILES_LISTED} more file(s)")


def _execute_parallel_uploads(
    store: ObjectStore,
    files: list[Path],
    source: Path,
    prefix: str,
    max_files: int,
    fail_fast: bool,
    kwargs: dict[str, int],
    *,
    verbose: bool = False,
    report: Report | None = None,
) -> list[tuple[Path, Exception | None, int]]:
    """Execute parallel uploads using ThreadPoolExecutor."""
    results: list[tuple[Path, Exception | None, int]] = []

    if fail_fast:
        # For fail_fast mode, submit futures incrementally to ensure we can stop
        # after the first error without starting additional tasks.
        with ThreadPoolExecutor(max_workers=max_files) as executor:
            pending: dict[UploadResultFuture, Path] = {}
            files_iter = iter(files)

            # Submit initial batch up to max_files
            for f in files_iter:
                future: UploadResultFuture = submit(
                    executor,
                    _upload_one_file,
                    store,
                    f,
                    source,
                    prefix,
                    verbose,
                    report=report,
                    **kwargs,
                )
                pending[future] = f
                if len(pending) >= max_files:
                    break

            while pending:
                # Wait for next completed future
                done: UploadResultFuture = next(iter(as_completed(pending)))
                result = done.result()
                results.append(result)
                del pending[done]

                # Stop on first error
                if result[1] is not None:
                    for pending_future in pending:
                        pending_future.cancel()
                    break

                # Submit next file if available
                try:
                    next_file = next(files_iter)
                    new_future: UploadResultFuture = submit(
                        executor,
                        _upload_one_file,
                        store,
                        next_file,
                        source,
                        prefix,
                        verbose,
                        report=report,
                        **kwargs,
                    )
                    pending[new_future] = next_file
                except StopIteration:
                    pass
    else:
        # For non-fail_fast mode, submit all futures upfront for maximum parallelism
        with ThreadPoolExecutor(max_workers=max_files) as executor:
            future_to_file = {
                submit(
                    executor,
                    _upload_one_file,
                    store,
                    f,
                    source,
                    prefix,
                    verbose,
                    report=report,
                    **kwargs,
                ): f
                for f in files
            }

            for future in as_completed(future_to_file):
                result = future.result()
                results.append(result)

    return results


def upload_directory(  # noqa: PLR0913 - each upload option is an argument
    source: Path,
    destination: str,
    *,
    pattern: str | None = None,
    profile: str | None = None,
    max_files: int = 4,
    chunk_concurrency: int = 4,
    fail_fast: bool = False,
    dry_run: bool = False,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool | None = None,
    verbose: bool = False,
    report: Report | None = None,
) -> UploadResult:
    """Upload a directory to S3/GCS/Azure with parallel uploads."""
    if not source.exists():
        raise FileNotFoundError(f"Source directory not found: {source}")

    if not source.is_dir():
        raise ValueError(f"Source is not a directory: {source}")

    files = _find_files_to_upload(source, pattern)

    # Early return for empty directory
    if not files:
        tell(report, "detail", f"No files found in {source}")
        return UploadResult(
            success=True, files_uploaded=0, files_failed=0, total_bytes=0, errors=[]
        )

    total_size = sum(f.stat().st_size for f in files)
    total_size_mb = total_size / (1024 * 1024)
    bucket_url, prefix = parse_object_store_url(destination)

    if dry_run:
        _print_dry_run_directory(files, source, prefix, total_size_mb, report=report)
        return UploadResult(
            success=True, files_uploaded=0, files_failed=0, total_bytes=0, errors=[]
        )

    store, kwargs = _setup_store_and_kwargs(
        bucket_url, profile, chunk_concurrency, s3_endpoint, s3_region, s3_use_ssl, report=report
    )

    tell(report, "info", f"Found {len(files)} file(s) to upload ({total_size_mb:.2f} MB total)")

    # Ensure max_files is at least 1 to avoid ThreadPoolExecutor ValueError
    max_files = max(1, max_files)

    results = _execute_parallel_uploads(
        store, files, source, prefix, max_files, fail_fast, kwargs, verbose=verbose, report=report
    )

    # Calculate results
    errors = [(path, err) for path, err, _ in results if err is not None]
    successful_bytes = sum(bytes_uploaded for _, err, bytes_uploaded in results if err is None)
    files_uploaded = len(results) - len(errors)

    return UploadResult(
        success=len(errors) == 0,
        files_uploaded=files_uploaded,
        files_failed=len(errors),
        total_bytes=successful_bytes,
        errors=errors,
    )
