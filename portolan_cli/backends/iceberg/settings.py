"""Settings of the Iceberg backend, from ``PORTOLAN_ICEBERG_*``, ``PORTOLAN_S3_*`` and ``AWS_*``.

No secret lands in a published file. ``docs/guides/iceberg.md`` lists every variable.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal

from portolan_cli.api import resolve_s3_settings

ENV_PREFIX = "PORTOLAN_ICEBERG_"
DEFAULT_NAMESPACE = "portolake"
AUTH_MODES: tuple[str, ...] = ("oauth2", "bearer", "none")
STORAGE_KINDS: tuple[str, ...] = ("s3", "vended", "gcs")

AuthMode = Literal["oauth2", "bearer", "none"]
StorageKind = Literal["s3", "vended", "gcs"]


class IcebergSettingsError(ValueError):
    """A setting is missing or has a value the backend cannot use.

    A ``ValueError``, so the backend factory passes it to the JSON error envelope of the command.
    """


@dataclass(frozen=True)
class StorageSettings:
    """The object store of the warehouse, in the shape of the DuckDB S3 secret.

    ``endpoint`` has no scheme, which ``use_ssl`` carries. An endpoint sets ``url_style`` to ``path``.
    """

    kind: StorageKind
    endpoint: str | None
    use_ssl: bool
    region: str | None
    url_style: Literal["path", "vhost"]
    key_id: str | None
    secret: str | None = field(repr=False)
    session_token: str | None = field(repr=False)


@dataclass(frozen=True)
class IcebergSettings:
    """Everything the backend needs to reach one REST catalog."""

    uri: str
    warehouse: str | None
    namespace: str
    auth: AuthMode
    oauth2_server_uri: str | None
    client_id: str | None
    client_secret: str | None = field(repr=False)
    token: str | None = field(repr=False)
    storage: StorageSettings = field(kw_only=True)


def _variable(name: str) -> str:
    return f"{ENV_PREFIX}{name}"


def _read(name: str) -> str | None:
    """Return the value of the variable, or None when it is unset.

    A blank value raises, because it is a shell typo and must not fall back to a default.
    """
    variable = _variable(name)
    value = os.environ.get(variable)
    if value is None:
        return None
    if not value.strip():
        raise IcebergSettingsError(f"{variable} is set but empty.")
    return value.strip()


def _choice(name: str, value: str | None, allowed: tuple[str, ...], default: str) -> str:
    if value is None:
        return default
    if value not in allowed:
        raise IcebergSettingsError(
            f"{_variable(name)}={value!r} is not one of {', '.join(allowed)}."
        )
    return value


def _strip_scheme(endpoint: str) -> tuple[str, bool | None]:
    """Return the endpoint host and the TLS setting its scheme implies, if any."""
    if endpoint.startswith("https://"):
        return endpoint[len("https://") :], True
    if endpoint.startswith("http://"):
        return endpoint[len("http://") :], False
    return endpoint, None


def _resolve_auth(uri: str) -> tuple[AuthMode, str | None, str | None, str | None, str | None]:
    client_id = _read("CLIENT_ID")
    client_secret = _read("CLIENT_SECRET")
    token = _read("TOKEN")
    explicit = _read("AUTH")
    if explicit is None:
        inferred = "oauth2" if client_id else "bearer" if token else "none"
    else:
        inferred = _choice("AUTH", explicit, AUTH_MODES, "none")
    auth: AuthMode = inferred  # type: ignore[assignment]
    oauth2_server_uri = _read("OAUTH2_SERVER_URI")
    if auth == "oauth2":
        missing = [
            _variable(name)
            for name, value in (("CLIENT_ID", client_id), ("CLIENT_SECRET", client_secret))
            if value is None
        ]
        if missing:
            raise IcebergSettingsError(f"{_variable('AUTH')}=oauth2 needs {' and '.join(missing)}.")
        if oauth2_server_uri is None:
            oauth2_server_uri = f"{uri}/v1/oauth/tokens"
    elif auth == "bearer" and token is None:
        raise IcebergSettingsError(f"{_variable('AUTH')}=bearer needs {_variable('TOKEN')}.")
    return auth, oauth2_server_uri, client_id, client_secret, token


def _resolve_storage(profile: str | None) -> StorageSettings:
    kind_value = _choice("STORAGE", _read("STORAGE"), STORAGE_KINDS, "s3")
    kind: StorageKind = kind_value  # type: ignore[assignment]
    s3 = resolve_s3_settings(profile=profile)
    endpoint: str | None = None
    use_ssl = s3.use_ssl
    if s3.endpoint is not None:
        endpoint, implied = _strip_scheme(s3.endpoint)
        if implied is not None and os.environ.get("PORTOLAN_S3_USE_SSL") is None:
            use_ssl = implied
    key_id, secret, session_token = s3.access_key, s3.secret_key, s3.session_token
    if kind == "vended":
        key_id = secret = session_token = None
    return StorageSettings(
        kind=kind,
        endpoint=endpoint,
        use_ssl=use_ssl,
        region=s3.region,
        url_style="path" if endpoint else "vhost",
        key_id=key_id,
        secret=secret,
        session_token=session_token,
    )


def load_settings(*, profile: str | None = None) -> IcebergSettings:
    """Read the backend settings from the environment, with ``profile`` for the S3 settings.

    Raises IcebergSettingsError, which names the variable, when a value is missing or not allowed.
    """
    uri = _read("URI")
    if uri is None:
        raise IcebergSettingsError(
            f"The iceberg backend needs {_variable('URI')}, the Iceberg REST catalog "
            "to write to, for example https://catalog.example.org."
        )
    uri = uri.rstrip("/")
    namespace = _read("NAMESPACE") or DEFAULT_NAMESPACE
    auth, oauth2_server_uri, client_id, client_secret, token = _resolve_auth(uri)
    return IcebergSettings(
        uri=uri,
        warehouse=_read("WAREHOUSE"),
        namespace=namespace,
        auth=auth,
        oauth2_server_uri=oauth2_server_uri,
        client_id=client_id,
        client_secret=client_secret,
        token=token,
        storage=_resolve_storage(profile),
    )
