"""Token providers for the Iceberg REST catalog: none, a static bearer, or OAuth2 client credentials.

The REST client and the DuckDB secret share one provider, and no provider shows a secret.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Protocol, runtime_checkable

import httpx

if TYPE_CHECKING:
    from collections.abc import Callable

    from portolan_cli.backends.iceberg.settings import IcebergSettings

#: Seconds before the expiry at which the OAuth2 provider fetches a new token.
REFRESH_MARGIN = 60.0
#: Token lifetime assumed when the server sends no ``expires_in``.
DEFAULT_LIFETIME = 3600.0


class TokenError(RuntimeError):
    """The token endpoint refused the grant or answered without a token."""


@runtime_checkable
class TokenProvider(Protocol):
    """What the REST client and the DuckDB session need from a credential."""

    def headers(self) -> dict[str, str]:
        """Return the headers to send with a catalog request."""
        ...

    def duckdb_secret_options(self) -> dict[str, str]:
        """Return the options of ``CREATE SECRET (TYPE iceberg, ...)``."""
        ...


class NoAuth:
    """No credential. The Apache REST fixture accepts every request."""

    def headers(self) -> dict[str, str]:
        """Return no headers."""
        return {}

    def duckdb_secret_options(self) -> dict[str, str]:
        """Return no options. The session attaches with ``AUTHORIZATION_TYPE 'none'``."""
        return {}


class StaticBearer:
    """A bearer token minted outside the backend."""

    def __init__(self, token: str) -> None:
        self._token = token

    def __repr__(self) -> str:
        """Name the class and hide the token."""
        return "StaticBearer(token='***')"

    def headers(self) -> dict[str, str]:
        """Return the bearer header."""
        return {"Authorization": f"Bearer {self._token}"}

    def duckdb_secret_options(self) -> dict[str, str]:
        """Return the token for DuckDB's iceberg secret."""
        return {"TOKEN": self._token}


class OAuth2ClientCredentials:
    """The OAuth2 client credentials grant, cached until a minute before the token expires.

    ``invalidate()`` drops the token, and the REST client calls it on a 401.
    """

    def __init__(
        self,
        token_url: str,
        *,
        client_id: str,
        client_secret: str,
        scope: str | None = None,
        http: httpx.Client | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope
        self._http = http or httpx.Client(timeout=30.0)
        self._clock = clock
        self._token: str | None = None
        self._refresh_at = 0.0

    def __repr__(self) -> str:
        """Name the endpoint and the client id, and hide the secret."""
        return (
            f"OAuth2ClientCredentials(token_url={self._token_url!r}, "
            f"client_id={self._client_id!r}, client_secret='***')"
        )

    def headers(self) -> dict[str, str]:
        """Return the bearer header, fetching a token when none is valid."""
        if self._token is None or self._clock() >= self._refresh_at:
            self._fetch()
        return {"Authorization": f"Bearer {self._token}"}

    def invalidate(self) -> None:
        """Drop the cached token, so the next call fetches a new one."""
        self._token = None

    def duckdb_secret_options(self) -> dict[str, str]:
        """Return the client credentials for DuckDB's iceberg secret."""
        options = {
            "CLIENT_ID": self._client_id,
            "CLIENT_SECRET": self._client_secret,
            "OAUTH2_SERVER_URI": self._token_url,
        }
        if self._scope:
            options["OAUTH2_SCOPE"] = self._scope
        return options

    def _fetch(self) -> None:
        form = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
        }
        if self._scope:
            form["scope"] = self._scope
        try:
            response = self._http.post(self._token_url, data=form)
        except httpx.HTTPError as error:
            raise TokenError(
                f"The token endpoint {self._token_url} did not answer: {error}"
            ) from error
        if response.status_code != httpx.codes.OK:
            raise TokenError(
                f"The token endpoint {self._token_url} answered {response.status_code}."
            )
        try:
            body = response.json()
        except ValueError as error:
            raise TokenError(
                f"The token endpoint {self._token_url} answered with a body that is not JSON."
            ) from error
        token = body.get("access_token") if isinstance(body, dict) else None
        if not isinstance(token, str) or not token:
            raise TokenError(f"The token endpoint {self._token_url} answered without access_token.")
        lifetime = self._lifetime(body.get("expires_in"))
        self._token = token
        # A token shorter than two margins is reused for half its life, not fetched on every call.
        self._refresh_at = self._clock() + lifetime - min(REFRESH_MARGIN, lifetime / 2)

    def _lifetime(self, expires_in: object) -> float:
        """Return ``expires_in`` in seconds, or DEFAULT_LIFETIME when the server sends none."""
        if expires_in is None:
            return DEFAULT_LIFETIME
        lifetime = 0.0
        if isinstance(expires_in, int | float | str) and not isinstance(expires_in, bool):
            try:
                lifetime = float(expires_in)
            except ValueError:
                lifetime = 0.0
        if not lifetime > 0:
            raise TokenError(
                f"The token endpoint {self._token_url} answered expires_in={expires_in!r}, "
                "which is not a positive number of seconds."
            )
        return lifetime


def token_provider(settings: IcebergSettings, *, http: httpx.Client | None = None) -> TokenProvider:
    """Build the provider that ``settings`` names, with ``http`` for the OAuth2 grant."""
    if settings.auth == "oauth2":
        # load_settings guarantees the three values under oauth2.
        return OAuth2ClientCredentials(
            settings.oauth2_server_uri or "",
            client_id=settings.client_id or "",
            client_secret=settings.client_secret or "",
            http=http,
        )
    if settings.auth == "bearer":
        return StaticBearer(settings.token or "")
    return NoAuth()
