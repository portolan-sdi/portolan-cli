"""A REST client for the catalog commits DuckDB has no SQL for: properties, tags, rollback, expiry.

Reads retry on transient errors. A commit never retries, and a 401 refreshes the token once.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

from portolan_cli.api import RetryConfig, is_transient_status, retry_with_backoff

if TYPE_CHECKING:
    from portolan_cli.backends.iceberg.auth import TokenProvider

#: The ``loadTable`` header that asks the catalog for a storage credential.
VENDED_CREDENTIALS_HEADER = "X-Iceberg-Access-Delegation"


class RestCatalogError(RuntimeError):
    """The catalog answered with an error status, or did not answer."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class NoSuchTableError(RestCatalogError):
    """The table does not exist in the catalog."""


class CommitConflictError(RestCatalogError):
    """A requirement failed. Another writer committed first."""


@dataclass(frozen=True)
class LoadTableResult:
    """The ``loadTable`` response: where the metadata is, and what it says."""

    metadata_location: str
    metadata: dict[str, Any]
    config: dict[str, str]


# These errors happen before the server receives the request, so a retry cannot apply it twice.
_NOT_SENT_ERRORS = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)


class _TransientStatusError(Exception):
    """A response with a transient status, raised so the retry helper sees it."""

    def __init__(self, response: httpx.Response) -> None:
        super().__init__(str(response.status_code))
        self.response = response


def _server_text(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(body, dict):
        error = body.get("error")
        if isinstance(error, dict) and isinstance(error.get("message"), str):
            return str(error["message"])[:200]
    return response.text[:200]


class RestCatalog:
    """One REST catalog at ``base_url``, reached with the ``auth`` credential.

    ``warehouse`` goes to ``GET /v1/config``. Reads retry by ``retry``, three attempts by default.
    """

    def __init__(
        self,
        base_url: str,
        *,
        auth: TokenProvider,
        warehouse: str | None = None,
        http: httpx.Client | None = None,
        retry: RetryConfig | None = None,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._auth = auth
        self._warehouse = warehouse
        self._http = http or httpx.Client(timeout=30.0)
        self._retry = retry or RetryConfig(max_attempts=3, initial_delay=1.0)
        self._config: dict[str, Any] | None = None

    # ---------------------------------------------------------------- transport

    def _send(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, str] | None,
        json_body: dict[str, Any] | None,
        headers: dict[str, str] | None,
    ) -> httpx.Response:
        """Send once, with one more try after a 401 that a fresh token may fix."""
        response = self._http.request(
            method,
            self._base + path,
            params=params,
            json=json_body,
            headers={**self._auth.headers(), **(headers or {})},
        )
        if response.status_code == httpx.codes.UNAUTHORIZED:
            invalidate = getattr(self._auth, "invalidate", None)
            if callable(invalidate):
                invalidate()
            response = self._http.request(
                method,
                self._base + path,
                params=params,
                json=json_body,
                headers={**self._auth.headers(), **(headers or {})},
            )
        return response

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        retry_transient: bool = True,
    ) -> httpx.Response:
        def attempt() -> httpx.Response:
            response = self._send(method, path, params=params, json_body=json_body, headers=headers)
            if retry_transient and is_transient_status(response.status_code):
                raise _TransientStatusError(response)
            return response

        retry_on = (
            (_TransientStatusError, httpx.TransportError) if retry_transient else _NOT_SENT_ERRORS
        )
        try:
            result = retry_with_backoff(attempt, self._retry, retry_on=retry_on)
        except httpx.TransportError as exc:
            raise RestCatalogError(
                f"{method} {path} failed after the request was sent, so it may have been "
                f"applied: {exc}"
            ) from exc
        if result.success:
            return result.value  # type: ignore[return-value]
        if isinstance(result.error, _TransientStatusError):
            return result.error.response
        raise RestCatalogError(f"{method} {path} failed: {result.error}") from result.error

    @staticmethod
    def _fail(method: str, path: str, response: httpx.Response) -> RestCatalogError:
        return RestCatalogError(
            f"{method} {path} returned {response.status_code}: {_server_text(response)}",
            status=response.status_code,
        )

    # ---------------------------------------------------------------- paths

    def config(self) -> dict[str, Any]:
        """Return ``GET /v1/config``, read once per client."""
        if self._config is None:
            params = {"warehouse": self._warehouse} if self._warehouse else None
            response = self._request("GET", "/v1/config", params=params)
            if response.status_code != httpx.codes.OK:
                raise self._fail("GET", "/v1/config", response)
            body = response.json()
            self._config = body if isinstance(body, dict) else {}
        return self._config

    @property
    def prefix(self) -> str:
        """The path prefix the catalog puts between ``/v1/`` and ``namespaces``."""
        config = self.config()
        for key in ("overrides", "defaults"):
            section = config.get(key)
            if isinstance(section, dict) and section.get("prefix"):
                return str(section["prefix"])
        return ""

    def _path(self, tail: str) -> str:
        prefix = self.prefix
        return f"/v1/{prefix}/{tail}" if prefix else f"/v1/{tail}"

    @staticmethod
    def _encode(part: str) -> str:
        return quote(part, safe="")

    def _namespace_path(self, namespace: str) -> str:
        return self._path(f"namespaces/{self._encode(namespace)}")

    def _table_path(self, namespace: str, name: str) -> str:
        return self._path(f"namespaces/{self._encode(namespace)}/tables/{self._encode(name)}")

    # ---------------------------------------------------------------- namespaces

    def _exists(self, path: str) -> bool:
        """Return whether a HEAD on ``path`` finds the resource."""
        response = self._request("HEAD", path)
        if response.status_code in (httpx.codes.OK, httpx.codes.NO_CONTENT):
            return True
        if response.status_code == httpx.codes.NOT_FOUND:
            return False
        raise self._fail("HEAD", path, response)

    def namespace_exists(self, namespace: str) -> bool:
        """Return whether the namespace exists."""
        return self._exists(self._namespace_path(namespace))

    def create_namespace(self, namespace: str) -> None:
        """Create the namespace. One that exists already is fine."""
        path = self._path("namespaces")
        response = self._request(
            "POST", path, json_body={"namespace": [namespace], "properties": {}}
        )
        if response.status_code == httpx.codes.CONFLICT:
            return
        if response.status_code >= httpx.codes.BAD_REQUEST:
            raise self._fail("POST", path, response)

    def drop_namespace(self, namespace: str) -> None:
        """Drop an empty namespace."""
        path = self._namespace_path(namespace)
        response = self._request("DELETE", path)
        if response.status_code >= httpx.codes.BAD_REQUEST:
            raise self._fail("DELETE", path, response)

    # ---------------------------------------------------------------- tables

    def table_exists(self, namespace: str, name: str) -> bool:
        """Return whether the table exists."""
        return self._exists(self._table_path(namespace, name))

    def list_tables(self, namespace: str) -> list[str]:
        """Return the table names of the namespace, first page."""
        path = self._path(f"namespaces/{self._encode(namespace)}/tables")
        response = self._request("GET", path)
        if response.status_code != httpx.codes.OK:
            raise self._fail("GET", path, response)
        identifiers = response.json().get("identifiers", [])
        return [str(entry["name"]) for entry in identifiers]

    def load_table(
        self, namespace: str, name: str, *, vended_credentials: bool = False
    ) -> LoadTableResult:
        """Return the metadata location, metadata and config of the table, or raise NoSuchTableError.

        ``vended_credentials`` asks for a table credential, in ``config`` under ``s3.*`` or ``gcs.*``.
        """
        path = self._table_path(namespace, name)
        headers = {VENDED_CREDENTIALS_HEADER: "vended-credentials"} if vended_credentials else None
        response = self._request("GET", path, headers=headers)
        return self._table_result("GET", path, response, namespace, name)

    def commit_table(
        self,
        namespace: str,
        name: str,
        *,
        requirements: list[dict[str, Any]],
        updates: list[dict[str, Any]],
    ) -> LoadTableResult:
        """Commit metadata updates guarded by requirements, once and with no retry.

        A 409 raises CommitConflictError. A commit may land despite a 5xx, so the caller reloads.
        """
        path = self._table_path(namespace, name)
        response = self._request(
            "POST",
            path,
            json_body={"requirements": requirements, "updates": updates},
            retry_transient=False,
        )
        if response.status_code == httpx.codes.CONFLICT:
            raise CommitConflictError(
                f"Another writer committed to {namespace}.{name} first: {_server_text(response)}",
                status=409,
            )
        return self._table_result("POST", path, response, namespace, name)

    def drop_table(self, namespace: str, name: str, *, purge: bool = False) -> None:
        """Drop the table. With ``purge``, ask the catalog to delete its files too."""
        path = self._table_path(namespace, name)
        params = {"purgeRequested": "true"} if purge else None
        response = self._request("DELETE", path, params=params)
        if response.status_code >= httpx.codes.BAD_REQUEST:
            raise self._fail("DELETE", path, response)

    def _table_result(
        self, method: str, path: str, response: httpx.Response, namespace: str, name: str
    ) -> LoadTableResult:
        """Turn a table response into a result, or raise for 404 and any other error."""
        if response.status_code == httpx.codes.NOT_FOUND:
            raise NoSuchTableError(
                f"Table {namespace}.{name} does not exist in {self._base}", status=404
            )
        if response.status_code != httpx.codes.OK:
            raise self._fail(method, path, response)
        return self._loaded(response.json())

    @staticmethod
    def _loaded(body: dict[str, Any]) -> LoadTableResult:
        config = body.get("config") or {}
        return LoadTableResult(
            metadata_location=str(body["metadata-location"]),
            metadata=dict(body["metadata"]),
            config={str(key): str(value) for key, value in config.items()},
        )
