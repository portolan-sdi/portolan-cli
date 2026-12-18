"""The Iceberg REST stack of the e2e tests, and the helpers that inspect it through DuckDB.

The compose stack is the PR CI catalog. ``tests/iceberg/e2e/conftest.py`` holds the fixtures.
"""

from __future__ import annotations

import shutil
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pytest

from portolan_cli.backends.iceberg.auth import NoAuth, TokenProvider
from portolan_cli.backends.iceberg.rest import LoadTableResult, RestCatalog

COMPOSE_FILE = Path(__file__).parent / "iceberg" / "e2e" / "docker-compose.yml"

REST_URI = "http://localhost:8181"
S3_HOST = "localhost:9000"
S3_KEY = "rustfsadmin"
S3_SECRET = "rustfsadmin"  # the fixture's published test credential
WAREHOUSE_BUCKET = "warehouse"


@dataclass(frozen=True)
class IcebergLane:
    """One REST catalog and the S3 store behind it, with the key pair and the warehouse bucket.

    ``s3_host`` has an optional port and no scheme. ``s3_use_ssl`` carries the scheme.
    """

    name: str
    uri: str
    warehouse: str | None
    s3_host: str
    s3_use_ssl: bool
    key: str
    secret: str
    bucket: str

    def token_provider(self) -> TokenProvider:
        """Return the catalog credential. The compose stack takes none."""
        return NoAuth()


def docker_lane() -> IcebergLane:
    """Return the compose stack as a lane."""
    return IcebergLane(
        name="docker",
        uri=REST_URI,
        warehouse=None,
        s3_host=S3_HOST,
        s3_use_ssl=False,
        key=S3_KEY,
        secret=S3_SECRET,
        bucket=WAREHOUSE_BUCKET,
    )


def require_docker() -> None:
    """Skip the test when the docker binary is absent."""
    if shutil.which("docker") is None:
        pytest.skip("the e2e tests need the docker binary on PATH")


def wait_for_service(url: str, timeout: int = 60) -> None:
    """Poll a URL until it answers below 400, or raise after ``timeout`` seconds."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            response = urllib.request.urlopen(url, timeout=5)  # fixed localhost URL
            if response.status < 400:
                return
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(2)
    raise TimeoutError(f"Service at {url} not ready after {timeout}s")


def compose_up() -> None:
    """Start the compose stack and wait for both services."""
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), "up", "-d", "--wait"],
        check=True,
        timeout=120,
        capture_output=True,
    )
    wait_for_service(f"{REST_URI}/v1/config", timeout=60)
    wait_for_service(f"http://{S3_HOST}/health/live", timeout=60)


def compose_down() -> None:
    """Stop the compose stack and drop its volumes."""
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), "down", "-v"],
        check=True,
        timeout=60,
        capture_output=True,
    )


class RestAdmin:
    """Read and clean a lane's catalog through the product's REST client."""

    def __init__(self, lane: IcebergLane) -> None:
        self.lane = lane
        self.catalog = RestCatalog(lane.uri, auth=lane.token_provider(), warehouse=lane.warehouse)

    def load_table(self, namespace: str, name: str) -> LoadTableResult:
        """Return the table's metadata location, metadata, and config."""
        return self.catalog.load_table(namespace, name)

    def drop_namespace(self, namespace: str) -> None:
        """Drop every table of the namespace, with its files, then the namespace."""
        if not self.catalog.namespace_exists(namespace):
            return
        for name in self.catalog.list_tables(namespace):
            self.catalog.drop_table(namespace, name, purge=True)
        self.catalog.drop_namespace(namespace)


def warehouse_objects(lane: IcebergLane, prefix: str) -> list[str]:
    """Return the object keys under ``prefix`` in the warehouse bucket of the lane.

    DuckDB ``httpfs`` lists them with the S3 settings of the backend.
    """
    connection = duckdb.connect()
    try:
        connection.execute("LOAD httpfs")
        connection.execute(
            "CREATE SECRET lane (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', "
            "USE_SSL ?, REGION 'us-east-1')",
            [lane.key, lane.secret, lane.s3_host, lane.s3_use_ssl],
        )
        pattern = f"s3://{lane.bucket}/{prefix}**"
        rows = connection.execute("SELECT file FROM glob(?)", [pattern]).fetchall()
    finally:
        connection.close()
    head = f"s3://{lane.bucket}/"
    return sorted(str(row[0]).removeprefix(head) for row in rows)


def scan_row_count(lane: IcebergLane, metadata_location: str) -> int:
    """Return the row count of a table read by ``iceberg_scan`` from its metadata file."""
    connection = duckdb.connect()
    try:
        connection.execute("LOAD httpfs")
        connection.execute("LOAD iceberg")
        connection.execute(
            "CREATE SECRET lane (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', "
            "USE_SSL ?, REGION 'us-east-1')",
            [lane.key, lane.secret, lane.s3_host, lane.s3_use_ssl],
        )
        row = connection.execute(
            "SELECT count(*) FROM iceberg_scan(?)", [metadata_location]
        ).fetchone()
    finally:
        connection.close()
    assert row is not None
    return int(row[0])
