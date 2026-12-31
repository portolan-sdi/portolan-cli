"""An az:// URL names a container and a path. The account comes from the environment."""

from __future__ import annotations

import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING

import pytest

from portolan_cli.sync.download import download_file
from portolan_cli.sync.upload import upload_directory
from portolan_core.errors import ConfigError
from tests.conftest import cleared_environ

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from tests.conftest import CliHarness

pytestmark = pytest.mark.integration


@pytest.fixture
def blobs() -> Iterator[dict[str, bytes]]:
    """Serve the blobs of one account on loopback, and set the environment for it."""
    held: dict[str, bytes] = {}

    def answer(handler: BaseHTTPRequestHandler) -> None:
        path = handler.path.partition("?")[0]
        sent = handler.rfile.read(int(handler.headers.get("Content-Length") or 0))
        if handler.command == "PUT":
            held[path] = sent
        found = held.get(path)
        body = found if found is not None and handler.command != "PUT" else b""
        handler.send_response(404 if found is None else 201 if handler.command == "PUT" else 200)
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("ETag", '"1"')
        handler.send_header("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
        handler.end_headers()
        if handler.command == "GET":
            handler.wfile.write(body)

    methods = {f"do_{name}": answer for name in ("GET", "HEAD", "PUT")}
    handler_type = type(
        "Handler", (BaseHTTPRequestHandler,), {**methods, "log_message": lambda *_: None}
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_type)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    with cleared_environ(
        AZURE_STORAGE_ACCOUNT_NAME="acct",
        AZURE_STORAGE_ACCOUNT_KEY="a2V5",
        AZURE_STORAGE_ENDPOINT=f"http://127.0.0.1:{server.server_port}",
        AZURE_ALLOW_HTTP="true",
    ):
        yield held
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("path", ["box", "box/a", "box/a/b", "box/a/b/"])
def test_the_first_part_of_the_url_is_the_container(
    blobs: dict[str, bytes], tmp_path: Path, path: str
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "k.txt").write_bytes(b"new")
    key = f"{path.rstrip('/')}/k.txt"

    sent = upload_directory(source, f"az://{path}")
    received = download_file(f"az://{key}", tmp_path / "back.txt")

    assert sent.success, sent.errors
    assert blobs == {f"/{key}": b"new"}
    assert received.success, received.errors
    assert (tmp_path / "back.txt").read_bytes() == b"new"


@pytest.mark.parametrize("account", [{}, {"AZURE_STORAGE_ACCOUNT_NAME": ""}])
def test_a_missing_account_names_its_variable(tmp_path: Path, account: dict[str, str]) -> None:
    (tmp_path / "k").write_bytes(b"new")
    with (
        cleared_environ(AZURE_STORAGE_ACCOUNT_KEY="a2V5", **account),
        pytest.raises(ConfigError, match="AZURE_STORAGE_ACCOUNT_NAME"),
    ):
        upload_directory(tmp_path, "az://box/a")


def test_the_emulator_needs_no_account_name(blobs: dict[str, bytes], tmp_path: Path) -> None:
    (tmp_path / "k").write_bytes(b"new")
    server = os.environ["AZURE_STORAGE_ENDPOINT"]
    with cleared_environ(AZURE_STORAGE_USE_EMULATOR="true", AZURITE_BLOB_STORAGE_URL=server):
        sent = upload_directory(tmp_path, "az://box/a")

    assert sent.success, sent.errors
    assert blobs == {"/devstoreaccount1/box/a/k": b"new"}


@pytest.mark.parametrize("command", ["push", "pull", "clone"])
def test_a_command_without_an_account_shows_a_clear_error(
    command: str,
    fault_catalog: Path,
    tmp_path: Path,
    run_cli: CliHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT_NAME", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_USE_EMULATOR", raising=False)
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_KEY", "a2V5")
    target = [str(tmp_path / "clone")] if command == "clone" else ["--catalog", str(fault_catalog)]

    result = run_cli(command, "az://box/a", *target, expect=None)

    assert result.exit_code == 1
    assert "Set AZURE_STORAGE_ACCOUNT_NAME" in result.output
    assert "Debug source" not in result.output
