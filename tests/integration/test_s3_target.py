"""Every S3 client names one server, one region, and one credential source."""

from __future__ import annotations

import asyncio
import functools
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

import obstore as obs
import pytest
from hypothesis import example, given
from hypothesis import strategies as st
from obstore.store import S3Store

from portolan_cli.sync import upload
from portolan_core.errors import InsecureS3EndpointError
from tests.conftest import cleared_environ

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from tests.conftest import CliHarness

pytestmark = pytest.mark.integration

# Highest priority first. The first two take their scheme from PORTOLAN_S3_USE_SSL.
SOURCES = (
    "argument",
    "PORTOLAN_S3_ENDPOINT",
    "AWS_ENDPOINT_URL_S3",
    "AWS_ENDPOINT_URL",
    "profile",
    "AWS_ENDPOINT",
)
ENV_KEYS = {"AWS_ACCESS_KEY_ID": "envkey", "AWS_SECRET_ACCESS_KEY": "envsecret"}


class Recorder:
    """A loopback server that answers 404 and keeps the headers of each request."""

    def __init__(self) -> None:
        self.requests: list[Any] = []

        def answer(handler: BaseHTTPRequestHandler) -> None:
            self.requests.append(handler.headers)
            handler.send_response(404)
            handler.send_header("Content-Length", "0")
            handler.end_headers()

        methods = {"do_GET": answer, "do_HEAD": answer, "log_message": lambda *_: None}
        handler_type = type("Handler", (BaseHTTPRequestHandler,), methods)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler_type)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def scopes(self) -> set[tuple[str, str]]:
        """Return the access key and the region of each signature."""
        found = (
            re.search(r"Credential=(\w+)/\d+/([^/]*)/", r["Authorization"] or "")
            for r in self.requests
        )
        return {(m[1], m[2]) for m in found if m}


@pytest.fixture(scope="module")
def servers() -> Iterator[dict[str, Recorder]]:
    recorders = {source: Recorder() for source in SOURCES}
    yield recorders
    for recorder in recorders.values():
        recorder.server.shutdown()
        recorder.server.server_close()


@pytest.fixture(scope="module")
def aws_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("aws")


def head(store: Any) -> None:
    with pytest.raises(FileNotFoundError):
        obs.head(store, "k")


def boto3_url(store: Any) -> str:
    """Return the address that the boto3 client of ``store`` requests for ``k``."""
    params = {"Bucket": "demo", "Key": "k"}
    signed: str = upload._s3_client(store).generate_presigned_url("get_object", Params=params)
    return signed.partition("?")[0]


@given(
    given_sources=st.dictionaries(st.sampled_from(SOURCES), st.booleans()),
    signed=st.booleans(),
    allow_http=st.booleans(),
)
@example({"PORTOLAN_S3_ENDPOINT": True, "AWS_ENDPOINT_URL_S3": True}, False, True)
@example({"AWS_ENDPOINT": True}, True, True)
@example({"AWS_ENDPOINT_URL": True, "AWS_ENDPOINT_URL_S3": False}, True, True)
@example({"AWS_ENDPOINT_URL": True}, True, False)
@example({"AWS_ENDPOINT_URL_S3": True}, True, False)
def test_only_the_first_named_server_gets_a_request(
    servers: dict[str, Recorder],
    aws_dir: Path,
    given_sources: dict[str, bool],
    signed: bool,
    allow_http: bool,
) -> None:
    """False in ``given_sources`` means that the source holds an empty string."""
    pytest.importorskip("boto3")
    urls = {name: servers[name].url if filled else "" for name, filled in given_sources.items()}
    environment = {name: url for name, url in urls.items() if name.isupper()}
    config = aws_dir / "config"
    config.write_text(f"[default]\nendpoint_url = {urls.get('profile', '')}\n", encoding="utf-8")
    environment |= {"PORTOLAN_S3_USE_SSL": "false", "AWS_CONFIG_FILE": str(config)}
    environment["AWS_REGION"] = "us-west-2"
    environment |= ENV_KEYS if signed else {"AWS_SKIP_SIGNATURE": "true"}
    if allow_http:
        environment["AWS_ALLOW_HTTP"] = "true"
    for server in servers.values():
        server.requests.clear()
    first = next((name for name in SOURCES if urls.get(name)), None)
    accepts_keys = allow_http and first in {"AWS_ENDPOINT_URL", "AWS_ENDPOINT"}

    with cleared_environ(**environment):
        upload._boto3_credential_provider.cache_clear()
        arguments = ("s3://demo", None, urls.get("argument"), None, None)
        if first and signed and not accepts_keys:
            with pytest.raises(InsecureS3EndpointError) as refused:
                upload._create_s3_store(*arguments)
            can_opt_in = first in {"AWS_ENDPOINT_URL", "AWS_ENDPOINT"}
            assert ("AWS_ALLOW_HTTP=true" in str(refused.value)) is can_opt_in
            assert not any(server.requests for server in servers.values())
            return
        store = upload._create_s3_store(*arguments)
        expected = servers[first].url if first else ""
        assert upload.server_of(store) == expected
        assert boto3_url(store) == f"{expected or 'https://s3.us-west-2.amazonaws.com'}/demo/k"
        if first is None:
            return
        head(store)

    assert {name for name, server in servers.items() if server.requests} == {first}
    assert servers[first].scopes() == ({("envkey", "us-west-2")} if signed else set())


@pytest.mark.refused_hosts("s3.us-east-1.amazonaws.com")
@pytest.mark.parametrize("name", ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_ENDPOINT"])
def test_an_empty_endpoint_variable_is_an_absent_one(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """obstore panics on an empty address, and no ``except Exception`` catches a panic."""
    once = functools.partial(S3Store, retry_config={"max_retries": 0})
    monkeypatch.setattr(upload, "S3Store", once)
    with cleared_environ(**{name: ""}, **ENV_KEYS):
        store = upload._create_s3_store("s3://demo", None, None, None, None)
        with pytest.raises(Exception, match=r"https://s3\.us-east-1\.amazonaws\.com/demo/k"):
            obs.head(store, "k")


TOKENS = st.none() | st.sampled_from(["", "token"])


@given(
    profile=st.sampled_from([None, "default", "work", "absent"]),
    env_keys=st.booleans(),
    env_token=TOKENS,
    token_name=st.sampled_from(["AWS_SESSION_TOKEN", "AWS_TOKEN"]),
    profile_token=st.booleans(),
)
@example("work", True, "token", "AWS_SESSION_TOKEN", False)
def test_key_secret_and_token_have_one_source(
    servers: dict[str, Recorder],
    aws_dir: Path,
    profile: str | None,
    env_keys: bool,
    env_token: str | None,
    token_name: str,
    profile_token: bool,
) -> None:
    pytest.importorskip("boto3")
    sections = [
        f"[{name}]\naws_access_key_id = {name}key\naws_secret_access_key = {name}secret\n"
        + (f"aws_session_token = {name}token\n" if profile_token else "")
        for name in ("default", "work")
    ]
    credentials = aws_dir / "credentials"
    credentials.write_text("\n".join(sections), encoding="utf-8")
    server = servers["AWS_ENDPOINT_URL"]
    server.requests.clear()
    environment = {
        "AWS_ENDPOINT_URL": server.url,
        "AWS_ALLOW_HTTP": "true",
        "AWS_SHARED_CREDENTIALS_FILE": str(credentials),
        **(ENV_KEYS if env_keys else {}),
        **({} if env_token is None else {token_name: env_token and "envtoken"}),
    }
    source = "work" if profile == "work" else "env" if env_keys else "default"
    if profile == "absent" and not env_keys:
        environment["AWS_SKIP_SIGNATURE"] = "true"
        source = ""
    has_token = env_token == "token" if source == "env" else profile_token

    with cleared_environ(**environment):
        upload._boto3_credential_provider.cache_clear()
        store: Any = upload._create_s3_store("s3://demo", profile, None, None, None)
        head(store)
        client = upload._s3_client(store) if source else None

    if client is None:
        assert server.scopes() == set()
        return
    token = f"{source}token" if has_token else None
    assert server.scopes() == {(f"{source}key", "us-east-1")}
    assert {request["x-amz-security-token"] for request in server.requests} == {token}
    keys = client._request_signer._credentials
    assert (keys.access_key, keys.secret_key, keys.token) == (
        f"{source}key",
        f"{source}secret",
        token,
    )


@pytest.mark.parametrize("name", ["AWS_ENDPOINT_URL", "AWS_ENDPOINT"])
def test_the_ssl_setting_does_not_downgrade_an_https_address(name: str) -> None:
    address = {name: "https://s3.example.test", "PORTOLAN_S3_USE_SSL": "false"}
    with cleared_environ(**address, **ENV_KEYS):
        store = upload._create_s3_store("s3://demo", None, None, None, None)

    assert upload.server_of(store) == "https://s3.example.test"


@pytest.mark.parametrize(
    ("bucket", "name", "expected"),
    [
        ("demo", None, True),
        ("demo", "AWS_ENDPOINT_URL", True),
        ("demo", "AWS_ENDPOINT", True),
        ("demo", "AWS_ENDPOINT_URL_S3", False),
        ("demo", "PORTOLAN_S3_ENDPOINT", False),
        ("a.dotted.bucket", None, False),
        ("a.dotted.bucket", "AWS_ENDPOINT_URL", False),
    ],
)
def test_the_virtual_hosted_flag_applies_where_obstore_reads_it(
    bucket: str, name: str | None, expected: bool
) -> None:
    address = {name: "https://s3.example.test"} if name else {}
    with cleared_environ(**address, AWS_VIRTUAL_HOSTED_STYLE_REQUEST="true", **ENV_KEYS):
        store: Any = upload._create_s3_store(f"s3://{bucket}", None, None, None, None)

    assert (str(store.config["virtual_hosted_style_request"]).lower() == "true") is expected


def test_an_empty_variable_keeps_the_virtual_hosted_address() -> None:
    flags = {"AWS_ENDPOINT_URL": "", "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "true"}
    with cleared_environ(**flags, **ENV_KEYS):
        store: Any = upload._create_s3_store("s3://demo", None, None, None, None)

    assert "https://demo.s3.us-east-1.amazonaws.com" in store.config.values()


def test_a_profile_without_keys_reports_the_environment_keys(aws_dir: Path) -> None:
    (aws_dir / "empty").write_text("[bare]\nregion = us-west-2\n", encoding="utf-8")
    lines: list[str] = []
    files = {"AWS_CONFIG_FILE": str(aws_dir / "empty"), "AWS_SHARED_CREDENTIALS_FILE": "absent"}
    with cleared_environ(**files, **ENV_KEYS):
        upload._boto3_credential_provider.cache_clear()
        upload._create_s3_store(
            "s3://demo", "bare", None, None, None, report=lambda _level, text: lines.append(text)
        )

    assert "Credentials from the environment, not AWS profile 'bare'" in lines


def test_a_virtual_hosted_endpoint_is_the_same_for_boto3() -> None:
    pytest.importorskip("boto3")
    with cleared_environ(
        AWS_ENDPOINT_URL="https://demo.oss.example.test",
        AWS_VIRTUAL_HOSTED_STYLE_REQUEST="true",
        **ENV_KEYS,
    ):
        store = upload._create_s3_store("s3://demo", None, None, None, None)
        assert boto3_url(store) == "https://demo.oss.example.test/k"


def test_boto3_sends_nothing_when_it_cannot_name_the_same_host() -> None:
    pytest.importorskip("boto3")
    with cleared_environ(
        AWS_ENDPOINT_URL="https://cdn.example.test",
        AWS_VIRTUAL_HOSTED_STYLE_REQUEST="true",
        **ENV_KEYS,
    ):
        store = upload._create_s3_store("s3://demo", None, None, None, None)

    with pytest.raises(NotImplementedError, match=r"https://cdn\.example\.test"):
        upload.content_type_writer(store)
    with pytest.raises(NotImplementedError, match=r"https://cdn\.example\.test"):
        asyncio.run(upload.delete_object_if_match(store, "k", "etag"))


@pytest.mark.parametrize("command", ["push", "pull", "clone"])
def test_every_command_signs_for_the_portolan_region(
    command: str,
    servers: dict[str, Recorder],
    fault_catalog: Path,
    tmp_path: Path,
    run_cli: CliHarness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = servers["AWS_ENDPOINT_URL"]
    server.requests.clear()
    environment = ENV_KEYS | {"AWS_ENDPOINT_URL": server.url, "AWS_ALLOW_HTTP": "true"}
    environment |= {"AWS_REGION": "us-west-2", "PORTOLAN_REGION": "eu-central-1"}
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    target = tmp_path / "clone" if command == "clone" else "--catalog"
    rest = [] if command == "clone" else [str(fault_catalog)]

    run_cli(command, "s3://demo/c", str(target), *rest, expect=None)

    assert server.scopes() == {("envkey", "eu-central-1")}
