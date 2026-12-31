"""The endpoint line that sync reports holds no credential."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from portolan_cli.sync.upload import _resolve_s3_endpoint_settings

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "url",
    [
        "https://alice:hunter2@s3.example.test?token=private",
        "alice:hunter2@s3.example.test?token=private",
        "alice:hunter2@s3.example.test?token=private&next=https://example.test",
        "https://alice:hunter2'x@s3.example.test?token=private",
        "https://alice:hunter2@s3.example.test?token=x'private",
        "http://alice:hunter2@[s3.example.test?token=x'private",
        "https://alice:hunter2`x@s3.example.test",
        "https://alice:hunter2<x@s3.example.test",
    ],
)
def test_the_endpoint_line_holds_no_credential(url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """A password or token in AWS_ENDPOINT_URL_S3 does not reach the report."""
    monkeypatch.delenv("PORTOLAN_S3_ENDPOINT", raising=False)
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", url)
    lines: list[tuple[str, str]] = []

    endpoint, _, source = _resolve_s3_endpoint_settings(
        None, None, report=lambda level, text: lines.append((level, text))
    )

    assert endpoint is not None
    assert source == "AWS_ENDPOINT_URL_S3"
    assert "hunter2" in endpoint
    assert len(lines) == 1
    assert "hunter2" not in lines[0][1]
    assert "private" not in lines[0][1]
    assert "s3.example.test" in lines[0][1]


@pytest.mark.parametrize(
    "endpoint",
    [
        "alice:hunter2@minio.example.test:9000",
        "http://alice:hunter2@minio.example.test:9000",
        "alice:hunter2@minio.example.test:9000?next=https://example.test",
        "http://alice:hunter2'x@minio.example.test:9000",
        "http://alice:hunter2@minio.example.test:9000?token=x'hunter2",
    ],
)
def test_the_insecure_endpoint_error_holds_no_credential(endpoint: str) -> None:
    """The message, the context, and the endpoint attribute of the error hold no password."""
    from portolan_cli.sync.upload import _create_s3_store
    from portolan_core.errors import InsecureS3EndpointError

    with (
        patch("portolan_cli.sync.upload.S3Store"),
        patch(
            "portolan_cli.sync.upload._resolve_s3_credentials",
            return_value=("key", "secret", None, "us-east-1"),
        ),
        pytest.raises(InsecureS3EndpointError) as exc_info,
    ):
        _create_s3_store("s3://bucket", None, endpoint, None, False)

    error = exc_info.value
    for text in (str(error), repr(error.to_dict()), error.endpoint):
        assert "hunter2" not in text
        assert "alice" not in text
    assert error.endpoint.startswith("minio.example.test:9000")
