"""`portolan push --verify` against a real S3 API: the digest and the Content-Type of an object."""

from __future__ import annotations

import hashlib
import json
import sys
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli
    from tests.integration.conftest import Bucket, PutFaults

pytestmark = pytest.mark.integration

MIB = 1024 * 1024


@pytest.fixture
def scene(fault_catalog: Path, bucket: Bucket, run_cli: RunCli) -> Path:
    """Push the catalog and return one published scene."""
    run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    return next((fault_catalog / "imagery" / "scene-a").glob("*.tif"))


def key_of(bucket: Bucket, root: Path, path: Path) -> str:
    return bucket.key(path.relative_to(root).as_posix())


def read(bucket: Bucket, key: str) -> dict[str, Any]:
    response: dict[str, Any] = bucket.client.get_object(Bucket=bucket.name, Key=key)
    response["Body"] = response["Body"].read()
    return response


def verify(run_cli: RunCli, bucket: Bucket, root: Path) -> dict[str, int]:
    """Run push --verify on the imagery collection and return its counts."""
    result = run_cli(
        "push", bucket.url, "--catalog", str(root), "-c", "imagery", "--verify", "--json"
    )
    counts: dict[str, int] = json.loads(result.stdout)["data"]["verify"]
    return counts


def test_every_published_object_records_its_digest(scene: Path, bucket: Bucket) -> None:
    for key in sorted(bucket.keys()):
        response = read(bucket, key)
        assert response["Metadata"]["sha256"] == hashlib.sha256(response["Body"]).hexdigest(), key


@pytest.mark.parametrize("parts", [1, 2], ids=["single", "multipart"])
def test_same_size_wrong_bytes_upload_again(
    scene: Path, fault_catalog: Path, bucket: Bucket, run_cli: RunCli, parts: int
) -> None:
    """The size and the manifest agree, so only the digest tells the difference."""
    good = scene.read_bytes()
    if parts == 2:
        good += b"\0" * (6 * MIB)
        scene.write_bytes(good)
        run_cli("add", "--portolan-dir", str(fault_catalog), str(scene))
        good = scene.read_bytes()
        run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    key = key_of(bucket, fault_catalog, scene)
    published = read(bucket, key)
    assert ("-" in published["ETag"]) is (parts == 2)
    wrong = good[:-1] + bytes([good[-1] ^ 1])
    bucket.client.put_object(
        Bucket=bucket.name,
        Key=key,
        Body=wrong,
        ContentType=published["ContentType"],
        Metadata={"sha256": hashlib.sha256(wrong).hexdigest()},
    )

    assert verify(run_cli, bucket, fault_catalog)["mismatched"] == 1
    assert read(bucket, key)["Body"] == good
    assert verify(run_cli, bucket, fault_catalog)["mismatched"] == 0


@pytest.fixture
def mislabeled(scene: Path, fault_catalog: Path, bucket: Bucket) -> str:
    """Give the published scene an old Content-Type and headers of the publisher."""
    key = key_of(bucket, fault_catalog, scene)
    published = read(bucket, key)
    bucket.client.put_object(
        Bucket=bucket.name,
        Key=key,
        Body=published["Body"],
        ContentType="application/octet-stream",
        CacheControl="max-age=60",
        Metadata={**published["Metadata"], "owner": "survey"},
    )
    return key


def test_wrong_content_type_is_corrected_without_an_upload(
    mislabeled: str,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    fault_store: PutFaults,
) -> None:
    before = read(bucket, mislabeled)
    calls = len(fault_store.calls)

    counts = verify(run_cli, bucket, fault_catalog)

    assert (counts["type_fixed"], counts["type_unfixed"], counts["mismatched"]) == (1, 0, 0)
    assert mislabeled not in fault_store.keys()[calls:]
    after = read(bucket, mislabeled)
    assert after["ContentType"] == "image/tiff; application=geotiff; profile=cloud-optimized"
    for field in ("Body", "CacheControl", "Metadata"):
        assert after[field] == before[field]
    assert verify(run_cli, bucket, fault_catalog)["type_fixed"] == 0


def test_without_boto3_the_wrong_type_is_named_and_nothing_uploads(
    mislabeled: str,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    fault_store: PutFaults,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = read(bucket, mislabeled)
    calls = len(fault_store.calls)
    monkeypatch.setitem(sys.modules, "boto3", None)

    result = run_cli("push", bucket.url, "--catalog", str(fault_catalog), "--verify")

    assert bucket.relative(mislabeled) in result.output
    assert "portolan-cli[aws]" in result.output
    assert mislabeled not in fault_store.keys()[calls:]
    assert read(bucket, mislabeled)["ContentType"] == before["ContentType"]


def test_correction_keeps_the_object_of_a_concurrent_writer(
    mislabeled: str,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The copy carries the ETag that verify read."""
    from portolan_cli.sync import push
    from portolan_cli.sync.upload import content_type_writer

    real = content_type_writer

    def writer_after_another(store: Any) -> Any:
        bucket.second_writer(mislabeled, b"other")
        return real(store)

    monkeypatch.setattr(push, "content_type_writer", writer_after_another)
    result = run_cli("push", bucket.url, "--catalog", str(fault_catalog), "--verify", expect=None)
    assert result.exit_code == 1
    assert "cannot correct the Content-Type" in result.output
    assert read(bucket, mislabeled)["Body"] == b"other"
