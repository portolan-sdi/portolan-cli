"""`portolan push --verify` against a real S3 API: the digest and the Content-Type of an object."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from datetime import UTC, datetime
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
        Tagging="team=survey",
        ContentType="application/octet-stream",
        CacheControl="max-age=60",
        ServerSideEncryption="aws:kms",
        BucketKeyEnabled=True,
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
    for field in ("Body", "CacheControl", "Metadata", "ServerSideEncryption", "BucketKeyEnabled"):
        assert after[field] == before[field]
    tags = bucket.client.get_object_tagging(Bucket=bucket.name, Key=mislabeled)["TagSet"]
    assert tags == [{"Key": "team", "Value": "survey"}]
    assert verify(run_cli, bucket, fault_catalog)["type_fixed"] == 0


@pytest.mark.parametrize(
    "lock",
    [
        {
            "ObjectLockMode": "GOVERNANCE",
            "ObjectLockRetainUntilDate": datetime(2099, 1, 1, tzinfo=UTC),
        },
        {"ObjectLockLegalHoldStatus": "ON"},
    ],
    ids=["retention", "legal-hold"],
)
def test_correction_leaves_a_locked_object(bucket: Bucket, lock: dict[str, Any]) -> None:
    """The copy is a new object version, and S3 gives it no lock."""
    from obstore.store import S3Store

    from portolan_cli.sync.upload import content_type_writer, stat_object_async

    name = f"{bucket.name}-locked"
    bucket.client.create_bucket(Bucket=name, ObjectLockEnabledForBucket=True)
    bucket.client.put_object(Bucket=name, Key="a.tif", Body=b"a", ContentType="wrong/type", **lock)
    store = S3Store(
        name,
        endpoint=bucket.client.meta.endpoint_url,
        region="us-east-1",
        access_key_id="testing",
        secret_access_key="testing",
        client_options={"allow_http": True},
        virtual_hosted_style_request=False,
    )
    write = content_type_writer(store)
    assert write is not None
    with pytest.raises(ValueError, match="Object Lock"):
        write("a.tif", "image/tiff", asyncio.run(stat_object_async(store, "a.tif")))
    assert bucket.client.head_object(Bucket=name, Key="a.tif")["ContentType"] == "wrong/type"


@pytest.mark.parametrize(
    ("retention", "hold", "copied"),
    [
        ("NoSuchObjectLockConfiguration", "InvalidRequest", True),
        ("AccessDenied", "NoSuchObjectLockConfiguration", False),
        ("NoSuchObjectLockConfiguration", "AccessDenied", False),
        ("NoSuchObjectLockConfiguration", {"LegalHold": {"Status": "ON"}}, False),
        ({"Retention": {"Mode": "COMPLIANCE"}}, "NoSuchObjectLockConfiguration", False),
    ],
)
def test_versioned_object_is_corrected_only_when_s3_says_that_it_has_no_lock(
    monkeypatch: pytest.MonkeyPatch, retention: Any, hold: Any, copied: bool
) -> None:
    """The HEAD shows no lock, because the caller may not read one."""
    from unittest.mock import Mock

    from botocore.exceptions import ClientError
    from obstore.store import S3Store

    from portolan_cli.sync.upload import ObjectStat, content_type_writer

    def answer(given: Any) -> Mock:
        if isinstance(given, dict):
            return Mock(return_value=given)
        return Mock(side_effect=ClientError({"Error": {"Code": given}}, "GetObjectRetention"))

    client = Mock(
        get_object_acl=Mock(return_value={}),
        head_object=Mock(return_value={"VersionId": "v1"}),
        get_object_retention=answer(retention),
        get_object_legal_hold=answer(hold),
    )
    monkeypatch.setattr("portolan_cli.sync.upload._s3_client", lambda _store: client)
    write = content_type_writer(S3Store("b", region="us-east-1"))
    assert write is not None
    stat = ObjectStat(size=1, etag="e", sha256=None, content_type=None)
    if copied:
        write("k", "image/tiff", stat)
    else:
        with pytest.raises((ValueError, ClientError)):
            write("k", "image/tiff", stat)
    assert client.copy_object.called is copied


def test_client_that_cannot_start_is_a_warning(
    mislabeled: str,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def no_client(_store: Any) -> Any:
        raise ValueError("Invalid endpoint: nowhere")

    monkeypatch.setattr("portolan_cli.sync.upload._s3_client", no_client)
    result = run_cli("push", bucket.url, "--catalog", str(fault_catalog), "--verify")
    assert "Invalid endpoint: nowhere" in result.output
    assert bucket.relative(mislabeled) in result.output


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
    result = run_cli("push", bucket.url, "--catalog", str(fault_catalog), "--verify")
    assert "Cannot correct the Content-Type" in result.output
    assert read(bucket, mislabeled)["Body"] == b"other"


def test_object_with_its_own_acl_stays_and_the_missing_asset_still_uploads(
    mislabeled: str, scene: Path, fault_catalog: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    """A copy resets the ACL, which would hide a public object from its readers."""
    bucket.client.put_object_acl(Bucket=bucket.name, Key=mislabeled, ACL="public-read")
    before = bucket.client.get_object_acl(Bucket=bucket.name, Key=mislabeled)["Grants"]
    missing = bucket.key("imagery/items.parquet")
    bucket.client.delete_object(Bucket=bucket.name, Key=missing)

    counts = verify(run_cli, bucket, fault_catalog)

    assert (counts["type_unfixed"], counts["type_fixed"], counts["mismatched"]) == (1, 0, 1)
    assert bucket.head(missing)["ETag"]
    after = bucket.client.get_object_acl(Bucket=bucket.name, Key=mislabeled)["Grants"]
    assert after == before


def test_object_above_the_copy_limit_stays(
    mislabeled: str,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("portolan_cli.sync.upload.COPY_SOURCE_LIMIT", 10)
    before = bucket.head(mislabeled)
    assert verify(run_cli, bucket, fault_catalog)["type_unfixed"] == 1
    assert bucket.head(mislabeled) == before


def test_copy_goes_to_the_endpoint_of_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """boto3 alone takes the endpoint_url of the default profile."""
    from obstore.store import S3Store

    from portolan_cli.sync.upload import _s3_client

    config = tmp_path / "config"
    config.write_text("[default]\nendpoint_url = https://other.example\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    for name in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    store = S3Store("b", region="us-west-2", access_key_id="a", secret_access_key="b")
    assert _s3_client(store).meta.endpoint_url == "https://s3.us-west-2.amazonaws.com"


@pytest.mark.parametrize(
    ("owner", "grantee", "custom"),
    [
        ({"ID": "me"}, {"Type": "CanonicalUser", "ID": "me"}, False),
        ({"ID": "me"}, {"Type": "CanonicalUser", "ID": "other"}, True),
        ({"ID": ""}, {"Type": "CanonicalUser"}, False),
        (
            {"ID": ""},
            {"Type": "Group", "URI": "http://acs.amazonaws.com/groups/global/AllUsers"},
            True,
        ),
        ({"ID": ""}, {"Type": "AmazonCustomerByEmail", "EmailAddress": "a@example.com"}, True),
    ],
    ids=["owner", "other-user", "minio", "group", "email"],
)
def test_only_a_grant_beyond_the_owner_is_a_custom_acl(
    owner: dict[str, str], grantee: dict[str, str], custom: bool
) -> None:
    from unittest.mock import Mock

    from portolan_cli.sync.upload import _has_custom_acl

    acl = {"Owner": owner, "Grants": [{"Grantee": grantee, "Permission": "FULL_CONTROL"}]}
    client = Mock(get_object_acl=Mock(return_value=acl))
    assert _has_custom_acl(client, "b", "k") is custom


KEPT = {
    "CacheControl": "max-age=60",
    "ContentDisposition": "inline",
    "ContentLanguage": "fr",
}


def _set_headers(bucket: Bucket, key: str) -> None:
    held = read(bucket, key)
    bucket.client.put_object(
        Bucket=bucket.name,
        Key=key,
        Body=held["Body"],
        ContentType=held["ContentType"],
        ContentEncoding="identity",
        Metadata={**held["Metadata"], "owner": "gis-team"},
        **KEPT,
    )


@pytest.mark.parametrize("large", [False, True])
def test_new_upload_keeps_the_headers_that_the_publisher_set(
    scene: Path,
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    monkeypatch: pytest.MonkeyPatch,
    large: bool,
) -> None:
    if large:
        monkeypatch.setattr("portolan_cli.sync.push.MULTIPART_THRESHOLD", 1)
    readme = fault_catalog / "imagery" / "README.md"
    paths = [
        scene,
        readme,
        fault_catalog / "imagery" / "versions.json",
        fault_catalog / "catalog.json",
    ]
    keys = [key_of(bucket, fault_catalog, path) for path in paths]
    for key in keys:
        _set_headers(bucket, key)
    before = {key: read(bucket, key)["Body"] for key in keys}

    scene.write_bytes(scene.read_bytes() + b"\0" * 16)
    run_cli("add", "--portolan-dir", str(fault_catalog), str(scene))
    readme.write_text("# New text\n", encoding="utf-8")
    catalog = json.loads((fault_catalog / "catalog.json").read_text(encoding="utf-8"))
    (fault_catalog / "catalog.json").write_text(json.dumps({**catalog, "description": "new"}))
    run_cli("push", bucket.url, "--catalog", str(fault_catalog), "--force")

    for key in keys:
        held = read(bucket, key)
        assert held["Body"] != before[key], key
        assert {name: held.get(name) for name in KEPT} == KEPT, key
        assert held["Metadata"]["owner"] == "gis-team", key
        assert held["Metadata"]["sha256"] == hashlib.sha256(held["Body"]).hexdigest(), key
        assert "ContentEncoding" not in held, key
