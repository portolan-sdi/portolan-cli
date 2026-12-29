"""A checkout that follows another writer keeps the documents of that writer."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import numpy as np
import pytest

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from tests.catalog_invariants import RunCli
    from tests.integration.conftest import Bucket

pytestmark = pytest.mark.integration

ITEM = "imagery/scene-a/scene-a.json"


def body(bucket: Bucket, rel: str) -> bytes:
    response = bucket.client.get_object(Bucket=bucket.name, Key=bucket.key(rel))
    content: bytes = response["Body"].read()
    return content


@pytest.fixture
def behind(
    fault_catalog: Path,
    bucket: Bucket,
    run_cli: RunCli,
    tmp_path: Path,
    change_scenes: Callable[[Path], None],
) -> Path:
    """A clone of version 1, after the first checkout published changed scenes and a README."""
    run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    clone = tmp_path / "clone"
    run_cli("clone", bucket.url, str(clone))
    change_scenes(fault_catalog)
    (fault_catalog / "imagery" / "README.md").write_text("from the other writer", encoding="utf-8")
    run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    return clone


@pytest.mark.parametrize("command", ["pull-push", "sync"])
def test_checkout_without_edits_follows_a_new_version(
    behind: Path, bucket: Bucket, run_cli: RunCli, command: str
) -> None:
    """The pull brings the documents too, so the push neither fails nor reverts them."""
    published = {rel: body(bucket, rel) for rel in (ITEM, "imagery/README.md")}
    if command == "sync":
        run_cli("sync", bucket.url, "--collection", "imagery", "--catalog", str(behind))
    else:
        run_cli("pull", bucket.url, "--collection", "imagery", "--catalog", str(behind))
        assert {rel: (behind / rel).read_bytes() for rel in published} == published
        run_cli("push", bucket.url, "--collection", "imagery", "--catalog", str(behind))
    assert {rel: body(bucket, rel) for rel in published} == published


def test_pull_keeps_a_copy_of_the_document_it_replaces(
    behind: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    (behind / "imagery" / "README.md").write_text("my edit", encoding="utf-8")
    result = run_cli("pull", bucket.url, "--collection", "imagery", "--catalog", str(behind))
    assert (behind / "imagery" / "README.md").read_text() == "from the other writer"
    assert "imagery/README.md" in result.output
    assert kept_readmes(behind) == ["my edit"]
    assert list(behind.rglob("*.remote")) == []


def kept_readmes(root: Path) -> list[str]:
    kept = sorted((root / ".portolan" / "replaced").glob("*/imagery/README.md"))
    return [path.read_text(encoding="utf-8") for path in kept]


@pytest.mark.parametrize("digest", [True, False], ids=["digest", "no-digest"])
def test_later_pull_keeps_the_first_copy(
    behind: Path, bucket: Bucket, run_cli: RunCli, digest: bool
) -> None:
    """An older portolan wrote no digest, so pull downloads the README to compare it."""
    arguments = ("pull", bucket.url, "--collection", "imagery", "--catalog", str(behind))
    (behind / "imagery" / "README.md").write_text("my edit", encoding="utf-8")
    run_cli(*arguments)
    if not digest:
        key = bucket.key("imagery/README.md")
        bucket.client.put_object(
            Bucket=bucket.name, Key=key, Body=body(bucket, "imagery/README.md")
        )
    manifest = json.loads(body(bucket, "imagery/versions.json"))
    manifest["versions"].append({**manifest["versions"][-1], "version": "8.0.0", "changes": []})
    manifest["current_version"] = "8.0.0"
    bucket.second_writer(bucket.key("imagery/versions.json"), json.dumps(manifest).encode())
    run_cli(*arguments)
    assert kept_readmes(behind) == ["my edit"]


def test_document_that_cannot_be_kept_stays_in_place(
    behind: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    (behind / "imagery" / "README.md").write_text("my edit", encoding="utf-8")
    replaced = behind / ".portolan" / "replaced"
    if replaced.exists():
        replaced.rename(replaced.with_name("initial-replaced"))
    replaced.write_text("a file blocks the directory", encoding="utf-8")
    arguments = ("pull", bucket.url, "--collection", "imagery", "--catalog", str(behind))
    assert run_cli(*arguments, expect=None).exit_code == 1
    assert (behind / "imagery" / "README.md").read_text() == "my edit"
    assert list(behind.rglob("*.remote")) == []
    (behind / ".portolan" / "replaced").unlink()
    run_cli(*arguments)


def test_failed_document_download_keeps_the_old_version(
    behind: Path, bucket: Bucket, run_cli: RunCli, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The next pull repeats the work, because the local versions.json did not move."""
    from portolan_cli.sync import pull

    before = json.loads((behind / "imagery" / "versions.json").read_text())["current_version"]
    arguments = ("pull", bucket.url, "--collection", "imagery", "--catalog", str(behind))

    async def fail(*_args: object, **_kwargs: object) -> None:
        raise OSError("injected")

    with monkeypatch.context() as scoped:
        scoped.setattr(pull, "stat_object_async", fail)
        assert run_cli(*arguments, expect=None).exit_code == 1
    after = json.loads((behind / "imagery" / "versions.json").read_text())["current_version"]
    assert after == before
    run_cli(*arguments)
    assert (behind / ITEM).read_bytes() == body(bucket, ITEM)


def write_striped(path: Path, crs: Any, bounds: Any, value: int = 7) -> None:
    """Write a GeoTIFF that is not a COG."""
    import rasterio
    from rasterio.transform import from_bounds

    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=700,
        height=700,
        count=1,
        dtype="uint8",
        crs=crs,
        transform=from_bounds(*bounds, 700, 700),
    ) as target:
        target.write(np.full((1, 700, 700), value, dtype="uint8"))


def test_preview_refuses_a_changed_raster_that_converts_to_a_new_file(
    fault_catalog: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    """A scene.tiff converts to scene.tif. Its own record stays old, and the real run stops."""
    scene = fault_catalog / "imagery" / "wide" / "wide.tiff"
    scene.parent.mkdir()
    write_striped(scene, "EPSG:4326", (0, 0, 1, 1))
    run_cli("add", "--portolan-dir", str(fault_catalog), str(scene))
    write_striped(scene, "EPSG:4326", (0, 0, 1, 1), value=9)

    command = ("sync", bucket.url, "--fix", "--collection", "imagery")
    for mode in (["--dry-run"], []):
        result = run_cli(*command, *mode, "--catalog", str(fault_catalog), expect=None)
        assert result.exit_code == 1, result.output
        assert "wide.tiff" in result.output

    # The error names `portolan add`, which records the changed source.
    run_cli("add", "--portolan-dir", str(fault_catalog), str(scene))
    run_cli(*command, "--catalog", str(fault_catalog))


def test_dry_run_leaves_a_stale_root_index(
    fault_catalog: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    index = fault_catalog / "versions.json"
    clean = index.read_bytes()
    data = json.loads(clean)
    data["collections"]["imagery"]["current_version"] = "0.9.0"
    index.write_text(json.dumps(data), encoding="utf-8")
    before = index.read_bytes()
    command = ("sync", bucket.url, "--fix", "--collection", "imagery", "--dry-run")
    run_cli(*command, "--catalog", str(fault_catalog))
    assert index.read_bytes() == before
    index.write_bytes(clean)


def test_sync_fix_converts_a_tracked_raster_and_pushes_it(
    fault_catalog: Path, bucket: Bucket, run_cli: RunCli
) -> None:
    """The conversion in place also updates file:size and file:checksum of the item."""
    import rasterio

    run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    scene = next((fault_catalog / "imagery" / "scene-a").glob("*.tif"))
    with rasterio.open(scene) as source:
        crs, bounds = source.crs, source.bounds
    write_striped(scene, crs, bounds)

    command = ("sync", bucket.url, "--fix", "--collection", "imagery")
    preview = run_cli(*command, "--dry-run", "--catalog", str(fault_catalog))
    assert scene.name in preview.output

    # Another changed file, which the conversion does not record, still stops the preview.
    thumbnail = next((fault_catalog / "imagery").rglob("*.thumb.jpg"))
    drawn = thumbnail.read_bytes()
    thumbnail.write_bytes(drawn + b"x")
    refused = run_cli(*command, "--dry-run", "--catalog", str(fault_catalog), expect=None)
    assert refused.exit_code == 1
    assert thumbnail.name in refused.output
    thumbnail.write_bytes(drawn)

    run_cli(*command, "--catalog", str(fault_catalog))

    item = json.loads(body(bucket, ITEM))
    sizes = [asset["file:size"] for asset in item["assets"].values() if "tif" in asset["href"]]
    assert sizes == [len(body(bucket, scene.relative_to(fault_catalog).as_posix()))]
    versions = json.loads(body(bucket, "imagery/versions.json"))["versions"]
    assert [version["version"] for version in versions] == ["1.0.0", "1.0.1"]


def test_items_of_a_catalog_inside_a_collection_push_and_clone(
    fault_catalog: Path, bucket: Bucket, run_cli: RunCli, tmp_path: Path
) -> None:
    """A collection can group its items under a child catalog, and that catalog can hold another."""
    imagery = fault_catalog / "imagery"
    collection = json.loads((imagery / "collection.json").read_text(encoding="utf-8"))
    links = [link for link in collection["links"] if link["rel"] != "item"]
    links.append({"rel": "child", "href": "./years/catalog.json", "type": "application/json"})
    (imagery / "collection.json").write_text(json.dumps({**collection, "links": links}))
    scenes = [{"rel": "item", "href": f"../../{s}/{s}.json"} for s in ("scene-a", "scene-b")]
    for rel, below in (
        ("years/catalog.json", [{"rel": "child", "href": "./2024/catalog.json"}]),
        ("years/2024/catalog.json", scenes),
    ):
        path = imagery / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        document = {
            "type": "Catalog",
            "stac_version": "1.1.0",
            "id": path.parent.name,
            "description": "Scenes of one period",
            "links": below,
        }
        path.write_text(json.dumps(document), encoding="utf-8")
    (imagery / "years" / "README.md").write_text("# Years", encoding="utf-8")
    documents = [
        "imagery/years/README.md",
        ITEM,
        "imagery/years/catalog.json",
        "imagery/years/2024/catalog.json",
    ]

    run_cli("push", bucket.url, "--catalog", str(fault_catalog))
    for rel in documents:
        assert body(bucket, rel) == (fault_catalog / rel).read_bytes()

    clone = tmp_path / "clone"
    run_cli("clone", bucket.url, str(clone))
    for rel in documents:
        assert (clone / rel).read_bytes() == (fault_catalog / rel).read_bytes()
