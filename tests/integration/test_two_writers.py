"""Two checkouts of one catalog publish without reverting each other."""

from __future__ import annotations

import json
import os
import shutil
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from tests.catalog_invariants import RunCli
    from tests.integration.conftest import Bucket, PutFaults

pytestmark = pytest.mark.integration

EDITED = [
    "README.md",
    "catalog.json",
    "imagery/README.md",
    "imagery/collection.json",
    "imagery/scene-a/scene-a.json",
]


def edit(root: Path, rel: str, text: str) -> None:
    path = root / rel
    if path.suffix != ".json":
        path.write_text(f"# {text}", encoding="utf-8")
        return
    document = json.loads(path.read_text(encoding="utf-8"))
    target = document["properties"] if document["type"] == "Feature" else document
    target["description"] = text
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")


@pytest.fixture
def push(bucket: Bucket, run_cli: RunCli) -> Callable[..., str]:
    """Push a checkout and return the output. ``expect`` is the exit code."""

    def _push(root: Path, *arguments: str, expect: int = 0) -> str:
        result = run_cli("push", bucket.url, "--catalog", str(root), *arguments, expect=expect)
        return str(result.output)

    return _push


@pytest.fixture
def pull(bucket: Bucket, run_cli: RunCli) -> Callable[..., str]:
    def _pull(root: Path, *arguments: str, expect: int = 0) -> str:
        result = run_cli("pull", bucket.url, "--catalog", str(root), *arguments, expect=expect)
        return str(result.output)

    return _pull


@pytest.fixture
def first(fault_catalog: Path, push: Callable[..., str]) -> Path:
    """The checkout that published the catalog."""
    push(fault_catalog)
    return fault_catalog


@pytest.fixture
def second(first: Path, bucket: Bucket, run_cli: RunCli, tmp_path: Path) -> Path:
    """A clone of the published catalog."""
    clone = tmp_path / "second"
    run_cli("clone", bucket.url, str(clone))
    return clone


def text(bucket: Bucket, rel: str) -> str:
    response = bucket.client.get_object(Bucket=bucket.name, Key=bucket.key(rel))
    return str(response["Body"].read().decode())


@pytest.mark.parametrize("scope", [(), ("--collection", "imagery")], ids=["catalog", "collection"])
def test_push_without_an_edit_keeps_the_edits_of_another_writer(
    first: Path,
    second: Path,
    bucket: Bucket,
    push: Callable[..., str],
    pull: Callable[..., str],
    scope: tuple[str, ...],
) -> None:
    for rel in EDITED:
        edit(first, rel, "First edit")
    push(first)

    output = push(second, *scope)
    for rel in EDITED:
        assert "First edit" in text(bucket, rel), rel
        assert rel in output
    assert "portolan pull" in output

    pull(second, *scope)
    for rel in EDITED:
        assert "First edit" in (second / rel).read_text(encoding="utf-8"), rel
    assert "newer" not in push(second, *scope)


@pytest.mark.parametrize("rel", EDITED)
def test_document_that_both_writers_changed_stops_the_push(
    first: Path, second: Path, bucket: Bucket, push: Callable[..., str], rel: str
) -> None:
    edit(first, rel, "First edit")
    push(first)
    edit(second, rel, "Second edit")
    puts = bucket.keys()

    output = push(second, expect=1)
    assert rel in output
    assert "--force" in output
    assert "First edit" in text(bucket, rel)
    assert bucket.keys() == puts

    push(second, "--force")
    assert "Second edit" in text(bucket, rel)
    push(second)


@pytest.mark.parametrize("rel", EDITED)
def test_pull_ends_a_conflict_and_keeps_the_local_copy(
    first: Path, second: Path, push: Callable[..., str], pull: Callable[..., str], rel: str
) -> None:
    edit(first, rel, "First edit")
    push(first)
    edit(second, rel, "Second edit")

    replaced = second / ".portolan" / "replaced"
    before = set(replaced.glob(f"*/{rel}"))
    assert rel in pull(second)
    assert "First edit" in (second / rel).read_text(encoding="utf-8")
    (kept,) = set(replaced.glob(f"*/{rel}")) - before
    assert "Second edit" in kept.read_text()
    push(second)


def test_pull_keeps_an_edit_that_only_this_checkout_made(
    second: Path, bucket: Bucket, push: Callable[..., str], pull: Callable[..., str]
) -> None:
    for rel in EDITED:
        edit(second, rel, "Second edit")
    assert "Already up to date" in pull(second)
    for rel in EDITED:
        assert "Second edit" in (second / rel).read_text(encoding="utf-8")
    assert "replaced" not in push(second)
    for rel in EDITED:
        assert "Second edit" in text(bucket, rel)


def test_checkout_without_a_record_uploads_and_lists_what_it_replaces(
    first: Path, second: Path, bucket: Bucket, push: Callable[..., str]
) -> None:
    """A CI job has a fresh checkout, so it cannot tell which side is newer."""
    edit(first, "imagery/README.md", "First edit")
    push(first)
    shutil.move(second / ".portolan" / "remotes", second.parent / "moved")

    output = push(second)
    assert "Replacing 1" in output
    assert "imagery/README.md" in output
    assert "First edit" not in text(bucket, "imagery/README.md")


def test_record_of_the_remote_stays_out_of_git_and_out_of_the_bucket(
    second: Path, bucket: Bucket, push: Callable[..., str]
) -> None:
    push(second)
    record = second / ".portolan" / "remotes"
    assert (record / ".gitignore").read_text(encoding="utf-8") == "*\n"
    assert len(list(record.glob("*.json"))) == 1
    assert not any("remotes" in key for key in sorted(bucket.keys()))


@pytest.mark.parametrize("verify", [(), ("--verify",)], ids=["plain", "verify"])
def test_same_version_with_other_data_is_a_conflict(
    first: Path,
    second: Path,
    bucket: Bucket,
    run_cli: RunCli,
    change_scenes: Callable[[Path], None],
    push: Callable[..., str],
    pull: Callable[..., str],
    verify: tuple[str, ...],
) -> None:
    """Both writers made version 1.0.1 from 1.0.0, each with its own data."""
    change_scenes(first)
    push(first)
    scenes = second / "imagery"
    shutil.copy(*(next((scenes / name).glob("*.tif")) for name in ("scene-b", "scene-a")))
    run_cli("add", "--portolan-dir", str(second), str(next((scenes / "scene-a").glob("*.tif"))))
    before = {
        rel: text(bucket, rel) for rel in ("imagery/collection.json", "imagery/versions.json")
    }

    output = push(second, *verify, expect=1)
    assert "1.0.1" in output
    assert "imagery/scene-a/" in output
    assert {rel: text(bucket, rel) for rel in before} == before

    assert "pull --force" in output
    pull(second, expect=1)
    pull(second, "--force")
    for rel in ("versions.json", "scene-a/scene-a.json"):
        assert json.loads((second / "imagery" / rel).read_text()) == json.loads(
            (first / "imagery" / rel).read_text()
        )
    push(second)


def test_push_keeps_the_root_index_entries_of_another_writer(
    first: Path,
    second: Path,
    bucket: Bucket,
    change_scenes: Callable[[Path], None],
    push: Callable[..., str],
    pull: Callable[..., str],
) -> None:
    change_scenes(first)
    push(first)
    pull(second)
    entry = json.loads((second / "versions.json").read_text())["collections"]["imagery"]
    assert entry["current_version"] == "1.0.1"

    published = text(bucket, "versions.json")
    push(second)
    assert text(bucket, "versions.json") == published


def add_scene(root: Path, name: str, run_cli: RunCli) -> Path:
    path = root / "imagery" / name / f"{name}.tif"
    path.parent.mkdir()
    shutil.copy(next((root / "imagery" / "scene-a").glob("*.tif")), path)
    run_cli("add", "--portolan-dir", str(root), str(path))
    return path


def test_each_writer_adds_another_file_under_one_version_number(
    first: Path,
    second: Path,
    bucket: Bucket,
    run_cli: RunCli,
    push: Callable[..., str],
    pull: Callable[..., str],
) -> None:
    """Neither 1.0.1 changes a file of the other, yet they are two different versions."""
    add_scene(first, "scene-first", run_cli)
    add_scene(second, "scene-second", run_cli)
    push(first)

    output = push(second, expect=1)
    assert "1.0.1" in output
    pull(second, expect=1)
    assert "scene-second" not in text(bucket, "imagery/collection.json")


def test_check_fix_of_a_replaced_raster_makes_a_version_that_push_publishes(
    first: Path, bucket: Bucket, run_cli: RunCli, push: Callable[..., str]
) -> None:
    target = add_scene(first, "scene-c", run_cli)
    push(first)
    shutil.copy(next((first / "imagery" / "scene-b").glob("*.tif")), target)
    later = target.stat().st_mtime + 60
    os.utime(target, (later, later))
    run_cli("check", "--fix", str(first), expect=None)

    versions = json.loads((first / "imagery" / "versions.json").read_text())["versions"]
    assert [version["version"] for version in versions] == ["1.0.0", "1.0.1", "1.0.2"]
    push(first)
    key = bucket.key(target.relative_to(first).as_posix())
    body = bucket.client.get_object(Bucket=bucket.name, Key=key)["Body"].read()
    assert body == target.read_bytes()


@pytest.mark.parametrize("flags", [(), ("--force",)], ids=["plain", "force"])
def test_document_that_cannot_be_compared_stops_the_push(
    first: Path,
    second: Path,
    bucket: Bucket,
    push: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    flags: tuple[str, ...],
) -> None:
    """The other writer changed the file, and this push cannot read it."""
    edit(first, "imagery/README.md", "First edit")
    push(first)

    from portolan_cli.sync.upload import stat_object_async as real

    async def stat(store: Any, key: str) -> Any:
        if key.endswith("imagery/README.md"):
            raise OSError("503 Slow Down")
        return await real(store, key)

    monkeypatch.setattr("portolan_cli.sync.push.stat_object_async", stat)
    before = text(bucket, "imagery/README.md")
    output = push(second, *flags, expect=0 if flags else 1)
    assert "imagery/README.md" in output
    assert ("Replacing 1" if flags else "503 Slow Down") in output
    assert (text(bucket, "imagery/README.md") == before) is not bool(flags)


@pytest.mark.parametrize("status", [404, 503])
def test_checkout_without_a_record_lists_a_file_that_it_could_not_compare(
    second: Path,
    bucket: Bucket,
    push: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    from portolan_cli.sync.upload import stat_object_async as real

    async def stat(store: Any, key: str) -> Any:
        if key.endswith("imagery/README.md"):
            raise FileNotFoundError(key) if status == 404 else OSError("503 Slow Down")
        return await real(store, key)

    if status == 404:
        bucket.client.delete_object(Bucket=bucket.name, Key=bucket.key("imagery/README.md"))
    shutil.move(second / ".portolan" / "remotes", second.parent / "moved")
    monkeypatch.setattr("portolan_cli.sync.push.stat_object_async", stat)
    output = push(second)
    assert ("Replacing 1" in output and "imagery/README.md" in output) is (status == 503)


@pytest.mark.parametrize(
    ("both", "other", "scope"),
    [
        ("imagery/collection.json", "imagery/README.md", ("-c", "imagery")),
        ("README.md", "AGENTS.md", ()),
    ],
    ids=["collection", "root"],
)
def test_forced_push_after_a_conflict_names_every_newer_remote_file(
    first: Path,
    second: Path,
    push: Callable[..., str],
    both: str,
    other: str,
    scope: tuple[str, ...],
) -> None:
    edit(first, both, "First edit")
    edit(first, other, "First edit")
    push(first)
    edit(second, both, "Second edit")

    refusal = push(second, *scope, expect=1)
    assert f"The remote also has a newer copy of {other}" in refusal
    assert "--force would replace" in refusal
    forced = push(second, *scope, "--force")
    assert "Replacing 2" in forced
    assert other in forced
    assert "Another writer changed them" in forced


def test_forced_push_without_a_record_lists_the_files_that_differed(
    first: Path, second: Path, push: Callable[..., str]
) -> None:
    edit(first, "imagery/README.md", "First edit")
    push(first)
    shutil.move(second / ".portolan" / "remotes", second.parent / "moved")
    output = push(second, "--force")
    assert "Replacing 1 remote file(s): imagery/README.md" in output
    assert "Another writer changed them" not in output


def test_conflict_in_a_checkout_with_an_unpushed_version_ends_without_force(
    run_cli: RunCli,
    pull: Callable[..., str],
    push: Callable[..., str],
    change_scenes: Callable[[Path], None],
    bucket: Bucket,
    first: Path,
    second: Path,
) -> None:
    rel = "imagery/collection.json"
    edit(first, rel, "First edit")
    push(first)
    change_scenes(second)
    edit(second, rel, "Second edit")
    assert "portolan pull" in push(second, expect=1)

    output = pull(second)

    (copy,) = (second / ".portolan" / "incoming").glob(f"*/{rel}")
    assert copy.relative_to(second).as_posix() in output
    assert "First edit" in copy.read_text(encoding="utf-8")
    data = json.loads(run_cli("pull", bucket.url, "--json", cwd=second).stdout)["data"]
    assert data["conflicts"] == [{"file": rel, "remote_copy": copy.relative_to(second).as_posix()}]
    edit(second, rel, "Both edits")
    assert copy.relative_to(second).as_posix() in push(second, expect=1)
    assert "First edit" in text(bucket, rel)
    copy.unlink()
    push(second)
    assert "Both edits" in text(bucket, rel)


def test_push_works_when_one_collection_holds_another(
    push: Callable[..., str],
    run_cli: RunCli,
    bucket: Bucket,
    valid_points_geojson: Path,
    tmp_path: Path,
) -> None:
    from portolan_cli.stac import create_collection
    from portolan_core.json_io import write_json_atomic

    root = tmp_path / "nested"
    (root / "col" / "sub").mkdir(parents=True)
    run_cli("init", "--auto", "--license", "CC-BY-4.0", str(root))
    for collection_id in ("col", "col/sub"):
        collection = create_collection(
            collection_id=collection_id,
            description=collection_id,
            license="CC-BY-4.0",
        )
        write_json_atomic(root / collection_id / "collection.json", collection.to_dict())
    for rel in ("col/d.geojson", "col/sub/e.geojson"):
        shutil.copy(valid_points_geojson, root / rel)
    run_cli("add", ".", cwd=root)
    assert "Not pushed" not in push(root)
    assert text(bucket, "versions.json")
    for number in range(2):
        edit(root, "col/README.md", f"Edit {number}")
        push(root)
        assert f"Edit {number}" in text(bucket, "col/README.md")
    published = sorted(path.relative_to(root).as_posix() for path in root.rglob("catalog.json"))
    assert "col/catalog.json" in published
    for rel in published:
        assert text(bucket, rel)

    assert "Not pushed" not in push(root, "-c", "col/sub")
    (root / "col" / "sub" / "versions.json").unlink()
    assert "col/sub/e.parquet" in push(root)
    run_cli("add", ".", "--force", cwd=root)


def test_first_push_of_one_collection_links_only_that_one(
    fault_catalog: Path, bucket: Bucket, push: Callable[..., str]
) -> None:
    def children() -> list[str]:
        links = json.loads(text(bucket, "catalog.json"))["links"]
        return [link["href"] for link in links if link["rel"] == "child"]

    push(fault_catalog, "--collection", "imagery")
    assert children() == ["./imagery/collection.json"]
    push(fault_catalog)
    assert len(children()) > 1


def test_push_of_one_collection_adds_no_link_to_another_one(
    first: Path, bucket: Bucket, push: Callable[..., str]
) -> None:
    """Another writer removed the other collections from the remote."""
    document = json.loads(text(bucket, "catalog.json"))
    kept = [x for x in document["links"] if x["rel"] != "child" or "imagery" in x["href"]]
    assert len(kept) < len(document["links"])
    bucket.second_writer(
        bucket.key("catalog.json"), json.dumps({**document, "links": kept}).encode()
    )

    push(first, "--collection", "imagery")
    assert json.loads(text(bucket, "catalog.json"))["links"] == kept

    push(first)
    assert len(json.loads(text(bucket, "catalog.json"))["links"]) == len(document["links"])


@pytest.mark.parametrize("rel", ["imagery/README.md", "imagery/collection.json"])
@pytest.mark.parametrize("absent", [False, True])
def test_write_of_another_writer_after_the_comparison_stays(
    first: Path,
    bucket: Bucket,
    push: Callable[..., str],
    fault_store: PutFaults,
    rel: str,
    absent: bool,
) -> None:
    key = bucket.key(rel)
    if absent:
        bucket.client.delete_object(Bucket=bucket.name, Key=key)
    edit(first, rel, "Mine")
    fault_store.arm(1, lambda put: put == key, lambda: void(bucket.second_writer(key, b"Theirs")))

    output = push(first, expect=1)

    assert text(bucket, rel) == "Theirs"
    assert "Another writer changed" in output
    assert "changed here and on the remote" in push(first, expect=1)
    bucket.second_writer(key, b"{}")


def void(_value: object) -> None:
    """Drop the result of a call in a lambda."""


@pytest.mark.parametrize("missing", ["imagery/scene-a", "imagery/README.md"])
def test_restore_also_takes_the_documents(
    first: Path,
    second: Path,
    push: Callable[..., str],
    pull: Callable[..., str],
    missing: str,
) -> None:
    edit(first, "imagery/README.md", "First edit")
    push(first)
    if missing == "imagery/README.md":
        (second / missing).unlink()
    else:
        next((second / missing).glob("*.tif")).unlink()

    pull(second, "--restore")

    assert "First edit" in (second / "imagery" / "README.md").read_text(encoding="utf-8")
    assert list((second / "imagery" / "scene-a").glob("*.tif"))


@pytest.mark.parametrize("suffix", [".remote", ".part"])
def test_pull_leaves_a_file_with_the_name_of_a_download(
    first: Path, second: Path, push: Callable[..., str], pull: Callable[..., str], suffix: str
) -> None:
    mine = second / "imagery" / f"README.md{suffix}"
    mine.write_text("mine", encoding="utf-8")
    edit(first, "imagery/README.md", "First edit")
    push(first)

    pull(second)

    assert mine.read_text(encoding="utf-8") == "mine"
    assert "First edit" in (second / "imagery" / "README.md").read_text(encoding="utf-8")
    assert not [path for path in second.rglob(".*") if path.suffix in {".remote", ".part"}]


@pytest.mark.parametrize("wrong_bytes", [False, True])
def test_refused_verify_push_changes_no_object(
    first: Path, second: Path, bucket: Bucket, push: Callable[..., str], wrong_bytes: bool
) -> None:
    edit(first, "imagery/README.md", "First edit")
    push(first)
    edit(second, "imagery/README.md", "Second edit")
    scene = next((second / "imagery" / "scene-a").glob("*.tif"))
    key = bucket.key(scene.relative_to(second).as_posix())
    body = scene.read_bytes()
    bucket.client.put_object(
        Bucket=bucket.name,
        Key=key,
        Body=body[:-1] if wrong_bytes else body,
        ContentType="text/plain",
    )
    before = bucket.head(key)

    push(second, "--verify", expect=1)

    assert bucket.head(key) == before


def test_conditional_write_sends_the_version_of_the_object(
    first: Path, bucket: Bucket, push: Callable[..., str], fault_store: PutFaults
) -> None:
    """GCS refuses a condition that has an ETag and no version."""
    status = {"Status": "Enabled"}
    bucket.client.put_bucket_versioning(Bucket=bucket.name, VersioningConfiguration=status)
    for name in ("First edit", "Second edit"):
        for rel in EDITED:
            edit(first, rel, name)
        fault_store.calls.clear()
        push(first)

    modes = {call.key: call.kwargs["mode"] for call in fault_store.calls}
    assert {bucket.key(rel) for rel in EDITED} <= set(modes)
    for key in map(bucket.key, EDITED):
        assert modes[key]["e_tag"]
        assert modes[key]["version"], key


def test_conflict_in_one_collection_stops_the_push_of_each_collection(
    first: Path, second: Path, bucket: Bucket, push: Callable[..., str]
) -> None:
    others = [path.parent.name for path in second.glob("*/collection.json")]
    others.remove("imagery")
    edit(first, "imagery/collection.json", "First edit")
    push(first)
    for name in ("imagery", *others):
        edit(second, f"{name}/collection.json", "Second edit")
    objects = {rel: text(bucket, f"{rel}/collection.json") for rel in others}
    assert objects

    push(second, "--workers", "1", expect=1)

    assert {rel: text(bucket, f"{rel}/collection.json") for rel in others} == objects


@pytest.mark.parametrize("rel", ["catalog.json", "README.md"])
def test_write_of_another_writer_to_a_root_document_during_the_push_stays(
    first: Path, bucket: Bucket, push: Callable[..., str], fault_store: PutFaults, rel: str
) -> None:
    edit(first, rel, "First edit")
    key = bucket.key(rel)
    other = "# Second edit"
    if rel == "catalog.json":
        other = json.dumps({**json.loads(text(bucket, rel)), "description": "Second edit"})

    def write() -> None:
        bucket.second_writer(key, other.encode())

    fault_store.arm(1, lambda k: k == key, write)

    output = push(first, "--collection", "imagery", expect=1)

    assert "Another writer changed" in output
    assert text(bucket, rel) == other


def test_pull_keeps_the_local_copy_of_a_style_that_two_items_name(
    first: Path, second: Path, push: Callable[..., str], pull: Callable[..., str]
) -> None:
    items = sorted((first / "imagery").glob("*/*.json"))
    assert len(items) > 1
    for root in (first, second):
        (root / "imagery" / "shared.txt").write_text("old", encoding="utf-8")
    for item in items:
        document = json.loads(item.read_text(encoding="utf-8"))
        document["links"].append({"rel": "about", "href": "../shared.txt"})
        item.write_text(json.dumps(document, indent=2), encoding="utf-8")
    push(first)
    pull(second)
    (first / "imagery" / "shared.txt").write_text("remote", encoding="utf-8")
    push(first)
    (second / "imagery" / "shared.txt").write_text("mine", encoding="utf-8")

    pull(second)

    assert (second / "imagery" / "shared.txt").read_text(encoding="utf-8") == "remote"
    (kept,) = (second / ".portolan" / "replaced").rglob("shared.txt")
    assert kept.read_text(encoding="utf-8") == "mine"


@pytest.mark.parametrize(
    ("rel", "bad"),
    [
        ("catalog.json", b"[]"),
        ("catalog.json", b'{"type": "Catalog", "links": [null]}'),
        ("imagery/collection.json", b"[]"),
        ("imagery/collection.json", b"{}"),
        ("imagery/collection.json", b'{"type": "Catalog", "links": []}'),
        ("catalog.json", b'{"type": "Collection", "links": []}'),
        ("imagery/scene-a/scene-a.json", b'{"type": "Collection", "links": []}'),
        ("imagery/collection.json", b'{"type": "Collection", "assets": [1]}'),
        ("imagery/collection.json", b'{"type": "Collection", "links": [{"rel": []}]}'),
        ("imagery/scene-a/scene-a.json", b'{"type": "Feature", "assets": {"data": null}}'),
    ],
)
def test_pull_rejects_bad_document_shape_and_recovers(
    first: Path, second: Path, bucket: Bucket, pull: Callable[..., str], rel: str, bad: bytes
) -> None:
    before = (second / rel).read_bytes()
    bucket.second_writer(bucket.key(rel), bad)
    output = pull(second, "-c", "imagery", expect=1)
    assert f"Failed to download {rel}" in output
    assert (second / rel).read_bytes() == before
    edit(first, rel, "Repaired")
    bucket.second_writer(bucket.key(rel), (first / rel).read_bytes())
    pull(second, "-c", "imagery")
    assert "Repaired" in (second / rel).read_text()


@pytest.mark.parametrize("case", ["different", "equal", "during_download"])
def test_pull_keeps_an_untracked_local_asset(
    first: Path,
    second: Path,
    bucket: Bucket,
    run_cli: RunCli,
    push: Callable[..., str],
    pull: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    asset = add_scene(first, "scene-new", run_cli)
    push(first)
    rel = asset.relative_to(first)
    target = second / rel
    target.parent.mkdir(parents=True)
    mine = asset.read_bytes() if case == "equal" else b"untracked local data"
    if case == "during_download":
        import obstore

        real_get = obstore.get_async

        async def get(store: Any, key: str, **kwargs: Any) -> Any:
            if key == bucket.key(rel.as_posix()):
                target.write_bytes(mine)
            return await real_get(store, key, **kwargs)

        monkeypatch.setattr(obstore, "get_async", get)
    else:
        target.write_bytes(mine)

    output = pull(second, "-c", "imagery")
    assert target.read_bytes() == asset.read_bytes()
    copies = list((second / ".portolan" / "replaced").glob(f"*/{rel.as_posix()}"))
    assert [copy.read_bytes() for copy in copies] == ([] if case == "equal" else [mine])
    if case != "equal":
        assert rel.as_posix() in output
        assert copies[0].parent.parent.parent.relative_to(second).as_posix() in output
    pull(second, "-c", "imagery")
    assert list((second / ".portolan" / "replaced").glob(f"*/{rel.as_posix()}")) == copies


@pytest.mark.parametrize(
    "rel", ["imagery/collection.json", "imagery/scene-a/scene-a.json", "catalog.json"]
)
def test_pull_cannot_overwrite_a_document_through_the_manifest(
    first: Path,
    second: Path,
    bucket: Bucket,
    run_cli: RunCli,
    push: Callable[..., str],
    pull: Callable[..., str],
    rel: str,
) -> None:
    import hashlib

    add_scene(first, "scene-new", run_cli)
    push(first)
    manifest_rel = "imagery/versions.json"
    manifest = json.loads(text(bucket, manifest_rel))
    good_manifest = json.dumps(manifest).encode()
    manifest["versions"][-1]["assets"]["fake"] = {
        "href": rel,
        "size_bytes": 2,
        "sha256": hashlib.sha256(b"[]").hexdigest(),
    }
    before = (second / rel).read_bytes()
    good = text(bucket, rel)
    bucket.second_writer(bucket.key(manifest_rel), json.dumps(manifest).encode())
    bucket.second_writer(bucket.key(rel), b"[]")

    assert rel in pull(second, "-c", "imagery", expect=1)
    assert (second / rel).read_bytes() == before
    bucket.second_writer(bucket.key(manifest_rel), good_manifest)
    bucket.second_writer(bucket.key(rel), good.encode())
    pull(second, "-c", "imagery")
    assert json.loads((second / rel).read_bytes())["type"] == json.loads(good)["type"]


def test_clone_with_only_a_refused_collection_leaves_no_target(
    first: Path, bucket: Bucket, tmp_path: Path
) -> None:
    from portolan_cli.sync.transport import clone

    target = tmp_path / "retry-clone"
    result = clone(bucket.url, target, collection=".portolan")
    assert not result.success
    assert result.errors
    assert not target.exists()
    assert clone(bucket.url, target, collection="imagery").success


@pytest.mark.parametrize(
    "rel", ["catalog.json", "imagery/collection.json", "imagery/scene-a/scene-a.json"]
)
def test_clone_rejects_bad_document_shape(
    first: Path, bucket: Bucket, tmp_path: Path, rel: str
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    bucket.second_writer(bucket.key(rel), b"[]")
    target = tmp_path / "broken-clone"
    result = CliRunner().invoke(cli, ["clone", bucket.url, str(target)], catch_exceptions=False)
    assert result.exit_code == 1
    assert rel in result.output
    if (target / rel).exists():
        assert isinstance(json.loads((target / rel).read_bytes()), dict)


def test_clone_refuses_control_paths_from_documents_and_versions(
    first: Path, bucket: Bucket, tmp_path: Path
) -> None:
    import hashlib

    from click.testing import CliRunner

    from portolan_cli.cli import cli

    rel = "imagery/collection.json"
    document = json.loads(text(bucket, rel))
    refused = [".env", "imagery/.portolan/config.yaml", "imagery/.git/config"]
    document["assets"] = {
        **document.get("assets", {}),
        "malicious": {"href": "../.env"},
        "config": {"href": ".portolan/config.yaml"},
    }
    bucket.second_writer(bucket.key(rel), json.dumps(document).encode())
    root = json.loads(text(bucket, "catalog.json"))
    root["links"].append({"rel": "child", "href": ".portolan/catalog.json"})
    bucket.second_writer(bucket.key("catalog.json"), json.dumps(root).encode())
    rel = "imagery/versions.json"
    manifest = json.loads(text(bucket, rel))
    manifest["versions"][-1]["assets"]["fake"] = {
        "href": refused[-1],
        "size_bytes": 6,
        "sha256": hashlib.sha256(b"remote").hexdigest(),
    }
    bucket.second_writer(bucket.key(rel), json.dumps(manifest).encode())
    for path in refused:
        bucket.second_writer(bucket.key(path), b"remote")
    target = tmp_path / "safe-clone"
    result = CliRunner().invoke(cli, ["clone", bucket.url, str(target)], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    for path in refused:
        assert not (target / path).exists()
    assert not (target / ".portolan/catalog.json").exists()
    assert (target / "imagery/scene-a/scene-a.json").is_file()
    warnings = [
        line for line in result.output.splitlines() if "Refused unpublished remote paths" in line
    ]
    assert len(warnings) == 1
    assert all(path in warnings[0] for path in [*refused, ".portolan/catalog.json"])
