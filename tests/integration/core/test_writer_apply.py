"""Apply a portolan-core write plan to real sinks, then validate the result."""

from __future__ import annotations

import asyncio
import json
import os
import re
import stat
import subprocess
import sys
import threading
from typing import TYPE_CHECKING, Any

import obstore
import pytest
from obstore.store import LocalStore, MemoryStore
from rashid_core.api import ValidationOptions, validate

from portolan_core import writer
from portolan_core.writer import (
    DeleteOperation,
    LocalSink,
    ObstoreSink,
    PutOperation,
    WritePlan,
    apply_plan,
    apply_plan_async,
    plan_catalog,
)
from tests.support.core_catalog import (
    GOLDEN_DIR,
    golden_documentation,
    golden_documents,
    golden_files,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

pytestmark = pytest.mark.integration


def _plan(prior_managed_keys: Sequence[str] = (), key_prefix: str = "") -> WritePlan:
    return plan_catalog(
        golden_documents(),
        golden_documentation(),
        prior_managed_keys=prior_managed_keys,
        key_prefix=key_prefix,
    )


def _tree(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def test_git_checks_out_the_golden_files_with_lf_line_endings() -> None:
    """The writer writes LF. A CRLF checkout on Windows would break each byte comparison."""
    files = sorted(str(path) for path in GOLDEN_DIR.rglob("*") if path.is_file())
    result = subprocess.run(
        ["git", "check-attr", "eol", "--", *files],
        cwd=GOLDEN_DIR,
        capture_output=True,
        text=True,
        check=True,
    )

    eol = {line.rpartition(": ")[2] for line in result.stdout.splitlines()}
    assert len(result.stdout.splitlines()) == len(files)
    assert eol == {"lf"}


def test_local_sink_writes_the_golden_catalog(tmp_path: Path) -> None:
    apply_plan(_plan(), LocalSink(tmp_path))

    assert _tree(tmp_path) == golden_files()


def test_pystac_loads_an_item_in_a_partition_directory(tmp_path: Path) -> None:
    import copy

    import pystac

    documents = golden_documents()
    north = "environment/air-quality/station-north/station-north.json"
    item = copy.deepcopy(documents[north])
    item["id"] = "quadkey_prefix=00"
    key = "environment/air-quality/quadkey_prefix=00/quadkey_prefix=00.json"
    documents[key] = item

    apply_plan(plan_catalog(documents, golden_documentation()), LocalSink(tmp_path))

    collection = json.loads((tmp_path / "environment/air-quality/collection.json").read_text())
    hrefs = [link["href"] for link in collection["links"] if link["rel"] == "item"]
    assert "./quadkey_prefix=00/quadkey_prefix=00.json" in hrefs
    # pystac reads a local href as literal text, so it loads only an href with no escape.
    loaded = pystac.Collection.from_file(str(tmp_path / "environment/air-quality/collection.json"))
    (link,) = [link for link in loaded.get_item_links() if "quadkey_prefix" in link.href]
    target = link.resolve_stac_object().target
    assert isinstance(target, pystac.Item)
    assert target.id == "quadkey_prefix=00"


def test_local_sink_deletes_prior_managed_keys(tmp_path: Path) -> None:
    stale = tmp_path / "removed" / "collection.json"
    stale.parent.mkdir()
    stale.write_text("{}", encoding="utf-8")
    data = tmp_path / "removed" / "data.parquet"
    data.write_bytes(b"PAR1")

    apply_plan(
        _plan(prior_managed_keys=["removed/collection.json", "removed/README.md"]),
        LocalSink(tmp_path),
    )

    assert not stale.exists()
    assert data.read_bytes() == b"PAR1"


def test_local_sink_deletes_a_symlink_and_not_its_target(tmp_path: Path) -> None:
    data = tmp_path / "data.parquet"
    data.write_bytes(b"PAR1")
    (tmp_path / "old.json").symlink_to(data)

    LocalSink(tmp_path).delete("old.json")

    assert not (tmp_path / "old.json").is_symlink()
    assert data.read_bytes() == b"PAR1"


def test_local_sink_replaces_a_symlink_and_not_its_target(tmp_path: Path) -> None:
    data = tmp_path / "data.parquet"
    data.write_bytes(b"PAR1")
    (tmp_path / "old.json").symlink_to(data)

    LocalSink(tmp_path).put("old.json", b"{}", "application/json")

    assert not (tmp_path / "old.json").is_symlink()
    assert (tmp_path / "old.json").read_bytes() == b"{}"
    assert data.read_bytes() == b"PAR1"


posix_modes = pytest.mark.skipif(
    sys.platform == "win32", reason="Windows keeps a read-only flag, not POSIX permission bits"
)


@posix_modes
def test_local_sink_keeps_the_mode_of_a_replaced_file(tmp_path: Path) -> None:
    target = tmp_path / "catalog.json"
    target.write_bytes(b"{}")
    target.chmod(0o644)

    LocalSink(tmp_path).put("catalog.json", b"{ }", "application/json")

    assert stat.S_IMODE(target.stat().st_mode) == 0o644


@posix_modes
def test_local_sink_never_creates_a_temporary_copy_wider_than_a_private_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "catalog.json"
    target.write_bytes(b"{}")
    target.chmod(0o600)
    modes: list[int] = []
    real_open = os.open

    def spy(path: str | os.PathLike[str], flags: int, mode: int = 0o777, **kwargs: Any) -> int:
        if flags & os.O_CREAT:
            modes.append(mode)
        return real_open(path, flags, mode, **kwargs)

    monkeypatch.setattr(os, "open", spy)
    LocalSink(tmp_path).put("catalog.json", b"{ }", "application/json")

    assert modes == [0o600]
    assert stat.S_IMODE(target.stat().st_mode) == 0o600


def test_local_sink_writes_a_file_name_near_the_length_limit(tmp_path: Path) -> None:
    name = "a" * 245 + ".json"  # 250 bytes, under the 255-byte limit of common file systems

    LocalSink(tmp_path).put(name, b"{}", "application/json")

    assert (tmp_path / name).read_bytes() == b"{}"
    assert [path.name for path in tmp_path.iterdir()] == [name]


@posix_modes
def test_local_sink_gives_a_new_file_the_umask_default_mode(tmp_path: Path) -> None:
    umask = os.umask(0o022)
    try:
        LocalSink(tmp_path).put("catalog.json", b"{}", "application/json")
    finally:
        os.umask(umask)

    assert stat.S_IMODE((tmp_path / "catalog.json").stat().st_mode) == 0o644


def test_local_sink_refuses_a_key_outside_its_root(tmp_path: Path) -> None:
    plan = WritePlan(operations=(PutOperation("../escape.json", b"{}", "application/json"),))

    with pytest.raises(ValueError, match=r"escape.json"):
        apply_plan(plan, LocalSink(tmp_path / "root"))
    assert not (tmp_path / "escape.json").exists()


def test_obstore_sink_writes_the_golden_catalog_to_a_memory_store() -> None:
    store = MemoryStore()

    apply_plan(_plan(key_prefix="catalogs/demo"), ObstoreSink(store))

    listed = sorted(meta["path"] for batch in obstore.list(store) for meta in batch)
    assert listed == sorted(f"catalogs/demo/{key}" for key in golden_files())
    for key, expected in golden_files().items():
        assert bytes(obstore.get(store, f"catalogs/demo/{key}").bytes()) == expected


def test_obstore_sink_sets_the_content_type(tmp_path: Path) -> None:
    store = MemoryStore()

    apply_plan(_plan(), ObstoreSink(store))

    result = obstore.get(store, "environment/air-quality/station-north/station-north.json")
    assert result.attributes["Content-Type"] == "application/geo+json"


def test_obstore_sink_deletes_on_a_local_store_and_tolerates_a_missing_key(
    tmp_path: Path,
) -> None:
    store = LocalStore(tmp_path)
    obstore.put(store, "removed/collection.json", b"{}")  # test setup

    apply_plan(
        _plan(prior_managed_keys=["removed/collection.json", "never/written.json"]),
        ObstoreSink(store),
    )

    assert not (tmp_path / "removed" / "collection.json").exists()
    assert _tree(tmp_path) == golden_files()


def _delete(sink: ObstoreSink, key: str) -> None:
    sink.delete(key)


def _delete_async(sink: ObstoreSink, key: str) -> None:
    asyncio.run(sink.delete_async(key))


@pytest.mark.parametrize("delete", [_delete, _delete_async], ids=["sync", "async"])
def test_obstore_sink_raises_when_a_404_leaves_the_object_in_place(
    monkeypatch: pytest.MonkeyPatch, delete: Callable[[ObstoreSink, str], None]
) -> None:
    # The Source Cooperative proxy answers a bulk delete on an account with
    # 404 NoSuchBucket. obstore reports that 404 as FileNotFoundError.
    store = MemoryStore()
    obstore.put(store, "parks/collection.json", b"{}")  # test setup

    def bucket_not_found(*_args: object, **_kwargs: object) -> None:
        raise FileNotFoundError("NoSuchBucket")

    monkeypatch.setattr(obstore, "delete", bucket_not_found)

    message = "delete of 'parks/collection.json' got a 404, but the object stays: NoSuchBucket"
    with pytest.raises(OSError, match=re.escape(message)) as raised:
        delete(ObstoreSink(store), "parks/collection.json")
    assert type(raised.value) is OSError
    delete(ObstoreSink(store), "never/written.json")


def test_the_validator_accepts_the_written_catalog(tmp_path: Path) -> None:
    apply_plan(_plan(), LocalSink(tmp_path))

    result = subprocess.run(
        [sys.executable, "-m", "rashid_core", "check", "--no-data", "--json", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    report = json.loads(result.stdout)
    errors = [f for f in report["findings"] if f["severity"] == "error"]
    in_process = validate(tmp_path, options=ValidationOptions(data=False))

    assert errors == []
    assert result.returncode == 0, result.stderr
    assert in_process.errors == []
    assert sorted(f["rule_id"] for f in report["findings"]) == sorted(
        f.rule_id for f in in_process.findings
    )


def test_a_written_style_resolves_and_the_validator_accepts_the_catalog(tmp_path: Path) -> None:
    documents = golden_documents()
    documents["boundaries/collection.json"]["assets"]["style"] = {
        "href": "./styles/default.json",
        "type": "application/vnd.mapbox.style+json",
        "roles": ["style", "default"],
        "title": "Default style",
    }
    style = {"version": 8, "name": "Boundaries", "sources": {}, "layers": []}
    documents["boundaries/styles/default.json"] = style

    apply_plan(plan_catalog(documents, golden_documentation()), LocalSink(tmp_path))

    report = validate(tmp_path, options=ValidationOptions(data=False))
    written = json.loads((tmp_path / "boundaries" / "styles" / "default.json").read_bytes())
    assert written == style
    assert [(f.rule_id, f.path) for f in report.errors] == []


def test_obstore_sink_adds_its_attributes_and_the_media_type_wins() -> None:
    store = MemoryStore()
    attributes = {"Cache-Control": "max-age=60", "Content-Type": "text/plain"}

    apply_plan(_plan(), ObstoreSink(store, attributes=attributes))

    assert obstore.get(store, "catalog.json").attributes == {
        "Cache-Control": "max-age=60",
        "Content-Type": "application/json",
    }


def test_obstore_sink_gives_a_local_store_no_attributes(tmp_path: Path) -> None:
    sink = ObstoreSink(LocalStore(tmp_path), attributes={"Cache-Control": "max-age=60"})

    apply_plan(_plan(), sink)

    assert _tree(tmp_path) == golden_files()


def test_obstore_sink_async_writes_the_golden_catalog_with_its_attributes() -> None:
    store = MemoryStore()
    obstore.put(store, "removed/collection.json", b"{}")  # test setup
    plan = _plan(prior_managed_keys=["removed/collection.json"])

    asyncio.run(
        apply_plan_async(plan, ObstoreSink(store, attributes={"Cache-Control": "no-cache"}))
    )

    listed = sorted(meta["path"] for batch in obstore.list(store) for meta in batch)
    assert listed == sorted(golden_files())
    result = obstore.get(store, "catalog.json")
    assert bytes(result.bytes()) == golden_files()["catalog.json"]
    assert result.attributes == {"Cache-Control": "no-cache", "Content-Type": "application/json"}


def test_obstore_sink_async_calls_the_sync_api_off_the_event_loop_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = MemoryStore()
    obstore.put(store, "removed/collection.json", b"{}")  # test setup
    plan = _plan(prior_managed_keys=["removed/collection.json"])
    threads: list[tuple[str, int]] = []
    real_put, real_delete = obstore.put, obstore.delete

    def put(*args: Any, **kwargs: Any) -> Any:
        threads.append(("put", threading.get_ident()))
        return real_put(*args, **kwargs)

    def delete(*args: Any, **kwargs: Any) -> Any:
        threads.append(("delete", threading.get_ident()))
        return real_delete(*args, **kwargs)

    async def no_future(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("ObstoreSink awaited an obstore future")

    monkeypatch.setattr(obstore, "put", put)
    monkeypatch.setattr(obstore, "delete", delete)
    for name in ("put_async", "delete_async", "head_async"):
        monkeypatch.setattr(obstore, name, no_future)

    asyncio.run(apply_plan_async(plan, ObstoreSink(store)))

    assert [call for call, _ in threads] == [
        "delete" if isinstance(op, DeleteOperation) else "put" for op in plan.operations
    ]
    assert threading.get_ident() not in {thread for _, thread in threads}
    listed = sorted(meta["path"] for batch in obstore.list(store) for meta in batch)
    assert listed == sorted(golden_files())


def test_a_custom_async_sink_receives_the_operations_in_plan_order() -> None:
    calls: list[tuple[str, str]] = []

    class RecordingSink:
        async def put_async(self, key: str, content: bytes, media_type: str) -> None:
            await asyncio.sleep(0)
            calls.append(("put", key))

        async def delete_async(self, key: str) -> None:
            calls.append(("delete", key))

    plan = _plan(prior_managed_keys=["old/collection.json"])
    asyncio.run(apply_plan_async(plan, RecordingSink()))

    assert calls == [
        ("delete" if isinstance(op, DeleteOperation) else "put", op.key) for op in plan.operations
    ]
    assert calls[-1] == ("delete", "old/collection.json")


# The sinks prune empty directories only behind the gate that the writer uses.
prunes = pytest.mark.skipif(
    not writer._SAFE_WALK, reason="no safe walk with dir_fd, so the sinks keep empty directories"
)


@prunes
def test_local_sink_removes_empty_directories_up_to_the_root(tmp_path: Path) -> None:
    root = tmp_path / "root"
    apply_plan(_plan(), LocalSink(root))
    (root / "environment" / "air-quality" / "thumbnail.png").write_bytes(b"PNG")
    item = "environment/air-quality/station-north/station-north.json"

    LocalSink(root).delete(item)
    LocalSink(root).delete("environment/air-quality/collection.json")

    assert not (root / "environment" / "air-quality" / "station-north").exists()
    assert (root / "environment" / "air-quality" / "thumbnail.png").read_bytes() == b"PNG"
    for key in sorted(golden_files()):
        LocalSink(root).delete(key)
    assert sorted(p.relative_to(root).as_posix() for p in root.rglob("*")) == [
        "environment",
        "environment/air-quality",
        "environment/air-quality/thumbnail.png",
    ]


@prunes
def test_obstore_sink_removes_empty_directories_of_a_local_store(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    plan = _plan()
    apply_plan(plan, ObstoreSink(store))
    (tmp_path / "boundaries" / "boundaries.parquet").write_bytes(b"PAR1")
    deletes = WritePlan(operations=tuple(DeleteOperation(key) for key in sorted(golden_files())))

    apply_plan(deletes, ObstoreSink(store))
    after_sync = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*"))
    apply_plan(plan, ObstoreSink(store))
    asyncio.run(apply_plan_async(deletes, ObstoreSink(store)))

    expected = ["boundaries", "boundaries/boundaries.parquet"]
    assert after_sync == expected
    assert sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*")) == expected
    assert tmp_path.is_dir()


def _outside(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    (outside / "empty").mkdir(parents=True)
    return root, outside


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_obstore_sink_prunes_no_directory_behind_a_symlink(tmp_path: Path, mode: str) -> None:
    root, outside = _outside(tmp_path)
    (root / "link").symlink_to(outside, target_is_directory=True)
    sink = ObstoreSink(LocalStore(root))

    if mode == "sync":
        sink.delete("link/empty/missing.json")
    else:
        asyncio.run(sink.delete_async("link/empty/missing.json"))

    assert (outside / "empty").is_dir()


def _swap_link(root: Path, outside: Path) -> None:
    (root / "link").rename(root / "old-link")
    (root / "link").symlink_to(outside, target_is_directory=True)


@prunes
def test_local_sink_prunes_no_directory_when_a_parent_turns_into_a_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, outside = _outside(tmp_path)
    (root / "link" / "empty").mkdir(parents=True)
    (root / "link" / "empty" / "item.json").write_text("{}")
    unlink = os.unlink

    def unlink_then_swap(path: Any, *args: Any, **kwargs: Any) -> None:
        unlink(path, *args, **kwargs)
        if os.fspath(path).endswith("item.json"):
            _swap_link(root, outside)

    monkeypatch.setattr(os, "unlink", unlink_then_swap)
    LocalSink(root).delete("link/empty/item.json")

    assert (outside / "empty").is_dir()


@prunes
@pytest.mark.parametrize("operation", ["put", "delete"])
def test_local_sink_touches_no_file_outside_when_a_parent_turns_into_a_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    root, outside = _outside(tmp_path)
    (root / "link" / "empty").mkdir(parents=True)
    (outside / "empty" / "item.json").write_text("outside")
    resolve = LocalSink._path

    def resolve_then_swap(sink: LocalSink, key: str) -> Path:
        path = resolve(sink, key)
        _swap_link(root, outside)
        return path

    monkeypatch.setattr(LocalSink, "_path", resolve_then_swap)
    sink = LocalSink(root)
    act = {
        "put": lambda: sink.put("link/empty/item.json", b"inside", "application/json"),
        "delete": lambda: sink.delete("link/empty/item.json"),
    }[operation]
    with pytest.raises(OSError, match=r"symbolic link|Not a directory"):
        act()

    assert (outside / "empty" / "item.json").read_text() == "outside"
    assert [p.name for p in (outside / "empty").iterdir()] == ["item.json"]


@prunes
def test_local_sink_keeps_the_directory_behind_a_symlink_inside_the_root(tmp_path: Path) -> None:
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real", target_is_directory=True)
    (tmp_path / "real" / "item.json").write_text("{}")

    LocalSink(tmp_path).delete("link/item.json")

    assert not (tmp_path / "real" / "item.json").exists()
    assert (tmp_path / "real").is_dir()


def test_a_host_without_dir_fd_keeps_the_empty_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(writer, "_SAFE_WALK", False)
    (tmp_path / "a" / "b").mkdir(parents=True)
    (tmp_path / "a" / "b" / "item.json").write_text("{}")

    LocalSink(tmp_path).delete("a/b/item.json")

    assert (tmp_path / "a" / "b").is_dir()
    assert not (tmp_path / "a" / "b" / "item.json").exists()


search_only = pytest.mark.skipif(
    not hasattr(os, "O_PATH") or not hasattr(os, "geteuid") or os.geteuid() == 0,
    reason="needs O_PATH and an account that directory permissions bind",
)


@prunes
@search_only
def test_local_sink_writes_and_deletes_in_a_directory_without_read_permission(
    tmp_path: Path,
) -> None:
    (tmp_path / "a" / "b").mkdir(parents=True)
    (tmp_path / "a").chmod(0o300)
    try:
        LocalSink(tmp_path).put("a/b/item.json", b"{}", "application/json")
        assert (tmp_path / "a" / "b" / "item.json").read_bytes() == b"{}"
        LocalSink(tmp_path).delete("a/b/item.json")
        assert not (tmp_path / "a").exists()
    finally:
        if (tmp_path / "a").exists():
            (tmp_path / "a").chmod(0o700)


@prunes
@search_only
def test_local_sink_delete_raises_when_a_parent_cannot_be_searched(tmp_path: Path) -> None:
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "item.json").write_text("{}")
    (tmp_path / "a").chmod(0o000)
    try:
        with pytest.raises(PermissionError):
            LocalSink(tmp_path).delete("a/item.json")
    finally:
        (tmp_path / "a").chmod(0o700)
    assert (tmp_path / "a" / "item.json").exists()
