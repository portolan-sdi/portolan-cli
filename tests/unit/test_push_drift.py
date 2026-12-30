"""`portolan push` refuses a tracked asset whose local bytes differ from the recorded ones."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import obstore as obs
import pytest
from click.testing import CliRunner
from hypothesis import example, given, settings
from hypothesis import strategies as st

from portolan_cli.cli import cli
from portolan_cli.sync.drift import drifted_assets
from portolan_core.errors import PushDriftError
from portolan_core.run_state import RunState
from tests.memory_remote import memory_remote, record_puts, stored_keys
from tests.unit.test_push_staleness import (
    DATA,
    REMOTE,
    edit_json,
    push_all,
    push_one,
    write_catalog,
    write_versions,
)

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = pytest.mark.unit

HREF = "roads/north/north.parquet"
ITEM = "roads/north/north.json"
EDITED = b"PAR1 edit"  # As long as DATA, so only the hash differs.


def multihash(content: bytes, prefix: str = "1220") -> str:
    return prefix + hashlib.sha256(content).hexdigest()


def edit_entry(root: Path, **fields: Any) -> None:
    """Set fields of the versions.json entry of HREF. None removes a field."""
    path = root / "roads" / "versions.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    entry = data["versions"][-1]["assets"]["north/north.parquet"]
    entry.update(fields)
    for name in [name for name, value in fields.items() if value is None]:
        del entry[name]
    path.write_text(json.dumps(data), encoding="utf-8")


def item_asset(root: Path, **fields: Any) -> None:
    edit_json(root / ITEM, assets={"data": {"href": "./north.parquet", **fields}})


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    return write_catalog(tmp_path / "catalog")


def is_drifted(root: Path) -> bool:
    """Push the collection to an empty store and tell whether push refused it."""
    with memory_remote() as store:
        try:
            push_one(root)
        except PushDriftError as error:
            refused = error.hrefs
        else:
            refused = []
        assert refused in ([], [HREF])
        assert (f"catalog/{HREF}" in stored_keys(store)) is not bool(refused)
        assert bool(stored_keys(store)) is not bool(refused)
        return bool(refused)


@pytest.mark.parametrize("push", [push_one, push_all])
@pytest.mark.parametrize("options", [{}, {"force": True}, {"verify": True}], ids=str)
@pytest.mark.parametrize("edited", [EDITED, b"longer than the recorded size"])
def test_changed_asset_refuses_the_push_before_any_upload(
    catalog: Path,
    monkeypatch: pytest.MonkeyPatch,
    push: Callable[..., Any],
    options: dict[str, bool],
    edited: bytes,
) -> None:
    with memory_remote() as store:
        push(catalog)
        before = {key: bytes(obs.get(store, key).bytes()) for key in stored_keys(store)}
        (catalog / HREF).write_bytes(edited)
        (catalog / "roads" / "README.md").write_text("new", encoding="utf-8")
        puts = record_puts(monkeypatch)

        with pytest.raises(PushDriftError) as raised:
            push(catalog, **options)

        assert puts == []
        assert {key: bytes(obs.get(store, key).bytes()) for key in stored_keys(store)} == before
    message = str(raised.value)
    assert HREF in message
    assert "portolan add" in message
    assert "portolan add roads/north/north.parquet" in message


def test_every_drifted_file_is_named(catalog: Path) -> None:
    files = {HREF: DATA, "roads/a.parquet": b"a", "roads/b.parquet": b"b"}
    for href, content in files.items():
        (catalog / href).write_bytes(content)
    write_versions(catalog, files)
    (catalog / HREF).write_bytes(EDITED)
    (catalog / "roads/b.parquet").write_bytes(b"c")
    with memory_remote(), pytest.raises(PushDriftError) as raised:
        push_one(catalog)
    assert raised.value.hrefs == ["roads/b.parquet", HREF]


@pytest.mark.parametrize("scope", [[], ["-c", "roads"]], ids=["catalog", "collection"])
@pytest.mark.parametrize("dry_run", [False, True], ids=["push", "dry-run"])
@pytest.mark.parametrize("use_json", [False, True], ids=["text", "json"])
def test_command_exits_non_zero_and_names_the_file(
    catalog: Path, scope: list[str], dry_run: bool, use_json: bool
) -> None:
    (catalog / HREF).write_bytes(EDITED)
    flags = [*scope, *(["--dry-run"] if dry_run else []), *(["--json"] if use_json else [])]
    with memory_remote() as store:
        result = CliRunner().invoke(cli, ["push", REMOTE, "--catalog", str(catalog), *flags])
        assert stored_keys(store) == set()
    assert result.exit_code == 1, result.output
    assert HREF in result.output
    if use_json:
        envelope = json.loads(result.stdout)
        assert envelope["success"] is False
        assert [error["type"] for error in envelope["errors"]] == ["PushDriftError"]


@pytest.mark.parametrize("push", [push_one, push_all])
def test_dry_run_of_a_drifted_catalog_sends_no_request(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, push: Callable[..., Any]
) -> None:
    def no_network(*_args: Any, **_options: Any) -> None:
        raise AssertionError("a dry run set up a store")

    (catalog / HREF).write_bytes(EDITED)
    monkeypatch.setattr("portolan_cli.sync.push.setup_store", no_network)
    if push is push_one:
        with pytest.raises(PushDriftError):
            push(catalog, dry_run=True)
    else:
        assert HREF in push(catalog, dry_run=True).collection_errors["roads"][0]


def test_manifest_without_size_and_checksum_accepts_any_bytes(catalog: Path) -> None:
    edit_entry(catalog, sha256=None, size_bytes=None)
    (catalog / HREF).write_bytes(EDITED)
    with memory_remote():
        assert push_one(catalog, dry_run=True).success


@pytest.mark.parametrize(
    ("fields", "drifted"),
    [
        ({"file:size": len(DATA), "file:checksum": multihash(DATA)}, False),
        ({"file:size": len(DATA) + 1}, True),
        ({"file:checksum": multihash(EDITED)}, True),
        # SHA-1 (0x11) and a value that is no multihash cannot be compared with a SHA-256.
        ({"file:checksum": "1114" + "0" * 40}, False),
        ({"file:checksum": "not-a-multihash"}, False),
    ],
)
def test_stac_document_is_a_second_record_of_the_bytes(
    catalog: Path, fields: dict[str, Any], drifted: bool
) -> None:
    item_asset(catalog, **fields)
    assert is_drifted(catalog) is drifted


def test_versioned_organizer_checks_the_item_claim(catalog: Path) -> None:
    organizer = catalog / "roads" / "north"
    (organizer / "catalog.json").write_text(
        json.dumps(
            {
                "type": "Catalog",
                "id": "north",
                "links": [{"rel": "item", "href": "north.json"}],
            }
        )
    )
    item_asset(catalog, **{"file:checksum": multihash(EDITED)})
    entries = {HREF: {"sha256": hashlib.sha256(DATA).hexdigest(), "size_bytes": len(DATA)}}
    assert drifted_assets(catalog, "roads/north", entries, RunState.open(catalog)) == [HREF]


def test_remote_href_is_not_checked(catalog: Path) -> None:
    item_asset(catalog, href="https://example.com/north.parquet", **{"file:size": 1})
    assert not is_drifted(catalog)


def test_missing_local_file_keeps_the_missing_file_error(catalog: Path) -> None:
    """A checkout without the data pushes its documents when the remote holds the same version."""
    with memory_remote():
        push_one(catalog)
        (catalog / HREF).unlink()
        assert push_one(catalog).success
    with memory_remote(), pytest.raises(FileNotFoundError):
        push_one(catalog)


@pytest.mark.parametrize("known_mtime", [False, True])
def test_file_with_the_recorded_size_and_mtime_is_not_hashed(
    catalog: Path, monkeypatch: pytest.MonkeyPatch, known_mtime: bool
) -> None:
    if known_mtime:
        edit_entry(catalog, mtime=(catalog / HREF).stat().st_mtime)
    hashed: list[str] = []
    real = RunState.checksum

    def checksum(state: RunState, path: Path) -> str:
        hashed.append(path.name)
        return real(state, path)

    monkeypatch.setattr(RunState, "checksum", checksum)
    with memory_remote():
        push_all(catalog)
    assert hashed == ([] if known_mtime else ["north.parquet"])


@settings(max_examples=60, deadline=None)
@given(
    recorded=st.binary(max_size=4),
    actual=st.binary(max_size=4),
    in_stac=st.booleans(),
    touched=st.booleans(),
)
@example(recorded=b"ab", actual=b"ba", in_stac=False, touched=True)
def test_push_refuses_every_change_of_bytes_and_only_those(
    recorded: bytes, actual: bytes, in_stac: bool, touched: bool
) -> None:
    """The bytes decide. A new mtime alone does not refuse a push."""
    with tempfile.TemporaryDirectory() as directory:
        root = write_catalog(Path(directory) / "catalog")
        path = root / HREF
        path.write_bytes(recorded)
        write_versions(root, {HREF: recorded})
        edit_entry(root, mtime=path.stat().st_mtime)
        if in_stac:
            item_asset(root, **{"file:size": len(recorded), "file:checksum": multihash(recorded)})
        path.write_bytes(actual)
        if touched or actual != recorded:
            os.utime(path, (1, 1))
        assert is_drifted(root) is (actual != recorded)


def test_the_check_runs_once_per_push_of_the_whole_catalog(
    catalog: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import push

    calls: list[str] = []
    real = drifted_assets

    def drifted(root: Path, collection: str, *rest: Any) -> list[str]:
        calls.append(collection)
        return real(root, collection, *rest)

    monkeypatch.setattr(push, "drifted_assets", drifted)
    with memory_remote():
        push_all(catalog)
    assert calls == ["roads"]


@pytest.mark.parametrize("assets", [[], None, {"a": None, "b": "x"}, {"a": {"href": 1}}])
def test_malformed_assets_do_not_stop_the_comparison(catalog: Path, assets: Any) -> None:
    edit_json(catalog / ITEM, assets=assets)
    (catalog / HREF).write_bytes(EDITED)
    with memory_remote(), pytest.raises(PushDriftError, match=HREF):
        push_one(catalog)
