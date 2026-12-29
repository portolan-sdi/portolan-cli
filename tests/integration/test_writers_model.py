"""No sequence of pushes and pulls replaces a document without a message that names it.

Two checkouts and two servers with one bucket name run the real push and pull.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
import threading
from collections import defaultdict
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import obstore
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from obstore.store import MemoryStore

from portolan_cli.sync.pull import pull_async
from portolan_cli.sync.push import push_async
from tests.unit.test_push_staleness import write_catalog, write_versions

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

pytestmark = pytest.mark.integration

URL = "s3://bucket/catalog"
COLLECTION = "roads/collection.json"
DOCUMENTS = ("README.md", "roads/README.md", COLLECTION)


class Killed(BaseException):
    """The process of a push ended. No request leaves it after that."""


class Server(MemoryStore):
    """A store in memory that has an endpoint, as an S3 store does."""

    config: dict[str, str]


def content(rel: str, text: str) -> bytes:
    if rel != COLLECTION:
        return text.encode()
    links = [{"rel": "item", "href": "./north/north.json"}]
    document = {"type": "Collection", "id": "roads", "description": text, "links": links}
    return json.dumps(document).encode()


def text_of(rel: str, body: bytes) -> str:
    return str(json.loads(body)["description"]) if rel == COLLECTION else body.decode()


class World:
    """Two checkouts, two servers, and the texts that each text replaces with consent."""

    def __init__(self, root: Path) -> None:
        self.roots = {name: root / name for name in "ab"}
        self.servers = {name: Server() for name in ("staging", "production")}
        for name, server in self.servers.items():
            server.config = {"endpoint": f"http://{name}"}
        self.server = self.servers["staging"]
        self.replaces: defaultdict[str, set[str]] = defaultdict(set)
        self.numbers = iter(range(100, 1000))
        #: The remote changes of the running push: the document, its old text, and its new text.
        self.puts: list[tuple[str, str, str, str]] = []
        self.dead = False
        self.on_put: dict[int, Callable[[], None]] = {}
        self.count = 0
        #: Two pushes run at once, so the remote can change after the comparison of either.
        self.shared = False
        self.writer = threading.local()

    def start(self) -> None:
        """Publish one catalog to both servers, and give both writers a copy."""
        write_catalog(self.roots["a"])
        for rel in DOCUMENTS:
            (self.roots["a"] / rel).write_bytes(content(rel, "000"))
        for server in self.servers.values():
            self.server = server
            self.push("a")
        shutil.copytree(self.roots["a"], self.roots["b"])
        self.server = self.servers["staging"]

    def local(self, writer: str, rel: str) -> str:
        return text_of(rel, (self.roots[writer] / rel).read_bytes())

    def remote(self, rel: str) -> str:
        return text_of(rel, bytes(REAL["get"](self.server, f"catalog/{rel}").bytes()))

    def accept(self, new: str, old: str) -> None:
        self.replaces[new] |= {old} | self.replaces[old]

    def edit(self, writer: str, rel: str) -> None:
        new = str(next(self.numbers))
        self.accept(new, self.local(writer, rel))
        (self.roots[writer] / rel).write_bytes(content(rel, new))

    def add(self, writer: str) -> None:
        """Make a new version, which also changes the collection.json."""
        self.edit(writer, COLLECTION)
        data = str(next(self.numbers)).encode()
        (self.roots[writer] / "roads/north/north.parquet").write_bytes(data)
        versions = json.loads((self.roots[writer] / "roads/versions.json").read_text())["versions"]
        snapshots = [{"roads/north/north.parquet": b"old"}] * len(versions)
        write_versions(self.roots[writer], *snapshots, {"roads/north/north.parquet": data})
        path = self.roots[writer] / "roads/versions.json"
        made = json.loads(path.read_text())
        made["versions"][:-1] = versions
        path.write_text(json.dumps(made))

    def forget_digests(self) -> None:
        """Write each object as a tool without SHA-256 metadata does."""
        for page in REAL["list"](self.server):
            for meta in page:
                body = bytes(REAL["get"](self.server, meta["path"]).bytes())
                REAL["put"](self.server, meta["path"], body)

    def run(self, writer: str, work: Callable[[Callable[[Any, str], None]], Any]) -> str:
        lines: list[str] = []
        self.writer.name = writer
        try:
            result = asyncio.run(work(lambda _level, line: lines.append(line)))
            if not result.success:
                lines.insert(0, "failed")
        except (Exception, Killed) as error:
            lines = ["failed", *lines, str(error)]
        return "\n".join(lines)

    def forget(self, writer: str) -> None:
        """Lose the record of the remote, as in a checkout that an older portolan made."""
        shutil.rmtree(self.roots[writer] / ".portolan" / "remotes", ignore_errors=True)

    def push(self, writer: str) -> None:
        root = self.roots[writer]
        output = self.run(writer, lambda report: push_async(root, "roads", URL, report=report))
        mine = [put for put in self.puts if put[0] == writer]
        self.puts = [put for put in self.puts if put[0] != writer]
        for _, rel, old, new in mine:
            assert old in {new} | self.replaces[new] or rel in output, (rel, old, new, output)
            self.accept(new, old)
        if not (self.shared or output.startswith("failed")):
            for rel in DOCUMENTS:
                assert self.remote(rel) == self.local(writer, rel) or rel in output, (rel, output)

    def pull(self, writer: str) -> None:
        root = self.roots[writer]
        before = {rel: self.local(writer, rel) for rel in DOCUMENTS}
        output = self.run(writer, lambda report: pull_async(URL, root, "roads", report=report))
        for rel, old in before.items():
            new, remote = self.local(writer, rel), self.remote(rel)
            if new != old and old not in self.replaces[new]:
                assert rel in output, (rel, old, new, output)
                kept = (root / ".portolan" / "replaced").glob(f"*/{rel}")
                assert old in {text_of(rel, path.read_bytes()) for path in kept}
            if new == old and rel in output:
                # Pull named the remote text, and the writer decides on it.
                self.accept(new, remote)
            self.accept(new, old)

    def before_put(self, store: object, key: str, body: Any) -> None:
        if self.dead:
            raise Killed
        self.count += 1
        if action := self.on_put.pop(self.count, None):
            action()
        rel = key.removeprefix("catalog/")
        if store is self.server and rel in DOCUMENTS:
            with suppress(FileNotFoundError):
                sent = text_of(rel, body if isinstance(body, bytes) else body.read_bytes())
                self.puts.append((self.writer.name, rel, self.remote(rel), sent))

    def kill(self) -> None:
        self.dead = True
        raise Killed

    def push_with(self, writer: str, nth: int, action: Callable[[], None]) -> None:
        """Run ``action`` before the ``nth`` upload of a push."""
        self.count, self.on_put = 0, {nth: action}
        self.push(writer)
        self.on_put, self.dead, self.shared = {}, False, False

    def push_inside(self, writer: str) -> None:
        """Push from a second process while the first one waits."""
        self.shared = True
        failed: list[BaseException] = []

        def other() -> None:
            try:
                self.push(writer)
            except BaseException as error:
                failed.append(error)

        thread = threading.Thread(target=other)
        thread.start()
        thread.join()
        assert not failed, failed


REAL = {name: getattr(obstore, name) for name in ("put", "get", "list", "delete")}


@pytest.fixture(scope="module")
def requests() -> Iterator[list[World]]:
    """Send each request of push and pull through the current world."""
    current: list[World] = []
    real = {
        name: getattr(obstore, name)
        for name in ("put_async", "get_async", "head_async", "copy_async", "delete_async")
    }

    async def put_async(store: Any, key: str, body: Any, **options: Any) -> Any:
        current[-1].before_put(store, key, body)
        return await real["put_async"](store, key, body, **options)

    def alive(name: str) -> Any:
        async def request(*args: Any, **options: Any) -> Any:
            if current[-1].dead:
                raise Killed
            return await real[name](*args, **options)

        return request

    def delete(*args: Any) -> Any:
        if current[-1].dead:
            raise Killed
        return REAL["delete"](*args)

    def server(*_args: Any, **_options: Any) -> tuple[Server, Any]:
        return current[-1].server, {}

    def server_and_prefix(*_args: Any, **_options: Any) -> tuple[Server, str]:
        return current[-1].server, "catalog"

    fakes = {name: alive(name) for name in real} | {"put_async": put_async, "delete": delete}
    with (
        patch.multiple(obstore, **fakes),
        patch("portolan_cli.sync.push.setup_store", server_and_prefix),
        patch("portolan_cli.sync.pull._setup_store_and_kwargs", server),
    ):
        yield current


WRITERS = st.sampled_from("ab")
STEPS = st.lists(
    st.one_of(
        st.tuples(st.just("edit"), WRITERS, st.sampled_from(DOCUMENTS)),
        st.tuples(st.sampled_from(["push", "pull", "add", "forget"]), WRITERS, st.none()),
        st.tuples(
            st.sampled_from(["killed push", "push during a push"]), WRITERS, st.integers(1, 6)
        ),
        st.tuples(st.just("server"), st.none(), st.sampled_from(["staging", "production"])),
        st.tuples(st.just("no digests"), st.none(), st.none()),
    ),
    min_size=3,
    max_size=12,
)


EDIT, OTHER_EDIT = ("edit", "a", COLLECTION), ("edit", "b", COLLECTION)
PUSH, PULL, ADD = ("push", "a", None), ("pull", "a", None), ("add", "a", None)
OTHER_PUSH, PRODUCTION = ("push", "b", None), ("server", None, "production")


@settings(deadline=None)
@given(steps=STEPS)
@example(steps=[EDIT, PUSH, PRODUCTION, PUSH, PULL])
@example(steps=[ADD, OTHER_EDIT, OTHER_PUSH, PULL, PUSH])
@example(steps=[OTHER_EDIT, OTHER_PUSH, ("no digests", None, None), ("forget", "a", None), PUSH])
@example(steps=[ADD, OTHER_EDIT, ("push during a push", "a", 1), PULL, PUSH])
def test_no_document_is_replaced_without_a_message(
    requests: list[World], steps: list[tuple[str, Any, Any]]
) -> None:
    with tempfile.TemporaryDirectory() as scratch:
        world = start(requests, Path(scratch))
        for step, writer, detail in steps:
            if step == "edit":
                world.edit(writer, detail)
            elif step == "server":
                world.server = world.servers[detail]
            elif step == "no digests":
                world.forget_digests()
            elif step == "killed push":
                world.push_with(writer, detail, world.kill)
            elif step == "push during a push":
                other = {"a": "b", "b": "a"}[writer]
                world.push_with(writer, detail, partial(world.push_inside, other))
            else:
                plain = {"push": world.push, "pull": world.pull, "add": world.add}
                {**plain, "forget": world.forget}[step](writer)


def start(requests: list[World], root: Path) -> World:
    requests[:] = [world := World(root)]
    world.start()
    return world


@pytest.mark.parametrize("nth", range(1, 7))
def test_killed_push_does_not_make_a_conflict_with_itself(
    requests: list[World], tmp_path: Path, nth: int
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.push_with("a", nth, world.kill)
    world.edit("a", COLLECTION)

    world.push("a")

    assert world.remote(COLLECTION) == world.local("a", COLLECTION)


def test_pull_with_an_unpushed_version_keeps_the_local_file_and_the_next_push_works(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.edit("b", COLLECTION)
    world.push("b")
    mine, theirs = world.local("a", COLLECTION), world.remote(COLLECTION)
    world.push("a")
    assert world.remote(COLLECTION) == theirs

    world.pull("a")

    assert world.local("a", COLLECTION) == mine
    (copy,) = (tmp_path / "a" / ".portolan" / "incoming").glob(f"*/{COLLECTION}")
    assert text_of(COLLECTION, copy.read_bytes()) == theirs
    world.push("a")
    assert world.remote(COLLECTION) == mine


def test_edit_goes_to_each_of_two_servers_with_one_bucket_name(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.edit("a", COLLECTION)
    for server in world.servers.values():
        world.server = server
        world.push("a")
        assert world.remote(COLLECTION) == world.local("a", COLLECTION)


@pytest.mark.parametrize("side", ["local", "remote"])
def test_deleted_document_that_comes_back_is_named(
    requests: list[World], tmp_path: Path, side: str
) -> None:
    world = start(requests, tmp_path)
    rel, root = "roads/README.md", tmp_path / "a"
    if side == "local":
        (root / rel).unlink()
        output = world.run("a", lambda report: pull_async(URL, root, "roads", report=report))
        assert f"no longer had: {rel}" in output
    else:
        REAL["delete"](world.server, f"catalog/{rel}")
        output = world.run("a", lambda report: push_async(root, "roads", URL, report=report))
        assert f"no longer has: {rel}" in output
    assert world.remote(rel) == world.local("a", rel) == "000"


def test_damaged_remote_document_does_not_replace_the_local_one(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    key, good = f"catalog/{COLLECTION}", content(COLLECTION, "555")
    REAL["put"](world.server, key, b"{bad")
    root = tmp_path / "a"
    output = world.run("a", lambda report: pull_async(URL, root, "roads", report=report))
    assert f"Failed to download {COLLECTION}" in output
    assert world.local("a", COLLECTION) == "000"

    REAL["put"](world.server, key, good)
    world.run("a", lambda report: pull_async(URL, root, "roads", report=report))
    assert world.local("a", COLLECTION) == "555"


def test_forced_pull_discards_the_unpushed_version_and_its_documents(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.edit("b", COLLECTION)
    world.push("b")
    root = tmp_path / "a"
    world.run("a", lambda report: pull_async(URL, root, "roads", force=True, report=report))
    assert world.local("a", COLLECTION) == world.remote(COLLECTION) == world.local("b", COLLECTION)
