"""No sequence of pushes and pulls replaces a document without a message that names it.

Two checkouts and two servers with one bucket name run the real push and pull.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import shutil
import tempfile
import threading
from collections import defaultdict
from contextlib import contextmanager, suppress
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import obstore
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st
from obstore.store import MemoryStore

from portolan_cli.sync.core import sync
from portolan_cli.sync.pull import pull_all_collections_async, pull_async
from portolan_cli.sync.push import push_all_collections_async, push_async
from portolan_cli.sync.remote_record import RemoteRecord, document_digest, open_conflicts
from tests.memory_remote import record_puts
from tests.unit.test_push_staleness import write_catalog, write_json, write_versions

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


pytestmark = pytest.mark.integration

URL = "s3://bucket/catalog"
COLLECTION = "roads/collection.json"
NESTED = "roads/sub/README.md"
UNTRACKED = "roads/new.parquet"
DOCUMENTS = ("README.md", "roads/README.md", COLLECTION, NESTED)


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
        self.nest(self.roots["a"])
        for rel in DOCUMENTS:
            (self.roots["a"] / rel).write_bytes(content(rel, "000"))
        for server in self.servers.values():
            self.server = server
            self.push("a", every=True)
        shutil.copytree(self.roots["a"], self.roots["b"])
        self.server = self.servers["staging"]

    def copy(self, published: World) -> None:
        """Take the checkouts and the objects of a world that has started."""
        self.writer.name = "a"
        for name, root in published.roots.items():
            shutil.copytree(root, self.roots[name])
        for name, server in published.servers.items():
            for page in REAL["list"](server):
                for meta in page:
                    found = REAL["get"](server, meta["path"])
                    body, attributes = bytes(found.bytes()), found.attributes
                    REAL["put"](self.servers[name], meta["path"], body, attributes=attributes)

    @staticmethod
    def nest(root: Path) -> None:
        """Put a second collection below the first one."""
        sub = root / "roads" / "sub"
        write_json(sub / "collection.json", {"type": "Collection", "id": "sub", "links": []})
        data = b"sub"
        (sub / "sub.parquet").write_bytes(data)
        asset = {"href": "roads/sub/sub.parquet", "size_bytes": len(data)}
        asset["sha256"] = hashlib.sha256(data).hexdigest()
        version = {"version": "1.0.0", "created": "2026-01-01T00:00:00+00:00", "breaking": False}
        version |= {"changes": ["sub.parquet"], "assets": {"sub.parquet": asset}}
        manifest = {"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]}
        write_json(sub / "versions.json", manifest)

    def local(self, writer: str, rel: str) -> str:
        return text_of(rel, (self.roots[writer] / rel).read_bytes())

    def remote(self, rel: str) -> str:
        return text_of(rel, bytes(REAL["get"](self.server, f"catalog/{rel}").bytes()))

    def manifest(self, collection: str = "roads") -> dict[str, Any]:
        manifest: dict[str, Any] = json.loads(self.remote(f"{collection}/versions.json"))
        return manifest

    def put_manifest(self, manifest: dict[str, Any], collection: str = "roads") -> None:
        REAL["put"](
            self.server, f"catalog/{collection}/versions.json", json.dumps(manifest).encode()
        )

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
        (self.roots[writer] / UNTRACKED).write_bytes(data)
        self.record_version(writer, {"roads/north/north.parquet": data, UNTRACKED: data})

    def record_version(self, writer: str, assets: dict[str, bytes]) -> None:
        path = self.roots[writer] / "roads/versions.json"
        versions = json.loads(path.read_text())["versions"]
        write_versions(self.roots[writer], *([{}] * len(versions)), assets)
        made = json.loads(path.read_text())
        made["versions"][:-1] = versions
        path.write_text(json.dumps(made))

    def remove(self, writer: str) -> None:
        root = self.roots[writer]
        if self.untracked_path(writer) is None:
            self.record_version(
                writer,
                {"roads/north/north.parquet": (root / "roads/north/north.parquet").read_bytes()},
            )

    def untracked_path(self, writer: str) -> Path | None:
        root = self.roots[writer]
        versions = json.loads((root / "roads/versions.json").read_text())["versions"]
        if any(asset["href"] == UNTRACKED for asset in versions[-1]["assets"].values()):
            return None
        return root / UNTRACKED

    def untracked(self, writer: str) -> None:
        if (path := self.untracked_path(writer)) is not None:
            path.write_text(str(next(self.numbers)))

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
            result = work(lambda _level, line: lines.append(line))
            if inspect.isawaitable(result):
                result = asyncio.run(result)  # type: ignore[arg-type]
            if not result.success:
                lines.insert(0, "failed")
        except (Exception, Killed) as error:
            lines = ["failed", *lines, str(error)]
        return "\n".join(lines)

    def forget(self, writer: str) -> None:
        """Lose the record of the remote, as in a checkout that an older portolan made."""
        shutil.rmtree(self.roots[writer] / ".portolan" / "remotes", ignore_errors=True)

    def merge(self, writer: str) -> None:
        """Merge each remote copy into the local file, and delete it, as pull says."""
        for conflict in open_conflicts(self.roots[writer]):
            copy, rel = self.roots[writer] / conflict["remote_copy"], conflict["file"]
            theirs = text_of(rel, copy.read_bytes())
            self.edit(writer, rel)
            self.accept(self.local(writer, rel), theirs)
            copy.unlink()

    def push(self, writer: str, *, every: bool = False) -> str:
        root = self.roots[writer]
        work: Callable[..., Any] = partial(push_async, root, "roads", URL)
        if every:
            work = partial(push_all_collections_async, root, URL)
        output = self.run(writer, lambda report: work(report=report))
        self.check_push(writer, output)
        if not (self.shared or output.startswith("failed")):
            for rel in DOCUMENTS if every else set(DOCUMENTS) - {NESTED}:
                assert self.remote(rel) == self.local(writer, rel) or rel in output, (rel, output)
        return output

    def check_push(self, writer: str, output: str) -> None:
        """Each replaced text was merged, or the output names its file."""
        mine = [put for put in self.puts if put[0] == writer]
        self.puts = [put for put in self.puts if put[0] != writer]
        conflicts = open_conflicts(self.roots[writer])
        assert not (mine and conflicts), (mine, conflicts, output)
        for _, rel, old, new in mine:
            assert old in {new} | self.replaces[new] or rel in output, (rel, old, new, output)
            self.accept(new, old)
        assert self.shared or "Another writer changed catalog" not in output, output

    def kept(self, writer: str) -> set[tuple[str, bytes]]:
        """The copies that the pulls of one writer made."""
        folder = self.roots[writer] / ".portolan"
        files = [*folder.glob("replaced/*/**/*"), *folder.glob("incoming/*/**/*")]
        return {(str(path), path.read_bytes()) for path in files if path.is_file()}

    def pull(self, writer: str, *, every: bool = False) -> str:
        root = self.roots[writer]
        work: Callable[..., Any] = partial(pull_async, URL, root, "roads")
        if every:
            work = partial(pull_all_collections_async, URL, root)
        before, kept = self.texts(writer), self.kept(writer)
        output = self.run(writer, lambda report: work(report=report))
        self.check_pull(writer, before, kept, output)
        return output

    def texts(self, writer: str) -> dict[str, str]:
        texts = {rel: self.local(writer, rel) for rel in DOCUMENTS}
        if (path := self.untracked_path(writer)) is not None and path.is_file():
            texts[UNTRACKED] = path.read_text()
        return texts

    def check_pull(
        self, writer: str, before: dict[str, str], kept: set[tuple[str, bytes]], output: str
    ) -> None:
        """No local text goes away without a copy and a message, and no copy goes away."""
        now = self.kept(writer)
        assert kept <= now, output
        for rel, old in before.items():
            new = self.local(writer, rel)
            if new != old and old not in self.replaces[new]:
                assert rel in output, (rel, old, new, output)
                made = {
                    text_of(rel, body)
                    for path, body in now
                    if Path(path).as_posix().endswith(f"/{rel}")
                }
                assert old in made, (rel, old, new, output)
            self.accept(new, old)
        for conflict in open_conflicts(self.roots[writer]):
            assert output.startswith("failed") or conflict["remote_copy"] in output, output

    def sync(self, writer: str) -> str:
        """Pull and push in one command. The documents hold no real data to scan or convert."""
        root = self.roots[writer]
        before, kept = self.texts(writer), self.kept(writer)
        nothing = (None, None)
        with (
            patch("portolan_cli.sync.core._step_scan", return_value=nothing),
            patch("portolan_cli.sync.core._step_check", return_value=nothing),
        ):
            output = self.run(writer, lambda report: sync(root, "roads", URL, report=report))
        self.check_pull(writer, before, kept, output)
        self.check_push(writer, output)
        return output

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
def requests(tmp_path_factory: pytest.TempPathFactory) -> Iterator[list[World]]:
    """Send each request of push and pull through the last world. The first one is the start state."""
    current = [World(tmp_path_factory.mktemp("published"))]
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
        current[0].start()
        yield current


WRITERS = st.sampled_from("ab")
PLAIN = [
    "push",
    "push all",
    "pull",
    "pull all",
    "sync",
    "add",
    "remove",
    "merge",
    "forget",
    "untracked",
]
STEPS = st.lists(
    st.one_of(
        st.tuples(st.just("edit"), WRITERS, st.sampled_from(DOCUMENTS)),
        st.tuples(st.sampled_from(PLAIN), WRITERS, st.none()),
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
MERGE, SYNC, FORGET = ("merge", "a", None), ("sync", "a", None), ("forget", "a", None)
CONFLICT = [EDIT, OTHER_EDIT, OTHER_PUSH, PULL]


@settings(deadline=None)
@given(steps=STEPS)
@example(steps=[EDIT, PUSH, PRODUCTION, PUSH, PULL])
@example(steps=[ADD, OTHER_EDIT, OTHER_PUSH, PULL, PUSH, MERGE, PUSH])
@example(steps=[ADD, OTHER_EDIT, OTHER_PUSH, SYNC, MERGE, SYNC])
@example(steps=[ADD, OTHER_EDIT, OTHER_PUSH, PULL, OTHER_EDIT, OTHER_PUSH, PULL, MERGE, PUSH])
@example(steps=[*CONFLICT, *CONFLICT])
@example(steps=[EDIT, ("add", "b", None), OTHER_PUSH, FORGET, PULL])
@example(steps=[("untracked", "a", None), ("add", "b", None), OTHER_PUSH, PULL])
@example(
    steps=[
        ADD,
        PUSH,
        ("pull", "b", None),
        ("remove", "a", None),
        PUSH,
        ("pull", "b", None),
        ("untracked", "a", None),
        ("add", "b", None),
        OTHER_PUSH,
        PULL,
    ]
)
@example(steps=[("edit", "a", "roads/README.md"), ("push all", "a", None)])
@example(steps=[OTHER_EDIT, OTHER_PUSH, ("no digests", None, None), FORGET, PUSH])
@example(steps=[ADD, OTHER_EDIT, ("push during a push", "a", 1), PULL, PUSH])
@example(
    steps=[
        ("edit", "a", "README.md"),
        ("edit", "b", "README.md"),
        ("push during a push", "a", 1),
        PULL,
    ]
)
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
            elif step == "forget":
                world.forget(writer)
            elif step == "killed push":
                world.push_with(writer, detail, world.kill)
            elif step == "push during a push":
                other = {"a": "b", "b": "a"}[writer]
                world.push_with(writer, detail, partial(world.push_inside, other))
            else:
                name, _, every = step.partition(" ")
                getattr(world, name)(writer, **({"every": True} if every else {}))


def start(requests: list[World], root: Path) -> World:
    """Give a new world the published catalog, without the two pushes that made it."""
    requests[1:] = [world := World(root)]
    world.copy(requests[0])
    return world


def _state(world: World) -> object:
    """Each file, and each object with its attributes."""
    return [
        {
            path.relative_to(root).as_posix(): path.read_bytes()
            for path in root.rglob("*")
            if path.is_file()
        }
        for root in world.roots.values()
    ], [
        {
            meta["path"]: (bytes(found.bytes()), found.attributes)
            for page in REAL["list"](server)
            for meta in page
            for found in [REAL["get"](server, meta["path"])]
        }
        for server in world.servers.values()
    ]


def test_a_copied_world_equals_the_published_one(requests: list[World], tmp_path: Path) -> None:
    """The examples share one start state, and no example changes it."""
    published = _state(requests[0])
    world = start(requests, tmp_path)
    assert _state(world) == published

    world.edit("a", COLLECTION)
    world.push("a")
    assert _state(world) != published
    assert _state(requests[0]) == published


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


@pytest.mark.parametrize("command", ["pull", "sync"])
def test_conflict_of_an_unpushed_version_stops_each_push_until_the_copy_is_gone(
    requests: list[World], tmp_path: Path, command: str
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.edit("b", COLLECTION)
    world.push("b")
    mine, theirs = world.local("a", COLLECTION), world.remote(COLLECTION)
    world.push("a")
    assert world.remote(COLLECTION) == theirs

    output = getattr(world, command)("a")

    assert "Already up to date" not in output
    assert "Run 'portolan push'" not in output
    assert world.local("a", COLLECTION) == mine
    (copy,) = (tmp_path / "a" / ".portolan" / "incoming").glob(f"*/{COLLECTION}")
    assert text_of(COLLECTION, copy.read_bytes()) == theirs
    path = copy.relative_to(tmp_path / "a").as_posix()
    for push in (world.push, partial(world.push, every=True), world.sync):
        output = push("a")
        assert output.startswith("failed")
        assert COLLECTION in output
        assert path in output
    assert world.remote(COLLECTION) == theirs

    world.merge("a")
    assert not copy.exists()
    assert not world.push("a").startswith("failed")
    assert world.remote(COLLECTION) == world.local("a", COLLECTION) != mine


@pytest.mark.parametrize("command", ["push", "push all", "pull"])
def test_force_settles_an_open_conflict(
    requests: list[World], tmp_path: Path, command: str
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.edit("b", COLLECTION)
    world.push("b")
    world.pull("a")
    mine, theirs, root = world.local("a", COLLECTION), world.remote(COLLECTION), tmp_path / "a"
    forced: dict[str, Callable[..., Any]] = {
        "push": partial(push_async, root, "roads", URL),
        "push all": partial(push_all_collections_async, root, URL),
        "pull": partial(pull_async, URL, root, "roads"),
    }
    output = world.run("a", lambda report: forced[command](force=True, report=report))
    assert "delete the remote copy" not in output
    kept = theirs if command == "pull" else mine
    assert world.remote(COLLECTION) == world.local("a", COLLECTION) == kept
    copies = (root / ".portolan" / "replaced").glob(f"*/{COLLECTION}")
    texts = {text_of(COLLECTION, copy.read_bytes()) for copy in copies}
    assert texts == ({mine, theirs} if command == "pull" else {theirs})
    output = world.run("a", lambda report: push_async(root, "roads", URL, report=report))
    assert not output.startswith("failed"), output
    assert not open_conflicts(root)


def test_force_on_one_server_keeps_the_conflict_of_the_other(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("a")
    world.edit("b", COLLECTION)
    world.push("b")
    world.pull("a")
    root, theirs = tmp_path / "a", world.remote(COLLECTION)

    world.server = world.servers["production"]
    world.run("a", lambda report: push_async(root, "roads", URL, force=True, report=report))
    assert world.remote(COLLECTION) == world.local("a", COLLECTION)

    world.puts.clear()
    world.server = world.servers["staging"]
    assert world.push("a").startswith("failed")
    assert world.remote(COLLECTION) == theirs


def test_push_all_works_when_one_collection_holds_another(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    for _ in range(2):
        world.edit("a", "roads/README.md")
        world.edit("a", NESTED)
        assert not world.push("a", every=True).startswith("failed")
        assert world.remote("roads/README.md") == world.local("a", "roads/README.md")


def test_copies_of_a_pull_stay_out_of_git(requests: list[World], tmp_path: Path) -> None:
    world = start(requests, tmp_path)
    for change in (world.edit, lambda writer, _rel: world.add(writer)):
        change("a", COLLECTION)
        world.edit("b", COLLECTION)
        world.push("b")
        world.pull("a")
    folder = tmp_path / "a" / ".portolan"
    names = [path.parent.name for path in folder.glob("*/.gitignore") if path.read_text() == "*\n"]
    assert sorted(names) == ["incoming", "remotes", "replaced"]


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


@pytest.mark.parametrize("every", [False, True])
def test_pull_refuses_local_control_paths_and_takes_other_files(
    requests: list[World], tmp_path: Path, every: bool
) -> None:
    world = start(requests, tmp_path)
    document = json.loads(content(COLLECTION, "999"))
    refused = [".env", ".portolan/incoming/fake/README.md", "roads/.git/config"]
    document["assets"] = {str(n): {"href": f"../{rel}"} for n, rel in enumerate(refused)}
    document["assets"]["visible"] = {"href": "safe.txt"}
    refused.append("roads/.env.local")
    root = tmp_path / "b"
    world.add("b")
    manifest = json.loads((root / "roads/versions.json").read_bytes())
    manifest["versions"][-1]["assets"]["refused"] = {
        "href": refused[-1],
        "sha256": hashlib.sha256(b"remote contents").hexdigest(),
        "size_bytes": len(b"remote contents"),
    }
    world.push("b")
    REAL["put"](world.server, "catalog/roads/versions.json", json.dumps(manifest).encode())
    for rel in [*refused, "roads/safe.txt"]:
        REAL["put"](world.server, f"catalog/{rel}", b"remote contents")
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    work: Callable[..., Any] = partial(pull_async, URL, tmp_path / "a", "roads")
    if every:
        work = partial(pull_all_collections_async, URL, tmp_path / "a")
    output = world.run("a", lambda report: work(report=report))
    assert not output.startswith("failed"), output
    assert (tmp_path / "a/roads/safe.txt").read_bytes() == b"remote contents"
    assert (tmp_path / "a" / UNTRACKED).read_bytes() == (root / UNTRACKED).read_bytes()
    for rel in refused:
        assert not (tmp_path / "a" / rel).exists()
    warnings = [line for line in output.splitlines() if "Refused unpublished remote paths" in line]
    assert len(warnings) == 1
    assert all(rel in warnings[0] for rel in refused)


def test_pull_takes_a_deliberately_published_hidden_style(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = tmp_path / "a"
    rel = "roads/.style.json"
    write_json(root / rel, {"version": 8})
    document = json.loads((root / COLLECTION).read_text())
    document["assets"] = {"style": {"href": ".style.json", "roles": ["style"]}}
    write_json(root / COLLECTION, document)
    assert not world.push("a").startswith("failed")
    assert bytes(REAL["get"](world.server, f"catalog/{rel}").bytes()) == (root / rel).read_bytes()
    output = world.run("b", lambda report: pull_async(URL, tmp_path / "b", "roads", report=report))
    assert not output.startswith("failed"), output
    assert (tmp_path / "b" / rel).read_bytes() == (root / rel).read_bytes()


@pytest.fixture
def refused_manifest(requests: list[World], tmp_path: Path) -> World:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    manifest["versions"][-1]["assets"]["refused"] = {
        "href": ".env",
        "sha256": hashlib.sha256(b"remote").hexdigest(),
        "size_bytes": 6,
    }
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    REAL["put"](world.server, "catalog/.env", b"remote")
    assert not world.pull("a").startswith("failed")
    return world


def test_restore_does_not_count_refused_paths(refused_manifest: World, tmp_path: Path) -> None:
    lines: list[str] = []
    result = asyncio.run(
        pull_async(
            URL, tmp_path / "a", "roads", restore=True, report=lambda _, line: lines.append(line)
        )
    )
    assert result.success
    assert result.files_restored == 0
    assert any("Refused unpublished remote paths: .env" in line for line in lines)
    assert not (tmp_path / "a/.env").exists()


@pytest.mark.parametrize("local_file", [False, True])
def test_push_ignores_refused_manifest_assets(
    refused_manifest: World, tmp_path: Path, local_file: bool
) -> None:
    world = refused_manifest
    root = tmp_path / "a"
    if local_file:
        (root / ".env").write_bytes(b"local credentials")
    REAL["put"](world.server, "catalog/.env", b"changed remotely")
    assert not world.run(
        "a", lambda report: push_async(root, "roads", URL, verify=True, report=report)
    ).startswith("failed")
    assert bytes(REAL["get"](world.server, "catalog/.env").bytes()) == b"changed remotely"
    world.server = world.servers["production"]
    assert not world.run(
        "a", lambda report: push_async(root, "roads", URL, force=True, report=report)
    ).startswith("failed")
    with pytest.raises(FileNotFoundError):
        REAL["get"](world.server, "catalog/.env")
    manifest = json.loads(bytes(REAL["get"](world.server, "catalog/roads/versions.json").bytes()))
    assert manifest["versions"][-1]["assets"]["refused"]["href"] == ".env"


def _publish_bad_item_asset(world: World, rel: str) -> None:
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    manifest["versions"][-1]["assets"]["bad-item"] = {
        "href": rel,
        "sha256": hashlib.sha256(b"[]").hexdigest(),
        "size_bytes": 2,
    }
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    REAL["put"](world.server, f"catalog/{rel}", b"[]")


@pytest.mark.parametrize("broken_group", [False, True])
@pytest.mark.parametrize("filename", ["other.json", "other.dat"])
def test_manifest_cannot_replace_an_item_with_a_noncanonical_name(
    requests: list[World], tmp_path: Path, broken_group: bool, filename: str
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    root = tmp_path / "a"
    rel = f"roads/north/{filename}"
    good = (root / "roads/north/north.json").read_bytes()
    (root / rel).write_bytes(good)
    RemoteRecord(root, URL, "http://staging").save({rel: document_digest(rel, good)})
    document = json.loads((root / COLLECTION).read_text())
    document["links"] = [{"rel": "item", "href": f"./north/{filename}"}]
    if broken_group:
        document["links"].append({"rel": "child", "href": "./bad/catalog.json"})
        (root / "roads/bad").mkdir()
        (root / "roads/bad/catalog.json").write_bytes(b"[]")
    write_json(root / COLLECTION, document)
    key = f"catalog/{COLLECTION}"
    remote = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    remote["links"] = document["links"]
    REAL["put"](world.server, key, json.dumps(remote).encode())
    _publish_bad_item_asset(world, rel)
    output = world.run("a", lambda report: pull_async(URL, root, "roads", report=report))
    assert output.startswith("failed")
    assert rel in output
    assert (root / rel).read_bytes() == good


def test_pull_preserves_edited_asset_when_remote_changes_its_key(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    assets = manifest["versions"][-1]["assets"]
    assets["renamed"] = assets.pop("north/north.parquet")
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    rel = "roads/north/north.parquet"
    root = tmp_path / "a"
    (root / rel).write_bytes(b"local edit")
    result = asyncio.run(pull_async(URL, root, "roads"))
    assert not result.success
    assert (root / rel).read_bytes() == b"local edit"
    result = asyncio.run(pull_async(URL, root, "roads", force=True))
    assert result.success
    (copy,) = (root / ".portolan/replaced").glob(f"*/{rel}")
    assert copy.read_bytes() == b"local edit"
    assert (root / rel).read_bytes() == (tmp_path / "b" / rel).read_bytes()


@pytest.mark.parametrize("rel", ["README.md", "roads/README.md", "roads/sub/README.md"])
def test_push_refuses_documents_that_resolve_to_control_files(
    requests: list[World], tmp_path: Path, rel: str
) -> None:
    world = start(requests, tmp_path)
    root = tmp_path / "a"
    old = world.remote(rel)
    (root / ".ENV").write_text("local control secret")
    (root / rel).unlink()
    (root / rel).symlink_to(root / ".ENV")
    output = world.run(
        "a", lambda report: push_all_collections_async(root, URL, force=True, report=report)
    )
    assert not output.startswith("failed"), output
    assert world.remote(rel) == old


@pytest.mark.parametrize(
    ("rel", "alias"),
    [
        ("roads/sub/versions.json", False),
        ("roads/sub/collection.json", False),
        ("roads/sub/versions.json", True),
    ],
)
def test_pull_refuses_item_links_to_reserved_destinations(
    requests: list[World], tmp_path: Path, rel: str, alias: bool
) -> None:
    world = start(requests, tmp_path)
    root = tmp_path / "a"
    before = (root / rel).read_bytes()
    named = "roads/alias.json" if alias else rel
    if alias:
        (root / named).symlink_to(root / rel)
    doc = json.loads(content(COLLECTION, "999"))
    doc["links"].append({"rel": "item", "href": "../" + named})
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(doc).encode())
    REAL["put"](
        world.server, f"catalog/{named}", b'{"type":"Feature","id":"bad","links":[],"assets":{}}'
    )
    output = world.run(
        "a", lambda report: pull_async(URL, root, "roads", force=True, report=report)
    )
    assert output.startswith("failed"), output
    assert named in output
    assert (root / rel).read_bytes() == before


def test_restore_ignores_removed_refused_asset(refused_manifest: World, tmp_path: Path) -> None:
    world = refused_manifest
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    newer = json.loads(json.dumps(manifest["versions"][-1]))
    newer["version"] = "1.0.2"
    newer["assets"].pop("refused")
    manifest["versions"].append(newer)
    manifest["current_version"] = newer["version"]
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    result = asyncio.run(pull_async(URL, tmp_path / "a", "roads", restore=True))
    assert result.success
    assert result.files_restored == 0
    assert (
        json.loads((tmp_path / "a/roads/versions.json").read_bytes())["current_version"] == "1.0.2"
    )


@pytest.mark.parametrize("failure_at", ["asset", "document"])
def test_failed_restore_counts_only_successful_restorations(
    requests: list[World], tmp_path: Path, failure_at: str
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    world.pull("a")
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    newer = json.loads(json.dumps(manifest["versions"][-1]))
    newer["version"] = "1.0.2"
    updated = b"new data"
    newer["assets"]["north/north.parquet"].update(
        sha256=hashlib.sha256(updated).hexdigest(), size_bytes=len(updated)
    )
    manifest["versions"].append(newer)
    manifest["current_version"] = newer["version"]
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    REAL["put"](world.server, "catalog/roads/north/north.parquet", updated)
    if failure_at == "asset":
        REAL["delete"](world.server, f"catalog/{UNTRACKED}")
    else:
        document = json.loads(bytes(REAL["get"](world.server, f"catalog/{COLLECTION}").bytes()))
        document["assets"] = {"style": {"href": "styles/default.json"}}
        REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
        REAL["put"](world.server, "catalog/roads/styles/default.json", b"not JSON")
    restored = tmp_path / "a" / UNTRACKED
    restored.unlink()
    result = asyncio.run(pull_async(URL, tmp_path / "a", "roads", restore=True))
    assert not result.success
    assert result.files_restored == (1 if failure_at == "document" else 0)
    assert restored.exists() == (failure_at == "document")
    assert result.files_downloaded >= 1 + result.files_restored


@pytest.mark.parametrize("already_latest", [False, True])
def test_pull_indexes_the_selected_current_version(
    requests: list[World], tmp_path: Path, already_latest: bool
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    saved = {
        rel: (tmp_path / "b" / rel).read_bytes() for rel in ("roads/north/north.parquet", UNTRACKED)
    }
    world.add("b")
    world.push("b")
    if already_latest:
        world.pull("a")
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    manifest["current_version"] = "1.0.1"
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    for rel, body in saved.items():
        REAL["put"](world.server, f"catalog/{rel}", body)
    assert asyncio.run(pull_async(URL, tmp_path / "a", "roads")).success
    assert all((tmp_path / "a" / rel).read_bytes() == body for rel, body in saved.items())
    index = json.loads((tmp_path / "a/versions.json").read_bytes())
    assert index["collections"]["roads"]["current_version"] == "1.0.1"

    from portolan_cli.catalog import collection_summaries
    from portolan_core.run_state import RunState

    assert collection_summaries(RunState.open(tmp_path / "a"))["roads"].current_version == "1.0.1"


def test_pull_rejects_bytes_from_a_different_snapshot(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    root = world.roots["a"]
    rel = "roads/north/north.parquet"
    before = (root / rel).read_bytes()
    manifest = (root / "roads/versions.json").read_bytes()
    REAL["put"](world.server, f"catalog/{rel}", b"another snapshot")
    result = asyncio.run(pull_async(URL, root, "roads"))
    assert not result.success
    assert (root / rel).read_bytes() == before
    assert (root / "roads/versions.json").read_bytes() == manifest


@pytest.mark.parametrize("missing", [False, True])
def test_manifest_cannot_write_a_minimal_or_missing_item(
    requests: list[World], tmp_path: Path, missing: bool
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    root = world.roots["a"]
    rel = "roads/north/other.json" if missing else "roads/north/north.json"
    item = root / rel
    if not missing:
        item.write_bytes(b'{"type":"Feature","id":"north"}')
        RemoteRecord(root, URL, "http://staging").save(
            {rel: document_digest(rel, item.read_bytes())}
        )
    document = json.loads((root / COLLECTION).read_bytes())
    document["links"] = [{"rel": "item", "href": "../" + rel}] if missing else []
    write_json(root / COLLECTION, document)
    _publish_bad_item_asset(world, rel)
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    result = asyncio.run(pull_async(URL, root, "roads", force=True))
    assert not result.success
    if missing:
        assert not item.exists()
    else:
        assert item.read_bytes() == b'{"type":"Feature","id":"north"}'


def test_item_alias_cannot_replace_a_tracked_asset(requests: list[World], tmp_path: Path) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/north/north.parquet"
    asset = root / rel
    before = asset.read_bytes()
    alias = "roads/north/alias.json"
    (root / alias).symlink_to(asset)
    world.record_version("b", {rel: before})
    world.push("b")
    document = json.loads(content(COLLECTION, "999"))
    document["links"].append({"rel": "item", "href": "./north/alias.json"})
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    REAL["put"](world.server, f"catalog/{alias}", b'{"type":"Feature","id":"alias"}')
    result = asyncio.run(pull_async(URL, root, "roads"))
    assert not result.success
    assert asset.read_bytes() == before


def test_pull_keeps_a_valid_style_when_remote_json_is_malformed(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/styles/default.json"
    style = root / rel
    before = style.read_bytes()
    RemoteRecord(root, URL, "http://staging").save({rel: document_digest(rel, before)})
    document = json.loads(content(COLLECTION, "999"))
    document["assets"] = {"style": {"href": "./styles/default.json"}}
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    REAL["put"](world.server, f"catalog/{rel}", b"not JSON")
    result = asyncio.run(pull_async(URL, root, "roads", force=True))
    assert not result.success
    assert style.read_bytes() == before


def _new_remote_version(requests: list[World], tmp_path: Path) -> World:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    return world


def test_pull_retry_repairs_index_after_manifest_publication(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module

    world = _new_remote_version(requests, tmp_path)
    root = world.roots["a"]
    with monkeypatch.context() as failing:

        def fail_index(*_args: Any, **_kwargs: Any) -> None:
            raise OSError("index write failed")

        failing.setattr(pull_module, "update_catalog_index", fail_index)
        with pytest.raises(OSError, match="index write failed"):
            asyncio.run(pull_async(URL, root, "roads"))
    assert json.loads((root / "roads/versions.json").read_bytes())["current_version"] == "1.0.1"
    assert asyncio.run(pull_async(URL, root, "roads")).success
    entry = json.loads((root / "versions.json").read_bytes())["collections"]["roads"]
    assert isinstance(entry, dict)
    assert (entry["current_version"], entry["asset_count"], entry["total_size_bytes"]) == (
        "1.0.1",
        2,
        6,
    )


@pytest.mark.parametrize("restore", [False, True])
def test_pull_switches_to_a_snapshot_with_identical_bytes_at_a_new_href(
    requests: list[World], tmp_path: Path, restore: bool
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/north/north.parquet"
    moved = "roads/north/moved.parquet"
    before = (root / rel).read_bytes()
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    newer = json.loads(json.dumps(manifest["versions"][0]))
    newer["version"] = "1.0.1"
    newer["assets"]["north/north.parquet"]["href"] = moved
    manifest["versions"].append(newer)
    write_json(root / "roads/versions.json", manifest)
    manifest["current_version"] = newer["version"]
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    REAL["put"](world.server, f"catalog/{moved}", before)
    assert asyncio.run(pull_async(URL, root, "roads", restore=restore)).success
    assert (root / moved).read_bytes() == before


@pytest.mark.parametrize("same_version", [False, True])
def test_clone_manifest_checked_at_the_actual_download(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, same_version: bool
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    real_fetch = pull_module._fetch_remote_versions_async
    key = "catalog/roads/versions.json"
    rel = "roads/north/north.parquet"
    newer_bytes = b"new snapshot"
    calls = 0

    async def publish_after_check(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        result = await real_fetch(*args, **kwargs)
        calls += 1
        if calls == 2:
            manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
            newer = json.loads(json.dumps(manifest["versions"][-1]))
            newer["assets"]["north/north.parquet"].update(
                sha256=hashlib.sha256(newer_bytes).hexdigest(), size_bytes=len(newer_bytes)
            )
            if same_version:
                manifest["versions"][-1] = newer
            else:
                newer["version"] = "1.0.1"
                manifest["versions"].append(newer)
                manifest["current_version"] = newer["version"]
            REAL["put"](world.server, f"catalog/{rel}", newer_bytes)
            REAL["put"](world.server, key, json.dumps(manifest).encode())
        return result

    monkeypatch.setattr(pull_module, "_fetch_remote_versions_async", publish_after_check)
    target = tmp_path / "clone"
    result = clone(URL, target, collection="roads")
    assert result.success == (not same_version)
    manifest = json.loads((target / "roads/versions.json").read_bytes())
    current = next(v for v in manifest["versions"] if v["version"] == manifest["current_version"])
    assert (
        current["assets"]["north/north.parquet"]["sha256"]
        == hashlib.sha256((target / rel).read_bytes()).hexdigest()
    )


def test_clone_generated_files_and_backups_have_no_http_credentials(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from urllib.parse import urlsplit

    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    start(requests, tmp_path)
    remote = "https://reader:my-password@example.org/catalog?user=my-user&token=my-token"
    monkeypatch.setattr(
        pull_module,
        "parse_object_store_url",
        lambda url: ("s3://bucket", urlsplit(url).path.strip("/")),
    )
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    monkeypatch.chdir(tmp_path)
    target = tmp_path / "catalog"
    invocation = CliRunner().invoke(cli, ["clone", remote, "-c", "roads"], catch_exceptions=False)
    assert invocation.exit_code == 0, invocation.output
    lines = [invocation.output]
    missing = clone(
        remote, tmp_path / "missing", collection="absent", report=lambda _, line: lines.append(line)
    )
    assert not missing.success
    for secret in ("my-password", "my-user", "my-token"):
        assert secret not in str(target)
        assert secret not in "\n".join([*lines, *missing.errors])
    assert (target / ".portolan/replaced").exists()
    for path in target.rglob("*"):
        if path.is_file():
            assert all(
                secret not in path.read_bytes()
                for secret in (b"my-password", b"my-user", b"my-token")
            ), path


def test_clone_retries_when_an_empty_collection_gets_its_first_version(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    empty = {**manifest, "current_version": None, "versions": []}
    REAL["put"](world.server, key, json.dumps(empty).encode())
    first_bytes = b"first asset"
    manifest["versions"][0]["assets"]["new.parquet"] = {
        "href": UNTRACKED,
        "sha256": hashlib.sha256(first_bytes).hexdigest(),
        "size_bytes": len(first_bytes),
    }
    real_fetch = pull_module._fetch_remote_versions_async

    async def publish_first_version(*args: Any, **kwargs: Any) -> Any:
        result = await real_fetch(*args, **kwargs)
        if result.current_version is None:
            REAL["put"](world.server, f"catalog/{UNTRACKED}", first_bytes)
            REAL["put"](world.server, key, json.dumps(manifest).encode())
        return result

    monkeypatch.setattr(pull_module, "_fetch_remote_versions_async", publish_first_version)
    target = tmp_path / "clone"
    assert clone(URL, target, collection="roads").success
    assert (target / UNTRACKED).read_bytes() == first_bytes


def test_failed_final_version_check_reports_the_preserved_local_document(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module

    world = start(requests, tmp_path)
    world.edit("a", COLLECTION)
    world.add("b")
    world.push("b")
    root = world.roots["a"]
    before = (root / COLLECTION).read_bytes()
    real_fetch = pull_module._fetch_remote_versions_async
    calls = 0

    async def fail_final_check(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise pull_module.PullError("final fetch failed")
        return await real_fetch(*args, **kwargs)

    monkeypatch.setattr(pull_module, "_fetch_remote_versions_async", fail_final_check)
    lines: list[str] = []
    result = asyncio.run(pull_async(URL, root, "roads", report=lambda _, line: lines.append(line)))
    assert not result.success
    assert "final fetch failed" in lines
    (backup,) = (root / ".portolan/replaced").glob(f"*/{COLLECTION}")
    assert backup.read_bytes() == before
    assert any(
        COLLECTION in line and backup.parent.parent.relative_to(root).as_posix() in line
        for line in lines
    )


def test_named_file_alias_cannot_replace_manifest_asset(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    asset = root / "roads/north/north.parquet"
    before = asset.read_bytes()
    readme = root / "roads/README.md"
    readme.unlink()
    readme.symlink_to(asset)
    REAL["put"](world.server, "catalog/roads/README.md", b"new readme")

    result = asyncio.run(pull_async(URL, root, "roads", force=True))

    assert not result.success
    assert asset.read_bytes() == before


def test_conflicting_manifest_destinations_fail_before_any_asset_write(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/north/north.parquet"
    before = (root / rel).read_bytes()
    alias = "roads/alias.parquet"
    (root / alias).symlink_to(root / rel)
    world.record_version("b", {rel: b"new bytes", alias: before})
    other = world.roots["b"]
    (other / rel).write_bytes(b"new bytes")
    (other / alias).write_bytes(before)
    assert not world.push("b").startswith("failed")

    result = asyncio.run(pull_async(URL, root, "roads"))

    assert not result.success
    assert (root / rel).read_bytes() == before


@pytest.mark.parametrize("every", [False, True])
def test_item_alias_cannot_replace_another_collections_asset(
    requests: list[World], tmp_path: Path, every: bool
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    target = root / "roads/sub/sub.parquet"
    alias = "roads/alias.json"
    (root / alias).symlink_to(target)
    document = json.loads(content(COLLECTION, "999"))
    document["links"].append({"rel": "item", "href": "alias.json"})
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    REAL["put"](world.server, f"catalog/{alias}", b'{"type":"Feature","id":"alias"}')

    if every:
        success = asyncio.run(pull_all_collections_async(URL, root, force=True)).success
    else:
        success = asyncio.run(pull_async(URL, root, "roads", force=True)).success

    assert not success
    assert target.read_bytes() == b"sub"


def test_pull_rechecks_same_version_snapshot(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module

    world = _new_remote_version(requests, tmp_path)
    root = world.roots["a"]
    key = "catalog/roads/versions.json"
    real_download = pull_module._download_assets_async

    async def publish_during_download(*args: Any, **kwargs: Any) -> Any:
        result = await real_download(*args, **kwargs)
        manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
        asset = manifest["versions"][-1]["assets"]["north/north.parquet"]
        asset["sha256"] = hashlib.sha256(b"forced").hexdigest()
        REAL["put"](world.server, "catalog/" + asset["href"], b"forced")
        REAL["put"](world.server, key, json.dumps(manifest).encode())
        return result

    monkeypatch.setattr(pull_module, "_download_assets_async", publish_during_download)
    before = (root / "roads/versions.json").read_bytes()
    assert not asyncio.run(pull_async(URL, root, "roads")).success
    assert (root / "roads/versions.json").read_bytes() == before


@pytest.mark.parametrize("cloning", [False, True])
@pytest.mark.parametrize("absolute", [False, True])
def test_incoming_item_role_protects_a_missing_noncanonical_item(
    requests: list[World], tmp_path: Path, cloning: bool, absolute: bool
) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    rel = "roads/north/other.json"
    document = json.loads(content(COLLECTION, "999"))
    document["links"].append(
        {"rel": "item", "href": f"{URL}/{rel}" if absolute else "north/other.json"}
    )
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    _publish_bad_item_asset(world, rel)
    root = tmp_path / "clone" if cloning else world.roots["a"]

    result = (
        clone(URL, root, collection="roads")
        if cloning
        else asyncio.run(pull_async(URL, root, "roads"))
    )

    assert not result.success
    assert not (root / rel).exists()
    if cloning:
        assert not (root / "roads/versions.json").exists()


def test_clone_refreshes_named_files_on_retry(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    key = "catalog/roads/versions.json"
    style = "catalog/roads/styles/default.json"
    document = json.loads(content(COLLECTION, "999"))
    document["assets"] = {"style": {"href": "styles/default.json"}}
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    REAL["put"](world.server, style, b'{"version":8,"name":"old"}')
    real_download = pull_module._download_bytes
    landed = False

    async def publish_after_style(store: Any, remote_key: str) -> bytes:
        nonlocal landed
        body = await real_download(store, remote_key)
        if remote_key == style and not landed:
            landed = True
            manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
            version = {**manifest["versions"][-1], "version": "1.0.1"}
            manifest["versions"].append(version)
            manifest["current_version"] = version["version"]
            REAL["put"](world.server, key, json.dumps(manifest).encode())
            REAL["put"](world.server, style, b'{"version":8,"name":"new"}')
        return body

    monkeypatch.setattr(pull_module, "_download_bytes", publish_after_style)
    root = tmp_path / "clone"
    assert clone(URL, root, collection="roads").success
    assert landed
    assert json.loads((root / "roads/styles/default.json").read_bytes())["name"] == "new"


def test_clone_reconciles_a_stale_remote_root_index(requests: list[World], tmp_path: Path) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    stale_index = bytes(REAL["get"](world.server, "catalog/versions.json").bytes())
    world.add("b")
    world.push("b")
    assert bytes(REAL["get"](world.server, "catalog/versions.json").bytes()) == stale_index

    root = tmp_path / "clone"
    assert clone(URL, root, collection="roads").success
    index = json.loads((root / "versions.json").read_bytes())
    assert index["collections"]["roads"]["current_version"] == "1.0.1"


@pytest.mark.parametrize("empty", [False, True])
def test_clone_fails_when_the_final_manifest_is_missing(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, empty: bool
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    key = "catalog/roads/versions.json"
    if empty:
        manifest = world.manifest()
        manifest.update(current_version=None, versions=[])
        world.put_manifest(manifest)
    real_download = pull_module._download_bytes

    async def disappear(store: Any, remote_key: str) -> bytes:
        if remote_key == key:
            REAL["delete"](world.server, key)
        return await real_download(store, remote_key)

    monkeypatch.setattr(pull_module, "_download_bytes", disappear)
    assert not clone(URL, tmp_path / "clone", collection="roads").success


@pytest.mark.parametrize("rel", ["roads/roads.json", "roads/north/legend/legend.json"])
def test_clone_accepts_versioned_json_assets(
    requests: list[World], tmp_path: Path, rel: str
) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    root = world.roots["b"]
    body = b'{"type":"Feature","properties":{"legend":true},"geometry":null}'
    asset = root / rel
    asset.parent.mkdir(parents=True, exist_ok=True)
    asset.write_bytes(body)
    world.record_version(
        "b",
        {"roads/north/north.parquet": (root / "roads/north/north.parquet").read_bytes(), rel: body},
    )
    assert not world.push("b").startswith("failed")

    target = tmp_path / "clone"
    assert clone(URL, target, collection="roads").success
    assert (target / rel).read_bytes() == body


def test_clone_accepts_uppercase_manifest_digests(requests: list[World], tmp_path: Path) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    manifest = world.manifest()
    for asset in manifest["versions"][-1]["assets"].values():
        asset["sha256"] = asset["sha256"].upper()
    world.put_manifest(manifest)
    target = tmp_path / "clone"
    assert clone(URL, target, collection="roads").success
    assert (target / "roads/north/north.parquet").read_bytes() == (
        world.roots["a"] / "roads/north/north.parquet"
    ).read_bytes()


def test_bad_local_manifest_keeps_other_collection_results(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    path = root / "roads/sub/versions.json"
    manifest = json.loads(path.read_bytes())
    manifest["versions"][-1]["assets"] = []
    write_json(path, manifest)

    result = asyncio.run(pull_all_collections_async(URL, root))

    assert not result.success
    assert result.successful_collections == 1
    assert result.failed_collections == 1
    assert set(result.collection_errors) == {"roads/sub"}


def test_pull_accepts_a_new_versioned_non_item_json_in_an_existing_directory(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    rel = "roads/styles/styles.json"
    old = world.roots["a"] / rel
    old.write_bytes(b'{"name":"old"}')
    new = world.roots["b"] / rel
    new.write_bytes(b'{"name":"new"}')
    world.record_version(
        "b",
        {
            "roads/north/north.parquet": (
                world.roots["b"] / "roads/north/north.parquet"
            ).read_bytes(),
            rel: new.read_bytes(),
        },
    )
    assert not world.push("b").startswith("failed")

    result = asyncio.run(pull_async(URL, world.roots["a"], "roads"))

    assert result.success
    assert old.read_bytes() == new.read_bytes()


def test_clone_retry_refreshes_a_named_file_removed_from_the_manifest(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    rel = "roads/styles/default.json"
    key = "catalog/roads/versions.json"
    old = b'{"version":8,"name":"old"}'
    new = b'{"version":8,"name":"new"}'
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    manifest["versions"][-1]["assets"]["style"] = {
        "href": rel,
        "sha256": hashlib.sha256(old).hexdigest(),
        "size_bytes": len(old),
    }
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    REAL["put"](world.server, f"catalog/{rel}", old)
    document = json.loads(content(COLLECTION, "999"))
    document["assets"] = {"style": {"href": "styles/default.json"}}
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    real_tree = pull_module._download_stac_tree
    landed = False

    async def publish_before_tree(*args: Any, **kwargs: Any) -> Any:
        nonlocal landed
        if not landed:
            landed = True
            version = {**manifest["versions"][-1], "version": "1.0.1"}
            version["assets"] = {
                name: asset for name, asset in version["assets"].items() if name != "style"
            }
            manifest["versions"].append(version)
            manifest["current_version"] = version["version"]
            REAL["put"](world.server, key, json.dumps(manifest).encode())
            REAL["put"](world.server, f"catalog/{rel}", new)
        return await real_tree(*args, **kwargs)

    monkeypatch.setattr(pull_module, "_download_stac_tree", publish_before_tree)
    target = tmp_path / "clone"
    assert clone(URL, target, collection="roads").success
    assert landed
    assert (target / rel).read_bytes() == new


def test_pull_rejects_an_invalid_digest_even_when_versions_match(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    key = "catalog/roads/versions.json"
    manifest = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    manifest["versions"][-1]["assets"]["north/north.parquet"]["sha256"] = "invalid"
    write_json(root / "roads/versions.json", manifest)
    REAL["put"](world.server, key, json.dumps(manifest).encode())
    result = asyncio.run(pull_async(URL, root, "roads"))
    assert not result.success


def test_pull_publishes_the_fallback_current_snapshot(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    world.add("b")
    world.push("b")
    root = world.roots["a"]
    key = "catalog/roads/versions.json"
    remote = json.loads(bytes(REAL["get"](world.server, key).bytes()))
    remote["current_version"] = None
    REAL["put"](world.server, key, json.dumps(remote).encode())
    assert asyncio.run(pull_async(URL, root, "roads")).success
    from portolan_core.versions import read_versions

    current = read_versions(root / "roads/versions.json").current_snapshot
    assert current is not None
    assert current.version == "1.0.1"
    index = json.loads((root / "versions.json").read_bytes())
    assert index["collections"]["roads"]["current_version"] == "1.0.1"


def test_clone_empty_collection_removes_its_stale_root_summary(
    requests: list[World], tmp_path: Path
) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    manifest = world.manifest()
    manifest.update(current_version=None, versions=[])
    world.put_manifest(manifest)
    root = tmp_path / "clone"
    assert clone(URL, root, collection="roads").success
    assert "roads" not in json.loads((root / "versions.json").read_bytes())["collections"]


def test_direct_http_pull_reports_no_credentials_from_document_errors(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging
    from urllib.parse import urlsplit

    from portolan_cli.sync import pull as pull_module

    world = start(requests, tmp_path)
    world.add("b")
    assert not world.push("b").startswith("failed")
    remote = "https://reader:my-password@example.org/catalog?user=my-user&token=my-token"
    monkeypatch.setattr(
        pull_module,
        "parse_object_store_url",
        lambda url: ("s3://bucket", urlsplit(url).path.strip("/")),
    )
    real_download = pull_module._download_bytes

    async def fail(store: Any, remote_key: str) -> bytes:
        if remote_key.endswith("collection.json"):
            logging.getLogger("test.remote").warning("Fetching %s", remote)
            raise OSError(f"Could not fetch {remote}")
        return await real_download(store, remote_key)

    monkeypatch.setattr(pull_module, "_download_bytes", fail)
    lines: list[str] = []
    result = asyncio.run(
        pull_async(remote, world.roots["a"], "roads", report=lambda _, line: lines.append(line))
    )
    assert not result.success
    from click.testing import CliRunner

    from portolan_cli.cli import cli
    from portolan_cli.sync.transport import clone

    assert result.error is not None
    assert "Could not fetch" in result.error
    all_result = asyncio.run(pull_all_collections_async(remote, world.roots["a"]))
    assert not all_result.success
    outputs = [result.error, "\n".join(lines), caplog.text, str(all_result.collection_errors)]
    for options in ([], ["--json"]):
        cli_result = CliRunner().invoke(
            cli, ["pull", remote, "-c", "roads", "--catalog", str(world.roots["a"]), *options]
        )
        assert cli_result.exit_code == 1, cli_result.output
        outputs.append(cli_result.output)
    cloned = clone(remote, tmp_path / "clone", collection="roads")
    assert not cloned.success
    outputs.extend(cloned.errors)
    cli_clone = CliRunner().invoke(
        cli, ["clone", remote, str(tmp_path / "cli-clone"), "-c", "roads", "--json"]
    )
    assert cli_clone.exit_code == 1, cli_clone.output
    outputs.append(cli_clone.output)
    for secret in ("my-password", "my-user", "my-token"):
        assert all(secret not in output for output in outputs)


@pytest.mark.parametrize("retired", [False, True])
def test_standalone_push_cannot_publish_another_collections_asset_as_metadata(
    requests: list[World], tmp_path: Path, retired: bool
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/sub/sub.parquet"
    if retired:
        local = root / "roads/sub/versions.json"
        manifest = json.loads(local.read_bytes())
        version = {**manifest["versions"][-1], "version": "1.0.1", "assets": {}, "changes": []}
        manifest["versions"].append(version)
        manifest["current_version"] = version["version"]
        write_json(local, manifest)
    (root / rel).write_bytes(b"uncommitted nested asset")
    document = json.loads((root / COLLECTION).read_bytes())
    document["assets"] = {"reference": {"href": "sub/sub.parquet"}}
    write_json(root / COLLECTION, document)

    assert not world.push("a").startswith("failed")
    assert bytes(REAL["get"](world.server, f"catalog/{rel}").bytes()) == b"sub"


def test_forced_pull_publishes_an_empty_snapshot(requests: list[World], tmp_path: Path) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    manifest = world.manifest()
    manifest.update(current_version=None, versions=[])
    world.put_manifest(manifest)

    assert asyncio.run(pull_async(URL, root, "roads", force=True)).success
    assert json.loads((root / "roads/versions.json").read_bytes()) == manifest
    assert "roads" not in json.loads((root / "versions.json").read_bytes())["collections"]


def test_push_refuses_an_item_link_to_another_collections_manifest(
    requests: list[World], tmp_path: Path
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    rel = "roads/sub/versions.json"
    before = bytes(REAL["get"](world.server, f"catalog/{rel}").bytes())
    document = json.loads((root / COLLECTION).read_bytes())
    document["links"].append({"rel": "item", "href": "sub/versions.json"})
    write_json(root / COLLECTION, document)
    result = world.run("a", lambda report: push_async(root, "roads", URL, report=report))
    assert result.startswith("failed")
    assert rel in result
    assert bytes(REAL["get"](world.server, f"catalog/{rel}").bytes()) == before


@pytest.mark.parametrize(
    ("advertised", "list_allowed"), [(True, True), (False, True), (False, False)]
)
def test_partial_clone_push_preserves_remote_only_asset(
    requests: list[World],
    tmp_path: Path,
    advertised: bool,
    list_allowed: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    world = start(requests, tmp_path)
    if advertised:
        root_catalog = json.loads(world.remote("catalog.json"))
        root_catalog["links"].append({"rel": "child", "href": "roads/sub/collection.json"})
        REAL["put"](world.server, "catalog/catalog.json", json.dumps(root_catalog).encode())
    target = tmp_path / "partial"
    runner = CliRunner()
    result = runner.invoke(cli, ["clone", URL, str(target), "-c", "roads"])
    assert result.exit_code == 0, result.output
    assert not (target / "roads/sub/versions.json").exists()
    file = target / "roads/sub/sub.parquet"
    file.parent.mkdir(exist_ok=True)
    file.write_bytes(b"edited")
    collection = json.loads((target / COLLECTION).read_bytes())
    collection["assets"] = {"reference": {"href": "sub/sub.parquet"}}
    write_json(target / COLLECTION, collection)
    if not list_allowed:
        from obstore.exceptions import PermissionDeniedError

        def denied(*args: Any, **kwargs: Any) -> Any:
            raise PermissionDeniedError("listing denied")

        monkeypatch.setattr(obstore, "list", denied)
    result = runner.invoke(cli, ["push", URL, "-c", "roads", "--catalog", str(target)])
    assert result.exit_code == 0, result.output
    assert bytes(REAL["get"](world.server, "catalog/roads/sub/sub.parquet").bytes()) == b"sub"


@pytest.mark.parametrize("rel", [COLLECTION, "roads/north/north.json"])
def test_clone_rejects_missing_required_document(
    requests: list[World], tmp_path: Path, rel: str
) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    REAL["delete"](world.server, f"catalog/{rel}")
    target = tmp_path / "clone"
    assert not clone(URL, target, collection="roads").success
    assert not (target / "roads/versions.json").exists()


@pytest.mark.parametrize("malformed_href", [False, True])
def test_pull_protects_linked_item_when_local_assets_are_malformed(
    requests: list[World], tmp_path: Path, malformed_href: bool
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    href = "roads/noncanonical.json"
    item = root / href
    item.write_bytes(b'{"type":"Feature","id":"local"}')
    collection = json.loads((root / COLLECTION).read_bytes())
    collection.update(assets=["invalid"], links=[{"rel": "item", "href": "noncanonical.json"}])
    if malformed_href:
        collection["links"].insert(0, {"rel": "item", "href": "https://["})
    write_json(root / COLLECTION, collection)
    other = world.roots["b"]
    (other / href).write_bytes(b"replacement")
    world.record_version("b", {href: b"replacement"})
    world.push("b")
    result = asyncio.run(pull_async(URL, root, "roads"))
    assert not result.success
    assert item.read_bytes() == b'{"type":"Feature","id":"local"}'


def _record_shared_snapshot(root: Path, content: bytes) -> None:
    rel = "shared.txt"
    (root / rel).write_bytes(content)
    for collection in ("roads", "roads/sub"):
        file = root / collection / "versions.json"
        manifest = json.loads(file.read_bytes())
        version = {**manifest["versions"][-1], "version": f"2.0.{len(manifest['versions'])}"}
        version["assets"] = {
            **version["assets"],
            "shared": {
                "href": rel,
                "sha256": hashlib.sha256(content).hexdigest(),
                "size_bytes": len(content),
            },
        }
        manifest["versions"].append(version)
        manifest["current_version"] = version["version"]
        write_json(file, manifest)


def _newer_manifest(
    manifest: dict[str, Any], *, shared_content: bytes | None = None
) -> dict[str, Any]:
    version = {**manifest["versions"][-1], "version": "3.0.0"}
    if shared_content is not None:
        version["assets"] = {
            **version["assets"],
            "shared": {
                **version["assets"]["shared"],
                "sha256": hashlib.sha256(shared_content).hexdigest(),
            },
        }
    return {
        **manifest,
        "versions": [*manifest["versions"], version],
        "current_version": "3.0.0",
    }


def _start_shared_world(requests: list[World], tmp_path: Path, *, pull: bool = True) -> World:
    world = start(requests, tmp_path)
    _record_shared_snapshot(world.roots["a"], b"first")
    assert asyncio.run(push_all_collections_async(world.roots["a"], URL)).success
    if pull:
        assert asyncio.run(pull_all_collections_async(URL, world.roots["b"])).success
    return world


def test_coordinated_shared_asset_update_round_trip(requests: list[World], tmp_path: Path) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    other = world.roots["b"]
    for content in (b"first", b"second"):
        _record_shared_snapshot(root, content)
        result = asyncio.run(push_all_collections_async(root, URL))
        assert result.success, result.collection_errors
        assert asyncio.run(pull_all_collections_async(URL, other)).success
        assert (other / "shared.txt").read_bytes() == content


@pytest.mark.parametrize("failure", ["missing-asset", "manifest-upload", "readme-upload"])
def test_failed_shared_owner_push_preserves_old_snapshot(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    manifests = {c: world.manifest(c) for c in ("roads", "roads/sub")}
    _record_shared_snapshot(root, b"second")

    if failure == "missing-asset":
        path = root / "roads/sub/sub.parquet"
        path.unlink()
        manifest = json.loads((root / "roads/sub/versions.json").read_bytes())
        manifest["versions"][-1]["assets"]["sub.parquet"]["sha256"] = "0" * 64
        write_json(root / "roads/sub/versions.json", manifest)
    else:
        real_put = obstore.put_async
        fail_key = (
            "roads/sub/versions.json" if failure == "manifest-upload" else "roads/sub/README.md"
        )
        if failure == "readme-upload":
            (root / fail_key).write_text("new README")

        async def fail(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
            if key == f"catalog/{fail_key}":
                raise OSError("injected upload failure")
            return await real_put(store, key, *args, **kwargs)

        monkeypatch.setattr(obstore, "put_async", fail)

    if failure == "missing-asset":
        from portolan_cli.sync.push import PushConflictError

        before = world.count
        with pytest.raises(PushConflictError, match=r"sub\.parquet"):
            asyncio.run(push_all_collections_async(root, URL, concurrency=1))
        assert world.count == before
    else:
        result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
        assert not result.success
    assert world.remote("shared.txt") == "first"
    assert {c: world.manifest(c) for c in manifests} == manifests


@pytest.mark.parametrize("newer_manifest", [None, "first", "second", "third", "missing"])
def test_failed_shared_owner_pull_preserves_old_snapshot(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    newer_manifest: str | None,
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    manifests = {c: (other / c / "versions.json").read_bytes() for c in ("roads", "roads/sub")}
    original_document = (other / COLLECTION).read_bytes()
    updated_document = {**json.loads(original_document), "description": "shared update"}
    style = "roads/sub/style.json"
    write_json(root / style, {"version": 8})
    updated_document["links"].append({"rel": "style", "href": "sub/style.json"})
    write_json(root / COLLECTION, updated_document)
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success

    real_get = obstore.get_async

    async def fail(store: Any, key: str, **kwargs: Any) -> Any:
        if (
            key == "catalog/roads/sub/versions.json"
            and (other / "shared.txt").read_bytes() == b"second"
        ):
            if newer_manifest:
                path = other / "roads/versions.json"
                newer = _newer_manifest(
                    json.loads(
                        manifests["roads"]
                        if newer_manifest in {"first", "missing"}
                        else path.read_bytes()
                    ),
                    shared_content=b"third" if newer_manifest == "third" else None,
                )
                # Replace the manifest inode, as an independent local writer does.
                replacement = path.with_suffix(".tmp")
                write_json(replacement, newer)
                replacement.replace(path)
                if newer_manifest == "missing":
                    updated_document["links"].append({"rel": "item", "href": "missing.json"})
                    write_json(other / COLLECTION, updated_document)
            raise OSError("injected manifest download failure")
        return await real_get(store, key, **kwargs)

    monkeypatch.setattr(obstore, "get_async", fail)
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
    assert not result.success
    assert (other / "shared.txt").read_bytes() == (
        b"second" if newer_manifest in {"second", "third", "missing"} else b"first"
    )
    if newer_manifest:
        assert json.loads((other / COLLECTION).read_bytes()) == updated_document
        assert json.loads((other / style).read_bytes()) == {"version": 8}
    else:
        assert (other / COLLECTION).read_bytes() == original_document
        assert not (other / style).exists()
    assert (other / "roads/sub/versions.json").read_bytes() == manifests["roads/sub"]
    if newer_manifest:
        assert (
            json.loads((other / "roads/versions.json").read_bytes())["current_version"] == "3.0.0"
        )
        if newer_manifest in {"second", "third", "missing"}:
            assert "ownership conflicts" in " ".join(result.collection_errors["roads"])
            assert any(
                path.read_bytes() == b"first"
                for path in (other / ".portolan/replaced").glob("shared-*/shared.txt")
            )
    else:
        assert (other / "roads/versions.json").read_bytes() == manifests["roads"]


@pytest.mark.parametrize("prior", [b"mine", None])
def test_forced_shared_pull_restores_exact_edited_or_deleted_asset(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prior: bytes | None
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    manifests = {c: (other / c / "versions.json").read_bytes() for c in ("roads", "roads/sub")}
    target = other / "shared.txt"
    if prior is None:
        target.unlink()
    else:
        target.write_bytes(prior)
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success
    real_get = obstore.get_async
    failed = False

    async def fail(store: Any, key: str, **kwargs: Any) -> Any:
        nonlocal failed
        if (
            key == "catalog/roads/sub/versions.json"
            and target.is_file()
            and target.read_bytes() == b"second"
        ):
            failed = True
            raise OSError("injected manifest download failure")
        return await real_get(store, key, **kwargs)

    monkeypatch.setattr(obstore, "get_async", fail)
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1, force=True))
    assert failed
    assert not result.success
    assert (target.read_bytes() if target.exists() else None) == prior
    assert {c: (other / c / "versions.json").read_bytes() for c in manifests} == manifests


def test_forced_shared_push_restores_exact_drifted_remote_asset(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    manifests = {c: world.manifest(c) for c in ("roads", "roads/sub")}
    REAL["put"](world.server, "catalog/shared.txt", b"drifted")
    _record_shared_snapshot(root, b"second")
    failed = False

    async def fail(key: str) -> None:
        nonlocal failed
        if key == "catalog/roads/sub/versions.json":
            failed = True
            assert world.remote("shared.txt") == "second"
            raise OSError("injected manifest upload failure")

    record_puts(monkeypatch, before=fail)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1, force=True))
    assert failed
    assert not result.success
    assert world.remote("shared.txt") == "drifted"
    assert {c: world.manifest(c) for c in manifests} == manifests


def test_shared_pull_restores_own_partial_document_tree(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module
    from portolan_core.json_io import write_bytes_atomic

    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    manifests = {c: (other / c / "versions.json").read_bytes() for c in ("roads", "roads/sub")}
    original_document = (other / COLLECTION).read_bytes()
    document = json.loads(original_document)
    document["links"].append({"rel": "item", "href": "new-item.json"})
    write_json(root / COLLECTION, document)
    item = "roads/new-item.json"
    write_json(root / item, {"type": "Feature", "id": "new"})
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success
    failed = False

    def fail(path: Path, content: bytes) -> None:
        nonlocal failed
        if path == other / item:
            failed = True
            assert (other / "shared.txt").read_bytes() == b"second"
            assert json.loads((other / COLLECTION).read_bytes()) == document
            raise OSError("injected item write failure")
        write_bytes_atomic(path, content)

    monkeypatch.setattr(pull_module, "write_bytes_atomic", fail)
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
    assert failed
    assert not result.success
    assert (other / "shared.txt").read_bytes() == b"first"
    assert (other / COLLECTION).read_bytes() == original_document
    assert not (other / item).exists()
    assert {c: (other / c / "versions.json").read_bytes() for c in manifests} == manifests


@pytest.mark.parametrize("permission", [False, True])
def test_sync_manifest_failure_is_not_first_sync(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    permission: bool,
) -> None:
    from click.testing import CliRunner
    from obstore.exceptions import PermissionDeniedError

    from portolan_cli.cli import cli
    from portolan_cli.sync import core

    world = start(requests, tmp_path)
    root = world.roots["a"]
    if permission:
        real_get = obstore.get_async

        async def denied(store: Any, key: str, **kwargs: Any) -> Any:
            if key.endswith("roads/versions.json"):
                raise PermissionDeniedError("permission denied")
            return await real_get(store, key, **kwargs)

        monkeypatch.setattr(obstore, "get_async", denied)
    else:
        REAL["put"](world.server, "catalog/roads/versions.json", b"malformed manifest")

    def unexpected(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("sync continued after manifest failure")

    monkeypatch.setattr(core, "_step_scan", unexpected)
    result = CliRunner().invoke(cli, ["sync", URL, "-c", "roads", "--catalog", str(root), "--json"])
    assert result.exit_code == 1, result.output
    assert "first sync" not in result.output
    assert ("permission denied" if permission else "versions.json") in result.output


@pytest.mark.parametrize(
    ("existing", "winning_digest"),
    [(False, "second"), (True, "second"), (True, "first"), (True, "third")],
)
@pytest.mark.parametrize("competing_owner", ["first", "second"])
def test_shared_push_rollback_preserves_newer_manifest_asset(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
    competing_owner: str,
    winning_digest: str,
) -> None:
    world = (
        _start_shared_world(requests, tmp_path, pull=False)
        if existing
        else start(requests, tmp_path)
    )
    _record_shared_snapshot(world.roots["a"], b"second")
    root = world.roots["a"]
    previous = world.manifest()
    real_put = obstore.put_async

    async def fail(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
        manifest_key = (
            "catalog/roads/versions.json"
            if competing_owner == "first"
            else "catalog/roads/sub/versions.json"
        )
        if key == manifest_key:
            newer = _newer_manifest(
                previous
                if winning_digest == "first"
                else json.loads((root / "roads/versions.json").read_bytes()),
                shared_content=b"third" if winning_digest == "third" else None,
            )
            world.put_manifest(newer)
            if competing_owner == "second":
                raise OSError("injected competing publication")
        return await real_put(store, key, *args, **kwargs)

    monkeypatch.setattr(obstore, "put_async", fail)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    assert world.manifest()["current_version"] == "3.0.0"
    assert world.remote("shared.txt") == ("second" if winning_digest == "third" else winning_digest)
    if winning_digest == "second" and not existing:
        assert "newer manifest references" in " ".join(result.collection_errors["roads"])
    elif winning_digest in {"second", "third"}:
        assert "ownership conflicts" in " ".join(result.collection_errors["roads"])
        assert any(
            bytes(REAL["get"](world.server, meta["path"]).bytes()) == b"first"
            for page in REAL["list"](world.server)
            for meta in page
            if meta["path"].endswith("/catalog/shared.txt")
            and ".portolan/push-backup/" in meta["path"]
        )


@pytest.mark.parametrize("direction", ["push", "pull"])
def test_cancelled_shared_snapshot_restores_previous_versions(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, direction: str
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    manifests = {c: world.manifest(c) for c in ("roads", "roads/sub")}
    local = {c: (other / c / "versions.json").read_bytes() for c in manifests}
    _record_shared_snapshot(root, b"second")
    real_put = obstore.put_async
    real_get = obstore.get_async

    async def cancel_after_first() -> None:
        entered, release = asyncio.Event(), asyncio.Event()

        async def hold() -> None:
            entered.set()
            await release.wait()

        async def put(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
            if key == "catalog/roads/sub/versions.json":
                await hold()
            return await real_put(store, key, *args, **kwargs)

        async def get(store: Any, key: str, **kwargs: Any) -> Any:
            if (
                key == "catalog/roads/sub/versions.json"
                and (other / "shared.txt").read_bytes() == b"second"
            ):
                await hold()
            return await real_get(store, key, **kwargs)

        if direction == "push":
            monkeypatch.setattr(obstore, "put_async", put)
        else:
            monkeypatch.setattr(obstore, "get_async", get)
        task = asyncio.create_task(
            push_all_collections_async(root, URL, concurrency=1)
            if direction == "push"
            else pull_all_collections_async(URL, other, concurrency=1)
        )
        await asyncio.wait_for(entered.wait(), timeout=10)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    if direction == "pull":
        assert asyncio.run(push_all_collections_async(root, URL)).success
    asyncio.run(cancel_after_first())
    if direction == "push":
        assert world.remote("shared.txt") == "first"
        assert {c: world.manifest(c) for c in manifests} == manifests
    else:
        assert (other / "shared.txt").read_bytes() == b"first"
        assert {c: (other / c / "versions.json").read_bytes() for c in manifests} == local


@pytest.mark.parametrize("missing", [True, False])
def test_failed_pull_keeps_retired_root_asset_claim(
    requests: list[World], tmp_path: Path, missing: bool
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    other = world.roots["b"]
    data = b"tracked readme"
    (root / "README.md").write_bytes(data)
    world.record_version("a", {"README.md": data})
    assert asyncio.run(push_all_collections_async(root, URL)).success
    assert asyncio.run(pull_all_collections_async(URL, other)).success
    manifest = (other / "roads/versions.json").read_bytes()
    (root / "README.md").write_bytes(b"ordinary readme")
    (root / UNTRACKED).write_bytes(b"new asset")
    world.record_version("a", {UNTRACKED: b"new asset"})
    assert asyncio.run(push_all_collections_async(root, URL, force=True)).success
    if missing:
        REAL["delete"](world.server, f"catalog/{UNTRACKED}")

    result = asyncio.run(pull_all_collections_async(URL, other, force=True))
    assert result.success == (not missing)
    if missing:
        assert (other / "roads/versions.json").read_bytes() == manifest
    else:
        assert (
            json.loads((other / "roads/versions.json").read_bytes())["current_version"]
            == world.manifest()["current_version"]
        )
    assert (other / "README.md").read_bytes() == (data if missing else b"ordinary readme")


def test_pull_invalid_shared_owner_does_not_abort_unrelated_collection(
    requests: list[World], tmp_path: Path
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    _record_shared_snapshot(root, b"second")
    unrelated = "roads/sub/roads/sub"
    for checkout in (root, other):
        World.nest(checkout / "roads/sub")
        path = checkout / unrelated / "versions.json"
        own = json.loads(path.read_bytes())
        own["versions"][-1]["assets"]["sub.parquet"]["href"] = f"{unrelated}/sub.parquet"
        write_json(path, own)
    assert asyncio.run(push_all_collections_async(root, URL)).success
    bad = other / "roads/versions.json"
    manifest = json.loads(bad.read_bytes())
    manifest["versions"][-1]["assets"]["unsafe"] = {
        "href": "../outside.parquet",
        "sha256": "0" * 64,
        "size_bytes": 1,
    }
    write_json(bad, manifest)
    # The malformed snapshot is also in remote history, so it is not divergent.
    published = world.manifest()
    published["versions"][-2] = manifest["versions"][-1]
    world.put_manifest(published)
    remote = world.manifest(unrelated)
    version = {**remote["versions"][-1], "version": "2.0.0"}
    remote["versions"].append(version)
    remote["current_version"] = "2.0.0"
    world.put_manifest(remote, unrelated)

    result = asyncio.run(pull_all_collections_async(URL, other))
    assert not result.success
    assert "../outside.parquet" in " ".join(result.collection_errors["roads"])
    assert (other / "shared.txt").read_bytes() == b"first"
    assert unrelated not in result.collection_errors
    assert (
        json.loads((other / unrelated / "versions.json").read_bytes())["current_version"] == "2.0.0"
    )


@pytest.mark.parametrize("kind", ["item", "child", "null-asset"])
def test_clone_skips_refused_paths_and_tolerates_null_assets(
    requests: list[World], tmp_path: Path, kind: str
) -> None:
    from portolan_cli.sync.transport import clone

    world = start(requests, tmp_path)
    document = json.loads(bytes(REAL["get"](world.server, f"catalog/{COLLECTION}").bytes()))
    name, stac_type = ("item.json", "Feature") if kind == "item" else ("catalog.json", "Catalog")
    if kind == "null-asset":
        document["assets"] = {"gone": None}
    else:
        document["links"].append({"rel": kind, "href": f"../.portolan/{name}"})
        REAL["put"](
            world.server, f"catalog/.portolan/{name}", json.dumps({"type": stac_type}).encode()
        )
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    target = tmp_path / "clone"
    messages: list[tuple[str, str]] = []
    result = clone(
        URL, target, collection="roads", report=lambda level, msg: messages.append((level, msg))
    )
    assert result.success, result.errors
    assert (target / "roads/versions.json").exists()
    if kind == "null-asset":
        assert json.loads((target / COLLECTION).read_bytes())["assets"] == {"gone": None}
    else:
        assert not (target / ".portolan" / name).exists()
        warnings = [
            msg
            for level, msg in messages
            if level == "warn" and "Refused unpublished remote paths" in msg
        ]
        assert len(warnings) == 1
        assert f".portolan/{name}" in warnings[0]


def test_empty_collection_push_can_be_cloned(requests: list[World], tmp_path: Path) -> None:
    from portolan_cli.sync.transport import clone

    world = World(tmp_path)
    requests.append(world)
    world.writer.name = "a"
    root = write_catalog(world.roots["a"])
    write_json(
        root / "roads/versions.json",
        {
            "spec_version": "1.0.0",
            "current_version": None,
            "versions": [],
        },
    )
    assert asyncio.run(push_all_collections_async(root, URL)).success
    target = tmp_path / "clone"
    result = clone(URL, target, collection="roads")
    assert result.success, result.errors
    assert json.loads((target / "roads/versions.json").read_bytes())["versions"] == []


@pytest.mark.parametrize("edited", [False, True])
def test_successful_pull_refreshes_retired_collection_readme(
    requests: list[World], tmp_path: Path, edited: bool
) -> None:
    world = start(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    rel = "roads/README.md"
    (root / rel).write_bytes(b"tracked readme")
    world.record_version("a", {rel: b"tracked readme"})
    assert asyncio.run(push_async(root, "roads", URL, force=True)).success
    assert asyncio.run(pull_async(URL, other, "roads", force=True)).success
    if edited:
        (other / rel).write_bytes(b"local edit")
    (root / rel).write_bytes(b"000")
    world.record_version("a", {})
    assert asyncio.run(push_async(root, "roads", URL, force=True)).success
    result = asyncio.run(pull_async(URL, other, "roads"))
    assert result.success
    assert (other / rel).read_bytes() == b"000"
    if edited:
        assert any(
            p.read_bytes() == b"local edit"
            for p in (other / ".portolan/replaced").rglob("README.md")
        )


def test_shared_push_drains_failed_owners_other_uploads(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    _record_shared_snapshot(root, b"second")
    doc = root / "roads/sub/collection.json"
    write_json(
        doc,
        {
            **json.loads(doc.read_bytes()),
            "assets": {name: {"href": name} for name in ("a.txt", "b.txt")},
        },
    )
    for name in ("a.txt", "b.txt"):
        (doc.parent / name).write_bytes(b"new")
    real_put = obstore.put_async

    async def run() -> None:
        entered, release = asyncio.Event(), asyncio.Event()

        async def fail(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
            if key.endswith("roads/sub/a.txt"):
                await entered.wait()
                raise Killed
            if key.endswith("roads/sub/b.txt"):
                entered.set()
                await release.wait()
            return await real_put(store, key, *args, **kwargs)

        monkeypatch.setattr(obstore, "put_async", fail)
        operation = asyncio.create_task(push_all_collections_async(root, URL, concurrency=1))
        await asyncio.wait_for(entered.wait(), timeout=10)
        done, _ = await asyncio.wait({operation}, timeout=0.1)
        release.set()
        result = await operation
        assert not result.success
        assert not done, "rollback began before a sibling upload ended"
        assert (
            "Could not roll back catalog/roads/sub/b.txt: the store does not support conditional deletion"
            in result.collection_errors["roads/sub"]
        )

    asyncio.run(run())
    assert world.remote("shared.txt") == "first"
    assert world.remote("roads/sub/b.txt") == "new"


@pytest.mark.parametrize("rel", ["README.md", "roads/README.md"])
def test_no_list_protects_nonancestor_manifest_asset(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rel: str
) -> None:
    from click.testing import CliRunner
    from obstore.exceptions import PermissionDeniedError

    from portolan_cli.cli import cli

    world = start(requests, tmp_path)
    manifest = world.manifest("roads/sub")
    manifest["versions"][-1]["assets"]["root-readme"] = {
        "href": rel,
        "sha256": hashlib.sha256(b"000").hexdigest(),
        "size_bytes": 3,
    }
    world.put_manifest(manifest, "roads/sub")
    index = json.loads(world.remote("versions.json"))
    index["collections"].pop("roads/sub", None)
    REAL["put"](world.server, "catalog/versions.json", json.dumps(index).encode())
    target = tmp_path / "partial"
    runner = CliRunner()
    result = runner.invoke(cli, ["clone", URL, str(target), "-c", "roads"])
    assert result.exit_code == 0, result.output
    (target / rel).write_text("edited")

    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionDeniedError("listing denied")

    monkeypatch.setattr(obstore, "list", denied)
    result = runner.invoke(cli, ["push", URL, "-c", "roads", "--catalog", str(target), "--force"])
    assert result.exit_code == 1, result.output
    assert rel in result.output
    assert world.remote(rel) == "000"


@pytest.mark.parametrize("unreadable", ["unrelated", "roads/sub"])
def test_shared_pull_refuses_unknown_local_ownership_before_writes(
    requests: list[World], tmp_path: Path, unreadable: str
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    independent = "lakes"
    (root / independent).mkdir()
    write_json(root / independent / "collection.json", {"type": "Collection", "id": independent})
    write_json(
        root / independent / "versions.json",
        {"spec_version": "1.0.0", "current_version": None, "versions": []},
    )
    assert asyncio.run(push_async(root, independent, URL)).success
    shutil.copytree(root / independent, other / independent)
    assert asyncio.run(pull_async(URL, other, independent)).success
    document = root / independent / "collection.json"
    write_json(document, {"type": "Collection", "id": independent, "description": "new"})
    assert asyncio.run(push_async(root, independent, URL)).success
    malformed = other / unreadable / "versions.json"
    malformed.parent.mkdir(exist_ok=True)
    malformed.write_text("{}")
    before = {c: (other / c / "versions.json").read_bytes() for c in ("roads", "roads/sub")}
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
    assert not result.success
    assert (other / "shared.txt").read_bytes() == b"first"
    assert {c: (other / c / "versions.json").read_bytes() for c in before} == before
    assert unreadable in str(result.collection_errors)
    assert independent not in result.collection_errors
    assert (other / independent / "collection.json").read_bytes() == document.read_bytes()


def test_pull_enriches_assets_after_null_placeholder(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.sync import pull as pull_module

    world = start(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    document = json.loads((root / COLLECTION).read_bytes())
    document["assets"] = {"empty": None, "valid": {"href": "https://example.org/data"}}
    write_json(root / COLLECTION, document)
    world.add("a")
    document["description"] = "new version"
    write_json(root / COLLECTION, document)
    assert asyncio.run(push_async(root, "roads", URL)).success

    async def size(url: str) -> int:
        return 42

    monkeypatch.setattr(pull_module, "get_remote_file_size_async", size)
    assert asyncio.run(pull_async(URL, other, "roads")).success
    assert json.loads((other / COLLECTION).read_bytes())["assets"]["valid"]["file:size"] == 42


@pytest.mark.parametrize("race_key", ["roads/versions.json", "shared.txt", "backup"])
def test_shared_push_rollback_is_conditional(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, race_key: str
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    _record_shared_snapshot(root, b"second")
    adopted = json.loads((root / "roads/versions.json").read_bytes())
    real_put, real_head, real_get = obstore.put_async, obstore.head_async, obstore.get_async
    failed = False
    won = False

    async def put(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
        nonlocal failed
        if key == "catalog/roads/sub/versions.json":
            failed = True
            raise OSError("injected failure")
        return await real_put(store, key, *args, **kwargs)

    async def head(store: Any, key: str, **kwargs: Any) -> Any:
        nonlocal won
        meta = await real_head(store, key, **kwargs)
        if failed and not won and key == f"catalog/{race_key}":
            world.put_manifest(_newer_manifest(adopted))
            won = True
        return meta

    async def get(store: Any, key: str, **kwargs: Any) -> Any:
        nonlocal won
        result = await real_get(store, key, **kwargs)
        if (
            failed
            and not won
            and race_key == "backup"
            and key.endswith("/catalog/shared.txt")
            and ".portolan/push-backup/" in key
        ):
            world.put_manifest(_newer_manifest(adopted))
            won = True
        return result

    monkeypatch.setattr(obstore, "get_async", get)
    monkeypatch.setattr(obstore, "put_async", put)
    monkeypatch.setattr(obstore, "head_async", head)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    assert won
    assert world.manifest()["current_version"] == "3.0.0"
    assert world.remote("shared.txt") == "second"
    assert "ownership conflicts" in " ".join(result.collection_errors["roads"])


@pytest.mark.parametrize(("existing", "competing"), [(False, True), (True, True), (False, False)])
def test_shared_push_keeps_documents_when_manifest_survives(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
    competing: bool,
) -> None:
    world = start(requests, tmp_path)
    root = world.roots["a"]
    item = "roads/north/north.json"
    if not existing:
        for rel in (COLLECTION, item, "roads/versions.json"):
            REAL["delete"](world.server, f"catalog/{rel}")
    for rel in (COLLECTION, item):
        file = root / rel
        write_json(file, {**json.loads(file.read_bytes()), "description": "new publication"})
    _record_shared_snapshot(root, b"first")
    real_put = obstore.put_async

    async def put(store: Any, key: str, *args: Any, **kwargs: Any) -> Any:
        if key == "catalog/roads/sub/versions.json":
            if competing:
                world.put_manifest(_newer_manifest(world.manifest()))
            raise OSError("injected failure")
        return await real_put(store, key, *args, **kwargs)

    monkeypatch.setattr(obstore, "put_async", put)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    if competing:
        assert world.manifest()["current_version"] == "3.0.0"
    else:
        assert "conditional deletion" in " ".join(result.collection_errors["roads"])
        assert world.manifest() == json.loads((root / "roads/versions.json").read_bytes())
    assert world.remote("shared.txt") == "first"
    for rel in (COLLECTION, item):
        assert (
            json.loads(bytes(REAL["get"](world.server, f"catalog/{rel}").bytes()))["description"]
            == "new publication"
        )
        if existing:
            assert any(
                meta["path"].endswith(f"/catalog/{rel}")
                and ".portolan/push-backup/" in meta["path"]
                for page in REAL["list"](world.server)
                for meta in page
            )


def _hide_sub_owner(world: World, root: Path) -> None:
    shutil.rmtree(root / "roads/sub")
    index = json.loads(world.remote("versions.json"))
    index["collections"].pop("roads/sub", None)
    REAL["put"](world.server, "catalog/versions.json", json.dumps(index).encode())


@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("operation", ["record", "repair", "truncated"])
def test_no_list_protects_changed_asset_bytes(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    force: bool,
    operation: str,
) -> None:
    from obstore.exceptions import PermissionDeniedError

    from portolan_cli.sync.push import PushConflictError

    world = _start_shared_world(requests, tmp_path)
    root = world.roots["a"]
    _hide_sub_owner(world, root)
    if operation == "record":
        (root / "shared.txt").write_bytes(b"second")
        world.record_version("a", {"shared.txt": b"second"})
    elif operation == "truncated":
        REAL["put"](
            world.server,
            "catalog/shared.txt",
            b"f",
            attributes={"sha256": hashlib.sha256(b"first").hexdigest()},
        )
    else:
        REAL["put"](world.server, "catalog/shared.txt", b"wrong bytes")
    before = world.remote("shared.txt")

    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionDeniedError("listing denied")

    monkeypatch.setattr(obstore, "list", denied)
    with pytest.raises(PushConflictError, match="ownership discovery is incomplete"):
        asyncio.run(push_async(root, "roads", URL, force=force, verify=operation != "record"))
    assert world.remote("shared.txt") == before


@contextmanager
def _failed_named_refresh(monkeypatch: pytest.MonkeyPatch, rel: str) -> Iterator[None]:
    real_get = obstore.get_async

    async def fail(store: Any, key: str, **kwargs: Any) -> Any:
        if key == f"catalog/{rel}":
            raise OSError("injected named refresh failure")
        return await real_get(store, key, **kwargs)

    with monkeypatch.context() as fault:
        fault.setattr(obstore, "get_async", fail)
        yield


@pytest.mark.parametrize("retired", [b"retired", b"tracked"])
@pytest.mark.parametrize("recorded_hash", [False, True])
@pytest.mark.parametrize("failed_refresh", [False, True])
def test_pull_preserves_retired_asset_edited_to_stale_document_digest(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    retired: bytes,
    recorded_hash: bool,
    failed_refresh: bool,
) -> None:
    world = start(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    rel = "roads/README.md"
    (root / rel).write_bytes(b"tracked")
    world.record_version("a", {rel: b"tracked"})
    assert asyncio.run(push_async(root, "roads", URL, force=True)).success
    assert asyncio.run(pull_async(URL, other, "roads", force=True)).success
    (other / rel).write_bytes(b"000")
    (root / rel).write_bytes(retired)
    world.record_version("a", {})
    assert asyncio.run(push_async(root, "roads", URL, force=True)).success
    if not recorded_hash:
        world.forget_digests()
    if failed_refresh:
        with _failed_named_refresh(monkeypatch, rel):
            assert not asyncio.run(pull_async(URL, other, "roads")).success
        assert (
            json.loads((other / "roads/versions.json").read_bytes())["current_version"]
            == world.manifest()["current_version"]
        )
        assert (other / rel).read_bytes() == b"000"
    for _ in range(2):
        assert asyncio.run(pull_async(URL, other, "roads")).success
        assert (other / rel).read_bytes() == (b"000" if retired == b"tracked" else retired)
    if retired != b"tracked":
        assert any(
            p.read_bytes() == b"000" for p in (other / ".portolan/replaced").rglob("README.md")
        )


@pytest.mark.parametrize("link", ["sub/item.json", "missing.json"])
def test_shared_push_rollback_walks_surviving_collection_links(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    rel = "roads/sub/item.json"
    style = "roads/sub/style.json"
    sub = root / "roads/sub/collection.json"
    write_json(sub, {"type": "Collection", "links": [{"rel": "item", "href": "item.json"}]})
    item = {"type": "Feature", "id": "old", "assets": {"style": {"href": "style.json"}}}
    write_json(root / rel, item)
    write_json(root / style, {"version": 8, "name": "old"})
    assert asyncio.run(push_async(root, "roads/sub", URL)).success
    _record_shared_snapshot(root, b"second")
    write_json(root / rel, {**item, "id": "new"})
    write_json(root / style, {"version": 8, "name": "new"})

    async def fail(key: str) -> None:
        if key == "catalog/roads/sub/versions.json":
            doc = json.loads((root / COLLECTION).read_bytes())
            doc["links"].append({"rel": "item", "href": link})
            REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(doc).encode())
            world.put_manifest(_newer_manifest(world.manifest()))
            raise OSError("injected competing publication")

    record_puts(monkeypatch, before=fail)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    assert json.loads(world.remote(rel))["id"] == "new"
    assert json.loads(world.remote(style))["name"] == "new"
    assert any(
        meta["path"].endswith(f"/catalog/{rel}")
        for page in REAL["list"](world.server)
        for meta in page
        if ".portolan/push-backup/" in meta["path"]
    )


def test_failed_shared_push_restores_documents_with_independent_success(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    independent = "lakes"
    write_json(root / independent / "collection.json", {"type": "Collection", "id": independent})
    write_json(
        root / independent / "versions.json",
        {"spec_version": "1.0.0", "current_version": None, "versions": []},
    )
    old = world.remote(COLLECTION)
    world.edit("a", COLLECTION)
    _record_shared_snapshot(root, b"second")

    async def fail(key: str) -> None:
        if key == "catalog/roads/sub/versions.json":
            raise OSError("injected failure")

    record_puts(monkeypatch, before=fail)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    assert independent not in result.collection_errors
    assert world.remote(COLLECTION) == old
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize("constraint", ["size", "head-size", "etag"])
def test_shared_push_refuses_unrestorable_backup_before_any_owner_uploads(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, constraint: str
) -> None:
    from portolan_cli.sync import upload
    from portolan_cli.sync.push import PushConflictError

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    readme = root / "roads/sub/README.md"
    readme.write_bytes(b"a" * (8192 if constraint == "size" else 8))
    assert asyncio.run(push_async(root, "roads/sub", URL)).success
    readme.write_bytes(b"new")
    _record_shared_snapshot(root, b"second")
    if constraint in {"size", "head-size"}:
        monkeypatch.setattr(upload, "CONDITIONAL_RESTORE_LIMIT", 4096)
    if constraint != "size":
        real_head = obstore.head_async

        async def head(store: Any, key: str, **kwargs: Any) -> Any:
            meta = await real_head(store, key, **kwargs)
            if key == "catalog/roads/sub/README.md":
                return {**meta, "e_tag": None} if constraint == "etag" else {**meta, "size": 8192}
            return meta

        monkeypatch.setattr(obstore, "head_async", head)
    before = world.count
    with pytest.raises(PushConflictError, match="conditional restoration"):
        asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert world.count == before
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize("link", ["relative", "absolute", "external", "rollback-failure"])
def test_shared_push_protects_metadata_only_adoption(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    item = "roads/sub/item.json"
    style = "roads/sub/style.json"
    write_json(
        root / "roads/sub/collection.json",
        {
            "type": "Collection",
            "links": [{"rel": "item", "href": "item.json"}, {"rel": "style", "href": "style.json"}],
        },
    )
    write_json(
        root / item, {"type": "Feature", "id": "old", "assets": {"style": {"href": "style.json"}}}
    )
    write_json(root / style, {"version": 8, "name": "old"})
    assert asyncio.run(push_async(root, "roads/sub", URL)).success
    _record_shared_snapshot(root, b"second")
    style_href = f"{URL}/roads/../{style}" if link == "absolute" else "style.json"
    write_json(
        root / item, {"type": "Feature", "id": "new", "assets": {"style": {"href": style_href}}}
    )
    write_json(root / style, {"version": 8, "name": "new"})
    before = world.manifest()
    href = {
        "relative": "sub/item.json",
        "absolute": f"{URL}/roads/../{item}",
        "external": f"{URL}-other/{item}",
        "rollback-failure": "sub/item.json",
    }[link]
    document = json.loads((root / COLLECTION).read_bytes())
    document["links"].append({"rel": "item", "href": href})
    if link == "rollback-failure":
        write_json(root / COLLECTION, document)
    failed = False

    async def fail(key: str) -> None:
        nonlocal failed
        if key == "catalog/roads/sub/versions.json":
            failed = True
            if link != "rollback-failure":
                # A competing metadata-only writer publishes after its earlier comparisons.
                REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
            raise OSError("injected failure")
        if failed and link == "rollback-failure" and key == f"catalog/{COLLECTION}":
            raise OSError("injected document rollback failure")

    record_puts(monkeypatch, before=fail)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    assert world.manifest() == before
    expected = "old" if link == "external" else "new"
    assert json.loads(world.remote(item))["id"] == expected
    assert json.loads(world.remote(style))["name"] == expected
    assert (
        json.loads(bytes(REAL["get"](world.server, f"catalog/{COLLECTION}").bytes()))["links"][-1][
            "href"
        ]
        == href
    )
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize("link", ["relative", "absolute", "rollback-failure"])
def test_shared_pull_protects_metadata_only_adoption(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, link: str
) -> None:
    absolute = link == "absolute"
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    item = "roads/north/north.json"
    style = "roads/style.json"
    document = json.loads((root / item).read_bytes())
    document["assets"]["style"] = {"href": str(other / style) if absolute else "../style.json"}
    write_json(root / item, document)
    collection = json.loads((root / COLLECTION).read_bytes())
    collection["links"].append({"rel": "style", "href": "style.json"})
    write_json(root / COLLECTION, collection)
    write_json(root / style, {"version": 8})
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success
    before = (other / "roads/versions.json").read_bytes()
    real_get, real_replace = obstore.get_async, Path.replace

    async def fail(store: Any, key: str, **kwargs: Any) -> Any:
        if key == "catalog/roads/sub/versions.json" and (other / style).is_file():
            if link != "rollback-failure":
                collection = json.loads((other / COLLECTION).read_bytes())
                collection["description"] = "adopted"
                collection["links"] = [
                    {"rel": "item", "href": str(other / item) if absolute else "north/north.json"}
                ]
                write_json(other / COLLECTION, collection)
            raise OSError("injected failure")
        return await real_get(store, key, **kwargs)

    def replace(path: Path, target: Path) -> Path:
        if link == "rollback-failure" and target == other / COLLECTION and "replaced" in path.parts:
            raise OSError("injected document rollback failure")
        return real_replace(path, target)

    monkeypatch.setattr(obstore, "get_async", fail)
    monkeypatch.setattr(Path, "replace", replace)
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
    assert not result.success
    assert (other / "roads/versions.json").read_bytes() == before
    if link == "rollback-failure":
        assert "document rollback failure" in str(result.collection_errors)
    else:
        assert json.loads((other / COLLECTION).read_bytes())["description"] == "adopted"
    assert json.loads((other / item).read_bytes())["assets"]["style"]
    assert (other / style).is_file()
    assert (other / "shared.txt").read_bytes() == b"first"


@pytest.mark.parametrize(
    ("existing", "race"), [(False, "upload"), (True, "upload"), (True, "backup")]
)
@pytest.mark.parametrize("force", [False, True])
def test_shared_push_conditions_asset_on_backup_generation(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
    race: str,
    force: bool,
) -> None:
    world = (
        _start_shared_world(requests, tmp_path, pull=False)
        if existing
        else start(requests, tmp_path)
    )
    root = world.roots["a"]
    _record_shared_snapshot(root, b"second")
    competed = False

    async def compete(key: str) -> None:
        nonlocal competed
        if (race == "upload" and key == "catalog/shared.txt") or (
            race == "backup"
            and "/.portolan/push-backup/" in key
            and key.endswith("/catalog/shared.txt")
        ):
            competed = True
            REAL["put"](world.server, "catalog/shared.txt", b"winner")
            world.put_manifest(
                _newer_manifest(
                    json.loads((root / "roads/versions.json").read_bytes()),
                    shared_content=b"winner",
                )
            )

    record_puts(monkeypatch, before=compete)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1, force=force))
    assert not result.success
    assert competed
    assert world.remote("shared.txt") == "winner"
    assert world.manifest()["current_version"] == "3.0.0"


@pytest.mark.parametrize(
    ("when", "malformed"), [("baseline", b"{}"), ("baseline", b"null"), ("rollback", b"{}")]
)
def test_shared_push_refuses_malformed_remote_baseline(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    when: str,
    malformed: bytes,
) -> None:
    from portolan_cli.sync.push import PushConflictError

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    _record_shared_snapshot(root, b"second")
    if when == "baseline":
        REAL["put"](world.server, "catalog/unrelated/versions.json", malformed)
        before = world.count
        with pytest.raises(PushConflictError, match="unrelated"):
            asyncio.run(push_all_collections_async(root, URL, concurrency=1))
        assert world.count == before
        assert world.remote("shared.txt") == "first"
    else:

        async def fail(key: str) -> None:
            if key == "catalog/roads/sub/versions.json":
                REAL["put"](world.server, "catalog/unrelated/versions.json", malformed)
                raise OSError("injected manifest failure")

        record_puts(monkeypatch, before=fail)
        result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
        assert not result.success
        assert "ownership conflicts" in str(result.collection_errors)
        assert world.remote("shared.txt") == "second"
        assert any(
            meta["path"].endswith("/catalog/shared.txt")
            and ".portolan/push-backup/" in meta["path"]
            for page in REAL["list"](world.server)
            for meta in page
        )


@pytest.mark.parametrize("coordinated", [False, True])
def test_conditional_asset_upload_limit_before_writes(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, coordinated: bool
) -> None:
    from obstore.exceptions import PermissionDeniedError

    from portolan_cli.sync import upload
    from portolan_cli.sync.push import PushConflictError

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    payload = b"x" * 8192
    monkeypatch.setattr(upload, "CONDITIONAL_RESTORE_LIMIT", 4096)
    work: Callable[..., Any]
    if coordinated:
        _record_shared_snapshot(root, payload)
        work = partial(push_all_collections_async, root, URL, concurrency=1)
    else:
        rel = "roads/new.txt"
        (root / rel).write_bytes(payload)
        world.record_version("a", {rel: payload})

        def denied(*args: Any, **kwargs: Any) -> Any:
            raise PermissionDeniedError("listing denied")

        monkeypatch.setattr(obstore, "list", denied)
        work = partial(push_async, root, "roads", URL)
    before = world.count
    with pytest.raises(PushConflictError, match="conditional"):
        asyncio.run(work())
    assert world.count == before
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize("malformed", [None, b"{", b"null", b"[]"])
def test_no_list_asset_conflict_keeps_independent_collection_results(
    requests: list[World], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, malformed: bytes | None
) -> None:
    from obstore.exceptions import PermissionDeniedError

    from portolan_cli.catalog import CollectionSummary, update_catalog_index
    from portolan_core.versions import read_versions

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    _hide_sub_owner(world, root)
    current = read_versions(root / "roads/versions.json").current_snapshot
    assert current is not None
    update_catalog_index(root, {"roads": CollectionSummary.of(current), "roads/sub": None})
    REAL["put"](world.server, "catalog/versions.json", (root / "versions.json").read_bytes())
    (root / "shared.txt").write_bytes(b"second")
    world.record_version("a", {"shared.txt": b"second"})
    write_json(root / "lakes/collection.json", {"type": "Collection", "id": "lakes"})
    write_json(
        root / "lakes/versions.json",
        {"spec_version": "1.0.0", "current_version": None, "versions": []},
    )

    def denied(*args: Any, **kwargs: Any) -> Any:
        raise PermissionDeniedError("listing denied")

    if malformed is not None:
        (root / "broken").mkdir()
        (root / "broken/versions.json").write_bytes(malformed)
        write_json(root / "broken/collection.json", {"type": "Collection", "id": "broken"})
    monkeypatch.setattr(obstore, "list", denied)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert not result.success
    if malformed is not None:
        assert "broken" in result.collection_errors
    assert "ownership discovery is incomplete" in " ".join(result.collection_errors["roads"])
    assert "lakes" not in result.collection_errors
    assert world.manifest("lakes")["versions"] == []
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize(
    ("key", "sync_put"),
    [
        ("shared.txt", False),
        ("shared.txt", True),
        (COLLECTION, False),
        ("roads/README.md", False),
        ("roads/versions.json", False),
    ],
)
@pytest.mark.parametrize("response", ["lost", "changed"])
def test_shared_push_reconciles_ambiguous_put(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    key: str,
    response: str,
    sync_put: bool,
) -> None:
    from portolan_cli.sync import push as push_module

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    before = bytes(REAL["get"](world.server, f"catalog/{key}").bytes())
    _record_shared_snapshot(root, b"second")
    world.edit("a", COLLECTION)
    if key == "roads/README.md":
        world.edit("a", key)
    real_async, real_sync = obstore.put_async, obstore.put
    attempted = False

    def after_put(target: str) -> None:
        nonlocal attempted
        if target == f"catalog/{key}" and not attempted:
            attempted = True
            if response == "changed":
                REAL["put"](world.server, target, b"another writer")
            raise OSError("response lost after successful PUT")

    async def lose_response(store: Any, target: str, *args: Any, **kwargs: Any) -> Any:
        result = await real_async(store, target, *args, **kwargs)
        after_put(target)
        return result

    def lose_sync_response(store: Any, target: str, *args: Any, **kwargs: Any) -> Any:
        result = real_sync(store, target, *args, **kwargs)
        after_put(target)
        return result

    if sync_put:
        monkeypatch.setattr(push_module, "MULTIPART_THRESHOLD", 1)
        monkeypatch.setattr(obstore, "put", lose_sync_response)
    else:
        monkeypatch.setattr(obstore, "put_async", lose_response)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert attempted
    assert not result.success
    assert bytes(REAL["get"](world.server, f"catalog/{key}").bytes()) == (
        before if response == "lost" else b"another writer"
    )
    copies = [
        meta["path"]
        for page in REAL["list"](world.server)
        for meta in page
        if ".portolan/push-backup/" in meta["path"] and meta["path"].endswith(f"/catalog/{key}")
    ]
    if response == "changed":
        assert copies
        assert bytes(REAL["get"](world.server, copies[0]).bytes()) == before
    else:
        assert not copies


@pytest.mark.parametrize("direction", ["push", "pull"])
@pytest.mark.parametrize("dependency", ["tracked", "retained-item"])
def test_shared_rollback_protects_document_dependencies(  # noqa: PLR0915 - both transport directions
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    direction: str,
    dependency: str,
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    item = "roads/new-item.json"
    style = "roads/new-style.json"
    document = json.loads((root / COLLECTION).read_bytes())
    original_links = list(document["links"])
    if dependency == "tracked":
        item = "roads/north/north.json"
        feature = json.loads((root / item).read_bytes())
        feature["assets"]["shared"] = {"href": "../../shared.txt"}
        write_json(root / item, feature)
        assert asyncio.run(push_async(root, "roads", URL)).success
        assert asyncio.run(pull_async(URL, other, "roads")).success
        changed = {**document, "description": "concurrent edit"}
        edited = COLLECTION
    else:
        document["links"].append({"rel": "item", "href": "new-item.json"})
        write_json(root / COLLECTION, document)
        feature = {"type": "Feature", "id": "new", "assets": {"style": {"href": "new-style.json"}}}
        write_json(root / item, feature)
        write_json(root / style, {"version": 8})
        if direction == "push":
            REAL["put"](world.server, f"catalog/{style}", b'{"version":7}')
        changed = {**feature, "id": "concurrent-edit"}
        edited = item
    _record_shared_snapshot(root, b"second")
    if direction == "push":

        async def fail(key: str) -> None:
            if key == "catalog/roads/sub/versions.json":
                REAL["put"](world.server, f"catalog/{edited}", json.dumps(changed).encode())
                raise OSError("injected failure")

        record_puts(monkeypatch, before=fail)
        result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
        assert not result.success
        assert world.remote("shared.txt") == "first"
        if dependency == "retained-item":
            assert json.loads(world.remote(item)) == changed
            assert json.loads(world.remote(style)) == {"version": 8}
            assert (
                json.loads(bytes(REAL["get"](world.server, f"catalog/{COLLECTION}").bytes()))[
                    "links"
                ]
                == original_links
            )
        else:
            assert world.remote(COLLECTION) == "concurrent edit"
    else:
        assert asyncio.run(push_all_collections_async(root, URL)).success
        real_get = obstore.get_async

        async def fail_pull(store: Any, key: str, **kwargs: Any) -> Any:
            if (
                key == "catalog/roads/sub/versions.json"
                and (other / "shared.txt").read_bytes() == b"second"
            ):
                temporary = other / (edited + ".tmp")
                write_json(temporary, changed)
                temporary.replace(other / edited)
                raise OSError("injected failure")
            return await real_get(store, key, **kwargs)

        monkeypatch.setattr(obstore, "get_async", fail_pull)
        pulled = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
        assert not pulled.success
        assert (other / "shared.txt").read_bytes() == b"first"
        if dependency == "retained-item":
            assert json.loads((other / item).read_bytes()) == changed
            assert json.loads((other / style).read_bytes()) == {"version": 8}
            assert json.loads((other / COLLECTION).read_bytes())["links"] == original_links
        else:
            assert json.loads((other / COLLECTION).read_bytes())["description"] == "concurrent edit"


@pytest.mark.parametrize("manifest_exists", [False, True])
def test_shared_push_refuses_missing_baseline_item(
    requests: list[World],
    tmp_path: Path,
    manifest_exists: bool,
) -> None:
    from portolan_cli.sync.push import PushConflictError

    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    if manifest_exists:
        world.put_manifest(
            {"spec_version": "1.0.0", "current_version": None, "versions": []}, "unrelated"
        )
    else:
        index = json.loads(world.remote("versions.json"))
        index["collections"]["unrelated"] = {}
        REAL["put"](world.server, "catalog/versions.json", json.dumps(index).encode())
    REAL["put"](
        world.server,
        "catalog/unrelated/collection.json",
        b'{"type":"Collection","links":[{"rel":"item","href":"missing.json"}]}',
    )
    _record_shared_snapshot(root, b"second")
    before = world.count
    with pytest.raises(PushConflictError, match=r"missing\.json"):
        asyncio.run(push_all_collections_async(root, URL, concurrency=1, force=True))
    assert world.count == before
    assert world.remote("shared.txt") == "first"


@pytest.mark.parametrize("command", ["pull", "clone"])
def test_cli_downloads_contained_absolute_item_and_its_style(
    requests: list[World], tmp_path: Path, command: str
) -> None:
    from click.testing import CliRunner

    from portolan_cli.cli import cli

    world = start(requests, tmp_path)
    rel, style = "roads/absolute-item.json", "roads/absolute-style.json"
    document = json.loads(content(COLLECTION, "999"))
    document["links"].append({"rel": "item", "href": f"{URL}/{rel}"})
    feature = {
        "type": "Feature",
        "id": "absolute",
        "assets": {
            "style": {"href": f"{URL}/{style}"},
            "external": {"href": f"{URL}-outside/other.json"},
        },
    }
    REAL["put"](world.server, f"catalog/{COLLECTION}", json.dumps(document).encode())
    REAL["put"](world.server, f"catalog/{rel}", json.dumps(feature).encode())
    REAL["put"](world.server, f"catalog/{style}", b'{"version":8}')
    root = tmp_path / "clone" if command == "clone" else world.roots["b"]
    args = (
        [URL, str(root), "-c", "roads"]
        if command == "clone"
        else [URL, "-c", "roads", "--catalog", str(root)]
    )
    result = CliRunner().invoke(cli, [command, *args])
    assert result.exit_code == 0, result.output
    assert json.loads((root / rel).read_bytes()) == feature
    assert json.loads((root / style).read_bytes()) == {"version": 8}
    assert not (root / "other.json").exists()


@pytest.mark.parametrize("problem", ["malformed", "missing"])
def test_shared_pull_checks_local_document_baseline_before_mutation(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    problem: str,
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    unrelated = other / "unrelated"
    write_json(
        unrelated / "versions.json",
        {"spec_version": "1.0.0", "current_version": None, "versions": []},
    )
    write_json(
        unrelated / "collection.json",
        {"type": "Collection", "links": [{"rel": "item", "href": "item.json"}]},
    )
    if problem == "malformed":
        (unrelated / "item.json").write_text("null")
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL)).success
    real_get = obstore.get_async
    attempted = False

    async def fail(store: Any, key: str, **kwargs: Any) -> Any:
        nonlocal attempted
        if (
            key == "catalog/roads/sub/versions.json"
            and (other / "shared.txt").read_bytes() == b"second"
        ):
            attempted = True
            raise OSError("injected failure")
        return await real_get(store, key, **kwargs)

    monkeypatch.setattr(obstore, "get_async", fail)
    result = asyncio.run(pull_all_collections_async(URL, other, concurrency=1))
    assert not result.success
    assert attempted == (problem == "missing")
    assert (other / "shared.txt").read_bytes() == b"first"
    if problem == "malformed":
        assert "local ownership" in str(result.collection_errors)


def test_failed_shared_push_reuses_only_verified_document_generations(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = _start_shared_world(requests, tmp_path, pull=False)
    root = world.roots["a"]
    _record_shared_snapshot(root, b"second")
    for rel in ("roads/README.md", "roads/sub/README.md"):
        (root / rel).write_bytes(b"updated")
    real_get, real_head = obstore.get_async, obstore.head_async
    key = "catalog/roads/north/north.json"
    failed = False
    reads = 0
    checks = 0

    async def fail(target: str) -> None:
        nonlocal failed
        if target == "catalog/roads/sub/README.md":
            failed = True
            raise OSError("injected failure")

    async def get(store: Any, target: str, **kwargs: Any) -> Any:
        nonlocal reads
        if failed and target == key:
            reads += 1
        return await real_get(store, target, **kwargs)

    async def head(store: Any, target: str, **kwargs: Any) -> Any:
        nonlocal checks
        if failed and target == key:
            checks += 1
        return await real_head(store, target, **kwargs)

    record_puts(monkeypatch, before=fail)
    monkeypatch.setattr(obstore, "get_async", get)
    monkeypatch.setattr(obstore, "head_async", head)
    result = asyncio.run(push_all_collections_async(root, URL, concurrency=1))
    assert failed
    assert not result.success
    assert world.remote("shared.txt") == "first"
    assert world.remote("roads/README.md") == "000"
    assert checks >= 2
    assert reads == 0


def test_shared_pull_persists_retired_baseline_before_failed_refresh(
    requests: list[World],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    world = _start_shared_world(requests, tmp_path)
    root, other = world.roots["a"], world.roots["b"]
    rel = "roads/README.md"
    (root / rel).write_bytes(b"tracked")
    world.record_version("a", {rel: b"tracked", "shared.txt": b"first"})
    assert asyncio.run(push_async(root, "roads", URL, force=True)).success
    assert asyncio.run(pull_all_collections_async(URL, other, force=True)).success
    (other / rel).write_bytes(b"000")
    world.record_version("a", {})
    _record_shared_snapshot(root, b"second")
    assert asyncio.run(push_all_collections_async(root, URL, force=True)).success
    with _failed_named_refresh(monkeypatch, rel):
        assert not asyncio.run(pull_all_collections_async(URL, other, concurrency=1)).success
    for collection in ("roads", "roads/sub"):
        assert (
            json.loads((other / collection / "versions.json").read_bytes())["current_version"]
            == world.manifest(collection)["current_version"]
        )
    assert (other / "shared.txt").read_bytes() == b"second"
    assert asyncio.run(pull_all_collections_async(URL, other, concurrency=1)).success
    assert (other / rel).read_bytes() == b"000"
