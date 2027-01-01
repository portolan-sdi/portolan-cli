"""Properties of the partition reference and of the push preflight."""

from __future__ import annotations

import copy
import json
import tempfile
from pathlib import Path
from typing import Any

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.partitioning import (
    build_glob_pattern,
    configured_remote,
    detect_partitioning,
    linked_file_count,
    missing_partitions,
    reference_partitions,
    reference_published_partitions,
    require_partitions,
    unmatched_patterns,
)
from portolan_core.errors import PartitionFilesMissingError

pytestmark = pytest.mark.unit

REMOTES = st.sampled_from(["s3://bucket", "s3://bucket/a/", "gs://b/blocks/x", "az://c/cat"])
COLUMNS = st.lists(st.from_regex(r"[a-z_][a-z0-9_]{0,5}", fullmatch=True), min_size=1, max_size=3)
# Characters a Hive value can hold in a file name on every platform.
VALUES = st.text(st.sampled_from("abz019-_. %é[]"), min_size=1, max_size=6).filter(
    lambda text: not text.endswith((".", " "))
)


def _document(
    columns: list[str], *, items: bool = True, glob: str | None = None, **extra: Any
) -> dict[str, Any]:
    return {
        "type": "Collection",
        "id": "blocks",
        "partition:scheme": "hive",
        "partition:keys": [{"name": column, "type": "string"} for column in columns],
        "links": [{"rel": "item", "href": "./x/x.json"}] if items else [],
        "assets": {},
        **({} if glob is None else {"partition:glob": glob}),
        **extra,
    }


def _asset(href: str) -> dict[str, Any]:
    return {"href": href, "roles": ["data"]}


def _write_item(path: Path, **hrefs: str) -> None:
    assets = {key: _asset(href) for key, href in hrefs.items()}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"type": "Feature", "id": path.stem, "assets": assets}), encoding="utf-8"
    )


@given(columns=COLUMNS, first=REMOTES, second=REMOTES, items=st.booleans())
def test_the_reference_follows_the_first_remote_and_is_stable(
    columns: list[str], first: str, second: str, items: bool
) -> None:
    """A second run changes nothing. A later remote does not overwrite the value, and says so."""
    pattern = build_glob_pattern(partition_columns=columns)
    document = _document(columns, items=items, assets={"all": _asset(pattern)})
    collection_path = "group/blocks"
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        partition = directory.joinpath(*(f"{column}=1" for column in columns))
        partition.mkdir(parents=True)
        (partition / "part.parquet").write_bytes(b"x")
        done = reference_partitions(document, directory, collection_path, first)
        glob = f"{first.rstrip('/')}/{collection_path}/{pattern.removeprefix('./')}"
        assert document["partition:glob"] == glob
        assert document["assets"] == {}
        assert done.removed == (("all", pattern),)
        assert "'all'" in done.messages()[0]

        before = copy.deepcopy(document)
        assert not reference_partitions(document, directory, collection_path, first).changed
        moved = reference_partitions(document, directory, collection_path, second)
        assert document == before
        assert moved.kept_glob == (None if first == second else glob)
        assert [glob in line for line in moved.messages()] == [True] * (first != second)


@pytest.mark.parametrize("remote", [None, "", "https://host/cat", "file:///cat"])
def test_a_remote_that_cannot_list_writes_no_glob(tmp_path: Path, remote: str | None) -> None:
    document = _document(["year"])
    assert not reference_partitions(document, tmp_path, "blocks", remote).changed
    assert "partition:glob" not in document


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        ("s3://staging/cat/blocks/s=*/*.parquet", "s3://prod/cat/blocks/s=*/*.parquet"),
        ("s3://staging/cat/blocks/s=0*/*.parquet", "s3://staging/cat/blocks/s=0*/*.parquet"),
        ("s3://mirror/cat/blocks/s=*/*.parquet", "s3://mirror/cat/blocks/s=*/*.parquet"),
    ],
    ids=["built from the remote", "another pattern", "another bucket"],
)
def test_a_push_moves_only_the_glob_that_add_built(
    tmp_path: Path, stored: str, expected: str
) -> None:
    document = {
        "type": "Collection",
        "partition:keys": [{"name": "s", "type": "string"}],
        "partition:scheme": "hive",
        "partition:glob": stored,
    }

    content, _reference = reference_published_partitions(
        json.dumps(document).encode(),
        tmp_path,
        "blocks",
        "s3://prod/cat",
        remote="s3://staging/cat",
    )

    assert json.loads(content)["partition:glob"] == expected


@pytest.mark.parametrize("folder", ["staging", "blocks"])
def test_a_push_to_the_parent_of_the_remote_moves_the_glob(tmp_path: Path, folder: str) -> None:
    document = {
        "type": "Collection",
        "partition:keys": [{"name": "s", "type": "string"}],
        "partition:scheme": "hive",
        "partition:glob": f"s3://bucket/{folder}/blocks/s=*/*.parquet",
    }

    content, _reference = reference_published_partitions(
        json.dumps(document).encode(),
        tmp_path,
        "blocks",
        "s3://bucket",
        remote=f"s3://bucket/{folder}",
    )

    assert json.loads(content)["partition:glob"] == "s3://bucket/blocks/s=*/*.parquet"


def test_a_refused_remote_counts_as_none(tmp_path: Path) -> None:
    """Portolan refuses ``remote`` in ``config.yaml``. A push names its destination then."""
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text("remote: s3://b/c\n", encoding="utf-8")

    assert configured_remote(tmp_path, tmp_path / "blocks") is None


@pytest.mark.parametrize("bad_href", [None, "../bad%00.parquet", "./bad%00.parquet"])
def test_a_partition_with_an_encoded_name_counts_once(tmp_path: Path, bad_href: str | None) -> None:
    directory = tmp_path / "s=01"
    directory.mkdir()
    (directory / "a b.parquet").write_bytes(b"x")
    assets = {"data": {"href": "./a%20b.parquet", "roles": ["data"]}}
    if bad_href is not None:
        assets["broken"] = {"href": bad_href, "roles": ["data"]}
    (directory / "i.json").write_text(json.dumps({"type": "Feature", "assets": assets}))
    document: dict[str, Any] = {
        "type": "Collection",
        "links": [{"rel": "item", "href": "./s=01/i.json"}],
        "partition:file_count": 1,
        "partition:keys": [{"name": "s", "type": "string"}],
        "partition:scheme": "hive",
        "assets": {"all": {"href": "./*/*.parquet", "roles": ["data"]}},
    }
    (tmp_path / "collection.json").write_text(json.dumps(document), encoding="utf-8")

    assert linked_file_count(tmp_path) == 1
    reference_partitions(document, tmp_path, "blocks", "s3://bucket")
    assert "all" not in document["assets"]


def test_a_file_with_the_encoded_name_is_not_the_absent_partition(tmp_path: Path) -> None:
    blocks = tmp_path / "blocks"
    _write_item(blocks / "s=1" / "s=1.json", data="./a%20b.parquet")
    (blocks / "s=1" / "a%20b.parquet").write_bytes(b"another file")
    document = _document(["s"], links=[{"rel": "item", "href": "./s=1/s=1.json"}])
    (blocks / "collection.json").write_text(json.dumps(document), encoding="utf-8")
    recorded: dict[str, Any] = {"versions": [{"assets": {"s=1/a b.parquet": {}}}]}
    (blocks / "versions.json").write_text(json.dumps(recorded), encoding="utf-8")

    assert missing_partitions(tmp_path, "blocks", ()) == ["blocks/s=1/a b.parquet"]


def test_a_partial_checkout_keeps_a_narrow_glob(tmp_path: Path) -> None:
    """The items name a partition that is not on disk, so the glob selects only a part."""
    links = []
    for state in ("01", "02"):
        directory = tmp_path / f"s={state}"
        directory.mkdir()
        assets = {"data": {"href": f"./{state}.parquet", "roles": ["data"]}}
        (directory / "i.json").write_text(json.dumps({"type": "Feature", "assets": assets}))
        links.append({"rel": "item", "href": f"./s={state}/i.json"})
    (tmp_path / "s=01" / "01.parquet").write_bytes(b"x")
    document = {
        "type": "Collection",
        "links": links,
        "partition:keys": [{"name": "s", "type": "string"}],
        "partition:scheme": "hive",
        "assets": {"narrow": {"href": "./s=01/*.parquet", "roles": ["data"]}},
    }

    reference_partitions(document, tmp_path, "blocks", "s3://bucket")

    assert "narrow" in document["assets"]


@pytest.mark.parametrize(
    "glob",
    [
        "s3://public-mirror/census/blocks/year=*/*.parquet",
        "s3://other/data/year=*/*.parquet",
        "https://cdn.example.org/blocks/year=*/*.parquet",
        "../shared/year=*/*.parquet",
    ],
)
def test_the_glob_of_an_author_stays(tmp_path: Path, glob: str) -> None:
    """Also when the local files match its pattern, and the result says that it stays."""
    (tmp_path / "year=1").mkdir()
    (tmp_path / "year=1" / "part.parquet").write_bytes(b"x")
    document = _document(["year"], glob=glob)
    before = copy.deepcopy(document)
    done = reference_partitions(document, tmp_path, "blocks", "s3://bucket")
    assert document == before
    assert done.kept_glob == glob
    assert f"{glob} is not below s3://bucket/blocks/" in done.messages()[0]


def test_a_relative_glob_keeps_its_pattern(tmp_path: Path) -> None:
    document = _document(["year"], glob="./year=*/2*.parquet")
    assert reference_partitions(document, tmp_path, "blocks", "s3://bucket").changed
    assert document["partition:glob"] == "s3://bucket/blocks/year=*/2*.parquet"


def test_the_only_reference_stays_without_a_remote(tmp_path: Path) -> None:
    """With no item and no bucket glob, the glob asset is all that names the files."""
    document = _document(["year"], items=False, assets={"all": _asset("./year=*/*.parquet")})
    before = copy.deepcopy(document)
    assert not reference_partitions(document, tmp_path, "blocks", None).changed
    assert document == before


PARTITIONS = ("s=1/01.parquet", "s=1/02.parquet", "s=2/01.parquet")
SIDECARS = ("s=1/01.pmtiles", "s=2/01.thumb.jpg", "s=1/01.csv", "extra/x.parquet")
MIRROR = "s3://other/mirror/blocks/s=*/*.parquet"
# Whether a pattern names every partition file, whatever the remote is.
LOCAL_GLOBS = {
    "./s=*/*.parquet": True,
    "s=*/*.parquet": True,
    "./s=[12]/*.parquet": True,
    "./s=*/01*.parquet": False,
    "./s=1/*.parquet": False,
    "./s=*/none*.parquet": False,
    "./extra/*.parquet": False,
    "../blocks/s=*/*.parquet": False,
    "./s=*/*.pmtiles": False,
    "./s=*/*.thumb.jpg": False,
    "./s=*/*.csv": False,
    "https://cdn.example.org/blocks/s=*/*.parquet": False,
    MIRROR: False,
}
OWN_GLOB = "s3://bucket/cat/blocks/s=*/*.parquet"
GLOB_ASSETS = st.dictionaries(
    st.sampled_from(["data", "tiles", "thumbs", "raw", "mirror"]),
    st.fixed_dictionaries(
        {"href": st.sampled_from([*LOCAL_GLOBS, OWN_GLOB])},
        optional={
            "roles": st.sampled_from([["data"], ["data", "source"], ["source"], ["visual"], []]),
            "type": st.sampled_from(["application/vnd.apache.parquet", "application/vnd.pmtiles"]),
            "title": st.just("A title"),
        },
    ),
    min_size=1,
)


@given(
    assets=GLOB_ASSETS,
    remote=st.sampled_from([None, "s3://bucket/cat", "s3://bucket/cat/"]),
    declared=st.sampled_from([None, "./s=*/*.parquet", OWN_GLOB, MIRROR]),
    item_count=st.integers(0, len(PARTITIONS)),
)
@example(  # tiles beside the partitions
    assets={"tiles": {"href": "./s=*/*.pmtiles", "roles": ["visual"]}},
    remote="s3://bucket/cat",
    declared=None,
    item_count=3,
)
@example(  # one asset for each file name
    assets={
        "a": {"href": "./s=*/01*.parquet", "roles": ["data"]},
        "b": {"href": "./s=*/02*.parquet", "roles": ["data"]},
    },
    remote="s3://bucket/cat",
    declared=None,
    item_count=3,
)
@example(  # a mirror on another bucket
    assets={"mirror": {"href": MIRROR, "roles": ["data"]}},
    remote="s3://bucket/cat",
    declared=None,
    item_count=3,
)
def test_only_a_repeat_of_the_partition_data_goes(
    assets: dict[str, dict[str, Any]], remote: str | None, declared: str | None, item_count: int
) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp) / "blocks"
        for name in (*PARTITIONS, *SIDECARS):
            (directory / name).parent.mkdir(parents=True, exist_ok=True)
            (directory / name).write_bytes(b"x")
        links = []
        for name in PARTITIONS[:item_count]:
            _write_item(directory / name.replace(".parquet", ".json"), data=f"./{Path(name).name}")
            links.append({"rel": "item", "href": f"./{name.replace('.parquet', '.json')}"})
        document = _document(["s"], glob=declared, links=links, assets=copy.deepcopy(assets))

        done = reference_partitions(document, directory, "blocks", remote)

        glob = document.get("partition:glob")
        named_elsewhere = item_count == len(PARTITIONS) or (remote and glob == OWN_GLOB)
        expected = {
            key
            for key, asset in assets.items()
            if asset.get("roles") == ["data"]
            and asset.get("type") != "application/vnd.pmtiles"
            and (
                asset["href"] == glob != "./s=*/*.parquet"
                or (
                    named_elsewhere
                    and (LOCAL_GLOBS.get(asset["href"]) or (remote and asset["href"] == OWN_GLOB))
                )
            )
        }
        assert {key for key, _href in done.removed} == expected
        assert document["assets"] == {k: v for k, v in assets.items() if k not in expected}
        assert all((directory / name).is_file() for name in (*PARTITIONS, *SIDECARS))
        if declared in (OWN_GLOB, MIRROR):
            assert glob == declared
        assert not reference_partitions(document, directory, "blocks", remote).changed


@pytest.mark.parametrize("content", [b"not json {", b"[]", b'{"type": "Collection"}'])
def test_push_leaves_other_documents_alone(tmp_path: Path, content: bytes) -> None:
    published, done = reference_published_partitions(content, tmp_path, "blocks", "s3://bucket")
    assert published == content
    assert done.messages() == []


@given(tree=st.lists(st.tuples(COLUMNS, VALUES, st.booleans()), max_size=5))
def test_detection_agrees_with_the_files(tree: list[tuple[list[str], str, bool]]) -> None:
    """A layout is declared only when its own pattern matches a file."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for columns, value, has_file in tree:
            directory = root.joinpath(*(f"{column}={value}" for column in columns))
            directory.mkdir(parents=True, exist_ok=True)
            if has_file:
                (directory / "part.parquet").write_bytes(b"x")
        detected = detect_partitioning(root)
        if not any(has_file for *_, has_file in tree):
            assert detected is None
        if detected is not None:
            names = [key["name"] for key in detected["partition:keys"]]
            matched = list(root.glob(build_glob_pattern(partition_columns=names)))
            assert len(matched) == detected["partition:file_count"] > 0
            assert unmatched_patterns(_document(names, items=False), root, "blocks") == []


class TestMissingPartitions:
    """The push preflight counts a partition that is on disk or in the remote."""

    @staticmethod
    def _catalog(root: Path, *, items: bool) -> None:
        blocks = root / "blocks"
        document = _document(["state"], items=items)
        document["links"] = [
            {"rel": "item", "href": f"./state={n}/state={n}.json"} for n in (1, 2, 3) if items
        ]
        blocks.mkdir()
        (blocks / "collection.json").write_text(json.dumps(document))
        for n in (1, 2, 3) if items else ():
            _write_item(blocks / f"state={n}" / f"state={n}.json", data=f"./{n}.parquet")

    def test_each_file_that_nobody_holds_is_listed(self, tmp_path: Path) -> None:
        self._catalog(tmp_path, items=True)
        (tmp_path / "blocks" / "state=1" / "1.parquet").write_bytes(b"x")
        published = {"blocks/state=2/2.parquet"}

        assert missing_partitions(tmp_path, "blocks", published) == ["blocks/state=3/3.parquet"]
        with pytest.raises(PartitionFilesMissingError, match=r"blocks/state=3/3\.parquet") as err:
            require_partitions(tmp_path, "blocks", published)
        assert err.value.missing == ["blocks/state=3/3.parquet"]

    def test_without_items_one_match_is_enough(self, tmp_path: Path) -> None:
        self._catalog(tmp_path, items=False)
        assert missing_partitions(tmp_path, "blocks", ()) == ["blocks/state=*/*.parquet"]
        assert missing_partitions(tmp_path, "blocks", {"blocks/state=1/1.parquet"}) == []

    def test_an_external_glob_claims_no_local_file(self, tmp_path: Path) -> None:
        self._catalog(tmp_path, items=False)
        path = tmp_path / "blocks" / "collection.json"
        document = json.loads(path.read_text())
        document["partition:glob"] = "s3://other/data/state=*/*.parquet"
        path.write_text(json.dumps(document))
        assert missing_partitions(tmp_path, "blocks", ()) == []
