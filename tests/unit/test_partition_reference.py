"""Properties of the partition reference and of the push preflight."""

from __future__ import annotations

import copy
import json
import tempfile
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.partitioning import (
    build_glob_pattern,
    detect_partitioning,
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


def _document(columns: list[str], *, items: bool = True, **extra: Any) -> dict[str, Any]:
    return {
        "type": "Collection",
        "id": "blocks",
        "partition:scheme": "hive",
        "partition:keys": [{"name": column, "type": "string"} for column in columns],
        "links": [{"rel": "item", "href": "./x/x.json"}] if items else [],
        "assets": {},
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
def test_the_reference_follows_the_remote_and_is_stable(
    columns: list[str], first: str, second: str, items: bool
) -> None:
    """One writer: a second run changes nothing, and the glob asset always goes."""
    pattern = build_glob_pattern(partition_columns=columns)
    document = _document(columns, items=items, assets={"all": _asset(pattern)})
    collection_path = "group/blocks"
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        partition = directory.joinpath(*(f"{column}=1" for column in columns))
        partition.mkdir(parents=True)
        (partition / "part.parquet").write_bytes(b"x")
        for remote in (first, second):
            assert reference_partitions(document, directory, collection_path, remote) or (
                remote == second
            )
            suffix = f"{collection_path}/{pattern.removeprefix('./')}"
            assert document["partition:glob"] == f"{remote.rstrip('/')}/{suffix}"
            assert document["assets"] == {}
            assert not reference_partitions(document, directory, collection_path, remote)


@pytest.mark.parametrize("remote", [None, "", "https://host/cat", "file:///cat"])
def test_a_remote_that_cannot_list_writes_no_glob(tmp_path: Path, remote: str | None) -> None:
    document = _document(["year"])
    assert not reference_partitions(document, tmp_path, "blocks", remote)
    assert "partition:glob" not in document


def test_an_external_glob_stays(tmp_path: Path) -> None:
    """The publisher's glob names data that this catalog does not hold."""
    document = _document(["year"], items=False)
    document["partition:glob"] = "s3://other/data/year=*/*.parquet"
    before = copy.deepcopy(document)
    assert not reference_partitions(document, tmp_path, "blocks", "s3://bucket")
    assert document == before


def test_the_only_reference_stays_without_a_remote(tmp_path: Path) -> None:
    """With no item and no bucket glob, the glob asset is all that names the files."""
    document = _document(["year"], items=False, assets={"all": _asset("./year=*/*.parquet")})
    before = copy.deepcopy(document)
    assert not reference_partitions(document, tmp_path, "blocks", None)
    assert document == before


def test_the_pattern_of_an_author_moves_to_the_reference(tmp_path: Path) -> None:
    document = _document(["zone"], assets={"utm": _asset("./zone=*/utm*.parquet")})
    assert reference_partitions(document, tmp_path, "blocks", "s3://bucket")
    assert document["partition:glob"] == "s3://bucket/blocks/zone=*/utm*.parquet"
    assert document["assets"] == {}


@pytest.mark.parametrize("content", [b"not json {", b"[]", b'{"type": "Collection"}'])
def test_push_leaves_other_documents_alone(tmp_path: Path, content: bytes) -> None:
    published = reference_published_partitions(content, tmp_path, "blocks", "s3://bucket")
    assert published == content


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
