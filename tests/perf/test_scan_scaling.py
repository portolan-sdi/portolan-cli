"""``scan`` and ``check`` do linear work in the number of directories, files, and items.
Linear work gives ``c(4n) - c(2n) == 2 * (c(2n) - c(n))`` in executed lines; a loop over pairs breaks it.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

import pytest

import portolan_cli.metadata
import portolan_cli.scan
import portolan_core.stac_links
from portolan_cli.metadata.scan import scan_catalog_metadata
from portolan_cli.scan.core import IssueType, scan_directory
from tests.perf.scenarios import seeded_rng, write_vector

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import FrameType

pytestmark = pytest.mark.integration

T = TypeVar("T")

SCAN_PACKAGE = str(Path(portolan_cli.scan.__file__).parent)
CHECK_SOURCES = (
    str(Path(portolan_cli.metadata.__file__).parent),
    portolan_core.stac_links.__file__,
)


def _many_dirs(base: Path, count: int) -> Path:
    """Build the EuroSAT layout: one file in each of ``count`` directories."""
    base.mkdir()
    for i in range(count):
        scene = base / f"scene_{i:05d}"
        scene.mkdir()
        (scene / "data.tif").write_bytes(b"dummy tif content")
    return base


def lines_run(prefixes: tuple[str, ...], run: Callable[[], T]) -> tuple[int, T]:
    """Return the number of source lines below ``prefixes`` that ``run`` executes, and its result."""
    lines = 0

    def local(frame: FrameType, event: str, arg: Any) -> Any:
        nonlocal lines
        if event == "line":
            lines += 1
        return local

    def tracer(frame: FrameType, event: str, arg: Any) -> Any:
        return local if frame.f_code.co_filename.startswith(prefixes) else None

    previous = sys.gettrace()
    sys.settrace(tracer)
    try:
        result = run()
    finally:
        sys.settrace(previous)
    return lines, result


def scan_lines(root: Path) -> int:
    """Return the number of ``portolan_cli.scan`` source lines one scan of ``root`` runs."""
    lines, result = lines_run((SCAN_PACKAGE,), lambda: scan_directory(root))
    assert [i for i in result.issues if i.issue_type == IssueType.MIXED_FLAT_MULTIITEM] == []
    return lines


def test_scan_work_is_linear_in_directories(tmp_path: Path) -> None:
    # A first scan imports modules, which runs their top-level lines once.
    scan_lines(_many_dirs(tmp_path / "warm", 2))

    c1, c2, c4 = (scan_lines(_many_dirs(tmp_path / str(n), n)) for n in (100, 200, 400))

    assert c2 > c1
    assert c4 - c2 == 2 * (c2 - c1), (c1, c2, c4)


def _partition(base: Path, count: int, *, items: int) -> Path:
    """One partition directory with ``count`` files, split over ``items`` item documents."""
    directory = base / "blocks" / "s=01"
    directory.mkdir(parents=True)
    links = []
    for index in range(items):
        numbers = range(index, count, items)
        for number in numbers:
            write_vector(directory / f"p{number:05d}.parquet", 1, seeded_rng(1, 1))
        name = f"p{index:05d}.json"
        links.append({"rel": "item", "href": f"./s=01/{name}"})
        document = {
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": f"p{index:05d}",
            "bbox": [0, 0, 1, 1],
            "assets": {
                f"p{number:05d}": {"href": f"./p{number:05d}.parquet", "roles": ["data"]}
                for number in numbers
            },
        }
        (directory / name).write_text(json.dumps(document), encoding="utf-8")
    (base / "catalog.json").write_text("{}", encoding="utf-8")
    collection = {"type": "Collection", "id": "blocks", "links": links, "assets": {}}
    (base / "blocks" / "collection.json").write_text(json.dumps(collection), encoding="utf-8")
    return base


@pytest.mark.parametrize("one_item", [True, False], ids=["one item", "one item per file"])
def test_check_work_is_linear_in_the_files_of_a_partition(tmp_path: Path, one_item: bool) -> None:
    def check_lines(count: int) -> int:
        root = _partition(tmp_path / str(count), count, items=1 if one_item else count)
        lines, report = lines_run(CHECK_SOURCES, lambda: scan_catalog_metadata(root))
        assert report.total_count == count
        assert report.missing_count == 0
        return lines

    check_lines(2)
    c1, c2, c4 = (check_lines(n) for n in (8, 16, 32))

    assert c2 > c1
    assert c4 - c2 == 2 * (c2 - c1), (c1, c2, c4)


@pytest.mark.parametrize("with_plugin", [False, True])
def test_flat_scan_collection_planning_depends_on_directories(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, with_plugin: bool
) -> None:
    import portolan_cli.add
    import portolan_cli.collection_id

    if with_plugin:
        monkeypatch.setattr(
            "portolan_cli.scan.core.plugin_extensions", lambda: frozenset({".custom"})
        )

    sources = (
        portolan_cli.add.__file__,
        portolan_cli.collection_id.__file__,
        portolan_core.stac_links.__file__,
    )

    def work(count: int) -> int:
        root = tmp_path / str(count)
        for directory in ("theme/a", "theme/b"):
            path = root / directory
            path.mkdir(parents=True)
            for i in range(count):
                (path / f"{i}.geojson").write_text(
                    '{"type":"FeatureCollection","features":[]}', encoding="utf-8"
                )
        lines, result = lines_run(sources, lambda: scan_directory(root))
        assert len(result.ready) == 2 * count
        assert not any(i.issue_type == IssueType.NESTED_COLLECTION for i in result.issues)
        return lines

    work(1)
    assert work(20) == work(40)
