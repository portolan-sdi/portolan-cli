"""Fixtures shared by the RunState, commit, and catalog-scale unit tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from portolan_core import trace
from portolan_core.versions import Asset, Version, VersionsFile, write_versions
from tests.print_report import print_report_fixture  # noqa: F401 - a shared fixture

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path


def setup_valid_catalog(catalog_root: Path) -> None:
    """Create the config sentinel for catalog-wide concurrency tests."""
    portolan_dir = catalog_root / ".portolan"
    portolan_dir.mkdir(parents=True, exist_ok=True)
    (portolan_dir / "config.yaml").write_text("version: '1.0'\n")


def create_empty_collection(catalog_root: Path, name: str) -> None:
    """Create a collection with an empty file-backend manifest."""
    directory = catalog_root / name
    directory.mkdir()
    write_versions(directory / "versions.json", VersionsFile("1.0.0", None, []))


@pytest.fixture
def counters() -> Iterator[Callable[[str], int]]:
    """Trace the test with ``trace.tracing()`` and return a reader for one counter."""
    with trace.tracing():
        yield lambda name: trace.counters().get(name, 0)


@pytest.fixture
def catalog(tmp_path: Path) -> Path:
    """A minimal file-backend catalog with an empty catalog-level index."""
    (tmp_path / ".portolan").mkdir()
    (tmp_path / ".portolan" / "config.yaml").write_text("{}\n")
    (tmp_path / "versions.json").write_text(json.dumps({"collections": {}}))
    return tmp_path


@pytest.fixture
def write_snapshot() -> Callable[[Path, dict[str, Asset]], None]:
    """Return a writer of a versions.json with one version, 1.0.0, of the assets."""

    def write(collection_dir: Path, assets: dict[str, Asset]) -> None:
        collection_dir.mkdir(parents=True, exist_ok=True)
        version = Version(
            version="1.0.0",
            created=datetime(2026, 1, 1, tzinfo=UTC),
            breaking=False,
            assets=assets,
            changes=list(assets),
        )
        write_versions(
            collection_dir / "versions.json",
            VersionsFile(spec_version="1.0.0", current_version="1.0.0", versions=[version]),
        )

    return write


@pytest.fixture
def no_document_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the documents of a pull, for a test whose fake store holds assets only."""

    async def refreshed(*_args: object, **_kwargs: object) -> tuple[bool, int]:
        return True, 0

    async def prepared(*_args: object, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr("portolan_cli.sync.pull._refresh_documents", refreshed)
    monkeypatch.setattr("portolan_cli.sync.pull._prepare_remote_documents", prepared)
