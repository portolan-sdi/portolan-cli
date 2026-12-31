"""Unit tests for async push functionality."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import obstore as obs
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from obstore.store import MemoryStore

from portolan_cli.async_utils import (
    AdaptiveConcurrencyManager,
    AsyncIOExecutor,
    AsyncProgressReporter,
    CircuitBreaker,
    CircuitBreakerError,
    get_default_concurrency,
)
from tests.memory_remote import memory_remote, record_local_bytes, record_puts, stored_keys

if TYPE_CHECKING:
    from collections.abc import Iterator

# Test fixtures


# push uploads collection.json as it is, so the fixtures need no more fields.
_COLLECTION_JSON = json.dumps({"type": "Collection", "id": "test", "links": []})


@pytest.fixture
def async_catalog(tmp_path: Path) -> Path:
    """Create a local catalog with versions.json for async push testing."""
    catalog_dir = tmp_path / "catalog"
    catalog_dir.mkdir()

    # Create .portolan/config.yaml sentinel
    portolan_dir = catalog_dir / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}\n")

    # Create catalog.json
    catalog_data = {
        "type": "Catalog",
        "id": "test-catalog",
        "stac_version": "1.0.0",
        "description": "Test catalog",
        "links": [],
    }
    (catalog_dir / "catalog.json").write_text(json.dumps(catalog_data, indent=2))

    # Create test/versions.json
    versions_dir = catalog_dir / "test"
    versions_dir.mkdir(parents=True)

    # Multiple assets to test concurrent uploads
    versions_data = {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-01T00:00:00Z",
                "breaking": False,
                "message": "Initial version",
                "assets": {
                    f"file{i}.parquet": {
                        "sha256": f"hash{i}",
                        "size_bytes": 1024,
                        "href": f"test/data/file{i}.parquet",
                    }
                    for i in range(10)
                },
                "changes": [f"file{i}.parquet" for i in range(10)],
            }
        ],
    }

    (versions_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))

    # Create collection.json
    (versions_dir / "collection.json").write_text(_COLLECTION_JSON)

    # Create actual data files
    item_dir = versions_dir / "data"
    item_dir.mkdir(parents=True)
    for i in range(10):
        (item_dir / f"file{i}.parquet").write_bytes(b"x" * 1024)

    # Create item STAC file
    item_data: dict[str, Any] = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "data",
        "geometry": None,
        "bbox": None,
        "properties": {"datetime": "2024-01-01T00:00:00Z"},
        "links": [],
        "assets": {
            f"file{i}": {"href": f"./file{i}.parquet", "type": "application/vnd.apache.parquet"}
            for i in range(10)
        },
    }
    (item_dir / "data.json").write_text(json.dumps(item_data, indent=2))

    record_local_bytes(catalog_dir, "test")
    return catalog_dir


@pytest.fixture
def many_files_catalog(tmp_path: Path) -> Path:
    """Create a catalog with many files for concurrency testing."""
    catalog_dir = tmp_path / "catalog"
    catalog_dir.mkdir()

    # Create .portolan/config.yaml sentinel
    portolan_dir = catalog_dir / ".portolan"
    portolan_dir.mkdir()
    (portolan_dir / "config.yaml").write_text("{}\n")

    # Create catalog.json
    catalog_data = {
        "type": "Catalog",
        "id": "test-catalog",
        "stac_version": "1.0.0",
        "description": "Test catalog",
        "links": [],
    }
    (catalog_dir / "catalog.json").write_text(json.dumps(catalog_data, indent=2))

    # Create test collection with 100 files
    versions_dir = catalog_dir / "test"
    versions_dir.mkdir(parents=True)

    num_files = 100
    versions_data = {
        "spec_version": "1.0.0",
        "current_version": "1.0.0",
        "versions": [
            {
                "version": "1.0.0",
                "created": "2024-01-01T00:00:00Z",
                "breaking": False,
                "message": "Initial version",
                "assets": {
                    f"file{i}.parquet": {
                        "sha256": f"hash{i}",
                        "size_bytes": 512,
                        "href": f"test/data/file{i}.parquet",
                    }
                    for i in range(num_files)
                },
                "changes": [f"file{i}.parquet" for i in range(num_files)],
            }
        ],
    }

    (versions_dir / "versions.json").write_text(json.dumps(versions_data, indent=2))

    # Create collection.json
    (versions_dir / "collection.json").write_text(_COLLECTION_JSON)

    # Create data files
    item_dir = versions_dir / "data"
    item_dir.mkdir(parents=True)
    for i in range(num_files):
        (item_dir / f"file{i}.parquet").write_bytes(b"x" * 512)

    # Create item STAC file
    item_data: dict[str, Any] = {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "data",
        "geometry": None,
        "bbox": None,
        "properties": {"datetime": "2024-01-01T00:00:00Z"},
        "links": [],
        "assets": {
            f"file{i}": {"href": f"./file{i}.parquet", "type": "application/vnd.apache.parquet"}
            for i in range(num_files)
        },
    }
    (item_dir / "data.json").write_text(json.dumps(item_data, indent=2))

    record_local_bytes(catalog_dir, "test")
    return catalog_dir


# AsyncIOExecutor Unit Tests


@pytest.mark.unit
class TestAsyncIOExecutor:
    """Tests for the AsyncIOExecutor class."""

    @pytest.mark.asyncio
    async def test_executor_executes_all_items(self) -> None:
        """Verify executor processes all items."""
        items = ["a", "b", "c", "d", "e"]
        results_captured: list[str] = []

        async def operation(item: str) -> str:
            results_captured.append(item)
            return f"result_{item}"

        executor = AsyncIOExecutor[str](concurrency=10)
        results = await executor.execute(items, operation)

        assert len(results) == 5
        assert set(results_captured) == set(items)
        assert all(r.error is None for r in results)
        assert all(r.result == f"result_{r.item}" for r in results)

    @pytest.mark.asyncio
    async def test_executor_respects_concurrency_limit(self) -> None:
        """Verify executor never exceeds concurrency limit."""
        concurrency_limit = 3
        items = [str(i) for i in range(20)]
        max_concurrent = 0
        current_concurrent = 0
        lock = asyncio.Lock()

        async def operation(item: str) -> str:
            nonlocal max_concurrent, current_concurrent
            async with lock:
                current_concurrent += 1
                max_concurrent = max(max_concurrent, current_concurrent)
            await asyncio.sleep(0.01)  # Simulate I/O
            async with lock:
                current_concurrent -= 1
            return item

        executor = AsyncIOExecutor[str](concurrency=concurrency_limit)
        await executor.execute(items, operation)

        assert max_concurrent <= concurrency_limit

    @pytest.mark.asyncio
    async def test_executor_handles_errors_gracefully(self) -> None:
        """Verify executor continues after individual failures."""
        items = ["ok1", "fail", "ok2"]

        async def operation(item: str) -> str:
            if item == "fail":
                raise ValueError("Intentional failure")
            return item

        executor = AsyncIOExecutor[str](concurrency=10)
        results = await executor.execute(items, operation)

        assert len(results) == 3
        success_results = [r for r in results if r.error is None]
        error_results = [r for r in results if r.error is not None]
        assert len(success_results) == 2
        assert len(error_results) == 1
        assert "ValueError" in error_results[0].error  # type: ignore[operator]

    @pytest.mark.asyncio
    async def test_executor_calls_on_complete_callback(self) -> None:
        """Verify on_complete callback is called for each item."""
        items = ["a", "b", "c"]
        callbacks: list[tuple[str, Any, Any, int, int]] = []

        async def operation(item: str) -> str:
            return f"result_{item}"

        def on_complete(
            item: str,
            result: str | None,
            error: str | None,
            completed: int,
            total: int,
        ) -> None:
            callbacks.append((item, result, error, completed, total))

        executor = AsyncIOExecutor[str](concurrency=10)
        await executor.execute(items, operation, on_complete=on_complete)

        assert len(callbacks) == 3
        # All callbacks should have total=3 and completed in 1..3
        for _, _, _, completed, total in callbacks:
            assert total == 3
            assert 1 <= completed <= 3

    @pytest.mark.asyncio
    async def test_executor_empty_items_returns_empty(self) -> None:
        """Verify empty items list returns empty results."""

        async def operation(item: str) -> str:
            return item

        executor = AsyncIOExecutor[str](concurrency=10)
        results = await executor.execute([], operation)

        assert results == []


# Circuit Breaker Tests


@pytest.mark.unit
class TestCircuitBreaker:
    """Tests for the CircuitBreaker class."""

    def test_circuit_breaker_starts_closed(self) -> None:
        """Circuit breaker starts in closed state."""
        cb = CircuitBreaker(failure_threshold=3)
        assert not cb.is_open
        cb.check()  # Should not raise

    def test_circuit_breaker_opens_after_threshold(self) -> None:
        """Circuit breaker opens after consecutive failures."""
        cb = CircuitBreaker(failure_threshold=3)
        cb.record_failure()
        cb.record_failure()
        assert not cb.is_open  # Still closed
        cb.record_failure()
        assert cb.is_open  # Now open

    def test_circuit_breaker_resets_on_success(self) -> None:
        """Circuit breaker resets on successful operation."""
        cb = CircuitBreaker(failure_threshold=3)
        cb.record_failure()
        cb.record_failure()
        cb.record_success()  # Reset
        assert not cb.is_open
        cb.record_failure()
        cb.record_failure()
        assert not cb.is_open  # Still closed, didn't hit threshold

    def test_circuit_breaker_check_raises_when_open(self) -> None:
        """Circuit breaker check raises when open."""
        cb = CircuitBreaker(failure_threshold=2)
        cb.record_failure()
        cb.record_failure()
        with pytest.raises(CircuitBreakerError):
            cb.check()

    @pytest.mark.asyncio
    async def test_executor_circuit_breaker_trips(self) -> None:
        """Executor circuit breaker trips after consecutive failures."""
        items = [str(i) for i in range(10)]
        fail_count = 0

        async def operation(item: str) -> str:
            nonlocal fail_count
            fail_count += 1
            raise ValueError("Intentional failure")

        executor = AsyncIOExecutor[str](concurrency=1, circuit_breaker_threshold=3)

        with pytest.raises(CircuitBreakerError):
            await executor.execute(items, operation)

        # Circuit should trip after threshold failures
        assert fail_count >= 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize("adaptive", [False, True])
    async def test_queued_items_do_not_start_after_the_breaker_opens(self, adaptive: bool) -> None:
        """Items that wait for a slot when the breaker opens never run, and the running ones end."""
        started: list[str] = []
        ended: list[str] = []

        async def operation(item: str) -> str:
            started.append(item)
            # Item 1 ends last. Its success would reset the count of the breaker.
            await asyncio.sleep(0)
            # One error leaves the adaptive executor one slot, so item 1 must not hold it.
            while item == "1" and not (adaptive or executor._circuit_breaker.is_open):
                await asyncio.sleep(0)
            ended.append(item)
            if item == "1":
                return item
            raise ValueError("store is down")

        manager = AdaptiveConcurrencyManager(max_concurrency=2) if adaptive else None
        executor = AsyncIOExecutor[str](
            concurrency=2, circuit_breaker_threshold=3, adaptive_manager=manager
        )
        with pytest.raises(CircuitBreakerError):
            await executor.execute([str(i) for i in range(50)], operation)

        assert len(started) <= 5
        assert sorted(ended) == sorted(started)

    @pytest.mark.asyncio
    async def test_failed_callback_stops_the_queue_and_keeps_its_error(self) -> None:
        """A closed pipe under the progress output must not upload the rest of the collection."""
        started: list[str] = []

        async def operation(item: str) -> str:
            started.append(item)
            await asyncio.sleep(0.001)
            return item

        def on_complete(item: str, *_rest: object) -> None:
            if item == "1":
                raise BrokenPipeError("stdout is closed")

        with pytest.raises(BrokenPipeError):
            await AsyncIOExecutor[str](concurrency=2).execute(
                [str(i) for i in range(50)], operation, on_complete=on_complete
            )
        stopped_at = len(started)
        # A task that the executor left behind would start the next operations here.
        rest = asyncio.all_tasks() - {asyncio.current_task()}
        await asyncio.gather(*rest, return_exceptions=True)
        assert len(started) == stopped_at <= 5


# AsyncProgressReporter Tests


@pytest.mark.unit
class TestAsyncProgressReporter:
    """Tests for the AsyncProgressReporter class."""

    @pytest.mark.asyncio
    async def test_progress_reporter_tracks_files(self) -> None:
        """Progress reporter tracks file completion."""
        async with AsyncProgressReporter(
            total_files=5, total_bytes=5000, json_mode=True
        ) as reporter:
            for _ in range(5):
                reporter.advance(bytes_uploaded=1000)

        assert reporter.files_completed == 5
        assert reporter.bytes_completed == 5000

    @pytest.mark.asyncio
    async def test_progress_reporter_calculates_speed(self) -> None:
        """Progress reporter calculates average speed."""
        async with AsyncProgressReporter(
            total_files=1, total_bytes=1000, json_mode=True
        ) as reporter:
            reporter.advance(bytes_uploaded=1000)
            # Force some elapsed time
            await asyncio.sleep(0.1)

        assert reporter.elapsed_seconds > 0
        assert reporter.average_speed > 0

    @pytest.mark.asyncio
    async def test_progress_reporter_json_mode_suppresses_output(self) -> None:
        """Progress reporter suppresses output in JSON mode."""
        async with AsyncProgressReporter(
            total_files=1, total_bytes=100, json_mode=True
        ) as reporter:
            # Should not raise even without a TTY
            reporter.advance(bytes_uploaded=100)

        assert reporter.files_completed == 1


# push_async Integration Tests


@pytest.fixture
def remote() -> Iterator[MemoryStore]:
    """The remote bucket. push_async writes to this store under the prefix "catalog"."""
    with memory_remote() as store:
        yield store


@pytest.mark.unit
class TestPushAsyncConcurrency:
    """Tests for push_async() concurrent upload behavior."""

    @pytest.mark.parametrize("limit", [5, 10])
    async def test_push_async_runs_uploads_concurrently_within_the_limit(
        self,
        many_files_catalog: Path,
        remote: MemoryStore,
        monkeypatch: pytest.MonkeyPatch,
        limit: int,
    ) -> None:
        """More than one upload is in flight, and never more than the limit."""
        from portolan_cli.sync.push import push_async

        in_flight = 0
        peak = 0

        async def slow(_key: str) -> None:
            nonlocal in_flight, peak
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.005)
            in_flight -= 1

        record_puts(monkeypatch, slow)
        result = await push_async(
            catalog_root=many_files_catalog,
            collection="test",
            destination="s3://test-bucket/catalog",
            concurrency=limit,
            adaptive=False,
        )

        assert result.success is True
        assert 1 < peak <= limit

    async def test_push_async_handles_rate_limit(
        self, async_catalog: Path, remote: MemoryStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from portolan_cli.sync.push import push_async

        async def rate_limit_first_two(_key: str) -> None:
            if len(attempts) <= 2:
                raise ConnectionError("SlowDown: Rate limit exceeded")

        attempts = record_puts(monkeypatch, rate_limit_first_two)
        result = await push_async(
            catalog_root=async_catalog,
            collection="test",
            destination="s3://test-bucket/catalog",
            concurrency=50,
        )

        assert result.success is False
        assert result.versions_pushed == 0
        assert len(attempts) == 10
        assert len(result.errors) == 2
        assert all("SlowDown: Rate limit exceeded" in error for error in result.errors)
        assert stored_keys(remote) == set()

    async def test_push_async_rollback_keeps_keys_that_existed(
        self, async_catalog: Path, remote: MemoryStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An overwritten key survives the rollback with its old bytes."""
        from portolan_cli.sync.push import push_async

        obs.put(remote, "catalog/test/data/file0.parquet", b"live bytes")

        async def fail_one(key: str) -> None:
            if key == "catalog/test/data/file9.parquet":
                raise ConnectionError("reset by peer")

        record_puts(monkeypatch, fail_one)
        result = await push_async(
            catalog_root=async_catalog,
            collection="test",
            destination="s3://test-bucket/catalog",
            concurrency=50,
        )

        assert result.success is False
        assert stored_keys(remote) == {"catalog/test/data/file0.parquet"}
        assert bytes(obs.get(remote, "catalog/test/data/file0.parquet").bytes()) == b"live bytes"

    async def test_push_async_circuit_breaker_on_failures(
        self, async_catalog: Path, remote: MemoryStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify push_async() circuit breaker trips on cascading failures."""
        from portolan_cli.sync.push import push_async

        async def always_fail(_key: str) -> None:
            raise ConnectionError("Network unavailable")

        record_puts(monkeypatch, always_fail)
        result = await push_async(
            catalog_root=async_catalog,
            collection="test",
            destination="s3://test-bucket/catalog",
            concurrency=1,
            adaptive=False,
        )

        assert result.success is False
        assert any(e.startswith("Circuit breaker tripped") for e in result.errors)
        assert stored_keys(remote) == set()


# Property-Based Tests with Hypothesis


@pytest.mark.unit
class TestPushAsyncPropertyBased:
    """Property-based tests for push_async() data integrity."""

    @given(
        contents=st.lists(st.binary(min_size=1, max_size=64), min_size=1, max_size=8),
        folders=st.lists(st.text("ab-_", min_size=1, max_size=4), max_size=3),
        slashes=st.integers(min_value=0, max_value=3),
        concurrency=st.integers(min_value=1, max_value=10),
    )
    def test_push_stores_every_byte_under_the_prefix(
        self, contents: list[bytes], folders: list[str], slashes: int, concurrency: int
    ) -> None:
        from portolan_cli.sync.push import push_async

        prefix = "/".join(folders)
        assets = {f"{i}.parquet": content for i, content in enumerate(contents)}
        with (
            tempfile.TemporaryDirectory() as folder,
            patch("portolan_cli.sync.upload.S3Store", return_value=MemoryStore()) as s3,
            patch.dict(os.environ, AWS_ACCESS_KEY_ID="k", AWS_SECRET_ACCESS_KEY="s"),
        ):
            collection = Path(folder) / "test"
            collection.mkdir()
            (collection / "collection.json").write_text(_COLLECTION_JSON)
            for name, content in assets.items():
                (collection / name).write_bytes(content)
            entries = {name: {"href": f"test/{name}"} for name in assets}
            version: dict[str, Any] = {
                "version": "1.0.0",
                "created": "2024-01-01T00:00:00Z",
                "assets": entries,
            }
            version |= {"breaking": False, "changes": list(assets)}
            manifest = {"spec_version": "1.0.0", "current_version": "1.0.0", "versions": [version]}
            (collection / "versions.json").write_text(json.dumps(manifest))
            record_local_bytes(Path(folder), "test")
            destination = f"s3://bucket/{prefix}{'/' * slashes}"
            pushed = push_async(Path(folder), "test", destination, concurrency=concurrency)
            result = asyncio.run(pushed)

        assert result.success, result.errors
        store = s3.return_value
        base = f"{prefix}/test" if prefix else "test"
        documents = {f"{base}/collection.json", f"{base}/versions.json"}
        assert stored_keys(store) == documents | {f"{base}/{name}" for name in assets}
        for name, content in assets.items():
            assert bytes(obs.get(store, f"{base}/{name}").bytes()) == content

    @given(concurrency=st.integers(min_value=1, max_value=100))
    @settings(max_examples=10)
    @pytest.mark.asyncio
    async def test_concurrency_parameter_is_respected(self, concurrency: int) -> None:
        """Verify concurrency parameter bounds actual concurrency."""
        items = [str(i) for i in range(50)]
        max_concurrent = 0
        current_concurrent = 0
        lock = asyncio.Lock()

        async def operation(item: str) -> str:
            nonlocal max_concurrent, current_concurrent
            async with lock:
                current_concurrent += 1
                max_concurrent = max(max_concurrent, current_concurrent)
            await asyncio.sleep(0.001)
            async with lock:
                current_concurrent -= 1
            return item

        executor = AsyncIOExecutor[str](concurrency=concurrency)
        await executor.execute(items, operation)

        assert max_concurrent <= concurrency


# PushVersionDiff Rename Tests


@pytest.mark.unit
class TestPushVersionDiffRename:
    """Tests verifying VersionDiff has been renamed to PushVersionDiff."""

    def test_push_version_diff_exists(self) -> None:
        """Verify PushVersionDiff class exists."""
        from portolan_cli.sync.push import PushVersionDiff

        diff = PushVersionDiff(
            local_only=["1.0.0"],
            remote_only=[],
            common=["0.9.0"],
        )
        assert diff.local_only == ["1.0.0"]
        assert not diff.has_conflict

    def test_push_version_diff_has_conflict_property(self) -> None:
        """Verify PushVersionDiff.has_conflict works correctly."""
        from portolan_cli.sync.push import PushVersionDiff

        # No conflict
        diff_no_conflict = PushVersionDiff(
            local_only=["1.0.0"],
            remote_only=[],
            common=["0.9.0"],
        )
        assert not diff_no_conflict.has_conflict

        # Has conflict
        diff_conflict = PushVersionDiff(
            local_only=["1.1.0"],
            remote_only=["1.0.1"],
            common=["1.0.0"],
        )
        assert diff_conflict.has_conflict


# Default Concurrency Tests


@pytest.mark.unit
class TestDefaultConcurrency:
    """Tests for get_default_concurrency()."""

    def test_default_concurrency_returns_8(self) -> None:
        """Default concurrency should be 8."""
        assert get_default_concurrency() == 8

    def test_default_concurrency_is_positive(self) -> None:
        """Default concurrency must be positive."""
        assert get_default_concurrency() > 0
