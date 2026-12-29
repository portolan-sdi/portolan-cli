"""Tests for LayerSource, run_layer_extraction, and extractor_from."""

from __future__ import annotations

import json
import shutil
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest
from click.testing import CliRunner

from portolan_cli.extract.common.source import (
    Discovery,
    EmptyLayerError,
    LayerMetadata,
    LayerRef,
    LayerSource,
    LayerSourceOptions,
    SourceLink,
    extractor_from,
    run_layer_extraction,
)
from portolan_cli.metadata_extraction import ExtractedMetadata
from portolan_cli.plugins.extractors import Extractor
from portolan_core import trace

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.progress import ExtractionProgress

pytestmark = pytest.mark.integration

_LAYERS = {"points": "points.geojson", "lines": "lines.geojson"}


class _FixtureSource:
    """Two fixture GeoJSON files as layers."""

    name = "fixtures"
    summary = "Layers from the test fixture GeoJSON files."

    def __init__(
        self,
        fixtures_dir: Path,
        fail: set[str] | None = None,
        empty: set[str] | None = None,
        slow: dict[str, float] | None = None,
    ) -> None:
        self._dir = fixtures_dir / "vector" / "valid"
        self.fail = fail or set()
        self.empty = empty or set()
        self.slow = slow or {}
        self.fetched: list[str] = []
        self.threads: set[str] = set()

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        return Discovery(
            source_url=source,
            layers=[LayerRef(id=i, name=name, data=name) for i, name in enumerate(_LAYERS)],
            catalog_seed=ExtractedMetadata(
                source_type="fixtures", source_url=source, description="Fixture layers."
            ),
            root_metadata=("Fixture catalog", "Fixture layers."),
        )

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
        import geoparquet_io as gpio

        self.fetched.append(layer.name)
        self.threads.add(threading.current_thread().name)
        time.sleep(self.slow.get(layer.name, 0.0))
        if layer.name in self.fail:
            raise ConnectionError(f"{layer.name} is down")
        if layer.name in self.empty:
            raise EmptyLayerError(f"No features returned for {layer.name}")
        table = gpio.convert(str(self._dir / _LAYERS[layer.name]))
        table.write(str(dest))
        return int(table.num_rows)

    def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata:
        return LayerMetadata(title=f"Fixture {layer.name}", description=f"The {layer.name} layer.")

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        return None

    def source_link(self, source: str, layer: LayerRef) -> SourceLink:
        return SourceLink(href=f"{source}/{layer.name}", title=f"Fixture layer: {layer.name}")


def _options(**fields: Any) -> LayerSourceOptions:
    return LayerSourceOptions(**{"license": "CC0-1.0", "retry_delay": 0.0, **fields})


def _report(output_dir: Path) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(
        (output_dir / ".portolan" / "extraction-report.json").read_text(encoding="utf-8")
    )
    return data


def test_source_is_a_layer_source(fixtures_dir: Path) -> None:
    assert isinstance(_FixtureSource(fixtures_dir), LayerSource)


def test_run_writes_layers_report_and_catalog(fixtures_dir: Path, tmp_path: Path) -> None:
    """A run writes each layer, the report, and a catalog with provenance links."""
    out = tmp_path / "out"

    report = run_layer_extraction(
        _FixtureSource(fixtures_dir), "https://example.org/src", out, _options()
    )

    assert [(r.name, r.status, r.output_path) for r in report.layers] == [
        ("points", "success", "points/points.parquet"),
        ("lines", "success", "lines/lines.parquet"),
    ]
    assert report.summary.succeeded == 2
    assert _report(out)["summary"]["succeeded"] == 2
    collection = json.loads((out / "points" / "collection.json").read_text(encoding="utf-8"))
    vias = [(link["href"], link["title"]) for link in collection["links"] if link["rel"] == "via"]
    assert vias == [("https://example.org/src/points", "Fixture layer: points")]
    assert collection["title"] == "Fixture points"
    catalog = json.loads((out / "catalog.json").read_text(encoding="utf-8"))
    assert (catalog["title"], catalog["description"]) == ("Fixture catalog", "Fixture layers.")
    assert not (out / ".portolan" / "staging").exists()


def test_layer_path_sets_the_collection_directory(fixtures_dir: Path, tmp_path: Path) -> None:
    """A LayerRef path nests the collection; the file takes the last segment."""

    class _Nested(_FixtureSource):
        def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
            found = super().discover(source, options)
            found.layers = [LayerRef(id=0, name="points", path="service/points_layer")]
            return found

    report = run_layer_extraction(
        _Nested(fixtures_dir), "src", tmp_path / "out", _options(raw=True)
    )

    assert report.layers[0].output_path == "service/points_layer/points_layer.parquet"


def test_filters_select_layers(fixtures_dir: Path, tmp_path: Path) -> None:
    report = run_layer_extraction(
        _FixtureSource(fixtures_dir),
        "src",
        tmp_path / "out",
        _options(layer_filter=["p*"], dry_run=True),
    )

    assert [r.name for r in report.layers] == ["points"]


def test_dry_run_writes_nothing(fixtures_dir: Path, tmp_path: Path) -> None:
    source = _FixtureSource(fixtures_dir)
    out = tmp_path / "out"

    report = run_layer_extraction(source, "src", out, LayerSourceOptions(dry_run=True))

    assert [(r.status, r.output_path, r.attempts) for r in report.layers] == [
        ("pending", "", 0),
        ("pending", "", 0),
    ]
    assert source.fetched == []
    assert not out.exists()


def test_resume_reuses_succeeded_layers(fixtures_dir: Path, tmp_path: Path) -> None:
    """A resumed run keeps the earlier result and fetches only what failed."""
    out = tmp_path / "out"
    first = run_layer_extraction(
        _FixtureSource(fixtures_dir, fail={"lines"}), "src", out, _options(retries=1, raw=True)
    )
    second = _FixtureSource(fixtures_dir)
    seen: list[tuple[str, str]] = []

    report = run_layer_extraction(
        second,
        "src",
        out,
        _options(resume=True, raw=True),
        on_progress=lambda p: seen.append((p.layer_name, p.status)),
    )

    assert second.fetched == ["lines"]
    # "starting" prints the layer name above the skip line.
    assert seen[:2] == [("points", "starting"), ("points", "skipped")]
    assert report.layers[0] == first.layers[0]
    assert [r.status for r in report.layers] == ["success", "success"]


def test_resume_does_not_retry_an_empty_layer(fixtures_dir: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"
    run_layer_extraction(
        _FixtureSource(fixtures_dir, empty={"points"}, fail={"lines"}),
        "src",
        out,
        _options(retries=1, raw=True),
    )
    second = _FixtureSource(fixtures_dir)

    run_layer_extraction(second, "src", out, _options(resume=True, raw=True))

    assert second.fetched == ["lines"]


def test_failure_is_retried_then_recorded(fixtures_dir: Path, tmp_path: Path) -> None:
    source = _FixtureSource(fixtures_dir, fail={"lines"})

    report = run_layer_extraction(source, "src", tmp_path / "out", _options(retries=2, raw=True))

    lines = report.layers[1]
    assert (lines.status, lines.attempts, lines.error, lines.features, lines.output_path) == (
        "failed",
        2,
        "lines is down",
        None,
        None,
    )
    assert source.fetched == ["points", "lines", "lines"]


def test_empty_layer_is_reported_as_empty(fixtures_dir: Path, tmp_path: Path) -> None:
    source = _FixtureSource(fixtures_dir, empty={"points"})

    report = run_layer_extraction(source, "src", tmp_path / "out", _options(retries=1, raw=True))

    points = report.layers[0]
    assert (points.status, points.features, points.warnings) == (
        "empty",
        0,
        ["Layer has no features"],
    )
    assert report.summary.empty == 1


def test_progress_reports_each_step(fixtures_dir: Path, tmp_path: Path) -> None:
    seen: list[ExtractionProgress] = []

    run_layer_extraction(
        _FixtureSource(fixtures_dir, fail={"lines"}),
        "src",
        tmp_path / "out",
        _options(retries=1, raw=True),
        on_progress=seen.append,
    )

    assert [(p.layer_index, p.total_layers, p.layer_name, p.status, p.error) for p in seen] == [
        (0, 2, "points", "starting", None),
        (0, 2, "points", "extracting", None),
        (0, 2, "points", "success", None),
        (1, 2, "lines", "starting", None),
        (1, 2, "lines", "extracting", None),
        (1, 2, "lines", "failed", "lines is down"),
    ]


def test_workers_fetch_layers_in_parallel(fixtures_dir: Path, tmp_path: Path) -> None:
    """With two workers, both layers run on pool threads and keep their order."""
    source = _FixtureSource(fixtures_dir, slow={"points": 0.2})

    report = run_layer_extraction(source, "src", tmp_path / "out", _options(workers=2, raw=True))

    assert [r.name for r in report.layers] == ["points", "lines"]
    assert len(source.threads) == 2
    assert all(name != threading.main_thread().name for name in source.threads)


class _CopySource(_FixtureSource):
    """Fetch a layer by copying a Parquet file made before the timed run."""

    def __init__(self, fixtures_dir: Path, prepared: Path, slow: dict[str, float]) -> None:
        super().__init__(fixtures_dir, slow=slow)
        self.prepared = prepared
        self.finished = threading.Event()
        self.styled: list[str] = []

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
        import shutil

        try:
            time.sleep(self.slow.get(layer.name, 0.0))
            shutil.copyfile(self.prepared, dest)
        finally:
            if layer.name in self.slow:
                self.finished.set()
        return 1

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        self.styled.append(layer.name)


def test_layer_timeout_fails_a_slow_layer(fixtures_dir: Path, tmp_path: Path) -> None:
    # A real conversion can take more than a second on a loaded CI runner. The
    # fast layer copies a prepared file, so only the slow layer meets the deadline.
    prepared = tmp_path / "prepared"
    run_layer_extraction(
        _FixtureSource(fixtures_dir), "src", prepared, _options(raw=True, layer_filter=["lines"])
    )
    source = _CopySource(fixtures_dir, prepared / "lines" / "lines.parquet", slow={"points": 3.0})

    out = tmp_path / "out"

    started = time.monotonic()
    report = run_layer_extraction(
        source, "src", out, _options(workers=2, layer_timeout=1.0, raw=True)
    )
    elapsed = time.monotonic() - started

    points = report.layers[0]
    assert (points.status, points.error) == ("failed", "Timeout after 1.0s")
    assert report.layers[1].status == "success"
    # The run does not wait for the slow thread to end.
    assert elapsed < 2.5
    # The timed-out fetch ends later, but it cannot write the final output.
    assert source.finished.wait(10)
    time.sleep(0.2)
    assert not (out / "points" / "points.parquet").exists()
    assert source.styled == ["lines"]


def test_raw_builds_no_catalog(fixtures_dir: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"

    run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(raw=True))

    assert (out / "points" / "points.parquet").is_file()
    assert not (out / "catalog.json").exists()


def test_extractor_from_wraps_the_source(fixtures_dir: Path, tmp_path: Path) -> None:
    """The wrapper is an Extractor, and its command runs the driver."""
    extractor = extractor_from(_FixtureSource(fixtures_dir))
    out = tmp_path / "out"

    command = extractor.cli_command()
    result = CliRunner().invoke(
        command,
        [
            "https://example.org/src",
            str(out),
            "--auto",
            "--license",
            "CC0-1.0",
            "--layers",
            "points",
        ],
    )

    assert isinstance(extractor, Extractor)
    assert (extractor.name, command.name) == ("fixtures", "fixtures")
    assert result.exit_code == 0, result.output
    assert "Extracted 1/1 layers" in result.output
    assert (out / "points" / "collection.json").is_file()


def test_extractor_from_command_reports_a_missing_license(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    command = extractor_from(_FixtureSource(fixtures_dir)).cli_command()

    result = CliRunner().invoke(command, ["src", str(tmp_path / "out"), "--auto", "--json"])

    assert result.exit_code == 1
    envelope = json.loads(result.output)
    assert envelope["command"] == "extract-fixtures"
    assert envelope["errors"][0]["type"] == "MissingLicenseError"


class _UnseededSource(_FixtureSource):
    """A source whose discovery harvests no catalog metadata."""

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        return Discovery(
            source_url=source,
            layers=[LayerRef(id=i, name=name, data=name) for i, name in enumerate(_LAYERS)],
        )


def test_license_is_seeded_without_harvested_metadata(fixtures_dir: Path, tmp_path: Path) -> None:
    """--license reaches the catalog when discovery harvests no catalog metadata."""
    import yaml

    out = tmp_path / "out"

    report = run_layer_extraction(
        _UnseededSource(fixtures_dir), "https://example.org/src", out, _options()
    )

    assert report.summary.succeeded == 2
    metadata = yaml.safe_load((out / ".portolan" / "metadata.yaml").read_text(encoding="utf-8"))
    assert metadata["license"] == "CC0-1.0"
    assert (out / "points" / "collection.json").is_file()


class _EscapingSource(_FixtureSource):
    """A source that sets an unsafe collection path on its first layer."""

    def __init__(self, fixtures_dir: Path, path: str) -> None:
        super().__init__(fixtures_dir)
        self.path = path

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        discovery = super().discover(source, options)
        first = discovery.layers[0]
        discovery.layers[0] = LayerRef(id=first.id, name=first.name, path=self.path)
        return discovery


@pytest.mark.parametrize(
    "path",
    ["../escaped", "a/../../escaped", "/tmp/escaped", "a//b", "./a", "a\\..\\b", "C:/x", "C:x"],
)
def test_unsafe_layer_path_stops_the_run_before_any_write(
    fixtures_dir: Path, tmp_path: Path, path: str
) -> None:
    """A collection path must stay inside the catalog. The run writes nothing."""
    from portolan_cli.input_hardening import InputValidationError

    source = _EscapingSource(fixtures_dir, path)
    out = tmp_path / "catalog" / "out"

    with pytest.raises(InputValidationError, match="collection path"):
        run_layer_extraction(source, "src", out, _options())

    assert source.fetched == []
    assert not (tmp_path / "catalog").exists()


def test_unsafe_layer_path_fails_even_when_filtered_out(fixtures_dir: Path, tmp_path: Path) -> None:
    """The catalog build reads every discovered layer, so each one is checked first."""
    from portolan_cli.input_hardening import InputValidationError

    source = _EscapingSource(fixtures_dir, "../escaped")

    with pytest.raises(InputValidationError, match="collection path"):
        run_layer_extraction(source, "src", tmp_path / "out", _options(layer_exclude=["points"]))

    assert source.fetched == []


@pytest.mark.parametrize("raw", [True, False])
@pytest.mark.parametrize("destination", ["direct", "directory-alias", "file-alias"])
def test_layer_destination_cannot_use_reserved_directory(
    fixtures_dir: Path, tmp_path: Path, raw: bool, destination: str
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    reserved = out / ".portolan" / "staging"
    path = ".portolan/staging/roads"
    if destination == "directory-alias":
        reserved.mkdir(parents=True)
        (out / "alias").symlink_to(reserved, target_is_directory=True)
        path = "alias/roads"
    elif destination == "file-alias":
        reserved.mkdir(parents=True)
        (out / "roads").mkdir()
        (out / "roads/roads.parquet").symlink_to(reserved / "roads.parquet")
        path = "roads"
    source = _EscapingSource(fixtures_dir, path)
    with pytest.raises(InputValidationError, match=r"reserved.*\.portolan"):
        run_layer_extraction(source, "src", out, _options(raw=raw))
    assert source.fetched == []
    assert not (reserved / "roads").exists()
    assert not (out / ".portolan/extraction-report.json").exists()


def test_nested_layer_path_is_accepted(fixtures_dir: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"

    report = run_layer_extraction(
        _EscapingSource(fixtures_dir, "group/points"), "src", out, _options()
    )

    assert report.layers[0].output_path == "group/points/points.parquet"


def test_json_envelope_reports_null_fields_for_a_failed_layer(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """A failed layer reports null features and output path in every source's --json."""
    command = extractor_from(_FixtureSource(fixtures_dir, fail={"lines"})).cli_command()

    result = CliRunner().invoke(
        command,
        ["src", str(tmp_path / "out"), "--auto", "--json", "--raw", "--retries", "1"],
    )

    layers = {layer["name"]: layer for layer in json.loads(result.output)["data"]["layers"]}
    assert (layers["lines"]["status"], layers["lines"]["features"]) == ("failed", None)
    assert layers["lines"]["output_path"] is None
    assert layers["points"]["output_path"] == "points/points.parquet"


def _rewrite_report(out: Path, **changes: Any) -> None:
    """Change the first layer of the saved report, as an older version wrote it."""
    path = out / ".portolan" / "extraction-report.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    data["layers"][0].update(changes)
    path.write_text(json.dumps(data), encoding="utf-8")


def test_resume_refetches_a_legacy_skipped_result(fixtures_dir: Path, tmp_path: Path) -> None:
    """An older Carto report marks a resumed table "skipped" with no output path."""
    out = tmp_path / "out"
    first = run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(raw=True))
    first_rows = first.layers[0].features
    _rewrite_report(
        out,
        status="skipped",
        output_path=None,
        features=0,
        size_bytes=0,
        error="Already extracted",
        source_identity=None,
    )
    second = _FixtureSource(fixtures_dir)

    report = run_layer_extraction(second, "src", out, _options(resume=True, raw=True))

    assert second.fetched == ["points"]
    points = report.layers[0]
    assert (points.status, points.output_path, points.error) == (
        "success",
        "points/points.parquet",
        None,
    )
    assert points.size_bytes == (out / "points" / "points.parquet").stat().st_size
    assert points.features == first_rows


def test_legacy_skipped_layer_joins_the_catalog(fixtures_dir: Path, tmp_path: Path) -> None:
    """An older Carto run that stopped before the catalog build still gets a collection."""
    out = tmp_path / "out"
    run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(raw=True))
    _rewrite_report(out, status="skipped", output_path=None)

    run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(resume=True))

    collection = json.loads((out / "points" / "collection.json").read_text(encoding="utf-8"))
    assert [link["href"] for link in collection["links"] if link["rel"] == "via"] == ["src/points"]


def test_resume_normalizes_a_windows_output_path(fixtures_dir: Path, tmp_path: Path) -> None:
    """A report written on Windows holds backslashes. The resumed result uses /."""
    out = tmp_path / "out"
    run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(raw=True))
    _rewrite_report(out, output_path="points\\points.parquet")
    second = _FixtureSource(fixtures_dir)

    report = run_layer_extraction(second, "src", out, _options(resume=True))

    assert second.fetched == []
    assert report.layers[0].output_path == "points/points.parquet"
    collection = json.loads((out / "points" / "collection.json").read_text(encoding="utf-8"))
    vias = [link["href"] for link in collection["links"] if link["rel"] == "via"]
    assert vias == ["src/points"]


def test_resume_fetches_a_legacy_layer_with_a_corrupt_file(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """A partial file from an interrupted older run is fetched again."""
    out = tmp_path / "out"
    run_layer_extraction(_FixtureSource(fixtures_dir), "src", out, _options(raw=True))
    _rewrite_report(out, status="skipped", output_path=None)
    (out / "points" / "points.parquet").write_bytes(b"PAR1 truncated")
    second = _FixtureSource(fixtures_dir)

    report = run_layer_extraction(second, "src", out, _options(resume=True, raw=True))

    assert second.fetched == ["points"]
    assert report.layers[0].status == "success"


class _StyledSource(_FixtureSource):
    """Write a style file and a legend next to each layer."""

    def __init__(self, fixtures_dir: Path) -> None:
        super().__init__(fixtures_dir)
        self.style_threads: set[str] = set()

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        self.style_threads.add(threading.current_thread().name)
        (collection_dir / "styles").mkdir(parents=True, exist_ok=True)
        (collection_dir / "styles" / "default.json").write_text("{}", encoding="utf-8")
        (collection_dir / "legends").mkdir(exist_ok=True)
        (collection_dir / "legends" / "default.png").write_bytes(b"png")


def test_parallel_styles_run_on_workers_and_move_with_the_data(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """Styles run beside the fetch, then move into the collection with the data file."""
    source = _StyledSource(fixtures_dir)
    out = tmp_path / "out"

    run_layer_extraction(source, "src", out, _options(workers=2, raw=True))

    for name in ("points", "lines"):
        assert (out / name / f"{name}.parquet").is_file()
        assert (out / name / "styles" / "default.json").read_text(encoding="utf-8") == "{}"
        assert (out / name / "legends" / "default.png").read_bytes() == b"png"
    assert threading.main_thread().name not in source.style_threads
    assert not (out / ".portolan" / "staging").exists()


class _UnconvertedSource(_StyledSource):
    """Write a source SLD that gives no style."""

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        (collection_dir / "styles").mkdir(parents=True)
        (collection_dir / "styles" / "default.sld").write_text("<x/>", encoding="utf-8")


def test_an_older_style_beside_an_unconverted_sld_stays_and_is_reported(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """The older style can be the work of a person, so the run does not delete it."""
    out = tmp_path / "out"
    new = _UnconvertedSource(fixtures_dir)
    first = run_layer_extraction(new, "src", out, _options(raw=True))
    run_layer_extraction(_StyledSource(fixtures_dir), "src", out, _options(raw=True))

    second = run_layer_extraction(new, "src", out, _options(raw=True))

    loss = "styles/default.json is from before this run, and the new SLD is not converted"
    assert [layer.warnings for layer in first.layers] == [[], []]
    assert [layer.warnings for layer in second.layers] == [[loss], [loss]]
    assert (out / "points" / "styles" / "default.json").read_text(encoding="utf-8") == "{}"


def test_timeout_scan_skips_a_layer_that_finished(
    fixtures_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A layer that ends while the main thread is busy is not reported as timed out."""
    from portolan_cli.extract.common import source as driver

    prepared = tmp_path / "prepared"
    run_layer_extraction(
        _FixtureSource(fixtures_dir), "src", prepared, _options(raw=True, layer_filter=["lines"])
    )
    copy = _CopySource(fixtures_dir, prepared / "lines" / "lines.parquet", slow={"lines": 0.5})
    original = driver._Run.promote

    def slow_promote(self: Any, staged: Any) -> Any:
        # The main thread is busy past the other layer's deadline.
        if staged.result.name == "points":
            time.sleep(1.5)
        return original(self, staged)

    monkeypatch.setattr(driver._Run, "promote", slow_promote)

    report = run_layer_extraction(
        copy, "src", tmp_path / "out", _options(workers=2, layer_timeout=1.0, raw=True)
    )

    assert [(r.name, r.status) for r in report.layers] == [
        ("points", "success"),
        ("lines", "success"),
    ]


def test_timed_out_layer_stops_its_retries(fixtures_dir: Path, tmp_path: Path) -> None:
    """A timed-out layer does not retry after the run, so it leaves no staged copy."""
    calls: list[str] = []
    workers: list[threading.Thread] = []
    run_returned = threading.Event()

    class _FailSlowly(_FixtureSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            if layer.name == "points":
                calls.append(layer.name)
                workers.append(threading.current_thread())
                # Fail only after the run gave up on the layer. A fixed sleep races the
                # deadline check on a loaded CI runner.
                run_returned.wait(timeout=30)
                raise ConnectionError("points is down")
            return super().fetch(source, layer, dest)

    out = tmp_path / "out"
    run_layer_extraction(
        _FailSlowly(fixtures_dir),
        "src",
        out,
        _options(workers=2, layer_timeout=1.0, retries=3, raw=True),
    )
    run_returned.set()
    # The run shut its executor down, so the worker exits after its last
    # attempt and its cleanup.
    workers[0].join(timeout=30)

    assert not workers[0].is_alive()
    assert calls == ["points"]
    assert not (out / ".portolan" / "staging").exists()


def test_late_success_of_a_timed_out_layer_writes_no_styles(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    """A timed-out fetch that ends later skips its styles and removes its tree."""
    prepared = tmp_path / "prepared"
    run_layer_extraction(
        _FixtureSource(fixtures_dir), "src", prepared, _options(raw=True, layer_filter=["lines"])
    )
    done = threading.Event()
    written = threading.Event()

    class _LateSource(_CopySource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            if layer.name == "points":
                # Wait out the deadline and the run's cleanup, then write.
                time.sleep(2.0)
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(self.prepared, dest)
                written.set()
                return 1
            return super().fetch(source, layer, dest)

        def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
            super().styles(source, layer, collection_dir)
            if layer.name == "points":
                done.set()

    source = _LateSource(fixtures_dir, prepared / "lines" / "lines.parquet", slow={})
    out = tmp_path / "out"

    run_layer_extraction(source, "src", out, _options(workers=2, layer_timeout=1.0, raw=True))
    assert written.wait(timeout=10.0)
    # The late worker removes its tree after the write, so wait for that on a slow runner.
    staging = out / ".portolan" / "staging"
    deadline = time.monotonic() + 10.0
    while staging.exists() and time.monotonic() < deadline:
        time.sleep(0.05)

    assert not done.is_set()
    assert source.styled == ["lines"]
    assert not staging.exists()


class _SkippingSource(_FixtureSource):
    """A source whose `lines` layer cannot be fetched."""

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        found = super().discover(source, options)
        found.layers[1] = LayerRef(
            id=1, name="lines", data="lines", skip_reason="skipped: no Query capability"
        )
        return found


def test_skip_reason_records_a_skipped_layer_without_fetching(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    source = _SkippingSource(fixtures_dir)
    out = tmp_path / "out"
    steps: list[tuple[str, str, str | None]] = []

    report = run_layer_extraction(
        source,
        "https://example.org/src",
        out,
        _options(),
        on_progress=lambda p: steps.append((p.layer_name, p.status, p.error)),
    )

    assert source.fetched == ["points"]
    assert [(r.name, r.status) for r in report.layers] == [
        ("points", "success"),
        ("lines", "skipped"),
    ]
    assert report.layers[1].error == "skipped: no Query capability"
    assert (report.summary.succeeded, report.summary.skipped, report.summary.failed) == (1, 1, 0)
    assert ("lines", "skipped", "skipped: no Query capability") in steps
    assert (out / "points" / "collection.json").is_file()
    assert not (out / "lines").exists()


def test_skip_reason_shows_in_a_dry_run(fixtures_dir: Path, tmp_path: Path) -> None:
    report = run_layer_extraction(
        _SkippingSource(fixtures_dir), "src", tmp_path / "out", LayerSourceOptions(dry_run=True)
    )

    assert [r.status for r in report.layers] == ["pending", "skipped"]


def test_skipped_layer_stays_skipped_on_resume(fixtures_dir: Path, tmp_path: Path) -> None:
    source = _SkippingSource(fixtures_dir)
    out = tmp_path / "out"
    run_layer_extraction(source, "https://example.org/src", out, _options())
    source.fetched.clear()

    report = run_layer_extraction(source, "https://example.org/src", out, _options(resume=True))

    assert source.fetched == []
    assert [r.status for r in report.layers] == ["success", "skipped"]


def test_report_holds_the_fetch_wall_time(fixtures_dir: Path, tmp_path: Path) -> None:
    source = _FixtureSource(fixtures_dir, slow={"points": 0.2, "lines": 0.2})

    report = run_layer_extraction(source, "src", tmp_path / "out", _options(workers=2, raw=True))

    summary = report.summary
    assert summary.wall_duration_seconds is not None
    # The two layers overlap, so the sum of their durations exceeds the wall time.
    assert summary.total_duration_seconds > summary.wall_duration_seconds
    saved = _report(tmp_path / "out")["summary"]
    assert saved["wall_duration_seconds"] == summary.wall_duration_seconds


def test_layer_spans_nest_under_fetch_on_worker_threads(fixtures_dir: Path, tmp_path: Path) -> None:
    trace.enable()
    source = _FixtureSource(fixtures_dir, slow={"points": 0.1})

    run_layer_extraction(source, "src", tmp_path / "out", _options(workers=2, raw=True))

    meta = trace.meta()
    assert meta is not None
    names = [node["name"] for node in meta["timings"]]
    assert names == ["extract.discover", "extract.filter", "extract.fetch", "extract.report"]
    fetch = meta["timings"][2]
    layers = fetch["children"]
    assert sorted(node["attrs"]["layer"] for node in layers) == ["lines", "points"]
    assert all(node["attrs"]["status"] == "success" for node in layers)
    assert all(node["attrs"]["attempts"] == 1 for node in layers)
    assert all(node["tid"] != threading.main_thread().native_id for node in layers)


def test_catalog_messages_reach_the_callback(fixtures_dir: Path, tmp_path: Path) -> None:
    out = tmp_path / "out"
    messages: list[tuple[str, str]] = []

    run_layer_extraction(
        _FixtureSource(fixtures_dir),
        "https://example.org/src",
        out,
        _options(),
        on_message=lambda level, text: messages.append((level, text)),
    )

    seeded = out / ".portolan" / "metadata.yaml"
    host = out / "<collection>" / ".portolan" / "metadata.yaml"
    assert messages == [
        (
            "warn",
            (
                "Derived catalog id 'out' from the directory name. It looks like a tooling "
                "artifact, not the name of the data. Pass --id to set the catalog identity."
            ),
        ),
        ("warn", "Derived catalog title 'Out' from directory name"),
        ("info", "Seeded metadata.yaml from fixtures"),
        (
            "warn",
            (
                "No producer provider: the source publishes no author and no attribution. "
                f"Add a provider with the producer role to {seeded}. Until then, "
                "check reports PTL-PRV-001."
            ),
        ),
        (
            "warn",
            (
                f"No host provider: set contact.name and contact.email in {host}, then run "
                "'portolan add --force <collection>'. Until then, check reports PTL-PRV-002."
            ),
        ),
        # The add reports its rewrites, as `portolan add` prints them.
        ("info", "Rewriting points.parquet (1.5KB): it carries no bbox covering column"),
        ("info", "Rewriting lines.parquet (1.4KB): it carries no bbox covering column"),
    ]


def test_a_run_without_a_callback_prints_nothing(
    fixtures_dir: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from portolan_cli import logging_setup

    logging_setup.reset_logging()
    out = tmp_path / "out"

    report = run_layer_extraction(
        _FixtureSource(fixtures_dir), "https://example.org/src", out, _options()
    )

    assert report.summary.succeeded == 2
    assert (out / ".portolan" / "metadata.yaml").is_file()
    captured = capsys.readouterr()
    for notice in ("Seeded metadata.yaml", "No producer provider", "No host provider"):
        assert notice not in captured.out + captured.err
