"""The shared driver rules, with fake LayerSource objects and no network."""

from __future__ import annotations

import json
import logging
import sys
from functools import partial
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from portolan_cli.extract.common.source import (
    Discovery,
    EmptyLayerError,
    LayerFetch,
    LayerMetadata,
    LayerRef,
    LayerSourceOptions,
    NoLayersSelectedError,
    SourceLink,
    extractor_from,
    filter_refs,
    run_layer_extraction,
)

if TYPE_CHECKING:
    from pathlib import Path

    from portolan_cli.extract.common.progress import ExtractionProgress

pytestmark = pytest.mark.unit

_WFS_NAMES = ["cadastru_data:terenuri", "cadastru_data:UAT1", "cadastru_data:cladiri"]


class _FakeSource:
    """Layers from a list. ``empty`` names layers whose fetch raises EmptyLayerError."""

    name = "fake"
    summary = "Fake layers."

    def __init__(
        self,
        layers: list[LayerRef],
        *,
        empty: set[str] | None = None,
        empty_reason: str | None = None,
    ) -> None:
        self.layers = layers
        self.empty = empty or set()
        self.empty_reason = empty_reason
        self.fetched: list[str] = []

    def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
        return Discovery(source_url=source, layers=self.layers, empty_reason=self.empty_reason)

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
        self.fetched.append(layer.name)
        if layer.name in self.empty:
            raise EmptyLayerError(f"No features returned for {layer.name}")
        pq.write_table(pa.table({"value": [1, 2]}), dest)
        return 2

    def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata | None:
        return None

    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> list[str] | None:
        return None

    def source_link(self, source: str, layer: LayerRef) -> SourceLink | None:
        return None


class _StyledSource(_FakeSource):
    def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
        styles = collection_dir / "styles"
        styles.mkdir()
        (styles / "default.json").write_text("{}")


class _SpatialSource(_FakeSource):
    def __init__(self, layers: list[LayerRef], source_file: Path) -> None:
        super().__init__(layers)
        self.source_file = source_file

    def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
        import shutil

        self.fetched.append(layer.name)
        shutil.copyfile(self.source_file, dest)
        return int(pq.read_metadata(dest).num_rows)


def _refs(names: list[str], ids: list[int] | None = None) -> list[LayerRef]:
    return [
        LayerRef(id=layer_id, name=name)
        for layer_id, name in zip(ids or range(len(names)), names, strict=True)
    ]


def _options(**fields: Any) -> LayerSourceOptions:
    return LayerSourceOptions(**{"raw": True, "retry_delay": 0.0, **fields})


class TestFilterRefs:
    def test_numeric_pattern_matches_the_source_id_not_the_position(self) -> None:
        layers = _refs(["a", "b", "c"], ids=[0, 2, 5])

        kept = filter_refs(layers, ["2"], None)

        assert [(ref.id, ref.name) for ref in kept] == [(2, "b")]

    def test_plain_pattern_matches_the_leaf_of_a_qualified_name(self) -> None:
        kept = filter_refs(_refs(_WFS_NAMES), None, ["terenuri"])

        assert [ref.name for ref in kept] == ["cadastru_data:UAT1", "cadastru_data:cladiri"]

    def test_pattern_that_matches_nothing_warns_with_three_names(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        layers = _refs([*_WFS_NAMES, "cadastru_data:adresa_point"])

        with caplog.at_level(logging.WARNING, logger="portolan_cli.extract.common.source"):
            kept = filter_refs(layers, None, ["teren"])

        assert len(kept) == 4
        assert [record.getMessage() for record in caplog.records] == [
            (
                "Layer pattern 'teren' matches no layer. Layers at the source include: "
                "cadastru_data:terenuri, cadastru_data:UAT1, cadastru_data:cladiri"
            )
        ]

    def test_id_pattern_that_matches_an_id_does_not_warn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="portolan_cli.extract.common.source"):
            kept = filter_refs(_refs(["a", "b"], ids=[3, 7]), ["7"], None)

        assert ([ref.name for ref in kept], caplog.records) == (["b"], [])

    def test_a_source_with_no_layers_warns_with_none(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="portolan_cli.extract.common.source"):
            filter_refs([], ["roads"], None)

        assert [record.getMessage() for record in caplog.records] == [
            "Layer pattern 'roads' matches no layer. Layers at the source include: none"
        ]

    def test_named_layer_is_explicit_and_glob_match_is_not(self) -> None:
        kept = filter_refs(_refs(_WFS_NAMES), ["UAT1", "*:clad*"], None)

        assert [(ref.name, ref.explicit) for ref in kept] == [
            ("cadastru_data:UAT1", True),
            ("cadastru_data:cladiri", False),
        ]


class TestNamedLayers:
    def test_named_layer_with_zero_features_fails(self, tmp_path: Path) -> None:
        source = _FakeSource(_refs(_WFS_NAMES), empty={"cadastru_data:UAT1"})

        report = run_layer_extraction(
            source, "https://h.example/wfs", tmp_path, _options(layer_filter=["UAT1"])
        )

        assert [(r.name, r.status) for r in report.layers] == [("cadastru_data:UAT1", "failed")]
        assert report.layers[0].error == (
            "Layer cadastru_data:UAT1 returned 0 features, and the run named it: "
            "No features returned for cadastru_data:UAT1"
        )
        assert report.summary.failed == 1

    def test_layer_url_layer_with_zero_features_fails(self, tmp_path: Path) -> None:
        layer = LayerRef(id=0, name="PRK.open_space", explicit=True)
        source = _FakeSource([layer], empty={"PRK.open_space"})

        report = run_layer_extraction(source, "https://h.example/MapServer/0", tmp_path, _options())

        assert [r.status for r in report.layers] == ["failed"]

    def test_empty_layer_is_not_retried(self, tmp_path: Path) -> None:
        source = _FakeSource(_refs(["a"]), empty={"a"})

        report = run_layer_extraction(source, "https://h.example", tmp_path, _options(retries=3))

        assert source.fetched == ["a"]
        assert report.layers[0].attempts == 1


class TestZeroLayers:
    def test_filter_that_selects_nothing_raises(self, tmp_path: Path) -> None:
        source = _FakeSource(_refs(_WFS_NAMES))

        with pytest.raises(NoLayersSelectedError) as caught:
            run_layer_extraction(
                source, "https://h.example/wfs", tmp_path, _options(layer_filter=["roads"])
            )

        assert caught.value.message == (
            "No layer at https://h.example/wfs matches the layer filters. "
            "The source lists 3 layers."
        )
        assert source.fetched == []

    def test_source_reason_names_the_cause(self, tmp_path: Path) -> None:
        reason = "The service lists 1 table and no layers. Pass --include-tables."
        source = _FakeSource([], empty_reason=reason)

        with pytest.raises(NoLayersSelectedError) as caught:
            run_layer_extraction(source, "https://h.example/FeatureServer", tmp_path, _options())

        assert caught.value.message == (
            "No layers to extract from https://h.example/FeatureServer. " + reason
        )

    def test_dry_run_also_raises(self, tmp_path: Path) -> None:
        with pytest.raises(NoLayersSelectedError):
            run_layer_extraction(
                _FakeSource([]), "https://h.example", tmp_path, _options(dry_run=True)
            )


class TestFetchRetry:
    def test_a_fetch_that_writes_zero_rows_is_empty(self, tmp_path: Path) -> None:
        class _ZeroRows(_FakeSource):
            def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
                self.fetched.append(layer.name)
                pq.write_table(pa.table({"value": pa.array([], pa.int64())}), dest)
                return 0

        source = _ZeroRows(_refs(["a"]))

        report = run_layer_extraction(source, "https://h.example", tmp_path, _options(retries=3))

        assert (source.fetched, report.layers[0].status) == (["a"], "empty")

    def test_a_failure_is_retried_and_the_report_counts_the_attempts(self, tmp_path: Path) -> None:
        class _Flaky(_FakeSource):
            def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
                if layer.name == "down" or layer.name not in self.fetched:
                    self.fetched.append(layer.name)
                    raise OSError(f"{layer.name} is down")
                return super().fetch(source, layer, dest)

        source = _Flaky(_refs(["flaky", "down"]))

        report = run_layer_extraction(source, "https://h.example", tmp_path, _options(retries=2))

        assert source.fetched == ["flaky", "flaky", "down", "down"]
        assert [(r.name, r.status, r.attempts, r.error) for r in report.layers] == [
            ("flaky", "success", 2, None),
            ("down", "failed", 2, "down is down"),
        ]

    def test_zero_retries_still_fetches_once(self, tmp_path: Path) -> None:
        class _Down(_FakeSource):
            def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
                self.fetched.append(layer.name)
                raise OSError("down")

        source = _Down(_refs(["a"]))

        run_layer_extraction(source, "https://h.example", tmp_path, _options(retries=0))

        assert source.fetched == ["a"]

    def test_styles_move_into_the_collection(self, tmp_path: Path) -> None:
        class _Styled(_FakeSource):
            def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> None:
                (collection_dir / "styles").mkdir()
                (collection_dir / "styles" / "default.json").write_text("{}")

        run_layer_extraction(_Styled(_refs(["a"])), "https://h.example", tmp_path, _options())

        assert (tmp_path / "a" / "styles" / "default.json").read_text() == "{}"


class TestBulkDiscovery:
    def test_unnamed_empty_layer_stays_empty_with_a_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        source = _FakeSource(_refs(["a", "b"]), empty={"b"})

        with caplog.at_level(logging.WARNING, logger="portolan_cli.extract.common.source"):
            report = run_layer_extraction(source, "https://h.example", tmp_path, _options())

        assert [(r.name, r.status) for r in report.layers] == [("a", "success"), ("b", "empty")]
        assert report.layers[1].warnings == ["Layer has no features"]
        assert "Layer b is empty (0 features), skipping" in caplog.messages


class TestProgressOrder:
    def test_index_only_increases_with_skipped_and_resumed_layers(self, tmp_path: Path) -> None:
        layers = [
            LayerRef(id=0, name="done"),
            LayerRef(id=1, name="fetch1"),
            LayerRef(id=2, name="tiles", skip_reason="skipped: no Query capability (tiles-only)"),
            LayerRef(id=3, name="fetch2"),
        ]
        run_layer_extraction(_FakeSource([layers[0]]), "https://h.example", tmp_path, _options())
        events: list[ExtractionProgress] = []

        run_layer_extraction(
            _FakeSource(layers),
            "https://h.example",
            tmp_path,
            _options(resume=True),
            on_progress=events.append,
        )

        starts = [event.layer_index for event in events if event.status == "starting"]
        assert starts == [0, 1, 2, 3]
        assert [(e.layer_name, e.status) for e in events if e.status != "extracting"] == [
            ("done", "starting"),
            ("done", "skipped"),
            ("fetch1", "starting"),
            ("fetch1", "success"),
            ("tiles", "starting"),
            ("tiles", "skipped"),
            ("fetch2", "starting"),
            ("fetch2", "success"),
        ]


class TestRunState:
    @pytest.mark.parametrize(
        "change", ["service", "id", "name", "legacy", "legacy-options", "missing", "none"]
    )
    def test_resume_requires_the_same_source_identity_and_file(
        self, tmp_path: Path, change: str
    ) -> None:
        url = "https://h.example/service"
        run_layer_extraction(_FakeSource(_refs(["roads"])), url, tmp_path, _options())
        path = tmp_path / ".portolan" / "extraction-report.json"
        if change in {"legacy", "legacy-options"}:
            data = json.loads(path.read_text())
            key = "source_identity" if change == "legacy" else "source_options_sha256"
            data["layers"][0].pop(key, None)
            path.write_text(json.dumps(data))
        if change == "missing":
            (tmp_path / "roads/roads.parquet").unlink()
        name = "roads!" if change == "name" else "roads"
        again = _FakeSource(_refs([name], [1 if change == "id" else 0]))
        other = "https://other.example/service" if change == "service" else url

        report = run_layer_extraction(again, other, tmp_path, _options(resume=True))

        assert again.fetched == ([] if change == "none" else [name])
        assert report.layers[0].id == (1 if change == "id" else 0)
        assert report.layers[0].to_dict()["source_identity"] == [
            other,
            f"{report.layers[0].id}:{name}",
        ]

    def test_interrupted_rerun_cannot_leave_a_trusted_report_for_replaced_data(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from portolan_cli.extract.common import report as reports

        url = "https://h.example/service"
        run_layer_extraction(_FakeSource(_refs(["roads"])), url, tmp_path, _options())
        save = reports.save_report

        def interrupted(report: Any, path: Path) -> None:
            if report.summary.succeeded:
                raise OSError("report write interrupted")
            save(report, path)

        with monkeypatch.context() as patch:
            patch.setattr(reports, "save_report", interrupted)
            with pytest.raises(OSError, match="report write interrupted"):
                run_layer_extraction(
                    _FakeSource(_refs(["roads"])),
                    "https://other.example/service",
                    tmp_path,
                    _options(),
                )

        again = _FakeSource(_refs(["roads"]))
        run_layer_extraction(again, url, tmp_path, _options(resume=True))

        assert again.fetched == ["roads"]

    @pytest.mark.integration
    def test_a_filtered_rerun_names_an_old_path_assigned_to_an_excluded_layer(
        self, tmp_path: Path
    ) -> None:
        url = "https://h.example/service"
        old = LayerRef(0, "roads", path="roads_hash")
        options = _options(raw=False, license="CC0-1.0")
        run_layer_extraction(_FakeSource([old]), url, tmp_path, options)
        layers = [LayerRef(0, "roads", path="roads_new"), LayerRef(1, "other", path="roads_hash")]
        messages: list[tuple[str, str]] = []

        run_layer_extraction(
            _FakeSource(layers),
            url,
            tmp_path,
            _options(raw=False, license="CC0-1.0", layer_filter=["roads"]),
            on_message=lambda level, message: messages.append((level, message)),
        )

        assert any(
            level == "warn" and str(tmp_path / "roads_hash") in message
            for level, message in messages
        )
        assert (tmp_path / "roads_hash/collection.json").is_file()
        catalog = json.loads((tmp_path / "catalog.json").read_text())
        assert "./roads_hash/collection.json" in {link["href"] for link in catalog["links"]}

    def test_parallel_run_reports_and_keeps_the_skipped_layer(self, tmp_path: Path) -> None:
        """With workers, a skipped layer reports first at its own index and stays in the report."""
        layers = [
            LayerRef(id=0, name="tiles", skip_reason="skipped: tiles-only"),
            LayerRef(id=1, name="a"),
            LayerRef(id=2, name="b"),
        ]
        events: list[ExtractionProgress] = []

        report = run_layer_extraction(
            _FakeSource(layers),
            "https://h.example",
            tmp_path,
            _options(workers=2),
            on_progress=events.append,
        )

        assert [(e.layer_index, e.total_layers, e.layer_name, e.status) for e in events[:2]] == [
            (0, 3, "tiles", "starting"),
            (0, 3, "tiles", "skipped"),
        ]
        assert {e.total_layers for e in events} == {3}
        assert [(r.name, r.status) for r in report.layers] == [
            ("tiles", "skipped"),
            ("a", "success"),
            ("b", "success"),
        ]

    def test_a_run_without_resume_fetches_again_and_leaves_no_staging(self, tmp_path: Path) -> None:
        run_layer_extraction(_FakeSource(_refs(["a"])), "https://h.example", tmp_path, _options())
        again = _FakeSource(_refs(["a"]))

        report = run_layer_extraction(again, "https://h.example", tmp_path, _options())

        assert again.fetched == ["a"]
        assert not (tmp_path / ".portolan" / "staging").exists()
        assert report.summary.wall_duration_seconds is not None
        assert 0 <= report.summary.wall_duration_seconds < 60

    def test_a_layer_reports_the_warnings_of_its_rows_and_its_style(self, tmp_path: Path) -> None:
        class WarningSource(_FakeSource):
            def fetch(self, source: str, layer: LayerRef, dest: Path) -> LayerFetch:
                super().fetch(source, layer, dest)
                return LayerFetch(2, warnings=("rows",))

            def styles(self, source: str, layer: LayerRef, collection_dir: Path) -> list[str]:
                return ["style"]

        report = run_layer_extraction(
            WarningSource(_refs(["a"])), "https://h.example", tmp_path, _options()
        )

        assert report.layers[0].warnings == ["rows", "style"]

    @pytest.mark.parametrize("same_run", [True, False])
    def test_an_empty_layer_does_not_hide_its_namesake(
        self, tmp_path: Path, same_run: bool
    ) -> None:
        """Two services of one root can both have a layer with the same name and id."""
        first = LayerRef(0, "Places", path="a/places")
        second = LayerRef(0, "Places", path="b/places")

        class OnlySecondHasRows(_FakeSource):
            def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
                if layer.path == first.path:
                    raise EmptyLayerError("No features")
                if self.empty:
                    raise ConnectionError("busy")
                return super().fetch(source, layer, dest)

        run_layer_extraction(
            OnlySecondHasRows([first, second] if same_run else [first], empty={"busy"}),
            "https://h.example",
            tmp_path,
            _options(retries=1),
        )
        again = OnlySecondHasRows([first, second] if same_run else [second])

        report = run_layer_extraction(again, "https://h.example", tmp_path, _options(resume=True))

        assert again.fetched == ["Places"]
        assert report.layers[-1].status == "success"

    @pytest.mark.parametrize("shared_name", [True, False])
    def test_an_empty_layer_without_a_report_path_is_fetched_again(
        self, tmp_path: Path, shared_name: bool
    ) -> None:
        name = "Places" if shared_name else "Roads"
        layers = [LayerRef(0, "Places", path="a/places"), LayerRef(0, name, path="b/places")]
        run_layer_extraction(
            _FakeSource(layers, empty={"Places", name}), "https://h.example", tmp_path, _options()
        )
        path = tmp_path / ".portolan" / "extraction-report.json"
        report = json.loads(path.read_text())
        for layer in report["layers"]:
            del layer["output_path"]
        path.write_text(json.dumps(report))
        again = _FakeSource(layers)

        run_layer_extraction(again, "https://h.example", tmp_path, _options(resume=True))

        assert again.fetched == [layer.name for layer in layers]


class TestExitCode:
    def _run(self, source: _FakeSource, tmp_path: Path, *args: str) -> Any:
        command = extractor_from(source).cli_command()
        return CliRunner().invoke(
            command, ["https://h.example/wfs", str(tmp_path / "out"), "--raw", "--auto", *args]
        )

    def test_named_empty_layer_exits_non_zero(self, tmp_path: Path) -> None:
        source = _FakeSource(_refs(_WFS_NAMES), empty={"cadastru_data:UAT1"})

        result = self._run(source, tmp_path, "--layers", "UAT1")

        assert result.exit_code == 1

    def test_zero_selected_layers_exits_non_zero_with_the_cause(self, tmp_path: Path) -> None:
        result = self._run(_FakeSource(_refs(_WFS_NAMES)), tmp_path, "--layers", "roads")

        assert result.exit_code == 1
        assert "matches the layer filters" in result.output


_NOTE = "A retry cannot fix this failure."


@pytest.mark.parametrize(
    ("status", "fetches", "error"),
    [
        (401, 1, f"401 Client Error The server answered HTTP 401. {_NOTE}"),
        (403, 1, f"403 Client Error The server answered HTTP 403. {_NOTE}"),
        (404, 1, f"404 Client Error The server answered HTTP 404. {_NOTE}"),
        (503, 3, "503 Client Error"),
    ],
)
def test_layer_fetch_retries_only_a_transient_status(
    tmp_path: Path, status: int, fetches: int, error: str
) -> None:
    import requests

    response = requests.Response()
    response.status_code = status

    class _RefusedSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            self.fetched.append(layer.name)
            raise requests.HTTPError(f"{status} Client Error", response=response)

    layer_source = _RefusedSource(_refs(["roads"]))
    report = run_layer_extraction(
        layer_source, "https://h.example/wfs", tmp_path, _options(retries=3)
    )

    assert layer_source.fetched == ["roads"] * fetches
    assert [(r.status, r.attempts, r.error) for r in report.layers] == [("failed", fetches, error)]


@pytest.mark.integration
def test_credentials_never_reach_the_catalog(fixtures_dir: Path, tmp_path: Path) -> None:
    import geoparquet_io as gpio

    from portolan_cli.metadata_extraction import ExtractedMetadata

    points = fixtures_dir / "vector" / "valid" / "points.geojson"
    url = "https://h.example/geoserver/wfs?SERVICE=WFS&apikey=SECRET"

    class _KeyedSource(_FakeSource):
        def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
            return Discovery(
                source_url=source,
                layers=self.layers,
                catalog_seed=ExtractedMetadata(source_type="fake", source_url=source),
            )

        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            table = gpio.convert(str(points))
            table.write(str(dest))
            return int(table.num_rows)

        def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata | None:
            return LayerMetadata(title="Points", source_url=f"{source}&typename={layer.name}")

        def source_link(self, source: str, layer: LayerRef) -> SourceLink | None:
            return SourceLink(href=f"{source}&typename={layer.name}", title="Source")

    out = tmp_path / "out"
    run_layer_extraction(
        _KeyedSource(_refs(["ws:points"])), url, out, _options(raw=False, license="CC0-1.0")
    )

    leaks = [
        path.relative_to(out).as_posix()
        for path in sorted(out.rglob("*"))
        if path.is_file() and b"SECRET" in path.read_bytes()
    ]
    assert leaks == []
    collection = json.loads((out / "ws_points" / "collection.json").read_text(encoding="utf-8"))
    vias = [link["href"] for link in collection["links"] if link["rel"] == "via"]
    assert vias == ["https://h.example/geoserver/wfs?SERVICE=WFS&typename=ws%3Apoints"]


def test_a_failed_layer_error_keeps_no_credential(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    url = "https://h.example/geoserver/wfs?authkey=SECRET"
    clean = "Server returned an error page:\n<p>Blocked: https://h.example/geoserver/wfs?n=1</p>"

    class _BlockedSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            raise RuntimeError(f"Server returned an error page:\n<p>Blocked: {source}&n=1</p>")

    events: list[ExtractionProgress] = []
    with caplog.at_level(logging.DEBUG, logger="portolan_cli.extract"):
        run_layer_extraction(
            _BlockedSource(_refs(["roads"])),
            url,
            tmp_path,
            _options(retries=2),
            on_progress=events.append,
        )

    report = json.loads((tmp_path / ".portolan" / "extraction-report.json").read_text())
    assert [(layer["status"], layer["error"]) for layer in report["layers"]] == [("failed", clean)]
    assert [(e.status, e.error) for e in events if e.status == "failed"] == [("failed", clean)]
    assert f"Retry 1 for layer roads: {clean}" in caplog.messages
    assert [message for message in caplog.messages if "SECRET" in message] == []


@pytest.mark.integration
def test_extracted_catalog_has_a_producer_and_a_thumbnail(
    fixtures_dir: Path, tmp_path: Path
) -> None:
    import geoparquet_io as gpio

    from portolan_cli.metadata_extraction import ExtractedMetadata

    points = fixtures_dir / "vector" / "valid" / "points.geojson"

    class _AttributedSource(_FakeSource):
        def discover(self, source: str, options: LayerSourceOptions) -> Discovery:
            seed = ExtractedMetadata(
                source_type="fake", source_url=source, attribution="City of Philadelphia"
            )
            return Discovery(source_url=source, layers=self.layers, catalog_seed=seed)

        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            table = gpio.convert(str(points))
            table.write(str(dest))
            return int(table.num_rows)

    out = tmp_path / "out"
    run_layer_extraction(
        _AttributedSource(_refs(["points"])),
        "https://h.example/FeatureServer",
        out,
        _options(raw=False, license="CC0-1.0", catalog_id="phl-points"),
    )

    assert json.loads((out / "catalog.json").read_text(encoding="utf-8"))["id"] == "phl-points"
    collection = json.loads((out / "points" / "collection.json").read_text(encoding="utf-8"))
    assert collection["providers"] == [{"name": "City of Philadelphia", "roles": ["producer"]}]
    thumbnails = [key for key, a in collection["assets"].items() if "thumbnail" in a["roles"]]
    assert thumbnails == ["thumbnail"]


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("existing", [None, "outer", "outer/inner"])
def test_refuses_nested_layer_collections_before_fetching(
    tmp_path: Path, dry_run: bool, existing: str | None
) -> None:
    output = tmp_path / "out"
    layers = [LayerRef(0, "outer", path="outer"), LayerRef(1, "inner", path="outer/inner")]
    if existing is not None:
        collection = output / existing / "collection.json"
        collection.parent.mkdir(parents=True)
        collection.write_text("{}", encoding="utf-8")
        layers = [layer for layer in layers if layer.path != existing]
    source = _FakeSource(layers)
    with pytest.raises(ValueError, match=r"outer/inner.*outer.*subdirectory"):
        run_layer_extraction(
            source,
            "https://example.com",
            output,
            _options(raw=False, dry_run=dry_run, license="CC-BY-4.0"),
        )
    assert source.fetched == []
    assert not (output / ".portolan").exists()


def test_raw_refuses_an_off_tree_layer_directory(tmp_path: Path) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    external = tmp_path / "external"
    output.mkdir()
    external.mkdir()
    target = external / "roads.parquet"
    target.write_bytes(b"operator data")
    (output / "roads").symlink_to(external, target_is_directory=True)
    source = _FakeSource(_refs(["roads"]))
    with pytest.raises(InputValidationError, match="outside"):
        run_layer_extraction(source, "https://example.com", output, _options())
    assert source.fetched == []
    assert target.read_bytes() == b"operator data"
    assert not (output / ".portolan").exists()


@pytest.mark.parametrize("state_path", [".portolan", ".portolan/staging"])
def test_raw_refuses_off_tree_extraction_state(tmp_path: Path, state_path: str) -> None:
    from portolan_cli.input_hardening import InputValidationError

    out = tmp_path / "out"
    external = tmp_path / "external"
    external.mkdir()
    state = out / state_path
    state.parent.mkdir(parents=True)
    state.symlink_to(external, target_is_directory=True)
    source = _FakeSource(_refs(["roads"]))
    with pytest.raises(InputValidationError, match="outside"):
        run_layer_extraction(source, "src", out, _options())
    assert source.fetched == []
    assert list(external.iterdir()) == []


@pytest.mark.parametrize("points_back_inside", [False, True])
def test_style_promotion_cannot_follow_an_off_tree_directory(
    tmp_path: Path, points_back_inside: bool
) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    external = tmp_path / "external"
    (output / "roads").mkdir(parents=True)
    external.mkdir()
    (output / "roads/styles").symlink_to(external, target_is_directory=True)
    inside = output / "original.json"
    if points_back_inside:
        inside.write_bytes(b"operator data")
        (external / "default.json").symlink_to(inside)
    with pytest.raises(InputValidationError, match="outside"):
        run_layer_extraction(_StyledSource(_refs(["roads"])), "src", output, _options())
    if points_back_inside:
        assert (external / "default.json").is_symlink()
        assert inside.read_bytes() == b"operator data"
    else:
        assert list(external.iterdir()) == []
    assert not (output / "roads/roads.parquet").exists()
    assert not (output / ".portolan/staging").exists()


@pytest.mark.parametrize("state_alias", ["outside", "inside", "metadata"])
def test_catalog_refuses_aliased_collection_state(tmp_path: Path, state_alias: str) -> None:
    from portolan_cli.input_hardening import InputValidationError

    class MetadataSource(_FakeSource):
        def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata:
            return LayerMetadata(title="Roads")

    output = tmp_path / "out"
    collection = output / "roads"
    collection.mkdir(parents=True)
    target = tmp_path / "external" if state_alias == "outside" else collection / "other"
    target.mkdir()
    state = collection / ".portolan"
    if state_alias == "metadata":
        state.mkdir()
        (state / "metadata.yaml").symlink_to(target / "metadata.yaml")
    else:
        state.symlink_to(target, target_is_directory=True)
    source = MetadataSource(_refs(["roads"]))
    with pytest.raises(InputValidationError, match=r"outside|alias"):
        run_layer_extraction(source, "src", output, _options(raw=False, license="CC-BY-4.0"))
    assert source.fetched == []
    assert list(target.iterdir()) == []


@pytest.mark.parametrize("raw", [False, True])
def test_refuses_duplicate_resolved_layer_destinations(tmp_path: Path, raw: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    (output / "north/roads").mkdir(parents=True)
    (output / "south").symlink_to(output / "north", target_is_directory=True)
    target = output / "north/roads/roads.parquet"
    target.write_bytes(b"operator data")
    source = _FakeSource(
        [LayerRef(0, "north", path="north/roads"), LayerRef(1, "south", path="south/roads")]
    )
    with pytest.raises(InputValidationError, match="aliases"):
        run_layer_extraction(source, "src", output, _options(raw=raw, license="CC-BY-4.0"))
    assert source.fetched == []
    assert target.read_bytes() == b"operator data"
    assert not (output / ".portolan").exists()


@pytest.mark.parametrize("raw", [False, True])
def test_distinct_data_paths_cannot_share_a_write_directory(tmp_path: Path, raw: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    (output / "roads").mkdir(parents=True)
    (output / "rail").symlink_to(output / "roads", target_is_directory=True)
    source = _FakeSource(_refs(["roads", "rail"]))
    options = _options(raw=raw, license="CC-BY-4.0")
    with pytest.raises(InputValidationError, match="aliases"):
        run_layer_extraction(source, "src", output, options)
    assert source.fetched == []


def test_raw_refuses_data_alias_into_collection_state(tmp_path: Path) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    state = output / "other/.portolan"
    state.mkdir(parents=True)
    (output / "roads").symlink_to(state, target_is_directory=True)
    source = _FakeSource(_refs(["roads"]))
    with pytest.raises(InputValidationError, match="reserved"):
        run_layer_extraction(source, "src", output, _options())
    assert source.fetched == []
    assert list(state.iterdir()) == []


def test_style_promotion_refuses_alias_to_planned_data(tmp_path: Path) -> None:
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    styles = output / "roads/styles"
    styles.mkdir(parents=True)
    (output / "water").mkdir()
    target = output / "water/water.parquet"
    target.write_bytes(b"operator data")
    (styles / "default.json").symlink_to(target)
    source = _StyledSource(_refs(["roads", "water"]))
    with pytest.raises(InputValidationError, match="aliases"):
        run_layer_extraction(source, "src", output, _options())
    assert source.fetched == ["roads"]
    assert target.read_bytes() == b"operator data"
    assert (styles / "default.json").is_symlink()
    assert not (output / "roads/roads.parquet").exists()
    assert not (output / ".portolan/staging").exists()


def test_catalog_allows_owned_collection_state(tmp_path: Path) -> None:
    class MetadataSource(_FakeSource):
        def layer_metadata(self, source: str, layer: LayerRef) -> LayerMetadata:
            return LayerMetadata(title="Roads")

    output = tmp_path / "out"
    state = output / "roads/.portolan"
    state.mkdir(parents=True)
    source = MetadataSource(_refs(["roads"]))
    report = run_layer_extraction(source, "src", output, _options(raw=False, license="CC-BY-4.0"))
    assert [layer.status for layer in report.layers] == ["success"]
    assert (state / "metadata.yaml").is_file()


@pytest.mark.parametrize("source_name", ["FeatureServer", "MapServer", "wfs", "carto"])
def test_builtin_source_refuses_before_fetch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source_name: str
) -> None:
    from portolan_cli.extract.arcgis import orchestrator as arcgis
    from portolan_cli.extract.carto import orchestrator as carto
    from portolan_cli.extract.wfs import orchestrator as wfs

    output = tmp_path / "outer"
    collection = output / "collection.json"
    output.mkdir()
    collection.write_text("{}")
    url = f"https://example.com/{source_name}"
    fake = _FakeSource([LayerRef(0, "inner", path="inner")])
    source_type: type[wfs.WFSLayerSource | carto.CartoLayerSource | arcgis.ArcGISLayerSource]
    if source_name == "wfs":
        source_type = wfs.WFSLayerSource
        operation = partial(
            wfs.extract_wfs_catalog, url, output, options=wfs.ExtractionOptions(license="CC-BY-4.0")
        )
    elif source_name == "carto":
        source_type = carto.CartoLayerSource
        operation = partial(
            carto.extract_carto_catalog,
            url,
            output,
            options=carto.ExtractionOptions(license="CC-BY-4.0"),
        )
    else:
        source_type = arcgis.ArcGISLayerSource
        operation = partial(
            arcgis.extract_arcgis_catalog,
            url,
            output,
            options=arcgis.ExtractionOptions(license="CC-BY-4.0"),
        )
    monkeypatch.setattr(source_type, "discover", fake.discover)
    monkeypatch.setattr(source_type, "fetch", fake.fetch)
    with pytest.raises(ValueError, match="outside"):
        operation()
    assert fake.fetched == []
    assert list(tmp_path.rglob("*.json")) == [collection]
    assert not (output / ".portolan").exists()


@pytest.mark.parametrize("reverse", [False, True])
def test_raw_refuses_planned_file_as_directory(tmp_path: Path, reverse: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError

    layers = [
        LayerRef(0, "roads", path="roads"),
        LayerRef(1, "sub", path="roads/roads.parquet/sub"),
    ]
    source = _FakeSource(layers[::-1] if reverse else layers)
    with pytest.raises(InputValidationError, match="directory"):
        run_layer_extraction(source, "src", tmp_path, _options())
    assert source.fetched == []
    assert not list(tmp_path.iterdir())


def test_resume_preserves_retained_layer_style(tmp_path: Path) -> None:
    from portolan_cli.input_hardening import InputValidationError

    run_layer_extraction(
        _StyledSource(_refs(["water", "roads"])), "src", tmp_path, _options(layer_filter=["water"])
    )
    retained = tmp_path / "water/styles/default.json"
    retained.write_bytes(b"operator style")
    (tmp_path / "roads").mkdir()
    (tmp_path / "roads/styles").symlink_to(retained.parent, target_is_directory=True)
    source = _StyledSource(_refs(["water", "roads"]))
    with pytest.raises(InputValidationError, match="alias"):
        run_layer_extraction(source, "src", tmp_path, _options(resume=True))
    assert source.fetched == ["roads"]
    assert retained.read_bytes() == b"operator style"
    assert not (tmp_path / "roads/roads.parquet").exists()


@pytest.mark.parametrize("inner_fails", [False, True])
def test_run_staging_cleanup_keeps_other_active_run(tmp_path: Path, inner_fails: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError

    if inner_fails:
        (tmp_path / "rail").mkdir()
        (tmp_path / "rail/styles").symlink_to(tmp_path.parent, target_is_directory=True)

    class OverlappingSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
            fetched = super().fetch(source, layer, dest)
            inner = _StyledSource(_refs(["rail"]))
            if inner_fails:
                with pytest.raises(InputValidationError, match="outside"):
                    run_layer_extraction(inner, "inner", tmp_path, _options())
            else:
                report = run_layer_extraction(inner, "inner", tmp_path, _options())
                assert report.summary.succeeded == 1
            return fetched

    result = run_layer_extraction(
        OverlappingSource(_refs(["roads"])), "outer", tmp_path, _options()
    )
    assert result.summary.succeeded == 1
    assert pq.read_table(tmp_path / "roads/roads.parquet").num_rows == 2
    assert not (tmp_path / ".portolan/staging").exists()


def test_missing_staged_data_cannot_report_success(tmp_path: Path) -> None:
    class MissingSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            return 2

    report = run_layer_extraction(
        MissingSource(_refs(["roads"])), "src", tmp_path, _options(retries=1)
    )
    assert report.layers[0].status == "failed"
    assert not (tmp_path / "roads/roads.parquet").exists()
    assert not (tmp_path / ".portolan/staging").exists()


def test_output_root_alias_and_unrelated_readonly_file_are_allowed(tmp_path: Path) -> None:
    output = tmp_path / "actual"
    (output / "roads").mkdir(parents=True)
    alias = tmp_path / "alias"
    alias.symlink_to(output, target_is_directory=True)
    operator = tmp_path / "readme.txt"
    operator.write_bytes(b"operator data")
    (output / "roads/notes.txt").symlink_to(operator)

    class CanonicalSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int | LayerFetch:
            assert dest.is_relative_to(output)
            return super().fetch(source, layer, dest)

    report = run_layer_extraction(CanonicalSource(_refs(["roads"])), "src", alias, _options())
    assert report.summary.succeeded == 1
    assert pq.read_table(output / "roads/roads.parquet").num_rows == 2
    assert operator.read_bytes() == b"operator data"


@pytest.mark.parametrize("hardlink", [False, True])
def test_staged_data_cannot_introduce_a_linked_destination(tmp_path: Path, hardlink: bool) -> None:
    from portolan_cli.input_hardening import InputValidationError

    operator = tmp_path / "operator.parquet"
    operator.write_bytes(b"operator data")

    class LinkedSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            if hardlink:
                dest.hardlink_to(operator)
            else:
                dest.symlink_to(operator)
            return 2

    output = tmp_path / "out"
    with pytest.raises(InputValidationError, match=r"outside|hard link"):
        run_layer_extraction(LinkedSource(_refs(["roads"])), "src", output, _options())
    assert operator.read_bytes() == b"operator data"
    assert not (output / "roads/roads.parquet").exists()
    assert not (output / ".portolan/staging").exists()


@pytest.mark.parametrize("second_writes", [False, True])
def test_retry_cannot_promote_an_earlier_attempt(tmp_path: Path, second_writes: bool) -> None:
    class PartialSource(_FakeSource):
        def fetch(self, source: str, layer: LayerRef, dest: Path) -> int:
            self.fetched.append(layer.name)
            if len(self.fetched) == 1:
                dest.write_bytes(b"partial output")
                (dest.parent / "partial.txt").write_bytes(b"partial sidecar")
                raise RuntimeError("interrupted")
            if second_writes:
                pq.write_table(pa.table({"value": [3, 4]}), dest)
            return 2

    source = PartialSource(_refs(["roads"]))
    report = run_layer_extraction(source, "src", tmp_path, _options(retries=2))
    assert source.fetched == ["roads", "roads"]
    if second_writes:
        assert report.layers[0].status == "success"
        assert pq.read_table(tmp_path / "roads/roads.parquet").to_pydict() == {"value": [3, 4]}
        assert not (tmp_path / "roads/partial.txt").exists()
    else:
        assert report.layers[0].status == "failed"
        assert not (tmp_path / "roads").exists()
    assert not (tmp_path / ".portolan/staging").exists()


@pytest.mark.parametrize("destination", ["thumbnail", "readme", "agents", "hive"])
def test_catalog_refuses_unsafe_generated_paths_before_fetch(
    tmp_path: Path, destination: str, valid_points_parquet: Path
) -> None:
    from portolan_cli.catalog import init_catalog
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    init_catalog(output, license_id="CC0-1.0")
    external = tmp_path / "operator"
    layer = LayerRef(0, "roads", path="roads")
    if destination == "thumbnail":
        path = output / "roads/roads.thumb.jpg"
    elif destination == "hive":
        layer = LayerRef(0, "roads", path="col/year=2024")
        path = output / "col/year=2024/year=2024.json"
        external.write_bytes(b"{}")
    else:
        directory = output / "water"
        directory.mkdir()
        (directory / "collection.json").write_text('{"type":"Collection","links":[]}')
        path = directory / ("README.md" if destination == "readme" else "AGENTS.md")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(external)
    source = _SpatialSource([layer], valid_points_parquet)
    with pytest.raises(InputValidationError, match=r"outside|partition|Collection ID"):
        run_layer_extraction(source, "src", output, _options(raw=False, license="CC0-1.0"))
    assert source.fetched == []
    if destination == "hive":
        assert external.read_bytes() == b"{}"
    else:
        assert not external.exists()


@pytest.mark.integration
@pytest.mark.parametrize("kind", ["linked", "foreign"])
def test_catalog_validates_the_thumbnail_source_selected_after_add(
    tmp_path: Path, valid_points_parquet: Path, kind: str
) -> None:
    import shutil

    from portolan_cli.add import add_files
    from portolan_cli.catalog import init_catalog
    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    init_catalog(output, license_id="CC0-1.0")
    existing = output / "roads/aaa.parquet"
    existing.parent.mkdir()
    shutil.copyfile(valid_points_parquet, existing)
    added, _, failures = add_files(paths=[existing], catalog_root=output)
    assert len(added) == 1
    assert failures == []
    if kind == "linked":
        external = tmp_path / "operator.jpg"
        existing.with_name("aaa.thumb.jpg").symlink_to(external)
        original = None
    else:
        sibling = output / "water/water.parquet"
        sibling.parent.mkdir()
        shutil.copyfile(valid_points_parquet, sibling)
        added, _, failures = add_files(paths=[sibling], catalog_root=output)
        assert len(added) == 1
        assert not failures
        external = sibling.with_name("water.thumb.jpg")
        original = b"operator thumbnail"
        external.write_bytes(original)
        collection = existing.parent / "collection.json"
        document = json.loads(collection.read_text())
        foreign = dict(document["assets"]["aaa"], href="../water/water.parquet")
        document["assets"] = {"a-foreign": foreign, **document["assets"]}
        collection.write_text(json.dumps(document))
    source = _SpatialSource(_refs(["roads"]), valid_points_parquet)
    with pytest.raises(InputValidationError, match="outside"):
        run_layer_extraction(source, "src", output, _options(raw=False, license="CC0-1.0"))
    assert source.fetched == ["roads"]
    if original is None:
        assert not external.exists()
    else:
        assert external.read_bytes() == original


@pytest.mark.skipif(sys.platform != "win32", reason="Windows directory junctions require Windows")
def test_windows_junction_is_not_an_extraction_directory(tmp_path: Path) -> None:
    import subprocess

    from portolan_cli.input_hardening import InputValidationError

    output = tmp_path / "out"
    external = tmp_path / "external"
    output.mkdir()
    external.mkdir()
    target = external / "roads.parquet"
    target.write_bytes(b"operator data")
    subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(output / "roads"), str(external)],
        check=True,
        capture_output=True,
    )
    source = _FakeSource(_refs(["roads"]))
    with pytest.raises(InputValidationError, match="outside"):
        run_layer_extraction(source, "src", output, _options())
    assert source.fetched == []
    assert target.read_bytes() == b"operator data"
