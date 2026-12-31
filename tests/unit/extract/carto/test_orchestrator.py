"""Unit tests for the Carto extraction orchestrator."""

from __future__ import annotations

import json
import tempfile
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.extract.carto import orchestrator
from portolan_cli.extract.carto.discovery import (
    CartoDiscoveryError,
    CartoDiscoveryResult,
    CartoTableInfo,
)
from portolan_cli.extract.carto.orchestrator import (
    CartoLayerSource,
    ExtractionOptions,
    extract_carto_catalog,
)
from portolan_cli.extract.common.report import LayerResult, save_report, source_options_digest
from tests.support.extract import make_report

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = [pytest.mark.unit]


def _result(tables: list[CartoTableInfo]) -> CartoDiscoveryResult:
    return CartoDiscoveryResult(
        service_url="https://phl.carto.com/api/v2/sql", tables=tables, account_name="phl"
    )


def _no_count(*_: Any, **__: Any) -> dict[str, Any]:
    raise CartoDiscoveryError("no count")


def _patch_discovery(
    monkeypatch: pytest.MonkeyPatch,
    tables: list[CartoTableInfo],
    count: Callable[..., dict[str, Any]] = _no_count,
) -> None:
    """Patch enumeration (names), geometry resolution (per-name lookup), and the row count."""
    monkeypatch.setattr(orchestrator, "carto_sql_request", count, raising=False)
    geom_by_name = {t.name: t.has_geometry for t in tables}
    name_only = [CartoTableInfo(t.name, id=t.id) for t in tables]
    monkeypatch.setattr(orchestrator, "discover_carto_tables", lambda *a, **k: _result(name_only))
    monkeypatch.setattr(
        orchestrator, "table_has_geometry", lambda url, name, **k: geom_by_name[name]
    )


def _record_fetches(monkeypatch: pytest.MonkeyPatch, extracted: list[str]) -> None:
    """Replace CartoLayerSource.fetch with a fake that records each table name."""

    def fake_fetch(self: CartoLayerSource, url: str, layer: Any, dest: Path) -> int:
        extracted.append(layer.name)
        return _named_fetch(self, url, layer, dest)

    monkeypatch.setattr(CartoLayerSource, "fetch", fake_fetch)


def test_extracts_non_spatial_tables_as_tabular(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_discovery(
        monkeypatch,
        [
            CartoTableInfo("parcels", id=0, has_geometry=True),
            CartoTableInfo("lookup", id=1, has_geometry=False),
        ],
    )
    calls: dict[str, dict[str, Any]] = {}

    def fake_convert(**kwargs: Any) -> None:
        calls[kwargs["table_name"]] = kwargs
        pq.write_table(pa.table({"a": [1]}), kwargs["output_file"])

    import geoparquet_io.core.carto as gpio_carto

    monkeypatch.setattr(gpio_carto, "convert_carto_to_geoparquet", fake_convert)

    report = extract_carto_catalog(
        "https://phl.carto.com",
        tmp_path,
        options=ExtractionOptions(raw=True, bbox=(0.0, 0.0, 1.0, 1.0)),
    )

    # Both tables extracted; geometry flag (and bbox handling) threaded per table.
    assert calls["parcels"]["geometry"] is True
    assert calls["parcels"]["bbox"] == (0.0, 0.0, 1.0, 1.0)
    assert calls["lookup"]["geometry"] is False
    assert calls["lookup"]["bbox"] is None  # bbox needs geometry; dropped for tabular
    by_name = {layer.name: layer.status for layer in report.layers}
    assert by_name["parcels"] == "success"
    assert by_name["lookup"] == "success"
    assert report.summary.succeeded == 2
    assert report.summary.skipped == 0


def test_threads_options_into_gpio(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _patch_discovery(monkeypatch, [CartoTableInfo("parcels", id=0, has_geometry=True)])
    captured: dict[str, Any] = {}

    def fake_convert(**kwargs: Any) -> None:
        captured.update(kwargs)
        pq.write_table(pa.table({"a": [1]}), kwargs["output_file"])

    import geoparquet_io.core.carto as gpio_carto

    monkeypatch.setattr(gpio_carto, "convert_carto_to_geoparquet", fake_convert)

    extract_carto_catalog(
        "https://phl.carto.com",
        tmp_path,
        options=ExtractionOptions(
            raw=True, where="updated_at > '2026-01-01'", limit=5, api_key="secret"
        ),
    )

    assert captured["table_name"] == "parcels"
    assert captured["where"] == "updated_at > '2026-01-01'"
    assert captured["limit"] == 5
    assert captured["api_key"] == "secret"
    assert captured["url"] == "https://phl.carto.com/api/v2/sql"
    assert captured["geometry"] is True  # spatial table → GeoParquet path


def test_dry_run_marks_pending_without_extracting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_discovery(monkeypatch, [CartoTableInfo("parcels", id=0, has_geometry=True)])

    def fail_fetch(*a: Any, **k: Any) -> int:
        raise AssertionError("extraction must not run during dry-run")

    monkeypatch.setattr(CartoLayerSource, "fetch", fail_fetch)

    report = extract_carto_catalog(
        "https://phl.carto.com", tmp_path, options=ExtractionOptions(dry_run=True)
    )
    assert [layer.status for layer in report.layers] == ["pending"]
    assert not (tmp_path / "catalog.json").exists()


def test_fallback_to_explicit_tables_on_discovery_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def boom(*a: Any, **k: Any) -> CartoDiscoveryResult:
        raise CartoDiscoveryError("CDB_UserTables unavailable")

    monkeypatch.setattr(orchestrator, "discover_carto_tables", boom)
    monkeypatch.setattr(
        orchestrator,
        "tables_from_names",
        lambda url, names, **k: _result([CartoTableInfo(names[0], id=0)]),
    )
    monkeypatch.setattr(orchestrator, "table_has_geometry", lambda url, name, **k: True)
    monkeypatch.setattr(CartoLayerSource, "fetch", _named_fetch)

    report = extract_carto_catalog(
        "https://phl.carto.com",
        tmp_path,
        layer_filter=["my_table"],
        options=ExtractionOptions(raw=True),
    )
    assert report.summary.succeeded == 1
    assert report.layers[0].name == "my_table"


def test_discovery_error_without_explicit_tables_raises(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def boom(*a: Any, **k: Any) -> CartoDiscoveryResult:
        raise CartoDiscoveryError("CDB_UserTables unavailable")

    monkeypatch.setattr(orchestrator, "discover_carto_tables", boom)
    with pytest.raises(CartoDiscoveryError):
        extract_carto_catalog(
            "https://phl.carto.com", tmp_path, options=ExtractionOptions(raw=True)
        )


def test_resume_skips_previously_succeeded_tables(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_discovery(
        monkeypatch,
        [
            CartoTableInfo("todo", id=0, has_geometry=True),
            CartoTableInfo("done", id=1, has_geometry=True),
        ],
    )
    # Seed a prior report marking "done" as already extracted.
    prior = make_report(
        [
            LayerResult(
                id=0,
                name="done",
                status="success",
                features=1,
                size_bytes=1,
                duration_seconds=0.1,
                output_path="done/done.parquet",
                warnings=[],
                error=None,
                attempts=1,
                source_identity=("https://phl.carto.com/api/v2/sql", "done"),
                source_options_sha256=source_options_digest(
                    {
                        "limit": None,
                        "bbox": None,
                        "where": None,
                        "include_cols": None,
                        "exclude_cols": None,
                        "geometry": True,
                    }
                ),
            )
        ],
        "https://phl.carto.com/api/v2/sql",
    )
    save_report(prior, tmp_path / ".portolan" / "extraction-report.json")
    (tmp_path / "done").mkdir()
    pq.write_table(pa.table({"a": [1]}), tmp_path / "done/done.parquet")

    extracted: list[str] = []

    _record_fetches(monkeypatch, extracted)

    report = extract_carto_catalog(
        "https://phl.carto.com", tmp_path, options=ExtractionOptions(resume=True, raw=True)
    )

    assert extracted == ["todo"]  # "done" is not extracted again on resume
    by_name = {layer.name: layer for layer in report.layers}
    # The resumed run keeps the earlier result for "done" (shared driver rule).
    assert by_name["done"] == replace(prior.layers[0], id=1)
    assert by_name["todo"].status == "success"


def test_workers_gt_one_extracts_all_tables(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _patch_discovery(
        monkeypatch,
        [CartoTableInfo(name, id=i, has_geometry=True) for i, name in enumerate("abc")],
    )
    extracted: list[str] = []

    _record_fetches(monkeypatch, extracted)

    report = extract_carto_catalog(
        "https://phl.carto.com", tmp_path, options=ExtractionOptions(workers=3, raw=True)
    )

    assert sorted(extracted) == ["a", "b", "c"]  # parallel path extracts every table
    assert report.summary.succeeded == 3


def test_a_filter_does_not_change_the_path_of_a_colliding_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from portolan_cli.extract.common.source import LayerSourceOptions

    _patch_discovery(
        monkeypatch, [CartoTableInfo("flood risk", id=0), CartoTableInfo("flood_risk", id=1)]
    )

    def path(name: str) -> str | None:
        options = LayerSourceOptions(layer_filter=[name])
        return CartoLayerSource().discover("https://x.carto.com", options).layers[0].path

    assert path("flood risk") != path("flood_risk")


def test_another_table_does_not_change_the_path_of_a_colliding_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from portolan_cli.extract.common.source import LayerSourceOptions

    def paths(*names: str) -> dict[str, str | None]:
        _patch_discovery(monkeypatch, [CartoTableInfo(n, id=i) for i, n in enumerate(names)])
        layers = CartoLayerSource().discover("https://x.carto.com", LayerSourceOptions()).layers
        assert {layer.plain_path for layer in layers} <= {"flood_risk", "a"}
        return {layer.name: layer.path for layer in layers if layer.name != "a"}

    assert paths("a", "flood risk", "flood_risk") == paths("flood risk", "flood_risk")


def _named_fetch(self: CartoLayerSource, source: str, layer: Any, dest: Path) -> int:
    pq.write_table(pa.table({"source_name": [layer.name]}), dest)
    return 1


@pytest.mark.parametrize(
    "changed",
    [
        {"where": "source_url = 'https://example.com/data?token=SECRET'"},
        {"bbox": (1.0, 2.0, 3.0, 4.0)},
        {"limit": 10},
        {"include_cols": "id"},
        {"exclude_cols": "name"},
    ],
)
def test_resume_refetches_with_changed_content_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, changed: dict[str, Any]
) -> None:
    _patch_discovery(monkeypatch, [CartoTableInfo("roads", id=0, has_geometry=True)])
    calls: list[str] = []

    def fetch(self: CartoLayerSource, source: str, layer: Any, dest: Path) -> int:
        calls.append(layer.name)
        return _named_fetch(self, source, layer, dest)

    monkeypatch.setattr(CartoLayerSource, "fetch", fetch)
    url = "https://phl.carto.com"
    first = extract_carto_catalog(url, tmp_path, options=ExtractionOptions(raw=True, **changed))
    assert "SECRET" not in (tmp_path / ".portolan/extraction-report.json").read_text()
    extract_carto_catalog(
        url, tmp_path, options=ExtractionOptions(raw=True, resume=True, **changed)
    )
    assert calls == ["roads"]
    report = extract_carto_catalog(url, tmp_path, options=ExtractionOptions(raw=True, resume=True))

    assert calls == ["roads", "roads"]
    assert report.layers[0].source_options_sha256 != first.layers[0].source_options_sha256


def test_resume_checks_the_identity_of_a_colliding_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    names = ["flood risk", "flood_risk"]
    url = "https://phl.carto.com"

    monkeypatch.setattr(CartoLayerSource, "fetch", _named_fetch)
    _patch_discovery(monkeypatch, [CartoTableInfo(name, id=i) for i, name in enumerate(names)])
    prior = extract_carto_catalog(url, tmp_path, options=ExtractionOptions(raw=True))
    assert prior.layers[0].output_path is not None
    collision = prior.layers[0].output_path.split("/")[0]
    names.append(collision)

    _patch_discovery(monkeypatch, [CartoTableInfo(name, id=i) for i, name in enumerate(names)])
    report = extract_carto_catalog(url, tmp_path, options=ExtractionOptions(raw=True, resume=True))

    assert [r.name for r in report.layers] == names
    for result, name in zip(report.layers, names, strict=True):
        assert result.output_path is not None
        assert pq.read_table(tmp_path / result.output_path)["source_name"].to_pylist() == [name]
    assert [r.to_dict()["source_identity"] for r in report.layers] == [
        [prior.source_url, name] for name in names
    ]


@pytest.mark.integration
@pytest.mark.parametrize("resume", [False, True])
def test_rerun_warns_of_old_hashed_collections(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture, resume: bool
) -> None:
    url = "https://phl.carto.com"
    _patch_discovery(
        monkeypatch, [CartoTableInfo("flood risk", id=0), CartoTableInfo("flood_risk", id=1)]
    )
    monkeypatch.setattr(CartoLayerSource, "fetch", _named_fetch)
    with monkeypatch.context() as legacy:
        legacy.setattr(
            orchestrator, "assign_paths", lambda items: ["flood_risk_8a9106", "flood_risk_c93802"]
        )
        extract_carto_catalog(url, tmp_path, options=ExtractionOptions(license="CC0-1.0"))

    extract_carto_catalog(
        url, tmp_path, options=ExtractionOptions(license="CC0-1.0", resume=resume)
    )

    catalog = json.loads((tmp_path / "catalog.json").read_text())
    children = {link["href"] for link in catalog["links"] if link["rel"] == "child"}
    for path in ("flood_risk_8a9106", "flood_risk_c93802"):
        assert any(str(tmp_path / path) in message for message in caplog.messages)
        assert (tmp_path / path / "collection.json").is_file()
        assert f"./{path}/collection.json" in children


_count = st.none() | st.integers(0, 60)


@given(before=_count, after=_count, sent=st.integers(1, 60), limit=st.none() | st.integers(1, 60))
@example(before=100, after=100, sent=40, limit=None)
@example(before=100, after=100, sent=40, limit=40)
@example(before=40, after=0, sent=40, limit=None)
def test_a_table_is_kept_only_when_it_has_the_counted_rows(
    before: int | None, after: int | None, sent: int, limit: int | None
) -> None:
    import geoparquet_io.core.carto as gpio_carto

    answers = iter([before, after])

    def count(*_: Any, **__: Any) -> dict[str, Any]:
        answer = next(answers)
        return _no_count() if answer is None else {"rows": [{"count": answer}]}

    def convert(**kwargs: Any) -> None:
        pq.write_table(pa.table({"a": range(sent)}), kwargs["output_file"])

    with pytest.MonkeyPatch.context() as patch, tempfile.TemporaryDirectory() as folder:
        _patch_discovery(patch, [CartoTableInfo("parcels", id=0, has_geometry=True)], count=count)
        patch.setattr(gpio_carto, "convert_carto_to_geoparquet", convert)
        report = extract_carto_catalog(
            "https://phl.carto.com",
            Path(folder),
            options=ExtractionOptions(raw=True, retries=1, limit=limit),
        )

    layer = report.layers[0]
    counts = [answer for answer in (before, after) if answer is not None]
    known = {min(answer, limit or answer) for answer in counts}
    assert (layer.status == "success") == (len(known) < 2 and max(known, default=0) <= sent)
    check = layer.completeness or {}
    assert (check.get("outcome") == "verified") == (known == {sent})
    assert check.get("next_row") is None


@pytest.mark.parametrize("answer", [None, {}, {"rows": []}, {"rows": [{"count": None}]}])
def test_a_failed_count_warns_and_obeys_the_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answer: dict[str, Any] | None
) -> None:
    import geoparquet_io.core.carto as gpio_carto

    timeouts = []

    def count(*_: Any, **kwargs: Any) -> dict[str, Any]:
        timeouts.append(kwargs["timeout"])
        return _no_count() if answer is None else answer

    def convert(**kwargs: Any) -> None:
        pq.write_table(pa.table({"a": [1]}), kwargs["output_file"])

    _patch_discovery(monkeypatch, [CartoTableInfo("parcels", id=0)], count=count)
    monkeypatch.setattr(gpio_carto, "convert_carto_to_geoparquet", convert)
    report = extract_carto_catalog(
        "https://phl.carto.com", tmp_path, options=ExtractionOptions(raw=True, timeout=1.5)
    )

    layer = report.layers[0]
    assert layer.status == "success"
    assert (layer.completeness or {})["outcome"] == "unverified"
    assert sum("The row count failed" in warning for warning in layer.warnings) == 2
    assert timeouts == [1.5, 1.5]
