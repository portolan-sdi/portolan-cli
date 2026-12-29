"""Tests for shared extract progress plumbing."""

from __future__ import annotations

import pytest

from portolan_cli.extract.common.progress import (
    ExtractionProgress,
    emit_progress,
)

pytestmark = pytest.mark.unit


def test_progress_defaults_error_to_none() -> None:
    progress = ExtractionProgress(
        layer_index=0,
        total_layers=1,
        layer_name="layer",
        status="starting",
    )

    assert progress.error is None


def test_emit_progress_invokes_callback_with_event() -> None:
    events: list[ExtractionProgress] = []

    emit_progress(events.append, 2, 5, "roads", "extracting")

    assert len(events) == 1
    assert events[0] == ExtractionProgress(
        layer_index=2,
        total_layers=5,
        layer_name="roads",
        status="extracting",
        error=None,
    )


def test_emit_progress_forwards_error_message() -> None:
    events: list[ExtractionProgress] = []

    emit_progress(events.append, 0, 1, "parcels", "failed", error="boom")

    assert events[0].status == "failed"
    assert events[0].error == "boom"


def test_emit_progress_is_noop_without_callback() -> None:
    # Must not raise when no callback is registered.
    emit_progress(None, 0, 1, "parcels", "starting")


def test_skipped_progress_shows_the_reason_when_given(capsys: pytest.CaptureFixture[str]) -> None:
    from portolan_cli.extract.common.cli_helpers import make_extract_progress_callback

    callback = make_extract_progress_callback()
    callback(ExtractionProgress(0, 2, "punten", "skipped", error="skipped: no Query capability"))
    callback(ExtractionProgress(1, 2, "lijnen", "skipped"))

    captured = capsys.readouterr()
    out = captured.out + captured.err
    assert "skipped: no Query capability" in out
    assert "Skipped (already extracted)" in out


def _lines(
    capsys: pytest.CaptureFixture[str], events: list[ExtractionProgress], *, verbose: bool = False
) -> str:
    from portolan_cli.extract.common.cli_helpers import make_extract_progress_callback

    callback = make_extract_progress_callback(verbose=verbose)
    for event in events:
        callback(event)
    return capsys.readouterr().out


_FLAKY = [
    ExtractionProgress(1, 5, "roads", "starting"),
    ExtractionProgress(
        1, 5, "roads", "retry", error="timed out\n<html>", attempt=1, max_attempts=3
    ),
    ExtractionProgress(1, 5, "roads", "success", attempt=2, feature_count=1204),
]


def test_verbose_shows_retries_and_the_feature_count(capsys: pytest.CaptureFixture[str]) -> None:
    text = _lines(capsys, _FLAKY, verbose=True)

    assert "↻ Retry 1/3: timed out\n" in text
    assert "✓ Success (1,204 features, 1 retry)" in text
    assert "html" not in text


def test_verbose_names_the_layer_of_a_parallel_run(capsys: pytest.CaptureFixture[str]) -> None:
    text = _lines(capsys, _FLAKY[1:], verbose=True)

    assert "↻ roads: Retry 1/3" in text
    assert "✓ roads: Success (1,204 features, 1 retry)" in text


def test_the_default_output_shows_no_retry(capsys: pytest.CaptureFixture[str]) -> None:
    text = _lines(capsys, _FLAKY)

    assert "Retry" not in text
    assert text.endswith("  ✓ Success\n")
