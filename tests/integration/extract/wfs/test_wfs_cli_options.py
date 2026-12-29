"""The --sort-by and --verbose options of ``portolan extract wfs``."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from portolan_cli.cli import cli
from portolan_cli.extract.wfs.discovery import LayerInfo
from portolan_cli.extract.wfs.orchestrator import ExtractionOptions, WFSLayer, WFSLayerSource
from tests.support.feature_servers import Answer, FakeWFS, WFSType, moldova_rows

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


def _flaky(failures: int) -> FakeWFS:
    """Return a WFS that answers the first requests for rows with an error."""
    left = [failures]

    def fail(query: dict[str, str]) -> Answer | None:
        rows = query.get("request") == "GetFeature" and query.get("resulttype") != "hits"
        probe = "1" in {query.get("count"), query.get("maxfeatures")}
        if not rows or probe or not left[0]:
            return None
        left[0] -= 1
        return 500, "text/plain", "busy"

    return FakeWFS([WFSType("a:places", moldova_rows(1204))], fail=fail)


def _run(server: FakeWFS, out: Path, *options: str) -> str:
    with server, patch("portolan_cli.extract.common.retry.time.sleep"):
        result = CliRunner().invoke(
            cli, ["extract", "wfs", server.url, str(out), "--raw", "--auto", *options]
        )
    assert result.exit_code == 0, result.output
    return result.output


@pytest.mark.usefixtures("no_extract_side_requests")
@pytest.mark.parametrize("workers", ["1", "2"])
def test_verbose_shows_the_retries_of_a_flaky_layer(tmp_path: Path, workers: str) -> None:
    text = _run(_flaky(2), tmp_path, "--verbose", "--workers", workers)

    assert "↻ Retry 1/3: " in text
    assert "↻ Retry 2/3: " in text
    assert "✓ Success (1,204 features, 2 retries)" in text


@pytest.mark.usefixtures("no_extract_side_requests")
def test_without_verbose_the_retries_stay_quiet(tmp_path: Path) -> None:
    text = _run(_flaky(1), tmp_path)

    assert "Retry" not in text
    assert "1,204" not in text


@pytest.mark.usefixtures("no_extract_side_requests")
def test_json_ignores_verbose(tmp_path: Path) -> None:
    envelope = json.loads(_run(_flaky(1), tmp_path, "--json", "--verbose"))

    assert envelope["success"] is True
    report = json.loads((tmp_path / ".portolan" / "extraction-report.json").read_text())
    assert report["layers"][0]["attempts"] == 2


@pytest.mark.usefixtures("no_extract_side_requests")
@pytest.mark.parametrize(("options", "sent"), [((), "fid"), (("--sort-by", "name"), "name")])
def test_sort_by_orders_every_page_and_is_reported(
    tmp_path: Path, options: tuple[str, ...], sent: str
) -> None:
    server = FakeWFS([WFSType("a:places", moldova_rows(250))])
    _run(server, tmp_path, "--page-size", "100", *options)

    sorted_by = [query["sortby"] for query in server.pages() if "sortby" in query]
    assert len(sorted_by) >= 2
    assert set(sorted_by) == {sent}
    report = json.loads((tmp_path / ".portolan" / "extraction-report.json").read_text())
    assert report["layers"][0]["request"].get("sort_by") == ("name" if options else None)


@pytest.mark.parametrize(("version", "sort_by"), [("1.0.0", None), ("1.1.0", "name")])
def test_wfs_1_0_0_has_no_sort_order(version: str, sort_by: str | None) -> None:
    info = LayerInfo(name="places", typename="a:places", bbox=None)
    source = WFSLayerSource(ExtractionOptions(sort_by="name"))

    assert source._query("https://x.test/wfs", WFSLayer(info, version), None).sort_by == sort_by
