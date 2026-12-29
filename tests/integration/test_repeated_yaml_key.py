"""A repeated key in a YAML file of the catalog gives an error, not a traceback."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pathlib import Path

    from tests.catalog_invariants import RunCli

pytestmark = pytest.mark.integration

COMMANDS = [
    ["list"],
    ["info"],
    ["status"],
    ["scan", "."],
    ["check"],
    ["check", "--fix"],
    ["add", "."],
    ["push", "s3://bucket/cat", "--dry-run"],
    ["pull", "s3://bucket/cat", "--dry-run"],
    ["sync", "s3://bucket/cat", "-c", "imagery", "--dry-run"],
    ["readme"],
    ["stac-geoparquet"],
    ["config", "list"],
    ["config", "set", "statistics.enabled", "true"],
    ["version", "current", "imagery"],
]
# These need no setting, so they work.
NEED_NO_CONFIG = {"info", "readme", "stac-geoparquet"}


@pytest.mark.parametrize("command", COMMANDS, ids=" ".join)
@pytest.mark.parametrize("as_json", [False, True], ids=["text", "json"])
def test_command_names_the_repeated_key(
    fault_catalog: Path, run_cli: RunCli, command: list[str], as_json: bool
) -> None:
    config = fault_catalog / ".portolan" / "config.yaml"
    clean = config.read_text(encoding="utf-8")
    config.write_text(clean + "\nlabel: one\nlabel: two\n", encoding="utf-8")

    output = ["--format", "json"] if as_json else []
    # `run_cli` lets an exception through, so a traceback fails here.
    result = run_cli(*output, *command, cwd=fault_catalog, expect=None)

    config.write_text(clean, encoding="utf-8")
    assert result.exit_code == (0 if command[0] in NEED_NO_CONFIG else 1), result.output
    if result.exit_code:
        assert "duplicate key 'label'" in result.output
    if as_json and result.exit_code:
        envelope = json.loads(result.stdout)
        assert envelope["success"] is False
        assert "duplicate key 'label'" in envelope["errors"][0]["message"]


def test_json_flag_of_the_command_gives_the_envelope(fault_catalog: Path, run_cli: RunCli) -> None:
    config = fault_catalog / ".portolan" / "config.yaml"
    clean = config.read_text(encoding="utf-8")
    config.write_text(clean + "\nlabel: one\nlabel: two\n", encoding="utf-8")
    result = run_cli("check", "--json", cwd=fault_catalog, expect=1)
    config.write_text(clean, encoding="utf-8")
    assert json.loads(result.stdout)["errors"][0]["type"] == "ConfigParseError"


def test_repeated_key_in_metadata_yaml(fault_catalog: Path, run_cli: RunCli) -> None:
    metadata = fault_catalog / "imagery" / ".portolan" / "metadata.yaml"
    metadata.parent.mkdir(exist_ok=True)
    clean = metadata.read_text(encoding="utf-8") if metadata.exists() else None
    metadata.write_text("title: one\ntitle: two\n", encoding="utf-8")
    result = run_cli("readme", cwd=fault_catalog, expect=None)
    if clean is None:
        metadata.unlink()
    else:
        metadata.write_text(clean, encoding="utf-8")
    assert "duplicate key 'title'" in result.output
