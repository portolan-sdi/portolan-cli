"""Pin the static analysis gates and their ratchets.

A ratchet only shrinks: delete a clean module from the config and here in one commit.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = REPO_ROOT / "pyproject.toml"
PREK = REPO_ROOT / "prek.toml"
JSCPD_CONFIG = REPO_ROOT / ".jscpd.json"
JSCPD_BASELINE = REPO_ROOT / ".jscpd-baseline.json"
VULTURE_WHITELIST = REPO_ROOT / "vulture_whitelist.py"

pytestmark = pytest.mark.unit

BANNED_API = {
    "portolan_cli.output": (
        "Library code logs through logging.getLogger. Only the CLI layer prints. See #1005."
    ),
    "obstore.put": (
        "Call the put_object helper in portolan_cli.sync.upload. "
        "It sets Content-Type and the part size. See #807 and #908."
    ),
    "obstore.put_async": (
        "Call the put_object_async helper in portolan_cli.sync.upload. See #807 and #908."
    ),
}

# The CLI layer prints by design. api.py re-exports output for plugins.
# sync/upload.py is the object-store transport.
PERMANENT_TID251 = frozenset(
    {
        "portolan_cli/cli.py",
        "portolan_cli/cli_types.py",
        "portolan_cli/emit.py",
        "portolan_cli/add_progress.py",
        "portolan_cli/scan/progress.py",
        "portolan_cli/plugins/commands.py",
        "portolan_cli/backends/iceberg/cli.py",
        "portolan_cli/extract/*/cli.py",
        "portolan_cli/extract/common/cli_helpers.py",
        "portolan_cli/extract/common/layer_cli.py",
        "portolan_cli/api.py",
        "portolan_cli/sync/upload.py",
        # The writer sink puts catalog files with its own Content-Type.
        "packages/portolan-core/src/portolan_core/writer.py",
    }
)
NOT_CLI_LAYER = frozenset(
    {
        "portolan_cli/api.py",
        "portolan_cli/sync/upload.py",
        "packages/portolan-core/src/portolan_core/writer.py",
    }
)

# Delete only. Each module here still imports portolan_cli.output or calls obstore.put.
RATCHET_TID251: frozenset[str] = frozenset()

# Ruff lifts TID251 per file. import-linter sees each output import of a module
# that ruff exempts for obstore.put.
OUTPUT_RATCHET_ONLY_IN_IMPORT_LINTER: frozenset[str] = frozenset()

OBJECT_STORE_IMPORTERS = frozenset(
    {
        "portolan_core.writer",
        "portolan_cli.sync.upload",
        "portolan_cli.sync.download",
        "portolan_cli.sync.push",
        "portolan_cli.sync.pull",
    }
)

# Delete only. Lower these numbers when a name or a clone goes away.
VULTURE_WHITELIST_NAMES = 91
JSCPD_BASELINE_FINGERPRINTS = 462


def _pyproject() -> dict[str, Any]:
    with PYPROJECT.open("rb") as handle:
        config: dict[str, Any] = tomllib.load(handle)
    return config


def _ruff_lint() -> dict[str, Any]:
    lint: dict[str, Any] = _pyproject()["tool"]["ruff"]["lint"]
    return lint


def _tid251_ignored_paths() -> set[str]:
    ignores: dict[str, list[str]] = _ruff_lint()["per-file-ignores"]
    return {
        path
        for path, codes in ignores.items()
        # portolan-core sits under packages/ and is held to the same bans.
        if path.startswith(("portolan_cli/", "packages/")) and "TID251" in codes
    }


def _contract(contract_id: str) -> dict[str, Any]:
    contracts: list[dict[str, Any]] = _pyproject()["tool"]["importlinter"]["contracts"]
    matches = [contract for contract in contracts if contract.get("id") == contract_id]
    assert len(matches) == 1, f"expected one import-linter contract {contract_id!r}"
    return matches[0]


def _ignored_importers(contract: dict[str, Any], target: str) -> set[str]:
    importers = set()
    for line in contract.get("ignore_imports", []):
        importer, _, imported = (part.strip() for part in line.partition("->"))
        assert imported == target, f"{line!r} does not ignore an edge to {target}"
        importers.add(importer)
    return importers


def _module_to_path(module: str) -> str:
    return module.replace(".", "/") + ".py"


def _path_to_module(path: str) -> str:
    return path.removesuffix(".py").replace("/", ".")


def _expand(patterns: frozenset[str] | set[str]) -> set[str]:
    expanded: set[str] = set()
    for pattern in patterns:
        hits = sorted(path.relative_to(REPO_ROOT).as_posix() for path in REPO_ROOT.glob(pattern))
        assert hits, f"{pattern} matches no file"
        expanded.update(hits)
    return expanded


def test_tid251_is_selected_and_bans_the_three_names() -> None:
    lint = _ruff_lint()
    assert "TID251" in lint["select"]
    banned = lint["flake8-tidy-imports"]["banned-api"]
    assert {name: entry["msg"] for name, entry in banned.items()} == BANNED_API


def test_tid251_ratchet_only_shrinks() -> None:
    """Delete only: the TID251 exemptions are the permanent set plus the ratchet."""
    ignores: dict[str, list[str]] = _ruff_lint()["per-file-ignores"]
    assert _tid251_ignored_paths() == PERMANENT_TID251 | RATCHET_TID251
    for path in PERMANENT_TID251 | RATCHET_TID251:
        assert ignores[path] == ["TID251"], path
    assert _expand(RATCHET_TID251) == set(RATCHET_TID251)


def test_permanent_tid251_allowlist_is_the_cli_layer() -> None:
    """The permanent exemptions, less api.py and sync/upload.py, are layer-cli."""
    protected = _contract("layer-cli")["protected_modules"]
    cli_layer = _expand({_module_to_path(module) for module in protected})
    permanent = _tid251_ignored_paths() - RATCHET_TID251 - NOT_CLI_LAYER
    assert _expand(permanent) == cli_layer


def test_import_linter_ratchet_matches_tid251_ratchet() -> None:
    """Delete only: both layers of the output ban carry the same ratchet."""
    contract = _contract("output-is-cli-only")
    assert contract["type"] == "forbidden"
    assert contract["source_modules"] == ["portolan_cli", "portolan_cli.**"]
    assert contract["forbidden_modules"] == ["portolan_cli.output"]
    importers = _ignored_importers(contract, "portolan_cli.output")
    permanent = {_path_to_module(path) for path in PERMANENT_TID251 - NOT_CLI_LAYER}
    permanent.add("portolan_cli.api")
    ratchet = importers - permanent
    assert ratchet == {_path_to_module(path) for path in RATCHET_TID251} | (
        OUTPUT_RATCHET_ONLY_IN_IMPORT_LINTER
    )


def test_object_store_contract_admits_only_the_sync_transport() -> None:
    contract = _contract("object-store-is-sync-transport-only")
    assert contract["type"] == "forbidden"
    assert contract["source_modules"] == [
        "portolan_cli",
        "portolan_cli.**",
        "portolan_core",
        "portolan_core.**",
    ]
    assert contract["forbidden_modules"] == ["obstore"]
    assert _ignored_importers(contract, "obstore") == OBJECT_STORE_IMPORTERS


def _whitelist_names() -> list[str]:
    tree = ast.parse(VULTURE_WHITELIST.read_text(encoding="utf-8"))
    names: list[str] = []
    for node in tree.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Name):
            names.append(node.value.id)
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Attribute):
            names.append(f"_.{node.value.attr}")
        elif isinstance(node, ast.Assign):
            names.extend(target.id for target in node.targets if isinstance(target, ast.Name))
    return names


def test_vulture_whitelist_is_pinned() -> None:
    """Delete only: lower the pinned count when a name leaves the whitelist."""
    names = _whitelist_names()
    duplicates = sorted({name for name in names if names.count(name) > 1})
    assert duplicates == []
    assert len(names) == VULTURE_WHITELIST_NAMES


def test_vulture_whitelist_entries_are_still_unused() -> None:
    """Every whitelisted name must be in the findings of vulture run without the whitelist."""
    vulture = _pyproject()["tool"]["vulture"]
    paths = [path for path in vulture["paths"] if path != "vulture_whitelist.py"]
    run = subprocess.run(  # fixed argument list
        [
            sys.executable,
            "-m",
            "vulture",
            *paths,
            "--min-confidence",
            str(vulture["min_confidence"]),
            "--exclude",
            ",".join(vulture["exclude"]),
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    reported = set(re.findall(r"unused \w+ '([^']+)'", run.stdout))
    assert run.returncode == 3, run.stderr
    stale = sorted(name for name in _whitelist_names() if name.removeprefix("_.") not in reported)
    assert stale == []


def test_vulture_min_confidence_is_60() -> None:
    vulture = _pyproject()["tool"]["vulture"]
    assert vulture["min_confidence"] == 60
    assert "vulture_whitelist.py" in vulture["paths"]


def test_prek_vulture_hook_has_no_args() -> None:
    """The hook reads ``[tool.vulture]``, so CI and a local run use one config."""
    blocks = PREK.read_text(encoding="utf-8").split("[[repos]]")
    vulture = [block for block in blocks if "jendrikseipp/vulture" in block]
    assert len(vulture) == 1
    repo = tomllib.loads(vulture[0])
    assert (repo["rev"], repo["hooks"]) == ("v2.16", [{"id": "vulture"}])


def test_prek_mypy_hook_has_no_args() -> None:
    """The hook passes no paths, so ``files`` in ``[tool.mypy]`` is the one scope."""
    prek = PREK.read_text(encoding="utf-8")
    (hook,) = re.findall(r'\{\s*id = "mypy",.*?\}', prek, flags=re.DOTALL)
    assert 'entry = "uv run mypy",' in hook
    assert "args" not in hook
    files = _pyproject()["tool"]["mypy"]["files"]
    assert files == ["portolan_cli", "packages/portolan-core/src", "scripts", "tests"]


def test_prek_check_comments_hook_covers_the_code_and_config() -> None:
    """The hook checks each changed file, and ruff leaves docstring coverage to it."""
    prek = PREK.read_text(encoding="utf-8")
    (hook,) = re.findall(r'\{\s*id = "check-comments",.*?\n  \}', prek, flags=re.DOTALL)
    assert 'entry = "uv run python scripts/check_comments.py",' in hook
    assert 'language = "system",' in hook
    assert "pass_filenames = true," in hook
    files, exclude = re.findall(r"glob = \[([^\]]*)\]", hook)
    assert re.findall(r'"([^"]+)"', exclude) == [".github/workflows/reusable-*.yml"]
    globs = set(re.findall(r'"([^"]+)"', files))
    assert globs == {
        "portolan_cli/**/*.py",
        "packages/**/*.py",
        "scripts/**/*.py",
        "tests/**/*.py",
        "examples/**/*.py",
        "vulture_whitelist.py",
        "pyproject.toml",
        "prek.toml",
        ".github/workflows/*.yml",
    }
    assert "D1" in _ruff_lint()["ignore"]


def test_jscpd_baseline_only_shrinks() -> None:
    """Delete only: lower the pinned count after a real deduplication."""
    config = json.loads(JSCPD_CONFIG.read_text(encoding="utf-8"))
    assert config["minTokens"] == 50
    assert config["failOnEmpty"] is True
    baseline = json.loads(JSCPD_BASELINE.read_text(encoding="utf-8"))
    assert len(baseline["fingerprints"]) == JSCPD_BASELINE_FINGERPRINTS


def test_mypy_reports_unreachable_code_everywhere() -> None:
    """No override turns warn_unreachable off."""

    mypy = _pyproject()["tool"]["mypy"]
    assert mypy["warn_unreachable"] is True
    assert [block for block in mypy["overrides"] if "warn_unreachable" in block] == []
