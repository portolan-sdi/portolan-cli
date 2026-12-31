"""Exercise working-tree fault injections without gate_selftest's HEAD archive."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest

from scripts import gate_selftest as selftest
from tests.perf.gates import COUNTER_OWNER
from tests.source_roots import SOURCE_ROOTS

if TYPE_CHECKING:
    from collections.abc import Sequence

pytestmark = pytest.mark.integration
REPO = Path(__file__).resolve().parents[2]
REOPEN_FAULTS = [f.name for f in selftest.FAULTS if f.name.endswith("reopen")]


def test_a_reopen_fault_targets_portolan_core() -> None:
    assert "core-yaml-reopen" in REOPEN_FAULTS


@pytest.mark.parametrize("name", REOPEN_FAULTS)
def test_reopen_injections_compile_and_fail_the_open_gate(tmp_path: Path, name: str) -> None:
    # The open gate reads both source folders.
    roots = [tmp_path / root.relative_to(REPO) for root in SOURCE_ROOTS]
    for root in SOURCE_ROOTS:
        shutil.copytree(root, tmp_path / root.relative_to(REPO))
    from tests.perf.test_open_sites import uncounted_sites

    assert uncounted_sites(*roots) == []
    fault = selftest.FAULTS_BY_NAME[name]
    fault.apply(tmp_path, True)
    for path in (p for root in roots for p in root.rglob("*.py")):
        compile(path.read_bytes(), str(path), "exec")
    expected = {
        "thumbnail-parquet-reopen": (
            "portolan_cli/viz/thumbnail.py:_read_geoparquet_for_thumbnail: "
            "parquet.opens opened 2, counted 1"
        ),
        "cog-defaults-reopen": (
            "portolan_cli/conversion_config.py:derive_cog_defaults: "
            "raster.opens opened 2, counted 1"
        ),
        "cog-write-reopen": "portolan_cli/convert.py:write_cog: raster.opens opened 2, counted 1",
        "core-yaml-reopen": (
            "portolan_core/config.py:safe_load: config.yaml_parses opened 2, counted 1"
        ),
    }
    assert uncounted_sites(*roots) == [expected[name]]


def _copy_working_tree(repo: Path, dest: Path) -> Path:
    """Copy the files that git would commit, so an edit takes part before its commit."""
    listed = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=repo,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
    ).stdout
    for name in filter(None, listed.split("\0")):
        if (repo / name).is_file():
            (dest / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(repo / name, dest / name)
    return dest


@pytest.mark.parametrize(
    ("name", "counter"),
    [("versions-read-per-file", "versions_json.reads"), ("full-path-resolution", "path.resolves")],
)
def test_the_scale_gate_catches_the_fault_of_a_second_add(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, counter: str
) -> None:
    """The fault must sit on the path that ``add`` takes for a recorded item."""
    outputs: list[str] = []
    run = selftest.run

    def recorded_run(root: Path, command: Sequence[str]) -> subprocess.CompletedProcess[str]:
        proc = run(root, [*command, "-vv"])
        outputs.append(proc.stdout)
        return proc

    monkeypatch.setattr(selftest, "copy_head", _copy_working_tree)
    monkeypatch.setattr(selftest, "run", recorded_run)
    result = selftest.run_fault(selftest.FAULTS_BY_NAME[name], REPO, tmp_path)

    assert (result.status, result.detail) == ("CAUGHT", "")
    clean, faulty = outputs
    assert "1 passed" in clean
    changed = {name for name in COUNTER_OWNER if f"'{name}': {{" in faulty}
    assert changed == {counter}


@pytest.mark.parametrize("faulty", [True, False], ids=["fault", "control"])
def test_uncompilable_patch_is_broken_before_running_gates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, faulty: bool
) -> None:
    def copy(_repo: Path, dest: Path) -> Path:
        dest.mkdir()
        (dest / "valid.py").write_text("pass\n")
        return dest

    def apply(root: Path, enabled: bool) -> None:
        if enabled == faulty:
            # Include a patched test: compilation must cover more than the library.
            (root / "test_bad.py").write_text("def broken(:\n")

    run = Mock(
        side_effect=[
            subprocess.CompletedProcess([], 0, "clean", ""),
            subprocess.CompletedProcess([], 1, "failed", ""),
        ]
    )
    monkeypatch.setattr(selftest, "copy_head", copy)
    monkeypatch.setattr(selftest, "run", run)
    result = selftest.run_fault(
        selftest.Fault("bad-syntax", apply, (selftest.Gate(("gate",)),)), REPO, tmp_path
    )
    assert result.status == "BROKEN"
    assert "test_bad.py" in result.detail
    run.assert_not_called()


def test_only_patched_python_is_compiled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An existing invalid fixture is not evidence that the fault is broken."""

    def copy(_repo: Path, dest: Path) -> Path:
        dest.mkdir()
        (dest / "invalid_fixture.py").write_text("def broken(:\n")
        return dest

    def apply(root: Path, _enabled: bool) -> None:
        (root / "valid.py").write_text("pass\n")

    run = Mock(
        side_effect=[
            subprocess.CompletedProcess([], 0, "clean", ""),
            subprocess.CompletedProcess([], 1, "fault caught", ""),
        ]
    )
    monkeypatch.setattr(selftest, "copy_head", copy)
    monkeypatch.setattr(selftest, "run", run)
    result = selftest.run_fault(
        selftest.Fault("valid", apply, (selftest.Gate(("gate",)),)), REPO, tmp_path
    )
    assert result.status == "CAUGHT"
    assert run.call_count == 2
