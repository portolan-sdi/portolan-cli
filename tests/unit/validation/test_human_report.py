"""The findings, ownership labels and counts in the check terminal report."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from rashid_core import Finding
from rashid_core.api import Report, Severity

from portolan_cli.cli import cli
from portolan_cli.validation.report import annotate_survivors, build_check_payload
from portolan_cli.validation.runner import CheckOutcome
from portolan_cli.validation.workflow import CheckWorkflowResult, check_failed

if TYPE_CHECKING:
    from pathlib import Path

    from click.testing import Result

pytestmark = pytest.mark.unit


def _invoke_check(
    path: Path, findings: list[Finding], flags: list[str]
) -> tuple[Result, dict[str, Any]]:
    outcome = CheckOutcome(Report(findings=findings, files_checked=6), None, None, None)
    payload = build_check_payload(outcome, mode="all")
    if "--fix" in flags:
        fix = {"auto_count": payload["counts_by_remediation"]["auto"]}
        if "--dry-run" not in flags:
            annotate_survivors(fix, outcome, pre_findings=findings)
        payload["fix"] = fix
    result = CheckWorkflowResult(
        outcome, payload, check_failed(payload, strict="--strict" in flags)
    )
    with patch("portolan_cli.validation.workflow.run_check_workflow", return_value=result):
        invocation = CliRunner().invoke(cli, ["check", str(path), *flags], catch_exceptions=False)
    assert invocation.exit_code == int(result.failed or not payload["passed"])
    return invocation, payload


def _run_check(path: Path, findings: list[Finding], flags: list[str]) -> tuple[str, dict[str, Any]]:
    invocation, payload = _invoke_check(path, findings, flags)
    return invocation.output, payload


def _matching_lines(output: str, prefix: str) -> list[str]:
    return [line.strip() for line in output.splitlines() if line.strip().startswith(prefix)]


def _reporter_findings() -> list[Finding]:
    return [
        Finding(
            "PTL-AST-010",
            Severity.WARNING,
            f"asset {index} has no description",
            "land-cover/collection.json",
            fix_hint=f"add a description for asset {index}",
        )
        for index in range(19)
    ] + [
        Finding("PTL-DAT-006", Severity.INFO, "Ordering could not be evaluated", "collection.json"),
        Finding(
            "PTL-PRO-002",
            Severity.INFO,
            "The upstream may publish STAC",
            "collection.json",
            fix_hint="add a canonical link when applicable",
        ),
    ]


@pytest.mark.parametrize("flags", [[], ["--fix", "--dry-run"], ["--strict"]])
def test_default_summary_counts_displayed_actions(tmp_path: Path, flags: list[str]) -> None:
    output, _ = _run_check(tmp_path, _reporter_findings(), flags)
    assert "Warnings (19):" in output
    assert len(_matching_lines(output, "Fix:")) == 19
    assert len(_matching_lines(output, "Requires:")) == 19
    assert _matching_lines(output, "19 need a decision") == [
        "19 need a decision (see Requires: lines)"
    ]
    assert "2 informational findings (use --verbose to see them)" in output
    assert "PTL-DAT-006" not in output
    assert "PTL-PRO-002" not in output


@pytest.mark.parametrize("flags", [["--verbose"], ["--fix", "--dry-run", "--verbose"]])
def test_verbose_displays_info_as_suggestions(tmp_path: Path, flags: list[str]) -> None:
    output, _ = _run_check(tmp_path, _reporter_findings(), flags)
    assert "Suggestions (2):" in output
    assert "19 need a decision (see Requires: lines)" in output
    assert len(_matching_lines(output, "Requires:")) == 19
    assert "Ordering could not be evaluated" in output
    assert "Suggestion: add a canonical link when applicable" in output
    assert "Rewrite the GeoParquet" not in output
    assert "use --verbose" not in output


@pytest.mark.parametrize("flags", [["--fix"], ["--fix", "--verbose"]])
def test_post_fix_action_required_excludes_info_and_keeps_details(
    tmp_path: Path, flags: list[str]
) -> None:
    output, _ = _run_check(tmp_path, _reporter_findings(), flags)
    actions = output.split("Action required (19):", 1)[1]
    assert actions.count("PTL-AST-010 land-cover/collection.json") == 19
    assert output.count("PTL-AST-010 land-cover/collection.json") == 19
    assert "asset 0 has no description" in actions
    assert "Fix: add a description for asset 0" in actions
    assert "PTL-DAT-006" not in actions
    assert "PTL-PRO-002" not in actions
    assert "Rewrite the GeoParquet" not in output
    if "--verbose" in flags:
        assert "Suggestions (2):" in output
    else:
        assert "2 informational findings (use --verbose to see them)" in output


def test_json_retains_all_findings_and_counts(tmp_path: Path) -> None:
    default, _ = _run_check(tmp_path, _reporter_findings(), ["--json"])
    verbose, _ = _run_check(tmp_path, _reporter_findings(), ["--json", "--verbose"])
    data = json.loads(default)["data"]
    assert data == json.loads(verbose)["data"]
    assert data["counts_by_remediation"] == {"auto": 0, "instruct": 21, "external": 0}
    assert data["info_count"] == 2
    assert len(data["findings"]) == 21


def test_partition_requirement_is_finding_specific(tmp_path: Path) -> None:
    finding = Finding(
        "PTL-PRT-001",
        Severity.WARNING,
        "Glob is missing",
        "collection.json",
        json_pointer="/partition:glob",
        fix_hint="Set the glob",
    )
    output, payload = _run_check(tmp_path, [finding], [])
    requirement = payload["findings"][0]["requirement"]
    assert "PORTOLAN_REMOTE" in requirement
    assert _matching_lines(output, "Requires:") == [f"Requires: {requirement}"]
    assert "1 needs a decision (see Requires: lines)" in output
    assert "fixable by" not in output


def test_unknown_rule_always_has_manual_guidance(tmp_path: Path) -> None:
    output, _ = _run_check(
        tmp_path, [Finding("PTL-XXX-999", Severity.WARNING, "New rule", "collection.json")], []
    )
    assert _matching_lines(output, "Requires:") == [
        "Requires: Review the finding and decide how to resolve it."
    ]
    assert "1 needs a decision (see Requires: lines)" in output


def test_unknown_rule_with_hint_uses_it_as_the_requirement(tmp_path: Path) -> None:
    output, _ = _run_check(
        tmp_path,
        [
            Finding(
                "PTL-XXX-999", Severity.WARNING, "New rule", "collection.json", fix_hint="Review it"
            )
        ],
        [],
    )
    assert _matching_lines(output, "Requires:") == ["Requires: Review it"]


def test_self_reference_has_consistent_checksum_guidance(tmp_path: Path) -> None:
    finding = Finding(
        "PTL-AST-003",
        Severity.ERROR,
        "self-referencing asset 'self' must omit file:checksum",
        "collection.json",
        json_pointer="/assets/self/file:checksum",
        fix_hint="remove file:checksum from the asset that refers to this STAC object",
    )
    output, payload = _run_check(tmp_path, [finding], [])
    requirement = payload["findings"][0]["requirement"]
    assert requirement == "Omit file:size and file:checksum on this self-referencing asset."
    assert _matching_lines(output, "Requires:") == [f"Requires: {requirement}"]
    assert _matching_lines(output, "Fix:") == [f"Fix: {finding.fix_hint}"]
    assert payload["counts_by_remediation"] == {"auto": 0, "instruct": 1, "external": 0}


def test_self_reference_with_bare_checksum_has_no_encoding_advice(tmp_path: Path) -> None:
    pointer = "/assets/self/file:checksum"
    removal = Finding(
        "PTL-AST-003",
        Severity.ERROR,
        "self-referencing asset must omit file:checksum",
        "collection.json",
        json_pointer=pointer,
        fix_hint="remove file:checksum",
    )
    encoding = Finding(
        "PTL-AST-004",
        Severity.ERROR,
        "file:checksum is not a well-formed multihash",
        "collection.json",
        json_pointer=pointer,
        fix_hint="prefix the digest with the multihash code",
    )
    output, payload = _run_check(tmp_path, [removal, encoding], [])
    assert _matching_lines(output, "Fix:") == ["Fix: remove file:checksum"]
    assert "Requires: Omit file:checksum on this self-referencing asset." in output
    assert "Encode file:checksum" not in output
    assert payload["findings"][1]["fix_hint"] == encoding.fix_hint
    assert (
        payload["findings"][1]["requirement"]
        == "Omit file:checksum on this self-referencing asset."
    )
    assert payload["counts_by_remediation"] == {"auto": 0, "instruct": 2, "external": 0}
    from portolan_cli.metadata.fix import FixReport
    from portolan_cli.validation.fixers import auto_fixer_keys
    from portolan_cli.validation.report import build_fix_payload

    assert auto_fixer_keys([removal, encoding]) == []
    fix = build_fix_payload(
        legacy={},
        fixer_report=FixReport(),
        applied=[],
        selected=[],
        skipped={},
        pre_findings=[removal, encoding],
        dry_run=True,
    )
    assert fix["auto_count"] == 0


@pytest.mark.parametrize(
    ("finding", "owner"),
    [
        (
            Finding(
                "PTL-AST-001",
                Severity.ERROR,
                "asset has no href",
                "collection.json",
                json_pointer="/assets/data/href",
                fix_hint="set href to the file's path",
            ),
            "instruct",
        ),
        (
            Finding(
                "PTL-LNK-006",
                Severity.ERROR,
                "invalid asset IRI",
                "collection.json",
                json_pointer="/assets/data/href",
                fix_hint="percent-encode spaces",
            ),
            "instruct",
        ),
        (
            Finding(
                "PTL-LIV-002",
                Severity.WARNING,
                "HEAD size differs",
                "collection.json",
                json_pointer="/assets/data",
                expected=123,
                actual=456,
                fix_hint="regenerate file:size at publish time",
            ),
            "instruct",
        ),
        (
            Finding(
                "PTL-LNK-006",
                Severity.ERROR,
                "invalid license link",
                "collection.json",
                json_pointer="/links/3/href",
                actual="https://example.test/a b",
                fix_hint="percent-encode characters that RFC 3987 does not permit in an IRI reference, such as spaces",
            ),
            "instruct",
        ),
        (
            Finding(
                "PTL-LIV-002",
                Severity.WARNING,
                "HEAD has no Content-Length",
                "collection.json",
                json_pointer="/assets/data",
                fix_hint="return Content-Length",
            ),
            "external",
        ),
    ],
)
def test_finding_specific_ownership(tmp_path: Path, finding: Finding, owner: str) -> None:
    output, payload = _run_check(tmp_path, [finding], [])
    assert payload["findings"][0]["remediation"] == owner
    assert payload["counts_by_remediation"][owner] == 1
    label = "Requires:" if owner == "instruct" else "Host setting:"
    assert len(_matching_lines(output, label)) == 1
    assert not _matching_lines(output, "Auto-fix:")
    if owner == "instruct":
        assert "hosting-server setting" not in output
        assert "1 needs a decision" in output


def test_root_link_requirement_exempts_catalog_roots(tmp_path: Path) -> None:
    finding = Finding(
        "PTL-LNK-001",
        Severity.ERROR,
        "missing required root link",
        "catalog.json",
        json_pointer="/links",
        fix_hint="add a root link",
    )
    output, _ = _run_check(tmp_path, [finding], [])
    assert "roots of alternate-language trees need no parent" in output


def test_missing_asset_href_blocks_dependent_field_repairs(tmp_path: Path) -> None:
    findings = [
        Finding(
            "PTL-AST-001",
            Severity.ERROR,
            f"asset has no {field}",
            "collection.json",
            json_pointer=f"/assets/empty/{field}",
        )
        for field in ("href", "type", "roles")
    ]
    findings.extend(
        Finding(
            "PTL-AST-003",
            Severity.WARNING,
            f"asset has no {field}",
            "collection.json",
            json_pointer=f"/assets/empty/{field}",
        )
        for field in ("file:size", "file:checksum")
    )
    output, payload = _run_check(tmp_path, findings, ["--fix", "--dry-run"])
    assert payload["counts_by_remediation"] == {"auto": 0, "instruct": 5, "external": 0}
    assert len(_matching_lines(output, "Requires:")) == 5
    assert "Would fix automatically (0)" in output
    assert not _matching_lines(output, "Auto-fix:")
    from portolan_cli.validation.fixers import auto_fixer_keys

    assert auto_fixer_keys(findings) == []
    other = Finding(
        "PTL-AST-001",
        Severity.ERROR,
        "asset has no type",
        "other.json",
        json_pointer="/assets/empty/type",
    )
    _, mixed = _run_check(tmp_path, [*findings, other], [])
    assert mixed["counts_by_remediation"] == {"auto": 1, "instruct": 5, "external": 0}


@pytest.mark.parametrize("severity", [Severity.INFO, Severity.WARNING, Severity.ERROR])
def test_live_suggestion_uses_cli_url_flag(tmp_path: Path, severity: Severity) -> None:
    finding = Finding(
        "PTL-LIV-000",
        severity,
        "hosting findings are warnings",
        ".",
        fix_hint="pass --live-base-url with the URL the catalog is published under",
    )
    output, payload = _run_check(tmp_path, [finding], ["--live", "--verbose"])
    assert "pass --url with the URL the catalog is published under" in output
    assert "--live-base-url" not in output
    assert payload["findings"][0]["fix_hint"] == finding.fix_hint


def test_verbose_post_fix_keeps_the_action_and_its_guidance_on_stdout(tmp_path: Path) -> None:
    finding = Finding(
        "PTL-LNK-003",
        Severity.WARNING,
        "Wrong link type",
        "collection.json",
        fix_hint="set the media type",
    )
    invocation, _ = _invoke_check(tmp_path, [finding], ["--fix", "--verbose"])
    assert (
        "PTL-LNK-003 collection.json: Wrong link type [the automatic fix did not resolve this]"
        in invocation.stdout
    )
    assert "Fix: set the media type" in invocation.stdout
    assert "Auto-fix:" in invocation.stdout
    assert "PTL-LNK-003" not in invocation.stderr


@pytest.mark.parametrize("flags", [[], ["--fix"], ["--fix", "--dry-run"], ["--verbose"]])
def test_info_only_report_has_no_action_required(tmp_path: Path, flags: list[str]) -> None:
    output, _ = _run_check(tmp_path, _reporter_findings()[-2:], flags)
    assert "need a decision" not in output
    assert "Action required" not in output
    assert "Requires:" not in output
    assert ("Suggestions (2):" if "--verbose" in flags else "2 informational findings") in output


@settings(max_examples=35, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    cases=st.lists(
        st.tuples(
            st.sampled_from(["PTL-AST-010", "PTL-LNK-003", "PTL-LIV-001", "PTL-XXX-999"]),
            st.sampled_from(list(Severity)),
            st.sampled_from([None, "Specific fix hint"]),
        ),
        max_size=12,
    ),
    verbose=st.booleans(),
)
def test_displayed_action_counts_match_ownership_labels(
    tmp_path: Path, cases: list[tuple[str, Severity, str | None]], verbose: bool
) -> None:
    findings = [
        Finding(rule, severity, f"finding {i}", f"file-{i}.json", fix_hint=hint)
        for i, (rule, severity, hint) in enumerate(cases)
    ]
    output, _ = _run_check(tmp_path, findings, ["--verbose"] if verbose else [])
    actions = [(rule, severity) for rule, severity, _ in cases if severity is not Severity.INFO]
    manual = sum(rule in {"PTL-AST-010", "PTL-XXX-999"} for rule, _ in actions)
    auto = sum(rule == "PTL-LNK-003" for rule, _ in actions)
    external = sum(rule == "PTL-LIV-001" for rule, _ in actions)
    assert len(_matching_lines(output, "Requires:")) == manual
    assert len(_matching_lines(output, "Auto-fix:")) == auto
    assert len(_matching_lines(output, "Host setting:")) == external
    verb = "needs" if manual == 1 else "need"
    assert [
        line.strip() for line in output.splitlines() if "a decision (see Requires:" in line
    ] == ([f"{manual} {verb} a decision (see Requires: lines)"] if manual else [])
    assert [
        line.strip() for line in output.splitlines() if "fixable by `portolan check --fix`" in line
    ] == ([f"{auto} fixable by `portolan check --fix`"] if auto else [])
    label = "is a hosting-server setting" if external == 1 else "are hosting-server settings"
    assert [line.strip() for line in output.splitlines() if "hosting-server setting" in line] == (
        [f"{external} {label}"] if external else []
    )
    for i, (rule, severity, _) in enumerate(cases):
        assert (f"{rule} file-{i}.json: finding {i}" in output) == (
            verbose or severity is not Severity.INFO
        )
