"""Build the machine-readable payload `portolan check --json` emits."""

from __future__ import annotations

from dataclasses import dataclass
from importlib.metadata import version
from typing import TYPE_CHECKING, Any

from rashid_core.api import Severity

from portolan_cli.validation.remediation import (
    Bucket,
    Remediation,
    paired_checksum_keys,
    remediations_of,
)
from portolan_core.constants import PORTOLAN_SPEC_VERSION

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from portolan_cli.metadata.fix import FixReport
    from portolan_cli.validation.runner import CheckOutcome

VALIDATOR_NAME = "rashid"


def _enrich(finding: Any, remediation: Remediation) -> dict[str, Any]:
    payload: dict[str, Any] = finding.to_dict()
    payload["remediation"] = remediation.bucket.value
    payload["auto_fixable"] = remediation.bucket is Bucket.AUTO
    payload["requirement"] = remediation.requirement
    return payload


def count_by_remediation(findings: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Count the effective remediation buckets for the supplied findings."""
    counts = dict.fromkeys((bucket.value for bucket in Bucket), 0)
    for finding in findings:
        counts[finding["remediation"]] += 1
    return counts


def _has_redundant_checksum_hint(
    finding: dict[str, Any], omissions: set[tuple[str | None, str | None]]
) -> bool:
    return (
        finding["rule_id"] == "PTL-AST-004"
        and (finding["path"], finding.get("json_pointer")) in omissions
    )


@dataclass(frozen=True)
class CheckFindingView:
    """Findings that need action and informational suggestions for terminal output."""

    actionable: list[dict[str, Any]]
    suggestions: list[dict[str, Any]]

    @classmethod
    def from_findings(cls, findings: list[dict[str, Any]]) -> CheckFindingView:
        actionable: list[dict[str, Any]] = []
        suggestions: list[dict[str, Any]] = []
        omissions = paired_checksum_keys(
            (f["rule_id"], f["path"], f.get("json_pointer")) for f in findings
        )
        for finding in findings:
            target = suggestions if finding["severity"] == Severity.INFO.value else actionable
            target.append(
                {**finding, "fix_hint": None}
                if _has_redundant_checksum_hint(finding, omissions)
                else finding
            )
        return cls(actionable, suggestions)


def build_check_payload(
    outcome: CheckOutcome, *, mode: str, fix_failed: bool = False
) -> dict[str, Any]:
    """Render ``outcome`` as the JSON payload."""
    payload: dict[str, Any] = {
        "mode": mode,
        "spec_version": PORTOLAN_SPEC_VERSION,
        "validator": {"name": VALIDATOR_NAME, "version": version(VALIDATOR_NAME)},
        "passed": not fix_failed,
    }

    report = outcome.report
    if report is not None:
        findings = [
            _enrich(finding, remediation)
            for finding, remediation in remediations_of(report.findings)
        ]

        payload.update(
            passed=report.passed and not fix_failed,
            files_checked=report.files_checked,
            error_count=len(report.errors),
            warning_count=len(report.warnings),
            info_count=len(report.infos),
            findings=findings,
            counts_by_remediation=count_by_remediation(findings),
        )

    if outcome.format_report is not None:
        payload["format"] = outcome.format_report.to_dict()

    if outcome.legacy_note is not None:
        payload["legacy_note"] = outcome.legacy_note
    if outcome.workflow_notice is not None:
        payload["workflow"] = {
            "unregistered": outcome.workflow_notice.unregistered,
            "missing": outcome.workflow_notice.missing,
            "no_metadata": outcome.workflow_notice.no_metadata,
            "unmatched_patterns": outcome.workflow_notice.unmatched_patterns,
            "duplicate_items": outcome.workflow_notice.duplicate_items,
            "message": outcome.workflow_notice.message,
        }
    if outcome.live_hint is not None:
        payload["live_hint"] = {
            "base_url": outcome.live_hint.base_url,
            "message": outcome.live_hint.message,
        }

    return payload


def build_fix_payload(
    *,
    legacy: dict[str, Any],
    fixer_report: FixReport,
    applied: list[str],
    selected: list[str],
    skipped: dict[str, list[str]],
    pre_findings: Iterable[Any],
    dry_run: bool,
) -> dict[str, Any]:
    """Build the ``fix`` section from the repair pass, before the re-check."""
    payload = dict(legacy)
    payload["fixers"] = fixer_report.to_dict()
    payload["applied"] = applied
    payload["selected"] = selected
    payload["skipped"] = skipped
    payload["auto_count"] = sum(
        remediation.bucket is Bucket.AUTO for _, remediation in remediations_of(pre_findings)
    )
    payload["dry_run"] = dry_run
    return payload


FindingKey = tuple[str, str | None, str | None, int]


def finding_occurrences(
    findings: Iterable[dict[str, Any]],
) -> Iterator[tuple[dict[str, Any], FindingKey | None]]:
    """Pair each AUTO finding with its occurrence key, and other findings with None."""
    seen: dict[tuple[str, str | None, str | None], int] = {}
    for finding in findings:
        if finding["remediation"] != Bucket.AUTO.value:
            yield finding, None
            continue
        group = (finding["rule_id"], finding["path"], finding.get("json_pointer"))
        index = seen.get(group, 0)
        seen[group] = index + 1
        yield finding, (*group, index)


def _auto_occurrences(findings: Iterable[Any]) -> list[FindingKey]:
    """AUTO findings as ``(rule_id, path, json_pointer, occurrence index)`` keys."""
    return [
        key
        for _, key in finding_occurrences(
            _enrich(f, remediation) for f, remediation in remediations_of(findings)
        )
        if key is not None
    ]


def annotate_survivors(
    fix_payload: dict[str, Any], outcome: CheckOutcome, *, pre_findings: Iterable[Any]
) -> None:
    """Record which AUTO findings outlived the fixers, and how many did not."""
    findings = outcome.report.findings if outcome.report is not None else []
    post = _auto_occurrences(findings)
    fix_payload["survivors"] = [
        {"rule_id": rule_id, "path": path, "json_pointer": pointer, "index": index}
        for rule_id, path, pointer, index in post
    ]
    before = set(_auto_occurrences(pre_findings))
    repaired = fix_payload.get("auto_count", 0) - sum(1 for key in post if key in before)
    fix_payload["fixed_count"] = max(repaired, 0)
