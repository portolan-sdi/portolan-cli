"""Properties of the push result shape and of the catalog-wide push totals."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from portolan_cli.sync.push import (
    PushResult,
    UploadMetrics,
    VerifyReport,
    _push_all_process_result,
)

pytestmark = pytest.mark.unit

COUNT = st.integers(min_value=0, max_value=1000)
MESSAGES = st.lists(st.text(min_size=1, max_size=5), max_size=2)
VERIFY = st.one_of(st.none(), st.builds(VerifyReport, checked=COUNT, mismatched=COUNT))

push_results = st.builds(
    PushResult,
    success=st.booleans(),
    files_uploaded=COUNT,
    versions_pushed=COUNT,
    conflicts=MESSAGES,
    errors=MESSAGES,
    dry_run=st.booleans(),
    would_push_versions=COUNT,
    would_push_files=COUNT,
    verify=VERIFY,
    landed=st.booleans(),
)


def _verify(result: PushResult) -> set[str]:
    return set() if result.verify is None else {"verify"}


@given(result=push_results)
def test_the_data_of_a_push_holds_only_the_keys_of_its_outcome(result: PushResult) -> None:
    """A failure holds the verify counts. A landed failure adds its counts. A success holds its report."""
    data = result.to_dict()
    if not result.success and not result.landed:
        assert set(data) == _verify(result)
    elif not result.success:
        assert set(data) == {"landed", "files_uploaded", "versions_pushed"} | _verify(result)
        assert (data["landed"], data["files_uploaded"], data["versions_pushed"]) == (
            True,
            result.files_uploaded,
            result.versions_pushed,
        )
    else:
        keys = {"files_uploaded", "versions_pushed", "conflicts", "errors"}
        assert set(data) == keys | _verify(result)
        assert (data["files_uploaded"], data["versions_pushed"]) == (
            result.files_uploaded,
            result.versions_pushed,
        )
    if result.verify is not None:
        assert data["verify"] == {
            "checked": result.verify.checked,
            "mismatched": result.verify.mismatched,
        }


OUTCOMES = st.tuples(
    st.one_of(st.none(), push_results),
    st.one_of(st.none(), st.text(min_size=1, max_size=5), st.builds(RuntimeError, st.text())),
)


@given(outcomes=st.lists(OUTCOMES, max_size=6))
def test_the_catalog_wide_totals_count_successes_and_landed_failures(
    outcomes: list[tuple[PushResult | None, str | Exception | None]],
) -> None:
    """The totals add each success that is not a dry run, and each failure that landed."""
    # The stats that push_all_collections starts from.
    stats: dict[str, Any] = {
        "successful": 0,
        "failed": 0,
        "landed": 0,
        "total_files": 0,
        "total_versions": 0,
        "total_would_push_files": 0,
        "total_would_push_versions": 0,
        "metrics": UploadMetrics(),
        "errors": {},
        "exceptions": {},
        "verify": VerifyReport(),
    }
    for index, (result, error) in enumerate(outcomes):
        _push_all_process_result(f"c{index}", result, error, index + 1, len(outcomes), stats)

    returned = [result for result, error in outcomes if result is not None and not error]
    counted = [r for r in returned if (r.success and not r.dry_run) or (not r.success and r.landed)]
    assert stats["total_files"] == sum(r.files_uploaded for r in counted)
    assert stats["total_versions"] == sum(r.versions_pushed for r in counted)
    assert stats["landed"] == sum(not r.success and r.landed for r in returned)
    assert stats["successful"] + stats["failed"] == len(outcomes)
