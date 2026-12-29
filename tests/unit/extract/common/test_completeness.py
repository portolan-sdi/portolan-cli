"""Tests for the one completeness rule of paged sources."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from portolan_cli.extract.common.completeness import (
    IncompleteLayerError,
    check_rows,
    repeated_rows,
    shared_id_warnings,
)

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.unit

_counts = st.none() | st.integers(0, 4)


@pytest.mark.parametrize(
    ("before", "after", "returned", "repeated", "outcome"),
    [
        (5, 5, 4, 0, "short"),
        (5, 5, 6, 0, "extra"),
        (5, 6, 6, 0, "changed"),
        (5, 5, 5, 1, "repeated"),
        (None, None, 5, 1, "repeated"),
        (None, 5, 4, 0, "short"),
        (5, None, 4, 0, "short"),
        (5, 0, 4, 0, "short"),
    ],
)
def test_a_mismatch_fails_and_keeps_the_numbers(
    before: int | None, after: int | None, returned: int, repeated: int, outcome: str
) -> None:
    with pytest.raises(IncompleteLayerError) as caught:
        check_rows("roads", before=before, after=after, returned=returned, repeated=repeated)

    assert caught.value.check.to_dict() == {
        "outcome": outcome,
        "matched": after or before,
        "returned": returned,
        "repeated": repeated,
    }


@given(before=_counts, after=_counts, returned=st.integers(0, 4), repeated=st.integers(0, 1))
@example(before=3, after=3, returned=3, repeated=0)
def test_verified_means_that_every_count_agrees(
    before: int | None, after: int | None, returned: int, repeated: int
) -> None:
    agree = {before, after} - {None, 0} == {returned} and not repeated
    unknown = not before and not after and not repeated
    try:
        check = check_rows(
            "roads", before=before, after=after, returned=returned, repeated=repeated
        )
    except IncompleteLayerError:
        assert not agree
        assert not unknown
    else:
        assert (check.outcome == "verified") == agree
        assert (check.outcome == "unverified") == unknown


@pytest.mark.parametrize(
    ("before", "after", "retry_short", "retry"),
    [(5, 6, False, True), (5, 5, False, False), (5, 5, True, True)],
)
def test_only_a_changed_count_or_a_first_short_read_is_worth_a_retry(
    before: int, after: int, retry_short: bool, retry: bool
) -> None:
    with pytest.raises(IncompleteLayerError) as caught:
        check_rows("roads", before=before, after=after, returned=4, retry_short=retry_short)

    assert caught.value.retry is retry


@pytest.mark.parametrize("count", [None, 10])
def test_a_row_after_the_last_one_fails_the_layer(count: int | None) -> None:
    with pytest.raises(IncompleteLayerError, match="it has more rows after the 10 rows"):
        check_rows("roads", before=count, after=count, returned=10, more=True)


def test_a_mismatch_states_both_numbers_and_the_options() -> None:
    with pytest.raises(IncompleteLayerError) as caught:
        check_rows("roads", before=41, after=41, returned=40, options="Pass --limit.")

    assert "counts 41 rows, and the download has 40. Pass --limit." in str(caught.value)


def test_a_limit_caps_the_expected_rows() -> None:
    assert check_rows("roads", before=9, after=8, returned=3, limit=3).outcome == "verified"


def test_equal_rows_without_ids_leave_the_download_unverified() -> None:
    check = check_rows("roads", before=3, after=3, returned=3, repeated=1, proven=False)

    assert check.outcome == "unverified"
    assert "1 rows equal another row" in check.warnings[0]


@settings(max_examples=40, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(rows=st.lists(st.tuples(st.none() | st.integers(0, 3), st.binary(max_size=1)), min_size=1))
@example(rows=[(None, b""), (None, b"")])
def test_repeated_rows_counts_each_copy_after_the_first(
    tmp_path: Path, rows: list[tuple[int | None, bytes]]
) -> None:
    path = tmp_path / "data.parquet"
    ids, blobs = zip(*rows, strict=True)
    # A source column can have the name of an SQL function or alias.
    table = pa.table({"data": pa.array(ids, pa.int64()), "hash": pa.array(blobs, pa.binary())})
    pq.write_table(table, path)

    assert repeated_rows(path) == len(rows) - len(set(rows))
    known = [row for row in rows if row[0] is not None]
    assert repeated_rows(path, known="data") == len(known) - len(set(known))
    if len(set(rows)) == len(rows):
        shared = len(known) - len({row[0] for row in known})
        warnings = shared_id_warnings(path, "data")
        assert bool(warnings) == bool(shared)
        assert not shared or warnings[0].startswith(f"{shared} rows share their data")
