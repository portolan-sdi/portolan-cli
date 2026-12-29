"""Tests for the one completeness rule of paged sources."""

from __future__ import annotations

from collections import Counter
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
    ],
)
def test_a_mismatch_fails_and_keeps_the_numbers(
    before: int | None, after: int | None, returned: int, repeated: int, outcome: str
) -> None:
    with pytest.raises(IncompleteLayerError) as caught:
        check_rows("roads", before=before, after=after, returned=returned, repeated=repeated)

    assert caught.value.check.to_dict() == {
        "outcome": outcome,
        "matched": before if after is None else after,
        "returned": returned,
        "repeated": repeated,
    }


@given(before=_counts, after=_counts, returned=st.integers(0, 4), repeated=st.integers(0, 1))
@example(before=3, after=3, returned=3, repeated=0)
def test_verified_means_that_every_count_agrees(
    before: int | None, after: int | None, returned: int, repeated: int
) -> None:
    agree = {before, after} - {None} == {returned} and not repeated
    unknown = before is None and after is None and not repeated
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
    known = Counter(i for i in ids if i is not None)
    assert repeated_rows(path, "data") == sum(known.values()) - len(known)
