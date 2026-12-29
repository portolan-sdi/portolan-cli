"""The one completeness rule for a layer that a source reads in pages."""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Literal

from portolan_core.errors import PortolanError

if TYPE_CHECKING:
    from pathlib import Path

Outcome = Literal["verified", "short", "extra", "changed", "repeated", "unverified"]
# The outcomes that --allow-incomplete keeps.
COUNT_MISMATCHES = frozenset({"short", "extra", "changed"})


@dataclass(frozen=True)
class RowCheck:
    """The comparison of the rows in a data file with the row count of the source.

    Attributes:
        outcome: ``verified``, ``unverified`` (no count), or the mismatch with the count.
        matched: Rows that the source counted for the request. None when it gave no count.
        returned: Rows in the data file.
        repeated: Rows that the data file holds more than once.
    """

    outcome: Outcome
    matched: int | None
    returned: int
    repeated: int

    @property
    def warnings(self) -> tuple[str, ...]:
        """Say why a download that was kept is not verified."""
        found = (self._mismatch(),) if self.outcome in COUNT_MISMATCHES else ()
        if self.repeated and self.outcome != "repeated":
            return (
                *found,
                f"{self.repeated:,} rows equal another row, and the server gives no stable row "
                "ids. They can be equal source rows or repeated pages, so the download is not "
                "verified.",
            )
        if self.outcome == "unverified":
            return ("The server gave no row count, so the download is not verified.",)
        return found

    def _mismatch(self) -> str:
        """State both numbers of a layer that ``--allow-incomplete`` kept."""
        count = "an unknown number of" if self.matched is None else f"{self.matched:,}"
        source = f"The source counts {count} rows"
        if self.outcome == "changed":
            source = f"The source changed during the download and now counts {count} rows"
        elif self.outcome == "short" and (self.matched or 0) <= self.returned:
            source += " and has more"
        return (
            f"{source}, and the download has {self.returned:,}. "
            "--allow-incomplete kept the layer, and it may miss rows."
        )

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON form that the extraction report records."""
        return asdict(self)


class IncompleteLayerError(PortolanError):
    """Raised when the downloaded rows are not the rows that the source counted.

    Error code: PRTLN-EXT004
    """

    code = "PRTLN-EXT004"

    def __init__(self, message: str, check: RowCheck, *, retry: bool = False) -> None:
        super().__init__(message)
        self.check = check
        self.retry = retry


def _capped(count: int | None, limit: int | None) -> int | None:
    if not count:  # A server that cannot count can answer 0 for a layer with rows.
        return None
    return count if limit is None else min(count, limit)


class Attempts:
    """Count the attempts at each layer. ``--allow-incomplete`` keeps one after the last retry."""

    def __init__(self, retries: int) -> None:
        self._allowed = retries
        self._made: Counter[str] = Counter()

    def start(self, path: str) -> None:
        """Count one more attempt at the layer with this data file."""
        self._made[path] += 1

    def is_last(self, path: str) -> bool:
        """Tell if the run does not try the layer again."""
        return self._made[path] >= self._allowed


def _count_mismatch(
    first: int | None, last: int | None, returned: int, *, more: bool, retry_short: bool
) -> tuple[Outcome, str, bool] | None:
    """Return the outcome, the reason, and if a retry can help. None when no count disagrees."""
    matched = first if last is None else last
    if first is not None and last is not None and first != last:
        return (
            "changed",
            f"the source counted {first:,} rows before the download and {last:,} after it, and "
            f"the download has {returned:,}. Run it again when nobody edits the source.",
            True,
        )
    if more and (matched is None or returned >= matched):
        counts = "gives no count" if matched is None else f"counts {matched:,} rows"
        return (
            "short",
            f"the source {counts}, and it has more rows after the {returned:,} rows of the "
            "download. It limits the rows of a request and of its count.",
            False,
        )
    if matched is None or returned == matched:
        return None
    reason = f"the source counts {matched:,} rows, and the download has {returned:,}."
    return ("short", reason, retry_short) if returned < matched else ("extra", reason, False)


# geoparquet-io accepts pages that are missing or repeated:
# https://github.com/geoparquet/geoparquet-io/issues/1537
def check_rows(
    layer: str,
    *,
    before: int | None,
    after: int | None,
    returned: int,
    repeated: int = 0,
    proven: bool = True,
    limit: int | None = None,
    more: bool = False,
    retry_short: bool = False,
    options: str = "",
    allow_incomplete: bool = False,
    last_attempt: bool = True,
) -> RowCheck:
    """Compare a download with the source's count before and after it. Raise on a mismatch.

    ``proven`` is False when equal rows can be source rows. ``more`` means a row after the last.
    """
    first, last = _capped(before, limit), _capped(after, limit)
    matched = first if last is None else last
    mismatch = _count_mismatch(first, last, returned, more=more, retry_short=retry_short)
    known = matched is not None and not repeated
    outcome: Outcome = mismatch[0] if mismatch else "verified" if known else "unverified"

    def fail(outcome: Outcome, reason: str, *, retry: bool = False) -> IncompleteLayerError:
        return IncompleteLayerError(
            f"Layer {layer} is not complete: {reason} {options}".rstrip(),
            RowCheck(outcome, matched, returned, repeated),
            retry=retry,
        )

    copies = repeated > 0 and proven
    if mismatch:
        _, reason, retry = mismatch
        can_keep = returned > 0 and not copies
        kept = allow_incomplete and can_keep and (last_attempt or not retry)
        # A changed count can also explain the repeated rows, and a retry can clear both.
        if not kept and (retry or not copies):
            flag = " --allow-incomplete keeps the layer, and the output may miss rows."
            raise fail(outcome, reason + (flag if can_keep else ""), retry=retry)
    if copies:
        raise fail(
            "repeated",
            f"{repeated:,} of the {returned:,} downloaded rows repeat another row. "
            "The server can ignore the page offset or change the row order between pages.",
        )
    return RowCheck(outcome, matched, returned, repeated)


def has_column(path: Path, name: str | None) -> bool:
    """Check for a column in a Parquet file."""
    import pyarrow.parquet as pq

    return name is not None and name in pq.read_schema(path).names


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _one_number(path: Path, query: str) -> int:
    import duckdb

    with duckdb.connect() as con:
        # The geometry stays WKB, so the read needs no spatial extension.
        con.execute("SET enable_geoparquet_conversion = false")
        row = con.execute(query, [str(path)]).fetchone()
    return int(row[0]) if row else 0


def repeated_rows(path: Path, *, ignore: str | None = None, known: str | None = None) -> int:
    """Count the rows that repeat another row in all columns but ``ignore``.

    With ``known``, a row counts only when it has a value in that column.
    """
    columns = f"* EXCLUDE ({_quoted(ignore)})" if ignore else "*"
    some = f"WHERE {_quoted(known)} IS NOT NULL" if known else ""
    return _one_number(
        path,
        "SELECT count(*) - count(DISTINCT hash(_portolan_row)) "  # noqa: S608 - quoted column names
        f"FROM (SELECT {columns} FROM read_parquet(?) {some}) AS _portolan_row",
    )


def shared_id_warnings(path: Path, column: str) -> tuple[str, ...]:
    """Warn when rows that differ share an id. Call it when no whole row repeats."""
    name = _quoted(column)
    shared = _one_number(
        path,
        f"SELECT count({name}) - count(DISTINCT {name}) FROM read_parquet(?)",  # noqa: S608 - quoted
    )
    if not shared:
        return ()
    return (f"{shared:,} rows share their {column} with another row that has other values.",)
