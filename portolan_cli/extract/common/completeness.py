"""The one completeness rule for a layer that a source reads in pages."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Literal

from portolan_core.errors import PortolanError
from portolan_core.trace import count

if TYPE_CHECKING:
    from pathlib import Path

Outcome = Literal["verified", "short", "extra", "changed", "repeated", "unverified"]
# The outcomes that --allow-incomplete keeps.
COUNT_MISMATCHES = frozenset({"short", "changed"})
# The answer to a request for the row after the last one.
NextRow = Literal["none", "found", "no_answer", "unclear"]


@dataclass(frozen=True)
class RowCheck:
    """The comparison of the rows in a data file with the row count of the source.

    Attributes:
        outcome: ``verified``, ``unverified`` (no proof), or the mismatch with the count.
        matched: Rows that the source counted for the request. None when it gave no count.
        returned: Rows in the data file.
        repeated: Rows that the data file holds more than once.
        next_row: Answer to a request for one more row, or None when the run did not ask.
    """

    outcome: Outcome
    matched: int | None
    returned: int
    repeated: int
    next_row: NextRow | None = None

    @property
    def warnings(self) -> tuple[str, ...]:
        """Say why a download that was kept is not verified."""
        found = self._mismatch()
        if self.repeated and self.outcome != "repeated":
            return (
                *found,
                f"{self.repeated:,} rows equal another row, and the server gives no stable row "
                "ids. They can be equal source rows or repeated pages, so the download is not "
                "verified.",
            )
        if self.outcome == "unverified" and self.matched is not None:
            return (
                "The server did not establish that there are no more rows. "
                "The layer may miss rows, so the download is not verified.",
            )
        if self.outcome == "unverified":
            return ("The server gave no row count, so the download is not verified.",)
        return found

    def _mismatch(self) -> tuple[str, ...]:
        """State both numbers of a layer that does not match its count."""
        count = "an unknown number of" if self.matched is None else f"{self.matched:,}"
        source = f"The source counts {count} rows"
        kept = "--allow-incomplete kept the layer, and it may miss rows."
        if self.outcome == "extra":
            kept = "The count can be old or an estimate, so the download is not verified."
            if self.next_row != "none":
                kept += " The server did not say if it has more rows, so the layer may miss rows."
        elif self.outcome == "changed":
            source = f"The source changed during the download and now counts {count} rows"
        elif self.outcome != "short":
            return ()
        elif self.next_row == "found" and self.returned >= (self.matched or 0):
            source += " and has more"
        return (f"{source}, and the download has {self.returned:,}. {kept}",)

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


def _capped(count: int | None, limit: int | None, *, exact: bool) -> int | None:
    # A server that cannot count can answer 0 for a layer with rows.
    if count is None or (count == 0 and not exact):
        return None
    return count if limit is None else min(count, limit)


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
    next_row: NextRow | None = None,
    retry_short: bool = False,
    exact: bool = False,
    options: str = "",
) -> tuple[RowCheck, IncompleteLayerError | None]:
    """Compare a download with the source's count before and after it. Raise when rows repeat.

    ``proven`` is False when equal rows can be source rows. Return the error of a wrong count.
    """
    first, last = _capped(before, limit, exact=exact), _capped(after, limit, exact=exact)
    matched = first if last is None else last
    copies = repeated > 0 and proven
    counts = "gives no count" if matched is None else f"counts {matched:,} rows"
    complete = exact or next_row == "none" or returned == limit
    verified = matched == returned and not repeated and complete
    outcome: Outcome = "verified" if verified else "unverified"
    reason, retry = "", False
    if first is not None and last is not None and first != last:
        outcome, retry = "changed", True
        reason = (
            f"the source counted {first:,} rows before the download and {last:,} after it, and "
            f"the download has {returned:,}. Run it again when nobody edits the source."
        )
    elif matched is not None and returned < matched:
        outcome, retry = "short", retry_short
        reason = f"the source {counts}, and the download has {returned:,}."
    elif next_row == "found":
        outcome = "short"
        reason = (
            f"the source {counts}, and it has more rows after the {returned:,} rows of the "
            "download. Its count is limited or too low."
        )
    elif matched is not None and returned > matched:
        outcome = "extra"
    # A changed count can also explain the repeated rows, and a retry can clear both.
    if copies and not retry:
        outcome = "repeated"
        reason = (
            f"{repeated:,} of the {returned:,} downloaded rows repeat another row. "
            "The server can ignore the page offset or change the row order between pages."
        )
    check = RowCheck(outcome, matched, returned, repeated, next_row)
    if not reason:
        return check, None
    can_keep = returned > 0 and not copies
    if can_keep:
        reason += " --allow-incomplete keeps the layer, and the output may miss rows."
    message = f"Layer {layer} is not complete: {reason} {options}".rstrip()
    err = IncompleteLayerError(message, check, retry=retry)
    if not can_keep:
        raise err
    return check, err


def has_column(path: Path, name: str | None) -> bool:
    """Check for a column in a Parquet file."""
    import pyarrow.parquet as pq

    if name is None:
        return False
    count("parquet.opens")
    return name in pq.read_schema(path).names


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _one_number(path: Path, query: str, *values: object) -> int:
    import duckdb

    with duckdb.connect() as con:
        # The geometry stays WKB, so the read needs no spatial extension.
        con.execute("SET enable_geoparquet_conversion = false")
        row = con.execute(query, [str(path), *values]).fetchone()
    return int(row[0]) if row else 0


def holds(path: Path, column: str, value: object) -> bool:
    """Check for a row with ``value`` in ``column``."""
    query = f"SELECT count(*) FROM read_parquet(?) WHERE {_quoted(column)} = ?"  # noqa: S608 - quoted
    return _one_number(path, query, value) > 0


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
