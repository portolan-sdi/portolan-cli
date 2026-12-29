"""The one completeness rule for a layer that a source reads in pages."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Literal

from portolan_core.errors import PortolanError

if TYPE_CHECKING:
    from pathlib import Path

Outcome = Literal["verified", "short", "extra", "changed", "repeated", "unverified"]


@dataclass(frozen=True)
class RowCheck:
    """The comparison of the rows in a data file with the row count of the source.

    Attributes:
        outcome: ``verified``, ``unverified`` (no count), or the reason that fails the layer.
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
        """Say why an ``unverified`` download is not verified."""
        if self.outcome != "unverified":
            return ()
        if self.repeated:
            return (
                f"{self.repeated:,} rows equal another row, and the server gives no stable row "
                "ids. They can be equal source rows or repeated pages, so the download is not "
                "verified.",
            )
        return ("The server gave no row count, so the download is not verified.",)

    def to_dict(self) -> dict[str, Any]:
        """Return the JSON form that the extraction report records."""
        return asdict(self)


class IncompleteLayerError(PortolanError):
    """Raised when the downloaded rows are not the rows that the source counted.

    Error code: PRTLN-EXT004
    """

    code = "PRTLN-EXT004"

    def __init__(self, message: str, check: RowCheck) -> None:
        super().__init__(message)
        self.check = check


def _capped(count: int | None, limit: int | None) -> int | None:
    return count if count is None or limit is None else min(count, limit)


def check_rows(
    layer: str,
    *,
    before: int | None,
    after: int | None,
    returned: int,
    repeated: int = 0,
    proven: bool = True,
    limit: int | None = None,
) -> RowCheck:
    """Compare a download with the source's count before and after it. Raise on a mismatch.

    ``proven`` is False when the repeated rows can be equal rows of the source.
    """
    first, last = _capped(before, limit), _capped(after, limit)
    matched = first if last is None else last

    def fail(outcome: Outcome, reason: str) -> IncompleteLayerError:
        return IncompleteLayerError(
            f"Layer {layer} is not complete: {reason}",
            RowCheck(outcome, matched, returned, repeated),
        )

    if first is not None and last is not None and first != last:
        raise fail(
            "changed",
            f"the source counted {first:,} rows before the download and {last:,} after it.",
        )
    if repeated and proven:
        raise fail(
            "repeated",
            f"{repeated:,} of the {returned:,} downloaded rows repeat another row. "
            "The server can ignore the page offset or change the row order between pages.",
        )
    if matched is not None and returned < matched:
        raise fail(
            "short", f"the source counts {matched:,} rows, and the download has {returned:,}."
        )
    if matched is not None and returned > matched:
        raise fail(
            "extra", f"the source counts {matched:,} rows, and the download has {returned:,}."
        )
    known = matched is not None and not repeated
    return RowCheck("verified" if known else "unverified", matched, returned, repeated)


def has_column(path: Path, name: str | None) -> bool:
    """Check for a column in a Parquet file."""
    import pyarrow.parquet as pq

    return name is not None and name in pq.read_schema(path).names


def repeated_rows(path: Path, key: str | None = None, *, ignore: str | None = None) -> int:
    """Count the rows that repeat another row, by ``key`` or by all columns but ``ignore``."""
    import duckdb

    def quoted(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    unique = quoted(key) if key else "hash(_portolan_row)"
    columns = f"* EXCLUDE ({quoted(ignore)})" if ignore else "*"
    with duckdb.connect() as con:
        # The geometry stays WKB, so the read needs no spatial extension.
        con.execute("SET enable_geoparquet_conversion = false")
        row = con.execute(
            f"SELECT count({unique}) - count(DISTINCT {unique}) "  # noqa: S608 - quoted column names
            f"FROM (SELECT {columns} FROM read_parquet(?)) AS _portolan_row",
            [str(path)],
        ).fetchone()
    return int(row[0]) if row else 0
