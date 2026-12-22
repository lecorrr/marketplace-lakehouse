"""Arrow columns from the simulator's integer arrays.

Money is counted in kopecks and time in microseconds since 1970 (UTC). Both become exact Arrow
types without passing through a float.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import numpy as np
import numpy.typing as npt
import pyarrow as pa

Ints = npt.NDArray[np.int64]
Flags = npt.NDArray[np.bool_]

KYIV = ZoneInfo("Europe/Kyiv")
MINUTE = 60_000_000
HOUR = 60 * MINUTE
DAY = 24 * HOUR
# A moment that never comes: later than any day the simulator reaches.
NEVER = np.iinfo(np.int64).max
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def micros(moment: datetime) -> int:
    delta = moment - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def start_of_day(day: date) -> datetime:
    """Midnight in Kyiv, where the shop's business day begins."""
    return datetime(day.year, day.month, day.day, tzinfo=KYIV)


def day_of(at: Ints) -> Ints:
    """The day in Kyiv, as date.toordinal() counts them, of moments near one another."""
    if not len(at):
        return at
    first = (_EPOCH + timedelta(microseconds=int(at.min()))).astimezone(KYIV).date()
    last = (_EPOCH + timedelta(microseconds=int(at.max()))).astimezone(KYIV).date()
    days = range(first.toordinal(), last.toordinal() + 1)
    begins = np.array([micros(start_of_day(date.fromordinal(day))) for day in days])
    return first.toordinal() + np.searchsorted(begins, at, side="right") - 1


def shopping_times(rng: np.random.Generator, count: int, start: int, end: int) -> Ints:
    """Moments of a shopping day. It ends 45 minutes early: the clean-up runs after it."""
    length = end - start - 45 * MINUTE
    return start + (rng.beta(2.2, 1.6, size=count) * length).astype(np.int64)


def hryvnias(kopecks: int) -> Decimal:
    return Decimal(int(kopecks)).scaleb(-2)


def integers(values: Ints, *, bits: int = 64) -> pa.Array:
    return pa.array(values.astype(np.int32) if bits == 32 else values)


def money(kopecks: Ints, *, missing: Flags | None = None) -> pa.Array:
    """numeric(12,2) from whole kopecks; `missing` rows are null."""
    # A decimal128 is a 16-byte integer: the low half is the value, the high half its sign.
    halves = np.column_stack([kopecks, np.where(kopecks < 0, -1, 0)]).astype("<i8")
    validity = None if missing is None else pa.array(~missing).buffers()[1]
    return pa.Array.from_buffers(
        pa.decimal128(12, 2), len(kopecks), [validity, pa.py_buffer(halves.tobytes())]
    )


def moments(at: Ints) -> pa.Array:
    """timestamptz from microseconds; NEVER is null."""
    return pa.array(at, mask=at == NEVER).cast(pa.timestamp("us", tz="UTC"))


def choices(options: tuple[str, ...], picked: npt.NDArray[np.integer]) -> pa.Array:
    return pa.array(options).take(pa.array(picked))
