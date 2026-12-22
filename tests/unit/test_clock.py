from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pyarrow as pa

from marketplace_lakehouse.clock import Clock

NOON = datetime(2026, 12, 22, 12, tzinfo=UTC)
OPENED, FIRST, SECOND = (datetime(2026, 9, day, 21, tzinfo=UTC) for day in (22, 23, 24))
TIME = pa.timestamp("us", tz="UTC")


def times(*moments: datetime) -> pa.ChunkedArray:
    return pa.chunked_array([pa.array(moments, TIME)])


def test_a_real_shop_has_the_real_time() -> None:
    clock = Clock()

    assert clock.shop_time(times(NOON)).to_pylist() == [NOON]
    assert abs(clock.now() - datetime.now(UTC)) < timedelta(minutes=1)


def test_a_simulated_clock_stands_still_between_its_steps() -> None:
    tick = timedelta(microseconds=1)
    clock = Clock([(NOON, OPENED), (NOON + 5 * tick, FIRST), (NOON + 9 * tick, SECOND)])

    shown = clock.shop_time(times(*(NOON + n * tick for n in (0, 4, 5, 8, 9, 99))))

    assert shown.to_pylist() == [OPENED, OPENED, FIRST, FIRST, SECOND, SECOND]
    assert clock.now() == SECOND
    # Nothing can have happened before the shop was opened.
    assert clock.shop_time(times(NOON - tick)).to_pylist() == [OPENED]
