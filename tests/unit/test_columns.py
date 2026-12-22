from datetime import UTC, date, datetime
from decimal import Decimal

import numpy as np
import pytest
from hypothesis import given
from hypothesis import strategies as st

from marketplace_lakehouse.clock import KYIV
from marketplace_lakehouse.shop.columns import (
    DAY,
    NEVER,
    hryvnias,
    micros,
    moments,
    money,
    start_of_day,
)

kopecks = st.integers(-(10**12) + 1, 10**12 - 1)


@given(st.lists(kopecks))
def test_money_is_exact(amounts: list[int]) -> None:
    values = money(np.array(amounts, dtype=np.int64)).to_pylist()

    assert values == [Decimal(amount) / 100 for amount in amounts]
    assert values == [hryvnias(amount) for amount in amounts]


def test_missing_money_is_null() -> None:
    values = money(np.array([100, NEVER]), missing=np.array([False, True]))

    assert values.to_pylist() == [Decimal("1.00"), None]


@given(st.datetimes(datetime(1970, 1, 1), datetime(2100, 1, 1), timezones=st.just(UTC)))  # noqa: DTZ001
def test_moments_are_exact(moment: datetime) -> None:
    assert moments(np.array([micros(moment)])).to_pylist() == [moment]


def test_a_moment_that_never_comes_is_null() -> None:
    assert moments(np.array([NEVER])).to_pylist() == [None]


@pytest.mark.parametrize(
    ("day", "hours"),
    [(date(2026, 9, 23), 24), (date(2026, 10, 25), 25), (date(2027, 3, 28), 23)],
)
def test_a_day_is_a_day_in_kyiv(day: date, hours: int) -> None:
    start = start_of_day(day)
    end = start_of_day(date.fromordinal(day.toordinal() + 1))

    assert start.astimezone(KYIV).hour == 0
    assert micros(end) - micros(start) == DAY * hours // 24
