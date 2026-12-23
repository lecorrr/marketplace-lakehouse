"""What the marketplace has earned on each day, as far as it can be known on some evening.

Orders are cancelled days later, and a commission rate can be corrected after it took effect. So
these numbers go on changing after the day they are about.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

import numpy as np

from marketplace_lakehouse.shop.columns import Ints, day_of, hryvnias
from marketplace_lakehouse.shop.state import Items, Orders


@dataclass(frozen=True)
class Rate:
    """A category's share of a sale from a day on, until a later day has another one."""

    category: int
    hundredths: int  # of a percent
    valid_from: date


@dataclass(frozen=True)
class Earnings:
    # What was ordered on the day, without the orders cancelled since.
    turnover_kept: Decimal
    # The marketplace's share of that, at the rates of the day. It is charged for each item, in
    # whole kopecks.
    commission: Decimal


def earnings(orders: Orders, items: Items, rates: list[Rate], moment: int) -> dict[date, Earnings]:
    """By the day of the order. `rates` are in the order they were entered, all before `moment`."""
    kept = np.flatnonzero(orders.cancelled_at[items.order - 1] >= moment)
    amount = items.quantity[kept] * items.unit_price[kept]
    category = items.category[kept]
    ordered_on = day_of(orders.placed_at)
    placed_on = ordered_on[items.order[kept] - 1]
    numbers = {}
    for day in np.unique(ordered_on).tolist():
        of_the_day = placed_on == day
        shares = _shares(rates, date.fromordinal(day))
        # Kopecks times hundredths of a percent are ten thousandths of a kopeck.
        commission = (amount[of_the_day] * shares[category[of_the_day]] + 5_000) // 10_000
        numbers[date.fromordinal(day)] = Earnings(
            hryvnias(int(amount[of_the_day].sum())), hryvnias(int(commission.sum()))
        )
    return numbers


def _shares(rates: list[Rate], day: date) -> Ints:
    """Of each category on that day."""
    shares = np.zeros(max(rate.category for rate in rates) + 1, np.int64)
    for rate in sorted(rates, key=lambda rate: rate.valid_from):
        if rate.valid_from <= day:
            shares[rate.category] = rate.hundredths
    return shares
