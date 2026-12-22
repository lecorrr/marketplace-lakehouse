"""The shop's daily numbers, counted from the lake."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from decimal import Decimal
from typing import NamedTuple

import duckdb
import pyarrow as pa


class DayNumbers(NamedTuple):
    orders_placed: int
    orders_cancelled: int
    items_sold: int
    turnover: Decimal
    refunds: Decimal


class OffersNow(NamedTuple):
    offers: int
    offers_on_sale: int
    price_total: Decimal


# A day is a day in Kyiv; the lake keeps every time in UTC.
_BY_DAY = """
WITH placed AS (
    SELECT (placed_at AT TIME ZONE 'Europe/Kyiv')::date AS day, count(*) AS orders
    FROM orders GROUP BY day
), cancelled AS (
    SELECT (cancelled_at AT TIME ZONE 'Europe/Kyiv')::date AS day, count(*) AS orders
    FROM orders WHERE cancelled_at IS NOT NULL GROUP BY day
), sold AS (
    SELECT (o.placed_at AT TIME ZONE 'Europe/Kyiv')::date AS day,
        sum(i.quantity)::bigint AS items, sum(i.quantity * i.unit_price)::decimal(18, 2) AS turnover
    FROM order_items i JOIN orders o ON o.id = i.order_id GROUP BY day
), refunded AS (
    SELECT (created_at AT TIME ZONE 'Europe/Kyiv')::date AS day,
        sum(refund_amount)::decimal(18, 2) AS refunds
    FROM returns GROUP BY day
)
SELECT day, placed.orders, coalesce(cancelled.orders, 0), sold.items, sold.turnover,
    coalesce(refunded.refunds, 0)::decimal(18, 2)
FROM placed JOIN sold USING (day) LEFT JOIN cancelled USING (day) LEFT JOIN refunded USING (day)
ORDER BY day
"""

_OFFERS = """
SELECT count(*), count(*) FILTER (status = 'active'), sum(price)::decimal(18, 2) FROM offers
"""


def by_day(tables: Mapping[str, pa.Table]) -> dict[date, DayNumbers]:
    """From the latest orders, order_items and returns."""
    with duckdb.connect() as connection:
        for name in ("orders", "order_items", "returns"):
            connection.register(name, tables[name])
        return {
            day: DayNumbers(*numbers) for day, *numbers in connection.execute(_BY_DAY).fetchall()
        }


def offers_now(offers: pa.Table) -> OffersNow:
    with duckdb.connect() as connection:
        connection.register("offers", offers)
        row = connection.execute(_OFFERS).fetchone()
    assert row is not None  # noqa: S101  # an aggregate always returns a row
    return OffersNow(*row)
