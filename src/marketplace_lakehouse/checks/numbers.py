"""The marketplace's daily numbers, counted from the lake.

A day is a day in Kyiv; the lake keeps every time in UTC.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date

import duckdb
import pyarrow as pa

# For every day its numbers by name.
Numbers = dict[date, dict[str, object]]

# In each query the first column is the day, and the others are named after the numbers in them.
_SHOP = """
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
SELECT day,
    placed.orders AS orders_placed,
    coalesce(cancelled.orders, 0) AS orders_cancelled,
    sold.items AS items_sold,
    sold.turnover,
    coalesce(refunded.refunds, 0)::decimal(18, 2) AS refunds
FROM placed JOIN sold USING (day) LEFT JOIN cancelled USING (day) LEFT JOIN refunded USING (day)
ORDER BY day
"""

_OFFERS = """
SELECT count(*) AS offers,
    count(*) FILTER (status = 'active') AS offers_on_sale,
    sum(price)::decimal(18, 2) AS price_total
FROM offers
"""

_VISITS = """
SELECT (happened_at AT TIME ZONE 'Europe/Kyiv')::date AS day,
    count(DISTINCT visitor_id) AS visitors,
    count(*) FILTER (type = 'search') AS searches,
    count(*) FILTER (type = 'view_product') AS product_views,
    count(*) FILTER (type = 'add_to_cart') AS added_to_cart,
    count(*) FILTER (type = 'purchase') AS purchases
FROM (
    -- An event that was delivered twice is one event.
    SELECT any_value(type) AS type, any_value(visitor_id) AS visitor_id,
        any_value(happened_at) AS happened_at
    FROM clicks WHERE _rejected IS NULL GROUP BY event_id
)
GROUP BY day ORDER BY day
"""

_PARCELS = """
WITH accepted AS (
    SELECT (accepted_at AT TIME ZONE 'Europe/Kyiv')::date AS day, count(*) AS parcels,
        sum(cost)::decimal(18, 2) AS cost
    FROM parcels GROUP BY day
), delivered AS (
    SELECT (delivered_at AT TIME ZONE 'Europe/Kyiv')::date AS day, count(*) AS parcels
    FROM parcels WHERE delivered_at IS NOT NULL GROUP BY day
)
SELECT day,
    coalesce(accepted.parcels, 0) AS parcels_accepted,
    coalesce(accepted.cost, 0)::decimal(18, 2) AS delivery_cost,
    coalesce(delivered.parcels, 0) AS parcels_delivered
FROM accepted FULL JOIN delivered USING (day)
ORDER BY day
"""

_PRICE_LISTS = """
SELECT list_date AS day, count(*) AS products_listed,
    sum(price)::decimal(18, 2) AS prices_listed
FROM price_lists GROUP BY day ORDER BY day
"""


def shop_numbers(orders: pa.Table, order_items: pa.Table, returns: pa.Table) -> Numbers:
    return _by_day(_SHOP, {"orders": orders, "order_items": order_items, "returns": returns})


def offers_now(offers: pa.Table) -> dict[str, object]:
    (numbers,) = _rows(_OFFERS, {"offers": offers})
    return numbers


def visit_numbers(clicks: pa.Table) -> Numbers:
    """From the clicks as they are in the lake, copies and rejected ones included."""
    return _by_day(_VISITS, {"clicks": clicks})


def parcel_numbers(parcels: pa.Table) -> Numbers:
    return _by_day(_PARCELS, {"parcels": parcels})


def price_list_numbers(price_lists: pa.Table) -> Numbers:
    return _by_day(_PRICE_LISTS, {"price_lists": price_lists})


def _by_day(query: str, tables: Mapping[str, pa.Table]) -> Numbers:
    numbers: Numbers = {}
    for row in _rows(query, tables):
        day = row.pop("day")
        assert isinstance(day, date)  # noqa: S101  # every query above starts with it
        numbers[day] = row
    return numbers


def _rows(query: str, tables: Mapping[str, pa.Table]) -> list[dict[str, object]]:
    with duckdb.connect() as connection:
        for name, table in tables.items():
            connection.register(name, table)
        rows: list[dict[str, object]] = connection.sql(query).to_arrow_table().to_pylist()
    return rows
