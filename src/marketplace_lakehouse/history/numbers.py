"""The marketplace's daily numbers, as they were known at any moment.

The numbers of a day go on changing after it: visits are reported late, orders are cancelled,
parcels weighed again, a commission rate corrected. So each is asked for with the moment it was
known at, and the present is one such moment.

A day is a day in Kyiv; the lake keeps every time in UTC.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from datetime import date, datetime, timedelta

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

from marketplace_lakehouse.clock import KYIV
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import HISTORY, history_columns, open_history, rows_at

# For every moment they were known at, the days that were over by then with their numbers by name.
Numbers = dict[datetime, dict[date, dict[str, object]]]

# In each query the first two columns are the moment and the day, and the others are named after the
# numbers in them. `asked` has the pairs of a moment and a day that are wanted, `moments` only the
# moments. `known` picks the rows that the lake took for the present ones at a moment.
_SETUP = """
SET TimeZone = 'UTC';
CREATE MACRO known(since, until, moment) AS since <= moment AND coalesce(until > moment, true);
CREATE MACRO kyiv_day(moment) AS (moment AT TIME ZONE 'Europe/Kyiv')::date;
CREATE TEMP TABLE moments AS SELECT DISTINCT known_at FROM asked;
"""

_ORDERS = """
WITH known_orders AS (
    SELECT m.known_at, o.placed_at, o.cancelled_at
    FROM moments m JOIN orders o ON known(o._known_from, o._end_known_from, m.known_at)
), happened AS (
    SELECT known_at, kyiv_day(placed_at) AS day, 1 AS placed, 0 AS cancelled FROM known_orders
    UNION ALL
    SELECT known_at, kyiv_day(cancelled_at), 0, 1 FROM known_orders WHERE cancelled_at IS NOT NULL
)
SELECT a.known_at, a.day,
    sum(h.placed)::bigint AS orders_placed,
    sum(h.cancelled)::bigint AS orders_cancelled
FROM asked a JOIN happened h ON h.known_at = a.known_at AND h.day = a.day
GROUP BY ALL
"""

# A sale has the rate that was in force on its day, as far as that was known.
_SALES = """
WITH sold AS (
    SELECT m.known_at, kyiv_day(o.placed_at) AS day, o.cancelled_at IS NULL AS kept,
        p.category_id, i.quantity, i.quantity * i.unit_price AS amount
    FROM moments m
    JOIN orders o ON known(o._known_from, o._end_known_from, m.known_at)
    JOIN order_items i
        ON i.order_id = o.id AND known(i._known_from, i._end_known_from, m.known_at)
    JOIN products p ON p.id = i.product_id AND known(p._known_from, p._end_known_from, m.known_at)
), rates AS (
    SELECT m.known_at, r.category_id, r.percent, r.valid_from,
        lead(r.valid_from) OVER (
            PARTITION BY m.known_at, r.category_id ORDER BY r.valid_from
        ) AS valid_until
    FROM moments m
    JOIN commission_rates r ON known(r._known_from, r._end_known_from, m.known_at)
)
SELECT s.known_at, s.day,
    sum(s.quantity)::bigint AS items_sold,
    sum(s.amount)::decimal(18, 2) AS turnover,
    coalesce(sum(s.amount) FILTER (s.kept), 0)::decimal(18, 2) AS turnover_kept,
    coalesce(round(sum(s.amount * r.percent * 0.01) FILTER (s.kept), 2), 0)::decimal(18, 2)
        AS commission
FROM sold s
JOIN rates r ON r.known_at = s.known_at AND r.category_id = s.category_id
    AND r.valid_from <= s.day AND coalesce(r.valid_until > s.day, true)
GROUP BY ALL
"""

_REFUNDS = """
SELECT a.known_at, a.day, coalesce(sum(r.refund_amount), 0)::decimal(18, 2) AS refunds
FROM asked a LEFT JOIN returns r
    ON kyiv_day(r.created_at) = a.day AND known(r._known_from, r._end_known_from, a.known_at)
GROUP BY ALL
"""

# Of the offers there were at the end of the day. A version is there at the midnight it begins at,
# and not at the one it ends at.
_OFFERS = """
WITH versions AS (
    SELECT kyiv_day(_valid_from - INTERVAL 1 microsecond) AS since,
        kyiv_day(_valid_to - INTERVAL 1 microsecond) AS until,
        _known_from, _end_known_from,
        count(*) AS offers, count(*) FILTER (status = 'active') AS on_sale, sum(price) AS price
    FROM offers GROUP BY ALL
)
SELECT a.known_at, a.day,
    sum(v.offers)::bigint AS offers,
    sum(v.on_sale)::bigint AS offers_on_sale,
    sum(v.price)::decimal(18, 2) AS price_total
FROM asked a JOIN versions v ON v.since <= a.day AND v._known_from <= a.known_at
    AND (coalesce(v.until > a.day, true) OR v._end_known_from > a.known_at)
GROUP BY ALL
"""

# The clicks of one day. A visitor counts as soon as one of his events is known.
_VISITS = """
WITH visitors AS (
    SELECT min(_known_from) AS since FROM clicks GROUP BY visitor_id
), counted AS (
    SELECT since, count(*) AS visitors, 0 AS searches, 0 AS views, 0 AS added, 0 AS purchases
    FROM visitors GROUP BY ALL
    UNION ALL
    SELECT _known_from, 0, count(*) FILTER (type = 'search'),
        count(*) FILTER (type = 'view_product'), count(*) FILTER (type = 'add_to_cart'),
        count(*) FILTER (type = 'purchase')
    FROM clicks GROUP BY ALL
)
SELECT a.known_at, a.day,
    sum(c.visitors)::bigint AS visitors,
    sum(c.searches)::bigint AS searches,
    sum(c.views)::bigint AS product_views,
    sum(c.added)::bigint AS added_to_cart,
    sum(c.purchases)::bigint AS purchases
FROM asked a JOIN counted c ON c.since <= a.known_at
GROUP BY ALL
"""

_PARCELS = """
WITH known_parcels AS (
    SELECT m.known_at, p.cost, p.accepted_at, p.delivered_at
    FROM moments m JOIN parcels p ON known(p._known_from, p._end_known_from, m.known_at)
), happened AS (
    SELECT known_at, kyiv_day(accepted_at) AS day, 1 AS accepted, cost, 0 AS delivered
    FROM known_parcels
    UNION ALL
    SELECT known_at, kyiv_day(delivered_at), 0, 0, 1
    FROM known_parcels WHERE delivered_at IS NOT NULL
)
SELECT a.known_at, a.day,
    sum(h.accepted)::bigint AS parcels_accepted,
    sum(h.cost)::decimal(18, 2) AS delivery_cost,
    sum(h.delivered)::bigint AS parcels_delivered
FROM asked a JOIN happened h ON h.known_at = a.known_at AND h.day = a.day
GROUP BY ALL
"""

_PRICE_LISTS = """
SELECT a.known_at, a.day,
    count(*) AS products_listed,
    sum(l.price)::decimal(18, 2) AS prices_listed
FROM asked a JOIN price_lists l
    ON l.list_date = a.day AND known(l._known_from, l._known_to, a.known_at)
GROUP BY ALL
"""

_AT_A_MOMENT = """
SELECT * FROM (
    SELECT count(*) AS offers, count(*) FILTER (status = 'active') AS offers_on_sale,
        coalesce(sum(price), 0)::decimal(18, 2) AS price_total
    FROM offers
), (
    SELECT count(*) FILTER (status IN ('placed', 'confirmed')) AS orders_to_ship,
        count(*) FILTER (status = 'shipped') AS orders_on_their_way
    FROM orders
), (
    SELECT count(*) FILTER (status = 'at_branch') AS parcels_to_collect FROM parcels
)
"""

# Each query with the tables it needs. The clicks are asked for day by day.
_QUERIES = {
    _ORDERS: ["orders"],
    _SALES: ["orders", "order_items", "products", "commission_rates"],
    _REFUNDS: ["returns"],
    _OFFERS: ["offers"],
    _PARCELS: ["parcels"],
    _PRICE_LISTS: ["price_lists"],
}
_COLUMNS = {
    "orders": ["id", "placed_at", "cancelled_at"],
    "order_items": ["order_id", "product_id", "quantity", "unit_price"],
    "products": ["id", "category_id"],
    "commission_rates": ["category_id", "percent", "valid_from"],
    "returns": ["refund_amount", "created_at"],
    "offers": ["price", "status"],
    "parcels": ["cost", "accepted_at", "delivered_at"],
    "price_lists": ["list_date", "price"],
    "clicks": ["visitor_id", "type"],
}


def midnight_after(day: date) -> datetime:
    """In Kyiv, where it ends the day."""
    after = day + timedelta(days=1)
    return datetime(after.year, after.month, after.day, tzinfo=KYIV)


def daily_numbers(
    catalog: Catalog,
    contracts: Mapping[str, TableContract],
    days: Collection[date],
    moments: Collection[datetime],
    namespace: str = HISTORY,
) -> Numbers:
    """The numbers of each day as they were known at each of the moments, once the day was over
    and anything was known at all."""
    numbers: Numbers = {at: {} for at in moments}
    asked = [(at, day) for at in moments for day in days if midnight_after(day) <= at]
    if not asked:
        return numbers

    def read(name: str, day: date | None = None) -> pa.Table:
        contract = contracts[name]
        columns = [*_COLUMNS[name], *history_columns(contract)]
        where = None if day is None else _on(contract.changed_at, day)
        return open_history(catalog, contract, namespace).read(*columns, where=where)

    tables = {name: read(name) for names in _QUERIES.values() for name in names}
    began = [pc.min(table["_known_from"]).as_py() for table in tables.values() if table.num_rows]
    asked = [pair for pair in asked if began and min(began) <= pair[0]]
    for query, names in _QUERIES.items():
        _add(numbers, query, asked, {name: tables[name] for name in names})
    for day in days:
        # There are too many clicks to look at all of them at once.
        about_it = [pair for pair in asked if pair[1] == day]
        _add(numbers, _VISITS, about_it, {"clicks": read("clicks", day)})
    return numbers


def shop_at(
    catalog: Catalog,
    contracts: Mapping[str, TableContract],
    moment: datetime,
    known_at: datetime | None = None,
    namespace: str = HISTORY,
) -> dict[str, object]:
    """What there was in the shop at any moment, as far as was known at another."""
    with duckdb.connect() as connection:
        for name, columns in {
            "offers": ["status", "price"],
            "orders": ["status"],
            "parcels": ["status"],
        }.items():
            table = open_history(catalog, contracts[name], namespace)
            connection.register(name, rows_at(table, columns, moment, known_at))
        (numbers,) = connection.sql(_AT_A_MOMENT).to_arrow_table().to_pylist()
    found: dict[str, object] = numbers
    return found


def _on(column: str, day: date) -> And:
    return And(
        GreaterThanOrEqual(term=column, value=midnight_after(day - timedelta(days=1))),
        LessThan(term=column, value=midnight_after(day)),
    )


def _add(
    numbers: Numbers,
    query: str,
    asked: list[tuple[datetime, date]],
    tables: Mapping[str, pa.Table],
) -> None:
    pairs = pa.table(
        {
            "known_at": pa.array([at for at, _ in asked], pa.timestamp("us", tz="UTC")),
            "day": pa.array([day for _, day in asked], pa.date32()),
        }
    )
    with duckdb.connect() as connection:
        connection.register("asked", pairs)
        connection.execute(_SETUP)
        for name, table in tables.items():
            connection.register(name, table)
        rows = connection.sql(query).to_arrow_table().to_pylist()
    wanted = set(asked)
    for row in rows:
        moment, day = row.pop("known_at"), row.pop("day")
        if (moment, day) in wanted:
            numbers[moment].setdefault(day, {}).update(row)
