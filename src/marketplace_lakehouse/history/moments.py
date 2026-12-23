"""What there was in the shop at any moment, as it is known now or as it was known then."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

import duckdb
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import HISTORY, open_history, rows_at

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
