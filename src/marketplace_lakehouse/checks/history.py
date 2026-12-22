"""Does the history hang together, and does it agree with what was sold?"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import HISTORY, open_history

# Versions of a row that are true at the same moment, or end before they begin.
_BROKEN = """
SELECT count(*) FILTER (
    _valid_to < _valid_from OR next < _valid_to OR (_valid_to IS NULL AND next IS NOT NULL)
)
FROM (
    SELECT _valid_from, _valid_to, lead(_valid_from) OVER (
        PARTITION BY {key} ORDER BY _valid_from, _valid_to NULLS LAST
    ) AS next
    FROM versions
)
"""

# The shop writes down what an item was sold for. The history has to say the same of the offer at
# that moment. A version that was replaced at once was never on sale.
_PRICES = """
WITH on_sale AS (FROM offers WHERE coalesce(_valid_to > _valid_from, true))
SELECT count(*), count(*) FILTER (
    o.price = i.unit_price AND coalesce(i.created_at < o._valid_to, true)
)
FROM items i ASOF LEFT JOIN on_sale o ON o.id = i.offer_id AND o._valid_from <= i.created_at
"""


@dataclass(frozen=True)
class HistoryReport:
    # By table how many versions there are, and how many of them do not fit the others.
    versions: dict[str, tuple[int, int]]
    items_sold: int
    # At the price that the history has for the offer at that moment.
    at_the_price: int

    @property
    def consistent(self) -> bool:
        broken = sum(count for _, count in self.versions.values())
        return not broken and self.items_sold == self.at_the_price


def check_history(
    catalog: Catalog, contracts: Mapping[str, TableContract], namespace: str = HISTORY
) -> HistoryReport:
    def read(name: str, *columns: str) -> pa.Table:
        return open_history(catalog, contracts[name], namespace).read(*columns)

    versions = {}
    for name, contract in contracts.items():
        if contract.load in ("full", "incremental", "changes"):
            rows = read(name, contract.key, "_valid_from", "_valid_to")
            versions[name] = (rows.num_rows, count_broken(contract.key, rows))
    with duckdb.connect() as connection:
        connection.register("items", read("order_items", "offer_id", "unit_price", "created_at"))
        connection.register("offers", read("offers", "id", "price", "_valid_from", "_valid_to"))
        ((sold, right),) = connection.execute(_PRICES).fetchall()
    return HistoryReport(versions, sold, right)


def count_broken(key: str, versions: pa.Table) -> int:
    with duckdb.connect() as connection:
        connection.register("versions", versions)
        ((broken,),) = connection.execute(_BROKEN.format(key=key)).fetchall()
    return int(broken)
