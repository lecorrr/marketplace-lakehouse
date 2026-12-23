"""How old is the newest thing that the lake has, and how old may it be?"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.freshness import Freshness, freshness
from marketplace_lakehouse.contracts import TableContract, load_contracts
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.lake.bronze import open_bronze

CONTRACTS = load_contracts()
CLICKS, LISTS, SELLERS = (CONTRACTS[name] for name in ("clicks", "price_lists", "sellers"))
NOON = datetime(2026, 10, 25, 12, tzinfo=UTC)


def load(catalog: Catalog, contract: TableContract, row: dict[str, Any]) -> None:
    schema = bronze_schema(contract)
    schema = schema.remove(schema.names.index("_loaded_at"))
    rows = pa.Table.from_pylist([dict.fromkeys(schema.names) | row], schema)
    open_bronze(catalog, contract).append([rows])


def test_the_newest_row_counts_and_not_the_last_load(catalog: Catalog) -> None:
    place = {"_partition": 0, "_arrived_at": NOON}
    for offset, hours in enumerate((9, 7, 8)):
        time = NOON - timedelta(hours=hours)
        load(catalog, CLICKS, place | {"happened_at": time, "_offset": offset, "event_id": "a"})

    found = freshness(catalog, CLICKS, NOON)

    assert found == Freshness("clicks", NOON - timedelta(hours=7), NOON, timedelta(hours=6))
    assert (found.age, found.fresh) == (timedelta(hours=7), False)
    assert freshness(catalog, CLICKS, NOON - timedelta(hours=1)).fresh


def test_a_price_list_is_about_a_whole_day_in_kyiv(catalog: Catalog) -> None:
    file = {"_file": "a.csv", "_uploaded_at": NOON, "_etag": "a", "_line": 1}
    load(catalog, LISTS, file | {"seller_id": 1, "list_date": date(2026, 10, 25), "product_id": 1})

    # On that day the clocks were set back.
    assert freshness(catalog, LISTS, NOON).newest == datetime(2026, 10, 25, 22, tzinfo=UTC)


def test_a_table_without_a_row_is_not_fresh(catalog: Catalog) -> None:
    found = freshness(catalog, CLICKS, NOON)

    assert (found.newest, found.age, found.fresh) == (None, None, False)


def test_who_is_never_late_cannot_be_asked(catalog: Catalog) -> None:
    with pytest.raises(ValueError, match="contract of sellers does not say how fresh"):
        freshness(catalog, SELLERS, NOON)
