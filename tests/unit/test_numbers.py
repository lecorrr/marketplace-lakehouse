from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa

from marketplace_lakehouse.checks.numbers import (
    parcel_numbers,
    price_list_numbers,
    shop_numbers,
    visit_numbers,
)
from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.contracts.bronze import bronze_schema

Row = dict[str, Any]

CONTRACTS = load_contracts()


def table(name: str, rows: list[Row]) -> pa.Table:
    schema = CONTRACTS[name].arrow_schema
    return pa.Table.from_pylist([dict.fromkeys(schema.names) | row for row in rows], schema)


def test_a_sale_belongs_to_its_day_in_kyiv() -> None:
    # On 25 October 2026 the day in Kyiv runs from 21:00 to 22:00 UTC the next day.
    moments = {
        1: datetime(2026, 10, 24, 20, 59, 59, tzinfo=UTC),
        2: datetime(2026, 10, 24, 21, 0, tzinfo=UTC),
        3: datetime(2026, 10, 25, 21, 59, 59, tzinfo=UTC),
        4: datetime(2026, 10, 25, 22, 0, tzinfo=UTC),
    }
    orders = table(
        "orders",
        [
            {"id": n, "placed_at": at, "cancelled_at": moments[4] if n == 1 else None}
            for n, at in moments.items()
        ],
    )
    items = table(
        "order_items",
        [
            {"id": n, "order_id": n, "quantity": 2, "unit_price": Decimal(f"{n}.05")}
            for n in moments
        ],
    )
    returns = table(
        "returns", [{"id": 1, "refund_amount": Decimal("3.05"), "created_at": moments[3]}]
    )

    numbers = shop_numbers(orders, items, returns)

    assert {day: tuple(of_the_day.values()) for day, of_the_day in numbers.items()} == {
        date(2026, 10, 24): (1, 0, 2, Decimal("2.10"), Decimal(0)),
        date(2026, 10, 25): (2, 0, 4, Decimal("10.20"), Decimal("3.05")),
        date(2026, 10, 26): (1, 1, 2, Decimal("8.10"), Decimal(0)),
    }
    assert list(numbers[date(2026, 10, 24)]) == [
        "orders_placed",
        "orders_cancelled",
        "items_sold",
        "turnover",
        "refunds",
    ]


def test_an_event_counts_once_and_a_rejected_one_not_at_all() -> None:
    noon = datetime(2026, 9, 23, 9, tzinfo=UTC)
    agreed = CONTRACTS["clicks"]

    def click(event: str | None, type_: str, visitor: str, reason: str | None = None) -> Row:
        return {
            "event_id": event,
            "type": type_,
            "visitor_id": visitor,
            "happened_at": noon,
            "_rejected": reason,
        }

    clicks = pa.Table.from_pylist(
        [
            click("a", "search", "ann"),
            click("a", "search", "ann"),
            click("b", "view_product", "ann"),
            click("c", "view_product", "bob"),
            click("d", "add_to_cart", "bob"),
            click("e", "purchase", "bob"),
            click(None, "purchase", "eve", "event_id is missing"),
        ],
        bronze_schema(agreed),
    )

    assert visit_numbers(clicks) == {
        date(2026, 9, 23): {
            "visitors": 2,
            "searches": 1,
            "product_views": 2,
            "added_to_cart": 1,
            "purchases": 1,
        }
    }


def test_a_parcel_counts_on_the_day_it_was_accepted_and_the_day_it_was_delivered() -> None:
    first, second = (datetime(2026, 9, day, 9, tzinfo=UTC) for day in (23, 24))
    parcels = table(
        "parcels",
        [
            {"accepted_at": first, "delivered_at": second, "cost": Decimal("55.00")},
            {"accepted_at": first, "delivered_at": None, "cost": Decimal("62.50")},
        ],
    )

    assert parcel_numbers(parcels) == {
        date(2026, 9, 23): {
            "parcels_accepted": 2,
            "delivery_cost": Decimal("117.50"),
            "parcels_delivered": 0,
        },
        date(2026, 9, 24): {
            "parcels_accepted": 0,
            "delivery_cost": Decimal(0),
            "parcels_delivered": 1,
        },
    }


def test_price_lists_add_up_by_the_day_they_are_for() -> None:
    lists = table(
        "price_lists",
        [
            {"list_date": date(2026, 9, 23), "price": Decimal("10.10")},
            {"list_date": date(2026, 9, 23), "price": Decimal("20.20")},
            {"list_date": date(2026, 9, 24), "price": Decimal("0.01")},
        ],
    )

    assert price_list_numbers(lists) == {
        date(2026, 9, 23): {"products_listed": 2, "prices_listed": Decimal("30.30")},
        date(2026, 9, 24): {"products_listed": 1, "prices_listed": Decimal("0.01")},
    }
