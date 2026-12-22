"""The daily numbers from a small history written by hand."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from pyiceberg.catalog import Catalog
from support.by_hand import CONTRACTS, HistoryByHand, Row

from marketplace_lakehouse.history.numbers import daily_numbers, shop_at


def utc(day: int, hour: int = 0, minute: int = 0, month: int = 9) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


# Midnight in Kyiv, by which the numbers of the 23rd and the 24th are asked for.
AFTER_23, AFTER_24, AFTER_25 = utc(23, 21), utc(24, 21), utc(25, 21)
D23, D24 = date(2026, 9, 23), date(2026, 9, 24)


class Lake(HistoryByHand):
    def __init__(self, catalog: Catalog) -> None:
        super().__init__(catalog)
        # What every sale needs.
        self.put("products", {"id": 1, "category_id": 1})
        self.put(
            "commission_rates", {"category_id": 1, "percent": "10", "valid_from": date(2026, 1, 1)}
        )

    def ask(self, name: str, day: date, *moments: datetime) -> list[object]:
        numbers = daily_numbers(self.catalog, CONTRACTS, [day], moments)
        return [numbers[moment].get(day, {}).get(name) for moment in moments]


@pytest.fixture
def lake(catalog: Catalog) -> Lake:
    return Lake(catalog)


def sale(order: int, price: str = "100", **about: datetime) -> tuple[Row, Row]:
    return (
        {"id": order, "placed_at": utc(23, 9)} | about,
        {"id": order, "order_id": order, "product_id": 1, "quantity": 2, "unit_price": price},
    )


def test_a_day_that_is_not_over_has_no_numbers(lake: Lake) -> None:
    order, item = sale(1)
    lake.put("orders", order)
    lake.put("order_items", item)

    assert lake.ask("orders_placed", D23, utc(23, 20, 59), AFTER_23) == [None, 1]


def test_nothing_is_known_before_the_first_load(catalog: Catalog) -> None:
    lake = HistoryByHand(catalog)
    assert daily_numbers(catalog, CONTRACTS, [D23], [AFTER_24]) == {AFTER_24: {}}

    lake.put("returns", {"id": 1, "created_at": utc(1), "_known_from": AFTER_24})

    numbers = daily_numbers(catalog, CONTRACTS, [D23], [AFTER_23, AFTER_24])
    assert numbers == {AFTER_23: {}, AFTER_24: {D23: {"refunds": 0}}}


def test_a_sale_belongs_to_its_day_in_kyiv(lake: Lake) -> None:
    # On 25 October 2026 the day in Kyiv runs from 21:00 to 22:00 UTC the next day.
    moments = [utc(24, 20, 59, 10), utc(24, 21, 0, 10), utc(25, 21, 59, 10), utc(25, 22, 0, 10)]
    for number, moment in enumerate(moments, start=1):
        order, item = sale(number, placed_at=moment)
        lake.put("orders", order)
        lake.put("order_items", item)

    later = utc(28, 0, 0, 10)
    numbers = daily_numbers(
        lake.catalog, CONTRACTS, [date(2026, 10, d) for d in (24, 25, 26)], [later]
    )

    assert {day: of["orders_placed"] for day, of in numbers[later].items()} == {
        date(2026, 10, 24): 1,
        date(2026, 10, 25): 2,
        date(2026, 10, 26): 1,
    }


def test_a_cancelled_order_no_longer_earns_anything(lake: Lake) -> None:
    kept, kept_item = sale(1, "100")
    placed, placed_item = sale(2, "50")
    lake.put("order_items", kept_item, placed_item)
    lake.put(
        "orders",
        kept,
        placed | {"_known_from": AFTER_23, "_valid_to": utc(24, 8), "_end_known_from": AFTER_24},
        placed | {"cancelled_at": utc(24, 8), "_valid_from": utc(24, 8), "_known_from": AFTER_24},
    )

    assert lake.ask("turnover", D23, AFTER_23, AFTER_24) == [300, 300]
    assert lake.ask("turnover_kept", D23, AFTER_23, AFTER_24) == [300, 200]
    assert lake.ask("commission", D23, AFTER_23, AFTER_24) == [30, 20]
    assert lake.ask("orders_cancelled", D24, AFTER_24) == [1]


def test_a_corrected_rate_changes_what_was_earned_before_it_was_known(lake: Lake) -> None:
    order, item = sale(1, "33.33")
    lake.put("orders", order)
    lake.put("order_items", item)
    lake.put(
        "commission_rates",
        # Announced for later, and a correction for a day that is over.
        {"category_id": 1, "percent": "50", "valid_from": D24, "_known_from": utc(20)},
        {"category_id": 1, "percent": "7.55", "valid_from": D23, "_known_from": AFTER_25},
    )

    earned = lake.ask("commission", D23, AFTER_23, AFTER_24, AFTER_25)

    # 7.55% of 66.66 are 5.03283.
    assert earned == [Decimal("6.67"), Decimal("6.67"), Decimal("5.03")]


def test_a_visitor_counts_once_and_since_the_first_event_that_is_known(lake: Lake) -> None:
    def click(event: str, visitor: str, type_: str, known: datetime) -> Row:
        about = {"event_id": event, "visitor_id": visitor, "type": type_}
        return about | {"happened_at": utc(23, 9), "_known_from": known}

    lake.put(
        "clicks",
        click("a", "ann", "search", AFTER_23),
        click("b", "ann", "view_product", AFTER_24),
        click("c", "bob", "view_product", AFTER_24),
        click("d", "bob", "purchase", AFTER_25),
    )

    assert lake.ask("visitors", D23, AFTER_23, AFTER_24, AFTER_25) == [1, 2, 2]
    assert lake.ask("product_views", D23, AFTER_23, AFTER_24, AFTER_25) == [0, 2, 2]
    assert lake.ask("purchases", D23, AFTER_23, AFTER_24, AFTER_25) == [0, 0, 1]
    assert lake.ask("visitors", D24, AFTER_25) == [None]


def test_an_offer_is_there_at_the_end_of_a_day_or_not(lake: Lake) -> None:
    lake.put(
        "offers",
        {
            "id": 1,
            "price": "10",
            "status": "active",
            "_valid_to": AFTER_23,
            "_end_known_from": AFTER_24,
        },
        {
            "id": 1,
            "price": "20",
            "status": "paused",
            "_valid_from": AFTER_23,
            "_known_from": AFTER_24,
        },
        {
            "id": 2,
            "price": "5",
            "status": "active",
            "_valid_to": utc(24, 9),
            "_end_known_from": AFTER_24,
        },
    )

    # What began at midnight counts for the day that ended then. It was only heard of a day later.
    assert lake.ask("price_total", D23, AFTER_23, AFTER_24) == [15, 25]
    assert lake.ask("offers_on_sale", D23, AFTER_23, AFTER_24) == [2, 1]
    assert lake.ask("offers", D24, AFTER_24) == [1]


def test_a_parcel_counts_on_the_day_it_was_accepted_and_the_day_it_was_delivered(
    lake: Lake,
) -> None:
    parcel = {"tracking_number": "1", "cost": "55", "accepted_at": utc(23, 9)}
    delivered = {"delivered_at": utc(24, 9), "_valid_from": utc(24, 9), "_known_from": AFTER_24}
    lake.put(
        "parcels",
        parcel | {"_valid_to": utc(24, 9), "_end_known_from": AFTER_24},
        parcel | delivered | {"_valid_to": utc(25, 9), "_end_known_from": AFTER_25},
        parcel | delivered | {"cost": "62.50", "_valid_from": utc(25, 9), "_known_from": AFTER_25},
    )

    assert lake.ask("delivery_cost", D23, AFTER_23, AFTER_24, AFTER_25) == [55, 55, Decimal("62.5")]
    assert lake.ask("parcels_accepted", D23, AFTER_25) == [1]
    assert lake.ask("parcels_delivered", D24, AFTER_24) == [1]
    assert lake.ask("parcels_accepted", D24, AFTER_24) == [0]


def test_a_list_counts_until_another_takes_its_place(lake: Lake) -> None:
    line = {"seller_id": 1, "list_date": D23, "_file": "", "_uploaded_at": utc(23)}
    lake.put(
        "price_lists",
        line | {"product_id": 1, "price": "10", "_known_from": AFTER_23, "_known_to": AFTER_24},
        line | {"product_id": 2, "price": "20", "_known_from": AFTER_23, "_known_to": AFTER_24},
        line | {"product_id": 1, "price": "11", "_known_from": AFTER_24},
    )

    assert lake.ask("products_listed", D23, AFTER_23, AFTER_24) == [2, 1]
    assert lake.ask("prices_listed", D23, AFTER_23, AFTER_24) == [30, 11]


def test_a_day_without_a_return_has_no_refunds(lake: Lake) -> None:
    lake.put("returns", {"id": 1, "refund_amount": "7.50", "created_at": utc(24, 9)})

    assert lake.ask("refunds", D23, AFTER_24) == [0]
    assert lake.ask("refunds", D24, AFTER_24) == [Decimal("7.50")]


def test_the_shop_at_any_moment(lake: Lake) -> None:
    lake.put(
        "offers",
        {
            "id": 1,
            "price": "10",
            "status": "active",
            "_valid_to": utc(23, 12),
            "_end_known_from": AFTER_23,
        },
        {
            "id": 1,
            "price": "12",
            "status": "active",
            "_valid_from": utc(23, 12),
            "_known_from": AFTER_23,
        },
        {
            "id": 2,
            "price": "5",
            "status": "removed",
            "_valid_from": utc(23, 14),
            "_known_from": AFTER_23,
        },
    )
    lake.put("orders", {"id": 1, "status": "placed", "_valid_from": utc(23, 13)})

    def at(moment: datetime, known_at: datetime | None = None) -> tuple[object, ...]:
        found = shop_at(lake.catalog, CONTRACTS, moment, known_at)
        return tuple(found[name] for name in ("offers", "price_total", "orders_to_ship"))

    assert at(utc(23, 11, 59)) == (1, 10, 0)
    assert at(utc(23, 12)) == (1, 12, 0)
    assert at(utc(23, 15)) == (2, 17, 1)
    # In the afternoon nobody had heard of the new price and of the second offer.
    assert at(utc(23, 15), known_at=utc(23, 15)) == (1, 10, 1)
