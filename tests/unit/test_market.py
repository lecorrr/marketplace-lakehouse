from __future__ import annotations

from collections import Counter
from datetime import date, timedelta
from decimal import Decimal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from support.book import Book

from marketplace_lakehouse.shop.columns import start_of_day
from marketplace_lakehouse.shop.day import Day
from marketplace_lakehouse.shop.market import Market
from marketplace_lakehouse.shop.profiles import PROFILES

TINY = PROFILES["tiny"]
OPENED = date(2026, 9, 23)


def play(seed: int, days: int, start: date = OPENED) -> tuple[Book, list[Day]]:
    market = Market(TINY, seed, start)
    book = Book(market)
    played = []
    for _ in range(days):
        played.append(market.next_day())
        book.apply(played[-1])
    return book, played


def test_the_same_inputs_give_the_same_shop() -> None:
    first, second, other = (Market(TINY, seed, OPENED) for seed in (7, 7, 8))

    assert first.opening() == second.opening() != other.opening()
    assert [first.next_day() for _ in range(5)] == [second.next_day() for _ in range(5)]


def test_the_opening_is_only_before_the_first_day() -> None:
    market = Market(TINY, 7, OPENED)
    market.next_day()

    with pytest.raises(ValueError, match="already on day 1"):
        market.opening()


@settings(max_examples=15, deadline=None)
@given(seed=st.integers(0, 2**32))
def test_the_truth_agrees_with_a_second_bookkeeper(seed: int) -> None:
    market = Market(TINY, seed, OPENED)
    book = Book(market)
    for _ in range(12):
        day = market.next_day()
        book.apply(day)
        truth, sold = day.truth, book.on(day, "order_items", "created_at")
        offers = book.rows("offers")

        assert truth.orders_placed == len(book.on(day, "orders", "placed_at"))
        assert truth.orders_cancelled == len(book.on(day, "orders", "cancelled_at"))
        assert truth.items_sold == sum(item["quantity"] for item in sold)
        assert truth.turnover == book.money(sold)
        refunds = [row["refund_amount"] for row in book.on(day, "returns", "created_at")]
        assert truth.refunds == sum(refunds, Decimal(0))
        assert truth.offers == len(offers)
        assert truth.offers_on_sale == sum(offer["status"] == "active" for offer in offers)
        assert truth.price_total == sum(offer["price"] for offer in offers)
        assert truth.offer_versions == book.offer_versions
        known = market.numbers_so_far()
        assert {day: (of["turnover_kept"], of["commission"]) for day, of in known.items()} == (
            book.earned()
        )


@settings(max_examples=15, deadline=None)
@given(seed=st.integers(0, 2**32))
def test_the_shop_never_breaks_its_own_rules(seed: int) -> None:
    book, days = play(seed, 15)

    offers = book.rows("offers")
    assert all(offer["stock"] >= 0 and offer["price"] > 0 for offer in offers)
    assert all(
        offer["old_price"] is None or offer["old_price"] > offer["price"] for offer in offers
    )
    pairs = Counter((offer["product_id"], offer["seller_id"]) for offer in offers)
    assert set(pairs.values()) == {1}
    parcels = Counter(
        (parcel["order_id"], parcel["seller_id"]) for parcel in book.rows("shipments")
    )
    assert set(parcels.values()) <= {1}
    for order in book.rows("orders"):
        assert (order["status"] == "delivered") == (order["delivered_at"] is not None)
        assert (order["status"] == "cancelled") == (order["cancelled_at"] is not None)
        assert order["status"] != "delivered" or order["paid_at"] is not None
    for day in days:
        end = day.ends_at
        assert all(
            row["updated_at"] < end for change in day.changes for row in change.rows.to_pylist()
        )


def test_an_item_costs_what_the_offer_cost_at_that_moment() -> None:
    market = Market(TINY, 7, OPENED)
    prices = {
        row["id"]: [(row["updated_at"], row["price"])]
        for row in market.opening()["offers"].to_pylist()
    }
    checked = 0
    for _ in range(20):
        day = market.next_day()
        for row in day.added["offers"].to_pylist():
            prices[row["id"]] = [(row["updated_at"], row["price"])]
        for change in day.changes:
            if change.table == "offers":
                for row in change.rows.to_pylist():
                    prices[row["id"]].append((row["updated_at"], row["price"]))
        for item in day.added["order_items"].to_pylist():
            known = [price for at, price in prices[item["offer_id"]] if at <= item["created_at"]]
            assert item["unit_price"] == known[-1]
            checked += 1
    assert checked > 100


def test_the_day_the_clocks_go_back_has_25_hours() -> None:
    _, days = play(7, 3, start=date(2026, 10, 24))
    long_day = days[1]

    # Aware datetimes in one zone subtract by the wall clock, so compare them as instants.
    length = long_day.ends_at.timestamp() - start_of_day(long_day.day).timestamp()
    assert timedelta(seconds=length) == timedelta(hours=25)
    orders = long_day.added["orders"]["placed_at"].to_pylist()
    assert all(start_of_day(long_day.day) <= at < long_day.ends_at for at in orders)


def test_a_commission_can_be_corrected_after_it_took_effect() -> None:
    book, _ = play(7, 6)
    announced, corrected = book.rows("commission_rates")[-2:]

    assert announced["valid_from"] > announced["created_at"].date()
    assert corrected["valid_from"] < corrected["created_at"].date()
