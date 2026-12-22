"""The simulated clicks, parcels and price lists against a second bookkeeper."""

from __future__ import annotations

import io
import re
import zipfile
from collections import Counter
from dataclasses import astuple
from datetime import date, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st
from support.diary import Diary, day_in_kyiv

from marketplace_lakehouse.shop.clicks import KINDS
from marketplace_lakehouse.shop.columns import micros
from marketplace_lakehouse.shop.day import Day, Outside
from marketplace_lakehouse.shop.market import Market
from marketplace_lakehouse.shop.profiles import PROFILES

TINY = PROFILES["tiny"]
OPENED = date(2026, 9, 23)


def outside(day: Day) -> Outside:
    assert day.outside is not None
    return day.outside


@settings(max_examples=10, deadline=None)
@given(seed=st.integers(0, 2**32))
def test_the_truth_agrees_with_a_second_bookkeeper(seed: int) -> None:
    market, diary = Market(TINY, seed, OPENED), Diary()
    for _ in range(8):
        day = market.next_day()
        diary.write(outside(day))

        visits = {day: astuple(numbers) for day, numbers in market.storefront.by_day().items()}
        parcels = market.carrier.by_day(micros(day.ends_at))
        lists = market.price_lists.by_day()

        assert visits == diary.visits()
        assert {day: astuple(numbers) for day, numbers in parcels.items()} == diary.deliveries()
        assert {day: astuple(numbers) for day, numbers in lists.items()} == diary.listed()
        assert market.storefront.broken == diary.broken
        assert market.price_lists.rejected == diary.unusable
        known = market.numbers_so_far()
        for by_day in (visits, parcels, lists):
            assert by_day.keys() <= known.keys()


def test_the_shop_is_the_same_without_the_world_around_it() -> None:
    alone, visited = Market(TINY, 7, OPENED, with_outside=False), Market(TINY, 7, OPENED)

    for _ in range(4):
        without, day = alone.next_day(), visited.next_day()
        assert without.outside is None
        assert (without.added, without.changes, without.truth) == (
            day.added,
            day.changes,
            day.truth,
        )


def test_a_sheet_does_not_say_when_it_was_really_written() -> None:
    """Otherwise a shop that is played again would send other files."""
    lists = outside(Market(TINY, 7, OPENED).next_day()).price_lists
    (sheet,) = [file.content for file in lists if file.name.endswith(".xlsx")]

    with zipfile.ZipFile(io.BytesIO(sheet)) as archive:
        times = {part.date_time for part in archive.infolist()}
        properties = archive.read("docProps/core.xml").decode()

    assert times == {(2026, 9, 23, 18, 0, 0)}
    assert set(re.findall(r"\d{4}-\d\d-\d\dT[^<]+", properties)) == {"2026-09-23T18:00:00Z"}


def test_every_order_has_the_visit_that_led_to_it() -> None:
    market, diary = Market(TINY, 7, OPENED), Diary()
    bought: Counter[tuple[int, int]] = Counter()
    for _ in range(5):
        day = market.next_day()
        diary.write(outside(day))
        customer_of = {row["id"]: row["customer_id"] for row in day.added["orders"].to_pylist()}
        for item in day.added["order_items"].to_pylist():
            bought[customer_of[item["order_id"]], item["product_id"]] += 1

    purchases = [event for event in diary.events.values() if event["type"] == "purchase"]
    assert len(purchases) == sum(truth.orders_placed for truth in market.truths)
    assert len({event["order_id"] for event in purchases}) == len(purchases)
    carts = Counter(
        event["product_id"] for event in diary.events.values() if event["type"] == "add_to_cart"
    )
    needed: Counter[int] = Counter()
    for (_, product), count in bought.items():
        needed[product] += count
    assert all(carts[product] >= count for product, count in needed.items())


def test_clicks_come_late_and_twice() -> None:
    market, diary = Market(TINY, 7, OPENED), Diary()
    days_late: Counter[int] = Counter()
    for number in range(6):
        clicks = outside(market.next_day())
        diary.write(clicks)
        today = OPENED + timedelta(days=number)
        for event in clicks.clicks.to_pylist():
            days_late[(today - day_in_kyiv(event["happened_at"])).days] += 1
            assert event["received_at"] > event["happened_at"]

    assert days_late.keys() >= {0, 1, 2}
    assert days_late[0] > 20 * days_late[1] > 0
    assert 0.005 < diary.copies / len(diary.events) < 0.02
    assert set(KINDS) == {event["type"] for event in diary.events.values()}


def test_the_api_hears_of_some_scans_after_the_day_they_were_made() -> None:
    market = Market(TINY, 7, OPENED)
    late = changes = 0
    for _ in range(12):
        day = market.next_day()
        start = day.ends_at - timedelta(days=1)
        for table in (outside(day).new_parcels, outside(day).changed_parcels):
            for updated in table["updated_at"].to_pylist():
                changes += 1
                late += updated < start
                assert start - timedelta(hours=6) < updated < day.ends_at
    assert 0 < late < changes / 5
