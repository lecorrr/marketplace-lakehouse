"""The check of the history has to see what is wrong with it."""

from __future__ import annotations

from datetime import UTC, datetime

from pyiceberg.catalog import Catalog
from support.by_hand import CONTRACTS, HistoryByHand, Row

from marketplace_lakehouse.checks.history import HistoryReport, check_history


def at(hour: int) -> datetime:
    return datetime(2026, 9, 23, hour, tzinfo=UTC)


def offer(price: str, since: int, until: int | None = None, id_: int = 1) -> Row:
    ends = {"_valid_to": at(until), "_end_known_from": at(until)} if until else {}
    return {"id": id_, "price": price, "_valid_from": at(since)} | ends


def check(catalog: Catalog, offers: list[Row], items: list[Row]) -> HistoryReport:
    history = HistoryByHand(catalog)
    history.put("offers", *offers)
    history.put("order_items", *items)
    return check_history(catalog, CONTRACTS)


def sold(hour: int, price: str, offer: int = 1) -> Row:
    return {"id": hour, "offer_id": offer, "unit_price": price, "created_at": at(hour)}


def test_a_history_that_fits_together(catalog: Catalog) -> None:
    offers = [offer("10", 1, 5), offer("12", 5, 5), offer("11", 5, 8), offer("9", 9)]

    report = check(catalog, offers, [sold(4, "10"), sold(5, "11"), sold(10, "9")])

    assert report.consistent
    assert report.versions["offers"] == (4, 0)
    assert (report.items_sold, report.at_the_price) == (3, 3)


def test_versions_that_do_not(catalog: Catalog) -> None:
    offers = [
        *(offer("10", 1, 5), offer("11", 4, 8)),
        *(offer("10", 1, id_=2), offer("11", 4, id_=2)),
        *(offer("10", 5, 4, id_=3), offer("11", 5, id_=3)),
    ]

    report = check(catalog, offers, [])

    assert report.versions["offers"] == (6, 3)
    assert not report.consistent


def test_items_sold_at_another_price_or_without_an_offer(catalog: Catalog) -> None:
    items = [sold(2, "10"), sold(3, "11"), sold(6, "10"), sold(7, "10", offer=2)]

    report = check(catalog, [offer("10", 1, 5)], items)

    assert (report.items_sold, report.at_the_price) == (4, 1)
    assert not report.consistent
