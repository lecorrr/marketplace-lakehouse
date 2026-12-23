"""The shop at some moment, from a small history written by hand."""

from __future__ import annotations

from datetime import UTC, datetime

from pyiceberg.catalog import Catalog
from support.by_hand import CONTRACTS, HistoryByHand

from marketplace_lakehouse.history.moments import shop_at


def utc(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 9, 23, hour, minute, tzinfo=UTC)


MIDNIGHT = utc(21)


def test_the_shop_at_any_moment(catalog: Catalog) -> None:
    history = HistoryByHand(catalog)
    active = {"status": "active"}
    history.put(
        "offers",
        {"id": 1, "price": "10", "_valid_to": utc(12), "_end_known_from": MIDNIGHT} | active,
        {"id": 1, "price": "12", "_valid_from": utc(12), "_known_from": MIDNIGHT} | active,
        {
            "id": 2,
            "price": "5",
            "status": "removed",
            "_valid_from": utc(14),
            "_known_from": MIDNIGHT,
        },
    )
    history.put("orders", {"id": 1, "status": "placed", "_valid_from": utc(13)})

    def at(moment: datetime, known_at: datetime | None = None) -> tuple[object, ...]:
        found = shop_at(catalog, CONTRACTS, moment, known_at)
        return tuple(found[name] for name in ("offers", "price_total", "orders_to_ship"))

    assert at(utc(11, 59)) == (1, 10, 0)
    assert at(utc(12)) == (1, 12, 0)
    assert at(utc(15)) == (2, 17, 1)
    # In the afternoon nobody had heard of the new price and of the second offer.
    assert at(utc(15), known_at=utc(15)) == (1, 10, 1)
