"""The daily numbers in the lake against what really happened, which only a simulation can tell."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

from marketplace_lakehouse.checks.numbers import (
    Numbers,
    offers_now,
    parcel_numbers,
    price_list_numbers,
    shop_numbers,
    visit_numbers,
)
from marketplace_lakehouse.checks.state import read_latest
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import REJECTED
from marketplace_lakehouse.lake.bronze import open_bronze

_KYIV = ZoneInfo("Europe/Kyiv")


@dataclass(frozen=True)
class TruthCheck:
    """One day's number: what happened, and what the lake says."""

    day: date
    name: str
    happened: object
    in_lake: object

    @property
    def equal(self) -> bool:
        return self.happened == self.in_lake


def compare_with_truth(
    catalog: Catalog, contracts: Mapping[str, TableContract], happened: Numbers
) -> list[TruthCheck]:
    """`happened` has all days there were. Each number is looked for in the lake, and each of the
    lake's numbers in it."""
    counted = _count(catalog, contracts, sorted(happened))
    return [
        TruthCheck(day, name, happened.get(day, {}).get(name), counted.get(day, {}).get(name))
        for day in sorted(happened.keys() | counted.keys())
        for name in happened.get(day, {}) | counted.get(day, {})
    ]


def _count(catalog: Catalog, contracts: Mapping[str, TableContract], days: list[date]) -> Numbers:
    latest = {
        name: read_latest(catalog, contracts[name])
        for name in ("orders", "order_items", "returns", "offers", "parcels", "price_lists")
    }
    counted: Numbers = {}
    for numbers in (
        shop_numbers(latest["orders"], latest["order_items"], latest["returns"]),
        {day: offers_now(latest["offers"]) for day in days[-1:]},
        *(visits_on(catalog, contracts["clicks"], day) for day in days),
        parcel_numbers(latest["parcels"]),
        price_list_numbers(latest["price_lists"]),
    ):
        _add(counted, numbers)
    return counted


def visits_on(catalog: Catalog, clicks: TableContract, day: date) -> Numbers:
    """There are too many clicks to look at all of them at once."""
    start = datetime(day.year, day.month, day.day, tzinfo=_KYIV)
    end = start + timedelta(days=1)  # of the calendar, however many hours it has
    events = open_bronze(catalog, clicks).read(
        "event_id",
        "type",
        "visitor_id",
        "happened_at",
        REJECTED.name,
        where=And(
            GreaterThanOrEqual(term="happened_at", value=start.astimezone(UTC)),
            LessThan(term="happened_at", value=end.astimezone(UTC)),
        ),
    )
    return visit_numbers(events)


def _add(total: Numbers, numbers: Numbers) -> None:
    for day, of_the_day in numbers.items():
        total.setdefault(day, {}).update(of_the_day)
