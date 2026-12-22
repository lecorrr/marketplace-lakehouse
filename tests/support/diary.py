"""A second bookkeeper for what comes from outside the shop: it reads what is sent, a row at a time.

Like the Book of the shop it knows nothing of the simulator's arrays.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from marketplace_lakehouse.shop.day import Outside
from marketplace_lakehouse.shop.price_lists import SentFile
from marketplace_lakehouse.sources.price_files import UnreadableFileError, read_lines

Row = dict[str, Any]

KYIV = ZoneInfo("Europe/Kyiv")


def day_in_kyiv(moment: datetime) -> date:
    return moment.astimezone(KYIV).date()


class Diary:
    def __init__(self) -> None:
        self.events: dict[str, Row] = {}
        self.copies = 0
        self.broken = 0
        self.parcels: dict[int, Row] = {}
        # The last readable list of each seller for each day, and the lines nobody can use.
        self.lists: dict[tuple[date, int], dict[int, Decimal]] = {}
        self.unusable = 0

    def write(self, outside: Outside) -> None:
        for event in outside.clicks.to_pylist():
            if event["event_id"] in self.events:
                assert self.events[event["event_id"]] == event
                self.copies += 1
            self.events[event["event_id"]] = event
        self.broken += len(outside.broken_clicks)
        for parcel in outside.new_parcels.to_pylist():
            assert parcel["id"] not in self.parcels
            self.parcels[parcel["id"]] = parcel
        for parcel in outside.changed_parcels.to_pylist():
            assert parcel["updated_at"] > self.parcels[parcel["id"]]["updated_at"]
            self.parcels[parcel["id"]] = parcel
        for file in outside.price_lists:
            self._read(file)

    def _read(self, file: SentFile) -> None:
        try:
            lines = read_lines(file.name, file.content)
        except UnreadableFileError:
            self.unusable += 1
            return
        prices: dict[int, Decimal] = {}
        for _, line in lines:
            try:
                price = Decimal(str(line["price"]))
            except InvalidOperation:
                price = Decimal(0)
            if price > 0:
                prices[int(str(line["product_id"]))] = price
            else:
                self.unusable += 1
        self.lists[file.list_date, file.seller] = prices

    def visits(self) -> dict[date, tuple[int, ...]]:
        """By day: visitors, searches, product views, additions to the cart, purchases."""
        visitors: dict[date, set[str]] = defaultdict(set)
        kinds: dict[date, list[str]] = defaultdict(list)
        for event in self.events.values():
            day = day_in_kyiv(event["happened_at"])
            visitors[day].add(event["visitor_id"])
            kinds[day].append(event["type"])
        order = ("search", "view_product", "add_to_cart", "purchase")
        return {
            day: (len(visitors[day]), *(kinds[day].count(kind) for kind in order))
            for day in sorted(kinds)
        }

    def deliveries(self) -> dict[date, tuple[int, Decimal, int]]:
        """By day: parcels accepted, what they cost, parcels delivered."""
        accepted: dict[date, list[Decimal]] = defaultdict(list)
        delivered: dict[date, int] = defaultdict(int)
        for parcel in self.parcels.values():
            accepted[day_in_kyiv(parcel["accepted_at"])].append(parcel["cost"])
            if parcel["delivered_at"] is not None:
                delivered[day_in_kyiv(parcel["delivered_at"])] += 1
        return {
            day: (len(accepted[day]), sum(accepted[day], Decimal(0)), delivered[day])
            for day in sorted(accepted.keys() | delivered.keys())
        }

    def listed(self) -> dict[date, tuple[int, Decimal]]:
        """By day: products and prices in the lists that count."""
        by_day: dict[date, list[Decimal]] = defaultdict(list)
        for (day, _), prices in self.lists.items():
            by_day[day] += prices.values()
        return {day: (len(by_day[day]), sum(by_day[day], Decimal(0))) for day in sorted(by_day)}
