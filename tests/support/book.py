"""A second bookkeeper for the simulated shop: plain dictionaries, one row at a time.

It applies the same rows the database gets and knows nothing of the simulator's arrays, so when
both arrive at the same numbers, neither is counting its own mistakes.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from marketplace_lakehouse.shop.columns import start_of_day
from marketplace_lakehouse.shop.day import Day
from marketplace_lakehouse.shop.market import Market

Row = dict[str, Any]


class Book:
    def __init__(self, market: Market) -> None:
        self.tables: dict[str, dict[int, Row]] = {"orders": {}, "order_items": {}, "returns": {}}
        self.tables["shipments"] = {}
        self.offer_versions = 0
        for table, rows in market.opening().items():
            self._add(table, rows.to_pylist())

    def _add(self, table: str, rows: list[Row]) -> None:
        for row in rows:
            assert row["id"] not in self.tables.setdefault(table, {}), f"{table} {row['id']} twice"
            self.tables[table][row["id"]] = row
        if table == "offers":
            self.offer_versions += len(rows)

    def apply(self, day: Day) -> None:
        for table, rows in day.added.items():
            self._add(table, rows.to_pylist())
        for change in day.changes:
            for values in change.rows.to_pylist():
                row = self.tables[change.table][values["id"]]
                assert values["updated_at"] >= row["updated_at"], f"{change.table} goes back"
                row.update(values)
            if change.table == "offers":
                self.offer_versions += change.rows.num_rows
        for row in day.purged_offers.to_pylist():
            assert self.tables["offers"].pop(row["id"])["status"] == "removed"

    def rows(self, table: str) -> list[Row]:
        return list(self.tables[table].values())

    def on(self, day: Day, table: str, moment: str) -> list[Row]:
        """The rows whose `moment` falls on the day, by the clock in Kyiv."""
        start, end = start_of_day(day.day).astimezone(UTC), day.ends_at.astimezone(UTC)
        return [row for row in self.rows(table) if _between(row[moment], start, end)]

    def money(self, rows: list[Row]) -> Decimal:
        return sum((row["quantity"] * row["unit_price"] for row in rows), Decimal(0))


def _between(moment: datetime | None, start: datetime, end: datetime) -> bool:
    return moment is not None and start <= moment < end
