"""The daily numbers in the lake against what really happened, which only a simulation can tell."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.numbers import Numbers, daily_numbers


@dataclass(frozen=True)
class TruthCheck:
    """One number of one day, as a report without a mistake would have had it at some moment, and
    what the lake says it knew then."""

    known_at: datetime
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
    """Each number that happened is looked for in the lake, and each of the lake's in it."""
    days = sorted({day for by_day in happened.values() for day in by_day})
    counted = daily_numbers(catalog, contracts, days, happened)
    return [
        TruthCheck(moment, day, name, truth.get(name), lake.get(name))
        for moment, by_day in happened.items()
        for day in sorted(by_day.keys() | counted[moment].keys())
        for truth, lake in [(by_day.get(day, {}), counted[moment].get(day, {}))]
        for name in truth | lake
    ]
