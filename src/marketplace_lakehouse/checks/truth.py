"""The daily numbers in the warehouse against what really happened, which only a simulation can
tell."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

from marketplace_lakehouse.marts import Numbers


@dataclass(frozen=True)
class TruthCheck:
    """One number of one day, as a report without a mistake would have had it on some morning, and
    what the warehouse says was known then."""

    known_at: datetime
    day: date
    name: str
    happened: object
    in_warehouse: object

    @property
    def equal(self) -> bool:
        return self.happened == self.in_warehouse


def compare_with_truth(happened: Numbers, counted: Numbers) -> list[TruthCheck]:
    """Each number that happened is looked for in the warehouse, and each of the warehouse's in it.
    The simulator leaves out what did not happen on a day; the warehouse says 0."""
    return [
        TruthCheck(moment, day, name, truth.get(name, 0), found.get(name))
        for moment, by_day in happened.items()
        for day in sorted(by_day.keys() | counted.get(moment, {}).keys())
        for truth, found in [(by_day.get(day, {}), counted.get(moment, {}).get(day, {}))]
        for name in truth | found
    ]
