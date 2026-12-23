"""How old is the newest thing that the lake has of its sources? A load that finds nothing new is no
failure, so nobody else notices when a source has gone silent."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.clock import KYIV
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.lake.tables import moment

# The warehouse's numbers are made every night.
NUMBERS_ALLOWED = timedelta(hours=12)


@dataclass(frozen=True)
class Freshness:
    table: str
    newest: datetime | None
    now: datetime
    allowed: timedelta

    @property
    def age(self) -> timedelta | None:
        return None if self.newest is None else self.now - self.newest

    @property
    def fresh(self) -> bool:
        return self.age is not None and self.age <= self.allowed


def freshness(catalog: Catalog, contract: TableContract, now: datetime) -> Freshness:
    """For a table whose contract says how old its newest row may be."""
    if contract.fresh_within_hours is None:
        raise ValueError(f"the contract of {contract.table} does not say how fresh it has to be")
    allowed = timedelta(hours=contract.fresh_within_hours)
    position = open_bronze(catalog, contract).position(contract.changed_at)
    if position is None:
        newest = None
    elif contract.load == "files":
        newest = _end_of(date(1970, 1, 1) + timedelta(days=position))
    else:
        newest = moment(position)
    return Freshness(contract.table, newest, now, allowed)


def _end_of(day: date) -> datetime:
    """A file is about a whole day in Kyiv."""
    return datetime.combine(day + timedelta(days=1), time(), KYIV).astimezone(UTC)
