"""How much of what comes from outside cannot be used, and why."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime

from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, GreaterThanOrEqual, NotNull

from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.contracts.bronze import REJECTED
from marketplace_lakehouse.lake.bronze import DAY_OF, open_bronze

# What says where to look for a row at its source.
_PLACE: dict[Load, list[str]] = {
    "events": ["_partition", "_offset"],
    "files": ["_file", "_line"],
}
# What follows the type is the wrong value itself.
_WRONG_VALUE = re.compile(r"^(\w+ is not \S+): .*", re.DOTALL)


@dataclass(frozen=True)
class RejectedShare:
    """Of the rows from the last day that has any: earlier ones would hide what goes wrong now."""

    table: str
    day: date | None
    rows: int
    allowed: float
    # The most frequent first.
    reasons: list[tuple[str, int]]

    @property
    def rejected(self) -> int:
        return sum(count for _, count in self.reasons)

    @property
    def share(self) -> float:
        return self.rejected / self.rows if self.rows else 0.0

    @property
    def acceptable(self) -> bool:
        return self.share <= self.allowed


def rejected_rows(catalog: Catalog, contract: TableContract, limit: int) -> list[tuple[str, str]]:
    """Where the rejected rows of the last loads came from, and what is wrong with each."""
    columns = _PLACE.get(contract.load, [contract.key])
    rows = open_bronze(catalog, contract).read(
        *columns, "_loaded_at", REJECTED.name, where=NotNull(term=REJECTED.name)
    )
    newest = rows.sort_by(
        [("_loaded_at", "descending"), *((name, "ascending") for name in columns)]
    )
    return [
        (", ".join(f"{name.strip('_')} {row[name]}" for name in columns), row[REJECTED.name])
        for row in newest.slice(0, limit).to_pylist()
    ]


def rejected_share(catalog: Catalog, contract: TableContract) -> RejectedShare:
    table = open_bronze(catalog, contract)
    time = DAY_OF[contract.load]
    newest = table.position(time)
    allowed = contract.rejected_share_allowed
    if newest is None:
        return RejectedShare(contract.table, None, 0, allowed, [])
    # The table is partitioned by days in UTC.
    start = datetime.fromtimestamp(newest // 1_000_000 // 86_400 * 86_400, UTC)
    of_the_day = GreaterThanOrEqual(term=time, value=start)
    reasons = table.read(REJECTED.name, where=And(of_the_day, NotNull(term=REJECTED.name)))
    counted = Counter(
        _WRONG_VALUE.sub(r"\1", reason) for reason in reasons[REJECTED.name].to_pylist()
    )
    return RejectedShare(
        contract.table, start.date(), table.count(of_the_day), allowed, counted.most_common()
    )
