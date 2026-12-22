"""Loading captured changes from Kafka."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.lake.bronze import BRONZE, open_bronze, position_column
from marketplace_lakehouse.sources.debezium import to_rows
from marketplace_lakehouse.sources.kafka import Topics

CHANGES_PER_COMMIT = 250_000


@dataclass(frozen=True)
class ChangeLoad:
    table: str
    rows: int
    commits: int


def load_changes(
    topics: Topics,
    catalog: Catalog,
    contracts: Iterable[TableContract],
    *,
    namespace: str = BRONZE,
    changes_per_commit: int = CHANGES_PER_COMMIT,
) -> Iterator[ChangeLoad]:
    """Loads what Kafka has now, yielding each table when it has caught up."""
    for contract in contracts:
        table = open_bronze(catalog, contract, namespace)
        last = table.position(position_column(contract))
        start = 0 if last is None else last + 1
        first, end = topics.bounds(contract.table)
        if not first <= start <= end:
            what = "changes in between are gone" if start < first else "topic was created again"
            raise SourceError(
                f"{table.name} goes on from offset {start}, but {topics.name(contract.table)} has "
                f"{first} to {end}: the {what}. "
                f"`mlh recapture --anew {contract.table}` begins the table again"
            )
        rows = commits = 0
        while start < end:
            messages = topics.read(contract.table, start, end, changes_per_commit)
            if not messages:
                break
            rows += table.append([to_rows(messages, contract)])
            commits += 1
            start = messages[-1].offset + 1
        yield ChangeLoad(contract.table, rows, commits)
