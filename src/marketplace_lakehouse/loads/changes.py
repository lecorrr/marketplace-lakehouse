"""Loading captured changes from Kafka."""

from __future__ import annotations

from collections.abc import Iterable, Iterator

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.lake.bronze import BRONZE, UNFINISHED, open_bronze
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.debezium import to_rows
from marketplace_lakehouse.sources.kafka import Topics

CHANGES_PER_COMMIT = 250_000


def load_changes(
    topics: Topics,
    settings: Settings,
    catalog: Catalog,
    contracts: Iterable[TableContract],
    *,
    namespace: str = BRONZE,
    changes_per_commit: int = CHANGES_PER_COMMIT,
) -> Iterator[Loaded]:
    """Loads what Kafka has now, yielding each table when it has caught up."""
    for contract in contracts:
        table = open_bronze(catalog, contract, namespace)
        last = table.position("_offset")
        start = 0 if last is None else last + 1
        topic = settings.changes_topic(contract.table)
        first, end = _bounds(topics, topic)
        if not first <= start <= end:
            what = "changes in between are gone" if start < first else "topic was created again"
            raise SourceError(
                f"{table.name} goes on from offset {start}, but {topic} has {first} to {end}: "
                f"the {what}. `mlh recapture --anew {contract.table}` begins the table again"
            )
        rows = 0
        while start < end:
            messages = topics.read(topic, 0, start, end, changes_per_commit)
            # With fewer than that many it has come to the end. There can be none at all: Kafka's
            # own marks have offsets too.
            start = messages[-1].offset + 1 if len(messages) >= changes_per_commit else end
            note = {UNFINISHED: "true"} if start < end else {}
            rows += table.append([to_rows(messages, contract)], note)
        yield Loaded(contract.table, "changes", rows)


def _bounds(topics: Topics, topic: str) -> tuple[int, int]:
    """Of the topic's only partition. A table without a row has no topic yet."""
    partitions = topics.bounds(topic)
    if len(partitions) > 1:
        raise SourceError(f"{topic} has {len(partitions)} partitions, not one")
    return partitions.get(0, (0, 0))
