"""Loading a stream of events from a topic with several partitions.

Every partition has a position of its own, the largest offset of its rows in the lake, and the
partitions of one commit move on together. An event that Kafka has twice is loaded twice, under two
offsets; its `event_id` says that it is one event.
"""

from __future__ import annotations

import logging

import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import EVENT_COLUMNS, REJECTED, with_origin
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.lake.bronze import BRONZE, UNFINISHED, open_bronze
from marketplace_lakehouse.lake.tables import LakeTable
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.events import to_rows, unknown_fields
from marketplace_lakehouse.sources.kafka import Topics
from marketplace_lakehouse.sources.messages import Message

EVENTS_PER_COMMIT = 250_000

_LOG = logging.getLogger(__name__)


def load_events(
    topics: Topics,
    topic: str,
    catalog: Catalog,
    contract: TableContract,
    *,
    namespace: str = BRONZE,
    events_per_commit: int = EVENTS_PER_COMMIT,
) -> Loaded:
    """Loads what Kafka has now."""
    table = open_bronze(catalog, contract, namespace)
    left = _not_loaded(topics, topic, table)
    unknown: set[str] = set()
    rows = rejected = 0
    while left:
        parts = []
        room = events_per_commit
        for partition, (start, end) in list(left.items()):
            messages = topics.read(topic, partition, start, end, room)
            parts.append(_to_rows(messages, partition, contract))
            unknown.update(unknown_fields([message.value for message in messages], contract))
            if messages and len(messages) >= room and messages[-1].offset + 1 < end:
                left[partition] = (messages[-1].offset + 1, end)
            else:
                del left[partition]
            room -= len(messages)
            if room <= 0:
                break
        batch = pa.concat_tables(parts)
        rows += table.append([batch], {UNFINISHED: "true"} if left else {})
        rejected += batch.num_rows - batch[REJECTED.name].null_count
    for field in sorted(unknown):
        _LOG.warning("%s.%s is not in the contract and is not loaded", contract.table, field)
    return Loaded(contract.table, "events", rows, rejected)


def _not_loaded(topics: Topics, topic: str, table: LakeTable) -> dict[int, tuple[int, int]]:
    """From where to where each partition has events that the lake has not."""
    bounds = topics.bounds(topic)
    if not bounds:
        raise SourceError(f"Kafka has no topic {topic}: `mlh prepare` creates it")
    loaded = table.positions("_offset", per="_partition")
    left = {}
    for partition, (first, end) in bounds.items():
        start = loaded.get(partition, -1) + 1
        if start > end:
            raise SourceError(
                f"{table.name} goes on from offset {start} of partition {partition}, but {topic} "
                f"ends at {end}: the topic was created again. "
                f"`mlh set-aside {table.name.rsplit('.')[-1]}` lets the next load begin a new table"
            )
        if start < first:
            # Nobody can bring them back, and waiting would only cost more of them.
            _LOG.warning(
                "%s: events %d to %d of partition %d are gone, Kafka kept them for too short",
                table.name,
                start,
                first - 1,
                partition,
            )
            start = first
        if start < end:
            left[partition] = (start, end)
    return left


def _to_rows(messages: list[Message], partition: int, contract: TableContract) -> pa.Table:
    return with_origin(
        to_rows([message.value for message in messages], contract),
        EVENT_COLUMNS,
        _partition=partition,
        _offset=[message.offset for message in messages],
        # Kafka counts in milliseconds, the lake in microseconds.
        _arrived_at=[message.arrived_ms * 1000 for message in messages],
    )
