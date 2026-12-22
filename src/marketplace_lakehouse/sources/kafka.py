"""Reading a topic between two offsets.

Each table has a topic with one partition: its changes keep the order they were committed in, and
one number says how far the lake has read. That number comes from the lake, never from Kafka's
consumer groups, which would be a second opinion about the same thing.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka import Message as KafkaMessage
from confluent_kafka.admin import AdminClient

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.sources.debezium import Message

_PARTITION = 0
_PATIENCE_SECONDS = 30.0
_POLL_SECONDS = 0.2
_POLL_MESSAGES = 10_000
_GONE_ALREADY = {KafkaError.UNKNOWN_TOPIC_OR_PART}
_NO_LEADER_YET = {KafkaError.LEADER_NOT_AVAILABLE, KafkaError.NOT_LEADER_FOR_PARTITION}


class Topics:
    def __init__(self, consumer: Consumer, prefix: str) -> None:
        self._consumer = consumer
        self._prefix = prefix

    @classmethod
    @contextmanager
    def connect(cls, settings: Settings) -> Iterator[Topics]:
        consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "group.id": f"{settings.shop_database}-lake",
                "enable.auto.commit": False,
                # An offset Kafka no longer has is an error, not a reason to start elsewhere.
                "auto.offset.reset": "error",
                "enable.partition.eof": True,
                "isolation.level": "read_committed",
            }
        )
        try:
            yield cls(consumer, settings.shop_database)
        finally:
            consumer.close()

    def name(self, table: str) -> str:
        return f"{self._prefix}.public.{table}"

    def bounds(self, table: str) -> tuple[int, int]:
        """The first offset Kafka still has and the one the next message will get.

        Both are 0 while the table has no topic.
        """
        topic = self.name(table)
        deadline = time.monotonic() + _PATIENCE_SECONDS
        while True:
            try:
                return self._bounds(topic)
            except KafkaException as error:
                # A topic that has just been created has no leader for a moment.
                fresh = error.args[0].code() in _NO_LEADER_YET
                if not fresh or time.monotonic() > deadline:
                    raise SourceError(f"{topic}: {error.args[0].str()}") from error
            time.sleep(_POLL_SECONDS)

    def _bounds(self, topic: str) -> tuple[int, int]:
        known = self._consumer.list_topics(topic, timeout=_PATIENCE_SECONDS).topics[topic]
        if known.error is not None:
            if known.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                return 0, 0
            raise KafkaException(known.error)
        if len(known.partitions) != 1:
            raise SourceError(f"{topic} has {len(known.partitions)} partitions, not one")
        first, end = self._consumer.get_watermark_offsets(
            TopicPartition(topic, _PARTITION), timeout=_PATIENCE_SECONDS
        )
        return int(first), int(end)

    def read(self, table: str, start: int, end: int, limit: int) -> list[Message]:
        """Messages from `start` up to `end`, about `limit` of them at most."""
        topic = self.name(table)
        self._consumer.assign([TopicPartition(topic, _PARTITION, start)])
        messages: list[Message] = []
        reached = start
        heard_at = time.monotonic()
        while reached < end and len(messages) < limit:
            arrived = self._consumer.consume(_POLL_MESSAGES, timeout=_POLL_SECONDS)
            if arrived:
                heard_at = time.monotonic()
            elif time.monotonic() - heard_at > _PATIENCE_SECONDS:
                raise SourceError(
                    f"{topic}: nothing after offset {reached} for {_PATIENCE_SECONDS:.0f} s"
                )
            for item in arrived:
                offset, message = _open(item, topic)
                if message is not None and offset < end:
                    messages.append(message)
                reached = max(reached, offset + 1)
        return messages


def delete_topics(settings: Settings, tables: Iterable[str] | None = None) -> None:
    """Deletes what was captured of these tables, or of the shop, and waits until it is gone."""
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    shop = settings.shop_database
    whole_shop = (f"{shop}.", f"__debezium-heartbeat.{shop}")
    wanted = {f"{shop}.public.{table}" for table in tables or ()}
    deadline = time.monotonic() + _PATIENCE_SECONDS
    while True:
        known = admin.list_topics(timeout=_PATIENCE_SECONDS).topics
        left = [t for t in known if t in wanted or (tables is None and t.startswith(whole_shop))]
        if not left:
            return
        if time.monotonic() > deadline:
            raise SourceError(f"Kafka still has {', '.join(left)}")
        for deleted in admin.delete_topics(left).values():
            error = deleted.exception()
            if error is not None and error.args[0].code() not in _GONE_ALREADY:
                raise SourceError(f"cannot delete topics: {error}") from error
        time.sleep(_POLL_SECONDS)


def _open(item: KafkaMessage, topic: str) -> tuple[int, Message | None]:
    """The offset, and the message there unless it only marks the end of the topic."""
    error, offset, value = item.error(), item.offset(), item.value()
    if offset is None:
        raise SourceError(f"{topic}: {error}")
    if error is not None:
        if error.code() == KafkaError._PARTITION_EOF:  # its public name
            return offset - 1, None
        raise SourceError(f"{topic}, offset {offset}: {error.str()}")
    if value is None:
        raise SourceError(f"{topic}, offset {offset}: an empty message")
    return offset, Message(offset, item.key(), value)
