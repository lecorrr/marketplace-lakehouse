"""Reading a topic between two offsets.

How far the lake has read comes from the lake, never from Kafka's consumer groups, which would be
a second opinion about the same thing. A captured table's topic has one partition: its changes
keep the order they were committed in, and one number says how far the lake is. The clicks have
several, each with a number of its own.
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Iterator
from concurrent.futures import Future
from contextlib import contextmanager
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka import Message as KafkaMessage
from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]  # public

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.sources.messages import Message

CLICK_PARTITIONS = 6
KEPT_MS = 7 * 24 * 3600 * 1000

_PATIENCE_SECONDS = 30.0
_POLL_SECONDS = 0.2
_POLL_MESSAGES = 10_000
_THERE_ALREADY = {KafkaError.TOPIC_ALREADY_EXISTS}
_GONE_ALREADY = {KafkaError.UNKNOWN_TOPIC_OR_PART}
_NO_LEADER_YET = {KafkaError.LEADER_NOT_AVAILABLE, KafkaError.NOT_LEADER_FOR_PARTITION}
_ONLY_ERRORS = 3  # as syslog counts them


def client(settings: Settings) -> dict[str, Any]:
    """What each connection to Kafka begins with. The library would also print whatever it tries
    again, such as while Kafka is starting. Here every call checks what came of it."""
    return {"bootstrap.servers": settings.kafka_bootstrap, "log_level": _ONLY_ERRORS}


class Topics:
    def __init__(self, consumer: Consumer) -> None:
        self._consumer = consumer

    @classmethod
    @contextmanager
    def connect(cls, settings: Settings) -> Iterator[Topics]:
        consumer = Consumer(
            client(settings)
            | {
                "group.id": f"{settings.shop_database}-lake",
                "enable.auto.commit": False,
                # An offset Kafka no longer has is an error, not a reason to start elsewhere.
                "auto.offset.reset": "error",
                "enable.partition.eof": True,
                "isolation.level": "read_committed",
                # At the end of a partition the broker would hold on to a request for half a
                # second, and the next partition would have to wait for that.
                "fetch.wait.max.ms": 10,
            }
        )
        try:
            yield cls(consumer)
        finally:
            consumer.close()

    def bounds(self, topic: str) -> dict[int, tuple[int, int]]:
        """For every partition the first offset Kafka still has and the one the next message gets.

        Empty while there is no such topic.
        """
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

    def _bounds(self, topic: str) -> dict[int, tuple[int, int]]:
        known = self._consumer.list_topics(topic, timeout=_PATIENCE_SECONDS).topics[topic]
        if known.error is not None:
            if known.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                return {}
            raise KafkaException(known.error)
        return {
            partition: self._consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=_PATIENCE_SECONDS
            )
            for partition in sorted(known.partitions)
        }

    def read(self, topic: str, partition: int, start: int, end: int, limit: int) -> list[Message]:
        """Messages from `start` up to `end`, about `limit` of them at most."""
        self._consumer.assign([TopicPartition(topic, partition, start)])
        messages: list[Message] = []
        reached = start
        heard_at = time.monotonic()
        while reached < end and len(messages) < limit:
            # Returns as soon as it has that many. Asked for more, it would wait for them.
            wanted = min(_POLL_MESSAGES, end - reached)
            arrived = self._consumer.consume(wanted, timeout=_POLL_SECONDS)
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


def create_clicks_topic(settings: Settings) -> None:
    """Safe to repeat."""
    admin = AdminClient(client(settings))
    topic = NewTopic(
        settings.clicks_topic,
        num_partitions=CLICK_PARTITIONS,
        replication_factor=1,
        config={"retention.ms": str(KEPT_MS)},
    )
    _finish(admin.create_topics([topic]).values(), "create", _THERE_ALREADY)


def delete_topics(settings: Settings, topics: Iterable[str] | None = None) -> None:
    """Deletes these topics, or all of the shop's, and waits until they are gone."""
    admin = AdminClient(client(settings))
    shop = settings.shop_database
    whole_shop = (f"{shop}.", f"__debezium-heartbeat.{shop}")
    wanted = set(topics or ())
    deadline = time.monotonic() + _PATIENCE_SECONDS
    while True:
        known = admin.list_topics(timeout=_PATIENCE_SECONDS).topics
        left = [t for t in known if t in wanted or (topics is None and t.startswith(whole_shop))]
        if not left:
            return
        if time.monotonic() > deadline:
            raise SourceError(f"Kafka still has {', '.join(left)}")
        _finish(admin.delete_topics(left).values(), "delete", _GONE_ALREADY)
        time.sleep(_POLL_SECONDS)


def _finish(answers: Iterable[Future[None]], action: str, fine: set[int]) -> None:
    for answer in answers:
        error = answer.exception()
        if error is not None and error.args[0].code() not in fine:
            raise SourceError(f"cannot {action} topics: {error}") from error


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
    return offset, Message(offset, item.key(), value, item.timestamp()[1])
