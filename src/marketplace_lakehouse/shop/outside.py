"""Sending what does not go through the shop's database: clicks to Kafka, price lists to the inbox.

A day that is played again after a failure sends the same clicks and files again. The lake has to
cope with that anyway.
"""

from __future__ import annotations

from typing import Any

import duckdb
import pyarrow as pa
from confluent_kafka import Producer

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.shop.price_lists import SentFile
from marketplace_lakehouse.sources.inbox import Inbox
from marketplace_lakehouse.sources.kafka import client
from marketplace_lakehouse.sources.price_files import file_name

_PATIENCE_SECONDS = 60.0
_QUEUE = 100_000

# As a browser would write it.
_AS_SENT = """
SELECT visitor_id, to_json({
    event_id: event_id,
    type: type,
    visitor_id: visitor_id,
    device: device,
    happened_at: strftime(happened_at, '%Y-%m-%dT%H:%M:%S.%gZ'),
    received_at: strftime(received_at, '%Y-%m-%dT%H:%M:%S.%gZ'),
    search: search,
    product_id: product_id,
    offer_id: offer_id,
    order_id: order_id,
    ip: ip,
    user_agent: user_agent
})::varchar
FROM clicks
"""


def send_clicks(settings: Settings, clicks: pa.Table, broken: list[bytes]) -> None:
    """Returns when Kafka has all of them."""
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("clicks", clicks)
        messages = connection.execute(_AS_SENT).fetchall()
    every = len(messages) // (len(broken) + 1)
    for n, message in enumerate(broken, start=1):
        messages.insert(n * every, (None, message))

    failures: list[Any] = []
    producer = Producer(
        client(settings)
        | {
            "enable.idempotence": True,
            # The one Kafka's own clients use, so that a visitor stays in one partition.
            "partitioner": "murmur2_random",
            "linger.ms": 20,
            "compression.type": "zstd",
            "queue.buffering.max.messages": 2 * _QUEUE,
        }
    )
    for key, value in messages:
        producer.produce(
            settings.clicks_topic,
            value,
            key,
            on_delivery=lambda error, _: failures.append(error) if error else None,
        )
        if len(producer) > _QUEUE:
            producer.poll(0.05)
    left = producer.flush(_PATIENCE_SECONDS)
    if left or failures:
        raise SourceError(f"{left + len(failures)} clicks are not in Kafka: {failures[:1]}")


def send_price_lists(inbox: Inbox, files: list[SentFile]) -> None:
    for file in files:
        inbox.put(file_name(file.seller, file.list_date, file.name), file.content)
