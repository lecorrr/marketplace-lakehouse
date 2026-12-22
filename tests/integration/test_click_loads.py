"""Clicks from the real Kafka."""

from __future__ import annotations

import json
import logging

import pytest
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from marketplace_lakehouse.checks.outside import compare_events
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.loads.events import load_events
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.kafka import Topics, create_clicks_topic, delete_topics

pytestmark = pytest.mark.integration


def click(event: str, **changes: object) -> bytes:
    sent = {
        "event_id": event,
        "type": "search",
        "visitor_id": event,
        "device": "ios",
        "happened_at": "2026-09-23T10:00:00Z",
        "received_at": "2026-09-23T10:00:01Z",
    }
    return json.dumps(sent | changes).encode()


def send(lab: Lab, *messages: bytes, partition: int | None = None) -> None:
    """One message after the other goes to the next partition, or all of them to one."""
    producer = Producer({"bootstrap.servers": lab.settings.kafka_bootstrap})
    for n, message in enumerate(messages):
        where = n % 6 if partition is None else partition
        producer.produce(lab.settings.clicks_topic, message, partition=where)
    assert producer.flush(30) == 0


def load(lab: Lab, events_per_commit: int = 1_000) -> Loaded:
    with Topics.connect(lab.settings) as topics:
        return load_events(
            topics,
            lab.settings.clicks_topic,
            lab.catalog,
            lab.contracts["clicks"],
            events_per_commit=events_per_commit,
        )


def events_in_lake(lab: Lab) -> list[str]:
    rows = open_bronze(lab.catalog, lab.contracts["clicks"]).read("event_id")
    return sorted(filter(None, rows["event_id"].to_pylist()))


def every_message_once(lab: Lab) -> bool:
    with Topics.connect(lab.settings) as topics:
        return compare_events(
            topics, lab.settings.clicks_topic, lab.catalog, lab.contracts["clicks"]
        ).equal


def test_many_small_commits_load_every_event_once(lab: Lab) -> None:
    send(lab, *(click(f"a{n:03}") for n in range(100)))

    first, second = load(lab, events_per_commit=7), load(lab)

    assert (first.rows, first.rejected, second.rows) == (100, 0, 0)
    assert events_in_lake(lab) == [f"a{n:03}" for n in range(100)]
    assert every_message_once(lab)


def test_a_wrong_event_costs_nothing_but_itself(lab: Lab) -> None:
    before = events_in_lake(lab)
    send(lab, click("b1"), b'{"event_id": "b2', click("b3", device=None), click("b4"))

    loaded = load(lab)

    assert (loaded.rows, loaded.rejected) == (4, 2)
    assert events_in_lake(lab) == sorted([*before, "b1", "b3", "b4"])
    assert every_message_once(lab)


def test_a_new_field_is_named_once_and_not_loaded(
    lab: Lab, caplog: pytest.LogCaptureFixture
) -> None:
    send(lab, *(click(f"c{n}", referrer="https://example.com") for n in range(12)))

    with caplog.at_level(logging.WARNING):
        load(lab)

    assert caplog.messages == ["clicks.referrer is not in the contract and is not loaded"]


def test_events_kafka_no_longer_has_are_given_up(
    lab: Lab, caplog: pytest.LogCaptureFixture
) -> None:
    load(lab)
    send(lab, click("d1"), click("d2"), partition=0)
    with Topics.connect(lab.settings) as topics:
        _, end = topics.bounds(lab.settings.clicks_topic)[0]
    until = TopicPartition(lab.settings.clicks_topic, 0, end)
    kafka = AdminClient({"bootstrap.servers": lab.settings.kafka_bootstrap})
    kafka.delete_records([until])[until].result(30)
    send(lab, click("d3"), partition=0)

    with caplog.at_level(logging.WARNING):
        loaded = load(lab)

    assert loaded.rows == 1
    assert caplog.messages == [
        f"bronze.clicks: events {end - 2} to {end - 1} of partition 0 are gone, "
        "Kafka kept them for too short"
    ]
    assert "d3" in events_in_lake(lab)
    assert every_message_once(lab)


def test_a_topic_that_was_created_again_needs_a_new_table(lab: Lab) -> None:
    load(lab)
    delete_topics(lab.settings, [lab.settings.clicks_topic])
    with pytest.raises(SourceError, match=r"Kafka has no topic .*: `mlh prepare` creates it"):
        load(lab)
    create_clicks_topic(lab.settings)
    send(lab, click("e1"))
    with pytest.raises(SourceError, match=r"created again.*mlh set-aside clicks"):
        load(lab)

    aside = lab.set_aside("clicks")
    load(lab)

    assert events_in_lake(lab) == ["e1"]
    assert lab.catalog.load_table(aside).scan().count() > 100
