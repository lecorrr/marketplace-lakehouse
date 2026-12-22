"""Change capture through the real Debezium and Kafka."""

from __future__ import annotations

import time
from collections import Counter
from datetime import date

import httpx
import psycopg
import pytest
from confluent_kafka import OFFSET_END, TopicPartition
from confluent_kafka.admin import AdminClient

from marketplace_lakehouse.checks.source import compare_with_shop
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.history.build import build_history
from marketplace_lakehouse.history.tables import open_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.shop.profiles import PROFILES
from marketplace_lakehouse.sources.kafka import client, delete_topics

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def an_open_shop(lab: Lab) -> None:
    lab.simulation.open(PROFILES["tiny"], seed=7, start=date(2026, 9, 23))
    lab.start_capture()


def load(lab: Lab) -> dict[str, int]:
    list(lab.load_batch(lab.simulation.now()))
    return {table.table: table.rows for table in lab.load_captured()}


def differences(lab: Lab) -> list[str]:
    contracts = lab.contracts_of("shop")
    for contract in contracts:
        build_history(lab.catalog, contract, lab.clock())
    tables = compare_with_shop(lab.shop, lab.catalog, contracts)
    return [str(table) for table in tables if not table.equal]


def versions(lab: Lab) -> int:
    return open_history(lab.catalog, lab.contracts["offers"]).contents().rows


def ask_connector(lab: Lab, action: str, until: str) -> None:
    url = f"{lab.settings.connect_url}/connectors/{lab.settings.shop_database}/{action}"
    httpx.put(url, timeout=30).raise_for_status()
    deadline = time.monotonic() + 60
    while not (state := lab.capture.state()).startswith(until):
        assert time.monotonic() < deadline, f"asked to {action}, the connector is {state}"
        time.sleep(0.1)


def test_every_change_arrives_once(lab: Lab) -> None:
    load(lab)
    day = lab.simulation.advance()
    changed = Counter({"offers": day.purged_offers.num_rows})
    for table, rows in day.added.items():
        changed[table] += rows.num_rows
    for change in day.changes:
        changed[change.table] += change.rows.num_rows

    loaded = load(lab)

    assert loaded == {name: changed[name] for name in ("offers", "orders", "shipments")}
    assert load(lab) == {"offers": 0, "orders": 0, "shipments": 0}
    assert differences(lab) == []


def test_no_version_of_an_offer_is_lost(lab: Lab) -> None:
    for _ in range(3):
        truth = lab.simulation.advance().truth
    load(lab)

    assert differences(lab) == []
    assert versions(lab) == truth.offer_versions


def test_a_new_copy_notices_what_was_deleted_in_between(lab: Lab, app: psycopg.Connection) -> None:
    load(lab)
    lab.capture.remove()
    deleted = app.execute(
        "DELETE FROM offers WHERE id IN (SELECT id FROM offers ORDER BY id LIMIT 3) RETURNING id"
    ).fetchall()
    assert len(deleted) == 3

    lab.start_capture()
    load(lab)

    assert differences(lab) == []


def test_capture_that_lost_its_place_says_so_and_can_start_again(
    lab: Lab, app: psycopg.Connection
) -> None:
    load(lab)
    ask_connector(lab, "stop", until="STOPPED")
    with pytest.raises(SourceError, match="the connector is STOPPED"):
        load(lab)
    lab.capture.drop_slot()
    app.execute("UPDATE offers SET stock = stock + 1")
    ask_connector(lab, "resume", until="FAILED")
    with pytest.raises(SourceError, match=r"change capture failed: .*no longer available"):
        load(lab)

    lab.recapture()
    load(lab)

    assert differences(lab) == []


def test_changes_kafka_no_longer_has_stop_the_load(lab: Lab, app: psycopg.Connection) -> None:
    load(lab)
    app.execute("UPDATE offers SET stock = stock + 1")
    lab.capture.wait_until_captured()
    offers = TopicPartition(f"{lab.settings.shop_database}.public.offers", 0, OFFSET_END)
    kafka = AdminClient(client(lab.settings))
    kafka.delete_records([offers])[offers].result(30)
    with pytest.raises(SourceError, match="the changes in between are gone"):
        load(lab)

    lab.recapture(anew=["offers"])
    load(lab)

    assert differences(lab) == []


def test_a_topic_that_was_created_again_stops_the_load(lab: Lab) -> None:
    load(lab)
    lab.capture.remove()
    delete_topics(lab.settings)
    lab.start_capture()
    with pytest.raises(SourceError, match="the topic was created again"):
        load(lab)

    lab.recapture(anew=["offers", "orders", "shipments"])
    load(lab)

    assert differences(lab) == []


def test_an_emptied_table_loses_its_rows_and_keeps_its_history(lab: Lab) -> None:
    load(lab)
    assert differences(lab) == []
    before = versions(lab)
    with psycopg.connect(lab.settings.shop_conninfo("shop_owner")) as owner:
        owner.execute("TRUNCATE offers")

    assert load(lab)["offers"] == 1

    assert differences(lab) == []
    assert versions(lab) == before > 0


def test_a_table_emptied_while_nobody_watched_has_to_be_emptied_again(
    lab: Lab, app: psycopg.Connection
) -> None:
    """A copy of an empty table is not a single message."""
    app.execute(
        "INSERT INTO offers (product_id, seller_id, price, stock, status) "
        "VALUES (1, 1, 10, 5, 'active')"
    )
    load(lab)
    assert differences(lab) == []
    lab.capture.remove()
    with psycopg.connect(lab.settings.shop_conninfo("shop_owner"), autocommit=True) as owner:
        owner.execute("TRUNCATE offers")
        lab.start_capture()
        load(lab)
        assert ["left_over=1" in table for table in differences(lab)] == [True]

        owner.execute("TRUNCATE offers")
        load(lab)

    assert differences(lab) == []
