"""Parcels from the delivery company's API, over HTTP."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest

from marketplace_lakehouse.checks.outside import compare_parcels
from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.build import build_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.loads.parcels import load_parcels
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.carrier_api import CarrierApi

pytestmark = pytest.mark.integration

MIDNIGHT = datetime(2026, 9, 23, 21, tzinfo=UTC)


@pytest.fixture
def company(lab: Lab) -> Iterator[psycopg.Connection]:
    """The delivery company's database, without a parcel."""
    with psycopg.connect(lab.settings.shop_conninfo("shop_owner"), autocommit=True) as connection:
        connection.execute("TRUNCATE carrier.parcels")
        yield connection


def accept(company: psycopg.Connection, first: int, last: int, updated_at: datetime) -> None:
    company.execute(
        "INSERT INTO carrier.parcels (id, tracking_number, status, weight_g, cost, "
        "recipient_name, recipient_phone, accepted_at, updated_at) "
        "SELECT n, n::text, 'accepted', 500, 55, '', '', %(at)s, %(at)s "
        "FROM generate_series(%(first)s::int, %(last)s::int) n",
        {"first": first, "last": last, "at": updated_at},
    )


def load(
    lab: Lab,
    contract: TableContract,
    as_of: datetime,
    namespace: str,
    api: CarrierApi | None = None,
) -> Loaded:
    if api is not None:
        return load_parcels(api, lab.catalog, contract, as_of=as_of, namespace=namespace)
    with CarrierApi.connect(lab.settings) as connected:
        return load_parcels(connected, lab.catalog, contract, as_of=as_of, namespace=namespace)


def parcels_in_lake(lab: Lab, contract: TableContract, namespace: str) -> list[tuple[str, str]]:
    rows = open_bronze(lab.catalog, contract, namespace).read("tracking_number", "status")
    return sorted((row["tracking_number"], row["status"]) for row in rows.to_pylist())


def test_an_update_the_company_heard_of_late_is_found(
    lab: Lab, company: psycopg.Connection, namespace: str
) -> None:
    parcels = lab.contracts["parcels"]
    accept(company, 1, 1, MIDNIGHT - timedelta(hours=1))
    first = load(lab, parcels, MIDNIGHT, namespace)
    accept(company, 2, 2, MIDNIGHT - timedelta(hours=5, minutes=59))
    second = load(lab, parcels, MIDNIGHT + timedelta(days=1), namespace)

    assert (first.mode, first.rows, second.mode, second.rows) == ("full", 1, "incremental", 1)
    assert parcels_in_lake(lab, parcels, namespace) == [("1", "accepted"), ("2", "accepted")]


def test_without_going_back_that_update_would_be_lost(
    lab: Lab, company: psycopg.Connection, namespace: str
) -> None:
    """Why `late_by_hours` exists: the same story without it."""
    parcels = lab.contracts["parcels"].model_copy(update={"late_by_hours": 0})
    accept(company, 1, 1, MIDNIGHT - timedelta(hours=1))
    load(lab, parcels, MIDNIGHT, namespace)
    accept(company, 2, 2, MIDNIGHT - timedelta(hours=5, minutes=59))
    load(lab, parcels, MIDNIGHT + timedelta(days=1), namespace)

    assert parcels_in_lake(lab, parcels, namespace) == [("1", "accepted")]


def test_a_parcel_is_loaded_again_only_when_it_has_changed(
    lab: Lab, company: psycopg.Connection, namespace: str
) -> None:
    parcels = lab.contracts["parcels"]
    accept(company, 1, 1_200, MIDNIGHT - timedelta(hours=1))
    first = load(lab, parcels, MIDNIGHT, namespace)
    company.execute(
        "UPDATE carrier.parcels SET status = 'in_transit', updated_at = %s WHERE id <= 2",
        [MIDNIGHT],
    )
    at_the_same_time = load(lab, parcels, MIDNIGHT, namespace)
    second = load(lab, parcels, MIDNIGHT + timedelta(hours=1), namespace)
    third = load(lab, parcels, MIDNIGHT + timedelta(hours=2), namespace)

    assert (first.rows, second.rows, third.rows) == (1_200, 2, 0)
    assert (at_the_same_time.mode, at_the_same_time.rows) == ("up to date", 0)


def test_a_parcel_that_does_not_fit_is_kept_with_the_reason(
    lab: Lab, company: psycopg.Connection, namespace: str, caplog: pytest.LogCaptureFixture
) -> None:
    accept(company, 1, 1, MIDNIGHT - timedelta(hours=1))
    with CarrierApi.connect(lab.settings) as api:
        (good,) = api.parcels(None, MIDNIGHT)
    answer = [good, {**good, "tracking_number": "2", "status": "lost", "insured": True}]
    client = httpx.Client(
        base_url="http://carrier",
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"parcels": answer, "next": None})
        ),
    )

    with caplog.at_level(logging.WARNING):
        loaded = load_parcels(
            CarrierApi(client, attempts=1),
            lab.catalog,
            lab.contracts["parcels"],
            as_of=MIDNIGHT,
            namespace=namespace,
        )

    assert (loaded.rows, loaded.rejected) == (2, 1)
    assert caplog.messages == ["parcels.insured is not in the contract and is not loaded"]


def test_the_check_notices_what_the_lake_does_not_have(
    lab: Lab, company: psycopg.Connection
) -> None:
    accept(company, 1, 3, MIDNIGHT - timedelta(hours=1))
    list(lab.load_parcels(MIDNIGHT))
    build_history(lab.catalog, lab.contracts["parcels"], Clock())
    company.execute("UPDATE carrier.parcels SET cost = 60 WHERE id = 1")
    company.execute("DELETE FROM carrier.parcels WHERE id = 2")
    accept(company, 4, 4, MIDNIGHT - timedelta(hours=1))

    with CarrierApi.connect(lab.settings) as api:
        found = compare_parcels(api, lab.catalog, lab.contracts["parcels"])

    assert (found.missing, found.left_over, found.different) == (1, 1, 1)
