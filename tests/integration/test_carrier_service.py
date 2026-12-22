"""The delivery company's API itself: pages, windows, and its bad days."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import psycopg
import pytest
from support.serving import carrier_settings, serving

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.sources.carrier_api import CarrierApi

pytestmark = pytest.mark.integration

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)


@pytest.fixture(scope="module", autouse=True)
def twenty_parcels(lab: Lab) -> None:
    """Two are updated every minute from noon on, so that a page can end between equal times."""
    with psycopg.connect(lab.settings.shop_conninfo("shop_app")) as connection:
        connection.execute(
            "INSERT INTO carrier.parcels (id, tracking_number, status, weight_g, cost, "
            "recipient_name, recipient_phone, accepted_at, updated_at) "
            "SELECT n, n::text, 'accepted', 500, 55.5, 'Коваль Олена', '+380001', %(noon)s, "
            "%(noon)s::timestamptz + (n / 2) * interval '1 minute' FROM generate_series(0, 19) n",
            {"noon": NOON},
        )


@pytest.fixture
def client(lab: Lab) -> Iterator[httpx.Client]:
    key = lab.settings.carrier_api_key.get_secret_value()
    with httpx.Client(base_url=lab.settings.carrier_url, headers={"X-Api-Key": key}) as client:
        yield client


def ask(client: httpx.Client, **query: str | int) -> Any:
    window = {"updated_to": (NOON + timedelta(days=1)).isoformat()}
    response = client.get("/v1/parcels", params=window | query)
    assert response.status_code == 200, response.text
    return response.json()


def test_a_parcel_has_exactly_these_fields(client: httpx.Client) -> None:
    (parcel,) = ask(client, limit=1)["parcels"]

    assert parcel == {
        "tracking_number": "0",
        "status": "accepted",
        "weight_g": 500,
        "cost": "55.50",
        "recipient_name": "Коваль Олена",
        "recipient_phone": "+380001",
        "accepted_at": "2026-09-23T12:00:00Z",
        "delivered_at": None,
        "updated_at": "2026-09-23T12:00:00Z",
    }


@pytest.mark.parametrize("limit", [1, 3, 20, 500])
def test_pages_add_up_to_everything_once(client: httpx.Client, limit: int) -> None:
    found: list[str] = []
    after: dict[str, str] = {}
    while True:
        page = ask(client, limit=limit, **after)
        found += [parcel["tracking_number"] for parcel in page["parcels"]]
        if page["next"] is None:
            break
        after = {"after": page["next"]}

    assert found == [str(n) for n in range(20)]


def test_a_window_has_its_start_and_not_its_end(client: httpx.Client) -> None:
    page = ask(
        client,
        updated_from=(NOON + timedelta(minutes=2)).isoformat(),
        updated_to=(NOON + timedelta(minutes=4)).isoformat(),
    )

    assert [parcel["tracking_number"] for parcel in page["parcels"]] == ["4", "5", "6", "7"]


@pytest.mark.parametrize(
    ("query", "status"),
    [
        ({"updated_to": "2026-09-23T12:00:00"}, 422),
        ({"limit": 501}, 422),
        ({"limit": 0}, 422),
        ({"after": "MjAyNg=="}, 400),
        ({"after": "not base64 at all"}, 400),
    ],
)
def test_a_wrong_question_is_refused(
    client: httpx.Client, query: dict[str, Any], status: int
) -> None:
    window = {"updated_to": NOON.isoformat()}

    assert client.get("/v1/parcels", params=window | query).status_code == status


@pytest.mark.parametrize("headers", [{}, {"X-Api-Key": "wrong"}])
def test_nobody_gets_parcels_without_the_key(lab: Lab, headers: dict[str, str]) -> None:
    window = {"updated_to": NOON.isoformat()}

    answer = httpx.get(f"{lab.settings.carrier_url}/v1/parcels", params=window, headers=headers)

    assert (answer.status_code, answer.json()) == (401, {"detail": "unknown key"})


def test_who_asks_too_fast_or_at_a_bad_moment_has_to_ask_again(lab: Lab) -> None:
    strict = carrier_settings(lab.settings, lab.settings.shop_database).model_copy(
        update={"requests_per_second": 2.0, "fail_every": 2}
    )
    with serving(strict) as address:
        here = lab.settings.model_copy(update={"carrier_url": address})
        key = {"X-Api-Key": here.carrier_api_key.get_secret_value()}
        window = {"updated_to": (NOON + timedelta(days=1)).isoformat()}
        answers = [httpx.get(f"{address}/v1/parcels", params=window, headers=key) for _ in range(3)]
        with CarrierApi.connect(here) as api:
            parcels = list(api.parcels(None, NOON + timedelta(days=1)))

    assert [answer.status_code for answer in answers] == [200, 503, 429]
    assert answers[2].headers["Retry-After"] == "1"
    assert len(parcels) == 20


def test_it_is_up_before_its_database_is(settings: Settings) -> None:
    with serving(carrier_settings(settings, "no_such_database")) as address:
        health = httpx.get(f"{address}/healthz")
        parcels = httpx.get(
            f"{address}/v1/parcels",
            params={"updated_to": NOON.isoformat()},
            headers={"X-Api-Key": settings.carrier_api_key.get_secret_value()},
        )

    assert (health.status_code, health.json()) == (200, {"status": "ok"})
    assert parcels.status_code == 503


def test_the_service_in_compose_answers(settings: Settings) -> None:
    assert httpx.get(f"{settings.carrier_url}/healthz").json() == {"status": "ok"}
    assert httpx.get(f"{settings.carrier_url}/v1/parcels?updated_to=2026-09-23T00:00:00Z").is_error
