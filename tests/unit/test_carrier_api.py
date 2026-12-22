"""The client of the delivery company's API, against answers made up here."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

import httpx
import pytest

from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.sources.carrier_api import CarrierApi

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)

Answer = Callable[[httpx.Request], httpx.Response]


class Company:
    """Gives one prepared answer after the other and remembers what it was asked."""

    def __init__(self, *answers: httpx.Response | Exception) -> None:
        self.answers = list(answers)
        self.asked: list[dict[str, str]] = []
        self.waited: list[float] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.asked.append(dict(request.url.params))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def parcels(self, since: datetime | None = None) -> list[object]:
        client = httpx.Client(base_url="http://carrier", transport=httpx.MockTransport(self))
        api = CarrierApi(client, attempts=4, sleep=self.waited.append)
        return [parcel["tracking_number"] for parcel in api.parcels(since, NOON)]


def page(*numbers: str, after: str | None = None) -> httpx.Response:
    parcels = [{"tracking_number": number} for number in numbers]
    return httpx.Response(200, json={"parcels": parcels, "next": after})


def test_every_page_is_asked_for() -> None:
    company = Company(page("1", "2", after="x"), page("3"))

    assert company.parcels(since=NOON.replace(hour=6)) == ["1", "2", "3"]

    window = {
        "updated_from": "2026-09-23T06:00:00+00:00",
        "updated_to": "2026-09-23T12:00:00+00:00",
    }
    assert company.asked == [window, window | {"after": "x"}]


def test_a_first_load_asks_for_everything() -> None:
    company = Company(page())

    assert company.parcels() == []
    assert company.asked == [{"updated_to": "2026-09-23T12:00:00+00:00"}]


def test_it_waits_as_long_as_it_is_told_and_otherwise_ever_longer() -> None:
    company = Company(
        httpx.Response(429, headers={"Retry-After": "7"}),
        httpx.Response(503),
        httpx.ConnectError("refused"),
        page("1"),
    )

    assert company.parcels() == ["1"]
    assert company.waited == [7, 2, 4]


def test_it_does_not_wait_for_ever() -> None:
    company = Company(httpx.Response(429, headers={"Retry-After": "86400"}), page("1"))

    assert company.parcels() == ["1"]
    assert company.waited == [60]


def test_it_gives_up_and_says_what_the_last_problem_was() -> None:
    company = Company(*[httpx.Response(503)] * 3, httpx.ReadTimeout("no answer"))

    with pytest.raises(SourceError, match="still fails after 4 attempts: ReadTimeout no answer"):
        company.parcels()

    assert len(company.waited) == 3


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (httpx.Response(401, text="unknown key"), "refused GET /v1/parcels: 401 unknown key"),
        (httpx.Response(200, text="<html>"), "answered with no JSON"),
        (httpx.Response(200, json={"items": []}), "something else than parcels: KeyError"),
        (httpx.Response(200, json=[1]), "something else than parcels: TypeError"),
        (httpx.Response(200, json={"parcels": [7], "next": None}), "something else than parcels"),
    ],
)
def test_an_answer_that_will_not_get_better_is_not_asked_for_again(
    answer: httpx.Response, message: str
) -> None:
    company = Company(answer)

    with pytest.raises(SourceError, match=message):
        company.parcels()

    assert company.waited == []
