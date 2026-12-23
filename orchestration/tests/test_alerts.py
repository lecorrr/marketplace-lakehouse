"""What a person gets to read when a run has failed."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.sdk.execution_time.xcom import XCom
from apprise import Apprise
from lakehouse import alerts
from marketplace import dag

RUN = "scheduled__2026-10-25T22:00:00+00:00"
PAGE = f"http://airflow/dags/marketplace/runs/{RUN}"

Sent = list[tuple[str, str]]


def context(**more: Any) -> Any:
    midnight = SimpleNamespace(run_after=datetime(2026, 10, 25, 22, tzinfo=UTC))
    return {"dag": dag, "run_id": RUN, "dag_run": midnight, "reason": "task_failure"} | more


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> Sent:
    messages: Sent = []

    def notify(self: object, title: str, body: str) -> bool:
        messages.append((title, body))
        return True

    monkeypatch.setenv(alerts.ADDRESS, "json://somebody:secret@host/")
    monkeypatch.setattr(Apprise, "notify", notify)
    return messages


def with_states(
    monkeypatch: pytest.MonkeyPatch, states: dict[str, str], reasons: dict[str, str]
) -> None:
    """What the tasks of the run have come to, and what those that failed have left."""
    monkeypatch.setattr(RuntimeTaskInstance, "get_task_states", lambda **_: {RUN: states})
    monkeypatch.setattr(XCom, "get_one", lambda *, task_id, **_: reasons.get(task_id))


def test_one_message_for_everything_that_has_failed(
    monkeypatch: pytest.MonkeyPatch, sent: Sent
) -> None:
    states = {
        "load_carrier": "failed",
        "build_carrier": "upstream_failed",
        "check_volumes": "failed",
        "load_shop": "success",
        "nothing_has_failed": "failed",
    }
    with_states(monkeypatch, states, {"load_carrier": "mlh: carrier: nobody\nanswers"})

    alerts.tell(context())

    ((title, text),) = sent
    assert title == "marketplace has failed"
    began, carrier, volumes, page = text.split("\n\n")
    assert began == "The run of 2026-10-26 00:00:"
    assert carrier.startswith("load_carrier\nmlh: carrier: nobody\nanswers\nFirst: see who did not")
    assert volumes.startswith("check_volumes\nIt has not said why. Its log may know more.\nFirst: ")
    assert page == PAGE


def test_a_run_that_took_too_long(monkeypatch: pytest.MonkeyPatch, sent: Sent) -> None:
    with_states(monkeypatch, {"warehouse": "skipped"}, {})

    alerts.tell(context(reason="timed_out"))

    assert sent[0][1] == f"The run of 2026-10-26 00:00: timed_out\n\n{PAGE}"


def test_somebody_hears_of_it_whatever_happens(monkeypatch: pytest.MonkeyPatch, sent: Sent) -> None:
    def unreachable(**_: object) -> None:
        raise ConnectionError("no answer")

    monkeypatch.setattr(RuntimeTaskInstance, "get_task_states", unreachable)

    alerts.tell(context())

    assert sent[0][1].startswith("What it was could not be found out: ConnectionError('no answer')")


def test_without_an_address_it_is_logged(
    monkeypatch: pytest.MonkeyPatch, sent: Sent, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv(alerts.ADDRESS)
    with_states(monkeypatch, {"upkeep": "failed"}, {})

    alerts.tell(context())

    assert sent == []
    assert "MLH_ALERT_URL is not set, so nobody hears this: marketplace has failed" in caplog.text


def test_the_address_is_a_secret(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv(alerts.ADDRESS, "json://somebody:secret@host/")
    monkeypatch.setattr(Apprise, "notify", lambda *_, **__: False)
    with_states(monkeypatch, {"upkeep": "failed"}, {"upkeep": "Trino does not answer"})

    alerts.tell(context())

    assert "nobody could be told this: marketplace has failed" in caplog.text
    assert "Trino does not answer" in caplog.text
    assert "secret" not in caplog.text
