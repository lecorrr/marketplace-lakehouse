"""Whatever arrives from outside, a message leaves one row: with its values or with the reason."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.sources.events import to_rows, unknown_fields
from marketplace_lakehouse.sources.outside import from_records

CONTRACTS = load_contracts()
CLICKS, PARCELS, LISTS = (CONTRACTS[name] for name in ("clicks", "parcels", "price_lists"))

VIEW = {
    "event_id": "068c3534dce692607cd8f0c09e01eb81",
    "type": "view_product",
    "visitor_id": "dbefbea9bec4978c",
    "device": "ios",
    "happened_at": "2026-09-23T10:00:00.250Z",
    "received_at": "2026-09-23T10:00:01Z",
    "search": None,
    "product_id": 46,
    "offer_id": 221,
    "order_id": None,
    "ip": "203.0.113.92",
    "user_agent": "Mozilla/5.0",
}


def message(**changes: object) -> bytes:
    return json.dumps(VIEW | changes).encode()


def without(field: str) -> bytes:
    return json.dumps({name: value for name, value in VIEW.items() if name != field}).encode()


def test_an_event_keeps_its_exact_values() -> None:
    (row,) = to_rows([message()], CLICKS).to_pylist()

    assert row == {
        "event_id": "068c3534dce692607cd8f0c09e01eb81",
        "type": "view_product",
        "visitor_id": "dbefbea9bec4978c",
        "device": "ios",
        "happened_at": datetime(2026, 9, 23, 10, 0, 0, 250_000, UTC),
        "received_at": datetime(2026, 9, 23, 10, 0, 1, tzinfo=UTC),
        "search": None,
        "product_id": 46,
        "offer_id": 221,
        "order_id": None,
        "_rejected": None,
    }


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"", "not a JSON event"),
        (b"<html>502</html>", "not a JSON event"),
        (message()[:60], "not a JSON event"),
        (b"[1, 2]", "event_id is missing"),
        (b"7", "event_id is missing"),
        (b"null", "event_id is missing"),
        (b'{"type": "ping"}', "event_id is missing"),
        (without("visitor_id"), "visitor_id is missing"),
        (message(product_id="N/A"), "product_id is not bigint: N/A"),
        (message(product_id=12.5), "product_id is not bigint: 12.5"),
        (message(product_id=[46]), "product_id is not bigint: [46]"),
        (message(product_id=2**70), f"product_id is not bigint: {2**70}"),
        (message(happened_at="yesterday"), "happened_at is not timestamptz: yesterday"),
        (
            message(happened_at="2026-02-30T10:00:00Z"),
            "happened_at is not timestamptz: 2026-02-30T10:00:00Z",
        ),
        (message(happened_at="2026-09-23T10:00:00"), "happened_at is not timestamptz: 2026-09-23"),
        (message(type="hover"), "broken rule: the type is known"),
        (message(product_id=None), "broken rule: a look at a product says which"),
        (message(type="purchase"), "broken rule: a purchase has its order"),
        (
            message(received_at="2026-09-23T09:59:59Z"),
            "broken rule: nothing is received before it happens",
        ),
    ],
)
def test_what_does_not_fit_is_rejected_with_a_reason(value: bytes, reason: str) -> None:
    before, row, after = to_rows([message(), value, message()], CLICKS).to_pylist()

    assert row["_rejected"].startswith(reason)
    assert before == after
    assert before["_rejected"] is None


def test_a_rejected_event_keeps_the_values_that_fit() -> None:
    (row,) = to_rows([message(product_id="N/A")], CLICKS).to_pylist()

    assert (row["product_id"], row["offer_id"]) == (None, 221)
    assert row["event_id"] == VIEW["event_id"]


def test_a_long_or_strange_value_is_shown_in_part() -> None:
    (row,) = to_rows([message(product_id="\x00" + "9" * 5_000)], CLICKS).to_pylist()

    assert row["_rejected"] == f"product_id is not bigint: {'9' * 40}"


JSON = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | st.text(),
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3),
    max_leaves=5,
)
ANYTHING = (
    st.binary(max_size=200)
    | JSON.map(lambda value: json.dumps(value).encode())
    | st.dictionaries(st.sampled_from([*VIEW]), JSON | st.sampled_from([*VIEW.values()])).map(
        lambda changes: message(**changes)
    )
)


@settings(max_examples=150, deadline=None)
@given(st.lists(ANYTHING, max_size=5))
@example([b"\xff\xfe", b'{"event_id": "\\ud800"}', b'{"event_id": "a\\u0000b"}'])
@example([b'{"a":' * 5_000])
def test_nothing_that_arrives_stops_the_others(values: list[bytes]) -> None:
    rows = to_rows([message(), *values, message()], CLICKS)

    reasons = rows["_rejected"].to_pylist()
    assert len(reasons) == len(values) + 2
    assert reasons[0] is reasons[-1] is None
    for row in rows.to_pylist():
        if row["_rejected"] is None:
            assert all(
                row[column.name] is not None for column in CLICKS.columns if not column.nullable
            )


def test_fields_nobody_agreed_on_are_noticed() -> None:
    values = [message(), message(referrer="https://example.com"), b"[1]", b"{", b'"text"']

    assert unknown_fields(values, CLICKS) == ["referrer"]


@settings(max_examples=100, deadline=None)
@given(
    st.fixed_dictionaries(
        {
            "tracking_number": st.text(st.characters(codec="utf-8", exclude_characters="\x00")),
            "weight_g": st.integers(-(10**9) + 1, 10**9 - 1),
            "cost": st.decimals("0.01", "9999999999.99", places=2),
            "accepted_at": st.datetimes(datetime(1970, 1, 2), datetime(2100, 1, 1)).map(  # noqa: DTZ001
                lambda moment: moment.replace(tzinfo=UTC)
            ),
        }
    )
)
def test_values_written_as_text_are_read_back(values: dict[str, Any]) -> None:
    sent = values | {
        "status": "accepted",
        "cost": str(values["cost"]),
        "accepted_at": values["accepted_at"].isoformat(),
        "updated_at": values["accepted_at"].isoformat(),
    }

    (row,) = from_records([sent], PARCELS).to_pylist()

    assert row["_rejected"] is None
    assert {name: row[name] for name in values} == values


@pytest.mark.parametrize(
    ("price", "read"),
    [
        (0.1 + 0.2, Decimal("0.30")),
        (1999.9, Decimal("1999.90")),
        (1e9, Decimal("1000000000.00")),
        (7, Decimal("7.00")),
        ("12.5", Decimal("12.50")),
        (True, None),
        (float("nan"), None),
        (1999.999, None),
        (10**10, None),
    ],
)
def test_a_number_from_a_sheet_is_what_the_sheet_shows(price: object, read: Decimal | None) -> None:
    line = {"seller_id": 1, "list_date": date(2026, 9, 23), "product_id": 5, "stock": 1.0}

    (row,) = from_records([line | {"price": price}], LISTS).to_pylist()

    assert row["price"] == read
    assert (row["_rejected"] is None) == (read is not None)
    assert (row["product_id"], row["stock"], row["list_date"]) == (5, 1, date(2026, 9, 23))


def test_a_reason_that_is_known_already_stays() -> None:
    (row,) = from_records([{}], LISTS, ["unreadable file: no products in it"]).to_pylist()

    assert row["_rejected"] == "unreadable file: no products in it"
