"""Messages recorded from Debezium 3.7.1 reading PostgreSQL 18, not written by hand."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.errors import ContractError, LakehouseError, SourceError
from marketplace_lakehouse.sources.debezium import to_rows
from marketplace_lakehouse.sources.messages import Message

RECORDED = Path(__file__).parents[1] / "fixtures" / "debezium"
OFFERS = load_contracts()["offers"]


def recorded(table: str) -> list[dict[str, Any]]:
    lines = (RECORDED / f"{table}.jsonl").read_text("utf-8").splitlines()
    return [json.loads(line) for line in lines]


def message(event: dict[str, Any]) -> Message:
    key = None if event["key"] is None else json.dumps(event["key"]).encode()
    return Message(event["offset"], key, json.dumps(event["value"]).encode())


def test_rows_keep_the_order_and_exact_values() -> None:
    first_copy, inserted, updated, _, _ = recorded("offers")

    rows = to_rows([message(event) for event in (first_copy, inserted, updated)], OFFERS)

    assert rows["_op"].to_pylist() == ["r", "c", "u"]
    assert rows["_offset"].to_pylist() == [0, 1, 2]
    assert rows["_lsn"].to_pylist() == sorted(rows["_lsn"].to_pylist())
    assert rows["price"].to_pylist() == [Decimal("1999.50"), Decimal("899.00"), Decimal("1799.00")]
    assert rows["old_price"].to_pylist() == [None, None, Decimal("1999.50")]
    assert rows["created_at"][0].as_py() == datetime(2026, 9, 22, 8, 0, 0, 123456, tzinfo=UTC)


def test_a_deleted_row_keeps_only_its_key() -> None:
    deleted = recorded("offers")[3]
    # What Debezium puts there for a column PostgreSQL did not log.
    assert deleted["value"]["before"]["price"] == "0.00"

    row = to_rows([message(deleted)], OFFERS).to_pylist()[0]

    assert (row["_op"], row["id"]) == ("d", 2)
    assert {row[name] for name in OFFERS.column_names if name != "id"} == {None}


def test_an_emptied_table_stops_the_load() -> None:
    truncated = recorded("offers")[4]
    assert truncated["key"] is None

    with pytest.raises(SourceError, match="offers, offset 4: the shop emptied the table"):
        to_rows([message(truncated)], OFFERS)


def test_moments_that_have_not_come_are_null() -> None:
    rows = to_rows([message(event) for event in recorded("orders")], load_contracts()["orders"])

    assert rows["status"].to_pylist() == ["placed", "confirmed", "delivered"]
    assert [moment is None for moment in rows["paid_at"].to_pylist()] == [True, False, False]
    assert [moment is None for moment in rows["delivered_at"].to_pylist()] == [True, True, False]


@pytest.mark.parametrize(
    ("spoil", "error", "text"),
    [
        (lambda value: value["after"].pop("price"), ContractError, "contract: price"),
        (lambda value: value["after"].update(vat=20), ContractError, "contract: vat"),
        (lambda value: value["after"].update(price="1.999"), ContractError, "offers.price is not"),
        (lambda value: value["after"].update(stock="many"), ContractError, "offers.stock is not"),
        (lambda value: value.update(op="x"), SourceError, "unknown operation 'x'"),
        (lambda value: value.pop("source"), SourceError, "not a Debezium change"),
    ],
)
def test_an_event_that_cannot_be_right_stops_the_load(
    spoil: Callable[[dict[str, Any]], object], error: type[LakehouseError], text: str
) -> None:
    event = recorded("offers")[2]
    spoil(event["value"])

    with pytest.raises(error, match=text):
        to_rows([message(event)], OFFERS)


@pytest.mark.parametrize("value", [b"", b"\x00", b"\xff\xfe\xfd", b"null", b"[]"])
def test_what_is_not_a_change_stops_the_load(value: bytes) -> None:
    with pytest.raises(SourceError, match="offers, offset 9: not a Debezium change"):
        to_rows([Message(9, b"{}", value)], OFFERS)
