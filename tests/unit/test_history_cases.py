"""What happens to a row, and what the history makes of it: one case each."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

from marketplace_lakehouse.contracts import Load, TableContract, load_contracts
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.history.events import new_events
from marketplace_lakehouse.history.tables import history_schema
from marketplace_lakehouse.history.versions import Merged, merge

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)
CONTRACTS = load_contracts()

Row = dict[str, Any]
# Stock, since when and until when, in hours after noon.
Version = tuple[int | None, int, int | None]


def at(hour: int) -> datetime:
    return NOON + timedelta(hours=hour)


def contract(load: Load) -> TableContract:
    return TableContract(
        source="shop",
        table="offers",
        description="",
        load=load,
        columns={"id": "bigint", "stock": "integer null", "updated_at": "timestamptz null"},
    )


def change(op: str, stock: int | None, lsn: int, id_: int = 1, updated: int | None = None) -> Row:
    """Committed at the hour of its place in the log, and loaded an hour later."""
    return {
        "id": None if op == "t" else id_,
        "stock": stock,
        "updated_at": None if stock is None else at(lsn if updated is None else updated),
        "_op": op,
        "_lsn": lsn,
        "_committed_at": at(lsn),
        "_loaded_at": at(lsn + 1),
        "_load": lsn + 1,
    }


def read(stock: int, updated: int, as_of: int, mode: str, id_: int = 1) -> Row:
    return {
        "id": id_,
        "stock": stock,
        "updated_at": at(updated),
        "_mode": mode,
        "_as_of": at(as_of),
        "_loaded_at": at(as_of),
        "_load": as_of,
    }


def take_in(load: Load, rows: list[Row]) -> Merged:
    agreed = contract(load)
    numbered = [{"_offset": n} | row for n, row in enumerate(rows)]
    schema = pa.schema([*bronze_schema(agreed), pa.field("_load", pa.int64())])
    nothing = history_schema(agreed).empty_table()
    return merge(agreed, pa.Table.from_pylist(numbered, schema), nothing, lambda _: nothing, 0)


def versions(load: Load, rows: list[Row], id_: int = 1) -> list[Version]:
    merged = take_in(load, rows)
    found = [
        (row["stock"], _hour(row["_valid_from"]), _hour(row["_valid_to"]))
        for part in (merged.ended, merged.opened)
        for row in part.to_pylist()
        if row["id"] == id_
    ]
    return sorted(found, key=lambda version: version[1])


def _hour(moment: datetime | None) -> int:
    return -1 if moment is None else int((moment - NOON).total_seconds()) // 3600


NOW = -1


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        pytest.param(
            [change("r", 5, 10, updated=2), change("u", 4, 11)], [(5, 2, 11), (4, 11, NOW)],
            id="changed",
        ),
        pytest.param([change("c", 5, 10), change("d", None, 11)], [(5, 10, 11)], id="deleted"),
        pytest.param(
            [change("c", 5, 10), change("d", None, 11), change("c", 9, 13)],
            [(5, 10, 11), (9, 13, NOW)],
            id="there again after a while",
        ),
        # Debezium repeats what Kafka had not confirmed when it was restarted.
        pytest.param(
            [change("u", 5, 10), change("u", 4, 11), change("u", 5, 10), change("u", 4, 11)],
            [(5, 10, 11), (4, 11, NOW)],
            id="repeated after a restart",
        ),
        pytest.param(
            [change("u", 5, 10), change("r", 5, 20, updated=10)], [(5, 10, NOW)],
            id="copied again and the same",
        ),
        pytest.param(
            [change("u", 5, 10), change("r", 3, 20, updated=15)], [(5, 10, 15), (3, 15, NOW)],
            id="copied again and changed in between",
        ),
        pytest.param(
            [change("r", 5, 10), change("r", 7, 10, id_=2), change("r", 7, 20, id_=2, updated=10)],
            [(5, 10, 20)],
            id="gone between two copies",
        ),
        pytest.param(
            [change("c", 5, 10), change("t", None, 11), change("c", 9, 13)],
            [(5, 10, 11), (9, 13, NOW)],
            id="in a table that was emptied",
        ),
        # An update of the key is a delete and an insert in one place of the log.
        pytest.param(
            [change("c", 5, 10, id_=2), change("d", None, 11, id_=2), change("c", 5, 11)],
            [(5, 11, NOW)],
            id="got another key",
        ),
        # Two updates in one transaction carry the same time. The first was never seen by anybody.
        pytest.param(
            [change("c", 5, 10), change("u", 6, 11), change("u", 7, 12, updated=11)],
            [(5, 10, 11), (6, 11, 11), (7, 11, NOW)],
            id="changed twice at once",
        ),
    ],
)  # fmt: skip
def test_captured_changes(rows: list[Row], expected: list[Version]) -> None:
    assert versions("changes", rows) == expected


def test_a_full_copy_ends_what_it_does_not_have() -> None:
    rows = [
        read(5, 0, 1, "full"),
        read(7, 0, 1, "full", id_=2),
        read(5, 0, 2, "full"),
        read(5, 0, 3, "full"),
    ]

    assert versions("full", rows) == [(5, 0, NOW)]
    assert versions("full", rows, id_=2) == [(7, 0, 2)]


def test_an_incremental_load_says_nothing_about_the_others() -> None:
    rows = [
        read(5, 0, 1, "full"),
        read(7, 0, 1, "full", id_=2),
        read(4, 1, 2, "incremental"),
    ]

    assert versions("incremental", rows) == [(5, 0, 1), (4, 1, NOW)]
    assert versions("incremental", rows, id_=2) == [(7, 0, NOW)]


def test_a_version_is_known_since_its_load_and_so_is_its_end() -> None:
    merged = take_in("changes", [change("c", 5, 10), change("u", 4, 13)])

    (ended,), (opened,) = merged.ended.to_pylist(), merged.opened.to_pylist()
    assert (ended["_known_from"], ended["_end_known_from"]) == (at(11), at(14))
    assert (opened["_known_from"], opened["_end_known_from"]) == (at(14), None)


def test_a_parcel_that_cannot_be_used_is_not_gone() -> None:
    parcels = CONTRACTS["parcels"]

    def parcel(number: str, load: int, reason: str | None = None) -> Row:
        return {
            "tracking_number": number,
            "status": "accepted" if reason is None else "?",
            "updated_at": NOON,
            "_mode": "full",
            "_as_of": at(load),
            "_loaded_at": at(load),
            "_load": load,
            "_rejected": reason,
        }

    rows = [parcel("1", 1), parcel("2", 1), parcel("3", 1), parcel("1", 2), parcel("2", 2, "odd")]
    schema = pa.schema([*bronze_schema(parcels), pa.field("_load", pa.int64())])
    nothing = history_schema(parcels).empty_table()
    merged = merge(parcels, pa.Table.from_pylist(rows, schema), nothing, lambda _: nothing, 0)

    assert merged.opened["tracking_number"].to_pylist() == ["1", "2"]
    assert merged.opened["status"].to_pylist() == ["accepted", "accepted"]
    assert merged.ended["tracking_number"].to_pylist() == ["3"]


def test_an_event_is_known_since_it_first_came() -> None:
    clicks = CONTRACTS["clicks"]

    def click(event: str | None, load: int, offset: int, type_: str = "search") -> Row:
        return {
            "event_id": event,
            "type": type_,
            "happened_at": NOON,
            "_partition": 0,
            "_offset": offset,
            "_loaded_at": at(load),
            "_load": load,
            "_rejected": None if event else "event_id is missing",
        }

    rows = [click("a", 1, 0), click("b", 1, 1), click("a", 2, 2, "purchase"), click(None, 2, 3)]
    schema = pa.schema([*bronze_schema(clicks), pa.field("_load", pa.int64())])
    fresh = new_events(
        clicks, pa.Table.from_pylist(rows, schema), pa.table({"event_id": ["b"]})
    ).to_pylist()

    assert [(row["event_id"], row["type"], row["_known_from"]) for row in fresh] == [
        ("a", "purchase", at(1))
    ]
