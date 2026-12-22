from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest

from marketplace_lakehouse.checks.source import compare
from marketplace_lakehouse.checks.state import latest
from marketplace_lakehouse.compare import count_versions
from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)


def contract(load: Load) -> TableContract:
    return TableContract(
        table="offers",
        description="",
        load=load,
        columns={"id": "bigint", "stock": "integer null", "updated_at": "timestamptz null"},
    )


def read(id_: int, stock: int, updated: int, as_of: int) -> dict[str, Any]:
    """A row read from the shop; times are hours after noon."""
    return {
        "id": id_,
        "stock": stock,
        "updated_at": NOON + timedelta(hours=updated),
        "_mode": "incremental",
        "_as_of": NOON + timedelta(hours=as_of),
        "_loaded_at": NOON,
    }


def change(op: str, id_: int, stock: int | None, lsn: int, offset: int) -> dict[str, Any]:
    return {
        "id": id_,
        "stock": stock,
        "updated_at": None if stock is None else NOON + timedelta(hours=lsn),
        "_op": op,
        "_lsn": lsn,
        "_committed_at": NOON,
        "_offset": offset,
        "_loaded_at": NOON,
    }


def stocks(load: Load, rows: list[dict[str, Any]]) -> dict[int, int]:
    agreed = contract(load)
    table = latest(agreed, pa.Table.from_pylist(rows, bronze_schema(agreed)))
    return dict(zip(table["id"].to_pylist(), table["stock"].to_pylist(), strict=True))


def test_a_full_load_replaces_the_one_before() -> None:
    rows = [read(1, 5, 0, as_of=1), read(2, 7, 0, as_of=1), read(1, 4, 1, as_of=2)]

    assert stocks("full", rows) == {1: 4}


def test_an_incremental_load_adds_to_the_ones_before() -> None:
    rows = [read(1, 4, 1, as_of=2), read(1, 5, 0, as_of=1), read(2, 7, 0, as_of=1)]

    assert stocks("incremental", rows) == {1: 4, 2: 7}


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        pytest.param([change("r", 1, 5, 10, 0), change("u", 1, 4, 11, 1)], {1: 4}, id="update"),
        pytest.param([change("c", 1, 5, 10, 0), change("d", 1, None, 11, 1)], {}, id="delete"),
        pytest.param(
            [change("d", 1, None, 11, 1), change("c", 1, 9, 12, 2)], {1: 9}, id="added again"
        ),
        # Debezium repeats what Kafka had not confirmed when it was restarted.
        pytest.param(
            [change("u", 1, 5, 10, 0), change("u", 1, 4, 11, 1), change("u", 1, 5, 10, 2)],
            {1: 4},
            id="repeated after a restart",
        ),
        pytest.param(
            [change("u", 1, 4, 11, 0), change("r", 1, 3, 20, 1)], {1: 3}, id="copied again"
        ),
        pytest.param(
            [change("r", 1, 5, 10, 0), change("c", 2, 7, 11, 1), change("r", 1, 5, 20, 2)],
            {1: 5},
            id="deleted between two copies",
        ),
        # Two changes in one place of the log: an update of the key is a delete and an insert.
        pytest.param(
            [change("d", 1, None, 11, 0), change("c", 2, 5, 11, 1)], {2: 5}, id="another key"
        ),
    ],
)
def test_captured_changes_add_up(rows: list[dict[str, Any]], expected: dict[int, int]) -> None:
    assert stocks("changes", rows) == expected


def test_a_repeated_change_is_one_version() -> None:
    agreed = contract("changes")
    rows = [
        change("r", 1, 5, 10, 0),
        change("u", 1, 4, 11, 1),
        change("u", 1, 4, 11, 2),
        change("d", 1, None, 12, 3),
    ]

    table = pa.Table.from_pylist(rows, bronze_schema(agreed))

    assert count_versions(agreed, table) == 2


def test_every_kind_of_difference_is_counted() -> None:
    agreed = contract("incremental")

    def table(rows: dict[int, int | None]) -> pa.Table:
        return pa.table(
            {"id": list(rows), "stock": list(rows.values()), "updated_at": [NOON] * len(rows)},
            schema=agreed.arrow_schema,
        )

    result = compare(
        agreed,
        in_shop=table({1: 5, 2: 7, 3: None, 4: 1}),
        in_lake=table({1: 5, 2: 8, 3: None, 5: 1, 6: 1}),
    )

    assert (result.missing, result.left_over, result.different) == (1, 2, 1)
    assert not result.equal
    assert compare(agreed, table({3: None}), table({3: None})).equal
