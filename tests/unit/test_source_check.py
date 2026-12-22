from __future__ import annotations

from datetime import UTC, datetime

import pyarrow as pa

from marketplace_lakehouse.checks.source import compare
from marketplace_lakehouse.contracts import TableContract

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)
OFFERS = TableContract(
    source="shop",
    table="offers",
    description="",
    load="incremental",
    columns={"id": "bigint", "stock": "integer null", "updated_at": "timestamptz null"},
)


def test_every_kind_of_difference_is_counted() -> None:
    def table(rows: dict[int, int | None]) -> pa.Table:
        return pa.table(
            {"id": list(rows), "stock": list(rows.values()), "updated_at": [NOON] * len(rows)},
            schema=OFFERS.arrow_schema,
        )

    result = compare(
        OFFERS,
        at_source=table({1: 5, 2: 7, 3: None, 4: 1}),
        in_lake=table({1: 5, 2: 8, 3: None, 5: 1, 6: 1}),
    )

    assert (result.missing, result.left_over, result.different) == (1, 2, 1)
    assert not result.equal
    assert compare(OFFERS, table({3: None}), table({3: None})).equal
