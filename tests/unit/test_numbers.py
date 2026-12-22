from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa

from marketplace_lakehouse.checks.numbers import DayNumbers, by_day
from marketplace_lakehouse.contracts import load_contracts

CONTRACTS = load_contracts()


def table(name: str, rows: list[dict[str, Any]]) -> pa.Table:
    schema = CONTRACTS[name].arrow_schema
    return pa.Table.from_pylist([dict.fromkeys(schema.names) | row for row in rows], schema)


def test_a_sale_belongs_to_its_day_in_kyiv() -> None:
    # On 25 October 2026 the day in Kyiv runs from 21:00 to 22:00 UTC the next day.
    moments = {
        1: datetime(2026, 10, 24, 20, 59, 59, tzinfo=UTC),
        2: datetime(2026, 10, 24, 21, 0, tzinfo=UTC),
        3: datetime(2026, 10, 25, 21, 59, 59, tzinfo=UTC),
        4: datetime(2026, 10, 25, 22, 0, tzinfo=UTC),
    }
    lake = {
        "orders": table(
            "orders",
            [
                {"id": n, "placed_at": at, "cancelled_at": moments[4] if n == 1 else None}
                for n, at in moments.items()
            ],
        ),
        "order_items": table(
            "order_items",
            [
                {"id": n, "order_id": n, "quantity": 2, "unit_price": Decimal(f"{n}.05")}
                for n in moments
            ],
        ),
        "returns": table(
            "returns", [{"id": 1, "refund_amount": Decimal("3.05"), "created_at": moments[3]}]
        ),
    }

    assert by_day(lake) == {
        date(2026, 10, 24): DayNumbers(1, 0, 2, Decimal("2.10"), Decimal(0)),
        date(2026, 10, 25): DayNumbers(2, 0, 4, Decimal("10.20"), Decimal("3.05")),
        date(2026, 10, 26): DayNumbers(1, 1, 2, Decimal("8.10"), Decimal(0)),
    }
