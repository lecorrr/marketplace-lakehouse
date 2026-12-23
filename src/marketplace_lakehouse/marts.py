"""Asking the warehouse, which dbt makes from the history. What its numbers mean is written down in
its models and nowhere else."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from marketplace_lakehouse.lake.trino import Trino

# For every moment they were known at, the days that were over by then with their numbers by name.
Numbers = dict[datetime, dict[date, dict[str, object]]]


def numbers_as_known(trino: Trino) -> Numbers:
    """The numbers of every day on each morning since."""
    numbers: Numbers = {}
    for row in trino.query("SELECT * FROM marts.daily_numbers_as_known"):
        numbers.setdefault(row.pop("known_at"), {})[row.pop("day")] = row
    return numbers


def last_days(trino: Trino, days: int) -> dict[date, dict[str, Any]]:
    """The numbers of the last days as they are known now, the last one first."""
    rows = trino.query("SELECT * FROM marts.daily_numbers ORDER BY day DESC LIMIT ?", (days,))
    return {row["day"]: row for row in rows}


def numbers_of(trino: Trino, day: date) -> dict[datetime, dict[str, object]]:
    """The numbers of one day on each morning since, and as they are known now."""
    rows = trino.query(
        "SELECT * FROM marts.daily_numbers_as_known WHERE day = ? "
        "UNION SELECT * FROM marts.daily_numbers WHERE day = ? ORDER BY known_at",
        (day, day),
    )
    return {
        row["known_at"]: {n: value for n, value in row.items() if n not in ("day", "known_at")}
        for row in rows
    }


def statements_of(trino: Trino, seller: int) -> list[dict[str, Any]]:
    """What a seller was told and paid on every evening."""
    return trino.query(
        "SELECT * FROM marts.seller_statements WHERE seller_id = ? ORDER BY statement_day",
        (seller,),
    )
