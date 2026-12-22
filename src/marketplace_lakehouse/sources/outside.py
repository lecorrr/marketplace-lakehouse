"""Data from outside, as text, turned into rows of a contract's types.

A visitor's browser, a partner's API or a seller's file can send anything. A value that does not
look like its type, a missing one or a broken rule rejects the row: it keeps the values that fit
and gets the reason, and the rows around it are not affected.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import duckdb
import pyarrow as pa

from marketplace_lakehouse.contracts import Column, TableContract
from marketplace_lakehouse.contracts.bronze import REJECTED

# Enough of a wrong value to recognise it by.
_SHOWN = 40


def from_records(
    records: Sequence[Mapping[str, object]],
    contract: TableContract,
    reasons: Sequence[str | None] | None = None,
) -> pa.Table:
    """Records with the values their source gave them: text, numbers or nothing."""
    texts = {
        name: pa.array([_text(record.get(name)) for record in records], pa.string())
        for name in contract.column_names
    }
    known = pa.array(reasons or [None] * len(records), pa.string())
    return to_contract(pa.table(texts | {REJECTED.name: known}), contract)


def _text(value: object) -> str | None:
    match value:
        case None | str():
            return value
        case bool():
            return "true" if value else "false"
        case float():
            # Excel keeps 15 digits. What a binary fraction has after them is noise.
            return format(value, ".15g")
        case _:
            return str(value)


def to_contract(texts: pa.Table, contract: TableContract) -> pa.Table:
    """A row per row, in the same order: the contract's columns, then the reason or null.

    `texts` has the contract's columns as strings, and a `_rejected` column with the reasons that
    are already known.
    """
    typed = ", ".join(_typed(column) for column in contract.columns)
    names = ", ".join(contract.column_names)
    reasons = "\n".join(
        [
            *(_misfit(column) for column in contract.columns),
            *(_broken_rule(name, rule) for name, rule in contract.rules.items()),
        ]
    )
    # Names, types and rules come from the contract files, which are part of this repository.
    query = f"""
        WITH typed AS (
            SELECT {typed}, struct_pack({names}) AS sent, {REJECTED.name}, row_number FROM texts
        )
        SELECT {names}, coalesce({REJECTED.name}, CASE {reasons} END) AS {REJECTED.name}
        FROM typed
        ORDER BY row_number
    """  # noqa: S608
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        numbers = pa.array(range(texts.num_rows), pa.int64())
        connection.register("texts", texts.append_column("row_number", numbers))
        rows = connection.sql(query).to_arrow_table()
    return rows.cast(pa.schema([*contract.arrow_schema, REJECTED]))


def _typed(column: Column) -> str:
    name = column.name
    looks_right = f"regexp_full_match({name}, {_quoted(column.text_form)})"
    value = f"try_cast({name} AS {'varchar' if column.type == 'text' else column.type})"
    return f"CASE WHEN {looks_right} THEN {value} END AS {name}"


def _misfit(column: Column) -> str:
    name = column.name
    shown = f"left(replace(sent.{name}, chr(0), ''), {_SHOWN})"
    wrong = (
        f"WHEN {name} IS NULL AND sent.{name} IS NOT NULL "
        f"THEN '{name} is not {column.type}: ' || {shown}"
    )
    if column.nullable:
        return wrong
    return f"{wrong}\nWHEN {name} IS NULL THEN '{name} is missing'"


def _broken_rule(name: str, rule: str) -> str:
    return f"WHEN NOT ({rule}) THEN {_quoted(f'broken rule: {name}')}"


def _quoted(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"
