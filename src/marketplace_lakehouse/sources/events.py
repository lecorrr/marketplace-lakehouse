"""Turning messages with a JSON event each into rows. Anything can be in them."""

from __future__ import annotations

from collections.abc import Sequence

import duckdb
import pyarrow as pa

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import REJECTED
from marketplace_lakehouse.sources.outside import to_contract

_SAMPLE = 10_000


def to_rows(values: Sequence[bytes], contract: TableContract) -> pa.Table:
    """A row per message, in the same order: the contract's columns, then the reason or null.

    A message that is no JSON leaves nothing but the reason. Its text is not kept: there is no
    telling what is in it, personal data included.
    """
    fields = ", ".join(f"'$.{name}'" for name in contract.column_names)
    columns = ", ".join(
        f"fields[{n}] AS {name}" for n, name in enumerate(contract.column_names, start=1)
    )
    # The names come from the contract files, which allow only plain lower-case ones.
    query = f"""
        SELECT {columns}, CASE WHEN fields IS NULL THEN 'not a JSON event' END AS {REJECTED.name}
        FROM (
            SELECT number, CASE
                WHEN json_valid(value) THEN json_extract_string(value, [{fields}])
            END AS fields
            FROM messages
        )
        ORDER BY number
    """  # noqa: S608
    with duckdb.connect() as connection:
        connection.register("messages", _texts(values))
        texts = connection.sql(query).to_arrow_table()
    return to_contract(texts, contract)


def unknown_fields(values: Sequence[bytes], contract: TableContract) -> list[str]:
    """Fields that events have and the contract does not mention, as far as a sample shows."""
    query = """
        SELECT DISTINCT unnest(json_keys(value)) AS field
        FROM messages
        WHERE json_valid(value) AND left(ltrim(value), 1) = '{'
        ORDER BY field
    """
    with duckdb.connect() as connection:
        connection.register("messages", _texts(values[:: len(values) // _SAMPLE + 1]))
        found = [field for (field,) in connection.execute(query).fetchall()]
    known = contract.declared.keys() | contract.not_shared.keys()
    return [field for field in found if field not in known]


def _texts(values: Sequence[bytes]) -> pa.Table:
    # A letter in a wrong encoding becomes a question mark; it does not cost the event.
    return pa.table(
        {
            "number": pa.array(range(len(values)), pa.int64()),
            "value": pa.array([value.decode("utf-8", "replace") for value in values], pa.string()),
        }
    )
