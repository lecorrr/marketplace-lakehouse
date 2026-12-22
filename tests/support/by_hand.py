"""A history whose rows are written by hand."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.history.tables import history_schema, open_history

CONTRACTS = load_contracts()

Row = dict[str, Any]

# Before anything that a test is about.
LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)


class HistoryByHand:
    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog

    def put(self, name: str, *rows: Row) -> None:
        """Rows that have been there and known for long and still are, unless they say something
        else."""
        schema = history_schema(CONTRACTS[name])
        nothing = dict.fromkeys(schema.names) | {CONTRACTS[name].key: 0, "_known_from": LONG_AGO}
        if "_valid_from" in schema.names:
            nothing["_valid_from"] = LONG_AGO
        table = pa.Table.from_pylist([_exact(nothing | row, schema) for row in rows], schema)
        open_history(self.catalog, CONTRACTS[name]).append([table])


def _exact(row: Row, schema: pa.Schema) -> Row:
    return {
        name: Decimal(value)
        if value is not None and pa.types.is_decimal(schema.field(name).type)
        else value
        for name, value in row.items()
    }
