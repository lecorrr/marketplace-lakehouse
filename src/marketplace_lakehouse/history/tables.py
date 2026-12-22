"""The history's tables, and asking them about a moment."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    EqualTo,
    GreaterThan,
    IsNull,
    LessThanOrEqual,
)

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.lake.tables import LakeTable

HISTORY = "history"

_TIME = pa.timestamp("us", tz="UTC")

VERSION_COLUMNS = pa.schema(
    [
        # The row was like this in the shop from `_valid_from` until just before `_valid_to`.
        # Without an end it still is.
        pa.field("_valid_from", _TIME, nullable=False),
        pa.field("_valid_to", _TIME),
        # Since when the lake has known the version, and since when it has known the end.
        pa.field("_known_from", _TIME, nullable=False),
        pa.field("_end_known_from", _TIME),
    ]
)
EVENT_COLUMNS = pa.schema([pa.field("_known_from", _TIME, nullable=False)])
FILE_COLUMNS = pa.schema(
    [
        pa.field("_file", pa.string(), nullable=False),
        pa.field("_uploaded_at", _TIME, nullable=False),
        # The line counted from `_known_from` until just before `_known_to`, when another file took
        # the place of this one. Without an end it still does.
        pa.field("_known_from", _TIME, nullable=False),
        pa.field("_known_to", _TIME),
    ]
)
_COLUMNS = {"events": EVENT_COLUMNS, "files": FILE_COLUMNS}


def history_schema(contract: TableContract) -> pa.Schema:
    """Only the key and the history's own columns are required: a column added to the contract later
    is empty in older versions."""
    shared = [
        pa.field(column.name, column.arrow, nullable=column.name != contract.key)
        for column in contract.columns
    ]
    return pa.schema([*shared, *_COLUMNS.get(contract.load, VERSION_COLUMNS)])


def history_columns(contract: TableContract) -> list[str]:
    """The history's own columns in the table."""
    return list(_COLUMNS.get(contract.load, VERSION_COLUMNS).names)


def open_history(catalog: Catalog, contract: TableContract, namespace: str = HISTORY) -> LakeTable:
    """Events and files are partitioned by the day they are about. Versions are by the day they
    ended on, and those that have not are in a partition of their own. So a build writes that one
    again and leaves the others alone, and who asks about a moment does not open what had ended
    before it."""
    day_of = contract.changed_at if contract.load in _COLUMNS else "_valid_to"
    return LakeTable.open(
        catalog, f"{namespace}.{contract.table}", history_schema(contract), day_of=day_of
    )


def present_rows(catalog: Catalog, contract: TableContract, namespace: str = HISTORY) -> pa.Table:
    """The table as it is at its source, as far as the history knows."""
    table = open_history(catalog, contract, namespace)
    return table.read(*contract.column_names, where=IsNull(term="_valid_to"))


def versions_of(
    catalog: Catalog, contract: TableContract, key: str, namespace: str = HISTORY
) -> list[dict[str, Any]]:
    """Every version of one row, the oldest first."""
    with duckdb.connect() as connection:
        as_key = f"SELECT try_cast($1 AS {contract.declared[contract.key]})"
        ((value,),) = connection.execute(as_key, [key]).fetchall()
    if value is None:
        return []
    found = open_history(catalog, contract, namespace).read(
        where=EqualTo(term=contract.key, value=value)
    )
    in_order = found.sort_by([("_valid_from", "ascending"), ("_valid_to", "ascending")])
    versions: list[dict[str, Any]] = in_order.to_pylist()
    return versions


def rows_at(
    table: LakeTable, columns: list[str], moment: datetime, known_at: datetime | None = None
) -> pa.Table:
    """The versions the rows had at `moment`, one for each row there was. With `known_at`, as far
    as the lake knew then."""
    return pa.concat_tables(
        table.read(*columns, where=where) for where in valid_at(moment, known_at)
    )


def valid_at(moment: datetime, known_at: datetime | None = None) -> list[BooleanExpression]:
    """Filters for that, each for other versions. They cannot be one: PyIceberg 0.12 fails to
    compare the end with anything in the partition whose versions have none."""
    begun: BooleanExpression = LessThanOrEqual(term="_valid_from", value=moment)
    if known_at is not None:
        begun = And(begun, LessThanOrEqual(term="_known_from", value=known_at))
    filters: list[BooleanExpression] = [
        And(begun, IsNull(term="_valid_to")),
        And(begun, GreaterThan(term="_valid_to", value=moment)),
    ]
    if known_at is not None:
        # Over by then, but the lake had not heard of it and took the version for the present one.
        over = LessThanOrEqual(term="_valid_to", value=moment)
        filters.append(And(begun, over, GreaterThan(term="_end_known_from", value=known_at)))
    return filters
