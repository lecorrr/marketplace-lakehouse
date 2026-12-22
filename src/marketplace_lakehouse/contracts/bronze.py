"""The bronze layer's columns: what a source shares, and where each row came from.

Rows are only ever added. A table that is read in full or by watermark holds every version a load
saw; a table under change capture every change; events and files every one that arrived.

What comes from outside may not fit its contract. Such a row is kept too, with the values that did
fit and the reason in `_rejected`, so that nothing disappears without a trace and one bad row does
not stop the others.
"""

from __future__ import annotations

import pyarrow as pa

from marketplace_lakehouse.contracts.model import TableContract

_TIME = pa.timestamp("us", tz="UTC")
# The same for all rows of a commit, and later than in any commit before it. The table fills it in.
_LOADED_AT = pa.field("_loaded_at", _TIME, nullable=False)
# Null for a row that can be used.
REJECTED = pa.field("_rejected", pa.string())

READ_COLUMNS = pa.schema(
    [
        # full or incremental
        pa.field("_mode", pa.string(), nullable=False),
        # The load has every change made at the source before this moment.
        pa.field("_as_of", _TIME, nullable=False),
        _LOADED_AT,
    ]
)
CHANGE_COLUMNS = pa.schema(
    [
        # r: was there when capture started, c: inserted, u: updated, d: deleted, t: the table was
        # emptied, which is one change for all its rows
        pa.field("_op", pa.string(), nullable=False),
        # The change's place in the shop's log. Together with the operation it names the change.
        pa.field("_lsn", pa.int64(), nullable=False),
        pa.field("_committed_at", _TIME, nullable=False),
        # The message's place in the Kafka topic.
        pa.field("_offset", pa.int64(), nullable=False),
        _LOADED_AT,
    ]
)
EVENT_COLUMNS = pa.schema(
    [
        # The message's place in the Kafka topic.
        pa.field("_partition", pa.int32(), nullable=False),
        pa.field("_offset", pa.int64(), nullable=False),
        # When Kafka got it.
        pa.field("_arrived_at", _TIME, nullable=False),
        _LOADED_AT,
    ]
)
FILE_COLUMNS = pa.schema(
    [
        pa.field("_file", pa.string(), nullable=False),
        # A name can be used again. The time and the store's checksum of the content say which of
        # the files with that name this one is.
        pa.field("_uploaded_at", _TIME, nullable=False),
        pa.field("_etag", pa.string(), nullable=False),
        # 0 where the reason for the rejection is the file and not a line in it.
        pa.field("_line", pa.int32(), nullable=False),
        _LOADED_AT,
    ]
)
_ORIGINS = {"changes": CHANGE_COLUMNS, "events": EVENT_COLUMNS, "files": FILE_COLUMNS}


def with_origin(rows: pa.Table, origin: pa.Schema, **values: object) -> pa.Table:
    """Adds where the rows came from. A list has a value for every row, anything else goes for
    all of them."""
    for field in origin:
        if field == _LOADED_AT:
            continue
        value = values[field.name]
        rows = rows.append_column(
            field,
            pa.array(value, field.type)
            if isinstance(value, list)
            else pa.repeat(pa.scalar(value, field.type), rows.num_rows),
        )
    return rows


def bronze_schema(contract: TableContract) -> pa.Schema:
    """Only the key and the origin are required. Of a row that can be rejected, and of a change that
    can be about the whole table, only the origin.

    A deleted row has nothing but its key, and a column added to the contract later is empty in the
    rows that were loaded before it.
    """
    required = None if contract.can_reject or contract.load == "changes" else contract.key
    shared = [
        pa.field(column.name, column.arrow, nullable=column.name != required)
        for column in contract.columns
    ]
    origin = _ORIGINS.get(contract.load, READ_COLUMNS)
    return pa.schema([*shared, *origin, *([REJECTED] if contract.can_reject else [])])
