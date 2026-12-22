"""The bronze layer's columns: what the shop shares, and where each row came from.

Rows are only ever added. A table that is read in full or by watermark holds every version a load
saw; a table under change capture holds every change.
"""

from __future__ import annotations

import pyarrow as pa

from marketplace_lakehouse.contracts.model import TableContract

_TIME = pa.timestamp("us", tz="UTC")

READ_COLUMNS = pa.schema(
    [
        # full or incremental
        pa.field("_mode", pa.string(), nullable=False),
        # The load has every change made in the shop before this moment.
        pa.field("_as_of", _TIME, nullable=False),
        pa.field("_loaded_at", _TIME, nullable=False),
    ]
)
CHANGE_COLUMNS = pa.schema(
    [
        # r: was there when capture started, c: inserted, u: updated, d: deleted
        pa.field("_op", pa.string(), nullable=False),
        # The change's place in the shop's log. Together with the operation it names the change.
        pa.field("_lsn", pa.int64(), nullable=False),
        pa.field("_committed_at", _TIME, nullable=False),
        # The message's place in the Kafka topic.
        pa.field("_offset", pa.int64(), nullable=False),
        pa.field("_loaded_at", _TIME, nullable=False),
    ]
)


def bronze_schema(contract: TableContract) -> pa.Schema:
    """Only the key and the origin are required.

    A deleted row has nothing else, and a column added to the contract later is empty in the rows
    that were loaded before it.
    """
    shared = [
        pa.field(column.name, column.arrow, nullable=column.name != contract.key)
        for column in contract.columns
    ]
    origin = CHANGE_COLUMNS if contract.load == "changes" else READ_COLUMNS
    return pa.schema([*shared, *origin])
