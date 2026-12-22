"""Keeping every event once, however often it was delivered."""

from __future__ import annotations

import duckdb
import pyarrow as pa

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import history_schema


def new_events(contract: TableContract, bronze: pa.Table, known: pa.Table) -> pa.Table:
    """The events in `bronze` whose key is not in `known`. An event is known since the first time
    it was loaded; its values are from the last time, when the contract may have been a better one.
    """
    # Column names come from the contract files, which allow only plain lower-case ones.
    query = f"""
        SELECT {", ".join(contract.column_names)},
            min(_loaded_at) OVER (PARTITION BY {contract.key}) AS _known_from
        FROM bronze ANTI JOIN known USING ({contract.key})
        WHERE _rejected IS NULL
        QUALIFY row_number() OVER (
            PARTITION BY {contract.key} ORDER BY _load DESC, _partition, _offset
        ) = 1
        ORDER BY {contract.changed_at}
    """  # noqa: S608
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("bronze", bronze)
        connection.register("known", known)
        return connection.sql(query).to_arrow_table().select(history_schema(contract).names)
