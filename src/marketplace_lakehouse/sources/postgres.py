"""Reading the shop's tables: one consistent view, and a time it is safe to have read up to."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime

import adbc_driver_postgresql.dbapi as adbc
import psycopg
import pyarrow as pa
from adbc_driver_manager.dbapi import Cursor

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import Column, TableContract
from marketplace_lakehouse.errors import SourceError

ROWS_PER_PART = 1_000_000

# now() is when a transaction started, not when it commits, so a row can appear with an updated_at
# from minutes ago. No open transaction can bring one from before its own start; those of the
# lake's roles cannot write at all.
_SAFE_TIME = """
SELECT least(min(xact_start), clock_timestamp() - make_interval(secs => %s))
FROM pg_stat_activity
WHERE datname = current_database()
  AND backend_type = 'client backend'
  AND usename NOT IN ('lake_reader', 'lake_cdc')
"""


class ShopReader:
    def __init__(self, settings: Settings) -> None:
        self._conninfo = settings.shop_conninfo("lake_reader")
        self._margin_seconds = settings.clock_margin_seconds

    def safe_time(self) -> datetime:
        """Every change stamped before this moment is committed, now and for good.

        Ask before opening a snapshot: a transaction that ends in between is then only read later.
        """
        with psycopg.connect(self._conninfo, autocommit=True) as connection:
            row = connection.execute(_SAFE_TIME, [self._margin_seconds]).fetchone()
        assert row is not None  # noqa: S101  # an aggregate always returns a row
        moment: datetime = row[0]
        return moment

    @contextmanager
    def snapshot(self) -> Iterator[Snapshot]:
        """The whole shop at one moment, however long the tables take to read."""
        with adbc.connect(self._conninfo) as connection, connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            yield Snapshot(cursor)


class Snapshot:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def latest_change(self, contract: TableContract) -> datetime | None:
        self._cursor.execute(f"SELECT max({contract.changed_at}) FROM {contract.table}")  # noqa: S608
        row = self._cursor.fetchone()
        latest: datetime | None = row[0] if row else None
        return latest

    def read(
        self,
        contract: TableContract,
        since: datetime | None = None,
        before: datetime | None = None,
        rows_per_part: int = ROWS_PER_PART,
    ) -> Iterator[pa.Table]:
        """The table's rows, or those changed in `since <= changed_at < before`, in parts."""
        # Names come from the contract files, which allow only plain lower-case ones.
        query = f"SELECT {', '.join(contract.column_names)} FROM {contract.table}"  # noqa: S608
        if since is None:
            self._cursor.execute(query)
        else:
            window = f" WHERE {contract.changed_at} >= $1 AND {contract.changed_at} < $2"
            self._cursor.execute(query + window, parameters=(since, before))
        batches: list[pa.RecordBatch] = []
        waiting = 0
        for batch in self._cursor.fetch_record_batch():
            batches.append(batch)
            waiting += batch.num_rows
            if waiting >= rows_per_part:
                yield _as_agreed(pa.Table.from_batches(batches), contract)
                batches, waiting = [], 0
        if waiting:
            yield _as_agreed(pa.Table.from_batches(batches), contract)


def _as_agreed(rows: pa.Table, contract: TableContract) -> pa.Table:
    """The driver's columns with the contract's types."""
    return pa.table(
        [_convert(rows[column.name], column, contract.table) for column in contract.columns],
        schema=contract.arrow_schema,
    )


def _convert(values: pa.ChunkedArray, column: Column, table: str) -> pa.ChunkedArray:
    # The driver has no Arrow type for numeric and hands it over as text in a wrapper.
    if isinstance(values.type, pa.ExtensionType):
        values = pa.chunked_array(
            [chunk.storage for chunk in values.chunks], type=values.type.storage_type
        )
    if values.null_count and not column.nullable:
        raise SourceError(f"{table}.{column.name} has nulls, the contract says it never does")
    return values.cast(column.arrow)
