"""The shop's tables as the lake knows them, worked out from the bronze layer."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.lake.bronze import BRONZE, open_bronze, position_column

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def latest(contract: TableContract, bronze: pa.Table) -> pa.Table:
    """The newest version of every row that, as far as the bronze rows tell, still exists."""
    columns, key = ", ".join(contract.column_names), contract.key
    newest = f"QUALIFY row_number() OVER (PARTITION BY {key} ORDER BY"
    match contract.load:
        case "full":
            rows = "bronze WHERE _as_of = (SELECT max(_as_of) FROM bronze)"
        case "incremental":
            rows = f"bronze {newest} {contract.changed_at} DESC, _as_of DESC) = 1"
        case "changes":
            # When capture starts anew it copies the tables again, all rows at one place in the
            # log. Whatever has not been heard of since was deleted while nobody was listening.
            last_copy = "(SELECT coalesce(max(_lsn) FILTER (_op = 'r'), 0) FROM bronze)"
            rows = (
                f"(FROM bronze {newest} _lsn DESC, _offset DESC) = 1) "
                f"WHERE _op <> 'd' AND _lsn >= {last_copy}"
            )
    with duckdb.connect() as connection:
        connection.register("bronze", bronze)
        # Column names come from the contract files, which allow only plain lower-case ones.
        return connection.sql(f"SELECT {columns} FROM {rows}").to_arrow_table()  # noqa: S608


def read_latest(catalog: Catalog, contract: TableContract, namespace: str = BRONZE) -> pa.Table:
    table = open_bronze(catalog, contract, namespace)
    where = None
    if contract.load == "full" and (last := table.position(position_column(contract))) is not None:
        # Only the newest of the copies, which is one partition.
        where = EqualTo(term="_as_of", value=_EPOCH + timedelta(microseconds=last))
    return latest(contract, table.read(where=where))
