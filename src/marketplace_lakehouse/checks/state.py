"""The sources' tables as the lake knows them, worked out from the bronze layer."""

from __future__ import annotations

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.lake.bronze import BRONZE, loaded_to, open_bronze


def latest(contract: TableContract, bronze: pa.Table | pa.RecordBatchReader) -> pa.Table:
    """The newest version of every row that, as far as the bronze rows tell, still exists."""
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("bronze", bronze)
        return connection.sql(latest_rows(contract)).to_arrow_table()


def latest_rows(contract: TableContract) -> str:
    """The query for it, on a view called bronze."""
    columns, key = ", ".join(contract.column_names), contract.key
    newest = f"QUALIFY row_number() OVER (PARTITION BY {key} ORDER BY"
    match contract.load:
        case "full":
            rows = "bronze WHERE _as_of = (SELECT max(_as_of) FROM bronze)"
        case "incremental":
            usable = "WHERE _rejected IS NULL" if contract.can_reject else ""
            rows = f"bronze {usable} {newest} {contract.changed_at} DESC, _as_of DESC) = 1"
        case "changes":
            # When capture starts anew it copies the tables again, all rows at one place in the
            # log. Whatever has not been heard of since was deleted while nobody was listening.
            last_copy = "(SELECT coalesce(max(_lsn) FILTER (_op = 'r'), 0) FROM bronze)"
            rows = (
                f"(FROM bronze {newest} _lsn DESC, _offset DESC) = 1) "
                f"WHERE _op <> 'd' AND _lsn >= {last_copy}"
            )
        case "events":
            # An event that came twice has the same id, and the same partition.
            rows = f"bronze WHERE _rejected IS NULL {newest} _partition, _offset) = 1"
        case "files":
            # The last list of a seller for a day that has a line to use, and in it the last line
            # about a product. The store counts in seconds; within one the later name wins.
            rows = f"""(
                FROM bronze WHERE _rejected IS NULL
                QUALIFY rank() OVER (
                    PARTITION BY seller_id, list_date
                    ORDER BY _uploaded_at DESC, _file DESC, _loaded_at DESC
                ) = 1
            ) QUALIFY row_number() OVER (
                PARTITION BY seller_id, list_date, {key} ORDER BY _line DESC
            ) = 1"""
    # Column names come from the contract files, which allow only plain lower-case ones.
    return f"SELECT {columns} FROM {rows}"  # noqa: S608


def read_latest(catalog: Catalog, contract: TableContract, namespace: str = BRONZE) -> pa.Table:
    table = open_bronze(catalog, contract, namespace)
    where = None
    if contract.load == "full" and (last := loaded_to(table)) is not None:
        # Only the newest of the copies, which is one partition.
        where = EqualTo(term="_as_of", value=last)
    return latest(contract, table.read(where=where))
