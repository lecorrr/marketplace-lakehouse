"""Which of several files counts, and since when.

A file takes the place of the one before it as a whole: a product that is only in the older list is
not listed any more. The last one uploaded counts, whatever order they were loaded in. The store
counts time in seconds; within one second the later name wins, and of two contents under one name
the one that was loaded later.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb
import pyarrow as pa

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import history_schema

# Column names come from the contract files, which allow only plain lower-case ones.
# ruff: noqa: S608

_FILES = """
WITH listed AS (
    -- Of several lines about one product the last one counts.
    FROM bronze
    QUALIFY row_number() OVER (
        PARTITION BY _file, _uploaded_at, _load, {key} ORDER BY _line DESC
    ) = 1
), files AS (
    SELECT DISTINCT {about}, _file, _uploaded_at, _load, _loaded_at AS _known_from, false AS _was
    FROM listed
    UNION ALL BY NAME
    SELECT DISTINCT {about}, _file, _uploaded_at, -1 AS _load, _known_from, true AS _was
    FROM counting
), counted AS (
    -- Those that were the last one when they were loaded.
    FROM files
    QUALIFY row_number() OVER (
        PARTITION BY {about}, _load ORDER BY _uploaded_at DESC, _file DESC
    ) = 1
), ahead AS (
    SELECT *, max(struct_pack(at := _uploaded_at, name := _file)) OVER (
        PARTITION BY {about} ORDER BY _load ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS _best_before
    FROM counted
), took_over AS (
    SELECT *, lead(_known_from) OVER (PARTITION BY {about} ORDER BY _load) AS _known_to
    FROM ahead
    WHERE _best_before IS NULL
        OR struct_pack(at := _uploaded_at, name := _file) >= _best_before
)
SELECT {columns}, _file, _uploaded_at, t._known_from, t._known_to, false AS _was
FROM listed JOIN took_over t USING ({about}, _file, _uploaded_at, _load)
UNION ALL BY NAME
SELECT {columns}, _file, _uploaded_at, t._known_from, t._known_to, true AS _was
FROM counting JOIN took_over t USING ({about}, _file, _uploaded_at) WHERE t._was
"""


@dataclass(frozen=True)
class Taken:
    """The same three parts as with versions, see there."""

    ended: pa.Table
    opened: pa.Table
    still_open: pa.Table | None


def take_files(contract: TableContract, bronze: pa.Table, counting: pa.Table) -> Taken:
    """What the usable lines in `bronze` change. `counting` has the lines that count so far."""
    about = ", ".join(contract.one_file_per)
    columns = ", ".join(contract.column_names)
    names = {"about": about, "columns": columns, "key": contract.key}
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("bronze", bronze)
        connection.register("counting", counting)
        connection.execute(f"CREATE TEMP TABLE lines AS {_FILES.format(**names)}")

        def find(where: str) -> pa.Table:
            query = f"""
                SELECT {", ".join(history_schema(contract).names)}
                FROM lines WHERE {where} ORDER BY {about}, {contract.key}
            """
            return connection.sql(query).to_arrow_table()

        any_ended = connection.execute(
            "FROM lines WHERE _was AND _known_to IS NOT NULL LIMIT 1"
        ).fetchall()
        return Taken(
            ended=find("_known_to IS NOT NULL"),
            opened=find("_known_to IS NULL AND NOT _was"),
            still_open=find("_known_to IS NULL AND _was") if any_ended else None,
        )
