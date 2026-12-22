"""Turning loaded rows into versions with a beginning and an end.

What a load brings is first put into one form, whatever kind of load it was: a sequence of entries,
each of which says how a row was from a moment on, or that it was gone. A complete copy of a table
says it of every row it does not have. Then the entries follow the versions that are open, and each
version ends where the next entry for its row begins.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import duckdb
import pyarrow as pa

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.tables import history_schema

# Column names come from the contract files, which allow only plain lower-case ones.
# ruff: noqa: S608

# A restarted Debezium sends some changes again. By their place in the log they are either behind
# the one the history has reached, or right after the first copy, where they change nothing.
_FROM_CHANGES = """
SELECT {columns},
    CASE WHEN _op = 'd' THEN _committed_at ELSE {changed_at} END AS _at,
    _loaded_at AS _known,
    row_number() OVER (ORDER BY _lsn, _offset) AS _seq,
    _op = 'd' AS _gone,
    -- An emptied table is a complete copy without a row.
    _op <> 't' AS _usable,
    CASE WHEN _op IN ('r', 't') THEN _lsn END AS _copy,
    _committed_at AS _copied_at
FROM bronze
WHERE _lsn >= {reached}
"""

# A full load is a complete copy.
_FROM_READS = """
SELECT {columns},
    {changed_at} AS _at,
    _loaded_at AS _known,
    row_number() OVER (ORDER BY _load, {changed_at}) AS _seq,
    false AS _gone,
    {usable} AS _usable,
    CASE WHEN _mode = 'full' THEN _load END AS _copy,
    _as_of AS _copied_at
FROM bronze
"""

_STEPS = """
WITH copies AS (
    -- What a copy lacks is known when its last row is there. An emptied table has none to wait
    -- for, and hearing of it again is no news.
    SELECT _copy, min(_seq) AS _seq, max(_copied_at) AS _at,
        CASE WHEN bool_or(_usable) THEN max(_known) ELSE min(_known) END AS _known
    FROM entries WHERE _copy IS NOT NULL GROUP BY _copy
), rows_there_are AS (
    SELECT {key} FROM open UNION SELECT {key} FROM entries WHERE _usable
), missing AS (
    SELECT r.{key}, c._at, c._known, c._seq
    FROM copies c CROSS JOIN rows_there_are r
    WHERE NOT EXISTS (FROM entries e WHERE e._copy = c._copy AND e.{key} = r.{key})
), steps AS (
    SELECT {columns}, _valid_from AS _at, _known_from AS _known, -1 AS _seq, false AS _gone,
        true AS _was_open
    FROM open
    UNION ALL BY NAME
    SELECT {columns}, _at, _known, _seq, _gone FROM entries WHERE _usable
    UNION ALL BY NAME
    SELECT {key}, _at, _known, _seq, true AS _gone FROM missing
), compared AS (
    SELECT *, lag(_gone, 1, true) OVER w AS _was_gone, lag(struct_pack({columns})) OVER w AS _before
    FROM steps WINDOW w AS (PARTITION BY {key} ORDER BY _seq)
), changes AS (
    SELECT * EXCLUDE (_before) FROM compared
    WHERE CASE WHEN _gone THEN NOT _was_gone
        ELSE _was_gone OR struct_pack({columns}) IS DISTINCT FROM _before END
    UNION ALL BY NAME
    SELECT {key}, _valid_to AS _at, -2 AS _seq, true AS _gone FROM ended_before
), dated AS (
    -- Nothing begins before what was there before it, whatever time it carries.
    SELECT *, max(_at) OVER (
        PARTITION BY {key} ORDER BY _seq ROWS UNBOUNDED PRECEDING
    ) AS _since
    FROM changes
), versions AS (
    SELECT {columns}, _since AS _valid_from, lead(_since) OVER w AS _valid_to,
        _known AS _known_from, lead(_known) OVER w AS _end_known_from,
        _gone, coalesce(_was_open, false) AS _was_open
    FROM dated WINDOW w AS (PARTITION BY {key} ORDER BY _seq)
)
FROM versions WHERE NOT _gone
"""


@dataclass(frozen=True)
class Merged:
    # Versions that are new or were open, and have an end now.
    ended: pa.Table
    # New ones without an end.
    opened: pa.Table
    # Those that were open and still are, if any of the open ones has ended. Otherwise there is no
    # need to write them again.
    still_open: pa.Table | None


def merge(
    contract: TableContract,
    bronze: pa.Table,
    open_versions: pa.Table,
    ended_after: Callable[[datetime], pa.Table],
    reached: int,
) -> Merged:
    """What the rows in `bronze` change about the history.

    `bronze` has all times by the shop's clock, and the real time of each load as a number in
    `_load`. `ended_after` gives key and end of the versions that ended after a moment, and
    `reached` is the place in the shop's log up to which the history has every change.
    """
    names = {
        "columns": ", ".join(contract.column_names),
        "key": contract.key,
        "changed_at": contract.changed_at,
        "reached": reached,
        "usable": "_rejected IS NULL" if contract.can_reject else "true",
    }
    source = _FROM_CHANGES if contract.load == "changes" else _FROM_READS
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("bronze", bronze)
        connection.register("open", open_versions)
        connection.execute(f"CREATE TEMP TABLE entries AS {source.format(**names)}")
        connection.register("ended_before", _ended_before(connection, contract, ended_after))
        connection.execute(f"CREATE TEMP TABLE versions AS {_STEPS.format(**names)}")

        def find(where: str) -> pa.Table:
            columns = ", ".join(history_schema(contract).names)
            query = f"SELECT {columns} FROM versions WHERE {where} ORDER BY {contract.key}"
            return connection.sql(query).to_arrow_table()

        ended = find("_valid_to IS NOT NULL")
        opened = find("_valid_to IS NULL AND NOT _was_open")
        any_ended = connection.execute(
            "FROM versions WHERE _was_open AND _valid_to IS NOT NULL LIMIT 1"
        ).fetchall()
        still_open = find("_valid_to IS NULL AND _was_open") if any_ended else None
    return Merged(ended, opened, still_open)


def _ended_before(
    connection: duckdb.DuckDBPyConnection,
    contract: TableContract,
    ended_after: Callable[[datetime], pa.Table],
) -> pa.Table:
    """The last ends of rows that are back, for those where it matters."""
    ((earliest,),) = connection.execute(
        f"SELECT min(_at) FROM entries ANTI JOIN open USING ({contract.key}) WHERE NOT _gone"
    ).fetchall()
    nothing = history_schema(contract).empty_table()
    connection.register("ended", nothing if earliest is None else ended_after(earliest))
    return connection.sql(
        f"SELECT {contract.key}, max(_valid_to) AS _valid_to FROM ended GROUP BY {contract.key}"
    ).to_arrow_table()
