"""Bringing the history up to date with what has been loaded.

A build takes every bronze commit since the last one and says in its own commit how far it came. So
it can run after every load or once a week, or die at any moment, and the history comes out the
same: when something became known is a matter of the load that brought it, not of the build.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    IsNull,
    LessThanOrEqual,
)

from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.history.events import new_events
from marketplace_lakehouse.history.files import Taken, take_files
from marketplace_lakehouse.history.tables import HISTORY, history_schema, open_history
from marketplace_lakehouse.history.versions import Merged, merge
from marketplace_lakehouse.lake.bronze import BRONZE, bronze_tables, unfinished
from marketplace_lakehouse.lake.tables import STAMP, LakeTable, moment

# What a commit notes: the last bronze commit that is in the history, and for captured tables the
# place in the shop's log.
_BUILT_TO = "mlh.built-to"
_LOG_TO = "mlh.log-to"
NOTES = (_BUILT_TO, _LOG_TO)

# There are more clicks than anything else, and they do not depend on one another.
ROWS_AT_ONCE = 1_000_000


@dataclass(frozen=True)
class Progress:
    """How much of what was loaded is in the history, by the real times of the loads."""

    built_to: datetime | None
    # The first load that is not in it yet.
    waiting: datetime | None


@dataclass(frozen=True)
class Built:
    table: str
    # Versions, events or lines that are new in the history, and those that have ended.
    added: int = 0
    ended: int = 0


def build_history(
    catalog: Catalog,
    contract: TableContract,
    clock: Clock,
    *,
    bronze: str = BRONZE,
    history: str = HISTORY,
) -> Built:
    loaded = bronze_tables(catalog, contract, bronze)
    if loaded and unfinished(loaded[-1]):
        raise LakeError(
            f"{loaded[-1].name}: the last load is still running or was interrupted. "
            "`mlh load` goes on from there"
        )
    table = open_history(catalog, contract, history)
    added = ended = 0
    for since, to in _steps(loaded, table, contract):
        rows = pa.concat_tables(_read(part, contract, since, to, clock) for part in loaded)
        change = _take_in(table, contract, rows, to)
        added += change.added
        ended += change.ended
    return Built(contract.table, added, ended)


def progress(
    catalog: Catalog, contract: TableContract, *, bronze: str = BRONZE, history: str = HISTORY
) -> Progress:
    noted = _noted(open_history(catalog, contract, history), _BUILT_TO)
    waiting = [
        stamp
        for part in bronze_tables(catalog, contract, bronze)
        for stamp in part.stamps_after(noted)
    ]
    return Progress(
        None if noted is None else moment(noted), moment(min(waiting)) if waiting else None
    )


def _steps(
    loaded: list[LakeTable], table: LakeTable, contract: TableContract
) -> Iterator[tuple[int | None, int]]:
    """From where to where to read, as stamps of bronze commits: all at once, or for events in
    parts of a size that fits into memory."""
    noted = _noted(table, _BUILT_TO)
    if noted is None and table.contents().rows:
        raise LakeError(
            f"{table.name} has rows and no note of how far it was built. "
            f"`mlh build --anew {contract.table}` makes it again"
        )
    commits = sorted(
        (stamp, rows) for part in loaded for stamp, rows in part.stamps_after(noted).items()
    )
    since, waiting = noted, 0
    for n, (stamp, rows) in enumerate(commits, start=1):
        waiting += rows
        if n == len(commits) or (contract.load == "events" and waiting >= ROWS_AT_ONCE):
            yield since, stamp
            since, waiting = stamp, 0


def _noted(table: LakeTable, name: str) -> int | None:
    text = next((notes[name] for notes in table.notes() if name in notes), None)
    return None if text is None else int(text)


def _read(
    part: LakeTable, contract: TableContract, since: int | None, to: int, clock: Clock
) -> pa.Table:
    """The rows of these commits with all times by the shop's clock, and the real time of their
    commit as a number."""
    where: BooleanExpression = LessThanOrEqual(term=STAMP, value=moment(to))
    if since is not None:
        where = And(GreaterThan(term=STAMP, value=moment(since)), where)
    found = part.read(where=where)
    # A table that was set aside can lack a column that the contract has gained since.
    wanted = bronze_schema(contract)
    rows = pa.table(
        {
            field.name: found[field.name].cast(field.type)
            if field.name in found.column_names
            else pa.nulls(found.num_rows, field.type)
            for field in wanted
        }
    )
    load = rows[STAMP].cast(pa.int64())
    for name in (STAMP, "_committed_at"):
        if name in rows.column_names:
            rows = _replaced(rows, name, clock.shop_time(rows[name]))
    if contract.load == "changes" and (abandoned := unfinished(part)):
        # Set aside in the middle of a load, so a copy in it may lack rows that are still there.
        # What it has is as good as any change.
        in_part = pc.is_in(load, pa.array(abandoned, pa.int64()))
        copied = pc.and_(in_part, pc.equal(rows["_op"], "r"))
        rows = _replaced(rows, "_op", pc.if_else(copied, "u", rows["_op"]))
    return rows.append_column("_load", load)


def _replaced(rows: pa.Table, name: str, values: pa.ChunkedArray) -> pa.Table:
    return rows.set_column(rows.column_names.index(name), name, values)


def _take_in(table: LakeTable, contract: TableContract, rows: pa.Table, to: int) -> Built:
    note = {_BUILT_TO: str(to)}
    if contract.load == "events":
        fresh = new_events(contract, rows, _known_events(table, contract, rows))
        table.append([fresh], note)
        return Built(contract.table, fresh.num_rows)

    if contract.load == "files":
        usable = rows.filter(pc.is_null(rows["_rejected"]))
        days = set(usable[contract.changed_at].to_pylist())
        if not days:
            table.append([history_schema(contract).empty_table()], note)
            return Built(contract.table)
        counting = And(IsNull(term="_known_to"), In(term=contract.changed_at, literals=days))
        taken = take_files(contract, usable, table.read(where=counting))
        return _commit(table, contract, taken, counting, note)

    reached = _noted(table, _LOG_TO) or 0
    if contract.load == "changes" and rows.num_rows:
        note[_LOG_TO] = str(max(reached, pc.max(rows["_lsn"]).as_py()))
    open_ = IsNull(term="_valid_to")
    merged = merge(
        contract,
        rows,
        table.read(where=open_),
        lambda after: _ended_after(table, contract, after),
        reached,
    )
    return _commit(table, contract, merged, open_, note)


def _known_events(table: LakeTable, contract: TableContract, rows: pa.Table) -> pa.Table:
    """The keys of the events from the days that the new ones are from. A copy of an event has the
    same time."""
    times = pc.min_max(rows[contract.changed_at])
    if not times["min"].is_valid:
        return history_schema(contract).empty_table().select([contract.key])
    return table.read(
        contract.key,
        where=And(
            GreaterThanOrEqual(term=contract.changed_at, value=times["min"].as_py()),
            LessThanOrEqual(term=contract.changed_at, value=times["max"].as_py()),
        ),
    )


def _ended_after(table: LakeTable, contract: TableContract, after: datetime) -> pa.Table:
    return table.read(contract.key, "_valid_to", where=GreaterThan(term="_valid_to", value=after))


def _commit(
    table: LakeTable,
    contract: TableContract,
    change: Merged | Taken,
    open_: BooleanExpression,
    note: dict[str, str],
) -> Built:
    """Rows with an end and rows without never share a file, so that nothing with an end is ever
    written again. If nothing has changed the commit has only the note."""
    ended, opened, still_open = change.ended, change.opened, change.still_open
    if still_open is None:
        table.append([part for part in (ended, opened) if part.num_rows] or [ended], note)
        return Built(contract.table, ended.num_rows + opened.num_rows)
    were_open = table.count(open_)
    table.rewrite(open_, pa.concat_tables([still_open, opened]), [ended], note)
    closed = were_open - still_open.num_rows
    return Built(contract.table, ended.num_rows + opened.num_rows - closed, closed)
