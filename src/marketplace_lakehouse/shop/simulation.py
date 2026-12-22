"""Playing the simulated marketplace into its database, one day per transaction."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

import adbc_driver_postgresql.dbapi as adbc
import pyarrow as pa
from adbc_driver_manager.dbapi import Connection, Cursor

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.shop.columns import start_of_day
from marketplace_lakehouse.shop.market import Change, Day, Market, Truth
from marketplace_lakehouse.shop.profiles import PROFILES, Profile


@dataclass(frozen=True)
class Progress:
    profile: Profile
    seed: int
    start: date
    days: int


class Simulation:
    """The shop's database and the market that produces what happens in it.

    The database remembers only which market it holds and how many days have passed. The market is
    a pure function of those, so a new process replays it to the same point in memory and goes on.
    """

    def __init__(self, settings: Settings) -> None:
        self._conninfo = settings.shop_conninfo("shop_app")
        self._market: Market | None = None

    def open(self, profile: Profile, seed: int, start: date) -> None:
        market = Market(profile, seed, start)
        with self._connect() as connection, connection.cursor() as cursor:
            if _read_progress(cursor) is not None:
                raise SourceError("the shop is already open; `mlh reset` starts over")
            for table, rows in market.opening().items():
                cursor.adbc_ingest(table, rows, mode="append")
                _move_sequence(cursor, table)
            cursor.execute(
                "INSERT INTO simulation.progress (profile, seed, start_date, days) "
                "VALUES ($1, $2, $3, 0)",
                parameters=(profile.name, seed, start),
            )
            connection.commit()
            cursor.execute("ANALYZE")
            connection.commit()
        self._market = market

    def progress(self) -> Progress:
        with self._connect() as connection, connection.cursor() as cursor:
            progress = _read_progress(cursor)
        if progress is None:
            raise SourceError("the shop is not open yet; `mlh open` fills it")
        return progress

    def advance(self) -> Day:
        """Plays the next day. The day and the note that it has passed commit together."""
        market = self._replayed(self.progress())
        day = market.next_day()
        with self._connect() as connection, connection.cursor() as cursor:
            for table, rows in day.added.items():
                if rows.num_rows:
                    cursor.adbc_ingest(table, rows, mode="append")
                    _move_sequence(cursor, table)
            for change in day.changes:
                _update(cursor, change)
            _delete(cursor, "offers", day.purged_offers)
            cursor.execute(
                "UPDATE simulation.progress SET days = days + 1 WHERE days = $1 RETURNING days",
                parameters=(market.day_number - 1,),
            )
            if cursor.fetchone() is None:
                raise SourceError(f"another process has already played day {market.day_number}")
            connection.commit()
        return day

    def truth(self) -> list[Truth]:
        """What really happened on every day played so far."""
        progress = self.progress()
        market = Market(progress.profile, progress.seed, progress.start)
        return [market.next_day().truth for _ in range(progress.days)]

    def now(self) -> datetime:
        """The shop's clock: the midnight that ends the last day played."""
        progress = self.progress()
        return start_of_day(date.fromordinal(progress.start.toordinal() + progress.days))

    def _replayed(self, progress: Progress) -> Market:
        market = self._market
        if market is None or market.day_number != progress.days:
            market = Market(progress.profile, progress.seed, progress.start)
            for _ in range(progress.days):
                market.next_day()
        # Dropped until the day is committed: a failed advance must not leave it a day ahead.
        self._market = None
        return market

    def _connect(self) -> Connection:
        connection: Connection = adbc.connect(self._conninfo)
        return connection


def _read_progress(cursor: Cursor) -> Progress | None:
    cursor.execute("SELECT profile, seed, start_date, days FROM simulation.progress")
    row = cursor.fetchone()
    if row is None:
        return None
    profile, seed, start, days = row
    return Progress(PROFILES[profile], seed, start, days)


# The table names below are the simulator's own constants, never input.


def _move_sequence(cursor: Cursor, table: str) -> None:
    """Rows arrive with their ids, so the table's own numbering has to follow."""
    cursor.execute(
        f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), max(id)) FROM {table}"  # noqa: S608
    )
    cursor.fetchone()


def _update(cursor: Cursor, change: Change) -> None:
    if not change.rows.num_rows:
        return
    cursor.adbc_ingest("arriving", change.rows, mode="create", temporary=True)
    columns = ", ".join(f"{name} = a.{name}" for name in change.rows.column_names if name != "id")
    cursor.execute(f"UPDATE {change.table} t SET {columns} FROM arriving a WHERE t.id = a.id")  # noqa: S608
    _expect(cursor, change.rows, f"update {change.table}")


def _delete(cursor: Cursor, table: str, ids: pa.Table) -> None:
    if not ids.num_rows:
        return
    cursor.adbc_ingest("arriving", ids, mode="create", temporary=True)
    cursor.execute(f"DELETE FROM {table} t USING arriving a WHERE t.id = a.id")  # noqa: S608
    _expect(cursor, ids, f"clean-up of {table}")


def _expect(cursor: Cursor, rows: pa.Table, action: str) -> None:
    if cursor.rowcount != rows.num_rows:
        raise SourceError(f"{action}: {rows.num_rows} rows expected, {cursor.rowcount} found")
    cursor.execute("DROP TABLE arriving")
