"""Playing the simulated marketplace into its database, one day per transaction."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime

import adbc_driver_postgresql.dbapi as adbc
import pyarrow as pa
from adbc_driver_manager.dbapi import Connection, Cursor

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.shop.columns import micros, start_of_day
from marketplace_lakehouse.shop.day import Change, Day, Outside, Truth
from marketplace_lakehouse.shop.market import Market
from marketplace_lakehouse.shop.outside import send_clicks, send_price_lists
from marketplace_lakehouse.shop.profiles import PROFILES, Profile
from marketplace_lakehouse.sources.inbox import Inbox

# Goes up whenever the same inputs begin to give another shop, clicks and files included.
SIMULATOR = 2

# What a day adds up to, and what there is at its end.
_OF_THE_DAY = ("orders_placed", "orders_cancelled", "items_sold", "turnover", "refunds")
_AT_ITS_END = ("offers", "offers_on_sale", "price_total")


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

    def __init__(self, settings: Settings, *, with_outside: bool = True) -> None:
        self._settings = settings
        self._conninfo = settings.shop_conninfo("shop_app")
        self._with_outside = with_outside
        self._market: Market | None = None

    def open(self, profile: Profile, seed: int, start: date) -> None:
        market = Market(profile, seed, start, self._with_outside)
        with self._connect() as connection, connection.cursor() as cursor:
            if _read_progress(cursor) is not None:
                raise SourceError("the shop is already open; `mlh reset --yes` starts over")
            for table, rows in market.opening().items():
                cursor.adbc_ingest(table, rows, mode="append")
                _move_sequence(cursor, table)
            cursor.execute(
                "INSERT INTO simulation.progress (profile, seed, start_date, days, simulator) "
                "VALUES ($1, $2, $3, 0, $4)",
                parameters=(profile.name, seed, start, SIMULATOR),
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
        """Plays the next day. The day and the note that it has passed commit together, after
        everything that does not go through the database has been sent."""
        market = self._replayed(self.progress())
        day = market.next_day()
        if day.outside is not None:
            send_clicks(self._settings, day.outside.clicks, day.outside.broken_clicks)
            send_price_lists(Inbox(self._settings), day.outside.price_lists)
        with self._connect() as connection, connection.cursor() as cursor:
            for table, rows in day.added.items():
                if rows.num_rows:
                    cursor.adbc_ingest(table, rows, mode="append")
                    _move_sequence(cursor, table)
            for change in day.changes:
                _update(cursor, change)
            _delete(cursor, "offers", day.purged_offers)
            if day.outside is not None:
                _update_carrier(cursor, day.outside)
            cursor.execute(
                "UPDATE simulation.progress SET days = days + 1 WHERE days = $1 RETURNING days",
                parameters=(market.day_number - 1,),
            )
            if cursor.fetchone() is None:
                raise SourceError(f"another process has already played day {market.day_number}")
            connection.commit()
        return day

    def replay(self) -> Market:
        """What really happened so far, played again in memory."""
        progress = self.progress()
        market = Market(progress.profile, progress.seed, progress.start, self._with_outside)
        for _ in range(progress.days):
            market.next_day()
        return market

    def truth(self) -> list[Truth]:
        """What the shop did on every day played so far."""
        return self.replay().truths

    def what_happened(self) -> dict[date, dict[str, object]]:
        """Every day played so far with its numbers. How many offers there are is only known for
        the last one: that is what the lake is compared with."""
        market = self.replay()
        numbers = {
            truth.day: {name: getattr(truth, name) for name in _OF_THE_DAY}
            for truth in market.truths
        }
        for last in market.truths[-1:]:
            numbers[last.day] |= {name: getattr(last, name) for name in _AT_ITS_END}
        for by_day in (
            market.storefront.by_day(),
            market.carrier.by_day(micros(self.now())),
            market.price_lists.by_day(),
        ):
            for day, of_the_day in by_day.items():
                numbers.setdefault(day, {}).update(asdict(of_the_day))
        return numbers

    def now(self) -> datetime:
        """The shop's clock: the midnight that ends the last day played."""
        progress = self.progress()
        return start_of_day(date.fromordinal(progress.start.toordinal() + progress.days))

    def _replayed(self, progress: Progress) -> Market:
        market = self._market
        if market is None or market.day_number != progress.days:
            market = self.replay()
        # Dropped until the day is committed: a failed advance must not leave it a day ahead.
        self._market = None
        return market

    def _connect(self) -> Connection:
        connection: Connection = adbc.connect(self._conninfo)
        return connection


def _read_progress(cursor: Cursor) -> Progress | None:
    cursor.execute("SELECT profile, seed, start_date, days, simulator FROM simulation.progress")
    row = cursor.fetchone()
    if row is None:
        return None
    profile, seed, start, days, simulator = row
    if simulator != SIMULATOR:
        raise SourceError(
            f"the shop was opened by simulator {simulator} and this is {SIMULATOR}, which would "
            "play other days. `mlh reset --yes` starts over"
        )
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


def _update_carrier(cursor: Cursor, outside: Outside) -> None:
    if outside.new_parcels.num_rows:
        cursor.adbc_ingest("parcels", outside.new_parcels, "append", db_schema_name="carrier")
    _update(cursor, Change("carrier.parcels", outside.changed_parcels))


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
