"""The shop, the sources around it and the lake, wired together from the settings."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from typing import Any

import adbc_driver_manager
import psycopg
import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.contracts import ContractReport, check_contracts
from marketplace_lakehouse.checks.history import HistoryReport, check_history
from marketplace_lakehouse.checks.outside import compare_events, compare_files, compare_parcels
from marketplace_lakehouse.checks.rejected import RejectedShare, rejected_rows, rejected_share
from marketplace_lakehouse.checks.source import Comparison, compare_with_shop
from marketplace_lakehouse.checks.truth import TruthCheck, compare_with_truth
from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import SOURCES, Source, TableContract, load_contracts
from marketplace_lakehouse.errors import ContractError, LakehouseError
from marketplace_lakehouse.history.build import Built, behind, build_history
from marketplace_lakehouse.history.numbers import (
    Numbers,
    daily_numbers,
    midnight_after,
    shop_at,
)
from marketplace_lakehouse.history.tables import HISTORY, versions_of
from marketplace_lakehouse.lake.bronze import bronze_tables, set_aside
from marketplace_lakehouse.lake.warehouse import connect, drop_tables, prepare_warehouse
from marketplace_lakehouse.loads.batch import load_tables
from marketplace_lakehouse.loads.changes import load_changes
from marketplace_lakehouse.loads.events import load_events
from marketplace_lakehouse.loads.parcels import load_parcels
from marketplace_lakehouse.loads.price_lists import load_price_lists
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.shop.database import drop_shop, prepare_shop
from marketplace_lakehouse.shop.simulation import Simulation
from marketplace_lakehouse.sources.capture import ChangeCapture
from marketplace_lakehouse.sources.carrier_api import CarrierApi
from marketplace_lakehouse.sources.inbox import Inbox
from marketplace_lakehouse.sources.kafka import Topics, create_clicks_topic, delete_topics
from marketplace_lakehouse.sources.postgres import ShopReader

# What a source can fail with while the program itself is in order.
FAILURES = (LakehouseError, psycopg.Error, adbc_driver_manager.Error)

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Failed:
    source: Source
    error: Exception


class Lab:
    def __init__(self, settings: Settings, *, with_outside: bool = True) -> None:
        """Without the outside the simulated days have nothing but the shop's own tables."""
        self.settings = settings
        self.contracts = load_contracts()
        self.simulation = Simulation(settings, with_outside=with_outside)
        self.capture = ChangeCapture(settings)
        self.shop = ShopReader(settings)

    @cached_property
    def catalog(self) -> Catalog:
        return connect(self.settings)

    @cached_property
    def inbox(self) -> Inbox:
        return Inbox(self.settings)

    def prepare(self) -> None:
        """Databases, roles, the clicks' topic, buckets and warehouse. Safe to repeat."""
        prepare_shop(self.settings, self.contracts_of("shop"))
        create_clicks_topic(self.settings)
        self.inbox.create()
        prepare_warehouse(self.settings)

    def remove(self) -> None:
        """Deletes this lab's shop, topics, files and tables."""
        self.capture.remove()
        drop_shop(self.settings)
        delete_topics(self.settings)
        self.inbox.empty()
        drop_tables(self.catalog)

    def start_over(self) -> None:
        self.inbox.create()
        prepare_warehouse(self.settings)
        self.remove()
        self.prepare()

    def start_capture(self) -> None:
        self.capture.start(self.contracts_of("shop"))
        self.capture.wait_until_running()

    def recapture(self, anew: Iterable[str] = ()) -> list[str]:
        """Copies the captured tables again, when the lake has lost the trail of their changes.

        The tables in `anew` also get an empty topic and an empty table in the lake. What the lake
        had of them stays under the names this returns.
        """
        tables = [self.contracts[table] for table in anew]
        self.capture.remove()
        self.capture.drop_slot()
        aside = [set_aside(self.catalog, contract) for contract in tables]
        if tables:
            topics = [self.settings.changes_topic(contract.table) for contract in tables]
            delete_topics(self.settings, topics)
        self.start_capture()
        return aside

    def set_aside(self, table: str) -> str:
        """Lets the next load begin a table again with whatever its source still has."""
        contract = self.contracts[table]
        if contract.load == "changes":
            raise ContractError(f"{table} is captured: `mlh recapture --anew {table}` is for that")
        return set_aside(self.catalog, contract)

    def contracts_of(self, source: Source) -> list[TableContract]:
        return [contract for contract in self.contracts.values() if contract.source == source]

    def clock(self, *, live: bool = False) -> Clock:
        """The simulated shop's or, `live`, the real one."""
        return Clock() if live else self.simulation.clock()

    def load(
        self, sources: Iterable[Source] = SOURCES, *, live: bool = False
    ) -> Iterator[Loaded | Failed]:
        """Brings the bronze layer up to date. A source that fails does not keep the others from
        loading. The shop's tables and the parcels are read up to the shop's present time."""
        as_of = None if live else self.clock().now()
        loads: dict[Source, list[Callable[[], Iterable[Loaded]]]] = {
            "shop": [lambda: self.load_batch(as_of), self.load_captured],
            "storefront": [self.load_clicks],
            "carrier": [lambda: self.load_parcels(as_of)],
            "sellers": [self.load_price_lists],
        }
        for source in sources:
            for load in loads[source]:
                try:
                    yield from load()
                except FAILURES as error:
                    yield Failed(source, error)

    def load_batch(self, as_of: datetime | None) -> Iterator[Loaded]:
        """The shop's tables that are read in full or by watermark."""
        contracts = [c for c in self.contracts_of("shop") if c.load != "changes"]
        report = check_contracts(self.settings, contracts)
        for column in report.undecided:
            _LOG.warning("%s is not in the contract and is not loaded", column)
        if report.broken:
            raise ContractError("; ".join(report.broken))
        yield from load_tables(self.shop, self.catalog, contracts, as_of=as_of)

    def load_captured(self) -> Iterator[Loaded]:
        """Everything changed in the shop before this call, by way of Kafka."""
        self.capture.wait_until_captured()
        contracts = [c for c in self.contracts_of("shop") if c.load == "changes"]
        with Topics.connect(self.settings) as topics:
            yield from load_changes(topics, self.settings, self.catalog, contracts)

    def load_clicks(self) -> Iterator[Loaded]:
        with Topics.connect(self.settings) as topics:
            yield load_events(
                topics, self.settings.clicks_topic, self.catalog, self.contracts["clicks"]
            )

    def load_parcels(self, as_of: datetime | None) -> Iterator[Loaded]:
        with CarrierApi.connect(self.settings) as api:
            yield load_parcels(
                api, self.catalog, self.contracts["parcels"], as_of=as_of or datetime.now(UTC)
            )

    def load_price_lists(self) -> Iterator[Loaded]:
        yield load_price_lists(self.inbox, self.catalog, self.contracts["price_lists"])

    def build(
        self, sources: Iterable[Source] = SOURCES, *, live: bool = False
    ) -> Iterator[Built | Failed]:
        """Brings the history up to date with what has been loaded."""
        clock = self.clock(live=live)
        for source in sources:
            for contract in self.contracts_of(source):
                try:
                    yield build_history(self.catalog, contract, clock)
                except FAILURES as error:
                    yield Failed(source, error)

    def forget_history(self, tables: Iterable[str]) -> None:
        """The next build makes these tables again from everything that was loaded."""
        for table in tables:
            name = f"{HISTORY}.{table}"
            if self.catalog.table_exists(name):
                self.catalog.purge_table(name)

    def behind(self) -> list[str]:
        """The tables whose history does not have everything that was loaded."""
        return [name for name, c in self.contracts.items() if behind(self.catalog, c)]

    def numbers(self, day: date, *, live: bool = False) -> Numbers:
        """The numbers of a day as they were known at each midnight of the month after it, and as
        they are known now."""
        now = self.clock(live=live).now()
        midnights = (midnight_after(day + timedelta(days=n)) for n in range(31))
        moments = [midnight for midnight in midnights if midnight < now]
        return daily_numbers(self.catalog, self.contracts, [day], [*moments, now])

    def shop_at(self, moment: datetime, known_at: datetime | None) -> dict[str, object]:
        return shop_at(self.catalog, self.contracts, moment, known_at)

    def versions(self, table: str, key: str) -> list[dict[str, Any]]:
        return versions_of(self.catalog, self.contracts[table], key)

    def check_contracts(self) -> ContractReport:
        """Only the shop's: nobody promises what the others send, so each row is looked at."""
        return check_contracts(self.settings, self.contracts_of("shop"))

    def compare_with_sources(self) -> Iterator[Comparison]:
        yield from compare_with_shop(self.shop, self.catalog, self.contracts_of("shop"))
        with Topics.connect(self.settings) as topics:
            yield compare_events(
                topics, self.settings.clicks_topic, self.catalog, self.contracts["clicks"]
            )
        with CarrierApi.connect(self.settings) as api:
            yield compare_parcels(api, self.catalog, self.contracts["parcels"])
        yield compare_files(self.inbox, self.catalog, self.contracts["price_lists"])

    def rejected_shares(self) -> Iterator[RejectedShare]:
        for contract in self.contracts.values():
            if contract.can_reject:
                yield rejected_share(self.catalog, contract)

    def rejected_rows(self, table: str, limit: int) -> list[tuple[str, str]]:
        return rejected_rows(self.catalog, self.contracts[table], limit)

    def check_history(self) -> HistoryReport:
        return check_history(self.catalog, self.contracts)

    def compare_with_truth(self) -> list[TruthCheck]:
        """At every moment at which every source was loaded."""
        loaded = self._moments_loaded()
        known = self.simulation.what_was_known()
        return compare_with_truth(
            self.catalog,
            self.contracts,
            {moment: numbers for moment, numbers in known.items() if moment in loaded},
        )

    def _moments_loaded(self) -> set[datetime]:
        clock = self.clock()
        # What is captured is loaded by itself.
        loads: dict[tuple[Source, bool], set[datetime]] = {}
        for contract in self.contracts.values():
            stamps = {
                stamp
                for part in bronze_tables(self.catalog, contract)
                for stamp in part.stamps_after(None)
            }
            times = clock.shop_time(pa.chunked_array([pa.array(stamps, pa.int64())]))
            moments = loads.setdefault((contract.source, contract.load == "changes"), set())
            moments.update(times.to_pylist())
        return set.intersection(*loads.values())
