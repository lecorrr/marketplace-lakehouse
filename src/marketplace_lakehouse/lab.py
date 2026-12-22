"""The shop, the sources around it and the lake, wired together from the settings."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cached_property

import adbc_driver_manager
import psycopg
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.contracts import ContractReport, check_contracts
from marketplace_lakehouse.checks.outside import compare_events, compare_files, compare_parcels
from marketplace_lakehouse.checks.rejected import RejectedShare, rejected_rows, rejected_share
from marketplace_lakehouse.checks.source import Comparison, compare_with_shop
from marketplace_lakehouse.checks.truth import TruthCheck, compare_with_truth
from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import SOURCES, Source, TableContract, load_contracts
from marketplace_lakehouse.errors import ContractError, LakehouseError
from marketplace_lakehouse.lake.bronze import set_aside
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

    def load(
        self, sources: Iterable[Source] = SOURCES, *, live: bool = False
    ) -> Iterator[Loaded | Failed]:
        """Brings the lake up to date. A source that fails does not keep the others from loading.

        The shop's tables and the parcels are read up to the simulated shop's clock or, `live`, to
        the real one.
        """
        as_of = None if live else self.simulation.now()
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

    def compare_with_truth(self) -> list[TruthCheck]:
        return compare_with_truth(self.catalog, self.contracts, self.simulation.what_happened())
