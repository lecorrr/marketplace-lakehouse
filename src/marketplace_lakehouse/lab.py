"""The shop, change capture and the lake, wired together from the settings."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from functools import cached_property

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.contracts import check_contracts
from marketplace_lakehouse.checks.numbers import by_day, offers_now
from marketplace_lakehouse.checks.source import Comparison, compare_with_shop
from marketplace_lakehouse.checks.state import read_latest
from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import TableContract, load_contracts
from marketplace_lakehouse.errors import ContractError
from marketplace_lakehouse.lake.bronze import set_aside
from marketplace_lakehouse.lake.warehouse import connect, drop_tables, prepare_warehouse
from marketplace_lakehouse.loads.batch import BatchLoad, load_tables
from marketplace_lakehouse.loads.changes import ChangeLoad, load_changes
from marketplace_lakehouse.shop.database import drop_shop, prepare_shop
from marketplace_lakehouse.shop.simulation import Simulation
from marketplace_lakehouse.sources.capture import ChangeCapture
from marketplace_lakehouse.sources.kafka import Topics, delete_topics
from marketplace_lakehouse.sources.postgres import ShopReader

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class TruthCheck:
    """One day's number: what happened, and what the lake says."""

    day: date
    name: str
    happened: object
    in_lake: object

    @property
    def equal(self) -> bool:
        return self.happened == self.in_lake


class Lab:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.contracts = load_contracts()
        self.simulation = Simulation(settings)
        self.capture = ChangeCapture(settings)
        self.shop = ShopReader(settings)

    @cached_property
    def catalog(self) -> Catalog:
        return connect(self.settings)

    def prepare(self) -> None:
        """Databases, roles, bucket and warehouse. Safe to repeat."""
        prepare_shop(self.settings, self.contracts.values())
        prepare_warehouse(self.settings)

    def start_over(self) -> None:
        """Deletes this lab's shop, topics and tables, and prepares it again."""
        self.capture.remove()
        drop_shop(self.settings)
        delete_topics(self.settings)
        prepare_warehouse(self.settings)
        drop_tables(self.catalog)
        self.prepare()

    def start_capture(self) -> None:
        self.capture.start(self.contracts.values())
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
            delete_topics(self.settings, [contract.table for contract in tables])
        self.start_capture()
        return aside

    def loaded_by(self, *loads: str) -> list[TableContract]:
        return [contract for contract in self.contracts.values() if contract.load in loads]

    def load_batch(self, *, live: bool = False) -> Iterator[BatchLoad]:
        """Tables read in full or by watermark, up to the shop's clock or, `live`, the real one."""
        contracts = self.loaded_by("full", "incremental")
        report = check_contracts(self.settings, contracts)
        for column in report.undecided:
            _LOG.warning("%s is not in the contract and is not loaded", column)
        if report.broken:
            raise ContractError("; ".join(report.broken))
        as_of = None if live else self.simulation.now()
        yield from load_tables(self.shop, self.catalog, contracts, as_of=as_of)

    def load_captured(self) -> Iterator[ChangeLoad]:
        """Everything changed in the shop before this call, by way of Kafka."""
        self.capture.wait_until_captured()
        with Topics.connect(self.settings) as topics:
            yield from load_changes(topics, self.catalog, self.loaded_by("changes"))

    def compare_with_shop(self) -> Iterator[Comparison]:
        return compare_with_shop(self.shop, self.catalog, self.contracts.values())

    def compare_with_truth(self) -> list[TruthCheck]:
        lake = {
            name: read_latest(self.catalog, self.contracts[name])
            for name in ("orders", "order_items", "returns", "offers")
        }
        days = by_day(lake)
        truth = self.simulation.truth()
        checks = [
            TruthCheck(day.day, name, getattr(day, name), getattr(days.get(day.day), name, None))
            for day in truth
            for name in ("orders_placed", "orders_cancelled", "items_sold", "turnover", "refunds")
        ]
        offers = offers_now(lake["offers"])
        return checks + [
            TruthCheck(day.day, name, getattr(day, name), getattr(offers, name))
            for day in truth[-1:]
            for name in ("offers", "offers_on_sale", "price_total")
        ]
