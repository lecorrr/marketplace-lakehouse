"""The same days of offers loaded in three ways, to see what each way misses."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import duckdb
import pyarrow as pa

from marketplace_lakehouse.checks.source import Comparison, compare_with_shop
from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.loads.batch import load_tables
from marketplace_lakehouse.loads.changes import load_changes
from marketplace_lakehouse.shop.day import Truth
from marketplace_lakehouse.shop.profiles import Profile
from marketplace_lakehouse.sources.kafka import Topics

LOADS: tuple[Load, ...] = ("full", "incremental", "changes")


@dataclass(frozen=True)
class LoadOutcome:
    load: Load
    rows: int
    bytes: int
    comparison: Comparison
    # How many of the states an offer has been in can be found in the lake.
    versions: int


def compare_loads(
    settings: Settings,
    profile: Profile,
    seed: int,
    start: date,
    days: int,
    report: Callable[[Truth], None],
) -> tuple[Truth, list[LoadOutcome]]:
    """Runs in a shop and a warehouse of its own, which it empties first."""
    own = settings.model_copy(update={"shop_database": "shop_compare", "warehouse": "compare"})
    lab = Lab(own, with_outside=False)
    lab.start_over()
    lab.simulation.open(profile, seed, start)
    contracts = {load: lab.contracts["offers"].model_copy(update={"load": load}) for load in LOADS}
    try:
        lab.start_capture()
        _load_all(lab, contracts)
        for _ in range(days):
            day = lab.simulation.advance()
            _load_all(lab, contracts)
            report(day.truth)
    finally:
        # Left behind, the slot would make the shop's server keep its log for nobody.
        lab.capture.remove()
        lab.capture.drop_slot()
    truth = lab.simulation.truth()[-1]
    return truth, [_outcome(lab, contracts[load]) for load in LOADS]


def _namespace(load: Load) -> str:
    return f"by_{load}"


def _load_all(lab: Lab, contracts: dict[Load, TableContract]) -> None:
    now = lab.simulation.now()
    for load in ("full", "incremental"):
        for _ in load_tables(
            lab.shop, lab.catalog, [contracts[load]], as_of=now, namespace=_namespace(load)
        ):
            pass
    lab.capture.wait_until_captured()
    with Topics.connect(lab.settings) as topics:
        for _ in load_changes(
            topics,
            lab.settings,
            lab.catalog,
            [contracts["changes"]],
            namespace=_namespace("changes"),
        ):
            pass


def _outcome(lab: Lab, contract: TableContract) -> LoadOutcome:
    namespace = _namespace(contract.load)
    table = open_bronze(lab.catalog, contract, namespace)
    contents = table.contents()
    (comparison,) = compare_with_shop(lab.shop, lab.catalog, [contract], namespace)
    return LoadOutcome(
        load=contract.load,
        rows=contents.rows,
        bytes=contents.bytes,
        comparison=comparison,
        versions=count_versions(contract, table.read(*version_columns(contract))),
    )


def version_columns(contract: TableContract) -> tuple[str, ...]:
    return ("id", "_lsn", "_op") if contract.load == "changes" else ("id", "updated_at")


def count_versions(contract: TableContract, bronze: pa.Table) -> int:
    """Different states of the offers; the same state read twice counts once."""
    version = ", ".join(version_columns(contract))
    alive = "WHERE _op <> 'd'" if contract.load == "changes" else ""
    query = f"SELECT count(*) FROM (SELECT DISTINCT {version} FROM bronze {alive})"  # noqa: S608
    with duckdb.connect() as connection:
        connection.register("bronze", bronze)
        row = connection.execute(query).fetchone()
    assert row is not None  # noqa: S101  # an aggregate always returns a row
    return int(row[0])
