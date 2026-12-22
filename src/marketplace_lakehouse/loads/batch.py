"""Full and incremental loads.

An incremental load reads the rows changed in a half-open window: from where the lake's table ends
to a time before which nothing can change any more. The window's end is written into its rows, so
the next load starts exactly there. A load that dies before its commit leaves the table as it was,
and one that dies after it finds nothing left to do.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import READ_COLUMNS
from marketplace_lakehouse.errors import SourceError
from marketplace_lakehouse.lake.bronze import BRONZE, open_bronze, position_column
from marketplace_lakehouse.sources.postgres import ShopReader, Snapshot

Mode = Literal["full", "incremental", "up to date"]
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class BatchLoad:
    table: str
    mode: Mode
    rows: int
    as_of: datetime


def load_tables(
    shop: ShopReader,
    catalog: Catalog,
    contracts: Iterable[TableContract],
    *,
    as_of: datetime | None = None,
    namespace: str = BRONZE,
) -> Iterator[BatchLoad]:
    """Loads the tables from one snapshot of the shop, yielding each as it is committed.

    `as_of` is for the simulated past, where the shop's clock is not the real one: it says what
    time it is in the shop, and the shop is checked to have no change after it.
    """
    moment = as_of or shop.safe_time()
    with shop.snapshot() as snapshot:
        for contract in contracts:
            if as_of is not None:
                _check_clock(snapshot, contract, as_of)
            yield _load(snapshot, catalog, contract, moment, namespace)


def _check_clock(snapshot: Snapshot, contract: TableContract, as_of: datetime) -> None:
    latest = snapshot.latest_change(contract)
    if latest is not None and latest >= as_of:
        raise SourceError(f"{contract.table} has changed at {latest}, after {as_of}")


def _load(
    snapshot: Snapshot,
    catalog: Catalog,
    contract: TableContract,
    as_of: datetime,
    namespace: str,
) -> BatchLoad:
    table = open_bronze(catalog, contract, namespace)
    position = table.position(position_column(contract))
    loaded_to = None if position is None else _EPOCH + timedelta(microseconds=position)
    if loaded_to is not None and loaded_to >= as_of:
        return BatchLoad(contract.table, "up to date", 0, loaded_to)

    since = loaded_to if contract.load != "full" else None
    mode: Mode = "full" if since is None else "incremental"
    parts = (
        _with_origin(part.sort_by(contract.key), mode, as_of)
        for part in snapshot.read(contract, since, as_of)
    )
    rows = table.append(parts)
    if contract.load == "full" and not rows:
        raise SourceError(f"{contract.table}: the shop returned no rows for a full load")
    return BatchLoad(contract.table, mode, rows, as_of)


def _with_origin(part: pa.Table, mode: Mode, as_of: datetime) -> pa.Table:
    loaded_at = datetime.now(UTC)
    for field, value in zip(READ_COLUMNS, (mode, as_of, loaded_at), strict=True):
        part = part.append_column(field, pa.repeat(pa.scalar(value, field.type), part.num_rows))
    return part
