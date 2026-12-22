"""Loading parcels from the delivery company's API.

The API can be asked for what was updated between two moments, and nobody but the company knows
whether an update from before the end of that window is still on its way. It promises one within
`late_by_hours`. So each load goes back that far behind the end of the last one, and leaves out
what the lake already has.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import GreaterThanOrEqual

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import READ_COLUMNS, REJECTED, with_origin
from marketplace_lakehouse.lake.bronze import BRONZE, loaded_to, open_bronze
from marketplace_lakehouse.loads.result import Loaded, Mode
from marketplace_lakehouse.sources.carrier_api import CarrierApi
from marketplace_lakehouse.sources.outside import from_records

_LOG = logging.getLogger(__name__)


def load_parcels(
    api: CarrierApi,
    catalog: Catalog,
    contract: TableContract,
    *,
    as_of: datetime,
    namespace: str = BRONZE,
) -> Loaded:
    table = open_bronze(catalog, contract, namespace)
    last = loaded_to(table)
    if last is not None and last >= as_of:
        return Loaded(contract.table, "up to date")

    since = None if last is None else last - timedelta(hours=contract.late_by_hours)
    parcels = list(api.parcels(since, as_of))
    fields = {field for parcel in parcels for field in parcel}
    for field in sorted(fields - contract.declared.keys() - contract.not_shared.keys()):
        _LOG.warning("%s.%s is not in the contract and is not loaded", contract.table, field)

    rows = from_records(parcels, contract)
    mode: Mode = "full"
    if since is not None:
        mode = "incremental"
        loaded = table.read(
            contract.key,
            contract.changed_at,
            where=GreaterThanOrEqual(term=contract.changed_at, value=since),
        )
        rows = _without(rows, loaded, contract)
    if rows.num_rows:
        table.append([with_origin(rows, READ_COLUMNS, _mode=mode, _as_of=as_of)])
    rejected = rows.num_rows - rows[REJECTED.name].null_count
    return Loaded(contract.table, mode, rows.num_rows, rejected)


def _without(rows: pa.Table, loaded: pa.Table, contract: TableContract) -> pa.Table:
    """The versions of parcels that are not among those already loaded."""
    same = " AND ".join(
        f"rows.{column} IS NOT DISTINCT FROM loaded.{column}"
        for column in (contract.key, contract.changed_at)
    )
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.register("rows", rows)
        connection.register("loaded", loaded)
        # Column names come from the contract files, which allow only plain lower-case ones.
        new = connection.sql(f"SELECT rows.* FROM rows ANTI JOIN loaded ON {same}")  # noqa: S608
        return new.to_arrow_table().cast(rows.schema)
