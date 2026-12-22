"""Is what came from outside the shop in the lake, all of it and once?

Meant for right after a load, like the comparison with the shop's tables.
"""

from __future__ import annotations

import numpy as np
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.source import Comparison, compare
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import REJECTED
from marketplace_lakehouse.history.tables import present_rows
from marketplace_lakehouse.lake.bronze import loaded_files, loaded_to, open_bronze
from marketplace_lakehouse.sources.carrier_api import CarrierApi
from marketplace_lakehouse.sources.inbox import Inbox
from marketplace_lakehouse.sources.kafka import Topics
from marketplace_lakehouse.sources.outside import from_records


def compare_events(
    topics: Topics, topic: str, catalog: Catalog, contract: TableContract
) -> Comparison:
    """Every message Kafka still has against the offsets in the lake."""
    rows = open_bronze(catalog, contract).read("_partition", "_offset")
    partitions, offsets = rows["_partition"].to_numpy(), rows["_offset"].to_numpy()
    at_source = in_lake = found = 0
    for partition, (first, end) in topics.bounds(topic).items():
        loaded = offsets[(partitions == partition) & (offsets >= first)]
        at_source += end - first
        in_lake += len(loaded)
        found += len(np.unique(loaded[loaded < end]))
    return Comparison(
        contract.table,
        at_source,
        in_lake,
        missing=at_source - found,
        left_over=in_lake - found,
    )


def compare_parcels(api: CarrierApi, catalog: Catalog, contract: TableContract) -> Comparison:
    """Every parcel the API has, asked for again, against what the history takes for the present."""
    last = loaded_to(open_bronze(catalog, contract))
    parcels = [] if last is None else list(api.parcels(None, last))
    rows = from_records(parcels, contract)
    usable = rows.filter(pc.is_null(rows[REJECTED.name])).drop_columns(REJECTED.name)
    return compare(contract, usable, present_rows(catalog, contract))


def compare_files(inbox: Inbox, catalog: Catalog, contract: TableContract) -> Comparison:
    """Every file in the inbox against those the lake has rows from."""
    table = open_bronze(catalog, contract)
    waiting = {(file.name, file.uploaded_at, file.etag) for file in inbox.files()}
    # A file that has been replaced is no longer there, and that is as it should be.
    loaded = loaded_files(table) & waiting
    lines = table.read("_file", "_uploaded_at", "_etag", "_line")
    once = lines.group_by(lines.column_names).aggregate([])
    return Comparison(
        contract.table,
        len(waiting),
        len(loaded),
        missing=len(waiting - loaded),
        left_over=lines.num_rows - once.num_rows,
        unit="files",
    )
