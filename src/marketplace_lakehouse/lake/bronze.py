"""Opening the bronze layer's tables."""

from __future__ import annotations

from datetime import UTC, datetime

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.lake.tables import LakeTable

BRONZE = "bronze"


def position_column(contract: TableContract) -> str:
    """The column whose largest value says how far the table has been loaded."""
    return "_offset" if contract.load == "changes" else "_as_of"


def open_bronze(catalog: Catalog, contract: TableContract, namespace: str = BRONZE) -> LakeTable:
    return LakeTable.open(
        catalog,
        f"{namespace}.{contract.table}",
        bronze_schema(contract),
        day_of="_committed_at" if contract.load == "changes" else "_as_of",
    )


def set_aside(catalog: Catalog, contract: TableContract) -> str:
    """Renames a table, so that the next load begins a new one. Returns the new name."""
    now = datetime.now(UTC)
    aside = f"{BRONZE}.{contract.table}_until_{now:%Y%m%d_%H%M%S}"
    catalog.rename_table(f"{BRONZE}.{contract.table}", aside)
    return aside
