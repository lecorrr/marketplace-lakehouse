"""Opening the bronze layer's tables and asking them what they have."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.lake.tables import LakeTable

BRONZE = "bronze"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# The time a table is partitioned by.
DAY_OF: dict[Load, str] = {
    "full": "_as_of",
    "incremental": "_as_of",
    "changes": "_committed_at",
    "events": "_arrived_at",
    "files": "_uploaded_at",
}


# What says how far a table is loaded.
POSITION: dict[Load, str] = DAY_OF | {"changes": "_offset"}


def open_bronze(catalog: Catalog, contract: TableContract, namespace: str = BRONZE) -> LakeTable:
    return LakeTable.open(
        catalog,
        f"{namespace}.{contract.table}",
        bronze_schema(contract),
        day_of=DAY_OF[contract.load],
        also_by="_partition" if contract.load == "events" else None,
    )


def loaded_to(table: LakeTable) -> datetime | None:
    """A table that is read in full or by watermark has every change from before this moment."""
    position = table.position("_as_of")
    return None if position is None else _EPOCH + timedelta(microseconds=position)


def loaded_files(table: LakeTable) -> set[tuple[str, datetime, str]]:
    """Name, time of upload and checksum of every file the table has rows from."""
    names = ["_file", "_uploaded_at", "_etag"]
    files = table.read(*names).group_by(names).aggregate([])
    return set(zip(*(files[name].to_pylist() for name in names), strict=True))


def set_aside(catalog: Catalog, contract: TableContract) -> str:
    """Renames a table, so that the next load begins a new one. Returns the new name."""
    now = datetime.now(UTC)
    aside = f"{BRONZE}.{contract.table}_until_{now:%Y%m%d_%H%M%S}"
    catalog.rename_table(f"{BRONZE}.{contract.table}", aside)
    return aside
