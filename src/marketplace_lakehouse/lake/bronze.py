"""Opening the bronze layer's tables and asking them what they have."""

from __future__ import annotations

from datetime import UTC, datetime
from itertools import takewhile

from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.lake.tables import STAMP_NOTE, LakeTable, moment

BRONZE = "bronze"

_ASIDE = "_until_"
# The note in a commit that is not the last one of its load.
UNFINISHED = "mlh.unfinished"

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


def bronze_tables(
    catalog: Catalog, contract: TableContract, namespace: str = BRONZE
) -> list[LakeTable]:
    """The table, after those of its name that were set aside, the oldest first."""
    if not catalog.namespace_exists(namespace):
        return []
    aside = sorted(
        name
        for _, name in catalog.list_tables(namespace)
        if name.startswith(f"{contract.table}{_ASIDE}")
    )
    return [
        *(LakeTable.existing(catalog, f"{namespace}.{name}") for name in aside),
        open_bronze(catalog, contract, namespace),
    ]


def unfinished(table: LakeTable) -> set[int]:
    """The commits of the last load, by their stamps, if it has not come to its end. One that needs
    several commits says so in all but the last. Commits without a stamp are not from loads."""
    of_loads = (note for note in table.notes() if STAMP_NOTE in note)
    of_the_last = takewhile(lambda note: UNFINISHED in note, of_loads)
    return {int(note[STAMP_NOTE]) for note in of_the_last}


def loaded_to(table: LakeTable) -> datetime | None:
    """A table that is read in full or by watermark has every change from before this moment."""
    position = table.position("_as_of")
    return None if position is None else moment(position)


def loaded_files(table: LakeTable) -> set[tuple[str, datetime, str]]:
    """Name, time of upload and checksum of every file the table has rows from."""
    names = ["_file", "_uploaded_at", "_etag"]
    files = table.read(*names).group_by(names).aggregate([])
    return set(zip(*(files[name].to_pylist() for name in names), strict=True))


def set_aside(catalog: Catalog, contract: TableContract) -> str:
    """Renames a table, so that the next load begins a new one. Returns the new name."""
    now = datetime.now(UTC)
    aside = f"{BRONZE}.{contract.table}{_ASIDE}{now:%Y%m%d_%H%M%S}"
    catalog.rename_table(f"{BRONZE}.{contract.table}", aside)
    return aside
