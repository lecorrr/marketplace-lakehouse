"""Keeping the lake's tables in shape.

Every commit adds files and none of them ever goes away: the rows, the lists of the files with
rows, and the snapshot that names the lists. A table that is written to every day has hundreds of
small files after a year, and who reads it has to open them all. So now and then the small ones are
merged, the snapshots that nobody goes back to are forgotten, and what no snapshot needs is
deleted. No row and no answer changes. Trino does the work.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import timedelta

from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from marketplace_lakehouse.lake.tables import LakeTable
from marketplace_lakehouse.lake.trino import Trino

# A load writes its files before the commit that names them, so a file without a name may be on its
# way. No load takes this long.
STRAY_AFTER = timedelta(days=1)


@dataclass(frozen=True)
class Shape:
    files: int = 0
    bytes: int = 0
    snapshots: int = 0


@dataclass(frozen=True)
class Tidied:
    table: str
    before: Shape
    after: Shape


def tidy(
    catalog: Catalog,
    trino: Trino,
    name: str,
    *,
    keep: timedelta,
    stray_after: timedelta = STRAY_AFTER,
    notes: Iterable[str] = (),
) -> Tidied:
    """Snapshots stay for the time `keep`, and the last one always does. `notes` are those that
    have to stay readable."""
    namespace, table = name.split(".")
    quoted = f'"{namespace}"."{table}"'
    before = _shape(catalog.load_table(name))
    trino.query(f"ALTER TABLE {quoted} EXECUTE optimize")
    LakeTable.existing(catalog, name).renew_notes(notes)
    # Trino refuses less than a week unless it is told that this is meant.
    trino.query(
        f"ALTER TABLE {quoted} EXECUTE expire_snapshots(retention_threshold => '{_text(keep)}')",
        expire_snapshots_min_retention=_text(keep),
    )
    trino.query(
        f"ALTER TABLE {quoted} "
        f"EXECUTE remove_orphan_files(retention_threshold => '{_text(stray_after)}')",
        remove_orphan_files_min_retention=_text(stray_after),
    )
    return Tidied(name, before, _shape(catalog.load_table(name)))


def _shape(table: Table) -> Shape:
    snapshot = table.current_snapshot()
    if snapshot is None or snapshot.summary is None:
        return Shape()
    totals = snapshot.summary.additional_properties
    return Shape(
        files=int(totals["total-data-files"]) + int(totals["total-delete-files"]),
        bytes=int(totals["total-files-size"]),
        snapshots=len(table.metadata.snapshots),
    )


def _text(time: timedelta) -> str:
    return f"{time.total_seconds():.0f}s"
