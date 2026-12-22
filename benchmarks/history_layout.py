"""How should a table of versions be partitioned: by the day they ended, by the day they began, or
not at all?

    uv run python benchmarks/history_layout.py

Makes the same history of offers in each layout, a day at a time as `mlh build` does, and then asks
each about two moments. Needs no services: the tables are in a temporary folder.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from tempfile import TemporaryDirectory
from typing import NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import AlwaysTrue, IsNull

from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.history.tables import history_schema, rows_at
from marketplace_lakehouse.lake.tables import LakeTable

OFFERS = 500_000
CHANGES_PER_DAY = 44_000
DAYS = 30

# None stands for a table with one partition.
LAYOUTS = {"by end": "_valid_to", "by beginning": "_valid_from", "not at all": None}

SCHEMA = history_schema(load_contracts()["offers"])
TIME = pa.timestamp("us", tz="UTC")
OPENED = datetime(2026, 9, 23, 21, tzinfo=UTC)


class Change(NamedTuple):
    """What a day changes, in the same parts as a build."""

    ended: pa.Table
    still_open: pa.Table
    opened: pa.Table


def midnight(day: int) -> datetime:
    return OPENED + timedelta(days=day)


def column(value: object, rows: int, type_: pa.DataType = TIME) -> pa.Array:
    return pa.repeat(pa.scalar(value, type_), rows)


def new_versions(rng: np.random.Generator, ids: pa.Array, since: pa.Array, day: int) -> pa.Table:
    """With values that take about as much room as the simulator's."""
    rows = len(ids)
    prices = pa.array(rng.integers(50, 50_000, rows) - 0.01).cast(pa.decimal128(12, 2))
    values = {
        "id": ids,
        "product_id": pa.array(rng.integers(1, 350_000, rows)),
        "seller_id": pa.array(rng.integers(1, 300, rows)),
        "price": prices,
        "stock": pa.array(rng.integers(0, 90, rows), pa.int32()),
        "status": column("active", rows, pa.string()),
        "created_at": column(midnight(-30), rows),
        "updated_at": since,
        "_valid_from": since,
        "_known_from": column(midnight(day), rows),
    }
    columns = [values.get(field.name, pa.nulls(rows, field.type)) for field in SCHEMA]
    return pa.table(columns, schema=SCHEMA)


def changes() -> Iterator[Change]:
    rng = np.random.default_rng(7)
    ids = pa.array(np.arange(OFFERS))
    versions = new_versions(rng, ids, column(midnight(-1), OFFERS), 0)
    yield Change(SCHEMA.empty_table(), SCHEMA.empty_table(), versions)
    for day in range(1, DAYS + 1):
        changed = pa.array(np.sort(rng.choice(OFFERS, CHANGES_PER_DAY, replace=False)))
        since = pa.array(rng.integers(0, 86_400_000_000, CHANGES_PER_DAY)).cast(pa.duration("us"))
        at = pc.add(column(midnight(day - 1), CHANGES_PER_DAY), since)
        ended = versions.take(changed)
        for name, end in {
            "_valid_to": at,
            "_end_known_from": column(midnight(day), CHANGES_PER_DAY),
        }.items():
            ended = ended.set_column(SCHEMA.get_field_index(name), SCHEMA.field(name), end)
        stays = pc.invert(pc.is_in(ids, changed))
        opened = new_versions(rng, changed, at, day)
        yield Change(ended, versions.filter(stays), opened)
        versions = pa.concat_tables([versions.filter(stays), opened]).sort_by("id")


def new_table(folder: str, day_of: str | None) -> LakeTable:
    catalog: Catalog = SqlCatalog(
        "local", uri=f"sqlite:///{folder}/catalog.db", warehouse=f"file://{folder}/warehouse"
    )
    if day_of is not None:
        return LakeTable.open(catalog, "history.offers", SCHEMA, day_of=day_of)
    catalog.create_namespace("history")
    catalog.create_table("history.offers", SCHEMA)
    return LakeTable.existing(catalog, "history.offers")


def written(table: LakeTable) -> int:
    """All bytes of data files ever written to the table."""
    return sum(int(note.get("added-files-size", 0)) for note in table.notes())


def build(table: LakeTable, day_of: str | None) -> list[tuple[int, float]]:
    """For each day the bytes its build has written and the seconds it took."""
    everything = SCHEMA.empty_table()
    builds = []
    for ended, still_open, opened in changes():
        before, started = written(table), time.monotonic()
        if day_of == "_valid_to":
            table.rewrite(IsNull(term="_valid_to"), pa.concat_tables([still_open, opened]), [ended])
        else:
            # Any file can have a version that ends, and Iceberg replaces files, not rows.
            past = everything.filter(pc.is_valid(everything["_valid_to"]))
            everything = pa.concat_tables([past, ended, still_open, opened])
            table.rewrite(AlwaysTrue(), everything, [])
        seconds = time.monotonic() - started
        builds.append((written(table) - before, seconds))
    return builds


def seconds_to_ask(table: LakeTable, moment: datetime) -> float:
    started = time.monotonic()
    found = rows_at(table, ["price", "status"], moment, moment)
    seconds = time.monotonic() - started
    if found.num_rows != OFFERS:
        raise SystemExit(f"{found.num_rows:,} offers at {moment}")
    return seconds


def main() -> None:
    print(f"{OFFERS:,} offers, {CHANGES_PER_DAY:,} changes a day, {DAYS} days\n")
    days = [DAYS // 3, 2 * DAYS // 3, DAYS]
    titles = [*(f"build {day}" for day in days), "", "yesterday", f"{DAYS - 1} days ago"]
    print(f"{'partitioned':<14}" + "".join(f"{title:>13}" for title in titles))
    for name, day_of in LAYOUTS.items():
        with TemporaryDirectory() as folder:
            table = new_table(folder, day_of)
            builds = build(table, day_of)
            asked = [seconds_to_ask(table, midnight(day)) for day in (DAYS - 1, 1)]
        cells = [f"{builds[day][0] / 1e6:.1f} MB" for day in days]
        cells += [f"{seconds:.2f} s" for seconds in (builds[-1][1], *asked)]
        print(f"{name:<14}" + "".join(f"{cell:>13}" for cell in cells))


if __name__ == "__main__":
    main()
