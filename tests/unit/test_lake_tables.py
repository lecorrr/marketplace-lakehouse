"""The lake's tables on a local catalog: SQLite and a folder instead of the services."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import GreaterThanOrEqual

from marketplace_lakehouse.errors import ConcurrentLoadError, LakeError
from marketplace_lakehouse.lake.tables import LakeTable

TIME = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("price", pa.decimal128(12, 2)),
        pa.field("_as_of", TIME, nullable=False),
        pa.field("_offset", pa.int64(), nullable=False),
    ]
)
MIDNIGHT = datetime(2026, 9, 23, 21, tzinfo=UTC)
PARTITION = "_partition"

Open = Callable[[], LakeTable]


@pytest.fixture
def catalog(tmp_path: Path) -> Iterator[Catalog]:
    catalog = SqlCatalog(
        "local", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}/warehouse"
    )
    yield catalog
    catalog.close()


@pytest.fixture
def open_table(catalog: Catalog) -> Open:
    return lambda: LakeTable.open(catalog, "bronze.offers", SCHEMA, day_of="_as_of")


def rows(first: int, count: int, as_of: datetime = MIDNIGHT) -> pa.Table:
    ids = list(range(first, first + count))
    return pa.table(
        {"id": ids, "price": [None] * count, "_as_of": [as_of] * count, "_offset": ids},
        schema=SCHEMA,
    )


def test_a_new_table_has_no_position(open_table: Open) -> None:
    assert open_table().position("_offset") is None


def test_the_position_is_the_largest_value_in_the_rows(open_table: Open) -> None:
    open_table().append([rows(0, 10), rows(10, 5, MIDNIGHT.replace(day=24))])
    table = open_table()

    assert table.position("_offset") == 14
    # Exact to the microsecond, and not the last row's by accident.
    assert table.position("_as_of") == int(MIDNIGHT.replace(day=24).timestamp()) * 1_000_000


def test_every_partition_has_a_position_of_its_own(catalog: Catalog) -> None:
    schema = SCHEMA.insert(3, pa.field("_partition", pa.int32(), nullable=False))

    def open_partitioned() -> LakeTable:
        return LakeTable.open(catalog, "bronze.clicks", schema, day_of="_as_of", also_by=PARTITION)

    def of(partitions: list[int], first: int) -> pa.Table:
        part = rows(first, len(partitions))
        return part.append_column("_partition", pa.array(partitions, pa.int32()))

    assert open_partitioned().positions("_offset", per=PARTITION) == {}
    open_partitioned().append([of([0, 0, 2], first=10), of([2, 1], first=5)])
    open_partitioned().append([of([1], first=99)])

    assert open_partitioned().positions("_offset", per=PARTITION) == {0: 11, 1: 99, 2: 12}
    assert open_partitioned().position("_offset") == 99


def test_rows_are_counted_without_reading_them_all(open_table: Open) -> None:
    open_table().append([rows(0, 10), rows(10, 5, MIDNIGHT.replace(day=24))])

    later = GreaterThanOrEqual(term="_as_of", value=MIDNIGHT.replace(day=24))

    assert open_table().count(later) == 5


def test_only_numbers_and_times_have_a_position(open_table: Open) -> None:
    with pytest.raises(TypeError, match=r"price is decimal\(12, 2\)"):
        open_table().position("price")


def test_all_parts_land_or_none(open_table: Open) -> None:
    table = open_table()

    def parts() -> object:
        yield rows(0, 10)
        raise ConnectionError("the shop went away")

    with pytest.raises(ConnectionError):
        table.append(parts())  # type: ignore[arg-type]

    assert open_table().read().num_rows == 0


def test_nothing_to_append_leaves_no_trace(open_table: Open) -> None:
    table = open_table()

    assert table.append([]) == 0
    assert open_table().position("_offset") is None


def test_the_second_of_two_loads_from_one_position_is_refused(open_table: Open) -> None:
    open_table().append([rows(0, 10)])
    first, second = open_table(), open_table()
    assert first.position("_offset") == second.position("_offset") == 9

    first.append([rows(10, 5)])
    with pytest.raises(ConcurrentLoadError, match=r"bronze.offers: another load committed first"):
        second.append([rows(10, 5)])

    assert sorted(open_table().read("id")["id"].to_pylist()) == list(range(15))


def test_a_table_that_retries_commits_is_refused(catalog: Catalog, open_table: Open) -> None:
    open_table()
    with catalog.load_table("bronze.offers").transaction() as transaction:
        transaction.set_properties({"commit.retry.num-retries": "4"})

    with pytest.raises(LakeError, match="must be 0, or loads can double rows"):
        open_table()


def test_a_column_the_contract_gained_is_added(catalog: Catalog, open_table: Open) -> None:
    open_table().append([rows(0, 2)])
    wider = SCHEMA.append(pa.field("warranty", pa.int32()))

    table = LakeTable.open(catalog, "bronze.offers", wider, day_of="_as_of")
    table.append([rows(2, 1).append_column("warranty", pa.array([24], pa.int32()))])

    found = open_table().read("id", "warranty").sort_by("id")
    assert found["warranty"].to_pylist() == [None, None, 24]


def test_a_column_that_changed_type_needs_a_person(catalog: Catalog, open_table: Open) -> None:
    open_table()
    changed = SCHEMA.set(1, pa.field("price", pa.decimal128(14, 2)))

    with pytest.raises(LakeError, match=r"bronze.offers.price is decimal\(12, 2\) in the lake"):
        LakeTable.open(catalog, "bronze.offers", changed, day_of="_as_of")


def test_an_empty_key_is_refused(open_table: Open) -> None:
    nobody = pa.table(
        {"id": pa.array([None], pa.int64()), "price": [None], "_as_of": [MIDNIGHT], "_offset": [0]}
    )

    with pytest.raises(ValueError, match="null"):
        open_table().append([nobody])
