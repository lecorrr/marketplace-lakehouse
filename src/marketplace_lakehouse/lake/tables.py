"""Iceberg tables that know how far they have been loaded.

A load asks the table for its position, reads everything after it from the source, and appends it.
The position is not stored anywhere: it is the largest value of a column in the table's own rows,
read from the statistics Iceberg keeps for every file. Where no column can say it, a commit carries
it as a note. Rows and position cannot disagree, whatever moment a load dies at, and merging files
changes neither.

That holds only if nobody writes between the question and the answer. An Iceberg commit names the
snapshot it is based on, and the catalog refuses it when the table has moved on. By default
PyIceberg answers such a refusal by basing the same rows on the new snapshot and trying again,
which would load them twice. The tables here are created with that turned off.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Self

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.conversions import from_bytes
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import AlwaysTrue, BooleanExpression, GreaterThan
from pyiceberg.manifest import DataFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table, Transaction
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    IcebergType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from marketplace_lakehouse.errors import ConcurrentLoadError, LakeError

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

# Filled in by append: when the commit was made that the row came with. The commit has it as a note
# too, in microseconds.
STAMP = "_loaded_at"
STAMP_NOTE = "mlh.loaded-at"

_NO_NOTE: Mapping[str, str] = MappingProxyType({})
_RETRIES = "commit.retry.num-retries"
_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    _RETRIES: "0",
}
_TIME = pa.timestamp("us", tz="UTC")
_TYPES: dict[pa.DataType, IcebergType] = {
    pa.int64(): LongType(),
    pa.int32(): IntegerType(),
    pa.string(): StringType(),
    pa.bool_(): BooleanType(),
    pa.date32(): DateType(),
    _TIME: TimestamptzType(),
}


def moment(microseconds: int) -> datetime:
    """A position in a column of times."""
    return _EPOCH + timedelta(microseconds=microseconds)


def _iceberg_type(type_: pa.DataType) -> IcebergType:
    if pa.types.is_decimal(type_):
        return DecimalType(type_.precision, type_.scale)
    return _TYPES[type_]


@dataclass(frozen=True)
class Contents:
    files: int
    rows: int
    bytes: int


class LakeTable:
    def __init__(self, table: Table, schema: pa.Schema) -> None:
        self._table = table
        self._schema = schema
        self.name = ".".join(table.name())

    @classmethod
    def open(
        cls,
        catalog: Catalog,
        name: str,
        schema: pa.Schema,
        *,
        day_of: str,
        also_by: str | None = None,
    ) -> Self:
        """Opens the table. If there is none, creates it with a partition for each day of the
        time in `day_of`, and within it for each value of `also_by`."""
        if not catalog.table_exists(name):
            catalog.create_namespace_if_not_exists(name.rsplit(".", 1)[0])
            wanted = Schema(
                *(
                    NestedField(
                        n, field.name, _iceberg_type(field.type), required=not field.nullable
                    )
                    for n, field in enumerate(schema, start=1)
                )
            )
            partitions = [
                PartitionField(
                    wanted.find_field(day_of).field_id,
                    1000,
                    DayTransform(),
                    f"{day_of.strip('_')}_day",
                )
            ]
            if also_by is not None:
                partitions.append(
                    PartitionField(
                        wanted.find_field(also_by).field_id, 1001, IdentityTransform(), also_by
                    )
                )
            catalog.create_table_if_not_exists(
                name, wanted, partition_spec=PartitionSpec(*partitions), properties=_PROPERTIES
            )
        table = cls(catalog.load_table(name), schema)
        table._match_schema()
        return table

    @classmethod
    def existing(cls, catalog: Catalog, name: str) -> Self:
        """A table as it is, for reading."""
        table = catalog.load_table(name)
        return cls(table, table.schema().as_arrow())

    def _match_schema(self) -> None:
        """Adds columns the contract has gained. A column that changed type needs a person."""
        if self._table.properties.get(_RETRIES) != "0":
            raise LakeError(f"{self.name}: {_RETRIES} must be 0, or loads can double rows")
        known = {field.name: field.field_type for field in self._table.schema().fields}
        for field in self._schema:
            if field.name in known and known[field.name] != _iceberg_type(field.type):
                raise LakeError(
                    f"{self.name}.{field.name} is {known[field.name]} in the lake and "
                    f"{_iceberg_type(field.type)} in the contract"
                )
        gained = [field for field in self._schema if field.name not in known]
        if gained:
            with self._table.update_schema() as update:
                for field in gained:
                    update.add_column(field.name, _iceberg_type(field.type))

    def position(self, column: str) -> int | None:
        """The largest value of a number, day or time column. Days are counted from 1970, and times
        in microseconds from then."""
        return max((largest for _, _, largest in self._bounds(column)), default=None)

    def positions(self, column: str, per: str) -> dict[int, int]:
        """The largest value of `column` for each value of `per`, which the table is partitioned
        by. A file then holds one value of it, and compaction cannot mix them."""
        names = [field.name for field in self._table.spec().fields]
        positions: dict[int, int] = {}
        for file, _, largest in self._bounds(column):
            group = int(file.partition[names.index(per)])
            positions[group] = max(largest, positions.get(group, largest))
        return positions

    def _bounds(
        self, column: str, where: BooleanExpression | None = None
    ) -> Iterator[tuple[DataFile, int, int]]:
        """The smallest and the largest value in every file."""
        field = self._table.schema().find_field(column)
        type_ = field.field_type
        if not isinstance(type_, (LongType, DateType, TimestamptzType)):
            raise TypeError(f"{column} is {type_}, not a number, a day or a time")
        for task in self._table.scan(row_filter=where or AlwaysTrue()).plan_files():
            smallest = (task.file.lower_bounds or {}).get(field.field_id)
            largest = (task.file.upper_bounds or {}).get(field.field_id)
            if smallest is None or largest is None:
                raise LakeError(f"{self.name}: no statistics for {column} in {task.file.file_path}")
            yield task.file, int(from_bytes(type_, smallest)), int(from_bytes(type_, largest))

    def append(self, parts: Iterable[pa.Table], note: Mapping[str, str] = _NO_NOTE) -> int:
        """Appends all parts in one commit, or none of them. Returns the number of rows.

        If the table has a column for the stamp, all rows of the commit get the same moment, later
        than that of any commit before it. So who remembers the last moment it has seen can ask
        for what was added since.
        """
        rows = 0
        notes = dict(note)
        stamp = self._next_stamp() if STAMP in self._schema.names else None
        if stamp is not None:
            notes[STAMP_NOTE] = str(stamp.cast(pa.int64()).as_py())
        with self._commit() as transaction:
            for part in parts:
                if stamp is not None:
                    part = part.append_column(STAMP, pa.repeat(stamp, part.num_rows))  # noqa: PLW2901
                transaction.append(self._agreed(part), snapshot_properties=notes)
                rows += part.num_rows
        return rows

    def rewrite(
        self,
        where: BooleanExpression,
        instead: pa.Table,
        added: Iterable[pa.Table],
        note: Mapping[str, str] = _NO_NOTE,
    ) -> None:
        """In one commit: `instead` takes the place of the rows for which `where` holds, and the
        rows in `added` come on top."""
        with self._commit() as transaction:
            transaction.overwrite(self._agreed(instead), where, snapshot_properties=dict(note))
            for part in added:
                transaction.append(self._agreed(part), snapshot_properties=dict(note))

    def notes(self) -> Iterator[Mapping[str, str]]:
        """What each commit has noted, the last one first."""
        snapshot = self._table.current_snapshot()
        while snapshot is not None:
            yield {} if snapshot.summary is None else snapshot.summary.additional_properties
            before = snapshot.parent_snapshot_id
            snapshot = None if before is None else self._table.snapshot_by_id(before)

    def renew_notes(self, names: Iterable[str]) -> None:
        """Whoever merges files commits too, and knows nothing of our notes. This says the last ones
        of these names again, so that the commits that had them can be forgotten."""
        wanted = {
            name: next((notes[name] for notes in self.notes() if name in notes), None)
            for name in names
        }
        noted = {name: text for name, text in wanted.items() if text is not None}
        if noted.items() - next(self.notes(), {}).items():
            with self._commit() as transaction:
                transaction.append(self._schema.empty_table(), snapshot_properties=noted)

    def _agreed(self, part: pa.Table) -> pa.Table:
        return part.select(self._schema.names).cast(self._schema)

    def _next_stamp(self) -> pa.Scalar:
        now = pa.scalar(datetime.now(UTC), _TIME).cast(pa.int64()).as_py()
        last = self.position(STAMP)
        # The machine's clock can be set back. Then the commits are a microsecond apart.
        return pa.scalar(now if last is None else max(now, last + 1), pa.int64()).cast(_TIME)

    def stamps_after(self, stamp: int | None) -> dict[int, int]:
        """The commits since that one, as the stamp of each and how many rows it brought."""
        rows: Counter[int] = Counter()
        where = None if stamp is None else GreaterThan(term=STAMP, value=moment(stamp))
        for file, smallest, largest in self._bounds(STAMP, where):
            if smallest < largest:
                # The rows of several commits have been merged into this file.
                return self._stamps_in_the_rows(where)
            rows[largest] += file.record_count
        return dict(sorted(rows.items()))

    def _stamps_in_the_rows(self, where: BooleanExpression | None) -> dict[int, int]:
        found = self.read(STAMP, where=where)[STAMP].cast(pa.int64()).value_counts()
        return dict(sorted((each["values"], each["counts"]) for each in found.to_pylist()))

    @contextmanager
    def _commit(self) -> Iterator[Transaction]:
        try:
            with self._table.transaction() as transaction:
                yield transaction
        except CommitFailedException as error:
            raise ConcurrentLoadError(
                f"{self.name}: another load committed first, nothing was written. "
                "Run it again to continue from there"
            ) from error

    def read(self, *columns: str, where: BooleanExpression | None = None) -> pa.Table:
        schema = pa.schema([self._schema.field(name) for name in columns or self._schema.names])
        rows = self._table.scan(
            row_filter=where or AlwaysTrue(), selected_fields=tuple(schema.names)
        ).to_arrow()
        # PyIceberg gives strings another type when no file has a row for the answer.
        return rows.select(schema.names).cast(schema)

    def count(self, where: BooleanExpression) -> int:
        return self._table.scan(row_filter=where).count()

    def contents(self, where: BooleanExpression | None = None) -> Contents:
        """Of the files that would have to be opened to find these rows, or all of them. Known from
        the metadata."""
        files = [task.file for task in self._table.scan(where or AlwaysTrue()).plan_files()]
        return Contents(
            files=len(files),
            rows=sum(file.record_count for file in files),
            bytes=sum(file.file_size_in_bytes for file in files),
        )
