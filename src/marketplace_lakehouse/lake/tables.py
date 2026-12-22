"""Append-only Iceberg tables that know how far they have been loaded.

A load asks the table for its position, reads everything after it from the source, and appends it.
The position is not stored anywhere: it is the largest value of a column in the table's own rows,
read from the statistics Iceberg keeps for every file. Rows and position cannot disagree, whatever
moment a load dies at.

That holds only if nobody appends between the question and the answer. An Iceberg commit names the
snapshot it is based on, and the catalog refuses it when the table has moved on. By default
PyIceberg answers such a refusal by basing the same rows on the new snapshot and trying again,
which would load them twice. The tables here are created with that turned off.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Self

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.conversions import from_bytes
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import AlwaysTrue, BooleanExpression
from pyiceberg.manifest import DataFile
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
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

_RETRIES = "commit.retry.num-retries"
_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    _RETRIES: "0",
}
_TYPES: dict[pa.DataType, IcebergType] = {
    pa.int64(): LongType(),
    pa.int32(): IntegerType(),
    pa.string(): StringType(),
    pa.bool_(): BooleanType(),
    pa.date32(): DateType(),
    pa.timestamp("us", tz="UTC"): TimestamptzType(),
}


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
        """The largest value of a number or time column; times are microseconds since 1970."""
        return max((largest for _, largest in self._largest(column)), default=None)

    def positions(self, column: str, per: str) -> dict[int, int]:
        """The largest value of `column` for each value of `per`, which the table is partitioned
        by. A file then holds one value of it, and compaction cannot mix them."""
        names = [field.name for field in self._table.spec().fields]
        positions: dict[int, int] = {}
        for file, largest in self._largest(column):
            group = int(file.partition[names.index(per)])
            positions[group] = max(largest, positions.get(group, largest))
        return positions

    def _largest(self, column: str) -> Iterator[tuple[DataFile, int]]:
        field = self._table.schema().find_field(column)
        if not isinstance(field.field_type, (LongType, TimestamptzType)):
            raise TypeError(f"{column} is {field.field_type}, not a number or a time")
        for task in self._table.scan().plan_files():
            bound = (task.file.upper_bounds or {}).get(field.field_id)
            if bound is None:
                raise LakeError(f"{self.name}: no statistics for {column} in {task.file.file_path}")
            yield task.file, int(from_bytes(field.field_type, bound))

    def append(self, parts: Iterable[pa.Table]) -> int:
        """Appends all parts in one commit, or none of them. Returns the number of rows."""
        rows = 0
        try:
            with self._table.transaction() as transaction:
                for part in parts:
                    transaction.append(part.select(self._schema.names).cast(self._schema))
                    rows += part.num_rows
        except CommitFailedException as error:
            raise ConcurrentLoadError(
                f"{self.name}: another load committed first, nothing was written. "
                "Run it again to continue from there"
            ) from error
        return rows

    def read(self, *columns: str, where: BooleanExpression | None = None) -> pa.Table:
        return self._table.scan(
            row_filter=where or AlwaysTrue(), selected_fields=columns or ("*",)
        ).to_arrow()

    def count(self, where: BooleanExpression) -> int:
        return self._table.scan(row_filter=where).count()

    def contents(self) -> Contents:
        """From the metadata, without opening a data file."""
        files = [task.file for task in self._table.scan().plan_files()]
        return Contents(
            files=len(files),
            rows=sum(file.record_count for file in files),
            bytes=sum(file.file_size_in_bytes for file in files),
        )
