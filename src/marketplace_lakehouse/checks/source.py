"""Every row and every column: the shop's table now against the lake's idea of it.

Meant for right after a load. While the shop is busy, whatever changed since that load differs.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from dataclasses import dataclass

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.checks.state import read_latest
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.lake.bronze import BRONZE
from marketplace_lakehouse.sources.postgres import ShopReader


@dataclass(frozen=True)
class Comparison:
    table: str
    at_source: int
    in_lake: int
    missing: int  # at the source only
    left_over: int  # in the lake only: deleted at the source, and the lake does not know; or twice
    different: int = 0  # in both, but not equal
    unit: str = "rows"

    @property
    def equal(self) -> bool:
        return not (self.missing or self.left_over or self.different)


def compare_with_shop(
    shop: ShopReader,
    catalog: Catalog,
    contracts: Iterable[TableContract],
    namespace: str = BRONZE,
) -> Iterator[Comparison]:
    with shop.snapshot() as snapshot:
        for contract in contracts:
            parts = list(snapshot.read(contract))
            in_shop = pa.concat_tables(parts) if parts else contract.arrow_schema.empty_table()
            yield compare(contract, in_shop, read_latest(catalog, contract, namespace))


def compare(contract: TableContract, at_source: pa.Table, in_lake: pa.Table) -> Comparison:
    key = contract.key
    source, lake = (
        ", ".join(f"{side}.{name}" for name in contract.column_names) for side in ("source", "lake")
    )
    # Column names come from the contract files, which allow only plain lower-case ones.
    query = f"""
        SELECT
            count(*) FILTER (lake.{key} IS NULL),
            count(*) FILTER (source.{key} IS NULL),
            count(*) FILTER (
                source.{key} = lake.{key} AND row({source}) IS DISTINCT FROM row({lake})
            )
        FROM source FULL JOIN lake ON source.{key} = lake.{key}
    """  # noqa: S608
    with duckdb.connect() as connection:
        connection.register("source", at_source)
        connection.register("lake", in_lake)
        row = connection.execute(query).fetchone()
    assert row is not None  # noqa: S101  # an aggregate always returns a row
    return Comparison(contract.table, at_source.num_rows, in_lake.num_rows, *row)
