"""Has the shop changed its tables since the contracts were agreed?"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field

import psycopg

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import TableContract

_COLUMNS = """
SELECT attname, format_type(atttypid, atttypmod), NOT attnotnull
FROM pg_attribute
WHERE attrelid = to_regclass(%s) AND attnum > 0 AND NOT attisdropped
"""


@dataclass
class ContractReport:
    # The table cannot be loaded as agreed.
    broken: list[str] = field(default_factory=list)
    # The shop has columns nobody has decided about. They are not loaded: they may be personal.
    undecided: list[str] = field(default_factory=list)


def check_contracts(settings: Settings, contracts: Iterable[TableContract]) -> ContractReport:
    report = ContractReport()
    with psycopg.connect(settings.shop_conninfo("lake_reader"), autocommit=True) as connection:
        for contract in contracts:
            found = {
                name: (type_, nullable)
                for name, type_, nullable in connection.execute(_COLUMNS, [contract.table])
            }
            compare_columns(contract, found, report)
    return report


def compare_columns(
    contract: TableContract, found: dict[str, tuple[str, bool]], report: ContractReport
) -> None:
    """Adds to the report what differs. `found` has every column's type and if it can be null."""
    table = contract.table
    if not found:
        report.broken.append(f"{table}: the shop has no such table")
        return
    for column in contract.columns:
        if column.name not in found:
            report.broken.append(f"{table}.{column.name}: gone from the shop")
            continue
        type_, nullable = found[column.name]
        if type_ != column.postgres:
            report.broken.append(
                f"{table}.{column.name}: {type_} in the shop, not {column.postgres}"
            )
        if nullable and not column.nullable:
            report.broken.append(f"{table}.{column.name}: can be null in the shop now")
    decided = contract.declared.keys() | contract.not_shared.keys()
    report.undecided.extend(f"{table}.{name}" for name in found if name not in decided)
