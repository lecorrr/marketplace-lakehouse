"""Turning Debezium's messages into rows."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from marketplace_lakehouse.contracts import Column, TableContract
from marketplace_lakehouse.contracts.bronze import CHANGE_COLUMNS, with_origin
from marketplace_lakehouse.errors import ContractError, SourceError
from marketplace_lakehouse.sources.messages import Message

_OPERATIONS = {"r", "c", "u", "d", "t"}


@dataclass(frozen=True)
class _Change:
    operation: str
    lsn: int
    committed_us: int
    row: dict[str, Any]


def to_rows(messages: Sequence[Message], contract: TableContract) -> pa.Table:
    """The messages of one table's topic as bronze rows, in the same order."""
    changes = [_parse(message, contract) for message in messages]
    shared = [
        _column([change.row[column.name] for change in changes], column, contract.table)
        for column in contract.columns
    ]
    origin = {
        "_op": [change.operation for change in changes],
        "_lsn": [change.lsn for change in changes],
        "_committed_at": [change.committed_us for change in changes],
        "_offset": [message.offset for message in messages],
    }
    return with_origin(pa.table(shared, schema=contract.arrow_schema), CHANGE_COLUMNS, **origin)


def _parse(message: Message, contract: TableContract) -> _Change:
    where = f"{contract.table}, offset {message.offset}"
    try:
        event = json.loads(message.value)
        operation, source = event["op"], event["source"]
        lsn, committed_us = source["lsn"], source["ts_us"]
        if operation not in _OPERATIONS:
            raise SourceError(f"{where}: unknown operation {operation!r}")
        row = _row(operation, message.key, event, contract, where)
        if row[contract.key] is None and operation != "t":
            raise SourceError(f"{where}: {contract.key} is missing")
    except (ValueError, KeyError, TypeError) as error:
        raise SourceError(f"{where}: not a Debezium change: {error!r}") from error
    return _Change(operation, lsn, committed_us, row)


def _row(
    operation: str, key: bytes | None, event: dict[str, Any], contract: TableContract, where: str
) -> dict[str, Any]:
    """Of a deleted row only the key: PostgreSQL logs nothing else of it, and Debezium fills the
    rest of `before` with zeros and 1970, which would pass for real prices and dates. Of an
    emptied table nothing at all."""
    nothing = dict.fromkeys(contract.column_names)
    if operation == "t":
        return nothing
    if operation == "d":
        return nothing | {contract.key: json.loads(key or b"")[contract.key]}
    return _checked(event["after"], contract, where)


def _checked(after: dict[str, Any], contract: TableContract, where: str) -> dict[str, Any]:
    if after.keys() != contract.declared.keys():
        difference = ", ".join(sorted(after.keys() ^ contract.declared.keys()))
        raise ContractError(
            f"{where}: columns differ from the contract: {difference}. If the contract has "
            f"changed, run `mlh prepare`, then `mlh recapture --anew {contract.table}`"
        )
    return after


def _column(values: list[Any], column: Column, table: str) -> pa.Array:
    """JSON values with the contract's type. Decimals, dates and times arrive as text."""
    try:
        if pa.types.is_decimal(column.arrow) or pa.types.is_timestamp(column.arrow):
            return pa.array(values, pa.string()).cast(column.arrow)
        if pa.types.is_date(column.arrow):
            # A date comes with a time zone mark: 2026-09-23Z.
            return pc.utf8_rtrim(pa.array(values, pa.string()), "Z").cast(column.arrow)
        return pa.array(values, column.arrow)
    except (pa.ArrowInvalid, pa.ArrowTypeError) as error:
        raise ContractError(f"{table}.{column.name} is not {column.type}: {error}") from error
