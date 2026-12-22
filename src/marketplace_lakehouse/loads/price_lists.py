"""Loading the files that sellers put into the inbox.

A file is known by its name, the time it was uploaded and the store's checksum of its content, and
all three are in every row that came from it. So what is left to load is what the inbox has and the
table has not. A file that cannot be read leaves one row that says so: otherwise every load would
try it again.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pyarrow as pa
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.contracts.bronze import FILE_COLUMNS, REJECTED, with_origin
from marketplace_lakehouse.lake.bronze import BRONZE, loaded_files, open_bronze
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.inbox import Inbox, InboxFile
from marketplace_lakehouse.sources.outside import from_records
from marketplace_lakehouse.sources.price_files import (
    LARGEST_BYTES,
    UnreadableFileError,
    read_lines,
    whose,
)

# Lists are small. Together they make files of a size that is worth opening.
_ROWS_PER_PART = 250_000

_LOG = logging.getLogger(__name__)


def load_price_lists(
    inbox: Inbox, catalog: Catalog, contract: TableContract, *, namespace: str = BRONZE
) -> Loaded:
    table = open_bronze(catalog, contract, namespace)
    loaded = loaded_files(table)
    rejected = 0

    def parts() -> Iterator[pa.Table]:
        nonlocal rejected
        waiting: list[pa.Table] = []
        for file in inbox.files():
            if (file.name, file.uploaded_at, file.etag) in loaded:
                continue
            rows = _read(inbox, file, contract)
            if rows is None:
                _LOG.warning("%s was replaced while loading; the next load reads it", file.name)
                continue
            rejected += rows.num_rows - rows[REJECTED.name].null_count
            waiting.append(rows)
            if sum(part.num_rows for part in waiting) >= _ROWS_PER_PART:
                yield pa.concat_tables(waiting)
                waiting = []
        if waiting:
            yield pa.concat_tables(waiting)

    rows = table.append(parts())
    return Loaded(contract.table, "files", rows, rejected)


def _read(inbox: Inbox, file: InboxFile, contract: TableContract) -> pa.Table | None:
    """A row per product line, or a single one that says why there are none. None if the file that
    was listed is not there any more."""
    known: dict[str, object] = {}
    reasons: list[str | None] | None = None
    try:
        known = whose(file.name)
        if file.bytes > LARGEST_BYTES:
            raise UnreadableFileError(f"{file.bytes:,} bytes are too many")
        content = inbox.read(file)
        if content is None:
            return None
        lines = read_lines(file.name, content)
    except UnreadableFileError as error:
        lines, reasons = [(0, {})], [f"unreadable file: {error}"]
    return with_origin(
        from_records([known | line for _, line in lines], contract, reasons),
        FILE_COLUMNS,
        _file=file.name,
        _etag=file.etag,
        _uploaded_at=file.uploaded_at,
        _line=[number for number, _ in lines],
    )
