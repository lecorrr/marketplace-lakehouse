"""Reading a seller's price list, whatever program it was saved from.

A CSV file can be in UTF-8 or in the old Windows encoding, with commas or with semicolons, and a
price can have a decimal comma and spaces between thousands. An Excel sheet can start with a title.
The line that names the columns says what is what.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from collections.abc import Iterator, Sequence
from datetime import date

# openpyxl reads XML with defusedxml when that is installed, and it is.
import openpyxl

_NAME = re.compile(r"price-lists/(?P<seller>\d+)/(?P<day>\d{4}-\d\d-\d\d)/[^/]+\.(csv|xlsx)", re.I)

# In the order of preference; the first is the contract's own.
_COLUMNS = {
    "product_id": ("product_id", "код товару", "код"),
    "price": ("price", "ціна", "ціна, грн"),
    "old_price": ("old_price", "стара ціна"),
    "stock": ("stock", "залишок", "кількість"),
}
_REQUIRED = {"product_id", "price", "stock"}
# How far down the line with the names can be.
_TITLE_LINES = 10
# A list of 100,000 products is a tenth of this. What is larger was not meant for us.
LARGEST_BYTES = 100_000_000
_SPACES = str.maketrans({" ": None, "\u00a0": None, "\u202f": None, ",": "."})

Cell = str | int | float | object | None


class UnreadableFileError(Exception):
    """The file as a whole cannot be used. Says why."""


def file_name(seller: int, day: date, name: str) -> str:
    """The place agreed with the sellers for a list."""
    return f"price-lists/{seller}/{day}/{name}"


def whose(name: str) -> dict[str, object]:
    """The seller and the day a list is for, which only its place says."""
    parts = _NAME.fullmatch(name)
    if parts is None:
        raise UnreadableFileError("the name is not price-lists/<seller>/<day>/<name>.csv|xlsx")
    return {"seller_id": parts["seller"], "list_date": parts["day"]}


def read_lines(name: str, content: bytes) -> list[tuple[int, dict[str, object]]]:
    """The products in the file with the number of the line each is on, counted from 1."""
    rows = _excel(content) if name.lower().endswith(".xlsx") else _csv(content)
    places: dict[str, int] | None = None
    lines = []
    for number, cells in rows:
        if places is None:
            places = _places(cells)
            if places is None and number >= _TITLE_LINES:
                break
        elif any(cell not in (None, "") for cell in cells):
            lines.append((number, {column: _cell(cells, at) for column, at in places.items()}))
    if places is None:
        raise UnreadableFileError("no line names the columns product_id, price and stock")
    if not lines:
        raise UnreadableFileError("no products in it")
    return lines


def _csv(content: bytes) -> Iterator[tuple[int, Sequence[Cell]]]:
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = content.decode("cp1251", "replace")
    first_lines = text[:1000]
    delimiter = ";" if first_lines.count(";") > first_lines.count(",") else ","
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)
    try:
        for cells in reader:
            yield reader.line_num, cells
    except csv.Error as error:
        raise UnreadableFileError(f"line {reader.line_num}: {error}") from error


def _excel(content: bytes) -> Iterator[tuple[int, Sequence[Cell]]]:
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            unpacked = sum(part.file_size for part in archive.infolist())
        if unpacked > LARGEST_BYTES:
            raise UnreadableFileError(f"{unpacked:,} bytes when unpacked are too many")
        book = openpyxl.load_workbook(io.BytesIO(content), read_only=True, data_only=True)
        try:
            yield from enumerate(book.worksheets[0].iter_rows(values_only=True), start=1)
        finally:
            book.close()
    except UnreadableFileError:
        raise
    except Exception as error:  # whatever a damaged file leads openpyxl to
        raise UnreadableFileError(f"not an Excel file ({error})") from error


def _places(cells: Sequence[Cell]) -> dict[str, int] | None:
    """Which cell has which column, if this is the line that names them."""
    titles = [str(cell or "").strip().lower() for cell in cells]
    places = {
        column: titles.index(name)
        for column, names in _COLUMNS.items()
        for name in reversed(names)
        if name in titles
    }
    return places if places.keys() >= _REQUIRED else None


def _cell(cells: Sequence[Cell], at: int) -> object:
    """A number as text the way the contract writes it; an empty cell is nothing."""
    value = cells[at] if at < len(cells) else None
    if isinstance(value, str):
        return value.strip().translate(_SPACES) or None
    return value
