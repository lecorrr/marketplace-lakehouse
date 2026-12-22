"""The price lists some sellers send every evening, each from a program of its own.

A list has everything the seller offers. Sellers write what they like into it, send a wrong list
and then the right one, or lose the connection half-way and send the file again the next day.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import date
from decimal import Decimal

import numpy as np
import openpyxl

from marketplace_lakehouse.shop import catalogue as names
from marketplace_lakehouse.shop.columns import NEVER, Ints, hryvnias
from marketplace_lakehouse.shop.state import Offers

PLAIN, OLD_WINDOWS, EXCEL = "plain", "old windows", "excel"
# Three sellers in eight send files. The others work on the site.
_PROGRAMS = {1: PLAIN, 2: OLD_WINDOWS, 3: EXCEL}
# The share of lines that cannot be used, and of products that are listed twice.
UNUSABLE = 0.01
LISTED_TWICE = 0.003
_NO_PRICES = ("договірна", "уточнюйте", "", "0")

# On these days the first seller with an Excel sheet and the first with a plain file go wrong. The
# right file comes a day later.
CUT_SHORT_ON_DAY = 3
WRONG_LIST_ON_DAY = 5

Line = tuple[int, str, object, object, int]


@dataclass(frozen=True)
class SentFile:
    seller: int
    list_date: date
    name: str
    content: bytes


@dataclass(frozen=True)
class ListNumbers:
    """The products and prices in the lists for one day, by each seller's last readable list."""

    products_listed: int
    prices_listed: Decimal


@dataclass(frozen=True)
class _List:
    file: SentFile
    products: int
    prices: int
    unusable: int


@dataclass
class PriceLists:
    category: Ints  # of each product
    rejected: int = field(default=0, init=False)
    _counting: dict[tuple[date, int], _List] = field(default_factory=dict, init=False)
    _again_tomorrow: list[_List] = field(default_factory=list, init=False)

    def next_day(
        self, rng: np.random.Generator, day: date, day_number: int, offers: Offers
    ) -> list[SentFile]:
        """The files of the evening, in the order they are sent."""
        lists, self._again_tomorrow = self._again_tomorrow, []
        lost: list[SentFile] = []
        for seller in np.unique(offers.seller[offers.alive]).tolist():
            if (program := _PROGRAMS.get(seller % 8)) is None:
                continue
            theirs = offers.where(offers.alive & (offers.seller == seller))
            if (program, day_number, seller) == (PLAIN, WRONG_LIST_ON_DAY, 1):
                dearer = replace(theirs, price=theirs.price * 11 // 10)
                lists.append(self._write(rng, program, day, "prices.csv", dearer))
                right = self._write(rng, program, day, "prices_2.csv", theirs)
                self._again_tomorrow.append(right)
                continue
            name = "prices.xlsx" if program == EXCEL else "prices.csv"
            evening = self._write(rng, program, day, name, theirs)
            if (program, day_number, seller) == (EXCEL, CUT_SHORT_ON_DAY, 3):
                half = evening.file.content[: len(evening.file.content) // 2]
                lost.append(replace(evening.file, content=half))
                self._again_tomorrow.append(evening)
            else:
                lists.append(evening)
        self._counting |= {(sent.file.list_date, sent.file.seller): sent for sent in lists}
        self.rejected += len(lost) + sum(sent.unusable for sent in lists)
        return [*(sent.file for sent in lists), *lost]

    def by_day(self) -> dict[date, ListNumbers]:
        numbers: dict[date, ListNumbers] = {}
        for (day, _), counting in sorted(self._counting.items()):
            so_far = numbers.get(day, ListNumbers(0, Decimal(0)))
            numbers[day] = ListNumbers(
                so_far.products_listed + counting.products,
                so_far.prices_listed + hryvnias(counting.prices),
            )
        return numbers

    def _write(
        self, rng: np.random.Generator, program: str, day: date, name: str, theirs: Offers
    ) -> _List:
        unusable = rng.random(len(theirs)) < UNUSABLE
        twice = ~unusable & (rng.random(len(theirs)) < LISTED_TWICE)
        lines: list[Line] = []
        for n, product in enumerate(theirs.product.tolist()):
            title = f"{names.NOUNS[self.category[product - 1]]} арт. {product}"
            price, stock = int(theirs.price[n]), int(theirs.stock[n])
            old_price = int(theirs.old_price[n])
            shown_before = None if old_price == NEVER else hryvnias(old_price)
            if twice[n]:
                # Left over from last week. The line further down is the right one.
                lines.append((product, title, hryvnias(price * 2), None, stock))
            asked = _NO_PRICES[product % len(_NO_PRICES)] if unusable[n] else hryvnias(price)
            lines.append((product, title, asked, shown_before, stock))
        return _List(
            file=SentFile(int(theirs.seller[0]), day, name, _FORMATS[program](day, lines)),
            products=int((~unusable).sum()),
            prices=int(theirs.price[~unusable].sum()),
            unusable=int(unusable.sum()),
        )


def _plain(_: date, lines: Sequence[Line]) -> bytes:
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow(["product_id", "name", "price", "old_price", "stock"])
    writer.writerows(lines)
    return text.getvalue().encode()


def _old_windows(_: date, lines: Sequence[Line]) -> bytes:
    text = io.StringIO()
    writer = csv.writer(text, delimiter=";", lineterminator="\r\n")
    writer.writerow(["Код товару", "Назва", "Ціна", "Стара ціна", "Залишок"])
    writer.writerows(
        (product, title, _with_comma(price), _with_comma(old_price), stock)
        for product, title, price, old_price, stock in lines
    )
    return text.getvalue().encode("cp1251")


def _with_comma(price: object) -> object:
    """1234567.80 as 1 234 567,80."""
    return price if price is None or isinstance(price, str) else f"{price:,.2f}".translate(_SWAP)


_SWAP = str.maketrans({",": " ", ".": ","})


def _excel(day: date, lines: Sequence[Line]) -> bytes:
    book = openpyxl.Workbook(write_only=True)
    sheet = book.create_sheet("Прайс")
    sheet.append([f"Прайс-лист на {day:%d.%m.%Y}"])
    sheet.append([])
    sheet.append(["Код товару", "Назва", "Ціна", "Стара ціна", "Залишок"])
    for product, title, price, old_price, stock in lines:
        sheet.append([product, title, _excel_number(price), _excel_number(old_price), stock])
    content = io.BytesIO()
    book.save(content)
    return _written_on(day, content)


def _written_on(day: date, sheet: io.BytesIO) -> bytes:
    """The same list has the same bytes whenever it is played: openpyxl puts the present time into
    the document's properties and beside every part of the archive."""
    evening = (day.year, day.month, day.day, 18, 0, 0)
    content = io.BytesIO()
    with zipfile.ZipFile(sheet) as now, zipfile.ZipFile(content, "w") as then:
        for part in now.namelist():
            data = now.read(part)
            if part == "docProps/core.xml":
                data = _MOMENT.sub(f"{day}T18:00:00Z".encode(), data)
            then.writestr(zipfile.ZipInfo(part, evening), data, zipfile.ZIP_DEFLATED)
    return content.getvalue()


_MOMENT = re.compile(rb"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")


def _excel_number(price: object) -> object:
    """A sheet knows only binary fractions."""
    return price if price is None or isinstance(price, str) else float(str(price))


_FORMATS = {PLAIN: _plain, OLD_WINDOWS: _old_windows, EXCEL: _excel}
