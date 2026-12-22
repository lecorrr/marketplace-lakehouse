from __future__ import annotations

import io
from datetime import date

import openpyxl
import pytest

from marketplace_lakehouse.sources import price_files
from marketplace_lakehouse.sources.price_files import (
    UnreadableFileError,
    file_name,
    read_lines,
    whose,
)

LINE = {"product_id": "5", "price": "1999.50", "old_price": None, "stock": "3"}


def sheet(*rows: list[object]) -> bytes:
    book = openpyxl.Workbook(write_only=True)
    first = book.create_sheet()
    for row in rows:
        first.append(row)
    content = io.BytesIO()
    book.save(content)
    return content.getvalue()


@pytest.mark.parametrize(
    "content",
    [
        pytest.param(b"product_id,price,old_price,stock\n5,1999.50,,3\n", id="plain"),
        pytest.param(b"stock,price,product_id\n3,1999.50,5\n", id="another order"),
        pytest.param("\ufeffproduct_id,price,stock\r\n5,1999.50,3\r\n".encode(), id="with a BOM"),
        pytest.param(
            "Код товару;Назва;Ціна;Стара ціна;Залишок\r\n5;Навушники;1 999,50;;3\r\n".encode(
                "cp1251"
            ),
            id="old Windows",
        ),
        pytest.param("Код;Ціна, грн;Кількість\n5;1\u00a0999,50;3\n".encode(), id="other names"),
        pytest.param(b"PRODUCT_ID , Price,Stock\n 5 ,1999.50, 3\n", id="spaces and capitals"),
        pytest.param(
            "Прайс на 23.09\n\nproduct_id,price,stock\n5,1999.50,3\n".encode(), id="a title"
        ),
    ],
)
def test_every_kind_of_csv_says_the_same(content: bytes) -> None:
    ((_, line),) = read_lines("prices.csv", content)

    assert {**LINE, **line} == LINE


def test_a_sheet_has_numbers_and_the_line_they_are_on() -> None:
    content = sheet(
        ["Прайс"], [], ["Код товару", "Ціна", "Залишок"], [5, 1999.5, 3], [], [6, "?", 0]
    )

    assert read_lines("Prices.XLSX", content) == [
        (4, {"product_id": 5, "price": 1999.5, "stock": 3}),
        (6, {"product_id": 6, "price": "?", "stock": 0}),
    ]


def test_a_short_line_lacks_its_last_cells() -> None:
    lines = read_lines("a.csv", b"product_id,price,stock,old_price\n5,9.5\n")

    assert lines == [(2, {"product_id": "5", "price": "9.5", "stock": None, "old_price": None})]


@pytest.mark.parametrize(
    ("name", "content", "reason"),
    [
        ("a.csv", b"", "no line names the columns"),
        ("a.csv", b"5,1999.50,3\n", "no line names the columns"),
        ("a.csv", b"\n" * 10 + b"product_id,price,stock\n5,9,3\n", "no line names the columns"),
        ("a.csv", b"product_id,price\n5,9\n", "no line names the columns"),
        ("a.csv", b"product_id,price,stock\n\n,,\n", "no products in it"),
        ("a.csv", b"product_id,price,stock\n5,9," + b"3" * 200_000, "line 2: field larger than"),
        (
            "a.xlsx",
            b"product_id,price,stock\n5,9,3\n",
            r"not an Excel file \(File is not a zip file\)",
        ),
        ("a.xlsx", sheet(["product_id", "price", "stock"], [5, 9, 3])[:2_000], "not an Excel file"),
        ("a.xlsx", sheet(), "no line names the columns"),
    ],
)
def test_a_file_nobody_can_read_says_why(name: str, content: bytes, reason: str) -> None:
    with pytest.raises(UnreadableFileError, match=reason):
        read_lines(name, content)


def test_a_sheet_that_unpacks_to_too_much_is_not_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    good = sheet(["product_id", "price", "stock"], [5, 9, 3])
    monkeypatch.setattr(price_files, "LARGEST_BYTES", len(good))

    with pytest.raises(UnreadableFileError, match="when unpacked are too many"):
        read_lines("a.xlsx", good)


def test_the_place_of_a_file_says_whose_it_is() -> None:
    name = file_name(17, date(2026, 9, 23), "Мій прайс (2).xlsx")

    assert whose(name) == {"seller_id": "17", "list_date": "2026-09-23"}


@pytest.mark.parametrize(
    "name",
    [
        "prices.csv",
        "price-lists/17/prices.csv",
        "price-lists/17/2026-09-23/old/prices.csv",
        "price-lists/x/2026-09-23/prices.csv",
        "price-lists/17/2026-09-23/prices.pdf",
    ],
)
def test_a_file_in_the_wrong_place_is_nobodys(name: str) -> None:
    with pytest.raises(UnreadableFileError, match="the name is not price-lists/"):
        whose(name)
