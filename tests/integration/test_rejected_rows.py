"""What an operator sees of rows that do not fit their contract."""

from __future__ import annotations

from datetime import date

import pytest
from support.command import Run

from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.sources.price_files import file_name

pytestmark = pytest.mark.integration


def send(lab: Lab, name: str, *prices: object) -> str:
    """Puts a list of products 1, 2, 3 and so on into the inbox."""
    lines = "".join(f"{n},{price},5\n" for n, price in enumerate(prices, start=1))
    place = file_name(5, date(2026, 9, 23), name)
    lab.inbox.put(place, f"product_id,price,stock\n{lines}".encode())
    return place


def test_a_rejected_row_can_be_found_at_its_source(lab: Lab, mlh: Run) -> None:
    place = send(lab, "prices.csv", *range(10, 50), "договірна")
    code, output, _ = mlh("load", "sellers", "--live")
    assert (code, output.split()) == (0, ["price_lists", "files", "41", "rows", "1", "rejected"])

    code, output, _ = mlh("rejected", "price_lists")

    assert code == 0
    assert output == f"file {place}, line 42: price is not numeric(12,2): договірна\n"


def test_only_too_many_of_them_fail_the_check(lab: Lab, mlh: Run) -> None:
    code, output, _ = mlh("check", "rejected")
    assert code == 0
    assert "1 of 41 rows, 2.44% where 5% is allowed\n" in output

    send(lab, "worse.csv", *["?"] * 9)
    mlh("load", "sellers", "--live")
    code, output, _ = mlh("check", "rejected")

    assert code == 1
    assert "10 of 50 rows, 20.00% where 5% is allowed  TOO MANY\n" in output
    assert "10 price is not numeric(12,2)\n" in output
    assert mlh("rejected", "price_lists", "--limit", "3")[1].count("worse.csv") == 3
