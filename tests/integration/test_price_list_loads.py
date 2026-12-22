"""Price lists from the inbox: a shelf in memory whose clock the test sets, and the real store."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from pyiceberg.expressions import IsNull

from marketplace_lakehouse.checks.outside import compare_files
from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.history.build import build_history
from marketplace_lakehouse.history.tables import open_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.loads.price_lists import load_price_lists
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.inbox import Inbox, InboxFile
from marketplace_lakehouse.sources.price_files import file_name

pytestmark = pytest.mark.integration

MIDNIGHT = datetime(2026, 9, 23, 21, tzinfo=UTC)
NAME = file_name(1, date(2026, 9, 23), "prices.csv")


class Shelf(Inbox):
    def __init__(self) -> None:
        self.contents: dict[str, tuple[InboxFile, bytes]] = {}

    def lay(self, name: str, content: bytes, second: int, size: int | None = None) -> None:
        etag = str(hash(content))
        at = MIDNIGHT + timedelta(seconds=second)
        self.contents[name] = (InboxFile(name, etag, at, size or len(content)), content)

    def files(self) -> list[InboxFile]:
        return [file for file, _ in self.contents.values()]

    def read(self, file: InboxFile) -> bytes | None:
        there, content = self.contents[file.name]
        return content if there == file else None


def prices(*lines: tuple[int, object]) -> bytes:
    text = "".join(f"{product},{price},5\n" for product, price in lines)
    return f"product_id,price,stock\n{text}".encode()


def load(lab: Lab, inbox: Inbox, namespace: str) -> Loaded:
    return load_price_lists(inbox, lab.catalog, lab.contracts["price_lists"], namespace=namespace)


def current_prices(lab: Lab, namespace: str) -> dict[int, Decimal]:
    contract, history = lab.contracts["price_lists"], f"history_{namespace}"
    build_history(lab.catalog, contract, Clock(), bronze=namespace, history=history)
    lines = open_history(lab.catalog, contract, history).read(where=IsNull(term="_known_to"))
    return {line["product_id"]: line["price"] for line in lines.to_pylist()}


def test_a_seller_can_go_back_to_the_first_list(lab: Lab, namespace: str) -> None:
    """The third file has the name and the checksum of the first. Only its time is new."""
    shelf = Shelf()
    for second, content in enumerate([prices((1, 10)), prices((1, 99)), prices((1, 10))]):
        shelf.lay(NAME, content, second)
        assert load(lab, shelf, namespace).rows == 1
        assert load(lab, shelf, namespace).rows == 0

    assert current_prices(lab, namespace) == {1: 10}


def test_a_file_nobody_can_read_is_looked_at_once(lab: Lab, namespace: str) -> None:
    shelf = Shelf()
    shelf.lay(NAME, b"\x00\x01", 0)
    shelf.lay("notes.txt", b"call back on Monday", 0)
    huge = file_name(3, date(2026, 9, 23), "everything.csv")
    shelf.lay(huge, prices((1, 10)), 0, size=10**9)
    shelf.lay(file_name(2, date(2026, 9, 23), "a.csv"), prices((1, 10), (2, "?")), 0)

    first, second = load(lab, shelf, namespace), load(lab, shelf, namespace)

    assert (first.rows, first.rejected, second.rows) == (5, 4, 0)
    rows = open_bronze(lab.catalog, lab.contracts["price_lists"], namespace).read()
    unreadable = [row for row in rows.to_pylist() if row["_line"] == 0]
    assert {
        row["_file"]: row["_rejected"].removeprefix("unreadable file: ") for row in unreadable
    } == {
        NAME: "no line names the columns product_id, price and stock",
        "notes.txt": "the name is not price-lists/<seller>/<day>/<name>.csv|xlsx",
        huge: "1,000,000,000 bytes are too many",
    }


def test_a_file_replaced_during_the_load_waits_for_the_next_one(
    lab: Lab, namespace: str, caplog: pytest.LogCaptureFixture
) -> None:
    shelf = Shelf()
    shelf.lay(NAME, prices((1, 10)), 0)
    listed = shelf.files()
    shelf.lay(NAME, prices((1, 20)), 1)
    shelf.files = lambda: listed  # type: ignore[method-assign]
    with caplog.at_level(logging.WARNING):
        assert load(lab, shelf, namespace).rows == 0
    del shelf.files
    assert load(lab, shelf, namespace).rows == 1

    assert caplog.messages == [f"{NAME} was replaced while loading; the next load reads it"]
    assert current_prices(lab, namespace) == {1: 20}


def test_the_real_inbox_gives_back_what_was_put_there(lab: Lab) -> None:
    lab.inbox.put(NAME, prices((1, 10)))
    (listed,) = [file for file in lab.inbox.files() if file.name == NAME]
    assert lab.inbox.read(listed) == prices((1, 10))

    lab.inbox.put(NAME, prices((1, 20)))

    assert lab.inbox.read(listed) is None
    list(lab.load_price_lists())
    assert compare_files(lab.inbox, lab.catalog, lab.contracts["price_lists"]).equal
    lab.inbox.put(file_name(2, date(2026, 9, 23), "Прайс №2.csv"), prices((1, 30)))
    assert compare_files(lab.inbox, lab.catalog, lab.contracts["price_lists"]).missing == 1
