"""Which of a seller's lists counts, and since when, against a plain reading of all of them."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
from hypothesis import given, settings
from hypothesis import strategies as st

from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.history.files import take_files
from marketplace_lakehouse.history.tables import history_schema

LISTS = load_contracts()["price_lists"]
NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)
DAY = date(2026, 9, 23)


class List(NamedTuple):
    seller: int
    name: str
    uploaded: int  # seconds after noon
    prices: list[tuple[int, int]]  # by line: product and price


# Every load brings some lists. A build follows it or not.
LOADS = st.lists(
    st.tuples(
        st.lists(
            st.builds(
                List,
                seller=st.integers(1, 2),
                name=st.sampled_from("abc"),
                uploaded=st.integers(0, 3),
                prices=st.lists(
                    st.tuples(st.integers(1, 3), st.integers(1, 9)), min_size=1, max_size=4
                ),
            ),
            # A store has one file of a name.
            unique_by=lambda file: (file.seller, file.name),
            max_size=4,
        ),
        st.booleans(),
    ),
    min_size=1,
    max_size=6,
)


def lines(files: list[List], load: int) -> list[dict[str, Any]]:
    nothing = dict.fromkeys(bronze_schema(LISTS).names)
    return [
        nothing
        | {
            "seller_id": file.seller,
            "list_date": DAY,
            "product_id": product,
            "price": price,
            "stock": 1,
            "_file": f"{file.seller}/{file.name}",
            "_uploaded_at": NOON + timedelta(seconds=file.uploaded),
            "_etag": "",
            "_line": n,
            "_loaded_at": NOON + timedelta(hours=load),
            "_load": load,
        }
        for file in files
        for n, (product, price) in enumerate(file.prices)
    ]


def take_in(history: pa.Table, rows: list[dict[str, Any]]) -> pa.Table:
    schema = pa.schema([*bronze_schema(LISTS), pa.field("_load", pa.int64())])
    counting = history.filter(pc.is_null(history["_known_to"]))
    replaced = history.filter(pc.is_valid(history["_known_to"]))
    taken = take_files(LISTS, pa.Table.from_pylist(rows, schema), counting)
    still = counting if taken.still_open is None else taken.still_open
    parts = [replaced, taken.ended, still, taken.opened]
    return pa.concat_tables(part.cast(history.schema) for part in parts)


def counting_at(history: pa.Table, load: int) -> dict[tuple[int, int], int]:
    moment = NOON + timedelta(hours=load)
    found = [
        row
        for row in history.to_pylist()
        if row["_known_from"] <= moment and (row["_known_to"] is None or row["_known_to"] > moment)
    ]
    prices = {(row["seller_id"], row["product_id"]): int(row["price"]) for row in found}
    assert len(prices) == len(found), "a product is listed twice"
    return prices


def expected_at(loads: list[list[List]], load: int) -> dict[tuple[int, int], int]:
    """Of all lists that were known, the one uploaded last. Of its lines about a product, the
    last."""
    prices: dict[tuple[int, int], int] = {}
    for seller in (1, 2):
        known = [
            ((file.uploaded, file.name, n), file.prices)
            for n, files in enumerate(loads[: load + 1])
            for file in files
            if file.seller == seller
        ]
        if known:
            _, last = max(known, key=lambda entry: entry[0])
            prices |= {(seller, product): price for product, price in last}
    return prices


@settings(max_examples=60, deadline=None)
@given(LOADS)
def test_the_last_list_counts_from_when_it_was_known(
    loads: list[tuple[list[List], bool]],
) -> None:
    history = nothing = history_schema(LISTS).empty_table()
    waiting: list[dict[str, Any]] = []
    everything: list[dict[str, Any]] = []
    for load, (files, then_build) in enumerate(loads):
        waiting += lines(files, load)
        everything += lines(files, load)
        if waiting and (then_build or load + 1 == len(loads)):
            history = take_in(history, waiting)
            waiting = []

    for load in range(len(loads)):
        expected = expected_at([files for files, _ in loads], load)
        assert counting_at(history, load) == expected
        if everything:
            assert counting_at(take_in(nothing, everything), load) == expected
