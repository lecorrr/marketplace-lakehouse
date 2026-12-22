from __future__ import annotations

from datetime import UTC, datetime, timedelta

import psycopg
import pyarrow as pa
import pytest

from marketplace_lakehouse.checks.source import compare_with_shop
from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.errors import ConcurrentLoadError, SourceError
from marketplace_lakehouse.history.build import build_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.loads.batch import load_tables
from marketplace_lakehouse.loads.result import Loaded

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def a_category(lab: Lab) -> None:
    with psycopg.connect(lab.settings.shop_conninfo("shop_app")) as connection:
        connection.execute("INSERT INTO categories (id, name) VALUES (1, 'Аудіо')")


@pytest.fixture
def products(lab: Lab, app: psycopg.Connection) -> TableContract:
    app.execute("DELETE FROM products")
    return lab.contracts["products"]


def add(connection: psycopg.Connection, name: str) -> None:
    connection.execute(
        "INSERT INTO products (category_id, name, brand) VALUES (1, %s, 'Lumeqo')", [name]
    )


def load(
    lab: Lab, contract: TableContract, namespace: str, as_of: datetime | None = None
) -> Loaded:
    (result,) = load_tables(lab.shop, lab.catalog, [contract], as_of=as_of, namespace=namespace)
    return result


def names(lab: Lab, contract: TableContract, namespace: str) -> list[str]:
    found: list[str] = (
        open_bronze(lab.catalog, contract, namespace).read("name")["name"].to_pylist()
    )
    return sorted(found)


def test_only_what_changed_is_read_again(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    add(app, "one")
    add(app, "two")
    first = load(lab, products, namespace)
    app.execute("UPDATE products SET brand = 'Astrelo' WHERE name = 'two'")
    add(app, "three")
    second = load(lab, products, namespace)
    third = load(lab, products, namespace)

    assert (first.mode, first.rows) == ("full", 2)
    assert (second.mode, second.rows) == ("incremental", 2)
    assert third.rows == 0
    history = f"history_{namespace}"
    build_history(lab.catalog, products, Clock(), bronze=namespace, history=history)
    (comparison,) = compare_with_shop(lab.shop, lab.catalog, [products], history)
    assert comparison.equal


def test_a_transaction_that_is_still_open_is_waited_for(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    add(app, "before")
    with psycopg.connect(lab.settings.shop_conninfo("shop_app")) as slow:
        add(slow, "slow")
        add(app, "during")
        # `during` is committed and visible, but `slow` will appear with an earlier time.
        load(lab, products, namespace)
        assert names(lab, products, namespace) == ["before", "during"]
        slow.commit()
    load(lab, products, namespace)

    # The first load took `during` with the whole table; the next one starts from before it.
    assert set(names(lab, products, namespace)) == {"before", "during", "slow"}


def test_going_by_the_clock_alone_would_lose_that_transaction(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    """Why safe_time() exists: the same story with the current time as the window's end."""

    def clock() -> datetime:
        row = app.execute("SELECT clock_timestamp()").fetchone()
        assert row is not None
        moment: datetime = row[0]
        return moment

    add(app, "before")
    with psycopg.connect(lab.settings.shop_conninfo("shop_app")) as slow:
        add(slow, "slow")
        load(lab, products, namespace, as_of=clock())
        slow.commit()
    load(lab, products, namespace, as_of=clock())

    assert names(lab, products, namespace) == ["before"]


def test_a_window_has_its_start_and_not_its_end(
    lab: Lab, app: psycopg.Connection, products: TableContract
) -> None:
    noon = datetime(2026, 9, 23, 12, tzinfo=UTC)
    for minutes in (-1, 0, 59, 60):
        app.execute(
            "INSERT INTO products (category_id, name, brand, updated_at) VALUES (1, %s, '', %s)",
            [f"{minutes}", noon + timedelta(minutes=minutes)],
        )

    with lab.shop.snapshot() as snapshot:
        parts = snapshot.read(products, since=noon, before=noon + timedelta(hours=1))
        found = pa.concat_tables(parts)["name"].to_pylist()

    assert sorted(found) == ["0", "59"]


def test_parts_add_up_to_the_table(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    app.execute(
        "INSERT INTO products (category_id, name, brand) "
        "SELECT 1, n::text, '' FROM generate_series(1, 400000) n"
    )
    with lab.shop.snapshot() as snapshot:
        parts = list(snapshot.read(products, rows_per_part=1))

    assert len(parts) > 1
    assert sum(part.num_rows for part in parts) == 400_000


def test_two_loads_at_once_do_not_double_rows(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    """The real catalog refuses the second commit, as the local one does in the unit tests."""
    add(app, "one")
    load(lab, products, namespace)
    row = open_bronze(lab.catalog, products, namespace).read().drop_columns("_loaded_at")
    first = open_bronze(lab.catalog, products, namespace)
    second = open_bronze(lab.catalog, products, namespace)

    first.append([row])
    with pytest.raises(ConcurrentLoadError):
        second.append([row])

    assert names(lab, products, namespace) == ["one", "one"]


def test_a_full_load_of_nothing_is_a_mistake(lab: Lab, namespace: str) -> None:
    with pytest.raises(SourceError, match="sellers: the shop returned no rows"):
        load(lab, lab.contracts["sellers"], namespace)


def test_the_simulated_clock_cannot_be_behind_the_shop(
    lab: Lab, app: psycopg.Connection, products: TableContract, namespace: str
) -> None:
    add(app, "one")

    with pytest.raises(SourceError, match="products has changed at"):
        load(lab, products, namespace, as_of=datetime(2026, 9, 24, tzinfo=UTC))
