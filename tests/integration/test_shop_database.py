from __future__ import annotations

from collections.abc import Iterator

import psycopg
import pytest

from marketplace_lakehouse.config import Role
from marketplace_lakehouse.contracts import PUBLICATION
from marketplace_lakehouse.lab import Lab

pytestmark = pytest.mark.integration

A_SHOP = """
INSERT INTO sellers (id, name, city, status, joined_on)
    VALUES (1, 'Зоряна Крамниця', 'Дніпро', 'active', '2026-03-01');
INSERT INTO categories (id, name) VALUES (1, 'Аудіо');
INSERT INTO commission_rates (category_id, percent, valid_from) VALUES (1, 12, '2026-01-01');
INSERT INTO products (id, category_id, name, brand) VALUES (1, 1, 'Навушники', 'Lumeqo');
INSERT INTO customers (id, full_name, phone, city) VALUES (1, 'Коваль Олена', '+380001', 'Луцьк');
INSERT INTO offers (id, product_id, seller_id, price, stock, status)
    VALUES (1, 1, 1, 9, 5, 'active');
INSERT INTO orders (id, customer_id, status, payment_method, delivery_method, city, placed_at)
    VALUES (1, 1, 'placed', 'card', 'locker', 'Луцьк', now());
INSERT INTO order_items (id, order_id, offer_id, product_id, seller_id, quantity, unit_price)
    VALUES (1, 1, 1, 1, 1, 1, 9);
INSERT INTO shipments (order_id, seller_id, carrier, tracking_number, status)
    VALUES (1, 1, 'Сокіл', '20450000000001', 'in_transit');
INSERT INTO returns (order_item_id, quantity, refund_amount, reason) VALUES (1, 1, 9, 'defect');
INSERT INTO carrier.parcels (id, tracking_number, status, weight_g, cost, recipient_name,
    recipient_phone, accepted_at, updated_at)
    VALUES (1, '20450000000001', 'accepted', 500, 55, 'Коваль Олена', '+380001', now(), now());
"""


@pytest.fixture
def shop(lab: Lab) -> Iterator[psycopg.Connection]:
    """A shop with one row in every table; whatever the test does to it is undone."""
    with psycopg.connect(lab.settings.shop_conninfo("shop_app")) as connection:
        connection.execute(A_SHOP)
        yield connection
        connection.rollback()


@pytest.mark.parametrize(
    ("statement", "constraint"),
    [
        ("UPDATE sellers SET status = 'gone'", "sellers_status_is_known"),
        (
            "INSERT INTO categories (id, name) VALUES (2, 'Аудіо')",
            "categories_have_different_names",
        ),
        ("UPDATE commission_rates SET percent = 101", "commission_rates_percent_is_a_share"),
        (
            "INSERT INTO commission_rates (category_id, percent, valid_from) "
            "VALUES (1, 5, '2026-01-01')",
            "commission_rates_one_per_category_and_day",
        ),
        (
            "INSERT INTO customers (id, full_name, phone, city) "
            "VALUES (2, 'Ткач Юлія', '+380001', 'Київ')",
            "customers_one_per_phone",
        ),
        ("UPDATE offers SET price = 0", "offers_price_is_positive"),
        ("UPDATE offers SET stock = -1", "offers_stock_is_not_negative"),
        ("UPDATE offers SET status = 'sold'", "offers_status_is_known"),
        (
            "INSERT INTO offers (id, product_id, seller_id, price, stock, status) "
            "VALUES (2, 1, 1, 8, 1, 'active')",
            "offers_one_per_product_and_seller",
        ),
        ("UPDATE orders SET status = 'lost'", "orders_status_is_known"),
        ("UPDATE orders SET payment_method = 'barter'", "orders_payment_method_is_known"),
        ("UPDATE orders SET delivery_method = 'owl'", "orders_delivery_method_is_known"),
        ("UPDATE orders SET delivered_at = now()", "orders_delivered_have_a_time"),
        ("UPDATE orders SET status = 'cancelled'", "orders_cancelled_have_a_time"),
        (
            "UPDATE orders SET status = 'delivered', delivered_at = now()",
            "orders_delivered_are_paid",
        ),
        ("UPDATE order_items SET quantity = 0", "order_items_quantity_is_positive"),
        ("UPDATE order_items SET unit_price = 0", "order_items_unit_price_is_positive"),
        (
            "INSERT INTO order_items (id, order_id, offer_id, product_id, seller_id, quantity, "
            "unit_price) VALUES (2, 1, 1, 1, 1, 1, 9)",
            "order_items_one_per_order_and_offer",
        ),
        ("UPDATE shipments SET status = 'lost'", "shipments_status_is_known"),
        (
            "INSERT INTO shipments (order_id, seller_id, carrier, tracking_number, status) "
            "VALUES (1, 1, 'Лелека', '20450000000002', 'in_transit')",
            "shipments_one_per_order_and_seller",
        ),
        ("UPDATE returns SET quantity = 0", "returns_quantity_is_positive"),
        ("UPDATE returns SET refund_amount = 0", "returns_refund_is_positive"),
        ("UPDATE returns SET reason = 'bored'", "returns_reason_is_known"),
        (
            "INSERT INTO returns (order_item_id, quantity, refund_amount, reason) "
            "VALUES (1, 1, 9, 'defect')",
            "returns_one_per_item",
        ),
        ("DELETE FROM products", "offers_product_id_fkey"),
        ("UPDATE carrier.parcels SET status = 'lost'", "parcels_status_is_known"),
        ("UPDATE carrier.parcels SET weight_g = 0", "parcels_weight_is_positive"),
        ("UPDATE carrier.parcels SET cost = 0", "parcels_cost_is_positive"),
        ("UPDATE carrier.parcels SET delivered_at = now()", "parcels_delivered_have_a_time"),
        (
            "INSERT INTO carrier.parcels SELECT 2, tracking_number, status, weight_g, cost, "
            "recipient_name, recipient_phone, accepted_at, delivered_at, updated_at "
            "FROM carrier.parcels",
            "parcels_one_per_tracking_number",
        ),
    ],
)
def test_the_database_keeps_the_rule(
    shop: psycopg.Connection, statement: str, constraint: str
) -> None:
    with pytest.raises(psycopg.errors.IntegrityError) as caught:
        shop.execute(statement)

    assert caught.value.diag.constraint_name == constraint


def test_an_update_moves_updated_at(shop: psycopg.Connection) -> None:
    shop.execute(
        "INSERT INTO sellers (id, name, city, status, joined_on, updated_at) "
        "VALUES (2, 'Ясна Лавка', 'Львів', 'active', '2026-03-01', '2026-03-01')"
    )

    shop.execute("UPDATE sellers SET city = 'Київ' WHERE id = 2")

    row = shop.execute("SELECT updated_at = now() FROM sellers WHERE id = 2").fetchone()
    assert row == (True,)


def test_updated_at_never_goes_back(shop: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation, match="updated_at of sellers 1 would go"):
        shop.execute("UPDATE sellers SET updated_at = '2020-01-01'")


@pytest.mark.parametrize("role", ["lake_reader", "lake_cdc"])
def test_the_lake_cannot_read_personal_data(lab: Lab, role: Role) -> None:
    with psycopg.connect(lab.settings.shop_conninfo(role), autocommit=True) as connection:
        connection.execute("SELECT id, city FROM customers")
        for column in lab.contracts["customers"].not_shared:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(f"SELECT {column} FROM customers")  # noqa: S608


@pytest.mark.parametrize("role", ["lake_reader", "lake_cdc"])
def test_the_lake_cannot_write_to_the_shop(lab: Lab, role: Role) -> None:
    with psycopg.connect(lab.settings.shop_conninfo(role), autocommit=True) as connection:
        connection.execute("SET default_transaction_read_only = off")
        for contract in lab.contracts_of("shop"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(f"DELETE FROM {contract.table}")  # noqa: S608


@pytest.mark.parametrize("role", ["lake_reader", "lake_cdc"])
def test_the_lake_cannot_look_into_the_delivery_company(lab: Lab, role: Role) -> None:
    with (
        psycopg.connect(lab.settings.shop_conninfo(role)) as connection,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        connection.execute("SELECT tracking_number FROM carrier.parcels")


def test_the_delivery_company_cannot_look_into_the_shop(lab: Lab) -> None:
    with (
        psycopg.connect(lab.settings.shop_conninfo("carrier_api")) as connection,
        pytest.raises(psycopg.errors.InsufficientPrivilege),
    ):
        connection.execute("SELECT id FROM orders")


def test_only_shared_columns_are_published(lab: Lab) -> None:
    with psycopg.connect(lab.settings.shop_conninfo("postgres")) as connection:
        published: dict[str, list[str]] = dict(
            connection.execute(
                "SELECT tablename, attnames FROM pg_publication_tables WHERE pubname = %s",
                [PUBLICATION],
            ).fetchall()
        )

    captured = {
        contract.table: contract.column_names
        for contract in lab.contracts_of("shop")
        if contract.load == "changes"
    }
    assert published == captured


def test_preparing_twice_changes_nothing(lab: Lab) -> None:
    lab.prepare()
