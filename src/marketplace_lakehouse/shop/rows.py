"""The shop's tables as Arrow rows, with the exact column types of the database."""

from __future__ import annotations

from decimal import Decimal

import numpy as np
import pyarrow as pa

from marketplace_lakehouse.shop import catalogue as names
from marketplace_lakehouse.shop.columns import (
    HOUR,
    NEVER,
    Ints,
    choices,
    integers,
    moments,
    money,
)
from marketplace_lakehouse.shop.ledger import Rate

_UNSET = pa.timestamp("us", tz="UTC")


def sellers(rng: np.random.Generator, joined: Ints, suspended: Ints) -> pa.Table:
    ids = np.arange(1, len(joined) + 1)
    firsts, seconds = np.divmod(ids - 1, len(names.SELLER_SECOND))
    at = moments(joined + 10 * HOUR)
    return pa.table(
        {
            "id": integers(ids),
            "name": [
                f"{names.SELLER_FIRST[first % len(names.SELLER_FIRST)]} "
                f"{names.SELLER_SECOND[second]} {n}"
                for n, first, second in zip(ids, firsts, seconds, strict=True)
            ],
            "city": choices(names.CITIES, rng.integers(0, len(names.CITIES), size=len(ids))),
            "status": choices(names.SELLER_STATUSES, np.isin(ids, suspended).astype(np.int64)),
            "joined_on": at.cast(pa.date32()),
            "created_at": at,
            "updated_at": at,
        }
    )


def categories(created: Ints) -> pa.Table:
    at = moments(created)
    return pa.table(
        {
            "id": integers(np.arange(1, len(names.CATEGORIES) + 1)),
            "name": list(names.CATEGORIES),
            "created_at": at,
            "updated_at": at,
        }
    )


def commission_rate(id_: int, rate: Rate, entered_at: int) -> pa.Table:
    at = moments(np.array([entered_at]))
    return pa.table(
        {
            "id": pa.array([id_], pa.int64()),
            "category_id": pa.array([rate.category], pa.int64()),
            "percent": pa.array([Decimal(rate.hundredths).scaleb(-2)], pa.decimal128(5, 2)),
            "valid_from": pa.array([rate.valid_from], pa.date32()),
            "created_at": at,
            "updated_at": at,
        }
    )


def products(rng: np.random.Generator, category: Ints, created: Ints) -> pa.Table:
    count = len(category)
    brand = rng.integers(0, len(names.BRANDS), size=count)
    model = rng.integers(100, 10_000, size=count)
    at = moments(created)
    return pa.table(
        {
            "id": integers(np.arange(1, count + 1)),
            "category_id": integers(category + 1),
            "name": [
                f"{names.NOUNS[c]} {names.BRANDS[b]} {names.BRANDS[b][0]}{m}"
                for c, b, m in zip(category, brand, model, strict=True)
            ],
            "brand": choices(names.BRANDS, brand),
            "created_at": at,
            "updated_at": at,
        }
    )


def customers(rng: np.random.Generator, first_id: int, created: Ints) -> pa.Table:
    count = len(created)
    ids = np.arange(first_id, first_id + count)
    first = rng.integers(0, len(names.FIRST_NAMES), size=count)
    last = rng.integers(0, len(names.LAST_NAMES), size=count)
    at = moments(created)
    return pa.table(
        {
            "id": integers(ids),
            "full_name": pa.array(
                [
                    f"{names.LAST_NAMES[b]} {names.FIRST_NAMES[a]}"
                    for a, b in zip(first, last, strict=True)
                ],
                pa.string(),
            ),
            # No operator has the code 00, so none of these numbers can belong to anyone.
            "phone": pa.array([f"+38000{n:07d}" for n in ids], pa.string()),
            "city": _cities(rng, count),
            "created_at": at,
            "updated_at": at,
        }
    )


def offers(
    first_id: int,
    *,
    product: Ints,
    seller: Ints,
    price: Ints,
    stock: Ints,
    status: Ints,
    created: Ints,
) -> pa.Table:
    at = moments(created)
    return pa.table(
        {
            "id": integers(np.arange(first_id, first_id + len(product))),
            "product_id": integers(product),
            "seller_id": integers(seller),
            "price": money(price),
            "old_price": pa.nulls(len(product), pa.decimal128(12, 2)),
            "stock": integers(stock, bits=32),
            "status": choices(names.OFFER_STATUSES, status),
            "created_at": at,
            "updated_at": at,
        }
    )


def offer_changes(
    ids: Ints, *, price: Ints, old_price: Ints, stock: Ints, status: Ints, at: Ints
) -> pa.Table:
    return pa.table(
        {
            "id": integers(ids),
            "price": money(price),
            "old_price": money(old_price, missing=old_price == NEVER),
            "stock": integers(stock, bits=32),
            "status": choices(names.OFFER_STATUSES, status),
            "updated_at": moments(at),
        }
    )


def orders(
    rng: np.random.Generator, ids: Ints, *, customer: Ints, payment: Ints, placed: Ints
) -> pa.Table:
    count = len(ids)
    at = moments(placed)
    delivery = rng.choice(len(names.DELIVERY_METHODS), size=count, p=[0.5, 0.35, 0.15])
    return pa.table(
        {
            "id": integers(ids),
            "customer_id": integers(customer),
            "status": _same("placed", count),
            "payment_method": choices(names.PAYMENT_METHODS, payment),
            "delivery_method": choices(names.DELIVERY_METHODS, delivery),
            "city": _cities(rng, count),
            "placed_at": at,
            "paid_at": pa.nulls(count, _UNSET),
            "delivered_at": pa.nulls(count, _UNSET),
            "cancelled_at": pa.nulls(count, _UNSET),
            "created_at": at,
            "updated_at": at,
        }
    )


def order_items(
    ids: Ints,
    *,
    order: Ints,
    offer: Ints,
    product: Ints,
    seller: Ints,
    quantity: Ints,
    unit_price: Ints,
    placed: Ints,
) -> pa.Table:
    at = moments(placed)
    return pa.table(
        {
            "id": integers(ids),
            "order_id": integers(order),
            "offer_id": integers(offer),
            "product_id": integers(product),
            "seller_id": integers(seller),
            "quantity": integers(quantity, bits=32),
            "unit_price": money(unit_price),
            "created_at": at,
            "updated_at": at,
        }
    )


def shipments(
    rng: np.random.Generator, ids: Ints, *, order: Ints, seller: Ints, sent: Ints
) -> pa.Table:
    at = moments(sent)
    return pa.table(
        {
            "id": integers(ids),
            "order_id": integers(order),
            "seller_id": integers(seller),
            "carrier": choices(names.CARRIERS, rng.integers(0, len(names.CARRIERS), size=len(ids))),
            "tracking_number": pa.array([f"2045{n:010d}" for n in ids], pa.string()),
            "status": _same("in_transit", len(ids)),
            "created_at": at,
            "updated_at": at,
        }
    )


def returns(
    rng: np.random.Generator, ids: Ints, *, item: Ints, quantity: Ints, refund: Ints, at: Ints
) -> pa.Table:
    taken = moments(at)
    return pa.table(
        {
            "id": integers(ids),
            "order_item_id": integers(item),
            "quantity": integers(quantity, bits=32),
            "refund_amount": money(refund),
            "reason": choices(
                names.RETURN_REASONS, rng.integers(0, len(names.RETURN_REASONS), size=len(ids))
            ),
            "created_at": taken,
            "updated_at": taken,
        }
    )


def status_changes(ids: Ints, status: str, at: Ints, **set_moments: Ints) -> pa.Table:
    """Rows that move to `status` at `at`, with any other moments the move fills in."""
    return pa.table(
        {
            "id": integers(ids),
            "status": _same(status, len(ids)),
            **{name: moments(values) for name, values in set_moments.items()},
            "updated_at": moments(at),
        }
    )


def ids(values: Ints) -> pa.Table:
    return pa.table({"id": integers(values)})


def _same(text: str, count: int) -> pa.Array:
    return pa.array([text] * count, pa.string())


def _cities(rng: np.random.Generator, count: int) -> pa.Array:
    return choices(names.CITIES, rng.choice(len(names.CITIES), size=count, p=names.CITY_SHARES))
