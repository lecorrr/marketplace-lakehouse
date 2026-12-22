"""What the simulator keeps between days, as columns of integers."""

from __future__ import annotations

from dataclasses import dataclass, fields

import numpy as np
import numpy.typing as npt
import pyarrow as pa

from marketplace_lakehouse.shop.columns import Flags, Ints

Floats = npt.NDArray[np.float64]


@dataclass
class Offers:
    """The offers as columns. An offer's id is its position plus one."""

    product: Ints
    seller: Ints
    price: Ints
    old_price: Ints  # NEVER when the seller shows none
    stock: Ints
    status: Ints
    alive: Flags
    popularity: Floats

    def __len__(self) -> int:
        return len(self.product)

    def where(self, chosen: Flags | Ints) -> Offers:
        return Offers(*(getattr(self, column.name)[chosen] for column in fields(self)))


@dataclass
class Orders:
    """What will happen to each order, decided when it is placed. NEVER means it will not."""

    id: Ints
    prepaid: Flags
    placed_at: Ints
    confirmed_at: Ints
    shipped_at: Ints
    delivered_at: Ints
    cancelled_at: Ints


@dataclass
class Items:
    id: Ints
    order: Ints
    seller: Ints
    category: Ints
    quantity: Ints
    unit_price: Ints
    shipped_at: Ints
    delivered_at: Ints
    returned_at: Ints


@dataclass
class Parcels:
    id: Ints
    delivered_at: Ints


@dataclass
class Sales:
    """Today's sales by offer position: the order's number within the day, -1 if not sold."""

    basket: Ints
    quantity: Ints
    at: Ints


@dataclass
class SellerChanges:
    """What sellers do today by offer position, at most once per offer."""

    at: Ints
    price: Ints
    old_price: Ints
    restocked: Ints
    status: Ints


@dataclass
class Bought:
    orders: pa.Table
    items: pa.Table
    quantity: int
    turnover: int


def none() -> Ints:
    return np.empty(0, dtype=np.int64)


def join[T: (Offers, Orders, Items, Parcels)](first: T, second: T) -> T:
    return type(first)(
        **{
            column.name: np.concatenate([getattr(first, column.name), getattr(second, column.name)])
            for column in fields(first)
        }
    )


def pairs(product: Ints, seller: Ints) -> Ints:
    """One number per product and seller; the shop allows one offer for each."""
    return product * 1_000_000 + seller


def within(at: Ints, start: int, end: int) -> Ints:
    """Positions of the moments inside the half-open interval, in time order."""
    found = np.flatnonzero((at >= start) & (at < end))
    return found[np.argsort(at[found], kind="stable")]
