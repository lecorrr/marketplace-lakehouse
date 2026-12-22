"""What happens on a day in the marketplace, for whoever has to write it down."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa

from marketplace_lakehouse.shop.price_lists import SentFile


@dataclass(frozen=True)
class Change:
    """Updates to rows of one table. Every row carries its id and the columns that change."""

    table: str
    rows: pa.Table


@dataclass(frozen=True)
class Truth:
    """What the shop really did on a day, counted from the simulator's own arrays."""

    day: date
    orders_placed: int
    orders_cancelled: int
    items_sold: int
    turnover: Decimal
    refunds: Decimal
    # At the end of the day:
    offers: int
    offers_on_sale: int
    price_total: Decimal
    # Every state an offer has been in since the shop opened, purged offers included.
    offer_versions: int

    def numbers(self) -> dict[str, object]:
        """The day's own, without the count that is about all days so far."""
        numbers = asdict(self)
        del numbers["day"], numbers["offer_versions"]
        return numbers


@dataclass(frozen=True)
class Outside:
    """What does not come from the shop's own database."""

    # In the order they are sent, some of them twice.
    clicks: pa.Table
    broken_clicks: list[bytes]
    new_parcels: pa.Table
    changed_parcels: pa.Table
    price_lists: list[SentFile]


@dataclass(frozen=True)
class Day:
    day: date
    ends_at: datetime
    # New rows by table, parents before children; then updates, in the order each row had them.
    added: dict[str, pa.Table]
    changes: list[Change]
    purged_offers: pa.Table
    truth: Truth
    outside: Outside | None
