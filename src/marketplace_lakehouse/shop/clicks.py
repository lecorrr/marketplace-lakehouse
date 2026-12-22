"""What visitors do on the site and in the app, and when it is heard of.

Every order of the day has a visit that led to it; most visits lead to none. A browser reports what
its visitor does within seconds. A phone without a signal keeps it and reports it hours or days
later. Whatever is in between promises to deliver at least once, so some events come twice.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field, fields
from datetime import date

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from marketplace_lakehouse.shop import catalogue as names
from marketplace_lakehouse.shop.columns import (
    HOUR,
    MINUTE,
    Flags,
    Ints,
    choices,
    day_of,
    integers,
    moments,
    shopping_times,
)

SEARCH, VIEW, CART, PURCHASE = range(4)
KINDS = ("search", "view_product", "add_to_cart", "purchase")
DEVICES = ("desktop", "mobile_web", "android", "ios")
_APPS = 2  # the devices from here on are the app
_SECOND = MINUTE // 60

VISITS_PER_ORDER = 25
# The share of app visits without a signal, and of events that are delivered twice.
OFFLINE = 0.06
SENT_TWICE = 0.01
# For so many events there is one message that is none.
EVENTS_PER_BROKEN = 2_000
BROKEN = (
    # The connection broke off.
    b'{"event_id": "7d1f0a5be2c94c3f8a6b1e0d9c8b7a65", "type": "view_prod',
    # A health check that went to the wrong address.
    b'{"type": "ping"}',
    # An old version of the app.
    b'{"event_id": "0c9b8a7f6e5d4c3b2a19080706050403", "type": "view_product", '
    b'"visitor_id": "9f3c", "device": "ios", "happened_at": "2026-09-23T10:00:00Z", '
    b'"received_at": "2026-09-23T10:00:01Z", "product_id": "N/A"}',
    b"<html><body>502 Bad Gateway</body></html>",
    b"",
)


@dataclass
class Clicks:
    """Events as columns. 0 stands for what an event does not have."""

    id_high: Ints
    id_low: Ints
    kind: Ints
    visitor: Ints
    device: Ints
    happened_at: Ints
    received_at: Ints
    search: Ints
    product: Ints
    offer: Ints
    order: Ints
    sent_at: Ints
    copy: Flags

    def __len__(self) -> int:
        return len(self.kind)

    def where(self, chosen: Flags | Ints) -> Clicks:
        return Clicks(*(getattr(self, column.name)[chosen] for column in fields(self)))


def _joined(parts: Sequence[Clicks]) -> Clicks:
    names = [column.name for column in fields(Clicks)]
    return Clicks(*(np.concatenate([getattr(part, name) for part in parts]) for name in names))


@dataclass(frozen=True)
class ClickNumbers:
    """A day's events as far as they have arrived, each counted once."""

    visitors: int
    searches: int
    product_views: int
    added_to_cart: int
    purchases: int


@dataclass
class Storefront:
    customers: int
    orders_per_day: int
    broken: int = field(default=0, init=False)
    # What has happened and is sent on a later day.
    _waiting: list[Clicks] = field(default_factory=list, init=False)
    _visitors: dict[int, Ints] = field(default_factory=dict, init=False)
    _kinds: dict[int, Ints] = field(default_factory=dict, init=False)

    def next_day(
        self,
        rng: np.random.Generator,
        start: int,
        end: int,
        *,
        orders: pa.Table,
        items: pa.Table,
        on_sale: pa.Table,
    ) -> tuple[pa.Table, list[bytes]]:
        """The day's events in the order they are sent, and messages that are none.

        `on_sale` has the offers there are to look at, and how much each of them draws.
        """
        looking = int(rng.poisson(self.orders_per_day * (VISITS_PER_ORDER - 1)))
        visits = _Visits(rng, start, end, orders, looking, visitors=self.customers * 3)
        happened = _joined([*visits.looking_around(on_sale), *visits.buying(items)])
        events = _joined([*self._waiting, happened, _copies(rng, happened)])
        today = events.sent_at < end
        self._waiting = [events.where(~today)]
        sent = events.where(today)
        sent = sent.where(np.argsort(sent.sent_at, kind="stable"))
        self._count(sent.where(~sent.copy))
        broken = rng.poisson(len(sent) / EVENTS_PER_BROKEN)
        self.broken += broken
        return _to_table(sent), [BROKEN[n % len(BROKEN)] for n in range(broken)]

    def by_day(self) -> dict[date, ClickNumbers]:
        """What has arrived by now, by the day it happened on."""
        return {
            date.fromordinal(day): ClickNumbers(
                visitors=len(self._visitors[day]),
                searches=int(kinds[SEARCH]),
                product_views=int(kinds[VIEW]),
                added_to_cart=int(kinds[CART]),
                purchases=int(kinds[PURCHASE]),
            )
            for day, kinds in sorted(self._kinds.items())
        }

    def _count(self, events: Clicks) -> None:
        days = day_of(events.happened_at)
        for day in np.unique(days).tolist():
            on_day = events.where(days == day)
            known = self._visitors.get(day, np.empty(0, np.int64))
            self._visitors[day] = np.union1d(known, on_day.visitor)
            self._kinds[day] = self._kinds.get(day, 0) + np.bincount(on_day.kind, minlength=4)


class _Visits:
    """The visits of one day: first one for each order, then those of people who only look."""

    def __init__(
        self,
        rng: np.random.Generator,
        start: int,
        end: int,
        orders: pa.Table,
        looking: int,
        visitors: int,
    ) -> None:
        self._rng = rng
        self._start = start
        self._order = orders["id"].to_numpy()
        self._placed_at = orders["placed_at"].cast(pa.int64()).to_numpy()
        buying = len(self._order)
        self._count = buying + looking
        # Customers are visitors who have bought before: they have the first numbers.
        self._visitor = np.concatenate(
            [orders["customer_id"].to_numpy(), rng.integers(1, visitors + 1, size=looking)]
        )
        self._came_at = np.concatenate(
            [
                self._placed_at - rng.integers(16 * MINUTE, 40 * MINUTE, size=buying),
                shopping_times(rng, looking, start, end),
            ]
        )
        self._device = rng.choice(len(DEVICES), size=self._count, p=[0.35, 0.30, 0.23, 0.12])
        self._offline = (self._device >= _APPS) & (rng.random(self._count) < OFFLINE)
        self._offline[:buying] = False
        self._back_at = self._came_at + rng.integers(HOUR, 60 * HOUR, size=self._count)

    def looking_around(self, on_sale: pa.Table) -> Iterator[Clicks]:
        rng = self._rng
        searching = np.flatnonzero(rng.random(self._count) < 0.6)
        words = rng.integers(1, len(names.SEARCHES) + 1, size=len(searching))
        yield self._events(SEARCH, searching, self._came_at[searching], search=words)

        # A few products each, some seconds apart.
        looks = np.minimum(rng.geometric(0.3, size=self._count), 15)
        visit = np.repeat(np.arange(self._count), looks)
        at = self._came_at[visit] + _running_total(rng.integers(5, 60, len(visit)), looks) * _SECOND
        weight = on_sale["weight"].to_numpy()
        seen = rng.choice(on_sale.num_rows, size=len(visit), p=weight / weight.sum())
        product = on_sale["product_id"].to_numpy()[seen]
        offer = on_sale["offer_id"].to_numpy()[seen]
        yield self._events(VIEW, visit, at, product=product, offer=offer)

        liked = np.flatnonzero(rng.random(len(visit)) < 0.05)
        yield self._events(
            CART,
            visit[liked],
            at[liked] + 3 * _SECOND,
            product=product[liked],
            offer=offer[liked],
        )

    def buying(self, items: pa.Table) -> Iterator[Clicks]:
        """What is bought is looked at and put in the cart in the last minutes before the order."""
        visit = np.searchsorted(self._order, items["order_id"].to_numpy())
        product, offer = items["product_id"].to_numpy(), items["offer_id"].to_numpy()
        at = self._placed_at[visit] - self._rng.integers(60, 240, size=len(visit)) * _SECOND
        yield self._events(VIEW, visit, at, product=product, offer=offer)
        yield self._events(CART, visit, at + 20 * _SECOND, product=product, offer=offer)
        orders = np.arange(len(self._order))
        yield self._events(PURCHASE, orders, self._placed_at, order=self._order)

    def _events(self, kind: int, visit: Ints, at: Ints, **about: Ints) -> Clicks:
        """One event for each entry of `visit`."""
        count = len(visit)
        nothing = np.zeros(count, np.int64)
        # Browsers count in milliseconds. A visit just after midnight began at midnight.
        happened = np.maximum(at, self._start) // 1000 * 1000
        soon = happened + self._rng.integers(50, 2_000, size=count) * 1000
        received = np.where(self._offline[visit], self._back_at[visit] // 1000 * 1000, soon)
        return Clicks(
            id_high=self._rng.integers(0, 2**63, size=count),
            id_low=self._rng.integers(0, 2**63, size=count),
            kind=np.full(count, kind),
            visitor=self._visitor[visit],
            device=self._device[visit],
            happened_at=happened,
            received_at=received,
            search=about.get("search", nothing),
            product=about.get("product", nothing),
            offer=about.get("offer", nothing),
            order=about.get("order", nothing),
            sent_at=received,
            copy=np.zeros(count, np.bool_),
        )


def _copies(rng: np.random.Generator, events: Clicks) -> Clicks:
    """Events that are delivered a second time, most of them within seconds."""
    copies = events.where(np.flatnonzero(rng.random(len(events)) < SENT_TWICE))
    count = len(copies)
    soon = rng.integers(1, 30, size=count) * _SECOND
    later = rng.integers(HOUR, 26 * HOUR, size=count)
    copies.sent_at = copies.sent_at + np.where(rng.random(count) < 0.9, soon, later)
    copies.copy = np.ones(count, np.bool_)
    return copies


def _running_total(values: Ints, lengths: Ints) -> Ints:
    """The running total within each group; the groups follow one another, `lengths` long."""
    total = np.cumsum(values)
    before = np.concatenate([[0], total])[np.cumsum(lengths) - lengths]
    running: Ints = total - np.repeat(before, lengths)
    return running


def _to_table(events: Clicks) -> pa.Table:
    # Spread over all 64-bit numbers, so that an id does not look like a customer's.
    visitor = events.visitor.astype(np.uint64) * np.uint64(0x9E3779B97F4A7C15)
    return pa.table(
        {
            "event_id": _hex(np.column_stack([events.id_high, events.id_low]), digits=32),
            "type": choices(KINDS, events.kind),
            "visitor_id": _hex(visitor, digits=16),
            "device": choices(DEVICES, events.device),
            "happened_at": moments(events.happened_at),
            "received_at": moments(events.received_at),
            "search": _present(choices(("", *names.SEARCHES), events.search), events.search),
            "product_id": _present(integers(events.product), events.product),
            "offer_id": _present(integers(events.offer), events.offer),
            "order_id": _present(integers(events.order), events.order),
            # A network that is reserved for examples.
            "ip": pa.array([f"203.0.113.{n % 256}" for n in events.visitor.tolist()], pa.string()),
            "user_agent": choices(names.USER_AGENTS, events.device),
        }
    )


def _present(values: pa.Array, number: Ints) -> pa.Array:
    return pc.if_else(pa.array(number > 0), values, None)


def _hex(values: Ints | np.ndarray, digits: int) -> pa.Array:
    text = values.astype(">u8").tobytes().hex()
    return pa.array([text[at : at + digits] for at in range(0, len(text), digits)], pa.string())
