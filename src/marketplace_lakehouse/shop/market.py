"""The marketplace's life, as a function of a profile, a seed and a start date.

Nothing here touches a database or a clock. The same inputs give the same shop row for row, so
what really happened on any day is known before the data is loaded anywhere, and every number the
lake reports can be checked against it.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields
from datetime import date, timedelta
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from marketplace_lakehouse.shop import catalogue as names
from marketplace_lakehouse.shop import rows
from marketplace_lakehouse.shop.clicks import Storefront
from marketplace_lakehouse.shop.columns import (
    DAY,
    HOUR,
    MINUTE,
    NEVER,
    Flags,
    Ints,
    hryvnias,
    micros,
    shopping_times,
    start_of_day,
)
from marketplace_lakehouse.shop.day import Change, Day, Outside, Truth
from marketplace_lakehouse.shop.ledger import Rate, earnings
from marketplace_lakehouse.shop.parcels import COMPANY, Carrier
from marketplace_lakehouse.shop.price_lists import PriceLists
from marketplace_lakehouse.shop.profiles import Profile
from marketplace_lakehouse.shop.state import (
    Bought,
    Floats,
    Items,
    Offers,
    Orders,
    Parcels,
    Sales,
    SellerChanges,
    join,
    none,
    pairs,
    within,
)

ACTIVE, PAUSED, REMOVED = range(3)
CASH_ON_DELIVERY = 1

# The share of offers this happens to on a day.
REPRICED = 0.06
PAUSED_OR_RESUMED = 0.002
TAKEN_DOWN = 0.001
# The share of orders cancelled, and of delivered items sent back.
CANCELLED = 0.08
RETURNED = 0.04
WEEKDAY_ORDERS = (1.05, 1.0, 1.0, 1.0, 1.1, 0.95, 0.9)


@dataclass
class Market:
    profile: Profile
    seed: int
    start: date
    # Without the clicks, parcels and price lists a day is played in half the time.
    with_outside: bool = True
    day_number: int = field(default=0, init=False)
    truths: list[Truth] = field(default_factory=list, init=False)

    def __post_init__(self) -> None:
        rng = self._rng(0, 1)
        size = self.profile
        self._opened_at = micros(start_of_day(self.start))
        self._categories = rng.choice(
            len(names.CATEGORIES), size=size.products, p=names.CATEGORY_SHARES
        ).astype(np.int64)
        typical = np.array(names.TYPICAL_PRICES)[self._categories]
        self._base_price = typical * rng.lognormal(0, 0.5, size.products)
        weights = 1 / np.arange(1, size.sellers + 1) ** 0.6
        self._seller_share = weights / weights.sum()
        self._suspended = np.flatnonzero(rng.random(size.sellers) < 0.03) + 1
        self._offers = self._new_offers(rng, size.offers, taken=none())
        self._orders = Orders(none(), np.empty(0, np.bool_), *(none() for _ in range(5)))
        self._items = Items(*(none() for _ in fields(Items)))
        self._parcels = Parcels(none(), none())
        self._customers = size.customers
        self._returns = 0
        self._rates = [
            Rate(n, _hundredths(percent), self.start - timedelta(days=200))
            for n, percent in enumerate(names.COMMISSION_PERCENTS, start=1)
        ]
        self._offer_versions = size.offers
        self.storefront = Storefront(size.customers, size.orders_per_day)
        self.carrier = Carrier()
        self.price_lists = PriceLists(self._categories)

    def _rng(self, *stream: int) -> np.random.Generator:
        return np.random.default_rng([self.seed, *stream])

    # -- the opening --------------------------------------------------------------------

    def opening(self) -> dict[str, pa.Table]:
        """The shop on the morning it opens: rows by table, parents before children."""
        if self.day_number:
            raise ValueError(f"the shop is already on day {self.day_number}")
        rng = self._rng(0, 2)
        size = self.profile
        entered_at = self._opened_at - 200 * DAY
        joined = np.sort(self._opened_at - rng.integers(30, 200, size=size.sellers) * DAY)
        carded = np.sort(self._opened_at - rng.integers(30 * DAY, 200 * DAY, size=size.products))
        return {
            "sellers": rows.sellers(rng, joined, self._suspended),
            "categories": rows.categories(np.full(len(names.CATEGORIES), entered_at)),
            "commission_rates": pa.concat_tables(
                rows.commission_rate(n, rate, entered_at)
                for n, rate in enumerate(self._rates, start=1)
            ),
            "products": rows.products(rng, self._categories, carded),
            "customers": rows.customers(rng, 1, self._in_the_month_before(rng, size.customers)),
            "offers": self._offer_rows(0, self._in_the_month_before(rng, size.offers)),
        }

    def _in_the_month_before(self, rng: np.random.Generator, count: int) -> Ints:
        return np.sort(self._opened_at - rng.integers(HOUR, 30 * DAY, size=count))

    def _offer_rows(self, first: int, created: Ints) -> pa.Table:
        """New offers as rows, from the position `first` on."""
        offers = self._offers
        return rows.offers(
            first + 1,
            product=offers.product[first:],
            seller=offers.seller[first:],
            price=offers.price[first:],
            stock=offers.stock[first:],
            status=offers.status[first:],
            created=created,
        )

    def _new_offers(self, rng: np.random.Generator, count: int, taken: Ints) -> Offers:
        """`count` offers whose product and seller are not a pair in `taken`."""
        chosen = none()
        while len(chosen) < count:
            product = rng.integers(1, self.profile.products + 1, size=count)
            seller = rng.choice(self.profile.sellers, size=count, p=self._seller_share) + 1
            fresh = np.setdiff1d(pairs(product, seller), np.concatenate([taken, chosen]))
            chosen = np.concatenate([chosen, rng.permutation(fresh)])
        product, seller = np.divmod(chosen[:count], 1_000_000)
        return Offers(
            product=product,
            seller=seller,
            price=self._asking_price(rng, self._base_price[product - 1]),
            old_price=np.full(count, NEVER),
            stock=rng.integers(1, 40, size=count),
            status=np.full(count, ACTIVE, dtype=np.int64),
            alive=np.ones(count, dtype=np.bool_),
            popularity=np.log(rng.pareto(1.2, count) + 0.01),
        )

    @staticmethod
    def _asking_price(rng: np.random.Generator, around: Floats) -> Ints:
        """Kopecks near `around` hryvnias, ending the way shop prices do."""
        value = around * rng.lognormal(0, 0.08, len(around))
        step = np.where(value >= 1_000, 100, 10)
        whole = np.maximum(np.ceil(value / step) * step - 1, 9).astype(np.int64)
        endings = rng.choice([0, 50, 99], size=len(around), p=[0.7, 0.15, 0.15])
        kopecks: Ints = whole * 100 + endings
        return kopecks

    # -- a day --------------------------------------------------------------------------

    def next_day(self) -> Day:
        self.day_number += 1
        day = self.start + timedelta(days=self.day_number - 1)
        start = micros(start_of_day(day))
        ends_at = start_of_day(day + timedelta(days=1))
        end = micros(ends_at)
        rng = self._rng(self.day_number)

        sales = self._sell(rng, day, start, end)
        seller_changes = self._sellers_change_offers(rng, start, end, sales)
        offer_changes, unit_price = self._apply_to_offers(sales, seller_changes)
        bought = self._place_orders(rng, sales, unit_price)
        new_customers = shopping_times(
            rng, int(rng.poisson(self.profile.orders_per_day * 0.3)), start, end
        )
        customers = rows.customers(rng, self._customers + 1, np.sort(new_customers))
        self._customers += len(new_customers)
        new_offers = self._list_new_offers(rng, start, end)
        order_changes = self._order_changes(start, end)
        parcels, parcel_changes = self._move_parcels(rng, start, end)
        returns, refunds = self._take_returns(rng, start, end)
        purged = self._purge_removed_offers()

        added = {
            "customers": customers,
            "offers": new_offers,
            "orders": bought.orders,
            "order_items": bought.items,
            "shipments": parcels,
            "returns": returns,
            **self._new_commission_rates(day, start),
        }
        offers = self._offers
        truth = Truth(
            day=day,
            orders_placed=bought.orders.num_rows,
            orders_cancelled=len(within(self._orders.cancelled_at, start, end)),
            items_sold=bought.quantity,
            turnover=hryvnias(bought.turnover),
            refunds=hryvnias(refunds),
            offers=int(offers.alive.sum()),
            offers_on_sale=int((offers.alive & (offers.status == ACTIVE)).sum()),
            price_total=hryvnias(int(offers.price[offers.alive].sum())),
            offer_versions=self._offer_versions,
        )
        self.truths.append(truth)
        return Day(
            day=day,
            ends_at=ends_at,
            added=added,
            changes=[*offer_changes, *order_changes, parcel_changes],
            purged_offers=purged,
            truth=truth,
            outside=self._outside(day, start, end, bought, parcels) if self.with_outside else None,
        )

    def _outside(
        self, day: date, start: int, end: int, bought: Bought, parcels: pa.Table
    ) -> Outside:
        """Has random numbers of its own, so that the shop is the same with it and without."""
        offers = self._offers
        looked_at = np.flatnonzero(offers.alive & (offers.status == ACTIVE))
        clicks, broken = self.storefront.next_day(
            self._rng(self.day_number, 1),
            start,
            end,
            orders=bought.orders,
            items=bought.items,
            on_sale=pa.table(
                {
                    "product_id": offers.product[looked_at],
                    "offer_id": looked_at + 1,
                    "weight": np.exp(offers.popularity[looked_at]),
                }
            ),
        )
        theirs = parcels.filter(pc.equal(parcels["carrier"], COMPANY))
        ids = theirs["id"].to_numpy()
        new, changed = self.carrier.next_day(
            self._rng(self.day_number, 2),
            start,
            end,
            sent=pa.table(
                {
                    "id": ids,
                    "tracking_number": theirs["tracking_number"],
                    "sent_at": theirs["created_at"].cast(pa.int64()),
                    "delivered_at": self._parcels.delivered_at[ids - 1],
                }
            ),
        )
        lists = self.price_lists.next_day(
            self._rng(self.day_number, 3), day, self.day_number, offers
        )
        return Outside(clicks, broken, new, changed, lists)

    def _sell(self, rng: np.random.Generator, day: date, start: int, end: int) -> Sales:
        offers = self._offers
        for_sale = np.flatnonzero(
            offers.alive
            & (offers.status == ACTIVE)
            & (offers.stock > 0)
            & ~np.isin(offers.seller, self._suspended)
        )
        expected = self.profile.orders_per_day * WEEKDAY_ORDERS[day.weekday()]
        baskets = rng.choice([1, 2, 3], size=rng.poisson(expected), p=[0.75, 0.18, 0.07])
        # Each offer is sold at most once a day, so a small shop can run out of them.
        baskets = baskets[np.cumsum(baskets) <= len(for_sale)]
        wanted = int(baskets.sum())
        # The largest of (log weight + Gumbel noise) are a weighted sample without repeats.
        luck = offers.popularity[for_sale] + rng.gumbel(size=len(for_sale))
        picked = rng.permutation(for_sale[np.argsort(-luck)[:wanted]])
        placed = np.sort(shopping_times(rng, len(baskets), start, end))
        basket_of = np.repeat(np.arange(len(baskets)), baskets)

        count = len(offers)
        sales = Sales(np.full(count, -1), np.zeros(count, np.int64), np.full(count, NEVER))
        sales.basket[picked] = basket_of
        sales.at[picked] = placed[basket_of]
        two = rng.choice([1, 2], size=wanted, p=[0.93, 0.07])
        sales.quantity[picked] = np.minimum(two, offers.stock[picked])
        return sales

    def _sellers_change_offers(
        self, rng: np.random.Generator, start: int, end: int, sales: Sales
    ) -> SellerChanges:
        offers = self._offers
        count = len(offers)
        roll = rng.random(count)
        quiet = offers.alive & (sales.quantity == 0)
        taken_down = quiet & (roll < TAKEN_DOWN)
        switched = quiet & ~taken_down & (roll < TAKEN_DOWN + PAUSED_OR_RESUMED)
        open_ = offers.alive & (offers.status == ACTIVE) & ~taken_down & ~switched
        repriced = open_ & (rng.random(count) < REPRICED)
        restocked = open_ & (offers.stock <= 2) & (rng.random(count) < 0.5)

        price = offers.price.copy()
        price[repriced] = self._asking_price(rng, offers.price[repriced] / 100)
        # A clear cut is shown as a discount from the price before it.
        old_price = offers.old_price.copy()
        cut = price < offers.price * 0.95
        old_price[repriced] = np.where(cut, offers.price, NEVER)[repriced]
        status = offers.status.copy()
        status[switched] = np.where(offers.status == ACTIVE, PAUSED, ACTIVE)[switched]
        status[taken_down] = REMOVED

        at = np.full(count, NEVER)
        changed = np.flatnonzero(taken_down | switched | repriced | restocked)
        at[changed] = shopping_times(rng, len(changed), start, end)
        delivered = np.where(restocked, rng.integers(5, 40, size=count), 0)
        return SellerChanges(at, price, old_price, delivered, status)

    def _apply_to_offers(self, sales: Sales, sellers: SellerChanges) -> tuple[list[Change], Ints]:
        """The day's updates in two rounds, as an offer can be both sold and changed.

        Also returns what each offer cost at the moment it was sold.
        """
        offers = self._offers
        sale_first = sales.at < sellers.at
        first_at = np.minimum(sales.at, sellers.at)
        once = np.flatnonzero(first_at < NEVER)
        twice = np.flatnonzero((sales.at < NEVER) & (sellers.at < NEVER))
        unit_price = np.where(sale_first, offers.price, sellers.price)
        first = rows.offer_changes(
            once + 1,
            price=unit_price[once],
            old_price=np.where(sale_first, offers.old_price, sellers.old_price)[once],
            stock=np.where(
                sale_first, offers.stock - sales.quantity, offers.stock + sellers.restocked
            )[once],
            status=np.where(sale_first, offers.status, sellers.status)[once],
            at=first_at[once],
        )
        offers.price, offers.old_price, offers.status = (
            sellers.price,
            sellers.old_price,
            sellers.status,
        )
        offers.stock = offers.stock + sellers.restocked - sales.quantity
        second = rows.offer_changes(
            twice + 1,
            price=offers.price[twice],
            old_price=offers.old_price[twice],
            stock=offers.stock[twice],
            status=offers.status[twice],
            at=np.where(sale_first, sellers.at, sales.at)[twice],
        )
        self._offer_versions += len(once) + len(twice)
        return [Change("offers", first), Change("offers", second)], unit_price

    def _place_orders(self, rng: np.random.Generator, sales: Sales, unit_price: Ints) -> Bought:
        bought = np.flatnonzero(sales.basket >= 0)
        bought = bought[np.argsort(sales.basket[bought], kind="stable")]
        basket = sales.basket[bought]
        _, first = np.unique(basket, return_index=True)
        placed = sales.at[bought][first]
        payment = rng.choice(len(names.PAYMENT_METHODS), size=len(placed), p=[0.45, 0.40, 0.15])
        orders = self._decide_orders(rng, placed, prepaid=payment != CASH_ON_DELIVERY)
        self._orders = join(self._orders, orders)

        delivered_at = orders.delivered_at[basket]
        sent_back = (delivered_at < NEVER) & (rng.random(len(bought)) < RETURNED)
        kept_for = rng.integers(DAY, 13 * DAY, size=len(bought))
        items = Items(
            id=np.arange(len(bought)) + len(self._items.id) + 1,
            order=orders.id[basket],
            seller=self._offers.seller[bought],
            category=self._categories[self._offers.product[bought] - 1] + 1,
            quantity=sales.quantity[bought],
            unit_price=unit_price[bought],
            shipped_at=orders.shipped_at[basket],
            delivered_at=delivered_at,
            returned_at=np.where(sent_back, np.where(sent_back, delivered_at, 0) + kept_for, NEVER),
        )
        self._items = join(self._items, items)
        return Bought(
            orders=rows.orders(
                rng,
                orders.id,
                customer=rng.integers(1, self._customers + 1, size=len(placed)),
                payment=payment,
                placed=placed,
            ),
            items=rows.order_items(
                items.id,
                order=items.order,
                offer=bought + 1,
                product=self._offers.product[bought],
                seller=items.seller,
                quantity=items.quantity,
                unit_price=items.unit_price,
                placed=placed[basket],
            ),
            quantity=int(items.quantity.sum()),
            turnover=int(items.quantity @ items.unit_price),
        )

    def _decide_orders(self, rng: np.random.Generator, placed: Ints, prepaid: Flags) -> Orders:
        count = len(placed)
        confirmed = placed + rng.integers(5 * MINUTE, 90 * MINUTE, size=count)
        shipped = confirmed + rng.integers(4 * HOUR, 40 * HOUR, size=count)
        delivered = shipped + rng.integers(20 * HOUR, 96 * HOUR, size=count)
        gives_up = rng.random(count) < CANCELLED
        # Half of them before the shop has confirmed, the others before it has shipped.
        early = gives_up & (rng.random(count) < 0.5)
        since = np.where(early, placed, confirmed)
        until = np.where(early, confirmed, shipped)
        cancelled = since + (rng.random(count) * (until - since)).astype(np.int64)
        return Orders(
            id=np.arange(count) + len(self._orders.id) + 1,
            prepaid=prepaid,
            placed_at=placed,
            confirmed_at=np.where(early, NEVER, confirmed),
            shipped_at=np.where(gives_up, NEVER, shipped),
            delivered_at=np.where(gives_up, NEVER, delivered),
            cancelled_at=np.where(gives_up, cancelled, NEVER),
        )

    def _order_changes(self, start: int, end: int) -> list[Change]:
        """An order is confirmed, shipped, then delivered or cancelled: one round for each."""
        orders = self._orders
        paid_at = np.where(orders.prepaid, orders.confirmed_at, NEVER)
        confirmed = within(orders.confirmed_at, start, end)
        shipped = within(orders.shipped_at, start, end)
        delivered = within(orders.delivered_at, start, end)
        cancelled = within(orders.cancelled_at, start, end)
        arrival = orders.delivered_at[delivered]
        paid_by_then = np.where(orders.prepaid[delivered], paid_at[delivered], arrival)
        gave_up = orders.cancelled_at[cancelled]
        return [
            Change("orders", changed)
            for changed in (
                rows.status_changes(
                    orders.id[confirmed],
                    "confirmed",
                    orders.confirmed_at[confirmed],
                    paid_at=paid_at[confirmed],
                ),
                rows.status_changes(orders.id[shipped], "shipped", orders.shipped_at[shipped]),
                rows.status_changes(
                    orders.id[delivered],
                    "delivered",
                    arrival,
                    paid_at=paid_by_then,
                    delivered_at=arrival,
                ),
                rows.status_changes(
                    orders.id[cancelled], "cancelled", gave_up, cancelled_at=gave_up
                ),
            )
        ]

    def _move_parcels(
        self, rng: np.random.Generator, start: int, end: int
    ) -> tuple[pa.Table, Change]:
        """One parcel per order and seller leaves when the order ships."""
        items = self._items
        leaving = within(items.shipped_at, start, end)
        _, first = np.unique(pairs(items.order[leaving], items.seller[leaving]), return_index=True)
        leaving = leaving[np.sort(first)]
        ids = np.arange(len(leaving)) + len(self._parcels.id) + 1
        self._parcels = join(self._parcels, Parcels(ids, items.delivered_at[leaving]))
        arrived = within(self._parcels.delivered_at, start, end)
        return (
            rows.shipments(
                rng,
                ids,
                order=items.order[leaving],
                seller=items.seller[leaving],
                sent=items.shipped_at[leaving],
            ),
            Change(
                "shipments",
                rows.status_changes(
                    self._parcels.id[arrived], "delivered", self._parcels.delivered_at[arrived]
                ),
            ),
        )

    def _take_returns(self, rng: np.random.Generator, start: int, end: int) -> tuple[pa.Table, int]:
        items = self._items
        back = within(items.returned_at, start, end)
        ids = np.arange(len(back)) + self._returns + 1
        self._returns += len(back)
        refund = items.quantity[back] * items.unit_price[back]
        table = rows.returns(
            rng,
            ids,
            item=items.id[back],
            quantity=items.quantity[back],
            refund=refund,
            at=items.returned_at[back],
        )
        return table, int(refund.sum())

    def _list_new_offers(self, rng: np.random.Generator, start: int, end: int) -> pa.Table:
        offers = self._offers
        alive = pairs(offers.product, offers.seller)[offers.alive]
        first = len(offers)
        count = int(rng.poisson(len(alive) * TAKEN_DOWN))
        self._offers = join(offers, self._new_offers(rng, count, taken=alive))
        self._offer_versions += count
        return self._offer_rows(first, np.sort(shopping_times(rng, count, start, end)))

    def _purge_removed_offers(self) -> pa.Table:
        """The nightly clean-up: offers taken down today leave no row behind."""
        gone = np.flatnonzero(self._offers.alive & (self._offers.status == REMOVED))
        self._offers.alive[gone] = False
        return rows.ids(gone + 1)

    def _new_commission_rates(self, day: date, start: int) -> dict[str, pa.Table]:
        """Two events the history has to get right.

        On day 3 a rate is announced that starts in two days. On day 6 a mistake is corrected: the
        rate has been in force since two days ago, and commission counted since then was wrong.
        """
        planned = {
            3: Rate(2, _hundredths("5.50"), day + timedelta(days=2)),
            6: Rate(5, _hundredths("9.00"), day - timedelta(days=2)),
        }
        if self.day_number not in planned:
            return {}
        self._rates.append(planned[self.day_number])
        rate = rows.commission_rate(len(self._rates), self._rates[-1], start + 11 * HOUR)
        return {"commission_rates": rate}

    # -- what can be known about it -----------------------------------------------------

    def numbers_so_far(self) -> dict[date, dict[str, object]]:
        """What every day up to now adds up to, as far as it can be known this evening."""
        moment = micros(start_of_day(self.start + timedelta(days=self.day_number)))
        numbers = {truth.day: truth.numbers() for truth in self.truths}
        for by_day in (
            earnings(self._orders, self._items, self._rates, moment),
            self.storefront.by_day(),
            self.carrier.by_day(moment),
            self.price_lists.by_day(),
        ):
            for day, of_the_day in by_day.items():
                numbers.setdefault(day, {}).update(asdict(of_the_day))
        return numbers


def _hundredths(percent: str) -> int:
    return int(Decimal(percent).scaleb(2))
