"""The delivery company's records: where each of its parcels is, what it costs, and since when the
company's own API knows.

A parcel passes a scanner at every step. A scanner without a connection sends its scans later, so
an update can show up hours after the time it carries. A parcel that is weighed again after its
delivery gets a new price.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

import numpy as np
import pyarrow as pa

from marketplace_lakehouse.shop import catalogue as names
from marketplace_lakehouse.shop.columns import (
    HOUR,
    MINUTE,
    NEVER,
    Ints,
    choices,
    day_of,
    hryvnias,
    integers,
    moments,
    money,
)

# One of the companies the shop ships with. The others have no API.
COMPANY = names.CARRIERS[0]
STATUSES = ("accepted", "in_transit", "at_branch", "delivered", "delivered")
_DELIVERED, _REPRICED = 3, 4
_UNKNOWN = -1

# The share of scans that are sent late, the latest of them, and the parcels that are weighed again.
SENT_LATE = 0.08
LATEST = 5 * HOUR + 30 * MINUTE
WEIGHED_AGAIN = 0.04


@dataclass(frozen=True)
class ParcelNumbers:
    """A day's parcels as far as the API knows."""

    parcels_accepted: int
    delivery_cost: Decimal  # of those accepted on the day
    parcels_delivered: int


@dataclass
class Carrier:
    _id: Ints = field(default_factory=lambda: np.empty(0, np.int64), init=False)
    _number: list[str] = field(default_factory=list, init=False)
    _weight: Ints = field(default_factory=lambda: np.empty(0, np.int64), init=False)
    # Kopecks as first weighed, and as weighed again.
    _cost: Ints = field(default_factory=lambda: np.empty((0, 2), np.int64), init=False)
    _recipient: Ints = field(default_factory=lambda: np.empty((0, 2), np.int64), init=False)
    # For each parcel when each of the steps in STATUSES happens, and when the API knows of it.
    _at: Ints = field(default_factory=lambda: np.empty((0, 5), np.int64), init=False)
    _known_at: Ints = field(default_factory=lambda: np.empty((0, 5), np.int64), init=False)

    def next_day(
        self, rng: np.random.Generator, start: int, end: int, sent: pa.Table
    ) -> tuple[pa.Table, pa.Table]:
        """The API's records that are new on this day, and those that have changed.

        `sent` has the parcels that leave the shop's sellers on this day.
        """
        self._accept(rng, sent)
        before, now = self._step(start), self._step(end)
        new = np.flatnonzero((before == _UNKNOWN) & (now != _UNKNOWN))
        changed = np.flatnonzero((before != _UNKNOWN) & (now != before))
        return self._records(new, now), self._records(changed, now)

    def by_day(self, moment: int) -> dict[date, ParcelNumbers]:
        """By the day of acceptance or delivery, as known at `moment`."""
        step = self._step(moment)
        known = np.flatnonzero(step != _UNKNOWN)
        delivered = np.flatnonzero(step >= _DELIVERED)
        accepted_on = day_of(self._at[known, 0])
        delivered_on = day_of(self._at[delivered, _DELIVERED])
        cost = self._cost_at(step)[known]
        return {
            date.fromordinal(day): ParcelNumbers(
                parcels_accepted=int((accepted_on == day).sum()),
                delivery_cost=hryvnias(int(cost[accepted_on == day].sum())),
                parcels_delivered=int((delivered_on == day).sum()),
            )
            for day in np.union1d(accepted_on, delivered_on).tolist()
        }

    def _accept(self, rng: np.random.Generator, sent: pa.Table) -> None:
        count = sent.num_rows
        accepted = sent["sent_at"].to_numpy()
        delivered = sent["delivered_at"].to_numpy()
        way = delivered - accepted
        again = rng.random(count) < WEIGHED_AGAIN
        at = np.column_stack(
            [
                accepted,
                accepted + way // 5,
                accepted + way * 3 // 4,
                delivered,
                np.where(
                    again, delivered + again * rng.integers(6 * HOUR, 48 * HOUR, count), NEVER
                ),
            ]
        )
        late = (rng.random(at.shape) < SENT_LATE) & (at < NEVER)
        known_at = at + late * rng.integers(10 * MINUTE, LATEST, size=at.shape)
        weight = np.minimum(rng.lognormal(7, 0.8, count).astype(np.int64) + 50, 30_000)
        cost = 5_500 + weight // 1_000 * 700
        dearer = cost * rng.integers(110, 150, size=count) // 100

        self._id = np.concatenate([self._id, sent["id"].to_numpy()])
        self._number += sent["tracking_number"].to_pylist()
        self._weight = np.concatenate([self._weight, weight])
        self._cost = np.concatenate([self._cost, np.column_stack([cost, dearer])])
        people = rng.integers(0, [len(names.FIRST_NAMES), len(names.LAST_NAMES)], size=(count, 2))
        self._recipient = np.concatenate([self._recipient, people])
        self._at = np.concatenate([self._at, at])
        self._known_at = np.concatenate([self._known_at, known_at])

    def _step(self, moment: int) -> Ints:
        """The last step of each parcel that the API knows of before `moment`."""
        known = self._known_at < moment
        # A late scan does not take back a later step that is already known.
        last: Ints = np.where(known.any(axis=1), 4 - np.argmax(known[:, ::-1], axis=1), _UNKNOWN)
        return last

    def _cost_at(self, step: Ints) -> Ints:
        return np.where(step == _REPRICED, self._cost[:, 1], self._cost[:, 0])

    def _records(self, chosen: Ints, step: Ints) -> pa.Table:
        last = step[chosen]
        at = self._at[chosen]
        first, second = self._recipient[chosen].T
        ids = self._id[chosen]
        return pa.table(
            {
                "id": integers(ids),
                "tracking_number": pa.array([self._number[n] for n in chosen], pa.string()),
                "status": choices(STATUSES, last),
                "weight_g": integers(self._weight[chosen], bits=32),
                "cost": money(self._cost_at(step)[chosen]),
                "recipient_name": pa.array(
                    [
                        f"{names.LAST_NAMES[b]} {names.FIRST_NAMES[a]}"
                        for a, b in zip(first, second, strict=True)
                    ],
                    pa.string(),
                ),
                "recipient_phone": pa.array([f"+38000{n:07d}" for n in ids], pa.string()),
                "accepted_at": moments(at[:, 0]),
                "delivered_at": moments(np.where(last >= _DELIVERED, at[:, _DELIVERED], NEVER)),
                "updated_at": moments(at[np.arange(len(chosen)), last]),
            }
        )
