"""Is a day as full as the days before it? A source can answer, be fresh, and still send only half
of what there is."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from statistics import median
from typing import Any

# One for each way into the lake, and those that show the most of it.
COMPARED = (
    "orders_placed",
    "offers",
    "visitors",
    "searches",
    "parcels_accepted",
    "products_listed",
)
DAYS_BEFORE = 7
LEAST_DAYS = 3
LEAST_SHARE = 0.5
# Chance alone can halve a smaller number.
LEAST_USUAL = 30


@dataclass(frozen=True)
class Volume:
    name: str
    day: date
    value: int
    usual: float

    @property
    def enough(self) -> bool:
        return self.value >= self.usual * LEAST_SHARE


def compare_with_usual(days: Mapping[date, Mapping[str, Any]]) -> list[Volume]:
    """The numbers of the last day, each with the one in the middle of the days before it. Those
    that there is too little to compare with are left out."""
    if not days:
        return []
    last, *before = sorted(days, reverse=True)[: DAYS_BEFORE + 1]
    if len(before) < LEAST_DAYS:
        return []
    volumes = [
        Volume(name, last, int(days[last][name]), median(int(days[day][name]) for day in before))
        for name in COMPARED
    ]
    return [volume for volume in volumes if volume.usual >= LEAST_USUAL]
