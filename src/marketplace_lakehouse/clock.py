"""What time it was in the shop when something happened here.

A real shop has the real time. A simulated one lives through a day in a second, so moments that do
not come from its own rows, such as when a change was committed or a load ran, have to be
translated before they can be compared with the times in them.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa

# Where the shop's day begins and ends. Everything is stored in UTC.
KYIV = ZoneInfo("Europe/Kyiv")

_TIME = pa.timestamp("us", tz="UTC")


class Clock:
    def __init__(self, steps: Sequence[tuple[datetime, datetime]] = ()) -> None:
        """`steps` are the moments at which a simulated shop's clock moved on, with the time it
        has shown since. It stands still in between. A real shop has none."""
        real, shop = zip(*steps, strict=True) if steps else ((), ())
        self._since = pa.array(real, _TIME).cast(pa.int64()).to_numpy()
        self._shows = pa.array(shop, _TIME)

    def now(self) -> datetime:
        if not len(self._shows):
            return datetime.now(UTC)
        latest: datetime = self._shows[-1].as_py()
        return latest

    def shop_time(self, real: pa.ChunkedArray) -> pa.ChunkedArray:
        if not len(self._shows):
            return real
        moments = real.cast(_TIME).cast(pa.int64()).to_numpy()
        step = np.searchsorted(self._since, moments, side="right") - 1
        return pa.chunked_array([self._shows.take(pa.array(np.maximum(step, 0)))])
