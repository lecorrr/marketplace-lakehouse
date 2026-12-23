"""Which day a run is about. The shop's day begins and ends in Kyiv."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pendulum

KYIV = pendulum.timezone("Europe/Kyiv")


def last_day(moment: datetime) -> date:
    """The last one that was over by then."""
    return moment.astimezone(KYIV).date() - timedelta(days=1)
