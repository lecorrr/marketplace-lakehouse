"""The comparison of the three loads, as `mlh compare` runs it."""

from __future__ import annotations

from datetime import date

import psycopg
import pytest

from marketplace_lakehouse.compare import compare_loads
from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.shop.market import Truth
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration


def test_only_captured_changes_have_every_version(settings: Settings) -> None:
    days: list[Truth] = []

    truth, outcomes = compare_loads(
        settings, PROFILES["tiny"], seed=7, start=date(2026, 9, 23), days=3, report=days.append
    )

    full, incremental, changes = outcomes
    assert days[-1] == truth
    assert full.comparison.equal
    assert changes.comparison.equal
    assert incremental.comparison.missing == incremental.comparison.different == 0
    assert changes.versions == truth.offer_versions
    assert full.versions == incremental.versions < truth.offer_versions
    assert full.rows > changes.rows > incremental.rows
    with psycopg.connect(settings.shop_conninfo("postgres", "postgres")) as connection:
        slots = connection.execute("SELECT slot_name FROM pg_replication_slots").fetchall()
    assert ("shop_compare_lake",) not in slots
