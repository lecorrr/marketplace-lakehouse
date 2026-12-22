"""A table under change capture may keep columns to itself: Debezium never asks for them."""

from __future__ import annotations

from datetime import date

import pytest

from marketplace_lakehouse.checks.source import compare_with_shop
from marketplace_lakehouse.lab import Failed, Lab
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration


def test_customers_are_captured_without_their_names(lab: Lab) -> None:
    customers = lab.contracts["customers"].model_copy(update={"load": "changes"})
    assert customers.not_shared.keys() == {"full_name", "phone"}
    lab.contracts = {"customers": customers}
    lab.prepare()
    lab.simulation.open(PROFILES["tiny"], seed=7, start=date(2026, 9, 23))
    lab.start_capture()
    for _ in range(3):
        lab.simulation.advance()

    (loaded,) = lab.load_captured()

    assert loaded.rows > PROFILES["tiny"].customers
    (built,) = lab.build(["shop"])
    assert not isinstance(built, Failed)
    assert built.added == loaded.rows
    assert all(
        table.equal for table in compare_with_shop(lab.shop, lab.catalog, lab.contracts.values())
    )
