"""What dbt makes from the history: on Trino, and for a lake on AWS on Athena and on Redshift. The
shop is one, and both lakes are loaded from it at the same time."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from support.athena_on_trino import address_for_trino
from support.aws import Imitation, imitated_aws
from support.on_aws import with_athena, with_redshift

from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration

START = date(2026, 9, 23)
# By then a commission has been corrected, goods have come back, and phones have reported late.
DAYS = 8
# First of all on a lake with nothing in it.
WITH_DBT_AFTER = (0, 4, 8)

Rows = Counter[tuple[object, ...]]


@pytest.fixture(scope="module")
def aws() -> Iterator[Imitation]:
    """S3 and Glue, imitated where Trino can find them."""
    with imitated_aws(address_for_trino()) as aws:
        yield aws


@pytest.fixture(scope="module")
def on_athena(lab: Lab, aws: Imitation) -> Iterator[Lab]:
    with with_athena(lab.settings, aws) as settings:
        yield Lab(settings)


@pytest.fixture(scope="module")
def on_redshift(lab: Lab, aws: Imitation) -> Iterator[Lab]:
    """It reads the same lake as Athena."""
    with with_redshift(lab.settings, aws) as settings:
        yield Lab(settings)


def counted(rows: Iterable[dict[str, Any]]) -> Rows:
    return Counter(tuple(_plain(row[name]) for name in sorted(row)) for row in rows)


def _plain(value: object) -> object:
    """The engines do not agree on how wide a number is, or in which time zone they answer."""
    if isinstance(value, Decimal):
        return value.normalize() + 0
    return value.astimezone(UTC) if isinstance(value, datetime) else value


def everything(lab: Lab) -> dict[str, Rows]:
    tables = lab.engine.query(
        "SELECT table_schema || '.' || table_name AS name FROM information_schema.tables "
        "WHERE table_schema IN ('prep', 'marts')"
    )
    return {t["name"]: counted(lab.engine.query(f"SELECT * FROM {t['name']}")) for t in tables}


def test_made_day_by_day_it_is_the_same_as_made_at_once(
    lab: Lab, on_athena: Lab, on_redshift: Lab
) -> None:
    lab.simulation.open(PROFILES["tiny"], seed=7, start=START)
    lab.start_capture()
    for day in range(DAYS + 1):
        if day:
            lab.simulation.advance()
            for lake in (lab, on_athena):
                for result in [*lake.load(), *lake.build()]:
                    assert hasattr(result, "table"), result
        if day in WITH_DBT_AFTER:
            for engine in (lab, on_athena, on_redshift):
                run = engine.run_dbt("build" if day == DAYS else "run", quiet=True)
                assert run.well, run.results
    day_by_day = everything(lab)

    assert lab.run_dbt("run", "--full-refresh", quiet=True).well

    at_once = everything(lab)
    assert len(at_once) == run.results["model", "success"] > 20
    assert min(rows.total() for rows in at_once.values()) > 0
    assert {name for name, rows in at_once.items() if rows != day_by_day[name]} == set()


def test_on_aws_it_is_the_same_as_here(lab: Lab, on_athena: Lab, on_redshift: Lab) -> None:
    here = everything(lab)

    for engine in (on_athena, on_redshift):
        there = everything(engine)
        assert here.keys() == there.keys()
        assert {name for name, rows in here.items() if rows != there[name]} == set()


def test_a_run_on_athena_that_was_stopped_is_made_good(on_athena: Lab) -> None:
    """There dbt deletes what it brings again before it has made it."""
    before = everything(on_athena)
    ask = on_athena.engine.query
    for table in ("prep.orders_by_day", "prep.clicks_by_day", "marts.sales_ledger"):
        ask(f"DELETE FROM {table} WHERE known_at >= (SELECT max(known_at) FROM {table})")
    ask("DELETE FROM marts.fct_sessions WHERE day >= (SELECT max(day) FROM marts.fct_sessions)")
    assert everything(on_athena) != before

    assert on_athena.run_dbt("build", quiet=True).well

    assert everything(on_athena) == before


def test_athena_would_not_write_a_zone(on_athena: Lab) -> None:
    """So the stand-in must not either, or it could not tell when a model does."""
    with pytest.raises(LakeError, match=r"Unsupported Hive type: timestamp\(6\) with time zone"):
        on_athena.engine.query(
            'create table "awsdatacatalog"."prep"."moments" with (table_type=\'iceberg\', '
            "is_external=false, location='s3://lake/prep/moments', format='parquet') as "
            "SELECT _known_from FROM history.sellers"
        )


def test_the_zone_of_the_lakes_times_makes_no_difference_to_redshift(
    lab: Lab, on_redshift: Lab, aws: Imitation
) -> None:
    """In one place AWS says that it shows them without their zone, in another with it."""
    here = everything(on_redshift)
    with with_redshift(lab.settings, aws, with_zones=True) as settings:
        other = Lab(settings)

        assert other.run_dbt("build", quiet=True).well

        there = everything(other)
    assert {name for name, rows in here.items() if rows != there[name]} == set()


def test_every_number_is_what_the_shop_says(lab: Lab, on_athena: Lab, on_redshift: Lab) -> None:
    for engine in (lab, on_athena, on_redshift):
        checks = engine.compare_with_truth()

        assert len(checks) == 20 * DAYS * (DAYS + 1) / 2
        assert [check for check in checks if not check.equal] == []


def test_a_day_on_every_morning_since(lab: Lab) -> None:
    changed = set()
    for n in range(DAYS):
        numbers = [*lab.numbers(START + timedelta(days=n)).values()]
        assert len(numbers) == DAYS - n
        changed |= {name for name, value in numbers[-1].items() if value != numbers[0][name]}

    assert changed >= {"turnover_kept", "commission", "visitors", "delivery_cost"}
    assert not changed & {"orders_placed", "turnover", "refunds", "offers", "price_total"}
    assert lab.numbers(START - timedelta(days=1)) == {}


def test_the_last_day_is_as_full_as_the_others(lab: Lab) -> None:
    volumes = lab.volumes()

    assert {"offers", "visitors"} <= {volume.name for volume in volumes}
    assert {volume.day for volume in volumes} == {START + timedelta(days=DAYS - 1)}
    assert [volume for volume in volumes if not volume.enough] == []


def test_the_ledger_has_met_everything_that_can_happen_to_a_sale(lab: Lab) -> None:
    reasons = lab.engine.query("SELECT DISTINCT reason FROM marts.sales_ledger")

    assert {row["reason"] for row in reasons} == {
        "sold",
        "cancelled",
        "commission corrected",
        "returned",
    }


def test_the_rules_that_the_models_follow(lab: Lab) -> None:
    run = lab.run_dbt("test", "--select", "test_type:unit", quiet=True)

    assert run.well
    assert run.results["unit_test", "pass"] == run.results.total() > 12


def test_nobody_is_paid_from_a_ledger_that_does_not_add_up(lab: Lab) -> None:
    models = ("--select", "sales_ledger", "seller_statements")
    (first,) = lab.engine.query("SELECT min(item_id) AS item FROM marts.sales_ledger")
    lab.engine.query("DELETE FROM marts.sales_ledger WHERE item_id = ?", (first["item"],))

    run = lab.run_dbt("build", *models, quiet=True)

    assert not run.well
    # The entry is from a day that no run looks at again.
    assert run.results["test", "fail"] == 1
    assert run.results["model", "skipped"] == 1
    assert lab.run_dbt("build", "--full-refresh", *models, quiet=True).well


def test_a_history_with_a_gap_is_refused(lab: Lab) -> None:
    lab.simulation.advance()
    for result in [*lab.load(), *lab.build(["storefront"])]:
        assert hasattr(result, "table"), result

    with pytest.raises(LakeError, match=r"the history lacks a load of categories, .*mlh build"):
        lab.run_dbt("build")
    with pytest.raises(LakeError, match="the warehouse is behind the lake"):
        lab.compare_with_truth()
    assert [table.table for table in lab.freshness() if not table.fresh] == ["daily_numbers"]

    assert [*lab.build()]
    # A load that comes later than everything in the history is no gap.
    lab.simulation.advance()
    assert [*lab.load(["storefront"])]
    assert lab.behind() == ["clicks"]
    assert lab.run_dbt("run", "--select", "dim_sellers", quiet=True).well


def test_trino_says_what_is_wrong(lab: Lab) -> None:
    with pytest.raises(LakeError, match=r"^Trino: .*mismatched input 'nothing'"):
        lab.engine.query("nothing")
    with pytest.raises(LakeError, match=r"marts.nothing' does not exist. `mlh dbt build` makes"):
        lab.engine.query("SELECT * FROM marts.nothing")
