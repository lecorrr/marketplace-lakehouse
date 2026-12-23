"""How the platform talks to Redshift, with the stand-in at the other end."""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pytest
from support.aws import PASSWORD, USER
from support.on_aws import lake_on_aws

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake import redshift
from marketplace_lakehouse.lake.aws import LakeOnAws
from marketplace_lakehouse.lake.redshift import MADE_BY_DBT, Charged, Redshift
from marketplace_lakehouse.lake.tables import LakeTable
from marketplace_lakehouse.lake.trino import Trino

WAREHOUSE = Path(__file__).resolve().parents[2] / "warehouse"


@pytest.fixture(scope="module")
def settings() -> Iterator[Settings]:
    with lake_on_aws(Settings.model_construct(warehouse="marketplace")) as settings:
        yield settings


def lake_with(settings: Settings, **others: object) -> LakeOnAws:
    assert settings.aws is not None
    aws = settings.aws.model_copy(update=others)
    return LakeOnAws(aws, loaded="bronze", history="history")


@pytest.fixture
def lake(settings: Settings) -> LakeOnAws:
    return lake_with(settings)


@pytest.fixture
def engine(lake: LakeOnAws) -> Redshift:
    return lake.engine


def test_values_go_there_and_come_back(engine: Redshift) -> None:
    rows = engine.query(
        "SELECT ? AS day, 1.50 AS price, timestamp '2026-09-25 21:00:00' AS moment, "
        "CAST(NULL AS timestamp) AS no_moment",
        (date(2026, 9, 25),),
    )

    assert rows == [
        {
            "day": date(2026, 9, 25),
            "price": Decimal("1.50"),
            # It has no zone in Redshift.
            "moment": datetime(2026, 9, 25, 21, tzinfo=UTC),
            "no_moment": None,
        }
    ]


def test_the_history_is_shown_and_forgotten(lake: LakeOnAws) -> None:
    time = pa.timestamp("us", tz="UTC")
    schema = pa.schema([("id", pa.int64()), ("_known_from", time)])
    table = LakeTable.open(lake.catalog, "history.sellers", schema, day_of="_known_from")
    known = datetime(2026, 9, 25, 21, tzinfo=UTC)
    table.append([pa.table({"id": [7], "_known_from": [known]}, schema)])

    lake.prepare()
    lake.prepare()

    assert lake.engine.query("SELECT * FROM history.sellers") == [{"id": 7, "_known_from": known}]
    lake.empty()
    assert [*lake.catalog.list_tables("history")] == []
    with pytest.raises(LakeError, match="does not exist"):
        lake.engine.query("SELECT * FROM history.sellers")


def test_a_table_that_dbt_has_not_made(engine: Redshift) -> None:
    with pytest.raises(LakeError, match=r"not exist.*\. `mlh --aws dbt build` makes the ware"):
        engine.query("SELECT * FROM marts.daily_numbers")


def test_what_it_refuses_is_passed_on(engine: Redshift) -> None:
    with pytest.raises(LakeError, match=r"^Redshift: percent is a reserved word$"):
        engine.query("SELECT percent FROM history.commission_rates")


def test_a_wrong_password(engine: Redshift, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(engine, "_login", ("admin", "guessed"))

    with pytest.raises(LakeError, match=r'^Redshift: password authentication failed .*"admin"$'):
        engine.query("SELECT 1")


def test_nobody_answers(settings: Settings, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(redshift, "_PATIENCE_SECONDS", 0)
    engine = lake_with(settings, redshift_port=9).engine

    with pytest.raises(LakeError, match=r"does not answer at 127\.0\.0\.1:9: .*`make aws-up` lets"):
        engine.prepare()


def test_what_it_has_cost(
    settings: Settings, engine: Redshift, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert engine.charged() == Charged(rpu_hours=0.5, usd_per_rpu_hour=0.374)
    elsewhere = lake_with(settings, region="eu-central-1").engine
    # The secret is in one region only.
    monkeypatch.setitem(vars(elsewhere), "_login", (USER, PASSWORD))
    assert elsewhere.charged() == Charged(rpu_hours=0.5, usd_per_rpu_hour=None)


def test_the_profile_gets_every_variable_it_asks_for(engine: Redshift) -> None:
    trino = Trino(Settings.model_construct(trino_host="trino", trino_port=1, warehouse="lake"))
    asked_for = {*re.findall(r"env_var\('(\w+)'", (WAREHOUSE / "profiles.yml").read_text())}

    given = engine.for_dbt().keys() | trino.for_dbt().keys()

    assert asked_for <= given
    assert {name for name in given - asked_for if name.startswith("MLH_")} == set()


def test_what_dbt_makes_is_what_is_dropped() -> None:
    schemas = re.findall(r"\+schema: (\w+)", (WAREHOUSE / "dbt_project.yml").read_text())

    assert {*schemas} == {*MADE_BY_DBT}
