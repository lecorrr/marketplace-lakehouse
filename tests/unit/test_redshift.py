"""How the platform talks to Redshift, with the stand-in at the other end."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest
from support.aws import imitated_aws
from support.on_aws import with_redshift

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake import redshift
from marketplace_lakehouse.lake.aws import LakeOnAws
from marketplace_lakehouse.lake.place import Cost
from marketplace_lakehouse.lake.redshift import Redshift
from marketplace_lakehouse.lake.tables import LakeTable


@pytest.fixture(scope="module")
def settings() -> Iterator[Settings]:
    here = Settings.model_construct(warehouse="marketplace")
    with imitated_aws() as aws, with_redshift(here, aws) as settings:
        yield settings


@pytest.fixture
def lake(settings: Settings) -> LakeOnAws:
    assert settings.aws is not None
    return LakeOnAws(settings.aws, loaded="bronze", history="history")


@pytest.fixture
def engine(lake: LakeOnAws) -> Redshift:
    engine = lake.engine
    assert isinstance(engine, Redshift)
    return engine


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


def test_nobody_answers(engine: Redshift, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(redshift, "_PATIENCE_SECONDS", 0)
    monkeypatch.setattr(engine, "_settings", engine._settings.model_copy(update={"port": 9}))

    with pytest.raises(LakeError, match=r"does not answer at 127\.0\.0\.1:9: .*`make aws-up` lets"):
        engine.prepare()


def test_what_it_has_cost(engine: Redshift, monkeypatch: pytest.MonkeyPatch) -> None:
    assert engine.cost() == Cost("Redshift", "0.50 RPU-hours", 0.5 * 0.374, "$0.374 each")

    # Nobody has written down what it costs there.
    monkeypatch.setattr(engine, "_region", "eu-central-1")
    assert engine.cost() == Cost("Redshift", "0.50 RPU-hours")
