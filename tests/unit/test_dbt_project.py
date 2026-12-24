"""The dbt project as a whole. Needs dbt, and no database."""

from __future__ import annotations

from pathlib import Path
from types import ModuleType

import pytest
from support import athena, redshift
from support.dbt_project import compiled


@pytest.mark.parametrize("engine", [athena, redshift])
def test_everything_can_be_written_for_the_engines_on_aws(
    engine: ModuleType, tmp_path: Path
) -> None:
    statements = compiled(engine.__name__.rpartition(".")[2], tmp_path)

    assert len(statements) > 50
    found = {name: engine.objections(sql) for name, sql in statements.items()}
    assert {name: said for name, said in found.items() if said} == {}


@pytest.mark.parametrize(
    ("sql", "objection"),
    [
        ("SELECT max_by(a, b) FROM t", "nobody has looked up ArgMax"),
        ("SELECT json_scalar(a) FROM t", "nobody has looked up json_scalar"),
        ("SELECT a - INTERVAL '0.000001' SECOND FROM t", "an interval has whole milliseconds only"),
        (
            "SELECT a AT TIME ZONE 'Europe/Kyiv' FROM t",
            "nobody has looked up the time zone Europe/Kyiv",
        ),
        (
            "SELECT with_timezone(a, 'Europe/Kyiv') FROM t",
            "nobody has looked up the time zone Europe/Kyiv",
        ),
    ],
)
def test_what_athena_would_not_take_is_found(sql: str, objection: str) -> None:
    assert athena.objections(sql) == {objection}


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT to_milliseconds(a - b), CASE WHEN c THEN 1 ELSE 2 END FROM t",
        "SELECT CAST(with_timezone(a, 'Europe/Kiev') AT TIME ZONE 'UTC' AS timestamp(6)) FROM t",
        "DELETE FROM t WHERE day IN (SELECT CAST(a AS date) FROM u)",
    ],
)
def test_what_athena_takes_is_left_alone(sql: str) -> None:
    assert athena.objections(sql) == set()


@pytest.mark.parametrize(
    ("sql", "objection"),
    [
        ("SELECT with_timezone(a, 'UTC') FROM t", "nobody has looked up with_timezone"),
        ("SELECT max_by(a, b) FROM t", "nobody has looked up ArgMax"),
        ("SELECT if(a, 1, 2) FROM t", "nobody has looked up If"),
        ("SELECT r.percent FROM rates AS r", "percent is a reserved word"),
        ("SELECT a <= INTERVAL '30' MINUTE FROM t", "it is not said what becomes of an interval"),
        (
            "SELECT CAST(a AT TIME ZONE 'Europe/Kiev' AS date) FROM t",
            "a time without a zone is taken for one of the zone that is named",
        ),
        ("SELECT count(*) FILTER (WHERE a) FROM t", "there is no FILTER"),
        ("SELECT lag(a, 1, 0) OVER (ORDER BY b) FROM t", "LAG and LEAD take no default"),
        (
            "SELECT last_value(a IGNORE NULLS) OVER (ORDER BY b) FROM t",
            "an aggregate over an ordered window needs its frame",
        ),
    ],
)
def test_what_redshift_would_not_take_is_found(sql: str, objection: str) -> None:
    assert redshift.objections(sql) == {objection}


@pytest.mark.parametrize(
    "sql",
    [
        'SELECT "percent", CASE WHEN a THEN 1 ELSE 2 END FROM t',
        "SELECT sum(a) OVER (), lag(a) OVER (ORDER BY b) FROM t",
        "SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
    ],
)
def test_what_redshift_takes_is_left_alone(sql: str) -> None:
    assert redshift.objections(sql) == set()
