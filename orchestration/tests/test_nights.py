"""Whole nights, with everything of Airflow's but the scheduler."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pendulum
import pytest
from conftest import Install
from lakehouse.days import last_day
from marketplace import SOURCES, dag

pytestmark = pytest.mark.usefixtures("database")

LOADS, BUILDS = ({f"{verb}_{source}" for source in SOURCES} for verb in ("load", "build"))
WATCHER = "nothing_has_failed"
ON_SUNDAYS = {"check_source", "check_history", "upkeep"}
CHECKS = {f"check_{what}" for what in ("contracts", "rejected", "freshness", "volumes", "truth")}

# A shop's day and the midnight after it.
WEDNESDAY, SUNDAY = (datetime(2026, 9, day, 21, tzinfo=UTC) for day in (23, 27))


@dataclass
class Night:
    state: str
    tasks: dict[str, str]
    reasons: dict[str, str]
    commands: list[str]


@pytest.fixture
def run(install: Install, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    def run(midnight: datetime, *failing: str) -> Night:
        told = tmp_path / "commands"
        fails = " ".join(f'"{command}"*) echo "{command} says no"; exit 1;;' for command in failing)
        install(f'echo "$*" >> {told}\ncase "$*" in {fails} *) ;; esac')
        for task in dag.tasks:
            monkeypatch.setattr(task, "retries", 0)
        result = dag.test(run_after=midnight, logical_date=midnight)
        tasks = {task.task_id: task for task in result.get_task_instances()}
        return Night(
            str(result.state),
            {name: str(task.state) for name, task in tasks.items()},
            {n: r for n, t in tasks.items() if (r := t.xcom_pull(task_ids=n, key="reason"))},
            told.read_text().splitlines(),
        )

    return run


def ending(night: Night, state: str) -> set[str]:
    return {task for task, its_state in night.tasks.items() if its_state == state}


def test_a_good_night(run: Any) -> None:
    night = run(WEDNESDAY)

    assert night.state == "success"
    assert ending(night, "skipped") == {*ON_SUNDAYS, WATCHER}
    assert ending(night, "success") == {*("play_the_day", *LOADS, *BUILDS, "warehouse", *CHECKS)}
    # Everything in its order.
    done = night.commands
    assert done[0] == "advance --to 2026-09-23"
    for source in SOURCES:
        assert done.index(f"load {source}") < done.index(f"build {source}")
        assert done.index(f"build {source}") < done.index("dbt build")
    assert {*done[done.index("dbt build") + 1 :]} == {c.replace("_", " ") for c in CHECKS}


def test_on_sundays_there_is_more_to_do(run: Any) -> None:
    night = run(SUNDAY)

    assert night.commands[0] == "advance --to 2026-09-27"
    assert ending(night, "skipped") == {WATCHER}
    assert {*night.commands} > {"check source", "check history", "upkeep"}


def test_a_source_that_is_down_does_not_keep_the_others_out(run: Any) -> None:
    night = run(WEDNESDAY, "load storefront")

    assert night.state == "failed"
    assert ending(night, "failed") == {"load_storefront", WATCHER}
    assert ending(night, "upstream_failed") == {"build_storefront"}
    assert night.reasons == {"load_storefront": "load storefront says no"}
    assert "dbt build" in night.commands
    assert night.tasks["check_volumes"] == "success"


def test_without_anything_new_the_warehouse_stays_as_it_is(run: Any) -> None:
    night = run(WEDNESDAY, "load")

    assert night.state == "failed"
    assert ending(night, "failed") == {*LOADS, WATCHER}
    assert night.tasks["warehouse"] == "upstream_failed"
    assert not [command for command in night.commands if command.startswith(("dbt", "check"))]


def test_a_check_that_says_no_fails_the_night(run: Any) -> None:
    night = run(WEDNESDAY, "check truth", "check volumes")

    assert night.state == "failed"
    assert ending(night, "failed") == {"check_truth", "check_volumes", WATCHER}
    assert night.reasons["check_truth"] == "check truth says no"


@pytest.mark.parametrize(
    ("midnight", "day"),
    [
        ("2026-09-24", date(2026, 9, 23)),
        # On these days the clocks are changed: they have 25 hours and 23.
        ("2026-10-26", date(2026, 10, 25)),
        ("2027-03-29", date(2027, 3, 28)),
        ("2026-12-23T13:05", date(2026, 12, 22)),
    ],
)
def test_the_last_day_that_is_over(midnight: str, day: date) -> None:
    moment = pendulum.parse(midnight, tz="Europe/Kyiv")

    assert isinstance(moment, datetime)
    assert last_day(moment.astimezone(UTC)) == day
