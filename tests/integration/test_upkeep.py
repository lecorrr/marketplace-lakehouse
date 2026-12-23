"""Files are merged and snapshots forgotten, and nothing that the lake says changes."""

from __future__ import annotations

from collections import Counter
from datetime import date, timedelta

import pyarrow as pa
import pytest

from marketplace_lakehouse.history.build import NOTES
from marketplace_lakehouse.lab import Failed, Lab
from marketplace_lakehouse.lake.bronze import UNFINISHED, bronze_tables, open_bronze
from marketplace_lakehouse.lake.tables import LakeTable
from marketplace_lakehouse.lake.trino import Trino
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration

DAYS = 4
# Of the rows that dbt adds in one of its runs some take the place of others.
RUNS_OF_DBT = 2

Rows = Counter[tuple[object, ...]]


def play(lab: Lab, days: int) -> None:
    """With a run of dbt at the end."""
    for _ in range(days):
        play_a_day(lab)
    assert lab.run_dbt("run", quiet=True).well


def play_a_day(lab: Lab) -> None:
    lab.simulation.advance()
    for result in [*lab.load(), *lab.build()]:
        assert not isinstance(result, Failed), result


def tables(lab: Lab) -> list[str]:
    spaces = lab.catalog.list_namespaces()
    return [".".join(name) for space in spaces for name in lab.catalog.list_tables(space)]


def everything(lab: Lab) -> dict[str, Rows]:
    """Read as the platform does it: what dbt has made through Trino, and its own tables not."""
    found = {}
    for name in tables(lab):
        if name.startswith(("prep.", "marts.")):
            rows = [tuple(row.values()) for row in lab.engine.query(f"SELECT * FROM {name}")]
        else:
            own = LakeTable.existing(lab.catalog, name).read()
            rows = [*zip(*(column.to_pylist() for column in own.columns), strict=True)]
        found[name] = Counter(rows)
    return found


def tidied(lab: Lab) -> list[str]:
    names = []
    for result in lab.upkeep(keep=timedelta(0)):
        assert not isinstance(result, Failed), result
        # None if the table has never had a row.
        assert result.after.snapshots <= 1
        assert result.after.files <= result.before.files
        names.append(result.table)
    return names


def test_no_row_and_no_position_changes(lab: Lab) -> None:
    lab.simulation.open(PROFILES["tiny"], seed=5, start=date(2026, 9, 23))
    lab.start_capture()
    for _ in range(RUNS_OF_DBT):
        play(lab, DAYS // RUNS_OF_DBT)
    before = everything(lab)
    files = {name: len(_files(lab, name)) for name in before}
    commits = {name: _commits(lab, name) for name in lab.contracts}
    assert len(commits["offers"]) == DAYS

    assert tidied(lab) == sorted(before)

    assert everything(lab) == before
    # What was loaded on four days is in one file now, and can still be told apart.
    assert (files["bronze.offers"], len(_files(lab, "bronze.offers"))) == (DAYS, 1)
    assert {name: _commits(lab, name) for name in lab.contracts} == commits
    assert lab.behind() == []
    # Everything is in its place already, so there is nothing to write.
    kept = {name: _files(lab, name) for name in before}
    tidied(lab)
    assert {name: _files(lab, name) for name in before} == kept


def test_loads_builds_and_dbt_go_on_from_there(lab: Lab) -> None:
    assert [
        result.rows for result in lab.load(["storefront"]) if not isinstance(result, Failed)
    ] == [0]
    play(lab, 2)

    checks = lab.compare_with_truth()
    assert len({check.known_at for check in checks}) == DAYS + 2
    assert [check for check in checks if not check.equal] == []
    assert [table for table in lab.compare_with_sources() if not table.equal] == []
    assert lab.check_history().consistent


def test_a_table_in_the_middle_of_a_load_is_left_alone(lab: Lab) -> None:
    offers = open_bronze(lab.catalog, lab.contracts["offers"])
    schema = offers.read().schema
    nothing = pa.schema([field for field in schema if field.name != "_loaded_at"]).empty_table()
    offers.append([nothing], {UNFINISHED: "true"})
    notes = [*open_bronze(lab.catalog, lab.contracts["offers"]).notes()]

    names = tidied(lab)

    assert {*tables(lab)} - {*names} == {"bronze.offers"}
    assert [*open_bronze(lab.catalog, lab.contracts["offers"]).notes()] == notes


def test_one_table_that_fails_does_not_keep_the_others_from_it(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    play_a_day(lab)
    trino = lab.engine
    assert isinstance(trino, Trino)
    query = trino.query

    def refused(sql: str, *arguments: object, **session: str) -> list[dict[str, object]]:
        if '"history"."orders"' in sql:
            raise OSError("somebody else is writing")
        return query(sql, *arguments, **session)  # type: ignore[arg-type]

    monkeypatch.setattr(trino, "query", refused)

    results = [*lab.upkeep(keep=timedelta(days=7))]

    (failed,) = (result for result in results if isinstance(result, Failed))
    assert failed.what == "history.orders"
    assert len(results) == len(tables(lab))
    # Every snapshot is younger than a week.
    assert max(r.after.snapshots for r in results if not isinstance(r, Failed)) > 1
    assert all(
        any(name in note for note in LakeTable.existing(lab.catalog, "history.orders").notes())
        for name in NOTES
    )


def _files(lab: Lab, name: str) -> set[str]:
    return {task.file.file_path for task in lab.catalog.load_table(name).scan().plan_files()}


def _commits(lab: Lab, name: str) -> dict[int, int]:
    return {
        stamp: rows
        for part in bronze_tables(lab.catalog, lab.contracts[name])
        for stamp, rows in part.stamps_after(None).items()
    }
