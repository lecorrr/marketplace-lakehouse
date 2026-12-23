"""The dbt project as a whole. Needs dbt, and no database."""

from __future__ import annotations

from pathlib import Path

from support.redshift import compiled, unknown_functions


def test_every_model_can_be_written_for_redshift(tmp_path: Path) -> None:
    models = compiled(tmp_path)

    assert len(models) > 20
    found = {name: unknown_functions(sql) for name, sql in models.items()}
    assert {name: functions for name, functions in found.items() if functions} == {}
    # That Trino's own functions would have been found.
    assert unknown_functions("SELECT with_timezone(a, 'UTC') FROM b") == {"with_timezone"}
