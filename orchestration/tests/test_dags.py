"""The DAGs as Airflow reads them."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from airflow.dag_processing.dagbag import BundleDagBag
from conftest import DAGS
from lakehouse.command import Mlh
from lakehouse.days import last_day

# The platform's environment, and what is asked there. With `--help` the command looks at its other
# arguments, explains itself and does nothing.
PLATFORM = Path(__file__).parents[2] / ".venv" / "bin" / "python"
KNOWN = """
import json, sys
from marketplace_lakehouse.cli import main

for command in json.load(sys.stdin):
    try:
        main([*command.split(), "--help"])
    except SystemExit as end:
        if end.code:
            sys.exit(f"mlh does not know: {command}")
"""


@pytest.fixture(scope="module")
def dags(database: None) -> dict[str, Any]:
    bag = BundleDagBag(dag_folder=DAGS, bundle_path=DAGS, bundle_name="dags-folder")
    assert bag.import_errors == {}
    return dict(bag.dags)


def test_there_are_two(dags: dict[str, Any]) -> None:
    assert {*dags} == {"marketplace", "rebuild"}


@pytest.mark.parametrize("name", ["marketplace", "rebuild"])
def test_nothing_waits_for_ever_and_every_failure_is_told(dags: dict[str, Any], name: str) -> None:
    dag = dags[name]

    assert dag.max_active_runs == 1
    assert dag.has_on_failure_callback
    watcher = dag.get_task("nothing_has_failed")
    for task in dag.tasks:
        if task is watcher:
            continue
        assert task.execution_timeout, task
        assert task.on_failure_callback, task
        assert watcher in task.downstream_list, task
        assert task.doc_md.startswith("First: "), task


@pytest.mark.parametrize("name", ["marketplace", "rebuild"])
def test_every_command_is_one_that_mlh_knows(dags: dict[str, Any], name: str) -> None:
    run = SimpleNamespace(run_after=datetime(2026, 9, 23, 21, tzinfo=UTC))
    context: Any = {"last_day": last_day, "dag_run": run, "params": {"tables": ["offers"]}}
    commands = [
        task.render_template(task.arguments, context, task.get_template_env())
        for task in dags[name].tasks
        if isinstance(task, Mlh)
    ]
    assert len(commands) > 3
    # What comes after `dbt` is for dbt.
    asked = json.dumps(["dbt" if text.startswith("dbt ") else text for text in commands])

    answer = subprocess.run(
        [PLATFORM, "-c", KNOWN], input=asked, capture_output=True, text=True, check=False
    )

    assert answer.returncode == 0, answer.stderr
