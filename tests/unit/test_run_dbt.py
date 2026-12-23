"""Starting dbt, with a program in its place that does what the test says."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

import pytest

from marketplace_lakehouse.dbt import forget_runs, run_dbt
from marketplace_lakehouse.errors import ConfigError

VARIABLES = {"MLH_DBT_TARGET": "trino", "MLH_WAREHOUSE": "lake", "MLH_TRINO_HOST": "somewhere"}


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr("marketplace_lakehouse.dbt._PROJECT", tmp_path)
    return tmp_path


def install(project: Path, script: str) -> None:
    dbt = project / ".venv" / "bin" / "dbt"
    dbt.parent.mkdir(parents=True)
    dbt.write_text(f"#!/bin/sh\n{script}\n")
    dbt.chmod(0o700)


def test_dbt_that_is_not_installed(project: Path) -> None:
    with pytest.raises(ConfigError, match="dbt is not installed: `make install` does it"):
        run_dbt(VARIABLES, ["build"])


def test_it_is_told_where_everything_is(project: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    told = (*VARIABLES, "DBT_TARGET_PATH", "DBT_USE_COLORS", "HOME")
    monkeypatch.setenv("HOME", "/home/somebody")
    install(project, "\n".join(['echo "$PWD $*" > told', *(f'echo "${n}" >> told' for n in told)]))

    assert run_dbt(VARIABLES, ["build", "--select", "a b"], quiet=True).well

    target = f"{project}/target/trino/lake"
    assert (project / "told").read_text().splitlines() == [
        f"{project} --quiet build --select a b",
        *("trino", "lake", "somewhere", target, "False", "/home/somebody"),
    ]


def test_results_are_counted_and_complaints_passed_on(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    results = [
        {"unique_id": "model.marketplace.a", "status": "success"},
        {"unique_id": "model.marketplace.b", "status": "success"},
        {"unique_id": "test.marketplace.c", "status": "fail"},
    ]
    (project / "results.json").write_text(json.dumps({"results": results}))
    results_to = '"$DBT_TARGET_PATH"/run_results.json'
    install(
        project,
        f'mkdir -p "$DBT_TARGET_PATH"\necho "INFO:a.library:as always" >&2\necho "$1" >&2\n'
        f"[ $1 = fail ] || cp results.json {results_to}\n[ $1 = build ]",
    )

    done = run_dbt(VARIABLES, ["build"])
    assert (done.well, capsys.readouterr().err) == (True, "")
    assert done.results == Counter({("model", "success"): 2, ("test", "fail"): 1})

    assert not run_dbt(VARIABLES, ["test"]).well
    assert capsys.readouterr().err == "test\n"

    # Without the results of the run before.
    assert run_dbt(VARIABLES, ["fail"]).results == Counter()
    forget_runs(VARIABLES)
    assert [*(project / "target" / "trino").iterdir()] == []
    forget_runs(VARIABLES)
