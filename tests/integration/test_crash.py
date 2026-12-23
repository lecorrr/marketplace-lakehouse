"""Loads, builds and runs of dbt that are killed at any moment lose nothing and double nothing."""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import time
from collections import Counter
from datetime import date

import pyarrow as pa
import pytest

from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.history.build import build_history
from marketplace_lakehouse.history.tables import HISTORY, open_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration

DAYS = 12
RUNS_OF_DBT = 4


def start(variables: dict[str, str], command: str) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-m", "marketplace_lakehouse.cli", *command.split()],
        env=os.environ | variables,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )


def seconds_to_finish(variables: dict[str, str], command: str) -> float:
    started = time.monotonic()
    _, complaint = start(variables, command).communicate(timeout=180)
    assert complaint == b""
    return time.monotonic() - started


def killed_after(seconds: float, process: subprocess.Popen[bytes]) -> bool:
    """With everything it has started. False if it was faster."""
    time.sleep(seconds)
    os.killpg(process.pid, signal.SIGKILL)
    process.communicate()
    return process.returncode == -signal.SIGKILL


def test_what_was_killed_is_finished_the_next_time(lab: Lab, variables: dict[str, str]) -> None:
    lab.simulation.open(PROFILES["tiny"], seed=11, start=date(2026, 9, 23))
    lab.start_capture()
    commands = ("load", "build", "dbt run")
    usual = {command: seconds_to_finish(variables, command) for command in commands}

    luck = random.Random(11)  # noqa: S311  # picks moments, not secrets
    killed: Counter[str] = Counter()

    def kill(command: str) -> None:
        seconds = luck.uniform(0.3, 1.0) * usual[command]
        killed[command] += killed_after(seconds, start(variables, command))

    for _ in range(DAYS):
        lab.simulation.advance()
        kill("load")
        kill("build")
    seconds_to_finish(variables, "load")
    seconds_to_finish(variables, "build")
    for _ in range(RUNS_OF_DBT):
        kill("dbt run")
    seconds_to_finish(variables, "dbt run")
    assert min(killed["load"], killed["build"]) >= DAYS / 2
    assert killed["dbt run"] >= RUNS_OF_DBT / 2

    # Clicks and files that are missing or there twice would show here.
    assert [table for table in lab.compare_with_sources() if not table.equal] == []
    assert [check for check in lab.compare_with_truth() if not check.equal] == []
    assert lab.check_history().consistent
    for contract in lab.contracts.values():
        assert_loaded_once(lab, contract)
        # Made in a dozen steps, some of them twice, it is the same as made in one.
        build_history(lab.catalog, contract, lab.clock(), history="again")
        assert rows(lab, contract, HISTORY) == rows(lab, contract, "again")


def assert_loaded_once(lab: Lab, contract: TableContract) -> None:
    table = open_bronze(lab.catalog, contract)
    if contract.load == "changes":
        offsets = table.read("_offset")["_offset"].to_pylist()
        assert sorted(offsets) == list(range(len(offsets)))
    if contract.load == "incremental":
        loaded = table.read(contract.key, contract.changed_at).to_pylist()
        assert set(Counter(tuple(row.values()) for row in loaded).values()) <= {1}


def rows(lab: Lab, contract: TableContract, namespace: str) -> pa.Table:
    table = open_history(lab.catalog, contract, namespace).read()
    return table.sort_by([(name, "ascending") for name in table.column_names]).combine_chunks()
