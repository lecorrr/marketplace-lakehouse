"""Loads that are killed at any moment lose nothing and double nothing."""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import time
from collections import Counter
from datetime import date

import pytest

from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.bronze import open_bronze
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration

KILLS = 12


def start_load(variables: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, "-m", "marketplace_lakehouse.cli", "load"],
        env=os.environ | variables,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )


def test_a_killed_load_is_finished_by_the_next_one(lab: Lab, variables: dict[str, str]) -> None:
    lab.simulation.open(PROFILES["tiny"], seed=11, start=date(2026, 9, 23))
    lab.start_capture()
    started = time.monotonic()
    _, complaint = start_load(variables).communicate(timeout=120)
    assert complaint == b""
    usual_seconds = time.monotonic() - started

    luck = random.Random(11)  # noqa: S311  # picks moments, not secrets
    killed = 0
    for _ in range(KILLS):
        lab.simulation.advance()
        load = start_load(variables)
        time.sleep(luck.uniform(0.3, 1.0) * usual_seconds)
        load.send_signal(signal.SIGKILL)
        load.communicate()
        killed += load.returncode == -signal.SIGKILL
    assert killed >= KILLS / 2

    _, complaint = start_load(variables).communicate(timeout=120)

    assert complaint == b""
    # Clicks and files that are missing or there twice would show here.
    assert [table for table in lab.compare_with_sources() if not table.equal] == []
    assert [check for check in lab.compare_with_truth() if not check.equal] == []
    for contract in lab.contracts.values():
        table = open_bronze(lab.catalog, contract)
        if contract.load == "changes":
            offsets = table.read("_offset")["_offset"].to_pylist()
            assert sorted(offsets) == list(range(len(offsets)))
        if contract.load == "incremental":
            rows = table.read(contract.key, contract.changed_at).to_pylist()
            versions = Counter(tuple(row.values()) for row in rows)
            assert set(versions.values()) <= {1}
