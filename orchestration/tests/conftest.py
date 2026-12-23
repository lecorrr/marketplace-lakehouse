"""An Airflow of its own for the tests, with SQLite in a temporary folder, and a program in the
place of `mlh` that does what a test tells it to."""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

DAGS = Path(__file__).parents[1] / "dags"

# Airflow reads its settings while it is imported, and DAGs import what lies beside them.
_HOME = tempfile.TemporaryDirectory(prefix="airflow_")
os.environ |= {
    "AIRFLOW_HOME": _HOME.name,
    "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
    "AIRFLOW__API__BASE_URL": "http://airflow",
}
sys.path.insert(0, str(DAGS))

Install = Callable[[str], None]


@pytest.fixture(scope="session")
def database() -> Iterator[None]:
    from airflow import settings
    from airflow.utils.db import initdb

    initdb()
    yield
    # Airflow does it too when it ends, but not in a way that this engine likes.
    if settings.async_engine is not None:
        asyncio.run(settings.async_engine.dispose())


@pytest.fixture
def install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Install:
    """Puts a shell script where Airflow finds `mlh`."""
    programs = tmp_path / "bin"
    programs.mkdir()
    monkeypatch.setenv("PATH", f"{programs}:{os.environ['PATH']}")

    def install(script: str) -> None:
        (programs / "mlh").write_text(f"#!/bin/sh\n{script}\n")
        (programs / "mlh").chmod(0o700)

    return install
