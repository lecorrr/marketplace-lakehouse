"""Running dbt on the models in `warehouse`, with this project's settings.

dbt has an environment of its own, because it holds back packages that are used here too.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import ConfigError

_PROJECT = Path(__file__).resolve().parents[2] / "warehouse"


@dataclass(frozen=True)
class DbtRun:
    well: bool
    # How many of each kind of node ended how, such as ("model", "success").
    results: Counter[tuple[str, str]]


def run_dbt(settings: Settings, arguments: Sequence[str], *, quiet: bool = False) -> DbtRun:
    """dbt's own output goes to the terminal, or if `quiet` only what went wrong."""
    dbt = _PROJECT / ".venv" / "bin" / "dbt"
    if not dbt.exists():
        raise ConfigError("dbt is not installed: `make install` does it")
    output = _output(settings)
    results = output / "run_results.json"
    results.unlink(missing_ok=True)
    finished = subprocess.run(  # noqa: S603  # whoever can start this can start dbt too
        [dbt, *(["--quiet"] if quiet else []), *arguments],
        stderr=subprocess.PIPE,
        text=True,
        cwd=_PROJECT,
        env=os.environ
        | {
            "DBT_PROFILES_DIR": str(_PROJECT),
            "DBT_TARGET_PATH": str(output),
            "DBT_LOG_PATH": str(output),
            # In a file or in Airflow's log the codes for colours are only in the way.
            "DBT_USE_COLORS": str(sys.stdout.isatty()),
            "MLH_TRINO_HOST": settings.trino_host,
            "MLH_TRINO_PORT": str(settings.trino_port),
            "MLH_WAREHOUSE": settings.warehouse,
        },
        check=False,
    )
    well = finished.returncode == 0
    if not well:
        # dbt itself writes to the standard output. This is from the libraries it uses, and what is
        # only for information they say every time.
        lines = finished.stderr.splitlines(keepends=True)
        sys.stderr.writelines(line for line in lines if not line.startswith("INFO:"))
    return DbtRun(well, _results(results))


def forget_runs(settings: Settings) -> None:
    """Deletes what dbt has written about its runs."""
    shutil.rmtree(_output(settings), ignore_errors=True)


def _output(settings: Settings) -> Path:
    """Every warehouse has a folder of its own: dbt keeps there what it has understood of the
    project, and that depends on the settings."""
    return _PROJECT / "target" / settings.warehouse


def _results(file: Path) -> Counter[tuple[str, str]]:
    if not file.exists():
        return Counter()
    return Counter(
        (result["unique_id"].split(".")[0], result["status"])
        for result in json.loads(file.read_text("utf-8"))["results"]
    )
