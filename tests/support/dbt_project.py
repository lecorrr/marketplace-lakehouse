"""dbt's project, for the tests that need no engine."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
WAREHOUSE = _ROOT / "warehouse"


def compiled(engine: str, target: Path) -> dict[str, str]:
    """What dbt would send to the engine: the SQL of every model and test by its name."""
    subprocess.run(
        [
            WAREHOUSE / ".venv" / "bin" / "python",
            _ROOT / "tests" / "support" / "compile_without.py",
            engine,
            target,
        ],
        cwd=WAREHOUSE,
        env=os.environ
        | {
            "DBT_PROFILES_DIR": str(WAREHOUSE),
            "DBT_LOG_PATH": str(target),
            "MLH_ATHENA_REGION": "eu-north-1",
        },
        check=True,
    )
    nodes = json.loads((target / "manifest.json").read_text())["nodes"].values()
    return {node["name"]: node["compiled_code"] for node in nodes}
