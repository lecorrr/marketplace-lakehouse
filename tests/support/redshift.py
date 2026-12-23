"""What Redshift would be told, run by DuckDB.

DuckDB is not Redshift. But it takes the same view as Redshift of how a moment, a time zone and a
day go together, where Trino has its own, so a slip in what is written for Redshift alone shows
here as another result, and without an account at AWS.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import duckdb
import sqlglot
from sqlglot import exp

from marketplace_lakehouse.lab import Lab

_ROOT = Path(__file__).resolve().parents[2]
_WAREHOUSE = _ROOT / "warehouse"


def compiled(target: Path, warehouse: str = "marketplace") -> dict[str, str]:
    """The SQL of every model by its name, with the schema, each after those it reads from."""
    subprocess.run(
        [
            _WAREHOUSE / ".venv" / "bin" / "python",
            _ROOT / "tests" / "support" / "compile_for_redshift.py",
            target,
        ],
        cwd=_WAREHOUSE,
        env=os.environ
        | {
            "DBT_PROFILES_DIR": str(_WAREHOUSE),
            "DBT_LOG_PATH": str(target),
            "MLH_WAREHOUSE": warehouse,
        },
        check=True,
    )
    nodes = json.loads((target / "manifest.json").read_text())["nodes"]
    models = {name: node for name, node in nodes.items() if node["resource_type"] == "model"}
    in_order: dict[str, str] = {}

    def add(name: str) -> None:
        if name not in models:
            return
        for parent in models[name]["depends_on"]["nodes"]:
            add(parent)
        model = models[name]
        file = target / "compiled" / "marketplace" / model["original_file_path"]
        in_order[f"{model['schema']}.{model['name']}"] = file.read_text()

    for name in models:
        add(name)
    return in_order


def unknown_functions(sql: str) -> set[str]:
    """Those that Redshift does not have, as far as sqlglot knows."""
    return {call.name for call in sqlglot.parse_one(sql, "redshift").find_all(exp.Anonymous)}


def run_in_duckdb(lab: Lab, models: dict[str, str]) -> dict[str, list[dict[str, Any]]]:
    """The rows of every model, made from the lake's history."""
    rows = {}
    with duckdb.connect() as connection:
        connection.execute(f"SET TimeZone = 'UTC'; ATTACH ':memory:' AS {lab.settings.warehouse}")
        connection.execute(f"USE {lab.settings.warehouse}")
        for schema in ("history", "prep", "marts"):
            connection.execute(f"CREATE SCHEMA {schema}")
        for table in lab.contracts:
            connection.register(
                "rows", lab.catalog.load_table(("history", table)).scan().to_arrow()
            )
            connection.execute(f"CREATE TABLE history.{table} AS SELECT * FROM rows")
            connection.unregister("rows")
        for name, sql in models.items():
            (translated,) = sqlglot.transpile(sql, "redshift", "duckdb")
            connection.execute(f"CREATE TABLE {name} AS {translated}")
            rows[name] = connection.sql(f"SELECT * FROM {name}").to_arrow_table().to_pylist()
    return rows
