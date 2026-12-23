"""A stand-in for Redshift, which exists only at AWS and has no edition for a desktop.

dbt and the platform talk to it as they would to Redshift, dbt with its real adapter. Every
statement is translated by sqlglot and run by DuckDB, on the tables that the lake has in Glue. It
refuses what Redshift is known to refuse, and shows it the lake's tables the way Redshift does. What
nobody has written down about Redshift it cannot know, so this is a rehearsal and no proof.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from multiprocessing import AuthenticationError
from multiprocessing.connection import Connection, Listener
from pathlib import Path
from threading import Lock, Thread

import duckdb
import pyarrow as pa
import sqlglot
from sqlglot import exp
from sqlglot.generators.redshift import RedshiftGenerator

from marketplace_lakehouse.lake.aws import GlueLake

_ROOT = Path(__file__).resolve().parents[2]
_WAREHOUSE = _ROOT / "warehouse"

_EXTERNAL_SCHEMA = re.compile(
    r"^CREATE EXTERNAL SCHEMA IF NOT EXISTS (\w+) FROM DATA CATALOG DATABASE '(\w+)' "
    r"IAM_ROLE 'arn:aws:iam::\d{12}:role/[\w-]+'$"
)
_BORDER = re.compile(r"^(?:/\*.*\*/)?\s*(BEGIN|COMMIT|ROLLBACK)\s*;?$", re.DOTALL)
# dbt asks three of Redshift's own tables for a relation's columns, and here one has them all.
_COLUMNS = """
SELECT column_name, data_type, character_maximum_length, numeric_precision, numeric_scale
FROM information_schema.columns
WHERE table_name = ? AND (table_schema = ? OR ? = '')
ORDER BY ordinal_position
"""


# The functions that somebody has looked up in Redshift's documentation. sqlglot also knows those of
# other engines, and takes them for Redshift's without a word.
_LOOKED_UP = (
    *(exp.And, exp.Or, exp.Case, exp.Cast, exp.Coalesce, exp.Greatest, exp.Least, exp.Round),
    *(exp.Count, exp.Sum, exp.Min, exp.Max),
    *(exp.RowNumber, exp.Lag, exp.Lead, exp.FirstValue, exp.LastValue),
    *(exp.ConvertTimezone, exp.Extract, exp.TimestampTrunc, exp.TsOrDsAdd, exp.TsOrDsDiff),
)
_NOT_TAKEN: dict[type, str] = {
    exp.AtTimeZone: "a time without a zone is taken for one of the zone that is named",
    exp.Filter: "there is no FILTER",
    exp.Interval: "it is not said what becomes of an interval",
}


class Refused(Exception):
    """Something that Redshift does not take."""


def objections(sql: str) -> set[str]:
    """What Redshift would not take, as far as its documentation says."""
    statements = [statement for statement in sqlglot.parse(sql, "redshift") if statement]
    parts = (part for statement in statements for part in statement.walk())
    return {objection for part in parts if (objection := _objection_to(part))}


def _objection_to(part: exp.Expr) -> str | None:
    if isinstance(part, exp.Identifier):
        reserved = not part.quoted and part.name.lower() in RedshiftGenerator.RESERVED_KEYWORDS
        return f"{part.name} is a reserved word" if reserved else None
    if isinstance(part, exp.Window):
        return _objection_to_window(part)
    # sqlglot reads the branches of a CASE as IFs, which Redshift does not have otherwise.
    branch = isinstance(part, exp.If) and isinstance(part.parent, exp.Case)
    if isinstance(part, exp.Func) and not isinstance(part, _LOOKED_UP) and not branch:
        return f"nobody has looked up {part.name or type(part).__name__}"
    return _NOT_TAKEN.get(type(part))


def _objection_to_window(window: exp.Window) -> str | None:
    function = window.this
    while isinstance(function, (exp.IgnoreNulls, exp.RespectNulls)):
        function = function.this
    if isinstance(function, (exp.Lag, exp.Lead)):
        return "LAG and LEAD take no default" if function.args.get("default") else None
    ordered, frame = window.args.get("order"), window.args.get("spec")
    if isinstance(function, exp.AggFunc) and ordered and not frame:
        return "an aggregate over an ordered window needs its frame"
    return None


class StandIn:
    def __init__(self, lake: GlueLake, database: str, *, with_zones: bool = False) -> None:
        """AWS says in one place that Redshift shows the lake's times without their zone, and in
        another that it shows them with it. Everything has to come out right either way."""
        self._lake = lake
        self._with_zones = with_zones
        self._database = duckdb.connect()
        self._begin = f"ATTACH IF NOT EXISTS ':memory:' AS {database}; USE {database}"
        self._database.execute(self._begin)
        # One of Redshift's own tables: half an hour of an RPU.
        self._database.execute("CREATE TABLE sys_serverless_usage AS SELECT 1800 charged_seconds")
        # The external schemas, and which state of each of their tables is here.
        self._external: dict[str, str] = {}
        self._here: dict[str, str] = {}
        self._copying = Lock()

    @contextmanager
    def listening(self, password: str) -> Iterator[int]:
        """Yields the port."""
        with Listener(("127.0.0.1", 0), authkey=password.encode()) as listener:
            Thread(target=self._listen, args=(listener,), daemon=True).start()
            yield listener.address[1]

    def _listen(self, listener: Listener) -> None:
        while True:
            try:
                line = listener.accept()
            except (AuthenticationError, EOFError, ConnectionError):
                # Somebody only wanted to know whether anybody is there, or has a wrong password.
                continue
            except OSError:
                return
            Thread(target=self._answer, args=(line,), daemon=True).start()

    def _answer(self, line: Connection) -> None:
        self._look_at_the_lake()
        with line, self._database.cursor() as cursor:
            cursor.execute(f"{self._begin}; SET TimeZone = 'UTC'")
            in_transaction = False
            while True:
                try:
                    sql, parameters = line.recv()
                except (EOFError, ConnectionError):
                    return
                try:
                    if border := _BORDER.search(sql):
                        # To begin twice, or to end what has not begun, is only worth a warning.
                        begins = border[1] == "BEGIN"
                        if begins != in_transaction:
                            cursor.execute(border[1])
                        in_transaction = begins
                        line.send(({}, [], []))
                        continue
                    names, rows = self._run(cursor, sql, parameters)
                except (Refused, duckdb.Error, sqlglot.ParseError) as error:
                    gone = isinstance(error, duckdb.CatalogException) and "not exist" in str(error)
                    line.send(({"C": "42P01" if gone else "XX000", "M": str(error)}, [], []))
                else:
                    line.send(({}, names, rows))

    def _run(
        self, cursor: duckdb.DuckDBPyConnection, sql: str, parameters: Sequence[object]
    ) -> tuple[list[str], list[tuple[object, ...]]]:
        if schema := _EXTERNAL_SCHEMA.match(sql):
            self._external[schema[1]] = schema[2]
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema[1]}")
            self._look_at_the_lake()
            return [], []
        if "pg_get_late_binding_view_cols" in sql:
            (table,) = {*re.findall(r"table_name = '(\w+)'", sql)}
            schema_name = "".join({*re.findall(r"table_schema = '(\w+)'", sql)})
            translated, parameters = _COLUMNS, (table, schema_name, schema_name)
        elif "pg_rewrite" in sql:
            # Which views would be gone with a table they read. The project has none.
            return [
                "dependent_schema",
                "dependent_name",
                "referenced_schema",
                "referenced_name",
            ], []
        elif "pg_backend_pid" in sql:
            translated = "SELECT 1"
        elif "information_schema" in sql or "pg_namespace" in sql:
            translated = sql
        else:
            if objections_ := objections(sql):
                raise Refused("; ".join(sorted(objections_)))
            translated = self._translated(sql)
        answer = cursor.sql(translated, params=parameters or None)
        if answer is None:
            return [], []
        found = answer.to_arrow_table()
        rows = zip(*(column.to_pylist() for column in found.columns), strict=True)
        return found.column_names, [*rows]

    def _translated(self, sql: str) -> str:
        statements = []
        for statement in sqlglot.parse(sql, "redshift"):
            if statement is None:
                continue
            if isinstance(statement, exp.Create) and statement.kind == "VIEW":
                external = any(t.db in self._external for t in statement.find_all(exp.Table))
                if external and not statement.args.get("no_schema_binding"):
                    raise Refused("External tables are not supported in views")
                statement.set("no_schema_binding", None)
            statements.append(statement.sql("duckdb"))
        return ";\n".join(statements)

    def _look_at_the_lake(self) -> None:
        """Redshift reads the tables of an external schema where they are. Here they are copied
        whenever somebody connects, if they are not what they were."""
        with self._copying, self._database.cursor() as cursor:
            cursor.execute(self._begin)
            for schema, database in self._external.items():
                for known in self._lake.glue.get_tables(DatabaseName=database)["TableList"]:
                    name, state = known["Name"], known["Parameters"]["metadata_location"]
                    if self._here.get(f"{schema}.{name}") == state:
                        continue
                    rows = self._lake.load_table((database, name)).scan().to_arrow()
                    if not self._with_zones:
                        rows = rows.cast(pa.schema([_without_zone(field) for field in rows.schema]))
                    cursor.register("rows", rows)
                    cursor.execute(f"CREATE OR REPLACE TABLE {schema}.{name} AS SELECT * FROM rows")
                    self._here[f"{schema}.{name}"] = state


def _without_zone(field: pa.Field) -> pa.Field:
    return field.with_type(pa.timestamp("us")) if pa.types.is_timestamp(field.type) else field


def compiled(target: Path) -> dict[str, str]:
    """What dbt would send to Redshift: the SQL of every model and test by its name."""
    subprocess.run(
        [
            _WAREHOUSE / ".venv" / "bin" / "python",
            _ROOT / "tests" / "support" / "compile_for_redshift.py",
            target,
        ],
        cwd=_WAREHOUSE,
        env=os.environ | {"DBT_PROFILES_DIR": str(_WAREHOUSE), "DBT_LOG_PATH": str(target)},
        check=True,
    )
    nodes = json.loads((target / "manifest.json").read_text())["nodes"].values()
    return {node["name"]: node["compiled_code"] for node in nodes}
