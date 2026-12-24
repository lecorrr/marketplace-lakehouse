"""A stand-in for Athena, which exists only at AWS.

It answers to the part of Athena's API that dbt's adapter and the platform use. What runs the
statements is the caller's choice: in the tests with services it is Trino, which Athena is made
from, see athena_on_trino.py. What Athena is known to refuse is refused here before that. What
nobody has written down about Athena this cannot know, so it is a rehearsal and no proof.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from threading import Thread
from typing import Any
from uuid import uuid4

import sqlglot
from sqlglot import exp

# The functions that somebody has looked up in the documentation: Athena's, or that of the Trino it
# is made from. This Trino is a later one, and knows more.
_LOOKED_UP = (
    *(exp.And, exp.Or, exp.Case, exp.Cast, exp.Coalesce, exp.Greatest, exp.Least, exp.Round),
    *(exp.Count, exp.Sum, exp.Min, exp.Max),
    *(exp.RowNumber, exp.Lag, exp.Lead),
    *(exp.DateAdd, exp.Extract, exp.TimestampTrunc, exp.Hour, exp.Minute, exp.Second),
    # This is with_timezone().
    exp.Timestamp,
)
_LOOKED_UP_TOO = {"to_milliseconds"}
# https://docs.aws.amazon.com/athena/latest/ug/athena-supported-time-zones.html
_ZONES = {"UTC", "Europe/Kiev"}

_COMMENTS = re.compile(r"\A(?:\s*--[^\n]*\n|\s*/\*.*?\*/)+", re.DOTALL)


class Refused(Exception):
    """Athena does not run the statement, or it has failed. It says this as the reason."""


@dataclass(frozen=True)
class Answer:
    # Each has a name and a type, and all values are text.
    columns: Sequence[tuple[str, str]] = ()
    rows: Sequence[Sequence[str | None]] = ()
    # How many rows were written or deleted.
    changed: int | None = None
    bytes_read: int = 0


# Gets a statement and what stands for its question marks.
Run = Callable[[str, Sequence[str]], Answer]


def bare(sql: str) -> str:
    """Without the comments before a statement, and the semicolon after it."""
    return _COMMENTS.sub("", sql).strip().removesuffix(";").rstrip()


def objections(sql: str) -> set[str]:
    """What Athena would not take, or not as it is meant, as far as is known."""
    statements = [statement for statement in sqlglot.parse(sql, "athena") if statement]
    parts = (part for statement in statements for part in statement.walk())
    return {objection for part in parts if (objection := _objection_to(part))}


def _objection_to(part: exp.Expr) -> str | None:
    if isinstance(part, exp.Interval):
        return "an interval has whole milliseconds only"
    if isinstance(part, (exp.AtTimeZone, exp.Timestamp)):
        zone = part.args["zone"].name
        return None if zone in _ZONES else f"nobody has looked up the time zone {zone}"
    # sqlglot reads the branches of a CASE as IFs.
    branch = isinstance(part, exp.If) and isinstance(part.parent, exp.Case)
    if isinstance(part, exp.Func) and not isinstance(part, _LOOKED_UP) and not branch:
        name = part.name if isinstance(part, exp.Anonymous) else type(part).__name__
        return None if name in _LOOKED_UP_TOO else f"nobody has looked up {name}"
    return None


@dataclass
class _Execution:
    sql: str
    workgroup: str
    submitted: float
    state: str = "RUNNING"
    reason: str = ""
    answer: Answer = field(default_factory=Answer)

    @property
    def kind(self) -> tuple[str, str]:
        words = bare(self.sql).lower().split(maxsplit=2)
        if words[0] == "create":
            return "DDL", "CREATE_TABLE_AS_SELECT"
        if words[0] == "alter":
            return "DDL", "ALTER_TABLE_RENAME"
        return "DML", "SELECT" if words[0] == "with" else words[0].upper()

    def described(self, name: str) -> dict[str, Any]:
        kind, more = self.kind
        return {
            "QueryExecutionId": name,
            "Query": self.sql,
            "StatementType": kind,
            "SubstatementType": more,
            "WorkGroup": self.workgroup,
            "Status": {
                "State": self.state,
                "SubmissionDateTime": self.submitted,
                **({"StateChangeReason": self.reason} if self.reason else {}),
            },
            "Statistics": {"DataScannedInBytes": self.answer.bytes_read},
        }


class AthenaApi:
    def __init__(self, run: Run) -> None:
        self._run = run
        self._executions: dict[str, _Execution] = {}
        self.rows_a_page = 1000
        self.queries_a_page = 50
        self.now = time.time

    def __call__(self, operation: str, asked: dict[str, Any]) -> dict[str, Any]:
        """Raises a ValueError when Athena would not even begin."""
        answers = {
            "StartQueryExecution": self._start,
            "GetQueryExecution": self._get,
            "GetQueryResults": self._results,
            "ListQueryExecutions": self._list,
            "BatchGetQueryExecution": self._get_several,
        }
        return answers[operation](asked)

    def _start(self, asked: dict[str, Any]) -> dict[str, Any]:
        if asked["QueryExecutionContext"]["Catalog"].lower() != "awsdatacatalog":
            raise ValueError("there is no other catalog")
        name = str(uuid4())
        execution = _Execution(asked["QueryString"], asked["WorkGroup"], self.now())
        self._executions[name] = execution
        parameters = asked.get("ExecutionParameters", [])
        Thread(target=self._execute, args=(execution, parameters), daemon=True).start()
        return {"QueryExecutionId": name}

    def _execute(self, execution: _Execution, parameters: Sequence[str]) -> None:
        try:
            if said := objections(bare(execution.sql)) if execution.kind[0] == "DML" else set():
                raise Refused("; ".join(sorted(said)))
            execution.answer = self._run(execution.sql, parameters)
        except Refused as error:
            execution.reason = str(error)
            execution.state = "FAILED"
        else:
            execution.state = "SUCCEEDED"

    def _get(self, asked: dict[str, Any]) -> dict[str, Any]:
        name = asked["QueryExecutionId"]
        return {"QueryExecution": self._executions[name].described(name)}

    def _get_several(self, asked: dict[str, Any]) -> dict[str, Any]:
        names = asked["QueryExecutionIds"]
        if not 1 <= len(names) <= 50:
            raise ValueError("from 1 to 50 at once")
        return {"QueryExecutions": [self._executions[name].described(name) for name in names]}

    def _list(self, asked: dict[str, Any]) -> dict[str, Any]:
        newest_first = [
            name
            for name, execution in reversed(self._executions.items())
            if execution.workgroup == asked["WorkGroup"]
        ]
        return _page("QueryExecutionIds", newest_first, self.queries_a_page, asked)

    def _results(self, asked: dict[str, Any]) -> dict[str, Any]:
        execution = self._executions[asked["QueryExecutionId"]]
        if execution.state != "SUCCEEDED":
            raise ValueError(f"the query is {execution.state}")
        answer = execution.answer
        names = [name for name, _ in answer.columns]
        # The names of the columns are the first row.
        rows = [
            {"Data": [{} if value is None else {"VarCharValue": value} for value in row]}
            for row in [*([names] if names else []), *answer.rows]
        ]
        page = _page("Rows", rows, self.rows_a_page, asked)
        columns = [{"Name": name, "Type": kind} for name, kind in answer.columns]
        result = {"Rows": page.pop("Rows"), "ResultSetMetadata": {"ColumnInfo": columns}}
        changed = {} if answer.changed is None else {"UpdateCount": answer.changed}
        return {"ResultSet": result, **changed, **page}


def _page(what: str, things: Sequence[Any], size: int, asked: dict[str, Any]) -> dict[str, Any]:
    first = int(asked.get("NextToken", 0))
    more = {"NextToken": str(first + size)} if first + size < len(things) else {}
    return {what: things[first : first + size], **more}
