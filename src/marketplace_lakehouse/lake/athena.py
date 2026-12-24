"""Amazon Athena: SQL over a lake on AWS, for dbt and for questions about its tables.

There is no server to it. It finds the lake's tables in Glue, and works with the rights of whoever
asks. What dbt makes with it, the schemas `prep` and `marts`, are tables of the lake too.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import cached_property
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

import boto3

from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.place import Cost
from marketplace_lakehouse.lake.role import keys_of

if TYPE_CHECKING:
    from types_boto3_athena.client import AthenaClient
    from types_boto3_athena.type_defs import (
        QueryExecutionStatusTypeDef,
        QueryExecutionTypeDef,
        StartQueryExecutionInputTypeDef,
    )

# What Glue is called in Athena's SQL.
_CATALOG = "awsdatacatalog"
_NO_SUCH = ("TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND")

# In December 2026, by https://aws.amazon.com/athena/pricing. What a query has read is counted in
# whole megabytes, and as ten at least.
_USD_PER_TB = 5
_LEAST_MB = 10


class Athena:
    def __init__(
        self, region: str, bucket: str, workgroup: str, in_role: Callable[[], boto3.Session]
    ) -> None:
        """`in_role` begins a session in the platform's role."""
        self._region = region
        self._bucket = bucket
        self._workgroup = workgroup
        self._in_role = in_role

    def prepare(self) -> None:
        """There is nothing to show it: what is in Glue it sees."""

    def forget(self) -> None:
        """It keeps nothing for itself."""

    def query(self, sql: str, parameters: Sequence[object] = ()) -> list[dict[str, Any]]:
        asked: StartQueryExecutionInputTypeDef = {
            "QueryString": sql,
            "QueryExecutionContext": {"Catalog": _CATALOG},
            "WorkGroup": self._workgroup,
        }
        if parameters:
            # An empty list is not allowed.
            asked["ExecutionParameters"] = [_written(value) for value in parameters]
        execution = self._client.start_query_execution(**asked)["QueryExecutionId"]
        self._wait_for(execution)
        return list(self._rows_of(execution))

    def for_dbt(self) -> dict[str, str]:
        # They last for an hour from now. dbt could not renew them.
        key, secret, token = keys_of(self._in_role())
        return {
            "MLH_DBT_TARGET": "athena",
            "MLH_WAREHOUSE": self._workgroup,
            "MLH_ATHENA_REGION": self._region,
            "MLH_ATHENA_TABLES": f"s3://{self._bucket}",
            # Under the names by which everything that speaks to AWS finds them. In its profile dbt
            # would read the whole project anew whenever they change.
            "AWS_ACCESS_KEY_ID": key,
            "AWS_SECRET_ACCESS_KEY": secret,
            "AWS_SESSION_TOKEN": token,
            # The rules they are about do not depend on the engine, and here each of them would
            # take its time and be paid for.
            "DBT_EXCLUDE_RESOURCE_TYPES": "unit_test",
        }

    def cost(self) -> Cost:
        """At most: AWS does not say whether a query that reads nothing counts too."""
        counted = [_megabytes(query) for query in self._queries(timedelta(days=7))]
        paid = [megabytes for megabytes in counted if megabytes]
        gigabytes = sum(paid) / 1000
        used = f"{len(paid):,} queries, counted as {gigabytes:.2f} GB"
        return Cost("Athena", used, gigabytes / 1000 * _USD_PER_TB, f"${_USD_PER_TB} a TB")

    @cached_property
    def _client(self) -> AthenaClient:
        client: AthenaClient = self._in_role().client("athena")
        return client

    def _wait_for(self, execution: str) -> None:
        """Athena itself ends a query that takes longer than half an hour."""
        pause = 0.1
        while True:
            found = self._client.get_query_execution(QueryExecutionId=execution)
            status = found["QueryExecution"]["Status"]
            if status["State"] == "SUCCEEDED":
                return
            if status["State"] in ("FAILED", "CANCELLED"):
                raise _explained(status)
            time.sleep(pause)
            pause = min(2 * pause, 1)

    def _rows_of(self, execution: str) -> Iterator[dict[str, Any]]:
        pages = self._client.get_paginator("get_query_results").paginate(QueryExecutionId=execution)
        for number, page in enumerate(pages):
            columns = page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
            rows = page["ResultSet"]["Rows"]
            # The very first row has the names of the columns.
            for row in rows if number else rows[1:]:
                yield {
                    column["Name"]: _read(column["Type"], value.get("VarCharValue"))
                    for column, value in zip(columns, row["Data"], strict=True)
                }

    def _queries(self, within: timedelta) -> Iterator[QueryExecutionTypeDef]:
        """The newest come first."""
        since = datetime.now(UTC) - within
        listed = self._client.get_paginator("list_query_executions")
        for page in listed.paginate(WorkGroup=self._workgroup):
            if not page["QueryExecutionIds"]:
                return
            queries = self._client.batch_get_query_execution(
                QueryExecutionIds=page["QueryExecutionIds"]
            )["QueryExecutions"]
            recent = [q for q in queries if q["Status"]["SubmissionDateTime"] >= since]
            yield from recent
            if len(recent) < len(queries):
                return


def _megabytes(query: QueryExecutionTypeDef) -> int:
    """What it counts for. Only what reads data is paid for, and not when it has failed."""
    reads = "SELECT" in query.get("SubstatementType", "") or query.get("StatementType") == "DML"
    if not reads or query["Status"]["State"] == "FAILED":
        return 0
    read = query.get("Statistics", {}).get("DataScannedInBytes", 0)
    return max(_LEAST_MB, math.ceil(read / 1_000_000))


def _explained(status: QueryExecutionStatusTypeDef) -> LakeError:
    reason = status.get("StateChangeReason", status["State"])
    if reason.startswith(_NO_SUCH):
        return LakeError(f"{reason}. `mlh --aws dbt build` makes the warehouse's tables")
    return LakeError(f"Athena: {reason}")


def _written(value: object) -> str:
    """As an expression in SQL, which is what Athena takes for a parameter."""
    match value:
        case int():
            return str(value)
        case date() if not isinstance(value, datetime):
            return f"CAST('{value.isoformat()}' AS date)"
    raise TypeError(f"nobody has said how to write a {type(value).__name__} for Athena")


def _read(kind: str, text: str | None) -> object:
    """Athena answers with text for everything."""
    if text is None:
        return None
    if kind not in _READ:
        raise LakeError(f"Athena has answered with a {kind}, and nobody has said how to read one")
    return _READ[kind](text)


def _in_utc(text: str) -> datetime:
    """A time without a zone is one in UTC."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def _with_zone(text: str) -> datetime:
    moment, zone = text.rsplit(" ", 1)
    return datetime.fromisoformat(moment).replace(tzinfo=ZoneInfo(zone)).astimezone(UTC)


_READ: dict[str, Callable[[str], object]] = {
    "bigint": int,
    "boolean": lambda text: text == "true",
    "date": date.fromisoformat,
    "decimal": Decimal,
    "double": float,
    "integer": int,
    "timestamp": _in_utc,
    "timestamp with time zone": _with_zone,
    "varchar": str,
}
