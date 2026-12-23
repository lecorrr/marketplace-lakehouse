"""Amazon Redshift: the warehouse of a lake on AWS, for dbt and for questions about its tables.

It reads the history from S3 as an external schema, with a role of its own that may only read. What
dbt makes from it, the schemas `prep` and `marts`, it keeps in its own storage.
"""

from __future__ import annotations

import json
import socket
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import cached_property
from typing import Any

import boto3
import redshift_connector
from redshift_connector.error import Error

from marketplace_lakehouse.config import AwsSettings
from marketplace_lakehouse.errors import LakeError

# What dbt makes, see warehouse/dbt_project.yml.
MADE_BY_DBT = ("prep", "marts")

# An endpoint that has just been made has no address for a moment.
_PATIENCE_SECONDS = 45.0
_NO_SUCH_TABLE, _NO_SUCH_SCHEMA = "42P01", "3F000"

# In December 2026, by https://aws.amazon.com/redshift/pricing.
USD_PER_RPU_HOUR = {"eu-north-1": 0.374}


@dataclass(frozen=True)
class Charged:
    """What Redshift has cost. The free trial and the credits come off the bill only later."""

    rpu_hours: float
    # None where the price is not known here.
    usd_per_rpu_hour: float | None


class Redshift:
    def __init__(self, aws: AwsSettings, history: str, session: boto3.Session) -> None:
        """`history` is the lake's database in Glue, and the name of the schema for it."""
        self._aws = aws
        self._history = history
        self._session = session

    def prepare(self) -> None:
        self._wait_for_an_answer()
        self._run(
            f"CREATE EXTERNAL SCHEMA IF NOT EXISTS {self._history} "
            f"FROM DATA CATALOG DATABASE '{self._history}' IAM_ROLE '{self._aws.redshift_role}'"
        )

    def forget(self) -> None:
        for schema in (*MADE_BY_DBT, self._history):
            self._run(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    def query(self, sql: str, parameters: Sequence[object] = ()) -> list[dict[str, Any]]:
        return self._run(sql, parameters)

    def charged(self) -> Charged:
        """In the last seven days, because it remembers no more. AWS counts at least a minute
        whenever it wakes up, and it does for this question too."""
        (row,) = self._run(
            "SELECT coalesce(sum(charged_seconds), 0) AS seconds FROM sys_serverless_usage"
        )
        return Charged(float(row["seconds"]) / 3600, USD_PER_RPU_HOUR.get(self._aws.region))

    def for_dbt(self) -> dict[str, str]:
        user, password = self._login
        return {
            "MLH_DBT_TARGET": "redshift",
            "MLH_WAREHOUSE": self._aws.redshift_database,
            "MLH_REDSHIFT_HOST": self._aws.redshift_host,
            "MLH_REDSHIFT_PORT": str(self._aws.redshift_port),
            "MLH_REDSHIFT_USER": user,
            # dbt leaves out of its logs whatever has a name that begins like this.
            "DBT_ENV_SECRET_REDSHIFT_PASSWORD": password,
            # They begin with the types that the lake's columns have here, and AWS does not say how
            # Redshift spells those. The rules they are about do not depend on the engine.
            "DBT_EXCLUDE_RESOURCE_TYPES": "unit_test",
        }

    @cached_property
    def _login(self) -> tuple[str, str]:
        """AWS makes the password up and keeps it in a secret."""
        secret = self._session.client("secretsmanager").get_secret_value(
            SecretId=self._aws.redshift_secret
        )
        found = json.loads(secret["SecretString"])
        return found["username"], found["password"]

    def _wait_for_an_answer(self) -> None:
        """The driver itself would wait for minutes, or cut off a query that takes long."""
        host, port = self._aws.redshift_host, self._aws.redshift_port
        deadline = time.monotonic() + _PATIENCE_SECONDS
        while True:
            try:
                socket.create_connection((host, port), timeout=10).close()
            except OSError as error:
                if time.monotonic() > deadline:
                    raise self._no_answer(error) from error
                time.sleep(1)
            else:
                return

    def _no_answer(self, error: Exception) -> LakeError:
        return LakeError(
            f"Redshift does not answer at {self._aws.redshift_host}:{self._aws.redshift_port}: "
            f"{error}. It lets in one address only, the one you had at `make aws-up`. If that has "
            "changed, `make aws-up` lets in the new one"
        )

    def _run(self, sql: str, parameters: Sequence[object] = ()) -> list[dict[str, Any]]:
        user, password = self._login
        try:
            with (
                redshift_connector.connect(
                    host=self._aws.redshift_host,
                    port=self._aws.redshift_port,
                    database=self._aws.redshift_database,
                    user=user,
                    password=password,
                    application_name="mlh",
                ) as connection,
                connection.cursor() as cursor,
            ):
                connection.autocommit = True
                cursor.paramstyle = "qmark"
                cursor.execute(sql, tuple(parameters))
                names = [column[0] for column in cursor.description or ()]
                rows = cursor.fetchall() if names else ()
        except (Error, OSError) as error:
            said = error.args[0] if error.args else None
            if isinstance(said, dict):
                # By Redshift itself, as a table of codes.
                raise _explained(said) from error
            raise self._no_answer(error) from error
        return [dict(zip(names, map(_with_zone, row), strict=True)) for row in rows]


def _explained(said: dict[str, str]) -> LakeError:
    message = said.get("M", str(said))
    if said.get("C") in (_NO_SUCH_TABLE, _NO_SUCH_SCHEMA):
        return LakeError(f"{message}. `mlh --aws dbt build` makes the warehouse's tables")
    return LakeError(f"Redshift: {message}")


def _with_zone(value: object) -> object:
    """All times in Redshift are UTC, and few of its columns say so."""
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value
