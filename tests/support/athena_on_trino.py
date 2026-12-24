"""Trino in the place of Athena: the one from compose.yaml, on the imitated Glue and S3.

Athena is made from Trino, but not from the latest version, and this is what is known to differ:

- It cannot write a time with a zone into a table, nor one that has not exactly six digits after
  the second. This Trino can do the one, and makes up the digits for the other.
- It says more about a table that is to be made: that it is one of Iceberg's, and not external.
- Its statements that change a table are Hive's, and quote names in another way.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path

import trino
from trino.exceptions import TrinoQueryError

from marketplace_lakehouse.config import Settings
from support.athena import Answer, Refused, bare

_ROOT = Path(__file__).resolve().parents[2]

# What Glue is called in Athena's SQL.
_CATALOG = "awsdatacatalog"

_NEW_TABLE = re.compile(
    rf'^create table (?P<name>"{_CATALOG}"\."\w+"\."\w+")\s+with \((?P<how>.*?)\)\s+as\s'
    r"(?P<select>.*)$",
    re.DOTALL | re.IGNORECASE,
)
_HOW = re.compile(
    r"^\s*table_type='iceberg',\s*is_external=false,"
    r"\s*location='(?P<location>s3://[\w./-]+)',\s*format='parquet'\s*$"
)
_NEW_NAME = re.compile(r"^alter table (`\w+`\.)(`\w+`) rename to (`\w+`\.)(`\w+`)$")
_NOT_STORED = re.compile(r"^(?:timestamp\((?!6\)$).*|tinyint|smallint|char.*)$")


def address_for_trino() -> str:
    """Where its container finds this machine: at the gateway of their network."""
    (container,) = _docker("compose", "ps", "--quiet", "trino").split()
    networks = json.loads(_docker("inspect", "-f", "{{json .NetworkSettings.Networks}}", container))
    (network,) = networks.values()
    address: str = network["Gateway"]
    return address


def _docker(*arguments: str) -> str:
    return subprocess.run(
        ["docker", *arguments],  # noqa: S607
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout


class TrinoForAthena:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    @contextmanager
    def shown(self, aws: str, region: str, key: str) -> Iterator[None]:
        """Glue and S3 are at the address `aws`. Athena asks them with the rights of whoever has
        asked it, and `key` belongs to those."""
        properties = {
            "iceberg.catalog.type": "glue",
            "hive.metastore.glue.region": region,
            "hive.metastore.glue.endpoint-url": aws,
            "hive.metastore.glue.aws-access-key": key,
            "hive.metastore.glue.aws-secret-key": "not looked at",
            "fs.s3.enabled": "true",
            "s3.region": region,
            "s3.endpoint": aws,
            "s3.path-style-access": "true",
            "s3.aws-access-key": key,
            "s3.aws-secret-key": "not looked at",
        }
        listed = ", ".join(f"\"{name}\" = '{value}'" for name, value in properties.items())
        self._ask(f"DROP CATALOG IF EXISTS {_CATALOG}")
        self._ask(f"CREATE CATALOG {_CATALOG} USING iceberg WITH ({listed})")
        try:
            yield
        finally:
            self._ask(f"DROP CATALOG {_CATALOG}")

    def __call__(self, sql: str, parameters: Sequence[str]) -> Answer:
        statement = bare(sql)
        if new := _NEW_TABLE.match(statement):
            how = _HOW.match(new["how"])
            assert how, f"nobody has looked up a table with {new['how']}"
            self._refuse_what_is_not_stored(new["select"])
            return self._ask(
                f"CREATE TABLE {new['name']} WITH (location = '{how['location']}') "
                f"AS {new['select']}"
            )
        if renamed := _NEW_NAME.match(statement):
            assert renamed[1] == renamed[3]
            return self._ask(statement.replace("`", '"'))
        assert statement.lower().startswith(("select", "with", "insert", "delete")), statement
        if parameters:
            quoted = statement.replace("'", "''")
            return self._ask(f"EXECUTE IMMEDIATE '{quoted}' USING {', '.join(parameters)}")
        return self._ask(statement)

    def _refuse_what_is_not_stored(self, select: str) -> None:
        with self._connection() as connection:
            try:
                columns = connection.cursor().describe(select)
            except TrinoQueryError as error:
                raise Refused(f"{error.error_name}: {error.message}") from error
        for column in columns:
            if _NOT_STORED.match(column.type):
                raise Refused(f"NOT_SUPPORTED: Unsupported Hive type: {column.type}")

    def _ask(self, statement: str) -> Answer:
        with self._connection() as connection:
            cursor = connection.cursor()
            try:
                cursor.execute(statement)
                rows = cursor.fetchall()
            except TrinoQueryError as error:
                raise Refused(f"{error.error_name}: {error.message}") from error
            read = int((cursor.stats or {}).get("physicalInputBytes", 0))
            if cursor.update_type is not None:
                return Answer(changed=max(cursor.rowcount, 0), bytes_read=read)
            columns = [(column[0], _kind(str(column[1]))) for column in cursor.description or ()]
            return Answer(columns, [[_text(value) for value in row] for row in rows], None, read)

    def _connection(self) -> trino.dbapi.Connection:
        return trino.dbapi.connect(  # type: ignore[no-any-return, no-untyped-call]
            host=self._settings.trino_host,
            port=self._settings.trino_port,
            user="athena",
            catalog=_CATALOG,
            # The same for everybody who asks Athena.
            timezone="UTC",
            # Times and decimals as text.
            legacy_primitive_types=True,
        )


def _kind(trinos: str) -> str:
    """Athena does not say how long or how exact a type is."""
    return re.sub(r"\([\d, ]+\)", "", trinos)


def _text(value: object) -> str | None:
    if value is None:
        return None
    return str(value).lower() if isinstance(value, bool) else str(value)
