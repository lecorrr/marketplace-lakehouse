"""Trino: SQL over the lake's tables, for dbt and for people."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import trino

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.place import Cost

_NO_SUCH = {"TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"}


class Trino:
    """Every warehouse of the lake is a catalog in Trino, with the same name."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def prepare(self) -> None:
        """Creates the catalog, which Trino does not have if its container is a new one. It reads
        the keys from its own environment, because a statement is logged."""
        settings = self._settings
        properties = {
            "iceberg.catalog.type": "rest",
            "iceberg.rest-catalog.uri": f"{settings.trino_catalog_url}/catalog",
            "iceberg.rest-catalog.warehouse": settings.warehouse,
            "fs.s3.enabled": "true",
            "s3.endpoint": settings.catalog_s3_endpoint,
            "s3.region": settings.s3_region,
            "s3.path-style-access": "true",
            # The default is 20, and a query then hangs for minutes when the store is gone.
            "s3.max-error-retries": "6",
            "s3.aws-access-key": "${ENV:LAKE_S3_ACCESS_KEY}",
            "s3.aws-secret-key": "${ENV:LAKE_S3_SECRET_KEY}",
        }
        listed = ", ".join(f"\"{name}\" = '{value}'" for name, value in properties.items())
        self._run(f"CREATE CATALOG IF NOT EXISTS {self._catalog} USING iceberg WITH ({listed})")

    def forget(self) -> None:
        """The tables stay."""
        self._run(f"DROP CATALOG IF EXISTS {self._catalog}")

    @property
    def _catalog(self) -> str:
        return f'"{self._settings.warehouse}"'

    def query(
        self, sql: str, parameters: Sequence[object] = (), **session: str
    ) -> list[dict[str, Any]]:
        """`session` has properties of the catalog that hold for this statement."""
        catalog = self._settings.warehouse
        properties = {f"{catalog}.{name}": value for name, value in session.items()}
        return self._run(sql, parameters, catalog, properties)

    def for_dbt(self) -> dict[str, str]:
        settings = self._settings
        return {
            "MLH_DBT_TARGET": "trino",
            "MLH_WAREHOUSE": settings.warehouse,
            "MLH_TRINO_HOST": settings.trino_host,
            "MLH_TRINO_PORT": str(settings.trino_port),
        }

    def cost(self) -> Cost | None:
        return None

    def _run(
        self,
        sql: str,
        parameters: Sequence[object] = (),
        catalog: str | None = None,
        session: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        settings = self._settings
        try:
            with trino.dbapi.connect(  # type: ignore[no-untyped-call]  # its values are typed below
                host=settings.trino_host,
                port=settings.trino_port,
                user="mlh",
                catalog=catalog,
                session_properties=session,
            ) as connection:
                cursor = connection.cursor()
                cursor.execute(sql, parameters or None)
                rows = cursor.fetchall()
                names = [column[0] for column in cursor.description or ()]
        except trino.exceptions.TrinoQueryError as error:
            if error.error_name in _NO_SUCH:
                raise LakeError(
                    f"{error.message}. `mlh dbt build` makes the warehouse's tables"
                ) from error
            raise LakeError(f"Trino: {error.message}") from error
        except (trino.exceptions.TrinoConnectionError, OSError) as error:
            raise LakeError(
                f"Trino does not answer at {settings.trino_host}:{settings.trino_port}. "
                "`docker compose ps trino` says whether it is running"
            ) from error
        return [dict(zip(names, row, strict=True)) for row in rows]
