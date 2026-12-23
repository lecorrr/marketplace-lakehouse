"""Trino: SQL over the lake's tables, for dbt and for people."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import trino

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import LakeError

_NO_SUCH = {"TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"}


class Trino:
    """Every warehouse of the lake is a catalog in Trino, with the same name."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def create_catalog(self) -> None:
        """Safe to repeat. Trino reads the keys from its own environment: a statement is logged."""
        settings = self._settings
        properties = {
            "iceberg.catalog.type": "rest",
            "iceberg.rest-catalog.uri": f"{settings.trino_catalog_url}/catalog",
            "iceberg.rest-catalog.warehouse": settings.warehouse,
            "fs.s3.enabled": "true",
            "s3.endpoint": settings.catalog_s3_endpoint,
            "s3.region": settings.s3_region,
            "s3.path-style-access": "true",
            "s3.aws-access-key": "${ENV:LAKE_S3_ACCESS_KEY}",
            "s3.aws-secret-key": "${ENV:LAKE_S3_SECRET_KEY}",
        }
        listed = ", ".join(f"\"{name}\" = '{value}'" for name, value in properties.items())
        self._run(f"CREATE CATALOG IF NOT EXISTS {self._catalog} USING iceberg WITH ({listed})")

    def drop_catalog(self) -> None:
        """Only Trino forgets about it; the tables stay."""
        self._run(f"DROP CATALOG IF EXISTS {self._catalog}")

    @property
    def _catalog(self) -> str:
        return f'"{self._settings.warehouse}"'

    def query(self, sql: str, parameters: Sequence[object] = ()) -> list[dict[str, Any]]:
        return self._run(sql, parameters, self._settings.warehouse)

    def _run(
        self, sql: str, parameters: Sequence[object] = (), catalog: str | None = None
    ) -> list[dict[str, Any]]:
        settings = self._settings
        try:
            with trino.dbapi.connect(  # type: ignore[no-untyped-call]  # its values are typed below
                host=settings.trino_host, port=settings.trino_port, user="mlh", catalog=catalog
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
