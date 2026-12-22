"""Settings, read from the environment and `.env`. compose.yaml reads the same names."""

from __future__ import annotations

from typing import Literal

from psycopg.conninfo import make_conninfo
from pydantic import SecretStr, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from marketplace_lakehouse.errors import ConfigError

Role = Literal["postgres", "shop_owner", "shop_app", "lake_reader", "lake_cdc"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MLH_", env_file=".env", extra="forbid", frozen=True
    )

    # The shop's PostgreSQL.
    shop_host: str = "127.0.0.1"
    shop_port: int = 55441
    shop_database: str = "shop"
    shop_admin_password: SecretStr
    shop_owner_password: SecretStr
    shop_app_password: SecretStr
    lake_reader_password: SecretStr
    lake_cdc_password: SecretStr
    # A transaction takes its time a moment before other sessions can see that it is open.
    clock_margin_seconds: float = 5.0

    # The lake: an S3 bucket and an Iceberg REST catalog. The catalog runs inside Compose and
    # sees the bucket under another address.
    s3_endpoint: str = "http://127.0.0.1:58333"
    catalog_s3_endpoint: str = "http://object-store:8333"
    s3_region: str = "us-east-1"
    s3_bucket: str = "lake"
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    catalog_url: str = "http://127.0.0.1:58181"
    catalog_db_password: SecretStr
    catalog_encryption_key: SecretStr
    warehouse: str = "marketplace"

    # Change capture. The connector runs inside Compose and sees the shop under another address.
    kafka_bootstrap: str = "127.0.0.1:59092"
    connect_url: str = "http://127.0.0.1:58083"
    connect_shop_host: str = "shop-db"
    connect_shop_port: int = 5432

    def shop_conninfo(self, role: Role, database: str | None = None) -> str:
        """A libpq connection string for psycopg."""
        return make_conninfo(
            host=self.shop_host,
            port=self.shop_port,
            dbname=database or self.shop_database,
            user=role,
            password=self.shop_password(role),
            application_name="mlh",
            connect_timeout=10,
        )

    def shop_password(self, role: Role) -> str:
        return {
            "postgres": self.shop_admin_password,
            "shop_owner": self.shop_owner_password,
            "shop_app": self.shop_app_password,
            "lake_reader": self.lake_reader_password,
            "lake_cdc": self.lake_cdc_password,
        }[role].get_secret_value()


def load_settings() -> Settings:
    try:
        return Settings()
    except ValidationError as error:
        problems = "; ".join(
            f"MLH_{'_'.join(str(part) for part in problem['loc']).upper().removeprefix('MLH_')}: "
            f"{problem['msg']}"
            for problem in error.errors(include_input=False)
        )
        raise ConfigError(f"{problems}. `make env` writes a complete .env") from error
