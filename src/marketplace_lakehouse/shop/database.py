"""Setting up the shop's database: its roles, its schema, and what the lake may read.

The two lake roles get SELECT on the contracts' columns and nothing else, and the publication
lists the same columns. A name or a phone number cannot reach the lake by a mistake in the code
that reads it: the database refuses.
"""

from __future__ import annotations

from collections.abc import Iterable

import psycopg
from alembic import command
from alembic.config import Config
from psycopg import sql
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

from marketplace_lakehouse.config import Role, Settings
from marketplace_lakehouse.contracts import PUBLICATION, TableContract

_OWNER: Role = "shop_owner"
_APP: Role = "shop_app"
_READER: Role = "lake_reader"
_CDC: Role = "lake_cdc"
_CARRIER: Role = "carrier_api"


def _columns(contract: TableContract) -> sql.Composed:
    return sql.SQL(", ").join(map(sql.Identifier, contract.column_names))


def prepare_shop(settings: Settings, contracts: Iterable[TableContract]) -> None:
    """Safe to repeat: creates what is missing and brings the rest up to date."""
    with psycopg.connect(
        settings.shop_conninfo("postgres", "postgres"), autocommit=True
    ) as connection:
        _create_roles(connection, settings)
        _create_database(connection, settings.shop_database)
    _migrate(settings)
    with psycopg.connect(settings.shop_conninfo("postgres")) as connection:
        _grant(connection, list(contracts))


def drop_shop(settings: Settings) -> None:
    """Removes the database and its replication slots. For tests and experiments."""
    with psycopg.connect(
        settings.shop_conninfo("postgres", "postgres"), autocommit=True
    ) as connection:
        connection.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE database = %s",
            [settings.shop_database],
        )
        connection.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                sql.Identifier(settings.shop_database)
            )
        )


def _create_roles(connection: psycopg.Connection, settings: Settings) -> None:
    attributes = {_OWNER: "", _APP: "", _READER: "", _CDC: " REPLICATION", _CARRIER: ""}
    known = {name for (name,) in connection.execute("SELECT rolname FROM pg_roles")}
    for role, extra in attributes.items():
        if role not in known:
            connection.execute(sql.SQL("CREATE ROLE {}").format(sql.Identifier(role)))
        connection.execute(
            sql.SQL("ALTER ROLE {} LOGIN" + extra + " PASSWORD {}").format(
                sql.Identifier(role), sql.Literal(settings.shop_password(role))
            )
        )
    # The loads look at how long other sessions' transactions have been open.
    connection.execute("GRANT pg_read_all_stats TO lake_reader")
    connection.execute("ALTER ROLE lake_reader SET default_transaction_read_only = on")
    connection.execute("ALTER ROLE lake_reader SET statement_timeout = '30min'")


def _create_database(connection: psycopg.Connection, name: str) -> None:
    if not connection.execute("SELECT 1 FROM pg_database WHERE datname = %s", [name]).fetchone():
        connection.execute(
            sql.SQL("CREATE DATABASE {} OWNER shop_owner").format(sql.Identifier(name))
        )
    connection.execute(
        sql.SQL("REVOKE CONNECT, TEMPORARY ON DATABASE {} FROM PUBLIC").format(sql.Identifier(name))
    )
    connection.execute(
        sql.SQL(
            "GRANT CONNECT, TEMPORARY ON DATABASE {} TO shop_app;"
            "GRANT CONNECT ON DATABASE {} TO lake_reader, lake_cdc, carrier_api"
        ).format(sql.Identifier(name), sql.Identifier(name))
    )


def _migrate(settings: Settings) -> None:
    conninfo = settings.shop_conninfo(_OWNER)
    engine = create_engine(
        "postgresql+psycopg://", creator=lambda: psycopg.connect(conninfo), poolclass=NullPool
    )
    config = Config()
    config.set_main_option("script_location", "marketplace_lakehouse.shop:migrations")
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        connection.commit()


def _grant(connection: psycopg.Connection, contracts: list[TableContract]) -> None:
    connection.execute(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO shop_app;"
        "GRANT USAGE, UPDATE ON ALL SEQUENCES IN SCHEMA public TO shop_app;"
        "GRANT USAGE ON SCHEMA simulation TO shop_app;"
        "GRANT SELECT, INSERT, UPDATE ON simulation.progress TO shop_app;"
        "GRANT SELECT, INSERT ON simulation.clock TO shop_app;"
        "GRANT USAGE ON SCHEMA carrier TO shop_app, carrier_api;"
        "GRANT SELECT, INSERT, UPDATE ON carrier.parcels TO shop_app;"
        "GRANT SELECT ON carrier.parcels TO carrier_api;"
        "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM lake_reader, lake_cdc"
    )
    for contract in contracts:
        connection.execute(
            sql.SQL("GRANT SELECT ({}) ON {} TO lake_reader, lake_cdc").format(
                _columns(contract), sql.Identifier(contract.table)
            )
        )
    _publish(connection, [contract for contract in contracts if contract.load == "changes"])


def _publish(connection: psycopg.Connection, contracts: list[TableContract]) -> None:
    tables = sql.SQL(", ").join(
        sql.SQL("{} ({})").format(sql.Identifier(contract.table), _columns(contract))
        for contract in contracts
    )
    name = sql.Identifier(PUBLICATION)
    if connection.execute(
        "SELECT 1 FROM pg_publication WHERE pubname = %s", [PUBLICATION]
    ).fetchone():
        connection.execute(sql.SQL("ALTER PUBLICATION {} SET TABLE {}").format(name, tables))
    else:
        connection.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(name, tables))
