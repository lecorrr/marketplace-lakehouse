"""A shop, topics and a warehouse of its own for every test module, on the running services."""

from __future__ import annotations

import os
from collections.abc import Iterator
from uuid import uuid4

import psycopg
import pytest

from marketplace_lakehouse.config import Settings, load_settings
from marketplace_lakehouse.errors import ConfigError
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.lake.warehouse import drop_tables
from marketplace_lakehouse.shop.database import drop_shop
from marketplace_lakehouse.sources.kafka import delete_topics


@pytest.fixture(scope="session")
def settings() -> Settings:
    try:
        return load_settings()
    except ConfigError as error:
        if os.environ.get("CI"):
            pytest.fail(f"the pipeline has no settings: {error}")
        pytest.skip("needs `make env` and `make up`")


@pytest.fixture(scope="module")
def lab(settings: Settings) -> Iterator[Lab]:
    name = f"test_{uuid4().hex[:8]}"
    own = {"shop_database": name, "warehouse": name, "clock_margin_seconds": 0.0}
    lab = Lab(settings.model_copy(update=own))
    lab.prepare()
    yield lab
    lab.capture.remove()
    drop_shop(lab.settings)
    delete_topics(lab.settings)
    drop_tables(lab.catalog)


@pytest.fixture
def app(lab: Lab) -> Iterator[psycopg.Connection]:
    """The shop's own application, committing every statement."""
    with psycopg.connect(lab.settings.shop_conninfo("shop_app"), autocommit=True) as connection:
        yield connection
