"""A shop, topics, an inbox and a warehouse of its own for every test module, on the running
services. The delivery company's API runs in the tests' process: the one in Compose reads the
records of the shop called shop."""

from __future__ import annotations

import os
from collections.abc import Iterator
from uuid import uuid4

import psycopg
import pytest
from support.command import Run
from support.serving import carrier_settings, serving

from marketplace_lakehouse.cli import main
from marketplace_lakehouse.config import Settings, load_settings
from marketplace_lakehouse.errors import ConfigError
from marketplace_lakehouse.lab import Lab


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
    with serving(carrier_settings(settings, name)) as address:
        own = {
            "shop_database": name,
            "warehouse": name,
            "carrier_url": address,
            "clock_margin_seconds": 0.0,
        }
        lab = Lab(settings.model_copy(update=own))
        lab.prepare()
        yield lab
        lab.remove()


@pytest.fixture
def app(lab: Lab) -> Iterator[psycopg.Connection]:
    """The shop's own application, committing every statement."""
    with psycopg.connect(lab.settings.shop_conninfo("shop_app"), autocommit=True) as connection:
        yield connection


@pytest.fixture
def variables(lab: Lab) -> dict[str, str]:
    """What another process has to be told to work on this module's lab."""
    names = ("shop_database", "warehouse", "carrier_url")
    return {f"MLH_{name.upper()}": getattr(lab.settings, name) for name in names}


@pytest.fixture
def namespace(request: pytest.FixtureRequest) -> str:
    """Tables of its own for every test."""
    name: str = request.node.originalname
    return name


@pytest.fixture
def mlh(
    variables: dict[str, str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> Run:
    """The command on this module's own shop: exit code, output, complaints."""
    for name, value in variables.items():
        monkeypatch.setenv(name, value)

    def run(*arguments: str) -> tuple[int, str, str]:
        code = main(arguments)
        printed = capsys.readouterr()
        return code, printed.out, printed.err

    return run
