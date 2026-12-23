"""A lake on AWS without AWS: S3 and Glue from moto, and the stand-in for Redshift."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import boto3
import pytest
import redshift_connector
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.lake.aws import GlueLake
from support.aws import PASSWORD, imitated_aws
from support.instead_of_driver.pretended_driver import connect
from support.redshift import StandIn

_INSTEAD_OF_DRIVER = Path(__file__).parent / "instead_of_driver"


@contextmanager
def lake_on_aws(settings: Settings) -> Iterator[Settings]:
    """The same settings, but for the place where the lake is."""
    with imitated_aws() as aws:
        lake = GlueLake(boto3.Session(region_name=aws.settings.region), aws.settings.bucket)
        on_aws = settings.model_copy(update={"aws": aws.settings})
        with other_redshift(on_aws, lake) as settings_there:
            yield settings_there


@contextmanager
def other_redshift(
    settings: Settings, lake: Catalog, *, with_zones: bool = False
) -> Iterator[Settings]:
    """The settings for a new one, with nothing in it."""
    assert settings.aws is not None
    assert isinstance(lake, GlueLake)
    stand_in = StandIn(lake, settings.warehouse, with_zones=with_zones)
    with stand_in.listening(PASSWORD) as port, pytest.MonkeyPatch.context() as patch:
        # For this process, and for the one in which dbt runs.
        patch.setattr(redshift_connector, "connect", connect)
        patch.setenv("PYTHONPATH", str(_INSTEAD_OF_DRIVER))
        # dbt keeps a folder for every warehouse, so this one is called like the lake here.
        there = {"redshift_port": port, "redshift_database": settings.warehouse}
        yield settings.model_copy(update={"aws": settings.aws.model_copy(update=there)})


def variables_for(settings: Settings) -> dict[str, str]:
    """What `.env.aws` would have."""
    assert settings.aws is not None
    return {f"MLH_AWS_{name.upper()}": str(value) for name, value in settings.aws}
