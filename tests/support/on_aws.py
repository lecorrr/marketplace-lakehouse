"""A lake on AWS without AWS: S3 and Glue from moto, and a stand-in for the engine."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import boto3
import pytest
import redshift_connector
from pydantic import BaseModel

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.lake.aws import GlueLake
from support.athena import AthenaApi
from support.athena_on_trino import TrinoForAthena
from support.aws import PASSWORD, Imitation
from support.instead_of_driver.pretended_driver import connect
from support.redshift import StandIn

_INSTEAD_OF_DRIVER = Path(__file__).parent / "instead_of_driver"

# Athena asks Glue and S3 with the rights of whoever has asked it, and this is his key.
_KEY_OF_ATHENA = "ASIAATHENA"


@contextmanager
def with_redshift(
    settings: Settings, aws: Imitation, *, with_zones: bool = False
) -> Iterator[Settings]:
    """The same settings, but for the place where the lake is. The engine is a new one, with nothing
    in it."""
    there = aws.with_redshift
    assert there.redshift is not None
    lake = GlueLake(boto3.Session(region_name=there.region), there.bucket)
    stand_in = StandIn(lake, settings.warehouse, with_zones=with_zones)
    with stand_in.listening(PASSWORD) as port, pytest.MonkeyPatch.context() as patch:
        # For this process, and for the one in which dbt runs.
        patch.setattr(redshift_connector, "connect", connect)
        patch.setenv("PYTHONPATH", str(_INSTEAD_OF_DRIVER))
        # dbt keeps a folder for every warehouse, so this one is called like the lake here.
        engine = there.redshift.model_copy(update={"port": port, "database": settings.warehouse})
        yield settings.model_copy(update={"aws": there.model_copy(update={"redshift": engine})})


@contextmanager
def with_athena(settings: Settings, aws: Imitation) -> Iterator[Settings]:
    """The same settings, but for the place where the lake is. The imitated AWS has to be where
    Trino can find it."""
    there = aws.with_athena
    trino = TrinoForAthena(settings)
    aws.held.keys[_KEY_OF_ATHENA] = there.role
    with trino.shown(aws.address, there.region, _KEY_OF_ATHENA):
        aws.athena = AthenaApi(trino)
        yield settings.model_copy(update={"aws": there})


def variables_for(settings: Settings) -> dict[str, str]:
    """What `.env.aws` would have."""
    variables = {}
    for name, value in settings.aws or ():
        if isinstance(value, BaseModel):
            for part, inner in value:
                variables[f"MLH_AWS_{name}_{part}".upper()] = str(inner)
        elif value is not None:
            variables[f"MLH_AWS_{name}".upper()] = value
    return variables
