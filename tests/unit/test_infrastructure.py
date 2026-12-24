"""What Terraform, dbt and the platform have to agree about.

What Terraform makes has tests of its own in infrastructure/tests. That its role is enough for the
platform is seen in every test with a lake on AWS, see tests/support/role.py.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from string import Template

import pytest
from pydantic import BaseModel
from support.aws import ANSWERS, imitated_aws
from support.dbt_project import WAREHOUSE
from support.role import INFRASTRUCTURE

from marketplace_lakehouse.config import AthenaSettings, AwsSettings, RedshiftSettings, Settings
from marketplace_lakehouse.lake.aws import LakeOnAws
from marketplace_lakehouse.lake.place import MADE_BY_DBT
from marketplace_lakehouse.lake.redshift import USD_PER_RPU_HOUR
from marketplace_lakehouse.lake.trino import Trino


def written(file: str) -> list[str]:
    """The settings that this file has lines for."""
    names = re.findall(r"MLH_AWS_(\w+)=", (INFRASTRUCTURE / file).read_text())
    return sorted(name.lower() for name in names)


def test_terraform_writes_the_settings_that_the_platform_reads() -> None:
    engines: dict[str, type[BaseModel]] = {"athena": AthenaSettings, "redshift": RedshiftSettings}

    assert written("outputs.tf") == sorted(AwsSettings.model_fields.keys() - engines.keys())
    for engine, settings in engines.items():
        named = sorted(f"{engine}_{name}" for name in settings.model_fields)
        assert written(f"{engine}/outputs.tf") == named


def test_the_price_is_known_where_redshift_is() -> None:
    region = re.search(r'region = "(.+)"', (INFRASTRUCTURE / "variables.tf").read_text())

    assert region is not None
    assert region[1] in USD_PER_RPU_HOUR


@pytest.mark.parametrize("policy", [*INFRASTRUCTURE.rglob("*.json.tftpl")], ids=lambda p: p.stem)
def test_a_policy_is_one(policy: Path) -> None:
    names = ("bucket", "answers", "glue", "workgroup", "secret")
    filled = json.loads(Template(policy.read_text()).substitute({name: name for name in names}))

    assert filled["Version"] == "2012-10-17"
    assert all(rule["Resource"] != "*" for rule in filled["Statement"])


def test_dbt_makes_what_there_is_a_place_for() -> None:
    project = (WAREHOUSE / "dbt_project.yml").read_text()
    module = (INFRASTRUCTURE / "athena/warehouse.tf").read_text()

    schemas = re.findall(r"\+schema: (\w+)", project)
    databases = re.findall(r'^ +(\w+) += "What', module, re.MULTILINE)

    assert {*schemas} == {*databases} == {*MADE_BY_DBT}


def test_the_answers_of_athena_are_deleted_where_they_are() -> None:
    engines = (INFRASTRUCTURE / "engines.tf").read_text()

    assert re.findall(r'answers = "(\w+)"', engines) == [ANSWERS]
    assert ANSWERS not in {"bronze", "history", *MADE_BY_DBT}


def test_the_profiles_get_every_variable_they_ask_for() -> None:
    here = Settings.model_construct(trino_host="trino", trino_port=1, warehouse="lake")
    given = {*Trino(here).for_dbt()}
    with imitated_aws() as aws:
        for there in (aws.with_athena, aws.with_redshift):
            given |= {*LakeOnAws(there, loaded="bronze", history="history").engine.for_dbt()}
    asked_for = {*re.findall(r"env_var\('(\w+)'", (WAREHOUSE / "profiles.yml").read_text())}

    assert asked_for <= given
    assert {name for name in given - asked_for if name.startswith("MLH_")} == set()
