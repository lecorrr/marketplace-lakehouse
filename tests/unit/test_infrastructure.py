"""What Terraform and the platform have to agree about.

What Terraform makes has tests of its own in infrastructure/tests. That its role is enough for the
platform is seen in every test with a lake on AWS, see tests/support/role.py.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from string import Template

import pytest

from marketplace_lakehouse.config import AwsSettings
from marketplace_lakehouse.lake.redshift import USD_PER_RPU_HOUR

INFRASTRUCTURE = Path(__file__).parents[2] / "infrastructure"


def test_terraform_writes_the_settings_that_the_platform_reads() -> None:
    written = re.findall(r"MLH_AWS_(\w+)=", (INFRASTRUCTURE / "outputs.tf").read_text())

    assert sorted(name.lower() for name in written) == sorted(AwsSettings.model_fields)


def test_the_price_is_known_where_redshift_is() -> None:
    region = re.search(r'region = "(.+)"', (INFRASTRUCTURE / "variables.tf").read_text())

    assert region is not None
    assert region[1] in USD_PER_RPU_HOUR


@pytest.mark.parametrize("name", ["bucket", "platform", "redshift"])
def test_a_policy_is_one(name: str) -> None:
    policy = Template((INFRASTRUCTURE / f"policies/{name}.json.tftpl").read_text())

    filled = json.loads(policy.substitute(bucket="bucket", glue="glue", secret="secret"))

    assert filled["Version"] == "2012-10-17"
    assert all(rule["Resource"] != "*" for rule in filled["Statement"])
