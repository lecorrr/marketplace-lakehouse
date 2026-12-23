"""The script that looks at the AWS account, run against an imitated one."""

from __future__ import annotations

import runpy
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import boto3
import pytest
from moto.sts.models import STSBackend
from support.aws import Imitation, imitated_aws

SCRIPT = Path(__file__).parents[2] / "scripts/aws_account.py"

# What it prints, and what it complains about when it ends.
Script = Callable[[str], tuple[str, str | None]]


@pytest.fixture
def aws() -> Iterator[Imitation]:
    with imitated_aws() as aws:
        yield aws


@pytest.fixture
def script(
    aws: Imitation, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> Script:
    def run(command: str) -> tuple[str, str | None]:
        monkeypatch.setattr(sys, "argv", [str(SCRIPT), command])
        complaint = None
        try:
            runpy.run_path(str(SCRIPT), run_name="__main__")
        except SystemExit as end:
            complaint = str(end.code)
        return capsys.readouterr().out, complaint

    return run


def test_an_account_that_is_ready(script: Script, aws: Imitation) -> None:
    aws.answers["AWSFreeTierService.GetAccountPlanState"] = {
        "accountPlanType": "PAID",
        "accountPlanRemainingCredits": {"amount": 118.361, "unit": "USD"},
    }

    said, complaint = script("check")

    assert complaint is None
    assert said.splitlines()[:3] == [
        "Signed in as arn:aws:sts::123456789012:user/moto",
        "The account is on the Paid plan, with 118.36 USD of credits left",
        "Redshift Serverless answers in eu-north-1",
    ]


def test_the_free_plan_is_not_enough(script: Script, aws: Imitation) -> None:
    aws.answers["AWSFreeTierService.GetAccountPlanState"] = {
        "accountPlanType": "FREE",
        "accountPlanRemainingCredits": {"amount": 120.0, "unit": "USD"},
    }

    _, complaint = script("check")

    assert complaint is not None
    assert complaint.startswith("The Free plan has no Redshift (120.00 USD of credits left)")


def test_not_everybody_may_see_the_plan(script: Script, aws: Imitation) -> None:
    aws.answers["AWSFreeTierService.GetAccountPlanState"] = {"__type": "AccessDeniedException"}

    said, complaint = script("check")

    assert complaint is None
    assert "This user may not see which plan the account is on\nRedshift Serverless" in said


def test_redshift_is_not_open_to_the_account_yet(script: Script, aws: Imitation) -> None:
    aws.answers["RedshiftServerless.ListWorkgroups"] = {
        "__type": "SubscriptionRequiredException",
        "message": "The AWS Access Key Id needs a subscription for the service",
    }

    _, complaint = script("check")

    assert complaint is not None
    assert complaint.startswith("This account may not use Redshift: ")


def test_the_root_user_is_sent_away(script: Script, monkeypatch: pytest.MonkeyPatch) -> None:
    root = ("123456789012", "arn:aws:iam::123456789012:root", "123456789012")
    monkeypatch.setattr(STSBackend, "get_caller_identity", lambda *_: root)

    said, complaint = script("check")

    assert said == ""
    assert complaint is not None
    assert "123456789012:root may not take on roles" in complaint


def test_nobody_is_signed_in(script: Script, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")

    assert script("check") == ("", "Nobody is signed in to AWS: `aws login` does it")


def test_what_is_left_is_named(script: Script, aws: Imitation) -> None:
    session = boto3.Session(region_name=aws.settings.region)
    session.client("iam").create_role(
        RoleName="marketplace-lakehouse-platform", AssumeRolePolicyDocument="{}"
    )
    session.client("iam").create_role(RoleName="another", AssumeRolePolicyDocument="{}")
    network = session.client("ec2").create_vpc(
        CidrBlock="10.41.0.0/16",
        TagSpecifications=[
            {
                "ResourceType": "vpc",
                "Tags": [{"Key": "Project", "Value": "marketplace-lakehouse"}],
            }
        ],
    )["Vpc"]["VpcId"]
    aws.answers["RedshiftServerless.ListWorkgroups"] = {
        "workgroups": [
            {"workgroupName": "marketplace-lakehouse"},
            {"workgroupName": "another"},
        ]
    }

    said, complaint = script("left")

    assert said == ""
    assert complaint == (
        "Still on the account: workgroup marketplace-lakehouse, "
        "secret redshift!marketplace-lakehouse-admin, bucket marketplace-lakehouse, "
        "database in Glue bronze, database in Glue history, "
        f"role marketplace-lakehouse-platform, network {network}"
    )


def test_nothing_is_left(script: Script, aws: Imitation) -> None:
    session = boto3.Session(region_name=aws.settings.region)
    for database in ("bronze", "history"):
        session.client("glue").delete_database(Name=database)
    session.client("s3").delete_bucket(Bucket=aws.settings.bucket)
    session.client("secretsmanager").delete_secret(SecretId=aws.settings.redshift_secret)

    assert script("left") == ("Nothing of this project is left in eu-north-1\n", None)
