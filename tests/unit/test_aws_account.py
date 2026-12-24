"""The script that looks at the AWS account, run against an imitated one."""

from __future__ import annotations

import re
import runpy
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

import boto3
import pytest
from moto.sts.models import STSBackend
from support.athena import Answer, AthenaApi, Refused
from support.aws import BUCKET, REGION, WORKGROUP, Imitation, imitated_aws
from support.on_aws import variables_for

from marketplace_lakehouse.config import Settings

SCRIPT = Path(__file__).parents[2] / "scripts/aws_account.py"

# What it prints, and what it complains about when it ends.
Script = Callable[..., tuple[str, str | None]]


@pytest.fixture
def aws() -> Iterator[Imitation]:
    with imitated_aws() as aws:
        yield aws


@pytest.fixture
def script(
    aws: Imitation, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> Script:
    def run(*arguments: str) -> tuple[str, str | None]:
        monkeypatch.setattr(sys, "argv", [str(SCRIPT), *arguments])
        complaint = None
        try:
            runpy.run_path(str(SCRIPT), run_name="__main__")
        except SystemExit as end:
            complaint = str(end.code)
        return capsys.readouterr().out, complaint

    return run


def on_plan(aws: Imitation, plan: str) -> None:
    aws.answers["AWSFreeTierService.GetAccountPlanState"] = {
        "accountPlanType": plan,
        "accountPlanRemainingCredits": {"amount": 118.361, "unit": "USD"},
    }


NO_SUBSCRIPTION = {
    "__type": "SubscriptionRequiredException",
    "message": "The AWS Access Key Id needs a subscription for the service",
}


@pytest.mark.parametrize(
    ("plan", "engine", "answers"),
    [
        ("FREE", "athena", "Athena answers in eu-north-1"),
        ("PAID", "athena", "Athena answers in eu-north-1"),
        ("PAID", "redshift", "Redshift Serverless answers in eu-north-1"),
    ],
)
def test_an_account_that_is_ready(
    script: Script, aws: Imitation, plan: str, engine: str, answers: str
) -> None:
    on_plan(aws, plan)

    said, complaint = script("check", engine)

    assert complaint is None
    assert said.splitlines()[:3] == [
        "Signed in as arn:aws:sts::123456789012:user/moto",
        f"The account is on the {plan.capitalize()} plan, with 118.36 USD of credits left",
        answers,
    ]


def test_the_free_plan_is_not_enough_for_redshift(script: Script, aws: Imitation) -> None:
    on_plan(aws, "FREE")

    _, complaint = script("check", "redshift")

    assert complaint is not None
    assert complaint.startswith("The Free plan has no Redshift. `make aws-up ENGINE=athena` works")


def test_not_everybody_may_see_the_plan(script: Script, aws: Imitation) -> None:
    aws.answers["AWSFreeTierService.GetAccountPlanState"] = {"__type": "AccessDeniedException"}

    said, complaint = script("check", "redshift")

    assert complaint is None
    assert "This user may not see which plan the account is on\nRedshift Serverless" in said


def test_redshift_is_not_open_to_the_account_yet(script: Script, aws: Imitation) -> None:
    aws.answers["RedshiftServerless.ListWorkgroups"] = NO_SUBSCRIPTION

    _, complaint = script("check", "redshift")

    assert complaint is not None
    assert complaint.startswith("This account may not use Redshift Serverless: ")


def test_the_root_user_is_sent_away(script: Script, monkeypatch: pytest.MonkeyPatch) -> None:
    root = ("123456789012", "arn:aws:iam::123456789012:root", "123456789012")
    monkeypatch.setattr(STSBackend, "get_caller_identity", lambda *_: root)

    said, complaint = script("check", "athena")

    assert said == ""
    assert complaint is not None
    assert "123456789012:root may not take on roles" in complaint


def test_nobody_is_signed_in(script: Script, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")

    assert script("check", "athena") == ("", "Nobody is signed in to AWS: `aws login` does it")


@pytest.mark.parametrize("arguments", [(), ("check",), ("check", "spark"), ("left", "over")])
def test_how_to_use_it(script: Script, arguments: tuple[str, ...]) -> None:
    said, complaint = script(*arguments)

    assert said == ""
    assert complaint is not None
    assert complaint.endswith("check {athena,redshift} | ready | left")


class Reluctant:
    """An Athena that refuses at first, as when rights have not arrived everywhere."""

    def __init__(self, refusals: int) -> None:
        self.refusals = refusals

    def __call__(self, sql: str, parameters: Sequence[str]) -> Answer:
        self.refusals -= 1
        if self.refusals >= 0:
            raise Refused("COLUMN_NOT_FOUND: Insufficient permissions")
        return Answer([("one", "integer")], [["1"]])


@pytest.fixture
def just_made(aws: Imitation, monkeypatch: pytest.MonkeyPatch) -> Imitation:
    """What `make aws-up` leaves behind, and a clock that jumps instead of making anybody wait."""
    here = Settings.model_construct(aws=aws.with_athena)
    for name, value in variables_for(here).items():
        monkeypatch.setenv(name, value)
    waited = [0.0]
    now = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: now() + waited[0])
    monkeypatch.setattr(time, "sleep", lambda seconds: waited.append(waited.pop() + seconds))
    return aws


def test_a_lake_whose_rights_arrive_late(script: Script, just_made: Imitation) -> None:
    just_made.athena = AthenaApi(Reluctant(refusals=3))

    said, complaint = script("ready")

    assert complaint is None
    assert said.startswith("The lake is there, and its engine answers.")


def test_a_lake_that_nobody_can_ask(script: Script, just_made: Imitation) -> None:
    just_made.athena = AthenaApi(Reluctant(refusals=1000))

    _, complaint = script("ready")

    assert complaint is not None
    assert re.search("its engine cannot be asked: Athena: .*Insufficient permissions", complaint)


def test_what_is_left_is_named(script: Script, aws: Imitation) -> None:
    session = boto3.Session(region_name=REGION)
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
        "Still on the account: workgroup of Athena marketplace-lakehouse, "
        "workgroup of Redshift marketplace-lakehouse, "
        "secret redshift!marketplace-lakehouse-admin, bucket marketplace-lakehouse, "
        "database in Glue bronze, database in Glue history, "
        "database in Glue prep, database in Glue marts, "
        f"role marketplace-lakehouse-platform, network {network}"
    )


@pytest.mark.parametrize("plan", ["FREE", "PAID"])
def test_nothing_is_left(script: Script, aws: Imitation, plan: str) -> None:
    on_plan(aws, plan)
    session = boto3.Session(region_name=REGION)
    for database in ("bronze", "history", "prep", "marts"):
        session.client("glue").delete_database(Name=database)
    session.client("s3").delete_bucket(Bucket=BUCKET)
    session.client("secretsmanager").delete_secret(SecretId=aws.secret)
    session.client("athena").delete_work_group(WorkGroup=WORKGROUP)
    # It is not even open to accounts on the Free plan, and to some others neither.
    for question in ("Workgroups", "Namespaces", "Snapshots"):
        aws.answers[f"RedshiftServerless.List{question}"] = NO_SUBSCRIPTION

    assert script("left") == ("Nothing of this project is left in eu-north-1\n", None)
