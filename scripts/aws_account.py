"""What Terraform does not say about an AWS account: whether it is ready for this project
(`check`), and whether anything of the project is left on it (`left`)."""

from __future__ import annotations

import re
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

# It is in the name, the address or the tags of whatever Terraform makes.
PROJECT = "marketplace-lakehouse"
SETTINGS = Path(__file__).parents[1] / "infrastructure/variables.tf"

_REDSHIFT = "redshift-serverless"

# How to list each kind of things, what a thing is called, and where the project is to be read.
KINDS = (
    ("workgroup", _REDSHIFT, "list_workgroups", "workgroups", "workgroupName", None),
    ("namespace", _REDSHIFT, "list_namespaces", "namespaces", "namespaceName", None),
    ("snapshot", _REDSHIFT, "list_snapshots", "snapshots", "snapshotName", "namespaceName"),
    ("secret", "secretsmanager", "list_secrets", "SecretList", "Name", None),
    ("bucket", "s3", "list_buckets", "Buckets", "Name", None),
    ("database in Glue", "glue", "get_databases", "DatabaseList", "Name", "LocationUri"),
    ("role", "iam", "list_roles", "Roles", "RoleName", None),
    ("network", "ec2", "describe_vpcs", "Vpcs", "VpcId", "Tags"),
)


def main() -> None:
    commands = {"check": check, "left": left}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        sys.exit(f"usage: {sys.argv[0]} {{{','.join(commands)}}}")
    try:
        commands[sys.argv[1]](boto3.Session(region_name=region()))
    except (BotoCoreError, ClientError) as error:
        sys.exit(f"AWS: {error}")


def region() -> str:
    named = re.search(r'region = "([a-z0-9-]+)"', SETTINGS.read_text())
    if named is None:
        sys.exit(f"{SETTINGS} does not say in which region everything is")
    return named[1]


def check(session: Any) -> None:
    if session.get_credentials() is None:
        sys.exit("Nobody is signed in to AWS: `aws login` does it")
    me = session.client("sts").get_caller_identity()["Arn"]
    if me.endswith(":root"):
        sys.exit(f"{me} may not take on roles. It takes an IAM user, see docs/aws.md")
    print(f"Signed in as {me}")
    print(plan_of(session))
    try:
        session.client(_REDSHIFT).list_workgroups()
    except ClientError as error:
        if "ubscription" not in str(error):
            raise
        sys.exit(
            f"This account may not use Redshift: {error}. That goes away some time after an "
            "upgrade from the Free plan, or AWS's support for accounts, which is free, sees to it"
        )
    print(f"Redshift Serverless answers in {session.region_name}")
    print(f"Of this project there is: {', '.join(found(session)) or 'nothing yet'}")


def plan_of(session: Any) -> str:
    # The service has one address for all regions.
    client = session.client("freetier", region_name="us-east-1")
    try:
        plan = client.get_account_plan_state()
    except client.exceptions.ResourceNotFoundException:
        return "The account is older than the plans of AWS, so everything is open to it"
    except client.exceptions.AccessDeniedException:
        return "This user may not see which plan the account is on"
    credit = plan.get("accountPlanRemainingCredits", {"amount": 0.0, "unit": "USD"})
    rest = f"{credit['amount']:.2f} {credit['unit']} of credits left"
    if plan["accountPlanType"] == "FREE":
        sys.exit(f"The Free plan has no Redshift ({rest}). docs/aws.md says what to do")
    return f"The account is on the Paid plan, with {rest}"


def left(session: Any) -> None:
    if things := list(found(session)):
        sys.exit(f"Still on the account: {', '.join(things)}")
    print(f"Nothing of this project is left in {session.region_name}")


def found(session: Any) -> Iterator[str]:
    """Without asking Terraform, whose own list may have been lost."""
    for what, service, call, listed, called, project_in in KINDS:
        for page in session.client(service).get_paginator(call).paginate():
            for thing in page[listed]:
                if PROJECT in str(thing.get(project_in or called)):
                    yield f"{what} {thing[called]}"


if __name__ == "__main__":
    main()
