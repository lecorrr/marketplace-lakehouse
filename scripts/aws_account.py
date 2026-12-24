"""What Terraform does not say about an AWS account: whether it can have this project with one
engine or the other (`check`), whether what was made works yet (`ready`), and whether anything of
the project is there still (`left`)."""

from __future__ import annotations

import re
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

# It is in the name, the address or the tags of whatever Terraform makes.
PROJECT = "marketplace-lakehouse"
SETTINGS = Path(__file__).parents[1] / "infrastructure/variables.tf"

_REDSHIFT = "redshift-serverless"
_PATIENCE_SECONDS = 120

# What each engine is called, and what to ask it that needs no rights in this project.
ENGINES = {
    "athena": ("Athena", "athena", "list_work_groups"),
    "redshift": ("Redshift Serverless", _REDSHIFT, "list_workgroups"),
}

# How to list each kind of things, what a thing is called, and where the project is to be read.
KINDS = (
    ("workgroup of Athena", "athena", "list_work_groups", "WorkGroups", "Name", None),
    ("workgroup of Redshift", _REDSHIFT, "list_workgroups", "workgroups", "workgroupName", None),
    ("namespace", _REDSHIFT, "list_namespaces", "namespaces", "namespaceName", None),
    ("snapshot", _REDSHIFT, "list_snapshots", "snapshots", "snapshotName", "namespaceName"),
    ("secret", "secretsmanager", "list_secrets", "SecretList", "Name", None),
    ("bucket", "s3", "list_buckets", "Buckets", "Name", None),
    ("database in Glue", "glue", "get_databases", "DatabaseList", "Name", "LocationUri"),
    ("role", "iam", "list_roles", "Roles", "RoleName", None),
    ("network", "ec2", "describe_vpcs", "Vpcs", "VpcId", "Tags"),
)


def main() -> None:
    session = boto3.Session(region_name=region())
    try:
        match sys.argv[1:]:
            case ["check", engine] if engine in ENGINES:
                check(session, engine)
            case ["ready"]:
                ready()
            case ["left"]:
                left(session)
            case _:
                sys.exit(f"usage: {sys.argv[0]} check {{{','.join(ENGINES)}}} | ready | left")
    except (BotoCoreError, ClientError) as error:
        sys.exit(f"AWS: {error}")


def region() -> str:
    named = re.search(r'region = "([a-z0-9-]+)"', SETTINGS.read_text())
    if named is None:
        sys.exit(f"{SETTINGS} does not say in which region everything is")
    return named[1]


def check(session: Any, engine: str) -> None:
    if session.get_credentials() is None:
        sys.exit("Nobody is signed in to AWS: `aws login` does it")
    me = session.client("sts").get_caller_identity()["Arn"]
    if me.endswith(":root"):
        sys.exit(f"{me} may not take on roles. It takes an IAM user, see docs/aws.md")
    print(f"Signed in as {me}")
    plan, said = plan_of(session)
    print(said)
    if plan == "FREE" and engine == "redshift":
        sys.exit(
            "The Free plan has no Redshift. `make aws-up ENGINE=athena` works on it, and "
            "docs/aws.md says what an upgrade means"
        )
    name, service, question = ENGINES[engine]
    try:
        getattr(session.client(service), question)()
    except ClientError as error:
        if not _has_no_subscription(error):
            raise
        sys.exit(
            f"This account may not use {name}: {error}. After an upgrade from the Free plan that "
            "goes away by itself, or AWS's support for accounts, which is free, sees to it"
        )
    print(f"{name} answers in {session.region_name}")
    print(f"Of this project there is: {', '.join(found(session, plan)) or 'nothing yet'}")


def plan_of(session: Any) -> tuple[str | None, str]:
    """The plan, if it is known, and what there is to say about it."""
    # The service has one address for all regions.
    client = session.client("freetier", region_name="us-east-1")
    try:
        plan = client.get_account_plan_state()
    except client.exceptions.ResourceNotFoundException:
        return None, "The account is older than the plans of AWS, so everything is open to it"
    except client.exceptions.AccessDeniedException:
        return None, "This user may not see which plan the account is on"
    credit = plan.get("accountPlanRemainingCredits", {"amount": 0.0, "unit": "USD"})
    kind = plan["accountPlanType"]
    rest = f"{credit['amount']:.2f} {credit['unit']} of credits left"
    return kind, f"The account is on the {kind.capitalize()} plan, with {rest}"


def ready() -> None:
    """Asks the engine something as the platform does, in its role. Rights that have just been
    given take a while to arrive everywhere at AWS."""
    # The rest of this script does without the platform.
    from marketplace_lakehouse.config import AwsSettings
    from marketplace_lakehouse.errors import LakeError
    from marketplace_lakehouse.lake.aws import LakeOnAws

    engine = LakeOnAws(AwsSettings(), loaded="bronze", history="history").engine
    deadline = time.monotonic() + _PATIENCE_SECONDS
    while True:
        try:
            engine.prepare()
            engine.query("SELECT 1 AS one")
        except (LakeError, BotoCoreError, ClientError) as error:
            if time.monotonic() > deadline:
                sys.exit(f"The lake is there, and its engine cannot be asked: {error}")
            time.sleep(5)
        else:
            print("The lake is there, and its engine answers. `mlh --aws demo` fills it")
            return


def left(session: Any) -> None:
    plan, _ = plan_of(session)
    if things := list(found(session, plan)):
        sys.exit(f"Still on the account: {', '.join(things)}")
    print(f"Nothing of this project is left in {session.region_name}")


def found(session: Any, plan: str | None) -> Iterator[str]:
    """Without asking Terraform, whose own list may have been lost."""
    for what, service, question, listed, called, project_in in KINDS:
        if service == _REDSHIFT and plan == "FREE":
            continue
        try:
            for thing in _all(session.client(service), question, listed):
                if PROJECT in str(thing.get(project_in or called)):
                    yield f"{what} {thing[called]}"
        except ClientError as error:
            # An account that may not use a service has nothing there either.
            if not _has_no_subscription(error):
                raise


def _all(client: Any, question: str, listed: str) -> Iterator[dict[str, Any]]:
    # The few that have no pages for boto3 have room for fifty things in one answer.
    pages = (
        client.get_paginator(question).paginate()
        if client.can_paginate(question)
        else [getattr(client, question)()]
    )
    for page in pages:
        yield from page[listed]


def _has_no_subscription(error: ClientError) -> bool:
    return "ubscription" in str(error)


if __name__ == "__main__":
    main()
