"""AWS, imitated by moto in the tests' own process: S3, Glue, roles and secrets, with what Terraform
would have made in them. The engines are not a part of it, see athena.py and redshift.py."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any

import boto3
import pytest
from moto.core.exceptions import JsonRESTError
from moto.glue.responses import GlueResponse
from moto.moto_api._internal.models import moto_api_backend
from moto.server import ThreadedMotoServer

from marketplace_lakehouse.config import AthenaSettings, AwsSettings, RedshiftSettings
from support.athena import AthenaApi
from support.rest import Request, Rest, signed
from support.role import HeldToTheRole, Names

ACCOUNT = "123456789012"
REGION = "eu-north-1"
BUCKET = "marketplace-lakehouse"
ANSWERS = "athena"
WORKGROUP = "marketplace-lakehouse"
USER, PASSWORD = "admin", "made up by AWS"


class Imitation:
    """One lake with either engine. Each has settings, as Terraform would have written them."""

    def __init__(self, address: str, secret: str) -> None:
        self.address = address
        # With Redshift's password.
        self.secret = secret
        self.with_athena = AwsSettings(
            _env_file=None,
            region=REGION,
            bucket=BUCKET,
            role=f"arn:aws:iam::{ACCOUNT}:role/platform-with-athena",
            athena=AthenaSettings(workgroup=WORKGROUP),
        )
        self.with_redshift = AwsSettings(
            _env_file=None,
            region=REGION,
            bucket=BUCKET,
            role=f"arn:aws:iam::{ACCOUNT}:role/platform-with-redshift",
            redshift=RedshiftSettings(
                host="127.0.0.1",
                database="marketplace",
                secret=secret,
                role=f"arn:aws:iam::{ACCOUNT}:role/marketplace-lakehouse-redshift",
            ),
        )
        # Whoever wants to ask Athena says first what runs the statements.
        self.athena: AthenaApi | None = None
        # What each role may do, and whose keys there are.
        self.held: HeldToTheRole
        # While this holds, a change of a table in Glue is made and the answer to it is lost.
        self.loses_answers = False
        # What the services say that moto does not know, by the name of the question.
        self.answers: dict[str, dict[str, Any]] = {
            "AWSFreeTierService.GetAccountPlanState": {"accountPlanType": "PAID"},
            "RedshiftServerless.ListWorkgroups": {"workgroups": []},
            "RedshiftServerless.ListNamespaces": {"namespaces": []},
            "RedshiftServerless.ListSnapshots": {"snapshots": []},
        }

    def in_front_of(self, aws: Any) -> Any:
        """Both are WSGI applications."""
        athena = Rest("athena")

        def answer(request: Request, respond: Any) -> Iterable[bytes]:
            said = self.answers.get(request.get("HTTP_X_AMZ_TARGET", ""))
            if signed(request)[1] == "athena":
                operation, asked = athena.asked(request)
                if "Quer" in operation:
                    said = self._of_athena(operation, asked)
            if said is None:
                return aws(request, respond)  # type: ignore[no-any-return]
            # An error says of which type it is.
            code = "400 Bad Request" if "__type" in said else "200 OK"
            respond(code, [("Content-Type", "application/json")])
            return [json.dumps(said).encode()]

        return answer

    def _of_athena(self, operation: str, asked: dict[str, Any]) -> dict[str, Any]:
        assert self.athena is not None, "nobody has said what runs the statements"
        try:
            return self.athena(operation, asked)
        except ValueError as error:
            return {"__type": "InvalidRequestException", "Message": str(error)}


@contextmanager
def imitated_aws(host: str = "127.0.0.1") -> Iterator[Imitation]:
    """Every client of AWS that is made in the meantime goes there, and none to AWS itself."""
    # It would tell of every request.
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address=host, port=0, verbose=False)
    server.start()
    _, port = server.get_host_and_port()
    address = f"http://{host}:{port}"
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("AWS_ENDPOINT_URL", address)
        patch.setenv("AWS_ACCESS_KEY_ID", "somebody")
        patch.setenv("AWS_SECRET_ACCESS_KEY", "who is signed in")
        for name in ("AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
            patch.delenv(name, raising=False)
        for name in ("AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"):
            patch.setenv(name, "/dev/null")
        patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
        secret = _made_by_terraform()
        imitation = Imitation(address, secret)
        _behave_like_glue(patch, imitation)
        web = server._server
        assert web is not None
        names = Names(
            bucket=f"arn:aws:s3:::{BUCKET}",
            answers=ANSWERS,
            glue=f"arn:aws:glue:{REGION}:{ACCOUNT}",
            workgroup=f"arn:aws:athena:{REGION}:{ACCOUNT}:workgroup/{WORKGROUP}",
            secret=secret,
        )
        engines = {imitation.with_athena.role: "athena", imitation.with_redshift.role: "redshift"}
        web.app = imitation.held = HeldToTheRole(imitation.in_front_of(web.app), names, engines)
        try:
            yield imitation
        finally:
            server.stop()
            # It is not the server that has everything, but this process.
            moto_api_backend.reset()


def _made_by_terraform() -> str:
    """Returns the secret of Redshift."""
    session = boto3.Session(region_name=REGION)
    session.client("s3").create_bucket(
        Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION}
    )
    for name in ("bronze", "history", "prep", "marts"):
        session.client("glue").create_database(
            DatabaseInput={"Name": name, "LocationUri": f"s3://{BUCKET}/{name}"}
        )
    session.client("athena").create_work_group(
        Name=WORKGROUP,
        Configuration={
            "EnforceWorkGroupConfiguration": True,
            "ResultConfiguration": {"OutputLocation": f"s3://{BUCKET}/{ANSWERS}/"},
        },
    )
    secret: str = session.client("secretsmanager").create_secret(
        Name="redshift!marketplace-lakehouse-admin",
        SecretString=json.dumps({"username": USER, "password": PASSWORD}),
    )["ARN"]
    return secret


def _behave_like_glue(patch: pytest.MonkeyPatch, imitation: Imitation) -> None:
    """moto changes a table for everybody who asks. Glue does it only for who knows its present
    version."""
    change = GlueResponse.update_table

    def update_table(self: GlueResponse) -> Any:
        table = self.glue_backend.get_table(
            self._get_param("DatabaseName"), self._get_param("TableInput")["Name"]
        )
        if self._get_param("VersionId") != table.as_dict()["VersionId"]:
            raise JsonRESTError(
                "ConcurrentModificationException",
                "Update table failed due to concurrent modifications.",
            )
        answer = change(self)
        if imitation.loses_answers:
            # The client is told that something went wrong, and most clients ask again.
            raise RuntimeError("nobody will hear of this")
        return answer

    patch.setattr(GlueResponse, "update_table", update_table)
