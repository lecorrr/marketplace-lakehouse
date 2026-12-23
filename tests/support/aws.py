"""AWS, imitated by moto in the tests' own process: S3, Glue, roles and secrets, with what Terraform
would have made in them. Redshift's tables are not a part of it, see redshift.py."""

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

from marketplace_lakehouse.config import AwsSettings
from support.role import HeldToTheRole

ACCOUNT = "123456789012"
REGION = "eu-north-1"
BUCKET = "marketplace-lakehouse"
USER, PASSWORD = "admin", "made up by AWS"


class Imitation:
    """`settings` are those that Terraform would have written."""

    def __init__(self, settings: AwsSettings) -> None:
        self.settings = settings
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

        def answer(request: dict[str, Any], respond: Any) -> Iterable[bytes]:
            question = request.get("HTTP_X_AMZ_TARGET")
            if question not in self.answers:
                return aws(request, respond)  # type: ignore[no-any-return]
            said = self.answers[question]
            # An error says of which type it is.
            code = "400 Bad Request" if "__type" in said else "200 OK"
            respond(code, [("Content-Type", "application/x-amz-json-1.1")])
            return [json.dumps(said).encode()]

        return answer


@contextmanager
def imitated_aws() -> Iterator[Imitation]:
    """Every client of AWS that is made in the meantime goes there, and none to AWS itself."""
    # It would tell of every request.
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("AWS_ENDPOINT_URL", f"http://{host}:{port}")
        patch.setenv("AWS_ACCESS_KEY_ID", "somebody")
        patch.setenv("AWS_SECRET_ACCESS_KEY", "who is signed in")
        for name in ("AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE"):
            patch.delenv(name, raising=False)
        for name in ("AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"):
            patch.setenv(name, "/dev/null")
        patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
        imitation = Imitation(_made_by_terraform())
        _behave_like_glue(patch, imitation)
        web = server._server
        assert web is not None
        web.app = HeldToTheRole(
            imitation.in_front_of(web.app),
            bucket=f"arn:aws:s3:::{BUCKET}",
            glue=f"arn:aws:glue:{REGION}:{ACCOUNT}",
            secret=imitation.settings.redshift_secret,
        )
        try:
            yield imitation
        finally:
            server.stop()
            # It is not the server that has everything, but this process.
            moto_api_backend.reset()


def _made_by_terraform() -> AwsSettings:
    session = boto3.Session(region_name=REGION)
    session.client("s3").create_bucket(
        Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION}
    )
    for name in ("bronze", "history"):
        session.client("glue").create_database(
            DatabaseInput={"Name": name, "LocationUri": f"s3://{BUCKET}/{name}"}
        )
    secret = session.client("secretsmanager").create_secret(
        Name="redshift!marketplace-lakehouse-admin",
        SecretString=json.dumps({"username": USER, "password": PASSWORD}),
    )
    return AwsSettings(
        _env_file=None,
        region=REGION,
        bucket=BUCKET,
        role=f"arn:aws:iam::{ACCOUNT}:role/marketplace-lakehouse-platform",
        redshift_host="127.0.0.1",
        redshift_database="marketplace",
        redshift_secret=secret["ARN"],
        redshift_role=f"arn:aws:iam::{ACCOUNT}:role/marketplace-lakehouse-redshift",
    )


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
