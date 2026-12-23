"""The lake on AWS: the files are in S3, Glue is the catalog, and Redshift runs SQL. Terraform makes
all three, see infrastructure/.

The platform does not work with the rights of the person who starts it. It takes on a role that may
touch the lake and nothing else, with keys that are good for an hour and are replaced in time.
"""

from __future__ import annotations

from collections.abc import Iterable
from functools import cached_property
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.credentials import (
    AssumeRoleCredentialFetcher,
    CredentialProvider,
    DeferredRefreshableCredentials,
)
from botocore.exceptions import BotoCoreError, ClientError
from botocore.session import get_session
from pyiceberg.catalog.glue import GlueCatalog
from pyiceberg.io import FileIO
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties

from marketplace_lakehouse.config import AwsSettings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.redshift import Redshift


class LakeOnAws:
    def __init__(self, aws: AwsSettings, *, loaded: str, history: str) -> None:
        """`loaded` and `history` are the two databases in Glue."""
        self._aws = aws
        self._databases = (loaded, history)
        self._history = history

    @cached_property
    def _session(self) -> boto3.Session:
        return session_with(self._aws.role, self._aws.region)

    @cached_property
    def catalog(self) -> GlueLake:
        return GlueLake(self._session, self._aws.bucket)

    @cached_property
    def engine(self) -> Redshift:
        return Redshift(self._aws, self._history, self._session)

    def prepare(self) -> None:
        """Everything but the schema that shows Redshift the history is there already."""
        self.engine.prepare()

    def empty(self) -> None:
        """The bucket and the two databases stay: they are Terraform's."""
        self.catalog.purge_tables(self._databases)
        self.engine.forget()


def session_with(role: str, region: str) -> boto3.Session:
    """A session in this role, which whoever is signed in takes on."""
    signed_in = boto3.Session(region_name=region)
    session = get_session()
    try:
        keys = signed_in.get_credentials()
        if keys is None:
            raise LakeError("nobody is signed in to AWS: `aws login` does it")
        fetcher = AssumeRoleCredentialFetcher(
            signed_in.client,
            keys,
            role,
            extra_args={"RoleSessionName": "mlh"},
        )
        session.get_component("credential_provider").insert_before("env", _InRole(fetcher))
        in_role = boto3.Session(botocore_session=session, region_name=region)
        _keys_of(in_role)
    except (BotoCoreError, ClientError) as error:
        raise LakeError(
            f"cannot take on the role {role}: {error}. `make aws-check` says who is signed in"
        ) from error
    return in_role


class _InRole(CredentialProvider):
    METHOD = CANONICAL_NAME = "custom-role"

    def __init__(self, fetcher: AssumeRoleCredentialFetcher) -> None:
        super().__init__()
        self._fetcher = fetcher

    def load(self) -> DeferredRefreshableCredentials:
        return DeferredRefreshableCredentials(self._fetcher.fetch_credentials, self.METHOD)


def _keys_of(session: boto3.Session) -> dict[str, str]:
    """The keys of the moment, under PyIceberg's names for them."""
    credentials = session.get_credentials()
    if credentials is None:
        raise LakeError("there are no keys for AWS")
    keys = credentials.get_frozen_credentials()
    named = {
        "s3.access-key-id": keys.access_key,
        "s3.secret-access-key": keys.secret_key,
        "s3.session-token": keys.token,
    }
    return {name: key for name, key in named.items() if key is not None}


class GlueLake(GlueCatalog):
    """PyIceberg's catalog for Glue, for keys that change, and for a line that can break."""

    def __init__(self, session: boto3.Session, bucket: str) -> None:
        store = session.resource("s3")
        properties = {"warehouse": f"s3://{bucket}", "s3.region": session.region_name}
        address = store.meta.client.meta.endpoint_url
        if not address.endswith(".amazonaws.com"):
            # boto3 has been told to go somewhere else (AWS_ENDPOINT_URL). PyArrow, which reads and
            # writes the tables' files, does not know of that.
            properties["s3.endpoint"] = address
        super().__init__("lake", session.client("glue"), **properties)
        self._session = session
        self._bucket = store.Bucket(bucket)
        self._not_again = session.client("glue", config=Config(retries={"total_max_attempts": 1}))

    def _load_file_io(
        self, properties: Properties = EMPTY_DICT, location: str | None = None
    ) -> FileIO:
        """Every table is opened with the keys of the moment. PyArrow could not renew them."""
        return super()._load_file_io({**properties, **_keys_of(self._session)}, location)

    def _update_glue_table(self, *what: Any, **more: Any) -> None:
        """Sends a commit once and never again by itself.

        When an answer is lost on the way, the client of AWS asks again. Glue has the commit by
        then and refuses the second one, because the table is not what it was. PyIceberg takes
        that for a commit that has failed, and deletes the files that the table now consists of.
        Without the second try the outcome is unknown, PyIceberg deletes nothing, and the next load
        goes on from wherever the table is.
        """
        patient, self.glue = self.glue, self._not_again
        try:
            super()._update_glue_table(*what, **more)
        finally:
            self.glue = patient

    def create_namespace_if_not_exists(
        self, namespace: str | Identifier, properties: Properties = EMPTY_DICT
    ) -> None:
        """The databases are Terraform's, and the role may not make any."""
        if not self.namespace_exists(namespace):
            raise LakeError(f"Glue has no database {namespace}: `make aws-up` makes it")

    def _get_default_warehouse_location(self, database_name: str, table_name: str) -> str:
        """A folder that no other table ever gets, whatever its name, so that a table can be
        deleted with its folder."""
        folder = super()._get_default_warehouse_location(database_name, table_name)
        return f"{folder}-{uuid4().hex[:8]}"

    def purge_table(self, identifier: str | Identifier) -> None:
        """PyIceberg would look for the table's files and delete one after the other."""
        folder = self.load_table(identifier).location().removeprefix(f"s3://{self._bucket.name}/")
        self.drop_table(identifier)
        self._bucket.objects.filter(Prefix=f"{folder}/").delete()

    def purge_tables(self, namespaces: Iterable[str]) -> None:
        for namespace in namespaces:
            for table in self.list_tables(namespace):
                self.purge_table(table)
