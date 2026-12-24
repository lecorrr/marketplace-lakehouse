"""The lake on AWS: the files are in S3, Glue is the catalog, and Athena or Redshift runs SQL.
Terraform makes what they need, see infrastructure/."""

from __future__ import annotations

from collections.abc import Iterable
from functools import cached_property, partial
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config
from pyiceberg.catalog.glue import GlueCatalog
from pyiceberg.io import FileIO
from pyiceberg.typedef import EMPTY_DICT, Identifier, Properties

from marketplace_lakehouse.config import AthenaSettings, AwsSettings, RedshiftSettings
from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.athena import Athena
from marketplace_lakehouse.lake.place import MADE_BY_DBT, Engine
from marketplace_lakehouse.lake.redshift import Redshift
from marketplace_lakehouse.lake.role import keys_of, session_with


class LakeOnAws:
    def __init__(self, aws: AwsSettings, *, loaded: str, history: str) -> None:
        """`loaded` and `history` are databases in Glue."""
        self._aws = aws
        self._loaded = loaded
        self._history = history

    @cached_property
    def _session(self) -> boto3.Session:
        return session_with(self._aws.role, self._aws.region)

    @cached_property
    def catalog(self) -> GlueLake:
        return GlueLake(self._session, self._aws.bucket)

    @cached_property
    def engine(self) -> Engine:
        aws = self._aws
        match aws.engine:
            case AthenaSettings(workgroup=workgroup):
                in_role = partial(session_with, aws.role, aws.region)
                return Athena(aws.region, aws.bucket, workgroup, in_role)
            case RedshiftSettings() as redshift:
                return Redshift(aws.region, redshift, self._history, self._session)

    def prepare(self) -> None:
        """The bucket and the databases are Terraform's, and there already."""
        self.engine.prepare()

    def empty(self) -> None:
        """They stay too."""
        self.catalog.purge_tables([self._loaded, self._history])
        if self._aws.athena is not None:
            # What dbt has made there are tables of the lake.
            self.catalog.purge_tables(MADE_BY_DBT)
        self.engine.forget()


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
        key, secret, token = keys_of(self._session)
        keys = {"s3.access-key-id": key, "s3.secret-access-key": secret}
        if token:
            keys["s3.session-token"] = token
        return super()._load_file_io({**properties, **keys}, location)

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
        """PyIceberg would look for the table's files and delete one after the other. This asks only
        Glue, so it also works on what is left when dbt has been stopped: dbt deletes the files of
        a table before the table."""
        database, name = self.identifier_to_database_and_table(identifier)
        location = self._get_glue_table(database, name)["StorageDescriptor"]["Location"]
        folder = location.removeprefix(f"s3://{self._bucket.name}/")
        self.drop_table(identifier)
        self._bucket.objects.filter(Prefix=f"{folder}/").delete()

    def purge_tables(self, namespaces: Iterable[str]) -> None:
        for namespace in namespaces:
            for table in self.list_tables(namespace):
                self.purge_table(table)
