"""The bucket sellers put their files into. Nobody tidies it up, and anything can be in it."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.errors import SourceError

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client


@dataclass(frozen=True)
class InboxFile:
    name: str
    etag: str
    uploaded_at: datetime
    bytes: int


class Inbox:
    def __init__(self, settings: Settings) -> None:
        self._bucket = settings.inbox_bucket
        # A folder for each shop, so that a test's files are not another one's.
        self._folder = f"{settings.shop_database}/"
        self._where = f"the inbox at {settings.s3_endpoint}"
        self._client: S3Client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key.get_secret_value(),
            aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
            config=Config(
                s3={"addressing_style": "path"},
                retries={"mode": "standard", "max_attempts": 5},
                connect_timeout=5,
            ),
        )

    def create(self) -> None:
        """Safe to repeat."""
        with self._explained(), suppress(self._client.exceptions.BucketAlreadyOwnedByYou):
            self._client.create_bucket(Bucket=self._bucket)

    def files(self) -> list[InboxFile]:
        """What is there now, in the order it was uploaded."""
        with self._explained():
            pages = self._client.get_paginator("list_objects_v2").paginate(
                Bucket=self._bucket, Prefix=self._folder
            )
            found = [
                InboxFile(
                    name=item["Key"].removeprefix(self._folder),
                    etag=item["ETag"].strip('"'),
                    uploaded_at=item["LastModified"],
                    bytes=item["Size"],
                )
                for page in pages
                for item in page.get("Contents", [])
            ]
        return sorted(found, key=lambda file: (file.uploaded_at, file.name))

    def read(self, file: InboxFile) -> bytes | None:
        """The content, or None if the file has been replaced or deleted since it was listed."""
        with self._explained():
            try:
                answer = self._client.get_object(
                    Bucket=self._bucket, Key=self._folder + file.name, IfMatch=f'"{file.etag}"'
                )
            except ClientError as error:
                if error.response["Error"]["Code"] in ("PreconditionFailed", "NoSuchKey"):
                    return None
                raise
            return answer["Body"].read()

    def put(self, name: str, content: bytes) -> None:
        with self._explained():
            self._client.put_object(Bucket=self._bucket, Key=self._folder + name, Body=content)

    def empty(self) -> None:
        names = [file.name for file in self.files()]
        with self._explained():
            for first in range(0, len(names), 1000):
                self._client.delete_objects(
                    Bucket=self._bucket,
                    Delete={
                        "Objects": [
                            {"Key": self._folder + name} for name in names[first : first + 1000]
                        ]
                    },
                )

    @contextmanager
    def _explained(self) -> Iterator[None]:
        try:
            yield
        except (BotoCoreError, ClientError) as error:
            raise SourceError(f"{self._where}: {error}") from error
