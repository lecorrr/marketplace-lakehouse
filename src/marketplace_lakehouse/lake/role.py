"""The platform's role on AWS.

The platform does not work with the rights of the person who starts it. It takes on a role that may
touch the lake and nothing else, with keys that are good for an hour and are replaced in time.
"""

from __future__ import annotations

from typing import NamedTuple

import boto3
from botocore.credentials import (
    AssumeRoleCredentialFetcher,
    CredentialProvider,
    DeferredRefreshableCredentials,
)
from botocore.exceptions import BotoCoreError, ClientError
from botocore.session import get_session

from marketplace_lakehouse.errors import LakeError


class Keys(NamedTuple):
    key: str
    secret: str
    # Empty for the keys of a user. Those of a role are worth nothing without it.
    token: str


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
        keys_of(in_role)
    except (BotoCoreError, ClientError) as error:
        raise LakeError(
            f"cannot take on the role {role}: {error}. `make aws-check` says who is signed in"
        ) from error
    return in_role


def keys_of(session: boto3.Session) -> Keys:
    """The keys of the moment."""
    credentials = session.get_credentials()
    keys = credentials.get_frozen_credentials() if credentials else None
    if keys is None or not keys.access_key or not keys.secret_key:
        raise LakeError("there are no keys for AWS")
    return Keys(keys.access_key, keys.secret_key, keys.token or "")


class _InRole(CredentialProvider):
    METHOD = CANONICAL_NAME = "custom-role"

    def __init__(self, fetcher: AssumeRoleCredentialFetcher) -> None:
        super().__init__()
        self._fetcher = fetcher

    def load(self) -> DeferredRefreshableCredentials:
        return DeferredRefreshableCredentials(self._fetcher.fetch_credentials, self.METHOD)
