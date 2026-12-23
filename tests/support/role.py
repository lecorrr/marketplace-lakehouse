"""Holds the platform to the role that Terraform makes for it. The imitated AWS would let it do
anything, and the real one would refuse the first thing that was forgotten in the role's policy."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from fnmatch import fnmatchcase
from io import BytesIO
from pathlib import Path
from string import Template
from typing import Any
from urllib.parse import parse_qs
from xml.etree import ElementTree

POLICY = Path(__file__).parents[2] / "infrastructure/policies/platform.json.tftpl"

# The keys that belong to a role begin like this, and those of a person do not.
_OF_A_ROLE = "Credential=ASIA"
_BY_METHOD = {
    "GET": "s3:GetObject",
    "HEAD": "s3:GetObject",
    "PUT": "s3:PutObject",
    "POST": "s3:PutObject",
    "DELETE": "s3:DeleteObject",
}

Asked = Iterator[tuple[str, str]]


class HeldToTheRole:
    """Stands in front of the imitated AWS, which is a WSGI application."""

    def __init__(self, aws: Any, *, bucket: str, glue: str, secret: str) -> None:
        self._aws = aws
        self._glue = glue
        filled = Template(POLICY.read_text()).substitute(bucket=bucket, glue=glue, secret=secret)
        self._allowed = json.loads(filled)["Statement"]
        # More than this is not understood here.
        assert all(rule.keys() == {"Sid", "Effect", "Action", "Resource"} for rule in self._allowed)
        assert all(rule["Effect"] == "Allow" for rule in self._allowed)

    def __call__(self, request: dict[str, Any], respond: Any) -> Iterable[bytes]:
        if _OF_A_ROLE in request.get("HTTP_AUTHORIZATION", ""):
            for action, resource in self._asked_for(request):
                if not self.allows(action, resource):
                    respond("403 Forbidden", [])
                    return [_refusal(f"the role may not do {action} on {resource}", request)]
        return self._aws(request, respond)  # type: ignore[no-any-return]

    def allows(self, action: str, resource: str) -> bool:
        return any(
            _matches(action, rule["Action"]) and _matches(resource, rule["Resource"])
            for rule in self._allowed
        )

    def _asked_for(self, request: dict[str, Any]) -> Asked:
        """Actions and the resources they are for, in the words of policies."""
        target = request.get("HTTP_X_AMZ_TARGET")
        if target is None:
            return _asked_of_s3(request)
        service, operation = target.split(".")
        body = json.loads(_body_of(request))
        if service == "AWSGlue":
            return self._asked_of_glue(operation, body)
        return iter([(f"{service}:{operation}", body.get("SecretId", "*"))])

    def _asked_of_glue(self, operation: str, body: dict[str, Any]) -> Asked:
        """Glue wants a table's database and the whole catalog to be allowed too."""
        action = f"glue:{operation}"
        yield action, f"{self._glue}:catalog"
        if "Database" in operation:
            yield action, f"{self._glue}:database/{body.get('Name', '*')}"
            return
        database = body["DatabaseName"]
        table = body.get("Name") or body.get("TableInput", {}).get("Name", "*")
        yield action, f"{self._glue}:database/{database}"
        yield action, f"{self._glue}:table/{database}/{table}"


def _asked_of_s3(request: dict[str, Any]) -> Asked:
    method = request["REQUEST_METHOD"]
    query = parse_qs(request.get("QUERY_STRING", ""), keep_blank_values=True)
    bucket, _, key = request["PATH_INFO"].strip("/").partition("/")
    if key:
        aborted = method == "DELETE" and "uploadId" in query
        action = "s3:AbortMultipartUpload" if aborted else _BY_METHOD[method]
        yield action, f"arn:aws:s3:::{bucket}/{key}"
    elif method == "POST" and "delete" in query:
        for found in ElementTree.fromstring(_body_of(request)).iter():  # noqa: S314
            if found.tag.endswith("Key"):
                yield "s3:DeleteObject", f"arn:aws:s3:::{bucket}/{found.text}"
    elif method in ("GET", "HEAD") and bucket and query.keys() <= _OF_A_LIST:
        yield "s3:ListBucket", f"arn:aws:s3:::{bucket}"
    else:
        yield f"s3:{method} {'&'.join(query)}", f"arn:aws:s3:::{bucket}"


_OF_A_LIST = {"list-type", "prefix", "delimiter", "max-keys", "continuation-token", "encoding-type"}


def _matches(what: str, patterns: str | list[str]) -> bool:
    listed = [patterns] if isinstance(patterns, str) else patterns
    return any(fnmatchcase(what, pattern) for pattern in listed)


def _body_of(request: dict[str, Any]) -> bytes:
    """It can be read only once, so it is put back for whoever comes next."""
    body: bytes = request["wsgi.input"].read(int(request.get("CONTENT_LENGTH") or 0))
    request["wsgi.input"] = BytesIO(body)
    return body


def _refusal(why: str, request: dict[str, Any]) -> bytes:
    if "HTTP_X_AMZ_TARGET" in request:
        return json.dumps({"__type": "AccessDeniedException", "Message": why}).encode()
    return f"<Error><Code>AccessDenied</Code><Message>{why}</Message></Error>".encode()
