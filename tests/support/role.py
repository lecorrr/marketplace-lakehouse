"""Holds the platform to the role that Terraform makes for it. The imitated AWS would let it do
anything, and the real one would refuse the first thing that was forgotten in the role's policy."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from string import Template
from typing import Any
from urllib.parse import parse_qs
from xml.etree import ElementTree

from support.rest import Request, Rest, body_of, signed

INFRASTRUCTURE = Path(__file__).parents[2] / "infrastructure"

_BY_METHOD = {
    "GET": "s3:GetObject",
    "HEAD": "s3:GetObject",
    "PUT": "s3:PutObject",
    "POST": "s3:PutObject",
    "DELETE": "s3:DeleteObject",
}

Asked = Iterator[tuple[str, str]]


@dataclass(frozen=True)
class Names:
    """What Terraform makes, as policies call it."""

    bucket: str
    # The folder in it for what Athena answers.
    answers: str
    # How the names of everything in Glue begin.
    glue: str
    workgroup: str
    secret: str


class HeldToTheRole:
    """Stands in front of the imitated AWS, which is a WSGI application."""

    def __init__(self, aws: Any, names: Names, engines: Mapping[str, str]) -> None:
        """`engines` says for each role, by its ARN, with which engine it was made."""
        self._aws = aws
        self._names = names
        self._may = {role: _policies(engine, names) for role, engine in engines.items()}
        self._athena = Rest("athena")
        # Which keys belong to a role. All others are those of a person, who may do anything.
        self.keys: dict[str, str] = {}

    def __call__(self, request: Request, respond: Any) -> Iterable[bytes]:
        key, service = signed(request)
        role = self.keys.get(key)
        if role is not None:
            for action, resource in self._asked_for(request, service):
                if not self._allows(role, action, resource):
                    respond("403 Forbidden", [])
                    why = f"the role may not do {action} on {resource}"
                    return [_refusal(why, in_xml=service == "s3")]
        if service == "sts":
            return self._remember(request, respond)
        return self._aws(request, respond)  # type: ignore[no-any-return]

    def _remember(self, request: Request, respond: Any) -> Iterable[bytes]:
        """Whose keys STS gives to somebody who takes on a role."""
        asked = parse_qs(body_of(request).decode())
        answer = b"".join(self._aws(request, respond))
        if asked["Action"] == ["AssumeRole"]:
            for key in re.findall(rb"<AccessKeyId>(\w+)</AccessKeyId>", answer):
                self.keys[key.decode()] = asked["RoleArn"][0]
        return [answer]

    def _allows(self, role: str, action: str, resource: str) -> bool:
        return any(
            _matches(action, rule["Action"]) and _matches(resource, rule["Resource"])
            for rule in self._may[role]
        )

    def _asked_for(self, request: Request, service: str) -> Asked:
        """Actions and the resources they are for, in the words of policies."""
        match service:
            case "s3":
                return _asked_of_s3(request)
            case "athena":
                return self._asked_of_athena(*self._athena.asked(request))
            case "sts":
                # Everybody may ask who he is.
                return iter(())
        operation = request["HTTP_X_AMZ_TARGET"].partition(".")[2]
        body = json.loads(body_of(request))
        if service == "glue":
            return self._asked_of_glue(operation, body)
        return iter([(f"{service}:{operation}", body.get("SecretId", "*"))])

    def _asked_of_glue(self, operation: str, body: dict[str, Any]) -> Asked:
        """Glue wants a table's database and the whole catalog to be allowed too."""
        action, glue = f"glue:{operation}", self._names.glue
        yield action, f"{glue}:catalog"
        if "Database" in operation:
            yield action, f"{glue}:database/{body.get('Name', '*')}"
            return
        database = body["DatabaseName"]
        table = body.get("Name") or body.get("TableName") or body.get("TableInput", {}).get("Name")
        yield action, f"{glue}:database/{database}"
        yield action, f"{glue}:table/{database}/{table or '*'}"

    def _asked_of_athena(self, operation: str, body: dict[str, Any]) -> Asked:
        """It writes and reads its answers with the rights of whoever asks."""
        name = body.get("WorkGroup")
        workgroup = self._names.workgroup
        yield f"athena:{operation}", f"{workgroup.rpartition('/')[0]}/{name}" if name else workgroup
        answers = f"{self._names.bucket}/{self._names.answers}/answer.csv"
        if operation == "StartQueryExecution":
            yield "s3:GetBucketLocation", self._names.bucket
            yield "s3:PutObject", answers
        elif operation == "GetQueryResults":
            yield "s3:GetObject", answers


def _policies(engine: str, names: Names) -> list[dict[str, Any]]:
    """What Terraform lets the platform do when this is the engine."""
    rules: list[dict[str, Any]] = []
    for file in ("policies/platform.json.tftpl", f"{engine}/platform.json.tftpl"):
        text = Template((INFRASTRUCTURE / file).read_text()).substitute(asdict(names))
        rules += json.loads(text)["Statement"]
    # More than this is not understood here.
    assert all(rule.keys() == {"Sid", "Effect", "Action", "Resource"} for rule in rules)
    assert all(rule["Effect"] == "Allow" for rule in rules)
    return rules


def _asked_of_s3(request: Request) -> Asked:
    method = request["REQUEST_METHOD"]
    query = parse_qs(request.get("QUERY_STRING", ""), keep_blank_values=True)
    bucket, _, key = request["PATH_INFO"].strip("/").partition("/")
    if key:
        aborted = method == "DELETE" and "uploadId" in query
        action = "s3:AbortMultipartUpload" if aborted else _BY_METHOD[method]
        yield action, f"arn:aws:s3:::{bucket}/{key}"
    elif method == "POST" and "delete" in query:
        for found in ElementTree.fromstring(body_of(request)).iter():  # noqa: S314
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


def _refusal(why: str, *, in_xml: bool) -> bytes:
    if in_xml:
        return f"<Error><Code>AccessDenied</Code><Message>{why}</Message></Error>".encode()
    return json.dumps({"__type": "AccessDeniedException", "Message": why}).encode()
