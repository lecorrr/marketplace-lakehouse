"""Requests to the services of AWS, read by their descriptions in botocore."""

from __future__ import annotations

import json
import re
from io import BytesIO
from typing import Any
from urllib.parse import parse_qs, unquote

from botocore.model import OperationModel
from botocore.session import get_session

_SIGNED = re.compile(r"Credential=(?P<key>\w+)/\d+/[\w-]+/(?P<service>[\w-]+)/aws4_request")
_IN_PATH = re.compile(r"\\{(\w+)\\}")

# A WSGI application gets this as the first argument.
Request = dict[str, Any]


def signed(request: Request) -> tuple[str, str]:
    """The key that somebody has signed it with, and the service it is for."""
    found = _SIGNED.search(request.get("HTTP_AUTHORIZATION", ""))
    return (found["key"], found["service"]) if found else ("", "")


def body_of(request: Request) -> bytes:
    """It can be read only once, so it is put back for whoever comes next."""
    body: bytes = request["wsgi.input"].read(int(request.get("CONTENT_LENGTH") or 0))
    request["wsgi.input"] = BytesIO(body)
    return body


class Rest:
    """A service that has an address for everything."""

    def __init__(self, service: str) -> None:
        model = get_session().get_service_model(service)
        self._operations = [
            (_IN_PATH.sub(r"(?P<\1>[^/]+)", re.escape(operation.http["requestUri"])), operation)
            for operation in map(model.operation_model, model.operation_names)
        ]

    def asked(self, request: Request) -> tuple[str, dict[str, Any]]:
        """The operation, and what it was given."""
        for pattern, operation in self._operations:
            if operation.http["method"] == request["REQUEST_METHOD"]:
                found = re.fullmatch(pattern, request["PATH_INFO"])
                if found:
                    return operation.name, _given(operation, found.groupdict(), request)
        raise LookupError(f"{request['REQUEST_METHOD']} {request['PATH_INFO']}")


def _given(operation: OperationModel, in_path: dict[str, str], request: Request) -> dict[str, Any]:
    in_query = {
        name: values[0] for name, values in parse_qs(request.get("QUERY_STRING", "")).items()
    }
    in_body = json.loads(body_of(request) or b"{}")
    given: dict[str, Any] = {}
    assert operation.input_shape is not None
    for name, member in operation.input_shape.members.items():
        described = member.serialization or {}
        called = described.get("name", name)
        if described.get("location") == "uri":
            given[name] = unquote(in_path[called])
        elif described.get("location") == "querystring":
            given[name] = in_query.get(called)
        else:
            given[name] = in_body.get(called)
    return {name: value for name, value in given.items() if value is not None}
