"""What a person reads when something has failed: who it was, and what to do. No traceback."""

from __future__ import annotations

import argparse

import psycopg
import pytest
from botocore.exceptions import EndpointConnectionError
from pyiceberg.exceptions import ServerError

from marketplace_lakehouse import cli
from marketplace_lakehouse.errors import LakeError

SERVICES = "\n`docker compose ps` says what is running"


def failing(monkeypatch: pytest.MonkeyPatch, error: Exception) -> int:
    def fail(_: argparse.Namespace) -> bool:
        raise error

    monkeypatch.setitem(cli.COMMANDS, "status", cli.Command(fail, ""))
    return cli.main(["status"])


@pytest.mark.parametrize(
    ("error", "text"),
    [
        (LakeError("the lake says why"), "the lake says why"),
        (psycopg.OperationalError("refused\n"), "the shop's database: refused"),
        (
            psycopg.OperationalError('database "shop" does not exist'),
            'the shop\'s database: database "shop" does not exist\n'
            "`mlh prepare` creates what is missing",
        ),
        (
            OSError("When reading: no connection"),
            f"the lake: When reading: no connection{SERVICES}",
        ),
        (
            EndpointConnectionError(endpoint_url="http://store"),
            f'the lake: Could not connect to the endpoint URL: "http://store"{SERVICES}',
        ),
        (ServerError("InternalError: 500"), f"the lake: InternalError: 500{SERVICES}"),
        # Not everything that the operating system refuses has to do with the lake.
        (
            PermissionError(13, "Permission denied", "warehouse/target"),
            "[Errno 13] Permission denied: 'warehouse/target'",
        ),
    ],
)
def test_a_failure_is_explained(
    error: Exception,
    text: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert failing(monkeypatch, error) == 1

    assert capsys.readouterr().err == f"mlh: {text}\n"


def test_a_mistake_in_the_program_is_not(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(KeyError):
        failing(monkeypatch, KeyError("a bug"))
