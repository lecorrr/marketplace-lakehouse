"""What a person reads when something has failed: who it was, and what to do. No traceback."""

from __future__ import annotations

import argparse
from pathlib import Path

import psycopg
import pytest
from botocore.exceptions import EndpointConnectionError
from pyiceberg.exceptions import ServerError

from marketplace_lakehouse import cli
from marketplace_lakehouse.errors import LakeError

SERVICES = "\n`docker compose ps` says what is running"


def failing(monkeypatch: pytest.MonkeyPatch, error: Exception, *options: str) -> int:
    def fail(_: argparse.Namespace) -> bool:
        raise error

    monkeypatch.setitem(cli.COMMANDS, "status", cli.Command(fail, ""))
    return cli.main([*options, "status"])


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


def test_on_aws_there_is_other_help(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert failing(monkeypatch, OSError("When reading: ACCESS_DENIED"), "--aws") == 1

    assert capsys.readouterr().err == (
        "mlh: the lake on AWS: When reading: ACCESS_DENIED\n"
        "`make aws-check` says who is signed in and what is there\n"
    )


def test_a_lake_on_aws_that_nobody_has_made(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)

    assert cli.main(["--aws", "status"]) == 1

    said = capsys.readouterr().err
    assert said.startswith("mlh: MLH_AWS_REGION: Field required; MLH_AWS_BUCKET: Field required")
    assert said.endswith(". `make aws-up` makes a lake on AWS and writes .env.aws\n")


def test_a_lake_on_aws_has_one_engine(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    settings = {"REGION": "r", "BUCKET": "b", "ROLE": "p", "ATHENA_WORKGROUP": "w"}
    redshift = {f"REDSHIFT_{name}": name for name in ("HOST", "DATABASE", "SECRET", "ROLE")}
    (tmp_path / ".env.aws").write_text(
        "".join(f"MLH_AWS_{name}={value}\n" for name, value in (settings | redshift).items())
    )

    assert cli.main(["--aws", "status"]) == 1

    said = capsys.readouterr().err
    assert "the settings of one engine are needed, Athena's or Redshift's. `make aws-up`" in said


def test_a_mistake_in_the_program_is_not(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(KeyError):
        failing(monkeypatch, KeyError("a bug"))
