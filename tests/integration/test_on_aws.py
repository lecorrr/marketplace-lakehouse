"""The commands with a lake on AWS, which is imitated, see tests/support/on_aws.py."""

from __future__ import annotations

import re
from collections.abc import Iterator

import pytest
from support.athena_on_trino import address_for_trino
from support.aws import imitated_aws
from support.command import Run
from support.on_aws import variables_for, with_athena

from marketplace_lakehouse.lab import Lab

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def on_aws(lab: Lab) -> Iterator[dict[str, str]]:
    """What `.env.aws` would have."""
    with imitated_aws(address_for_trino()) as aws, with_athena(lab.settings, aws) as settings:
        yield variables_for(settings)


@pytest.fixture
def aws(mlh: Run, on_aws: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> Run:
    for name, value in on_aws.items():
        monkeypatch.setenv(name, value)
    return lambda *arguments: mlh("--aws", *arguments)


def test_the_demo(aws: Run, lab: Lab) -> None:
    lab.catalog.create_namespace("bronze")

    code, output, complaint = aws("demo", "--profile", "tiny", "--days", "4")

    assert (code, complaint) == (0, "")
    assert output.count("38 tests passed in") == 2
    assert output.count("equal\n") == 13
    assert "200 of 200 numbers are right, asked at each of 4 midnights" in output
    cost = output.splitlines()[-1]
    assert re.fullmatch(
        r"Athena: \d{3} queries, counted as \d\.\d\d GB in the last 7 days, \$0\.01 at \$5 a TB",
        cost,
    )
    # The shop has started over, so the lake here is empty too.
    assert lab.catalog.list_namespaces() == []


def test_the_lake_here_is_filled_from_the_same_shop(aws: Run, mlh: Run) -> None:
    """Each lake knows how much of the shop it has, and neither what the other one has."""
    assert mlh("load")[0] == 0
    assert mlh("build")[0] == 0
    assert mlh("check", "source")[0] == 0

    code, output, _ = aws("load")
    assert code == 0
    assert output.count(" 0 rows\n") == 13
    code, output, _ = aws("status")
    assert code == 0
    assert "bronze" not in output
    assert "Athena: " in output


def test_who_looks_after_the_files(aws: Run) -> None:
    code, output, complaint = aws("upkeep")

    assert (code, output) == (1, "")
    assert complaint.startswith("mlh: Trino looks after the files, and there is none on AWS.")
