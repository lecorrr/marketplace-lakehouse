"""How the platform talks to Athena, with a part of its API at the other end, and what it says there
in advance."""

from __future__ import annotations

import time
from collections.abc import Iterator, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal

import boto3
import pyarrow as pa
import pytest
from botocore.exceptions import ClientError
from support.athena import Answer, AthenaApi, Refused
from support.aws import BUCKET, REGION, WORKGROUP, Imitation, imitated_aws

from marketplace_lakehouse.errors import LakeError
from marketplace_lakehouse.lake.aws import LakeOnAws
from marketplace_lakehouse.lake.place import Cost, Engine


@pytest.fixture(scope="module")
def imitated() -> Iterator[Imitation]:
    with imitated_aws() as aws:
        yield aws


class Said:
    """What Athena is going to say, and what it was asked."""

    def __init__(self) -> None:
        self.answer = Answer()
        self.refuses: str | None = None
        self.asked: list[tuple[str, Sequence[str]]] = []

    def __call__(self, sql: str, parameters: Sequence[str]) -> Answer:
        self.asked.append((sql, parameters))
        if self.refuses is not None:
            raise Refused(self.refuses)
        return self.answer


@pytest.fixture
def said() -> Said:
    return Said()


@pytest.fixture
def aws(imitated: Imitation, said: Said) -> Imitation:
    imitated.athena = AthenaApi(said)
    return imitated


@pytest.fixture
def api(aws: Imitation) -> AthenaApi:
    assert aws.athena is not None
    return aws.athena


@pytest.fixture
def lake(aws: Imitation) -> LakeOnAws:
    return LakeOnAws(aws.with_athena, loaded="bronze", history="history")


@pytest.fixture
def engine(lake: LakeOnAws) -> Engine:
    return lake.engine


def test_everything_that_comes_back_is_read(engine: Engine, said: Said) -> None:
    said.answer = Answer(
        columns=[
            ("day", "date"),
            ("price", "decimal"),
            ("orders", "bigint"),
            ("share", "double"),
            ("equal", "boolean"),
            ("name", "varchar"),
            ("known_at", "timestamp"),
            ("happened_at", "timestamp with time zone"),
            ("midnight", "timestamp with time zone"),
            ("nothing", "timestamp"),
        ],
        rows=[
            [
                *("2026-09-25", "1.50", "3", "0.5", "true", "Опішня"),
                "2026-09-25 21:00:00.000001",
                "2026-09-25 21:00:00.000001 UTC",
                "2026-09-26 00:00:00.000000 Europe/Kyiv",
                None,
            ]
        ],
    )

    (row,) = engine.query("SELECT * FROM t")

    known = datetime(2026, 9, 25, 21, 0, 0, 1, tzinfo=UTC)
    assert row == {
        "day": date(2026, 9, 25),
        "price": Decimal("1.50"),
        "orders": 3,
        "share": 0.5,
        "equal": True,
        "name": "Опішня",
        # It has no zone in the tables that Athena makes.
        "known_at": known,
        "happened_at": known,
        "midnight": datetime(2026, 9, 25, 21, tzinfo=UTC),
        "nothing": None,
    }


def test_a_parameter_is_an_expression(engine: Engine, said: Said) -> None:
    engine.query("SELECT * FROM t WHERE day = ? AND id = ?", (date(2026, 9, 25), 7))
    engine.query("SELECT 1")

    assert said.asked == [
        ("SELECT * FROM t WHERE day = ? AND id = ?", ["CAST('2026-09-25' AS date)", "7"]),
        ("SELECT 1", []),
    ]
    with pytest.raises(TypeError, match="nobody has said how to write a datetime for Athena"):
        engine.query("SELECT ?", (datetime(2026, 9, 25, tzinfo=UTC),))


def test_an_answer_of_several_pages(engine: Engine, said: Said, api: AthenaApi) -> None:
    api.rows_a_page = 3
    said.answer = Answer([("id", "integer")], [[str(n)] for n in range(8)])

    assert [row["id"] for row in engine.query("SELECT id FROM t")] == [*range(8)]


def test_a_type_that_nobody_has_met(engine: Engine, said: Said) -> None:
    said.answer = Answer([("where", "geometry")], [["POINT (1 1)"]])

    with pytest.raises(LakeError, match="answered with a geometry, and nobody has said how to"):
        engine.query("SELECT * FROM t")


@pytest.mark.parametrize(
    ("reason", "told"),
    [
        (
            "TABLE_NOT_FOUND: line 1:15: Table 'marts.daily_numbers' does not exist",
            r"daily_numbers' does not exist\. `mlh --aws dbt build` makes the warehouse's tables$",
        ),
        ("SYNTAX_ERROR: line 1:1: mismatched input", r"^Athena: SYNTAX_ERROR: line 1:1: mism"),
    ],
)
def test_why_a_query_has_failed(engine: Engine, said: Said, reason: str, told: str) -> None:
    said.refuses = reason

    with pytest.raises(LakeError, match=told):
        engine.query("SELECT * FROM marts.daily_numbers")


def test_what_it_has_cost(
    engine: Engine, said: Said, api: AthenaApi, monkeypatch: pytest.MonkeyPatch
) -> None:
    api.queries_a_page = 2
    said.answer = Answer(bytes_read=700_000_000)
    monkeypatch.setattr(api, "now", lambda: time.time() - 8 * 24 * 3600)
    engine.query("SELECT 'more than a week ago'")
    monkeypatch.undo()
    # Not a whole megabyte more, and it counts as one.
    said.answer = Answer(bytes_read=225_000_001)
    engine.query("SELECT 'much'")
    said.answer = Answer(bytes_read=1)
    engine.query("SELECT 'little'")
    engine.query("create table x with () as SELECT 'little'")
    engine.query("alter table `prep`.`x__ha` rename to `prep`.`x`")
    said.refuses = "SYNTAX_ERROR"
    with pytest.raises(LakeError):
        engine.query("SELECT 'nothing'")

    # 226 megabytes for the first one, and ten for each of the others.
    dollars = 0.246 / 1000 * 5
    assert engine.cost() == Cost("Athena", "3 queries, counted as 0.25 GB", dollars, "$5 a TB")


def test_nothing_was_ever_asked(engine: Engine) -> None:
    assert engine.cost() == Cost("Athena", "0 queries, counted as 0.00 GB", 0, "$5 a TB")


def test_dbt_gets_keys_of_the_role_for_every_run(engine: Engine, aws: Imitation) -> None:
    first, second = engine.for_dbt(), engine.for_dbt()

    assert first["AWS_ACCESS_KEY_ID"] != second["AWS_ACCESS_KEY_ID"]
    for given in (first, second):
        assert aws.held.keys[given["AWS_ACCESS_KEY_ID"]] == aws.with_athena.role
        assert given["AWS_SECRET_ACCESS_KEY"]
        assert given["AWS_SESSION_TOKEN"]


def test_what_dbt_has_made_goes_with_the_lake(lake: LakeOnAws) -> None:
    """Even a table whose files are gone: dbt deletes those first."""
    schema = pa.schema([("id", pa.int64())])
    for name in ("history.sellers", "prep.mornings", "marts.dim_sellers"):
        lake.catalog.create_table(name, schema).append(pa.table({"id": [7]}, schema))
    store = boto3.resource("s3").Bucket(BUCKET)
    store.objects.filter(Prefix="prep/").delete()

    lake.empty()

    for database in ("history", "prep", "marts"):
        assert lake.catalog.list_tables(database) == []
    assert [*store.objects.all()] == []


def test_its_role_may_ask_in_one_workgroup_only(engine: Engine, aws: Imitation) -> None:
    given = engine.for_dbt()
    session = boto3.Session(
        given["AWS_ACCESS_KEY_ID"],
        given["AWS_SECRET_ACCESS_KEY"],
        given["AWS_SESSION_TOKEN"],
        region_name=REGION,
    )
    athena = session.client("athena")

    assert athena.get_work_group(WorkGroup=WORKGROUP)["WorkGroup"]["Name"] == WORKGROUP
    with pytest.raises(ClientError, match=r"may not do athena:GetWorkGroup on .*:workgroup/other"):
        athena.get_work_group(WorkGroup="other")
    with pytest.raises(ClientError, match="may not do secretsmanager:GetSecretValue"):
        session.client("secretsmanager").get_secret_value(SecretId=aws.secret)
