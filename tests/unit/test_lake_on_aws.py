"""The lake's tables in Glue and S3, both imitated."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from itertools import count

import boto3
import pyarrow as pa
import pytest
from botocore.credentials import RefreshableCredentials
from botocore.exceptions import ClientError
from botocore.session import get_session
from support.aws import BUCKET, Imitation, imitated_aws

from marketplace_lakehouse.errors import ConcurrentLoadError, LakeError
from marketplace_lakehouse.lake.aws import GlueLake, session_with
from marketplace_lakehouse.lake.tables import LakeTable

TIME = pa.timestamp("us", tz="UTC")
SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("name", pa.string()),
        pa.field("_as_of", TIME, nullable=False),
    ]
)
MIDNIGHT = datetime(2026, 9, 23, 21, tzinfo=UTC)

Open = Callable[[], LakeTable]


@pytest.fixture(scope="module")
def aws() -> Iterator[Imitation]:
    with imitated_aws() as aws:
        yield aws


@pytest.fixture
def lake(aws: Imitation) -> Iterator[GlueLake]:
    lake = GlueLake(session_with(aws.settings.role, aws.settings.region), aws.settings.bucket)
    yield lake
    lake.purge_tables(["bronze", "history"])


@pytest.fixture
def open_table(lake: GlueLake) -> Open:
    return lambda: LakeTable.open(lake, "bronze.offers", SCHEMA, day_of="_as_of")


def rows(first: int, count: int) -> pa.Table:
    ids = list(range(first, first + count))
    return pa.table({"id": ids, "name": ["a"] * count, "_as_of": [MIDNIGHT] * count}, SCHEMA)


def files() -> list[str]:
    return [item.key for item in boto3.resource("s3").Bucket(BUCKET).objects.all()]


def test_a_load_goes_on_where_the_last_one_ended(open_table: Open) -> None:
    assert open_table().position("id") is None

    open_table().append([rows(0, 10), rows(10, 5)])
    open_table().append([rows(15, 1)], {"mlh.built-to": "7"})

    assert open_table().position("id") == 15
    assert open_table().read().num_rows == 16
    assert next(open_table().notes())["mlh.built-to"] == "7"


def test_of_two_loads_at_once_one_is_refused(open_table: Open, lake: GlueLake) -> None:
    first, second = open_table(), open_table()
    first.append([rows(0, 10)])

    with pytest.raises(ConcurrentLoadError, match="another load committed first"):
        second.append([rows(0, 10)])

    assert open_table().read().num_rows == 10


def test_glue_refuses_what_comes_between_the_look_and_the_commit(
    open_table: Open, lake: GlueLake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PyIceberg looks at the table once more and then commits. In that moment only the version
    that Glue is told can stop it."""
    first, second = open_table(), open_table()
    commit = lake._update_glue_table

    def after_somebody_else(*what: object, **more: object) -> None:
        monkeypatch.setattr(lake, "_update_glue_table", commit)
        first.append([rows(0, 10)])
        commit(*what, **more)

    monkeypatch.setattr(lake, "_update_glue_table", after_somebody_else)
    with pytest.raises(ConcurrentLoadError, match="another load committed first"):
        second.append([rows(0, 10)])

    assert open_table().read().num_rows == 10


def test_a_commit_stands_when_the_answer_to_it_is_lost(
    open_table: Open, aws: Imitation, monkeypatch: pytest.MonkeyPatch
) -> None:
    open_table().append([rows(0, 10)])

    monkeypatch.setattr(aws, "loses_answers", True)
    with pytest.raises(ClientError, match="UpdateTable"):
        open_table().append([rows(10, 5)])
    monkeypatch.undo()

    # The next load asks the table and has nothing to load twice, and every file is there.
    assert open_table().position("id") == 14
    assert open_table().read().num_rows == 15


def test_a_table_is_deleted_with_its_files_and_no_others(lake: GlueLake, open_table: Open) -> None:
    open_table().append([rows(0, 10)])
    lake.rename_table("bronze.offers", "bronze.offers_until_now")
    open_table().append([rows(0, 5)])

    lake.purge_table("bronze.offers")

    assert not lake.table_exists("bronze.offers")
    assert LakeTable.existing(lake, "bronze.offers_until_now").read().num_rows == 10
    lake.purge_table("bronze.offers_until_now")
    assert files() == []


def test_the_databases_are_not_ours_to_make(aws: Imitation, lake: GlueLake) -> None:
    glue = boto3.client("glue", region_name=aws.settings.region)
    database = glue.get_database(Name="history")["Database"]
    glue.delete_database(Name="history")

    with pytest.raises(LakeError, match="no database history: `make aws-up` makes it"):
        LakeTable.open(lake, "history.offers", SCHEMA, day_of="_as_of")

    glue.create_database(DatabaseInput={"Name": "history", "LocationUri": database["LocationUri"]})


def test_the_role_may_touch_the_lake_and_nothing_else(aws: Imitation) -> None:
    """All the other tests here have shown that it may do what it has to."""
    session = session_with(aws.settings.role, aws.settings.region)
    store, glue = session.client("s3"), session.client("glue")
    secrets = session.client("secretsmanager")
    attempts: list[Callable[[], object]] = [
        lambda: store.put_object(Bucket=BUCKET, Key="elsewhere/file", Body=b""),
        lambda: store.list_objects_v2(Bucket="another-bucket"),
        store.list_buckets,
        lambda: glue.get_table(DatabaseName="another", Name="offers"),
        lambda: glue.create_database(DatabaseInput={"Name": "another"}),
        lambda: secrets.get_secret_value(SecretId="another"),
    ]

    for attempt in attempts:
        with pytest.raises(ClientError, match="the role may not do"):
            attempt()


def test_a_table_is_opened_with_the_keys_of_the_moment(aws: Imitation, open_table: Open) -> None:
    numbers = count()

    def new_keys() -> dict[str, str]:
        """They end so soon that new ones are asked for every time."""
        ending = datetime.now(UTC) + timedelta(minutes=1)
        key = {"access_key": f"AKIA{next(numbers)}", "secret_key": "secret", "token": "token"}
        return key | {"expiry_time": ending.isoformat()}

    session = get_session()
    session._credentials = RefreshableCredentials.create_from_metadata(  # type: ignore[attr-defined]
        new_keys(), refresh_using=new_keys, method="test"
    )
    in_role = boto3.Session(botocore_session=session, region_name=aws.settings.region)
    lake = GlueLake(in_role, aws.settings.bucket)
    open_table()

    first, second = (lake.load_table("bronze.offers").io.properties for _ in range(2))

    assert first["s3.session-token"] == "token"
    assert first["s3.access-key-id"] != second["s3.access-key-id"]


def test_nobody_is_signed_in(aws: Imitation, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")

    with pytest.raises(LakeError, match="nobody is signed in to AWS: `aws login` does it"):
        session_with(aws.settings.role, aws.settings.region)


def test_a_role_that_cannot_be_taken_on(aws: Imitation) -> None:
    with pytest.raises(LakeError, match=r"(?s)cannot take on the role x: .*`make aws-check`"):
        session_with("x", aws.settings.region)
