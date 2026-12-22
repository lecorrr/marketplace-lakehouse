"""A load of changes that needs several commits."""

from __future__ import annotations

from typing import cast

import pytest
from pyiceberg.catalog import Catalog
from support.recorded import message, recorded

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import load_contracts
from marketplace_lakehouse.lake.bronze import open_bronze, unfinished
from marketplace_lakehouse.loads.changes import load_changes
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.sources.kafka import Topics
from marketplace_lakehouse.sources.messages import Message

OFFERS = load_contracts()["offers"]
SETTINGS = Settings.model_construct(shop_database="shop")


class Topic:
    """The recorded changes, and after them marks of Kafka's own, which are never handed out."""

    def __init__(self, *, marks: int = 0, reads_before_it_fails: int = 100) -> None:
        self.messages = [message(event) for event in recorded("offers")]
        self.end = len(self.messages) + marks
        self.reads_left = reads_before_it_fails

    def bounds(self, _: str) -> dict[int, tuple[int, int]]:
        return {0: (0, self.end)}

    def read(self, _topic: str, _partition: int, start: int, end: int, limit: int) -> list[Message]:
        if not self.reads_left:
            raise ConnectionError
        self.reads_left -= 1
        return self.messages[start:end][:limit]


def load(catalog: Catalog, topic: Topic, changes_per_commit: int) -> Loaded:
    (loaded,) = load_changes(
        cast(Topics, topic), SETTINGS, catalog, [OFFERS], changes_per_commit=changes_per_commit
    )
    return loaded


def commits(catalog: Catalog) -> list[int]:
    return [*open_bronze(catalog, OFFERS).stamps_after(None).values()]


@pytest.mark.parametrize(
    ("changes_per_commit", "expected"), [(2, [2, 2, 1]), (5, [5]), (100, [5]), (4, [4, 1])]
)
@pytest.mark.parametrize("marks", [0, 1])
def test_the_last_commit_says_that_it_is_the_last(
    catalog: Catalog, changes_per_commit: int, expected: list[int], marks: int
) -> None:
    topic = Topic(marks=marks)

    assert load(catalog, topic, changes_per_commit).rows == 5

    assert commits(catalog) == expected
    assert unfinished(open_bronze(catalog, OFFERS)) == set()


def test_an_interrupted_load_knows_its_commits_and_goes_on(catalog: Catalog) -> None:
    with pytest.raises(ConnectionError):
        load(catalog, Topic(reads_before_it_fails=2), 2)

    table = open_bronze(catalog, OFFERS)
    assert unfinished(table) == set(table.stamps_after(None))
    assert commits(catalog) == [2, 2]

    assert load(catalog, Topic(), 2).rows == 1
    assert unfinished(open_bronze(catalog, OFFERS)) == set()
