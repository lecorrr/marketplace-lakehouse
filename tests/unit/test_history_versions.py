"""The history of a few rows that live through anything, against a plain list of what was heard."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st
from pyiceberg.expressions.visitors import bind
from pyiceberg.io.pyarrow import expression_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, LongType, NestedField, TimestamptzType

from marketplace_lakehouse.checks.history import count_broken
from marketplace_lakehouse.contracts import Load, TableContract
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.history.tables import history_schema, valid_at
from marketplace_lakehouse.history.versions import merge

NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)


def at(hour: int) -> datetime:
    return NOON + timedelta(hours=hour)


def contract(load: Load) -> TableContract:
    return TableContract(
        source="shop",
        table="offers",
        description="",
        load=load,
        columns={"id": "bigint", "stock": "integer null", "updated_at": "timestamptz null"},
    )


class Value(NamedTuple):
    stock: int
    updated: int


class Heard(NamedTuple):
    since: int
    known: int
    value: Value | None


@dataclass
class Listener:
    """Writes down what is heard about each row, in the order it is heard."""

    heard: dict[int, list[Heard]] = field(default_factory=lambda: defaultdict(list))

    def hear(self, id_: int, since: int, known: int, value: Value | None) -> None:
        last = self.heard[id_][-1] if self.heard[id_] else None
        if value == (last.value if last else None):
            return
        # A row cannot have been different before something that was heard of it earlier.
        self.heard[id_].append(Heard(max(since, last.since) if last else since, known, value))

    def hear_all(self, there: set[int | None], since: int, known: int) -> None:
        """A complete copy: whatever is not in it is gone."""
        for id_ in list(self.heard):
            if id_ not in there:
                self.hear(id_, since, known, None)

    def at(self, moment: int, known: int) -> dict[int, Value]:
        found = {}
        for id_, heard in self.heard.items():
            then = [entry for entry in heard if entry.known <= known and entry.since <= moment]
            if then and then[-1].value is not None:
                found[id_] = then[-1].value
        return found


class Message(NamedTuple):
    op: str
    id: int | None
    lsn: int
    value: Value | None


@dataclass
class World:
    """The shop's table, how it is loaded, and a history built from it now and then."""

    load: Load
    now: int = 0
    rows: dict[int, Value] = field(default_factory=dict)
    changed: set[int] = field(default_factory=set)
    log: list[Message] = field(default_factory=list)
    capturing: bool = True
    loaded: int = 0
    loads: list[int] = field(default_factory=list)
    bronze: list[dict[str, Any]] = field(default_factory=list)
    built: int = 0
    history: pa.Table = field(init=False)
    reached: int = 0
    listener: Listener = field(default_factory=Listener)
    arrived: set[Message] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.contract = contract(self.load)
        self.history = history_schema(self.contract).empty_table()

    def put(self, id_: int, stock: int, late: int) -> None:
        """With `late` the change was begun some hours before it was committed."""
        before = self.rows.get(id_)
        updated = max(self.now - late, before.updated if before else 0)
        self.rows[id_] = Value(stock, updated)
        self.changed.add(id_)
        self._capture("u" if before else "c", id_, self.rows[id_])

    def delete(self, id_: int) -> None:
        if self.rows.pop(id_, None):
            self._capture("d", id_, None)

    def empty(self) -> None:
        self.rows, self.changed = {}, set()
        self._capture("t", None, None)

    def _capture(self, op: str, id_: int | None, value: Value | None) -> None:
        if self.capturing:
            self.log.append(Message(op, id_, self.now, value))

    def stop(self) -> None:
        self.capturing = False

    def copy(self) -> None:
        """Capture starts anew, and copies the table first."""
        self.capturing = True
        self.log += [Message("r", id_, self.now, value) for id_, value in self.rows.items()]

    def repeat(self, count: int) -> None:
        """What a restarted Debezium had not confirmed comes again."""
        self.log += [message for message in self.log[-count:] if message.op != "r"]

    def bring(self) -> None:
        """A load."""
        self.loads.append(self.now)
        if self.load == "changes":
            self._load_changes()
        else:
            self._load_rows()

    def _load_changes(self) -> None:
        for offset, message in enumerate(self.log[self.loaded :], start=self.loaded):
            op, id_, lsn, value = message
            self.bronze.append(
                self._row(id_, value)
                | {"_op": op, "_lsn": lsn, "_offset": offset}
                | {"_committed_at": at(lsn)}
            )
            if message in self.arrived:
                continue
            self.arrived.add(message)
            if id_ is None:
                self.listener.hear_all(set(), lsn, self.now)
                continue
            self.listener.hear(id_, value.updated if value else lsn, self.now, value)
            if op == "r" and (offset + 1 == len(self.log) or self.log[offset + 1].lsn != lsn):
                copied = {other.id for other in self.log if other[::2] == ("r", lsn)}
                self.listener.hear_all(copied, lsn, self.now)
        self.loaded = len(self.log)

    def _load_rows(self) -> None:
        full = self.load == "full" or len(self.loads) == 1
        ids = self.rows if full else self.changed & self.rows.keys()
        for id_ in ids:
            value = self.rows[id_]
            mode = "full" if full else "incremental"
            self.bronze.append(self._row(id_, value) | {"_mode": mode, "_as_of": at(self.now)})
            self.listener.hear(id_, value.updated, self.now, value)
        if full and self.rows:
            self.listener.hear_all({*self.rows}, self.now, self.now)
        self.changed = set()

    def _row(self, id_: int | None, value: Value | None) -> dict[str, Any]:
        return {
            "id": id_,
            "stock": value and value.stock,
            "updated_at": value and at(value.updated),
            "_loaded_at": at(self.now),
            "_load": self.now,
        }

    def build(self) -> None:
        self.history, self.reached = self._take_in(
            self.history, self.bronze[self.built :], self.reached
        )
        self.built = len(self.bronze)

    def rebuilt(self) -> pa.Table:
        """All at once and from nothing."""
        return self._take_in(self.history.slice(0, 0), self.bronze, 0)[0]

    def _take_in(
        self, history: pa.Table, rows: list[dict[str, Any]], reached: int
    ) -> tuple[pa.Table, int]:
        schema = pa.schema([*bronze_schema(self.contract), pa.field("_load", pa.int64())])
        bronze = pa.Table.from_pylist(rows, schema)
        open_ = history.filter(pc.is_null(history["_valid_to"]))
        ended = history.filter(pc.is_valid(history["_valid_to"]))
        merged = merge(
            self.contract,
            bronze,
            open_,
            lambda after: ended.filter(pc.greater(ended["_valid_to"], after)),
            reached,
        )
        if merged.still_open is not None:
            open_ = merged.still_open
        parts = [ended, merged.ended, open_, merged.opened]
        lsns = [row.get("_lsn", 0) for row in rows]
        return pa.concat_tables(part.cast(history.schema) for part in parts), max([reached, *lsns])


HISTORY_FIELDS = Schema(
    NestedField(1, "id", LongType()),
    NestedField(2, "stock", IntegerType()),
    *(
        NestedField(n, name, TimestamptzType())
        for n, name in enumerate(
            ["updated_at", "_valid_from", "_valid_to", "_known_from", "_end_known_from"], start=3
        )
    ),
)


def as_of(history: pa.Table, moment: int, known: int | None) -> dict[int, Value]:
    """By the same filter that is used on the lake."""
    filters = valid_at(at(moment), None if known is None else at(known))
    rows = pa.concat_tables(
        history.filter(expression_to_pyarrow(bind(HISTORY_FIELDS, where, case_sensitive=True)))
        for where in filters
    )
    found = {
        row["id"]: Value(row["stock"], int((row["updated_at"] - NOON).total_seconds()) // 3600)
        for row in rows.to_pylist()
    }
    assert len(found) == rows.num_rows, "a row has two versions at one moment"
    return found


def comparable(history: pa.Table) -> list[tuple[Any, ...]]:
    # By their text, because an end that is missing cannot be compared with one that is not.
    return sorted((tuple(row.values()) for row in history.to_pylist()), key=str)


IDS = st.integers(1, 3)
STEPS = st.lists(
    st.one_of(
        st.tuples(st.just("put"), IDS, st.integers(0, 2), st.sampled_from([0, 0, 0, 2, 5])),
        st.tuples(st.just("delete"), IDS),
        st.just(("empty",)),
        st.just(("bring",)),
        st.just(("bring",)),
        st.just(("build",)),
        st.just(("copy",)),
        st.just(("stop",)),
        st.tuples(st.just("repeat"), st.integers(1, 4)),
    ),
    max_size=30,
)


@pytest.mark.parametrize("load", ["changes", "full", "incremental"])
@settings(max_examples=40, deadline=None)
@given(steps=STEPS)
# Gone at one copy, and back with a time from before it.
@example(
    steps=[
        ("put", 1, 1, 0),
        ("bring",),
        ("stop",),
        ("delete", 1),
        ("copy",),
        ("put", 2, 0, 0),
        ("bring",),
        ("build",),
        ("put", 1, 1, 5),
        ("bring",),
    ]
)
# There twice before, and back with a time from before both.
@example(
    steps=[
        *(("put", 1, 1, 0), ("delete", 1), ("put", 1, 2, 0), ("delete", 1)),
        *(("bring",), ("build",), ("put", 1, 1, 6), ("bring",)),
    ]
)
# Repeated, before and after a build has taken in the first message.
@example(steps=[("put", 1, 1, 0), ("delete", 1), ("bring",), ("build",), ("repeat", 2), ("bring",)])
@example(steps=[("put", 1, 1, 0), ("empty",), ("bring",), ("repeat", 1)])
# Three values with one time.
@example(steps=[("put", 1, 1, 0), ("put", 1, 0, 2), ("put", 1, 1, 2)])
def test_any_moment_as_known_at_any_other(load: Load, steps: list[tuple[Any, ...]]) -> None:
    world = World(load)
    for name, *arguments in steps:
        world.now += 1
        getattr(world, name)(*arguments)
    world.now += 1
    world.bring()
    world.build()

    event(f"{len(world.history)} versions")
    assert count_broken("id", world.history) == 0
    assert comparable(world.history) == comparable(world.rebuilt())
    for moment in range(world.now + 2):
        assert as_of(world.history, moment, None) == world.listener.at(moment, world.now)
        for known in world.loads:
            assert as_of(world.history, moment, known) == world.listener.at(moment, known)
