"""Building the history from bronze tables on a local catalog."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog

from marketplace_lakehouse.clock import Clock
from marketplace_lakehouse.contracts import TableContract, load_contracts
from marketplace_lakehouse.contracts.bronze import bronze_schema
from marketplace_lakehouse.errors import ConcurrentLoadError, LakeError
from marketplace_lakehouse.history import build
from marketplace_lakehouse.history.build import Built, Progress, build_history, progress
from marketplace_lakehouse.history.events import new_events
from marketplace_lakehouse.history.tables import open_history, present_rows, versions_of
from marketplace_lakehouse.history.versions import merge
from marketplace_lakehouse.lake.bronze import UNFINISHED, bronze_tables, open_bronze, set_aside
from marketplace_lakehouse.lake.tables import moment

CONTRACTS = load_contracts()
CATEGORIES, OFFERS, CLICKS = (CONTRACTS[name] for name in ("categories", "offers", "clicks"))
NOON = datetime(2026, 9, 23, 12, tzinfo=UTC)

Row = dict[str, Any]


def load(catalog: Catalog, contract: TableContract, rows: list[Row], **note: str) -> None:
    schema = bronze_schema(contract)
    schema = schema.remove(schema.names.index("_loaded_at"))
    nothing = dict.fromkeys(schema.names)
    table = pa.Table.from_pylist([nothing | row for row in rows], schema)
    open_bronze(catalog, contract).append([table], note)


def offer(id_: int, price: int, lsn: int, op: str = "u", updated: int | None = None) -> Row:
    return {
        "id": id_,
        "price": None if op == "d" else price,
        "updated_at": NOON + timedelta(minutes=lsn if updated is None else updated),
        "_op": op,
        "_lsn": lsn,
        "_committed_at": NOON + timedelta(minutes=lsn),
        "_offset": lsn,
    }


def click(event: str, offset: int) -> Row:
    return {
        "event_id": event,
        "happened_at": NOON,
        "_partition": 0,
        "_offset": offset,
        "_arrived_at": NOON,
    }


def prices(catalog: Catalog, id_: int) -> list[int]:
    return [int(version["price"]) for version in versions_of(catalog, OFFERS, str(id_))]


def lives(catalog: Catalog) -> pa.Table:
    """Every version of every offer."""
    versions = open_history(catalog, OFFERS).read()
    return versions.sort_by([("id", "ascending"), ("price", "ascending")]).combine_chunks()


def test_a_build_takes_each_load_once(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1), offer(2, 20, 2)])
    assert progress(catalog, OFFERS).waiting
    assert build_history(catalog, OFFERS, Clock()) == Built("offers", added=2)
    assert progress(catalog, OFFERS).waiting is None
    assert build_history(catalog, OFFERS, Clock()) == Built("offers")

    load(catalog, OFFERS, [offer(1, 11, 3)])
    load(catalog, OFFERS, [offer(1, 12, 4), offer(2, 0, 5, "d")])

    assert build_history(catalog, OFFERS, Clock()) == Built("offers", added=2, ended=2)
    assert prices(catalog, 1) == [10, 11, 12]
    assert present_rows(catalog, OFFERS)["id"].to_pylist() == [1]


def test_how_far_a_history_has_come(catalog: Catalog) -> None:
    assert progress(catalog, OFFERS) == Progress(built_to=None, waiting=None)
    load(catalog, OFFERS, [offer(1, 10, 1)])
    build_history(catalog, OFFERS, Clock())
    load(catalog, OFFERS, [offer(1, 11, 2)])
    load(catalog, OFFERS, [offer(1, 12, 3)])

    (bronze,) = bronze_tables(catalog, OFFERS)
    first, second, _ = sorted(bronze.stamps_after(None))
    assert progress(catalog, OFFERS) == Progress(moment(first), moment(second))


def test_a_load_that_changes_nothing_is_taken_in_too(catalog: Catalog) -> None:
    row = {"id": 1, "name": "Аудіо", "updated_at": NOON, "_mode": "full", "_as_of": NOON}
    load(catalog, CATEGORIES, [row])
    build_history(catalog, CATEGORIES, Clock())
    load(catalog, CATEGORIES, [row])
    assert progress(catalog, CATEGORIES).waiting

    assert build_history(catalog, CATEGORIES, Clock()) == Built("categories")
    assert progress(catalog, CATEGORIES).waiting is None


def test_what_has_ended_is_never_written_again(catalog: Catalog) -> None:
    def files() -> set[str]:
        scan = catalog.load_table("history.offers").scan(row_filter="_valid_to IS NOT NULL")
        return {task.file.file_path for task in scan.plan_files()}

    for lsn in range(1, 4):
        load(catalog, OFFERS, [offer(1, lsn, lsn)])
        build_history(catalog, OFFERS, Clock())
    before = files()
    load(catalog, OFFERS, [offer(1, 9, 9)])
    build_history(catalog, OFFERS, Clock())

    assert len(before) == 2
    assert before < files()


def test_an_interrupted_load_is_not_built_from(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1)], **{UNFINISHED: "true"})
    with pytest.raises(LakeError, match="still running or was interrupted"):
        build_history(catalog, OFFERS, Clock())

    load(catalog, OFFERS, [offer(2, 20, 1)])

    assert build_history(catalog, OFFERS, Clock()).added == 2


def test_nor_is_one_with_another_commit_on_top(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1)], **{UNFINISHED: "true"})
    table = catalog.load_table("bronze.offers")
    table.append(table.schema().as_arrow().empty_table())

    with pytest.raises(LakeError, match="still running or was interrupted"):
        build_history(catalog, OFFERS, Clock())


def test_a_history_that_has_lost_its_notes_is_not_built_on(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1)])
    build_history(catalog, OFFERS, Clock())
    table = catalog.load_table("history.offers")
    table.overwrite(table.scan().to_arrow())
    table.maintenance.expire_snapshots().older_than(datetime.now(UTC)).commit()

    with pytest.raises(LakeError, match=r"no note of how far .* `mlh build --anew offers` makes"):
        build_history(catalog, OFFERS, Clock())


def test_a_table_that_was_set_aside_still_counts(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1), offer(2, 20, 1)])
    build_history(catalog, OFFERS, Clock())
    load(catalog, OFFERS, [offer(1, 11, 2)])
    set_aside(catalog, OFFERS)
    # Copied again, and offer 2 has gone in the meantime.
    load(catalog, OFFERS, [offer(1, 12, 5, "r")])

    build_history(catalog, OFFERS, Clock())
    in_steps = lives(catalog)
    catalog.drop_table("history.offers")
    build_history(catalog, OFFERS, Clock())

    assert prices(catalog, 1) == [10, 11, 12]
    assert present_rows(catalog, OFFERS)["id"].to_pylist() == [1]
    assert lives(catalog) == in_steps


def test_a_new_copy_ends_what_a_watermark_never_told(catalog: Catalog) -> None:
    def customer(id_: int, mode: str) -> Row:
        return {"id": id_, "updated_at": NOON, "_mode": mode, "_as_of": NOON}

    customers = CONTRACTS["customers"]
    load(catalog, customers, [customer(1, "full"), customer(2, "full")])
    load(catalog, customers, [customer(3, "incremental")])
    build_history(catalog, customers, Clock())
    assert present_rows(catalog, customers).num_rows == 3

    set_aside(catalog, customers)
    load(catalog, customers, [customer(1, "full"), customer(3, "full")])

    assert build_history(catalog, customers, Clock()) == Built("customers", ended=1)
    assert sorted(present_rows(catalog, customers)["id"].to_pylist()) == [1, 3]


def test_a_change_that_comes_again_after_a_build_is_an_old_one(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1), offer(1, 11, 2)])
    build_history(catalog, OFFERS, Clock())

    load(catalog, OFFERS, [offer(1, 10, 1) | {"_offset": 3}])

    assert build_history(catalog, OFFERS, Clock()) == Built("offers")
    assert prices(catalog, 1) == [10, 11]


def test_a_history_can_go_on_with_a_wider_type(catalog: Catalog) -> None:
    columns = {"columns": OFFERS.declared | {"price": "numeric(14,2)"}}
    wider = TableContract.model_validate(OFFERS.model_dump(by_alias=True) | columns)
    load(catalog, OFFERS, [offer(1, 10, 1)])
    build_history(catalog, OFFERS, Clock())
    set_aside(catalog, OFFERS)
    load(catalog, wider, [offer(1, 10**11, 2, "r")])
    with pytest.raises(LakeError, match=r"history.offers.price is decimal\(12, 2\) in the lake"):
        build_history(catalog, wider, Clock())

    catalog.drop_table("history.offers")
    build_history(catalog, wider, Clock())

    versions = versions_of(catalog, wider, "1")
    assert [version["price"] for version in versions] == [10, 10**11]


def test_a_copy_that_was_interrupted_says_nothing_about_the_rest(catalog: Catalog) -> None:
    load(catalog, OFFERS, [offer(id_, 10 * id_, 1, "r") for id_ in (1, 2, 3)])
    build_history(catalog, OFFERS, Clock())
    # The third offer was deleted while nothing was captured.
    load(catalog, OFFERS, [offer(id_, 10 * id_, 3, "r", updated=1) for id_ in (1, 2)])
    build_history(catalog, OFFERS, Clock())
    # Copied again, stopped after the first offer, and begun once more in a new table.
    load(catalog, OFFERS, [offer(1, 11, 5, "r", updated=3)], **{UNFINISHED: "true"})
    set_aside(catalog, OFFERS)
    load(catalog, OFFERS, [offer(1, 11, 9, "r", updated=3), offer(2, 20, 9, "r", updated=1)])

    build_history(catalog, OFFERS, Clock())
    in_steps = lives(catalog)
    catalog.drop_table("history.offers")
    build_history(catalog, OFFERS, Clock())

    assert prices(catalog, 1) == [10, 11]
    assert prices(catalog, 2) == [20]
    (third,) = versions_of(catalog, OFFERS, "3")
    assert third["_valid_to"] == NOON + timedelta(minutes=3)
    assert lives(catalog) == in_steps


def test_many_events_are_taken_in_parts(catalog: Catalog, monkeypatch: pytest.MonkeyPatch) -> None:
    parts = []

    def counted(contract: TableContract, rows: pa.Table, known: pa.Table) -> pa.Table:
        parts.append(rows.num_rows)
        return new_events(contract, rows, known)

    monkeypatch.setattr(build, "ROWS_AT_ONCE", 2)
    monkeypatch.setattr(build, "new_events", counted)
    load(catalog, CLICKS, [click("a", 0), click("b", 1)])
    load(catalog, CLICKS, [click("b", 2), click("c", 3)])
    load(catalog, CLICKS, [click("a", 4)])

    assert build_history(catalog, CLICKS, Clock()) == Built("clicks", added=3)

    assert parts == [2, 2, 1]
    events = open_history(catalog, CLICKS).read("event_id")["event_id"].to_pylist()
    assert sorted(events) == ["a", "b", "c"]
    assert progress(catalog, CLICKS).waiting is None


def test_the_lines_of_a_list_count_until_the_next_one(catalog: Catalog) -> None:
    lists = CONTRACTS["price_lists"]

    def line(file: str, second: int, product: int, price: int) -> Row:
        about = {"seller_id": 1, "list_date": NOON.date(), "product_id": product, "price": price}
        uploaded = NOON + timedelta(seconds=second)
        return about | {"_file": file, "_uploaded_at": uploaded, "_etag": file, "_line": product}

    load(catalog, lists, [line("a.csv", 0, 1, 10), line("a.csv", 0, 2, 20)])
    assert build_history(catalog, lists, Clock()) == Built("price_lists", added=2)

    load(catalog, lists, [line("b.csv", 1, 1, 11)])

    assert build_history(catalog, lists, Clock()) == Built("price_lists", added=1, ended=2)
    assert open_history(catalog, lists).contents().rows == 3


def test_a_load_without_a_usable_row_is_taken_in_too(catalog: Catalog) -> None:
    lists = CONTRACTS["price_lists"]
    line = {"_file": "a.csv", "_uploaded_at": NOON, "_etag": "1", "_line": 2, "_rejected": "?"}
    assert progress(catalog, lists).waiting is None
    load(catalog, lists, [line])
    not_a_click = dict.fromkeys(("event_id", "happened_at")) | {"_rejected": "?"}
    load(catalog, CLICKS, [click("a", 0) | not_a_click])

    for contract in (lists, CLICKS):
        assert build_history(catalog, contract, Clock()) == Built(contract.table)
        assert progress(catalog, contract).waiting is None


def test_a_simulated_shop_has_its_own_time(catalog: Catalog) -> None:
    opened = datetime.now(UTC)
    evening, midnight = (datetime(2026, 9, 23, hour, tzinfo=UTC) for hour in (20, 21))
    load(catalog, OFFERS, [offer(1, 10, 1)])
    moved_on = datetime.now(UTC)
    load(catalog, OFFERS, [offer(1, 0, 2, "d") | {"_committed_at": moved_on}])

    build_history(catalog, OFFERS, Clock([(opened, evening), (moved_on, midnight)]))

    (version,) = versions_of(catalog, OFFERS, "1")
    # The shop's own rows have its time. The commit and the loads are dated by the clock.
    assert version["_valid_from"] == NOON + timedelta(minutes=1)
    assert version["_valid_to"] == midnight
    assert (version["_known_from"], version["_end_known_from"]) == (evening, midnight)


def test_the_second_of_two_builds_is_refused(
    catalog: Catalog, monkeypatch: pytest.MonkeyPatch
) -> None:
    load(catalog, OFFERS, [offer(1, 10, 1)])

    def meanwhile(*arguments: Any) -> Any:
        monkeypatch.setattr(build, "merge", merge)
        build_history(catalog, OFFERS, Clock())
        return merge(*arguments)

    monkeypatch.setattr(build, "merge", meanwhile)
    with pytest.raises(ConcurrentLoadError, match=r"history\.offers"):
        build_history(catalog, OFFERS, Clock())

    assert prices(catalog, 1) == [10]


def test_a_key_that_cannot_be_one_has_no_versions(catalog: Catalog) -> None:
    assert versions_of(catalog, OFFERS, "abc") == []
