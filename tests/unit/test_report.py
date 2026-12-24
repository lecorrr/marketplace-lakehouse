"""What a person gets to read."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from marketplace_lakehouse import report
from marketplace_lakehouse.checks.freshness import Freshness
from marketplace_lakehouse.checks.history import HistoryReport
from marketplace_lakehouse.checks.source import Comparison
from marketplace_lakehouse.checks.truth import TruthCheck
from marketplace_lakehouse.checks.volumes import Volume
from marketplace_lakehouse.compare import LoadOutcome
from marketplace_lakehouse.dbt import DbtRun
from marketplace_lakehouse.lake.place import Cost
from marketplace_lakehouse.lake.upkeep import Shape, Tidied
from marketplace_lakehouse.shop.day import Truth
from marketplace_lakehouse.sources.capture import Slot

Print = pytest.CaptureFixture[str]

DAY = date(2026, 9, 26)


def utc(day: int, hour: int) -> datetime:
    return datetime(2026, 9, day, hour, tzinfo=UTC)


def printed(capsys: Print) -> list[str]:
    return [" ".join(line.split()) for line in capsys.readouterr().out.splitlines()]


def test_a_day_has_a_column_for_each_time_it_changed(capsys: Print) -> None:
    first: dict[str, object] = {"visitors": 6688, "refunds": Decimal(0)}
    more = first | {"visitors": 6726}
    known = {utc(26, 21): first, utc(27, 21): first, utc(28, 21): more}

    report.print_as_known(DAY, known | {utc(28, 21): more | {"refunds": Decimal("1234.50")}})
    everything = printed(capsys)
    report.print_as_known(DAY, known, only_changed=True)

    assert everything == [
        "2026-09-26, as it was known on",
        "27 Sep 00:00 29 Sep 00:00",
        "visitors 6,688 6,726",
        "refunds 0 1,234.50",
    ]
    assert printed(capsys)[2:] == ["visitors 6,688 6,726"]


def test_a_life_with_a_gap_in_it(capsys: Print) -> None:
    def version(since: int, until: int | None, **values: object) -> dict[str, object]:
        ends = None if until is None else utc(until, 9)
        times = {"_valid_from": utc(since, 9), "_valid_to": ends, "_known_from": utc(since, 21)}
        return {"id": 1234, "stock": None} | values | times | {"_end_known_from": ends}

    report.print_versions(
        [version(23, 24, stock=5), version(24, 25), version(28, None, stock=1_000)]
    )

    assert printed(capsys) == [
        "2026-09-23 12:00:00, known since 2026-09-24 00:00:00",
        "id 1234",
        "stock 5",
        "2026-09-24 12:00:00, known since 2026-09-25 00:00:00",
        "stock None",
        "2026-09-25 12:00:00, known since 2026-09-25 12:00:00",
        "gone",
        "2026-09-28 12:00:00, known since 2026-09-29 00:00:00",
        "id 1234",
        "stock 1000",
    ]


def test_what_is_wrong_with_a_history(capsys: Print) -> None:
    report.print_history(HistoryReport({"offers": (9, 2), "orders": (5, 0)}, 7, 6), ["clicks"])

    assert printed(capsys) == [
        "BEHIND clicks: `mlh build` brings their history up to date",
        "BROKEN offers: 2 of 9 versions overlap",
        "6 of 7 items were sold at the price that the offer had at that moment",
    ]


def test_wrong_numbers_come_first_and_not_all_of_them(capsys: Print) -> None:
    wrong = TruthCheck(utc(27, 21), DAY, "commission", Decimal("210513.37"), None)
    right = TruthCheck(utc(26, 21), DAY, "visitors", 5, 5)

    report.print_truth([wrong] * 30 + [right])

    lines = printed(capsys)
    assert len(lines) == 21
    assert lines[0] == (
        "commission of 2026-09-26, asked at 2026-09-28 00:00: "
        "210,513.37 is right, nothing in the warehouse"
    )
    assert lines[-1].startswith("1 of 31 numbers are right, asked at each of 2 midnights")


def test_what_is_late_and_what_is_missing(capsys: Print) -> None:
    now, allowed = utc(29, 21), timedelta(hours=6)
    report.print_freshness(Freshness("offers", utc(29, 20), now, allowed))
    report.print_freshness(Freshness("clicks", utc(29, 14), now, allowed))
    report.print_freshness(Freshness("parcels", None, now, allowed))
    report.print_volumes([Volume("offers", DAY, 11_000, 12_000), Volume("visitors", DAY, 9, 6_800)])
    report.print_volumes([])

    assert printed(capsys) == [
        "offers newest from 2026-09-29 23:00, 1.0 h old, 6.0 h allowed",
        "clicks newest from 2026-09-29 17:00, 7.0 h old, 6.0 h allowed LATE",
        "parcels nothing yet, 6.0 h allowed LATE",
        "offers 11,000 on 2026-09-26, 12,000 are usual",
        "visitors 9 on 2026-09-26, 6,800 are usual TOO FEW",
        "too few days to say what is usual",
    ]


def test_what_was_tidied(capsys: Print) -> None:
    before, after = Shape(1_042, 12_670_000, 365), Shape(6, 9_370_000, 7)
    report.print_upkeep_title()
    report.print_tidied(Tidied("bronze.clicks", before, after))

    title, line = printed(capsys)
    assert title == "files MB snapshots"
    assert line == "bronze.clicks 1,042 -> 6 12.67 -> 9.37 365 -> 7"


def test_what_an_engine_has_cost(capsys: Print) -> None:
    report.print_cost(Cost("Athena", "3 queries, counted as 0.25 GB", 0.00123, "$5 a TB"))
    report.print_cost(Cost("Redshift", "0.50 RPU-hours"))

    assert capsys.readouterr().out.splitlines() == [
        "Athena: 3 queries, counted as 0.25 GB in the last 7 days, $0.00 at $5 a TB",
        "Redshift: 0.50 RPU-hours in the last 7 days",
    ]


def test_what_dbt_has_done(capsys: Print) -> None:
    done = {("model", "success"): 21, ("test", "pass"): 36}
    report.print_dbt(DbtRun(True, Counter(done)), 12.34)
    gone_wrong = {("model", "error"): 1, ("test", "fail"): 2, ("model", "skipped"): 3}
    report.print_dbt(DbtRun(False, Counter(done | gone_wrong)), 5)

    assert printed(capsys) == [
        "warehouse: 21 models built and 36 tests passed in 12.3 s",
        "warehouse: 21 models built and 36 tests passed in 5.0 s, 6 FAILED or skipped",
    ]


@pytest.mark.parametrize(
    ("slot", "text"),
    [
        (None, "Capture: MISSING, no replication slot"),
        (Slot("0/1", False, 5_000_000), "the shop keeps 5.00 MB of its log for it"),
        (Slot("0/1", True, 0), "but the shop has lost its place: use `mlh recapture`"),
    ],
)
def test_how_the_capture_is_doing(slot: Slot | None, text: str, capsys: Print) -> None:
    report.print_capture("MISSING", slot)

    assert text in capsys.readouterr().out


def test_three_loads_side_by_side(capsys: Print) -> None:
    nothing = Decimal(0)
    truth = Truth(DAY, 0, 0, 0, nothing, nothing, 500, 0, nothing, offer_versions=1_000)
    outcomes = [
        LoadOutcome("full", 3_500, 2_000_000, Comparison("offers", 500, 500, 0, 0), 986),
        LoadOutcome("incremental", 700, 500_000, Comparison("offers", 500, 520, 0, 20, 1), 986),
    ]

    report.print_outcomes(truth, 7, outcomes)

    assert printed(capsys)[1:] == [
        "Offers after 7 days: 500 in the shop, 1,000 versions of them since it opened",
        "",
        "full incremental",
        "Offers in the lake 500 520",
        "deleted in the shop, still here 0 20",
        "missing or with other values 0 1",
        "Versions kept 98.6% 98.6%",
        "Rows loaded 3,500 700",
        "Size in the lake 2.00 MB 0.50 MB",
    ]
