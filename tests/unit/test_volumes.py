"""Is a day as full as the days before it?"""

from __future__ import annotations

from datetime import date, timedelta

from marketplace_lakehouse.checks.volumes import COMPARED, Volume, compare_with_usual

LAST = date(2026, 10, 25)

Days = dict[date, dict[str, int]]


def days(*orders: int, **others: int) -> Days:
    """The numbers of the last days, of which the first given is the last one."""
    usual = dict.fromkeys(COMPARED, 1_000) | others
    return {LAST - timedelta(days=n): usual | {"orders_placed": o} for n, o in enumerate(orders)}


def too_few(numbers: Days) -> list[Volume]:
    return [volume for volume in compare_with_usual(numbers) if not volume.enough]


def test_a_day_like_the_others_is_full_enough() -> None:
    volumes = compare_with_usual(days(50, 100, 100, 100))

    assert [volume.name for volume in volumes] == [*COMPARED]
    assert volumes[0] == Volume("orders_placed", LAST, 50, 100)
    assert too_few(days(50, 100, 100, 100)) == []


def test_half_a_day_is_not() -> None:
    assert too_few(days(49, 100, 100, 100)) == [Volume("orders_placed", LAST, 49, 100)]


def test_one_strange_day_does_not_change_what_is_usual() -> None:
    assert too_few(days(60, 1_000, 100, 100, 0)) == []
    # Nor do days of long ago.
    assert too_few(days(60, *[100] * 7, *[9_000] * 20)) == []


def test_there_has_to_be_something_to_compare_with() -> None:
    assert compare_with_usual({}) == []
    assert compare_with_usual(days(0, 100, 100)) == []
    assert "orders_placed" not in [v.name for v in compare_with_usual(days(0, 29, 29, 29))]
    assert too_few(days(0, 30, 30, 30))
