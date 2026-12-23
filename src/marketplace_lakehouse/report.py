"""What the commands print. Every time in it is Kyiv's."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from itertools import zip_longest
from typing import Any

from marketplace_lakehouse.checks.contracts import ContractReport
from marketplace_lakehouse.checks.freshness import Freshness
from marketplace_lakehouse.checks.history import HistoryReport
from marketplace_lakehouse.checks.rejected import RejectedShare
from marketplace_lakehouse.checks.source import Comparison
from marketplace_lakehouse.checks.truth import TruthCheck
from marketplace_lakehouse.checks.volumes import Volume
from marketplace_lakehouse.clock import KYIV
from marketplace_lakehouse.compare import LoadOutcome
from marketplace_lakehouse.contracts import TableContract
from marketplace_lakehouse.dbt import DbtRun
from marketplace_lakehouse.history.build import Built
from marketplace_lakehouse.lake.redshift import Charged
from marketplace_lakehouse.lake.tables import Contents, moment
from marketplace_lakehouse.lake.upkeep import Tidied
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.shop.day import Truth
from marketplace_lakehouse.sources.capture import Slot

_REASONS_SHOWN = 5
_WRONG_SHOWN = 20


def in_kyiv(at: datetime, form: str = "%Y-%m-%d %H:%M:%S") -> str:
    return f"{at.astimezone(KYIV):{form}}"


def print_day(truth: Truth) -> None:
    print(
        f"{truth.day}  {truth.orders_placed:>6,} orders  {truth.turnover:>16,} UAH  "
        f"{truth.offers:>8,} offers"
    )


def print_loaded(loaded: Loaded) -> None:
    rejected = f"{loaded.rejected:>8,} rejected" if loaded.rejected else ""
    print(f"  {loaded.table:<18}{loaded.mode:<14}{loaded.rows:>10,} rows{rejected}")


# In the demo's lines these have a number of their own. The other tables are added up.
_BY_NAME = {"clicks": "clicks", "parcels": "parcels", "price_lists": "price-list lines"}


def print_totals(loads: Iterable[Loaded], seconds: float) -> None:
    rows: Counter[str] = Counter()
    for loaded in loads:
        rows[loaded.table if loaded.table in _BY_NAME else loaded.mode] += loaded.rows
    read = f"{rows['full'] + rows['incremental']:,} rows, {rows['changes']:,} changes"
    others = [f"{rows[table]:,} {name}" for table, name in _BY_NAME.items()]
    print(f"{'':<12}{read}, {', '.join(others[:-1])} and {others[-1]} loaded in {seconds:.1f} s")


def print_built(built: Built) -> None:
    ended = f"{built.ended:>10,} ended" if built.ended else ""
    print(f"  {built.table:<18}{built.added:>10,} new{ended}")


def print_dbt(run: DbtRun, seconds: float) -> None:
    made, passed = run.results["model", "success"], run.results["test", "pass"]
    others = sum(run.results.values()) - made - passed
    print(
        f"{'':<12}warehouse: {made} models built and {passed} tests passed in {seconds:.1f} s"
        f"{f', {others} FAILED or skipped' if others else ''}"
    )


def print_contracts(report: ContractReport, tables: int) -> None:
    for problem in report.broken:
        print(f"  BROKEN     {problem}")
    for column in report.undecided:
        print(f"  UNDECIDED  {column}: share it or list it under not_shared")
    if not (report.broken or report.undecided):
        print(f"  {tables} contracts match the shop's tables")


def print_comparison(table: Comparison) -> None:
    print(
        f"  {table.table:<18}{table.at_source:>10,} {table.unit} at the source "
        f"{table.in_lake:>10,} in the lake  {'equal' if table.equal else 'DIFFERENT'}"
    )
    if not table.equal:
        print(
            f"{'':<20}{table.missing:,} missing, {table.left_over:,} left over, "
            f"{table.different:,} with other values"
        )


def print_behind(tables: list[str]) -> None:
    if tables:
        print(f"  BEHIND     {', '.join(tables)}: `mlh build` brings their history up to date")


def print_history(report: HistoryReport, behind: list[str]) -> None:
    print_behind(behind)
    broken = 0
    for table, (versions, of_them_broken) in report.versions.items():
        broken += of_them_broken
        if of_them_broken:
            print(f"  BROKEN     {table}: {of_them_broken:,} of {versions:,} versions overlap")
    if not broken:
        versions = sum(count for count, _ in report.versions.values())
        print(f"  {versions:,} versions of rows, none overlap")
    print(
        f"  {report.at_the_price:,} of {report.items_sold:,} items were sold at the price that "
        "the offer had at that moment"
    )


def print_rejected(share: RejectedShare) -> None:
    print(
        f"  {share.table:<18}{share.rejected:>10,} of {share.rows:,} rows, "
        f"{share.share:.2%} where {share.allowed:.0%} is allowed"
        f"{'' if share.acceptable else '  TOO MANY'}"
    )
    for reason, count in share.reasons[:_REASONS_SHOWN]:
        print(f"{'':<20}{count:>10,} {reason}")


def print_freshness(table: Freshness) -> None:
    allowed = f"{_hours(table.allowed)} allowed"
    if table.newest is None or table.age is None:
        print(f"  {table.table:<18}nothing yet, {allowed}  LATE")
        return
    print(
        f"  {table.table:<18}newest from {in_kyiv(table.newest, '%Y-%m-%d %H:%M')}, "
        f"{_hours(table.age):>7} old, {allowed}{'' if table.fresh else '  LATE'}"
    )


def _hours(time: timedelta) -> str:
    return f"{time.total_seconds() / 3600:.1f} h"


def print_volumes(volumes: list[Volume]) -> None:
    if not volumes:
        print("  too few days to say what is usual")
    for volume in volumes:
        print(
            f"  {volume.name:<18}{volume.value:>10,} on {volume.day}, {volume.usual:,.0f} are usual"
            f"{'' if volume.enough else '  TOO FEW'}"
        )


def print_upkeep_title() -> None:
    print(f"  {'':<34}{'files':>16}{'MB':>24}{'snapshots':>18}")


def print_tidied(tidied: Tidied) -> None:
    before, after = tidied.before, tidied.after
    print(
        f"  {tidied.table:<34}{before.files:>7,} -> {after.files:>5,}"
        f"{before.bytes / 1e6:>11,.2f} -> {after.bytes / 1e6:>9,.2f}"
        f"{before.snapshots:>9,} -> {after.snapshots:>5,}"
    )


def print_truth(checks: list[TruthCheck]) -> None:
    wrong = [check for check in checks if not check.equal]
    for check in wrong[:_WRONG_SHOWN]:
        print(
            f"  {check.name} of {check.day}, asked at {in_kyiv(check.known_at, '%Y-%m-%d %H:%M')}: "
            f"{shown(check.happened)} is right, {shown(check.in_warehouse)} in the warehouse"
        )
    moments = len({check.known_at for check in checks})
    print(
        f"  {len(checks) - len(wrong):,} of {len(checks):,} numbers are right, "
        f"asked at each of {moments} midnights about every day before"
    )


def shown(value: object) -> str:
    if value is None:
        return "nothing"
    return f"{value:,}" if isinstance(value, (int, Decimal)) else str(value)


def print_numbers(numbers: Mapping[str, object]) -> None:
    for name, value in numbers.items():
        print(f"{name:<20}{shown(value):>18}")


def print_as_known(
    day: date, known: Mapping[datetime, Mapping[str, object]], *, only_changed: bool = False
) -> None:
    """The numbers of a day, with one column for each moment at which any of them was not what it
    had been before."""
    columns: dict[datetime, Mapping[str, object]] = {}
    for at, numbers in known.items():
        if not columns or numbers != [*columns.values()][-1]:
            columns[at] = numbers
    print(f"{day}, as it was known on")
    print(f"{'':<20}" + "".join(f"{in_kyiv(at, '%d %b %H:%M'):>18}" for at in columns))
    for name in dict.fromkeys(name for numbers in columns.values() for name in numbers):
        cells = [numbers.get(name) for numbers in columns.values()]
        if only_changed and len(set(cells)) == 1:
            continue
        print(f"{name:<20}" + "".join(f"{shown(cell):>18}" for cell in cells))


def print_statements(statements: list[dict[str, Any]]) -> None:
    names = [name for name in statements[0] if name not in ("seller_id", "statement_day")]
    widths = {name: max(len(name), 12) + 2 for name in names}
    print(f"{'':<10}" + "".join(f"{name.replace('_', ' '):>{widths[name]}}" for name in names))
    for statement in statements:
        cells = "".join(f"{shown(statement[name]):>{widths[name]}}" for name in names)
        print(f"{statement['statement_day']}{cells}")


def print_versions(versions: list[dict[str, Any]]) -> None:
    """Of the first version every value, of each later one those that have changed."""
    before: dict[str, object] = {}
    for version, after in zip_longest(versions, versions[1:]):
        own = {name: value for name, value in version.items() if not name.startswith("_")}
        print(f"{in_kyiv(version['_valid_from'])}, known since {in_kyiv(version['_known_from'])}")
        for name, value in own.items():
            if before.get(name) != value:
                text = in_kyiv(value) if isinstance(value, datetime) else str(value)
                print(f"  {name:<18}{text}")
        before = own
        ended = version["_valid_to"]
        if ended is not None and (after is None or ended < after["_valid_from"]):
            print(f"{in_kyiv(ended)}, known since {in_kyiv(version['_end_known_from'])}")
            print("  gone")
            before = {}


def print_capture(state: str, slot: Slot | None) -> None:
    if slot is None:
        kept = "no replication slot"
    elif slot.lost:
        kept = "but the shop has lost its place: use `mlh recapture`"
    else:
        kept = f"the shop keeps {_size(slot.kept_bytes).strip()} of its log for it"
    print(f"Capture: {state}, {kept}")


def print_contents(
    contract: TableContract, contents: Contents, column: str, position: int | None
) -> None:
    if position is None:
        reached = "nothing loaded"
    elif column == "_offset":
        reached = f"up to offset {position:,}"
    else:
        reached = f"up to {in_kyiv(moment(position), '%Y-%m-%d %H:%M')}"
    print(
        f"  {contract.table:<18}{contract.load:<13}{contents.files:>4} files "
        f"{contents.rows:>10,} rows {_size(contents.bytes)}   {reached}"
    )


def print_charged(charged: Charged) -> None:
    hours, price = charged.rpu_hours, charged.usd_per_rpu_hour
    cost = "" if price is None else f", ${hours * price:.2f} at ${price} each"
    print(f"Redshift: {hours:.2f} RPU-hours charged in the last 7 days{cost}")


def _size(count: int) -> str:
    return f"{count / 1_000_000:>9,.2f} MB"


def print_outcomes(truth: Truth, days: int, outcomes: list[LoadOutcome]) -> None:
    print(
        f"\nOffers after {days} days: {truth.offers:,} in the shop, "
        f"{truth.offer_versions:,} versions of them since it opened\n"
    )
    compared = [outcome.comparison for outcome in outcomes]
    rows: dict[str, Sequence[str]] = {
        "": [outcome.load for outcome in outcomes],
        "Offers in the lake": [f"{c.in_lake:,}" for c in compared],
        "  deleted in the shop, still here": [f"{c.left_over:,}" for c in compared],
        "  missing or with other values": [f"{c.missing + c.different:,}" for c in compared],
        "Versions kept": [f"{o.versions / truth.offer_versions:.1%}" for o in outcomes],
        "Rows loaded": [f"{o.rows:,}" for o in outcomes],
        "Size in the lake": [_size(o.bytes).strip() for o in outcomes],
    }
    for title, cells in rows.items():
        print(f"{title:<34}" + "".join(f"{cell:>15}" for cell in cells))
