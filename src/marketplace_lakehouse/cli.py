"""The `mlh` command."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from marketplace_lakehouse import __version__
from marketplace_lakehouse.compare import LoadOutcome, compare_loads
from marketplace_lakehouse.config import load_settings
from marketplace_lakehouse.contracts import SOURCES, load_contracts
from marketplace_lakehouse.errors import LakehouseError
from marketplace_lakehouse.lab import FAILURES, Failed, Lab
from marketplace_lakehouse.lake.bronze import POSITION, open_bronze
from marketplace_lakehouse.shop.day import Truth
from marketplace_lakehouse.shop.profiles import PROFILES
from marketplace_lakehouse.sources.capture import Slot

_START = date(2026, 9, 23)
_SEED = 7


@dataclass(frozen=True)
class Command:
    run: Callable[[argparse.Namespace], bool]
    help: str


def main(arguments: Sequence[str] | None = None) -> int:
    """0 when all is well, 1 when a check found a difference or something failed."""
    options = _parser().parse_args(arguments)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    try:
        return 0 if COMMANDS[options.command].run(options) else 1
    except FAILURES as error:
        print(f"mlh: {_explained(error)}", file=sys.stderr)
        return 1


def _explained(error: Exception) -> str:
    if isinstance(error, LakehouseError):
        return str(error)
    # The drivers do not say whose database it was. There is only one.
    text = f"the shop's database: {str(error).strip()}"
    return f"{text}\n`mlh prepare` creates what is missing" if "does not exist" in text else text


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mlh", description="A marketplace and its lakehouse")
    parser.add_argument("--version", action="version", version=f"mlh {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)
    parsers = {
        name: commands.add_parser(name, help=command.help, description=command.help)
        for name, command in COMMANDS.items()
    }
    for name in ("open", "demo", "compare"):
        parsers[name].add_argument("--profile", choices=PROFILES, default="small")
        parsers[name].add_argument("--seed", type=int, default=_SEED)
        parsers[name].add_argument("--start", type=date.fromisoformat, default=_START)
    for name, days in (("advance", 1), ("demo", 7), ("compare", 7)):
        parsers[name].add_argument("--days", type=_positive, default=days)
    parsers["load"].add_argument("source", choices=SOURCES, nargs="?", help="all when left out")
    parsers["load"].add_argument(
        "--live", action="store_true", help="go by the real clock, not the simulated shop's"
    )
    parsers["check"].add_argument("what", choices=_CHECKS, nargs="?", help="all when left out")
    contracts = load_contracts().values()
    parsers["recapture"].add_argument(
        "--anew",
        nargs="+",
        default=[],
        metavar="TABLE",
        choices=[contract.table for contract in contracts if contract.load == "changes"],
        help="begin these tables again and keep what the lake has of them under another name",
    )
    parsers["set-aside"].add_argument(
        "table", choices=[contract.table for contract in contracts if contract.load != "changes"]
    )
    parsers["rejected"].add_argument(
        "table", choices=[contract.table for contract in contracts if contract.can_reject]
    )
    parsers["rejected"].add_argument("--limit", type=_positive, default=20)
    parsers["reset"].add_argument("--yes", action="store_true", required=True)
    return parser


def _positive(text: str) -> int:
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError(f"{number} is not at least 1")
    return number


def _lab(_: argparse.Namespace) -> Lab:
    return Lab(load_settings())


def _prepare(options: argparse.Namespace) -> bool:
    _lab(options).prepare()
    print("The shop's database and the warehouse are ready.")
    return True


def _open(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    lab.simulation.open(PROFILES[options.profile], options.seed, options.start)
    lab.start_capture()
    print(f"The {options.profile} shop is open on {options.start}, and its changes are captured.")
    return True


def _advance(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    for _ in range(options.days):
        _print_day(lab.simulation.advance().truth)
    return True


def _print_day(truth: Truth) -> None:
    print(
        f"{truth.day}  {truth.orders_placed:>6,} orders  {truth.turnover:>16,} UAH  "
        f"{truth.offers:>8,} offers"
    )


def _load(options: argparse.Namespace) -> bool:
    well = True
    sources = [options.source] if options.source else SOURCES
    for loaded in _lab(options).load(sources, live=options.live):
        if isinstance(loaded, Failed):
            _print_failure(loaded)
            well = False
        else:
            rejected = f"{loaded.rejected:>8,} rejected" if loaded.rejected else ""
            print(f"  {loaded.table:<18}{loaded.mode:<14}{loaded.rows:>10,} rows{rejected}")
    return well


def _print_failure(failed: Failed) -> None:
    print(f"mlh: {failed.source}: {_explained(failed.error)}", file=sys.stderr)


def _check(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    return _run_checks(lab, [options.what] if options.what else [*_CHECKS])


def _run_checks(lab: Lab, names: list[str]) -> bool:
    """Runs every check even when one has failed: the others may tell why."""
    results = []
    for name in names:
        print(f"Check: {name}")
        results.append(_CHECKS[name](lab))
    return all(results)


def _check_contracts(lab: Lab) -> bool:
    report = lab.check_contracts()
    for problem in report.broken:
        print(f"  BROKEN     {problem}")
    for column in report.undecided:
        print(f"  UNDECIDED  {column}: share it or list it under not_shared")
    if report.broken or report.undecided:
        return False
    print(f"  {len(lab.contracts_of('shop'))} contracts match the shop's tables")
    return True


def _check_source(lab: Lab) -> bool:
    equal = True
    for table in lab.compare_with_sources():
        verdict = "equal" if table.equal else "DIFFERENT"
        print(
            f"  {table.table:<18}{table.at_source:>10,} {table.unit} at the source "
            f"{table.in_lake:>10,} in the lake  {verdict}"
        )
        if not table.equal:
            print(
                f"{'':<20}{table.missing:,} missing, {table.left_over:,} left over, "
                f"{table.different:,} with other values"
            )
        equal = equal and table.equal
    return equal


_REASONS_SHOWN = 5


def _check_rejected(lab: Lab) -> bool:
    acceptable = True
    for share in lab.rejected_shares():
        print(
            f"  {share.table:<18}{share.rejected:>10,} of {share.rows:,} rows, "
            f"{share.share:.2%} where {share.allowed:.0%} is allowed"
            f"{'' if share.acceptable else '  TOO MANY'}"
        )
        for reason, count in share.reasons[:_REASONS_SHOWN]:
            print(f"{'':<20}{count:>10,} {reason}")
        acceptable = acceptable and share.acceptable
    return acceptable


def _rejected(options: argparse.Namespace) -> bool:
    for place, reason in _lab(options).rejected_rows(options.table, options.limit):
        print(f"{place}: {reason}")
    return True


def _check_truth(lab: Lab) -> bool:
    checks = lab.compare_with_truth()
    wrong = [check for check in checks if not check.equal]
    for check in wrong:
        print(f"  {check.day} {check.name}: {check.happened} happened, {check.in_lake} in the lake")
    print(f"  {len(checks) - len(wrong)} of {len(checks)} numbers equal what really happened")
    return not wrong


_CHECKS: dict[str, Callable[[Lab], bool]] = {
    "contracts": _check_contracts,
    "source": _check_source,
    "rejected": _check_rejected,
    "truth": _check_truth,
}


def _status(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    progress = lab.simulation.progress()
    print(f"mlh {__version__}")
    print(f"Shop: {progress.profile.name}, {progress.days} days since {progress.start}")
    print(f"Capture: {lab.capture.state()}, {_kept_log(lab.capture.slot())}")
    print("Lake:")
    for contract in lab.contracts.values():
        table = open_bronze(lab.catalog, contract)
        contents = table.contents()
        column = POSITION[contract.load]
        print(
            f"  {contract.table:<18}{contract.load:<13}{contents.files:>4} files "
            f"{contents.rows:>10,} rows {_size(contents.bytes)}"
            f"   {_position(column, table.position(column))}"
        )
    return True


def _kept_log(slot: Slot | None) -> str:
    if slot is None:
        return "no replication slot"
    if slot.lost:
        return "but the shop has lost its place: use `mlh recapture`"
    return f"the shop keeps {_size(slot.kept_bytes).strip()} of its log for it"


def _position(column: str, position: int | None) -> str:
    if position is None:
        return "nothing loaded"
    if column == "_offset":
        return f"up to offset {position:,}"
    moment = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=position)
    return f"up to {moment:%Y-%m-%d %H:%M} UTC"


def _size(count: int) -> str:
    return f"{count / 1_000_000:>9,.2f} MB"


def _demo(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    lab.start_over()
    lab.simulation.open(PROFILES[options.profile], options.seed, options.start)
    lab.start_capture()
    for _ in range(options.days):
        _print_day(lab.simulation.advance().truth)
        started = time.monotonic()
        rows: Counter[str] = Counter()
        for loaded in lab.load():
            if isinstance(loaded, Failed):
                _print_failure(loaded)
                return False
            rows[loaded.table if loaded.table in _BY_NAME else loaded.mode] += loaded.rows
        print(f"{'':<12}{_counted(rows)} loaded in {time.monotonic() - started:.1f} s")
    return _run_checks(lab, [*_CHECKS])


# In the demo's lines these have a number of their own. The other tables are added up.
_BY_NAME = {"clicks": "clicks", "parcels": "parcels", "price_lists": "price-list lines"}


def _counted(rows: Counter[str]) -> str:
    read = f"{rows['full'] + rows['incremental']:,} rows, {rows['changes']:,} changes"
    others = [f"{rows[table]:,} {name}" for table, name in _BY_NAME.items()]
    return f"{read}, {', '.join(others[:-1])} and {others[-1]}"


def _compare(options: argparse.Namespace) -> bool:
    truth, outcomes = compare_loads(
        load_settings(),
        PROFILES[options.profile],
        options.seed,
        options.start,
        options.days,
        report=_print_day,
    )
    print(
        f"\nOffers after {options.days} days: {truth.offers:,} in the shop, "
        f"{truth.offer_versions:,} versions of them since it opened\n"
    )
    _print_row("", [outcome.load for outcome in outcomes])
    for title, cells in _outcome_rows(truth, outcomes).items():
        _print_row(title, cells)
    return True


def _outcome_rows(truth: Truth, outcomes: list[LoadOutcome]) -> dict[str, list[str]]:
    compared = [outcome.comparison for outcome in outcomes]
    return {
        "Offers in the lake": [f"{c.in_lake:,}" for c in compared],
        "  deleted in the shop, still here": [f"{c.left_over:,}" for c in compared],
        "  missing or with other values": [f"{c.missing + c.different:,}" for c in compared],
        "Versions kept": [f"{o.versions / truth.offer_versions:.1%}" for o in outcomes],
        "Rows loaded": [f"{o.rows:,}" for o in outcomes],
        "Size in the lake": [_size(o.bytes).strip() for o in outcomes],
    }


def _print_row(title: str, cells: Iterable[str]) -> None:
    print(f"{title:<34}" + "".join(f"{cell:>15}" for cell in cells))


def _recapture(options: argparse.Namespace) -> bool:
    for name in _lab(options).recapture(options.anew):
        print(f"The rows loaded so far are kept in {name}.")
    print("The captured tables are being copied again; `mlh load` brings the copy to the lake.")
    return True


def _set_aside(options: argparse.Namespace) -> bool:
    print(f"The rows loaded so far are kept in {_lab(options).set_aside(options.table)}.")
    print("The next `mlh load` begins the table again with whatever its source still has.")
    return True


def _reset(options: argparse.Namespace) -> bool:
    _lab(options).start_over()
    print("The shop, its topics, the sellers' files and the lake's tables are gone.")
    return True


COMMANDS = {
    "prepare": Command(_prepare, "Create the shop's database, the buckets and the warehouse"),
    "open": Command(_open, "Fill the shop and start capturing its changes"),
    "advance": Command(_advance, "Play the next days in the shop"),
    "load": Command(_load, "Bring the lake up to date with its sources"),
    "check": Command(_check, "Compare the lake with the contracts, the sources and the truth"),
    "rejected": Command(_rejected, "Show rows that do not fit their contract, newest first"),
    "recapture": Command(_recapture, "Copy the captured tables again (see docs/runbook.md)"),
    "set-aside": Command(_set_aside, "Rename a table, so that the next load begins it again"),
    "status": Command(_status, "Show how far everything is"),
    "demo": Command(_demo, "Start over and play, load and check a week"),
    "compare": Command(_compare, "Load the same offers in three ways and show what each misses"),
    "reset": Command(_reset, "Delete the shop, its topics, the files and the lake's tables"),
}


if __name__ == "__main__":
    sys.exit(main())
