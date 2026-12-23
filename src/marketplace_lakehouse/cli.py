"""The `mlh` command."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from marketplace_lakehouse import __version__, report
from marketplace_lakehouse.clock import KYIV
from marketplace_lakehouse.compare import compare_loads
from marketplace_lakehouse.config import load_settings
from marketplace_lakehouse.contracts import SOURCES, load_contracts
from marketplace_lakehouse.errors import LakehouseError
from marketplace_lakehouse.lab import FAILURES, SHOP_FAILURES, Failed, Lab
from marketplace_lakehouse.lake.bronze import POSITION, open_bronze
from marketplace_lakehouse.loads.result import Loaded
from marketplace_lakehouse.shop.profiles import PROFILES

_START = date(2026, 9, 23)
_SEED = 7


@dataclass(frozen=True)
class Command:
    run: Callable[[argparse.Namespace], bool]
    help: str
    # Some concern the shop and this machine, and a lake on AWS makes no difference to them.
    on_aws: bool = True


def main(arguments: Sequence[str] | None = None) -> int:
    """0 when all is well, 1 when a check found a difference or something failed."""
    parser = _parser()
    options = parser.parse_args(arguments)
    if options.aws and not COMMANDS[options.command].on_aws:
        parser.error(f"leave out --aws: `{options.command}` is for the shop and the lake here")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    # This one has set a level of its own, and tells of every attempt.
    logging.getLogger("trino").setLevel(logging.WARNING)
    # And this one prints where in it a sign-in has failed, before it says so.
    logging.getLogger("botocore.credentials").setLevel(logging.CRITICAL)
    try:
        well = COMMANDS[options.command].run(options)
        sys.stdout.flush()
    except BrokenPipeError:
        # Whoever was reading has read enough, as `head` does. Python would complain once more when
        # it closes its output.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 1
    except FAILURES as error:
        print(f"mlh: {_explained(error, options)}", file=sys.stderr)
        return 1
    return 0 if well else 1


def _explained(error: Exception, options: argparse.Namespace) -> str:
    text = str(error).strip()
    if isinstance(error, LakehouseError) or (isinstance(error, OSError) and error.filename):
        return text
    # The drivers do not say who it was that failed.
    if isinstance(error, SHOP_FAILURES):
        hint = "\n`mlh prepare` creates what is missing" if "does not exist" in text else ""
        return f"the shop's database: {text}{hint}"
    if options.aws:
        return f"the lake on AWS: {text}\n`make aws-check` says who is signed in and what is there"
    return f"the lake: {text}\n`docker compose ps` says what is running"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mlh", description="A marketplace and its lakehouse")
    parser.add_argument("--version", action="version", version=f"mlh {__version__}")
    parser.add_argument(
        "--aws", action="store_true", help="with the lake that `make aws-up` has made on AWS"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    parsers = {
        name: commands.add_parser(name, help=command.help, description=command.help)
        for name, command in COMMANDS.items()
    }
    for name in ("open", "demo", "compare"):
        parsers[name].add_argument("--profile", choices=PROFILES, default="small")
        parsers[name].add_argument("--seed", type=int, default=_SEED)
        parsers[name].add_argument("--start", type=_day, default=_START)
    until = parsers["advance"].add_mutually_exclusive_group()
    until.add_argument("--days", type=_positive, default=1)
    until.add_argument(
        "--to", type=_day, metavar="DAY", help="play until this day is over, if it is not yet"
    )
    for name in ("demo", "compare"):
        parsers[name].add_argument("--days", type=_positive, default=7)
    for name in ("load", "build"):
        parsers[name].add_argument("source", choices=SOURCES, nargs="?", help="all when left out")
    for name in ("load", "build"):
        parsers[name].add_argument(
            "--live", action="store_true", help="go by the real clock, not the simulated shop's"
        )
    parsers["check"].add_argument("what", choices=_CHECKS, nargs="?", help="all when left out")
    contracts = load_contracts().values()
    parsers["build"].add_argument(
        "--anew",
        nargs="*",
        metavar="TABLE",
        choices=[contract.table for contract in contracts],
        help="drop the history of these tables, or of all, and make it again from what was loaded",
    )
    parsers["dbt"].add_argument(
        "arguments", nargs=argparse.REMAINDER, help="such as `build` or `build --select dim_offers`"
    )
    parsers["upkeep"].add_argument(
        "--keep-days",
        type=_whole,
        default=7,
        help="forget snapshots older than this; with 0 make sure that nothing else is running",
    )
    parsers["numbers"].add_argument("day", type=_day, help="such as 2026-09-25")
    parsers["statements"].add_argument("seller", type=_positive, help="such as 20")
    parsers["at"].add_argument("moment", type=_moment, help="such as '2026-09-25 14:05' in Kyiv")
    parsers["at"].add_argument(
        "--known-at", type=_moment, metavar="MOMENT", help="as far as was known then"
    )
    parsers["versions"].add_argument(
        "table",
        choices=[c.table for c in contracts if c.load in ("full", "incremental", "changes")],
    )
    parsers["versions"].add_argument("key")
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


def _moment(text: str) -> datetime:
    try:
        moment = datetime.fromisoformat(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"{text!r} is not like '2026-09-25 14:05'") from error
    return moment if moment.tzinfo else moment.replace(tzinfo=KYIV)


def _day(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"{text!r} is not like 2026-09-25") from error


def _whole(text: str, least: int = 0) -> int:
    number = int(text)
    if number < least:
        raise argparse.ArgumentTypeError(f"{number} is not at least {least}")
    return number


def _positive(text: str) -> int:
    return _whole(text, least=1)


def _lab(options: argparse.Namespace) -> Lab:
    return Lab(load_settings(on_aws=options.aws))


def _prepare(options: argparse.Namespace) -> bool:
    _lab(options).prepare()
    print("The shop's database and the lake are ready.")
    return True


def _open(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    lab.simulation.open(PROFILES[options.profile], options.seed, options.start)
    lab.start_capture()
    print(f"The {options.profile} shop is open on {options.start}, and its changes are captured.")
    return True


def _advance(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    days = options.days if options.to is None else lab.simulation.days_until(options.to)
    for _ in range(days):
        report.print_day(lab.simulation.advance().truth)
    if not days:
        print(f"{options.to} is over already.")
    return True


def _load(options: argparse.Namespace) -> bool:
    sources = [options.source] if options.source else SOURCES
    return _each(_lab(options).load(sources, live=options.live), report.print_loaded, options)


def _build(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    if options.anew is not None:
        lab.forget_history(options.anew or lab.contracts)
    sources = [options.source] if options.source else SOURCES
    return _each(lab.build(sources, live=options.live), report.print_built, options)


def _dbt(options: argparse.Namespace) -> bool:
    return _lab(options).run_dbt(*options.arguments).well


def _each[T](
    results: Iterable[T | Failed], tell: Callable[[T], None], options: argparse.Namespace
) -> bool:
    """Tells of each result as soon as it is there. False if any source has failed."""
    well = True
    for result in results:
        if isinstance(result, Failed):
            print(f"mlh: {result.what}: {_explained(result.error, options)}", file=sys.stderr)
            well = False
        else:
            tell(result)
    return well


def _check(options: argparse.Namespace) -> bool:
    return _run_checks(_lab(options), [options.what] if options.what else [*_CHECKS])


def _run_checks(lab: Lab, names: list[str]) -> bool:
    """Runs every check even when one has failed: the others may tell why."""
    results = []
    for name in names:
        print(f"Check: {name}")
        results.append(_CHECKS[name](lab))
    return all(results)


def _check_contracts(lab: Lab) -> bool:
    found = lab.check_contracts()
    report.print_contracts(found, len(lab.contracts_of("shop")))
    return not (found.broken or found.undecided)


def _check_source(lab: Lab) -> bool:
    equal = True
    for table in lab.compare_with_sources():
        report.print_comparison(table)
        equal = equal and table.equal
    return equal


def _check_history(lab: Lab) -> bool:
    behind, found = lab.behind(), lab.check_history()
    report.print_history(found, behind)
    return found.consistent and not behind


def _check_rejected(lab: Lab) -> bool:
    acceptable = True
    for share in lab.rejected_shares():
        report.print_rejected(share)
        acceptable = acceptable and share.acceptable
    return acceptable


def _check_freshness(lab: Lab) -> bool:
    fresh = True
    for table in lab.freshness():
        report.print_freshness(table)
        fresh = fresh and table.fresh
    return fresh


def _check_volumes(lab: Lab) -> bool:
    volumes = lab.volumes()
    report.print_volumes(volumes)
    return all(volume.enough for volume in volumes)


def _check_truth(lab: Lab) -> bool:
    checks = lab.compare_with_truth()
    report.print_truth(checks)
    return all(check.equal for check in checks)


_CHECKS: dict[str, Callable[[Lab], bool]] = {
    "contracts": _check_contracts,
    "source": _check_source,
    "history": _check_history,
    "rejected": _check_rejected,
    "freshness": _check_freshness,
    "volumes": _check_volumes,
    "truth": _check_truth,
}


def _upkeep(options: argparse.Namespace) -> bool:
    tidied = _lab(options).upkeep(keep=timedelta(days=options.keep_days))
    report.print_upkeep_title()
    return _each(tidied, report.print_tidied, options)


def _numbers(options: argparse.Namespace) -> bool:
    known = _lab(options).numbers(options.day)
    if not known:
        print(f"There are no numbers of {options.day} yet.")
        return False
    report.print_as_known(options.day, known)
    return True


def _statements(options: argparse.Namespace) -> bool:
    statements = _lab(options).statements(options.seller)
    if not statements:
        print(f"There is no statement for a seller {options.seller}.")
        return False
    report.print_statements(statements)
    return True


def _at(options: argparse.Namespace) -> bool:
    report.print_numbers(_lab(options).shop_at(options.moment, options.known_at))
    return True


def _versions(options: argparse.Namespace) -> bool:
    versions = _lab(options).versions(options.table, options.key)
    if not versions:
        print(f"There has never been {options.key} in {options.table}.")
        return False
    report.print_versions(versions)
    return True


def _rejected(options: argparse.Namespace) -> bool:
    for place, reason in _lab(options).rejected_rows(options.table, options.limit):
        print(f"{place}: {reason}")
    return True


def _recapture(options: argparse.Namespace) -> bool:
    for name in _lab(options).recapture(options.anew):
        print(f"The rows loaded so far are kept in {name}.")
    print("The captured tables are being copied again; `mlh load` brings the copy to the lake.")
    return True


def _set_aside(options: argparse.Namespace) -> bool:
    print(f"The rows loaded so far are kept in {_lab(options).set_aside(options.table)}.")
    print("The next `mlh load` begins the table again with whatever its source still has.")
    return True


def _status(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    progress = lab.simulation.progress()
    print(f"mlh {__version__}")
    print(f"Shop: {progress.profile.name}, {progress.days} days since {progress.start}")
    report.print_capture(lab.capture.state(), lab.capture.slot())
    print("Lake:")
    for contract in lab.contracts.values():
        table = open_bronze(lab.catalog, contract)
        column = POSITION[contract.load]
        report.print_contents(contract, table.contents(), column, table.position(column))
    report.print_behind(lab.behind())
    _tell_what_it_costs(lab)
    return True


def _tell_what_it_costs(lab: Lab) -> None:
    charged = lab.charged()
    if charged is not None:
        report.print_charged(charged)


def _demo(options: argparse.Namespace) -> bool:
    lab = _lab(options)
    if options.aws:
        print("The shop starts over, and with it the lake on AWS and the one here.")
    lab.start_over()
    lab.simulation.open(PROFILES[options.profile], options.seed, options.start)
    lab.start_capture()
    for day in range(1, options.days + 1):
        report.print_day(lab.simulation.advance().truth)
        started = time.monotonic()
        loads: list[Loaded] = []
        if not _each(lab.load(), loads.append, options):
            return False
        report.print_totals(loads, time.monotonic() - started)
        started = time.monotonic()
        if not _each(lab.build(), lambda _: None, options):
            return False
        print(f"{'':<12}history built in {time.monotonic() - started:.1f} s")
        # Once on the way, so that the last run has something to go on from.
        if day in (options.days // 2, options.days):
            started = time.monotonic()
            run = lab.run_dbt("build", quiet=True)
            report.print_dbt(run, time.monotonic() - started)
            if not run.well:
                return False
    well = _run_checks(lab, [*_CHECKS])
    print()
    # Long enough ago that something about it has become known since.
    some_day = options.start + timedelta(days=options.days // 2)
    report.print_as_known(some_day, lab.numbers(some_day), only_changed=True)
    _tell_what_it_costs(lab)
    return well


def _compare(options: argparse.Namespace) -> bool:
    truth, outcomes = compare_loads(
        load_settings(),
        PROFILES[options.profile],
        options.seed,
        options.start,
        options.days,
        report=report.print_day,
    )
    report.print_outcomes(truth, options.days, outcomes)
    return True


def _reset(options: argparse.Namespace) -> bool:
    _lab(options).start_over()
    print("The shop, its topics, the sellers' files and the lake's tables are gone.")
    return True


COMMANDS = {
    "prepare": Command(_prepare, "Create the shop's database, the buckets and the warehouse"),
    "open": Command(_open, "Fill the shop and start capturing its changes", on_aws=False),
    "advance": Command(_advance, "Play the next days in the shop", on_aws=False),
    "load": Command(_load, "Bring the lake up to date with its sources"),
    "build": Command(_build, "Bring the history up to date with what was loaded"),
    "dbt": Command(_dbt, "Run dbt with this project's settings, to bring the warehouse up to date"),
    "check": Command(_check, "Compare the lake with the contracts, the sources and the truth"),
    "upkeep": Command(_upkeep, "Merge small files and forget old snapshots, in every table"),
    "numbers": Command(_numbers, "Show the numbers of a day, as known on every morning since"),
    "statements": Command(_statements, "Show what a seller was paid on every evening"),
    "at": Command(_at, "Show what there was in the shop at any moment"),
    "versions": Command(_versions, "Show every version of a row"),
    "rejected": Command(_rejected, "Show rows that do not fit their contract, newest first"),
    "recapture": Command(
        _recapture, "Copy the captured tables again (see docs/runbook.md)", on_aws=False
    ),
    "set-aside": Command(_set_aside, "Rename a table, so that the next load begins it again"),
    "status": Command(_status, "Show how far everything is"),
    "demo": Command(_demo, "Start over and play, load, build and check a week"),
    "compare": Command(
        _compare, "Load the same offers in three ways and show what each misses", on_aws=False
    ),
    "reset": Command(_reset, "Delete the shop, its topics, the files and the lake's tables"),
}


if __name__ == "__main__":
    sys.exit(main())
