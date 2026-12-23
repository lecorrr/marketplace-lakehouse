from __future__ import annotations

import os
import subprocess
import sys
from datetime import date

import psycopg
import pyarrow as pa
import pytest
from pyiceberg.expressions import IsNull
from support.command import Run

from marketplace_lakehouse import __version__
from marketplace_lakehouse.history.tables import open_history
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration


def test_the_shop_opens_once(mlh: Run) -> None:
    code, _, complaint = mlh("advance")
    assert (code, complaint) == (1, "mlh: the shop is not open yet; `mlh open` fills it\n")

    assert mlh("open", "--profile", "tiny")[0] == 0

    code, _, complaint = mlh("open", "--profile", "tiny")
    assert (code, complaint) == (
        1,
        "mlh: the shop is already open; `mlh reset --yes` starts over\n",
    )


def test_a_day_is_played_loaded_built_and_checked(mlh: Run) -> None:
    mlh("load")
    assert mlh("advance", "--days", "2")[0] == 0
    code, output, _ = mlh("load")
    assert code == 0
    assert "offers            changes" in output
    code, output, _ = mlh("check", "history")
    assert code == 1
    assert "BEHIND     " in output
    code, output, _ = mlh("build")
    assert code == 0
    assert output.count(" new") == 13
    code, _, complaint = mlh("check", "truth")
    assert code == 1
    assert "does not exist. `mlh dbt build` makes the warehouse's tables" in complaint
    assert mlh("dbt", "build")[0] == 0

    code, output, complaint = mlh("check")

    assert (code, complaint) == (0, "")
    assert output.count("equal\n") == 13
    assert "versions of rows, none overlap\n" in output
    # 20 numbers of the first day and of the second, known when the second was over.
    assert "40 of 40 numbers are right, asked at each of 1 midnights" in output
    assert output.count(" h allowed\n") == 7
    assert "too few days to say what is usual" in output
    code, output, _ = mlh("status")
    assert code == 0
    assert f"mlh {__version__}" in output
    # The clicks, parcels and price lists have times, the captured tables offsets.
    assert output.count("up to 2026-") == 9
    assert output.count("up to offset ") == 3


def test_a_day_that_is_over_is_not_played_again(mlh: Run) -> None:
    code, output, _ = mlh("advance", "--to", "2026-09-25")
    assert code == 0
    assert [line.split()[0] for line in output.splitlines()] == ["2026-09-25"]

    assert mlh("advance", "--to", "2026-09-25")[:2] == (0, "2026-09-25 is over already.\n")


def test_a_source_that_is_down_does_not_keep_the_others_from_loading(
    mlh: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MLH_CARRIER_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("MLH_CARRIER_ATTEMPTS", "1")

    code, output, complaint = mlh("load")

    assert code == 1
    assert complaint.startswith("mlh: carrier: the carrier's API at http://127.0.0.1:9")
    loaded = {line.split()[0] for line in output.splitlines()}
    assert {"orders", "offers", "clicks", "price_lists"} <= loaded
    monkeypatch.undo()


def test_one_source_can_be_loaded_alone(mlh: Run) -> None:
    code, output, _ = mlh("load", "carrier")

    assert code == 0
    assert [line.split()[0] for line in output.splitlines()] == ["parcels"]


def test_a_table_begins_again_with_what_its_source_still_has(mlh: Run, lab: Lab) -> None:
    def lists() -> pa.Table:
        table = open_history(lab.catalog, lab.contracts["price_lists"])
        columns = ("seller_id", "list_date", "product_id", "price")
        lines = table.read(*columns, where=IsNull(term="_known_to"))
        return lines.sort_by([(name, "ascending") for name in columns]).combine_chunks()

    assert mlh("build")[0] == 0
    before = lists()
    code, output, _ = mlh("set-aside", "price_lists")
    assert code == 0
    assert "bronze.price_lists_until_" in output

    assert mlh("load", "sellers")[0] == 0
    assert mlh("build")[0] == 0
    assert mlh("check", "source")[0] == 0
    assert lists() == before
    with pytest.raises(SystemExit):
        mlh("set-aside", "offers")


def test_a_history_made_anew_is_the_same(mlh: Run, lab: Lab) -> None:
    def versions(table: str) -> pa.Table:
        rows = open_history(lab.catalog, lab.contracts[table]).read()
        return rows.sort_by([(name, "ascending") for name in rows.column_names]).combine_chunks()

    before = {table: versions(table) for table in ("offers", "commission_rates")}

    code, output, _ = mlh("build", "shop", "--anew", *before)

    assert code == 0
    new = {line.split()[0]: line.split()[1] for line in output.splitlines()}
    assert {table for table, added in new.items() if added != "0"} == before.keys()
    assert {table: versions(table) for table in before} == before
    code, output, _ = mlh("build", "--anew")
    assert code == 0
    # Nothing has been sent back yet.
    assert [line.split()[0] for line in output.splitlines() if " 0 new" in line] == ["returns"]
    assert {table: versions(table) for table in before} == before
    assert mlh("check", "history")[0] == 0


def test_the_lake_is_tidied(mlh: Run, lab: Lab) -> None:
    code, output, complaint = mlh("upkeep", "--keep-days", "0")

    assert (code, complaint) == (0, "")
    title, *tables = output.splitlines()
    assert title.split() == ["files", "MB", "snapshots"]
    assert {line.split()[0] for line in tables} >= {
        "bronze.offers",
        "history.offers",
        "marts.daily_numbers",
    }
    assert mlh("load")[0] == 0
    assert mlh("build")[0] == 0
    assert mlh("check", "history")[0] == 0


def test_whoever_has_read_enough_can_leave(variables: dict[str, str]) -> None:
    command = [sys.executable, "-m", "marketplace_lakehouse.cli", "check", "contracts"]
    with subprocess.Popen(
        command, env=os.environ | variables, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    ) as process:
        assert process.stdout is not None
        process.stdout.close()
        assert process.stderr is not None
        assert process.stderr.read() == b""
    assert process.returncode == 1


def test_the_numbers_of_a_day_as_they_were_known(mlh: Run) -> None:
    code, output, _ = mlh("numbers", "2026-09-24")

    assert code == 0
    lines = output.splitlines()
    assert lines[0] == "2026-09-24, as it was known on"
    assert lines[1].split()[:3] == ["25", "Sep", "00:00"]
    assert {line.split()[0] for line in lines[2:]} >= {"turnover_kept", "commission", "visitors"}

    assert mlh("numbers", "2027-01-01")[:2] == (1, "There are no numbers of 2027-01-01 yet.\n")


def test_what_a_seller_was_paid(mlh: Run) -> None:
    code, output, _ = mlh("statements", "1")

    assert code == 0
    title, *evenings = output.splitlines()
    assert title.endswith("  to pay")
    # On an evening when there is nothing to say about a seller he gets no statement.
    assert {line.split()[0] for line in evenings} <= {"2026-09-23", "2026-09-24"}
    assert evenings
    assert mlh("statements", "9")[:2] == (1, "There is no statement for a seller 9.\n")


def test_the_shop_at_some_moment(mlh: Run) -> None:
    noon, then = "2026-09-24 12:00", "2026-09-24 00:00"

    code, known_now, _ = mlh("at", noon)
    _, known_then, _ = mlh("at", noon, "--known-at", then)

    assert code == 0
    assert [line.split()[0] for line in known_now.splitlines()] == [
        "offers",
        "offers_on_sale",
        "price_total",
        "orders_to_ship",
        "orders_on_their_way",
        "parcels_to_collect",
    ]
    assert known_then != known_now
    # The first offer was made before anybody was watching.
    assert mlh("at", "2020-01-01")[1].split()[:2] == ["offers", "0"]


def test_every_version_of_a_row(mlh: Run) -> None:
    code, output, _ = mlh("versions", "categories", "1")
    assert code == 0
    assert output.splitlines()[0].endswith(", known since 2026-09-23 00:00:00")
    assert "  name " in output

    assert mlh("versions", "offers", "0")[:2] == (1, "There has never been 0 in offers.\n")
    assert mlh("versions", "offers", "zero")[0] == 1


def test_a_row_deleted_behind_a_watermark_is_found(mlh: Run, app: psycopg.Connection) -> None:
    app.execute(
        "INSERT INTO products (id, category_id, name, brand, updated_at) "
        "VALUES (999, 1, 'Смартфон', 'Tivexa', '2026-09-23')"
    )
    app.execute("DELETE FROM commission_rates WHERE id = 1")

    code, output, _ = mlh("check", "source")

    assert code == 1
    assert "1 missing, 0 left over, 0 with other values" in output
    assert "0 missing, 1 left over, 0 with other values" in output
    app.execute("DELETE FROM products WHERE id = 999")


def test_a_column_nobody_decided_about_is_reported_and_not_loaded(lab: Lab, mlh: Run) -> None:
    with psycopg.connect(lab.settings.shop_conninfo("shop_owner")) as owner:
        owner.execute("ALTER TABLE sellers ADD COLUMN owner_phone text")

    code, output, _ = mlh("check", "contracts")
    assert code == 1
    assert "UNDECIDED  sellers.owner_phone" in output
    assert mlh("load")[0] == 0


def test_a_broken_contract_stops_the_load(lab: Lab, mlh: Run) -> None:
    with psycopg.connect(lab.settings.shop_conninfo("shop_owner")) as owner:
        owner.execute("ALTER TABLE products ALTER COLUMN brand TYPE varchar(80)")

    code, _, complaint = mlh("load")

    assert code == 1
    assert "products.brand: character varying(80) in the shop, not text" in complaint


def test_a_wrong_password_is_one_line(mlh: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MLH_SHOP_APP_PASSWORD", "wrong")

    code, _, complaint = mlh("advance")

    assert code == 1
    assert complaint.startswith("mlh: the shop's database: ")
    assert "Traceback" not in complaint


def test_the_demo_ends_well(mlh: Run) -> None:
    code, output, _ = mlh("demo", "--profile", "tiny", "--days", "2")

    assert code == 0
    assert output.count(" models built and ") == 2
    assert "60 of 60 numbers are right, asked at each of 2 midnights" in output
    assert "2026-09-24, as it was known on\n" in output


def test_a_day_that_fails_half_way_did_not_happen(
    lab: Lab, monkeypatch: pytest.MonkeyPatch, app: psycopg.Connection
) -> None:
    def count() -> object:
        return app.execute("SELECT count(*), max(updated_at) FROM orders").fetchone()

    before, days = count(), lab.simulation.progress().days
    monkeypatch.setattr(
        "marketplace_lakehouse.shop.simulation._delete", lambda *_: (_ for _ in ()).throw(OSError)
    )
    with pytest.raises(OSError):  # noqa: PT011
        lab.simulation.advance()

    assert (count(), lab.simulation.progress().days) == (before, days)
    monkeypatch.undo()
    assert lab.simulation.advance().day == date(2026, 9, 23 + days)
    assert lab.simulation.progress().profile == PROFILES["tiny"]
