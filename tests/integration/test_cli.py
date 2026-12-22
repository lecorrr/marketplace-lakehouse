from __future__ import annotations

from datetime import date

import psycopg
import pytest
from support.command import Run

from marketplace_lakehouse import __version__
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


def test_a_day_is_played_loaded_and_checked(mlh: Run) -> None:
    assert mlh("advance", "--days", "2")[0] == 0
    code, output, _ = mlh("load")
    assert code == 0
    assert "offers            changes" in output

    code, output, complaint = mlh("check")

    assert (code, complaint) == (0, "")
    assert output.count("equal\n") == 13
    assert "33 of 33 numbers equal what really happened" in output
    code, output, _ = mlh("status")
    assert code == 0
    assert f"mlh {__version__}" in output
    # The clicks, parcels and price lists have times, the captured tables offsets.
    assert output.count("up to 2026-") == 9
    assert output.count("up to offset ") == 3


def test_a_source_that_is_down_does_not_keep_the_others_from_loading(
    mlh: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    mlh("advance")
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


def test_a_table_begins_again_with_what_its_source_still_has(mlh: Run) -> None:
    code, output, _ = mlh("set-aside", "price_lists")
    assert code == 0
    assert "bronze.price_lists_until_" in output

    assert mlh("load", "sellers")[0] == 0
    assert mlh("check", "truth")[0] == 0
    with pytest.raises(SystemExit):
        mlh("set-aside", "offers")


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
    assert "33 of 33 numbers equal what really happened" in output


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
