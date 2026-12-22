from __future__ import annotations

from collections.abc import Callable
from datetime import date

import psycopg
import pytest

from marketplace_lakehouse import __version__
from marketplace_lakehouse.cli import main
from marketplace_lakehouse.lab import Lab
from marketplace_lakehouse.shop.profiles import PROFILES

pytestmark = pytest.mark.integration

Run = Callable[..., tuple[int, str, str]]


@pytest.fixture
def mlh(lab: Lab, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> Run:
    """The command on this module's own shop: exit code, output, complaints."""
    monkeypatch.setenv("MLH_SHOP_DATABASE", lab.settings.shop_database)
    monkeypatch.setenv("MLH_WAREHOUSE", lab.settings.warehouse)

    def run(*arguments: str) -> tuple[int, str, str]:
        code = main(arguments)
        printed = capsys.readouterr()
        return code, printed.out, printed.err

    return run


def test_the_shop_opens_once(mlh: Run) -> None:
    code, _, complaint = mlh("advance")
    assert (code, complaint) == (1, "mlh: the shop is not open yet; `mlh open` fills it\n")

    assert mlh("open", "--profile", "tiny")[0] == 0

    code, _, complaint = mlh("open", "--profile", "tiny")
    assert (code, complaint) == (1, "mlh: the shop is already open; `mlh reset` starts over\n")


def test_a_day_is_played_loaded_and_checked(mlh: Run) -> None:
    assert mlh("advance", "--days", "2")[0] == 0
    code, output, _ = mlh("load")
    assert code == 0
    assert "offers            changes" in output

    code, output, complaint = mlh("check")

    assert (code, complaint) == (0, "")
    assert output.count("equal\n") == 10
    assert "13 of 13 numbers equal what really happened" in output
    assert f"mlh {__version__}" in mlh("status")[1]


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
    assert "13 of 13 numbers equal what really happened" in output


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
