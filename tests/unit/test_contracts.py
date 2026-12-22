import re
from collections import Counter

import pyarrow as pa
import pytest

from marketplace_lakehouse.checks.contracts import ContractReport, compare_columns
from marketplace_lakehouse.contracts import Column, load_contracts
from marketplace_lakehouse.contracts.model import parse_contract
from marketplace_lakehouse.errors import ContractError

GOOD = """
table = "offers"
description = "What a seller asks for a product"
load = "changes"

[columns]
id = "bigint"
price = "numeric(12,2)"
old_price = "numeric(12,2) null"
updated_at = "timestamptz"

[not_shared]
note = "personal data"
"""


def test_every_contract_file_is_valid() -> None:
    contracts = load_contracts()

    by_source = Counter(contract.source for contract in contracts.values())
    assert by_source == {"shop": 10, "storefront": 1, "carrier": 1, "sellers": 1}
    assert contracts["customers"].not_shared.keys() == {"full_name", "phone"}
    assert contracts["clicks"].not_shared.keys() == {"ip", "user_agent"}


def test_types_are_exact() -> None:
    contract = parse_contract(GOOD, "offers.toml")

    assert contract.arrow_schema.field("price").type == pa.decimal128(12, 2)
    assert contract.arrow_schema.field("updated_at").type == pa.timestamp("us", tz="UTC")
    assert [column.nullable for column in contract.columns] == [False, False, True, False]


@pytest.mark.parametrize(
    ("find", "replace", "message"),
    [
        ('"bigint"', '"serial"', "unknown type 'serial'"),
        ('"numeric(12,2)"', '"numeric"', "unknown type 'numeric'"),
        ('load = "changes"', 'load = "sometimes"', "load"),
        ('load = "changes"', 'load = "changes"\nowner = "me"', "owner"),
        ("price =", '"price; DROP TABLE offers" =', "not a plain lower-case name"),
        ('table = "offers"', 'table = "Offers"', "not a plain lower-case name"),
        ('updated_at = "timestamptz"', "", "changed_at is 'updated_at'"),
        ("note =", "price =", "both shared and not shared: price"),
        ('table = "offers"', 'table = "orders"', "describes orders"),
        ("[columns]", "[columns", "contract offers.toml"),
        ("[columns]", 'one_file_per = ["id"]\n[columns]', "one_file_per is for files"),
        ("[columns]", 'one_file_per = ["seller"]\n[columns]', "one_file_per is 'seller'"),
    ],
)
def test_a_wrong_contract_is_refused(find: str, replace: str, message: str) -> None:
    with pytest.raises(ContractError, match=message):
        parse_contract(GOOD.replace(find, replace, 1), "offers.toml")


def test_a_load_suits_its_source() -> None:
    with pytest.raises(ContractError, match="load is 'changes', which there is not for the car"):
        parse_contract(GOOD, "offers.toml", "carrier")


def test_files_need_to_say_which_of_them_counts() -> None:
    files = GOOD.replace('load = "changes"', 'load = "files"')

    with pytest.raises(ContractError, match="one_file_per is for files, and they need it"):
        parse_contract(files, "offers.toml", "sellers")
    assert parse_contract(
        files.replace("[columns]", 'one_file_per = ["id"]\n[columns]'), "offers.toml", "sellers"
    ).one_file_per == ["id"]


def test_the_shop_cannot_send_wrong_rows() -> None:
    with pytest.raises(ContractError, match="the shop's own database are never rejected"):
        parse_contract(GOOD + '[rules]\n"it costs something" = "price > 0"', "offers.toml")


@pytest.mark.parametrize(
    ("type_", "good", "bad"),
    [
        ("bigint", ["0", "-7", "9" * 18], ["", "1.0", "1e3", " 1", "+1", "9" * 19, "N/A"]),
        ("integer", ["0", "-7", "999999999"], ["1234567890", "0x1f"]),
        ("numeric(12,2)", ["0", "-1.5", "1234567890.12"], ["1.234", "1,5", ".5", "12345678901"]),
        ("boolean", ["true", "false"], ["True", "1", "yes"]),
        ("date", ["2026-09-23"], ["23.09.2026", "2026-9-23"]),
        (
            "timestamptz",
            ["2026-09-23T10:00:00Z", "2026-09-23T10:00:00.123456+03:00"],
            ["2026-09-23T10:00:00", "2026-09-23 10:00:00Z", "2026-09-23T10:00:00.1234567Z"],
        ),
        ("text", ["", "a\nb"], ["\x00"]),
    ],
)
def test_text_looks_like_its_type_or_not(type_: str, good: list[str], bad: list[str]) -> None:
    form = re.compile(Column.parse("value", type_).text_form)

    assert [text for text in good if not form.fullmatch(text)] == []
    assert [text for text in bad if form.fullmatch(text)] == []


FOUND = {
    "id": ("bigint", False),
    "price": ("numeric(12,2)", False),
    "old_price": ("numeric(12,2)", True),
    "updated_at": ("timestamp with time zone", False),
    "note": ("text", True),
}


@pytest.mark.parametrize(
    ("change", "broken", "undecided"),
    [
        ({}, [], []),
        ({"price": None}, ["offers.price: gone from the shop"], []),
        (
            {"price": ("numeric(14,2)", False)},
            ["offers.price: numeric(14,2) in the shop, not numeric(12,2)"],
            [],
        ),
        ({"price": ("numeric(12,2)", True)}, ["offers.price: can be null in the shop now"], []),
        ({"old_price": ("numeric(12,2)", False)}, [], []),
        ({"warranty": ("integer", True)}, [], ["offers.warranty"]),
    ],
)
def test_what_the_shop_changed_is_reported(
    change: dict[str, tuple[str, bool] | None], broken: list[str], undecided: list[str]
) -> None:
    found = {name: column for name, column in (FOUND | change).items() if column is not None}
    report = ContractReport()

    compare_columns(parse_contract(GOOD, "offers.toml"), found, report)

    assert (report.broken, report.undecided) == (broken, undecided)


def test_a_missing_table_is_broken() -> None:
    report = ContractReport()

    compare_columns(parse_contract(GOOD, "offers.toml"), {}, report)

    assert report.broken == ["offers: the shop has no such table"]
