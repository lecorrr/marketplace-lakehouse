import pyarrow as pa
import pytest

from marketplace_lakehouse.checks.contracts import ContractReport, compare_columns
from marketplace_lakehouse.contracts import load_contracts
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

    assert len(contracts) == 10
    assert contracts["customers"].not_shared.keys() == {"full_name", "phone"}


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
    ],
)
def test_a_wrong_contract_is_refused(find: str, replace: str, message: str) -> None:
    with pytest.raises(ContractError, match=message):
        parse_contract(GOOD.replace(find, replace, 1), "offers.toml")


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
