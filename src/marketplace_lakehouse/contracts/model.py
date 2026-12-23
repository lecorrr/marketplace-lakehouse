"""Reading and validating the contract files."""

from __future__ import annotations

import re
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cached_property
from importlib import resources
from importlib.resources.abc import Traversable
from typing import Literal, Self, get_args

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from marketplace_lakehouse.errors import ContractError

# full: the whole table every time. incremental: the rows changed since the last load.
# changes: every change, from the database's log. events: a stream that is only ever added to.
# files: whatever has been put into the inbox.
Load = Literal["full", "incremental", "changes", "events", "files"]
# Whose data it is. Each has a folder of contracts.
Source = Literal["shop", "storefront", "carrier", "sellers"]
SOURCES: tuple[Source, ...] = get_args(Source)
_LOADS: dict[Source, tuple[Load, ...]] = {
    "shop": ("full", "incremental", "changes"),
    "storefront": ("events",),
    "carrier": ("incremental",),
    "sellers": ("files",),
}

_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_NUMERIC = re.compile(r"^numeric\((\d+),(\d+)\)$")
_ARROW_TYPES = {
    "bigint": pa.int64(),
    "integer": pa.int32(),
    "text": pa.string(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamptz": pa.timestamp("us", tz="UTC"),
}
_TEXT_FORMS = {
    "bigint": r"-?\d{1,18}",
    "integer": r"-?\d{1,9}",
    "text": r"[^\x00]*",
    "boolean": r"true|false",
    "date": r"\d{4}-\d\d-\d\d",
    "timestamptz": r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,6})?(Z|[+-]\d\d:\d\d)",
}


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool

    @classmethod
    def parse(cls, name: str, text: str) -> Self:
        type_ = text.removesuffix(" null")
        if type_ not in _ARROW_TYPES and not _NUMERIC.match(type_):
            raise ValueError(f"{name}: unknown type {text!r}")
        return cls(name, type_, nullable=text.endswith(" null"))

    @property
    def arrow(self) -> pa.DataType:
        if numeric := _NUMERIC.match(self.type):
            return pa.decimal128(int(numeric[1]), int(numeric[2]))
        return _ARROW_TYPES[self.type]

    @property
    def text_form(self) -> str:
        """What a value looks like when it arrives as text, as a regular expression.

        Stricter than a cast, which would round 12.5 to an integer and take a time without a zone.
        """
        if numeric := _NUMERIC.match(self.type):
            whole, decimals = int(numeric[1]) - int(numeric[2]), int(numeric[2])
            return rf"-?\d{{1,{whole}}}(\.\d{{1,{decimals}}})?"
        return _TEXT_FORMS[self.type]

    @property
    def postgres(self) -> str:
        """The type as PostgreSQL's format_type() prints it."""
        return "timestamp with time zone" if self.type == "timestamptz" else self.type


class TableContract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    source: Source
    table: str
    description: str
    load: Load
    key: str = "id"
    # When a row was last changed; when an event happened; the day a line in a file is about.
    changed_at: str = "updated_at"
    # Of the files that have the same values in these columns only the last one counts.
    one_file_per: list[str] = Field(default_factory=list)
    # How long after its changed_at a row can still turn up. A database can be asked what is on its
    # way, a partner's API cannot.
    late_by_hours: int = Field(default=0, ge=0)
    # How old the newest row may be before somebody has to ask the source. Only for a table that
    # something is added to all the time.
    fresh_within_hours: int | None = Field(default=None, ge=1)
    declared: dict[str, str] = Field(alias="columns", min_length=1)
    not_shared: dict[str, str] = Field(default_factory=dict)
    # What must hold for a row, as SQL over its columns. A row that breaks a rule is rejected; one
    # for which a rule is null is not, as with a database's CHECK. Only for data from outside: the
    # shop's own database has its constraints.
    rules: dict[str, str] = Field(default_factory=dict)
    # A larger share of rejected rows means that something is wrong with the source.
    rejected_share_allowed: float = Field(default=0.0, ge=0.0, lt=1.0)

    @field_validator("table")
    @classmethod
    def _table_is_a_plain_name(cls, table: str) -> str:
        if not _NAME.match(table):
            raise ValueError(f"{table!r} is not a plain lower-case name")
        return table

    @field_validator("declared")
    @classmethod
    def _columns_are_readable(cls, declared: dict[str, str]) -> dict[str, str]:
        for name, type_ in declared.items():
            if not _NAME.match(name):
                raise ValueError(f"{name!r} is not a plain lower-case name")
            Column.parse(name, type_)
        return declared

    @model_validator(mode="after")
    def _roles_point_at_shared_columns(self) -> Self:
        roles = [("key", self.key), *(("one_file_per", name) for name in self.one_file_per)]
        roles.append(("changed_at", self.changed_at))
        for role, name in roles:
            if name not in self.declared:
                raise ValueError(f"{role} is {name!r}, which is not one of the columns")
        if both := self.declared.keys() & self.not_shared.keys():
            raise ValueError(f"both shared and not shared: {', '.join(sorted(both))}")
        return self

    @model_validator(mode="after")
    def _load_and_rules_suit_the_source(self) -> Self:
        if self.load not in _LOADS[self.source]:
            raise ValueError(f"load is {self.load!r}, which there is not for the {self.source}")
        if (self.load == "files") != bool(self.one_file_per):
            raise ValueError("one_file_per is for files, and they need it")
        if self.source == "shop" and (self.rules or self.rejected_share_allowed):
            raise ValueError("rows of the shop's own database are never rejected")
        return self

    @property
    def can_reject(self) -> bool:
        """Whoever sends the data can send anything, so a row may not fit the contract."""
        return self.source != "shop"

    @cached_property
    def columns(self) -> tuple[Column, ...]:
        return tuple(Column.parse(name, type_) for name, type_ in self.declared.items())

    @property
    def column_names(self) -> list[str]:
        return list(self.declared)

    @property
    def arrow_schema(self) -> pa.Schema:
        return pa.schema([(column.name, column.arrow) for column in self.columns])


def parse_contract(text: str, name: str, source: Source = "shop") -> TableContract:
    try:
        contract = TableContract.model_validate(tomllib.loads(text) | {"source": source})
    except (tomllib.TOMLDecodeError, ValidationError) as error:
        raise ContractError(f"contract {name}: {error}") from error
    if contract.table != name.removesuffix(".toml"):
        raise ContractError(f"contract {name}: describes {contract.table}, so the name is wrong")
    return contract


def _files(source: Source) -> Iterable[Traversable]:
    folder = resources.files("marketplace_lakehouse.contracts") / source
    return sorted((f for f in folder.iterdir() if f.name.endswith(".toml")), key=lambda f: f.name)


def load_contracts() -> dict[str, TableContract]:
    """Every contract by table name: the shop's tables first, each source in alphabetical order."""
    contracts = [
        parse_contract(file.read_text("utf-8"), file.name, source)
        for source in SOURCES
        for file in _files(source)
    ]
    return {contract.table: contract for contract in contracts}
