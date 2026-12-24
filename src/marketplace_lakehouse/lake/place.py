"""What a lake is made of, wherever it is: a catalog of tables, and an engine that runs SQL on
them. `here` has the one from compose.yaml and `aws` the one that Terraform makes."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from pyiceberg.catalog import Catalog

# The schemas that dbt makes, see warehouse/dbt_project.yml.
MADE_BY_DBT = ("prep", "marts")


@dataclass(frozen=True)
class Cost:
    """What an engine has cost in the last seven days. Free trials and credits come off the bill
    only later."""

    engine: str
    # Such as "0.50 RPU-hours".
    used: str
    # None where nobody has written down the price.
    usd: float | None = None
    # Such as "$0.374 each".
    price: str = ""


class Engine(Protocol):
    """Runs the warehouse's models for dbt, and answers questions about its tables."""

    def prepare(self) -> None:
        """Shows it where the lake is. Safe to repeat."""

    def forget(self) -> None:
        """Takes that back, and with it what the engine keeps for itself."""

    def query(self, sql: str, parameters: Sequence[object] = ()) -> list[dict[str, Any]]:
        """A `?` in the statement stands for a parameter. All times come with their zone, UTC."""

    def for_dbt(self) -> Mapping[str, str]:
        """The variables that warehouse/profiles.yml asks for."""

    def cost(self) -> Cost | None:
        """None if it runs on this machine."""


class Lake(Protocol):
    @property
    def catalog(self) -> Catalog: ...

    @property
    def engine(self) -> Engine: ...

    def prepare(self) -> None:
        """Makes what the first load needs. Safe to repeat."""

    def empty(self) -> None:
        """Deletes every table and its files."""
