"""What a lake is made of, wherever it is: a catalog of tables, and an engine that runs SQL on
them. `here` has the one from compose.yaml and `aws` the one that Terraform makes."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from pyiceberg.catalog import Catalog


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


class Lake(Protocol):
    @property
    def catalog(self) -> Catalog: ...

    @property
    def engine(self) -> Engine: ...

    def prepare(self) -> None:
        """Makes what the first load needs. Safe to repeat."""

    def empty(self) -> None:
        """Deletes every table and its files."""
