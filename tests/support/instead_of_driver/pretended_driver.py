"""What takes the place of redshift_connector in the tests: every statement goes to the stand-in in
redshift.py. dbt loads this too, in an environment of its own, so it needs only what both have."""

from __future__ import annotations

from collections.abc import Sequence
from multiprocessing import AuthenticationError
from multiprocessing.connection import Client
from typing import Any, Self

from redshift_connector.error import InterfaceError, ProgrammingError


def connect(*, host: str, port: int, user: str, password: str, **_: Any) -> Connection:
    try:
        return Connection(Client((host, port), authkey=password.encode()))
    except AuthenticationError as error:
        raise InterfaceError(
            {"C": "28000", "M": f'password authentication failed for user "{user}"'}
        ) from error


class Connection:
    def __init__(self, line: Any) -> None:
        self._line = line
        self.autocommit = False

    def cursor(self) -> Cursor:
        return Cursor(self._line)

    def commit(self) -> None:
        """Every statement that is not between a BEGIN and a COMMIT is by itself."""

    rollback = commit

    def close(self) -> None:
        self._line.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Cursor:
    def __init__(self, line: Any) -> None:
        self._line = line
        self._rows: list[tuple[object, ...]] = []
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = -1
        self.paramstyle = "format"

    def execute(self, sql: str, parameters: Sequence[object] | None = None) -> Self:
        self._line.send((sql, tuple(parameters or ())))
        refused, names, self._rows = self._line.recv()
        if refused:
            raise ProgrammingError(refused)
        # The second is the number of a type, which nobody asks for.
        self.description = [(name, None, None, None, None, None, None) for name in names] or None
        self.rowcount = len(self._rows)
        return self

    def fetchall(self) -> tuple[tuple[object, ...], ...]:
        rows, self._rows = tuple(self._rows), []
        return rows

    def fetchone(self) -> tuple[object, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def close(self) -> None:
        self._rows = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
