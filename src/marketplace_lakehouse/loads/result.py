"""What a load has done."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Mode = Literal["full", "incremental", "changes", "events", "files", "up to date"]


@dataclass(frozen=True)
class Loaded:
    table: str
    mode: Mode
    rows: int = 0
    # How many of the rows do not fit their contract.
    rejected: int = 0
