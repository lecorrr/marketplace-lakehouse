"""Messages recorded from Debezium 3.7.1 reading PostgreSQL 18, not written by hand."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from marketplace_lakehouse.sources.messages import Message

_RECORDED = Path(__file__).parents[1] / "fixtures" / "debezium"


def recorded(table: str) -> list[dict[str, Any]]:
    lines = (_RECORDED / f"{table}.jsonl").read_text("utf-8").splitlines()
    return [json.loads(line) for line in lines]


def message(event: dict[str, Any]) -> Message:
    key = None if event["key"] is None else json.dumps(event["key"]).encode()
    return Message(event["offset"], key, json.dumps(event["value"]).encode())
