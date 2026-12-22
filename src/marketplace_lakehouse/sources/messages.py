"""A Kafka message without Kafka's client."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Message:
    offset: int
    key: bytes | None  # a truncated table has none
    value: bytes
    arrived_ms: int = 0
