"""Change capture: Debezium in Kafka Connect, reading the shop's log into Kafka."""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import httpx
import psycopg

from marketplace_lakehouse.config import Settings
from marketplace_lakehouse.contracts import PUBLICATION, TableContract
from marketplace_lakehouse.errors import SourceError

# None of these ends by waiting.
_AT_REST = ("MISSING", "STOPPED", "PAUSED")

# The shop's side of the capture: how far it is, and how much log the shop keeps for it. A slot is
# lost when capture was down for so long that the shop has thrown away what came after it.
_SLOT = """
SELECT
    confirmed_flush_lsn,
    wal_status = 'lost' OR invalidation_reason IS NOT NULL,
    coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint
FROM pg_replication_slots
WHERE slot_name = %s
"""


@dataclass(frozen=True)
class Slot:
    confirmed: str
    lost: bool
    kept_bytes: int


class ChangeCapture:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._name = settings.shop_database
        self._slot_name = f"{settings.shop_database}_lake"

    def start(self, contracts: Iterable[TableContract]) -> None:
        """Safe to repeat. The first start copies the tables, later ones go on from the log."""
        captured = [contract for contract in contracts if contract.load == "changes"]
        self._call("PUT", f"/connectors/{self._name}/config", self._config(captured))

    def wait_until_running(self, timeout_seconds: float = 90) -> None:
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            state = self.state()
            if state == "RUNNING":
                return
            if state.startswith("FAILED"):
                raise SourceError(f"change capture failed: {state.removeprefix('FAILED ')}")
            time.sleep(0.5)
        raise SourceError(f"change capture is not running after {timeout_seconds:.0f} s: {state}")

    def state(self) -> str:
        """RUNNING, FAILED with the reason, or what else the connector is doing."""
        status = self._call("GET", f"/connectors/{self._name}/status", missing_is_none=True)
        if status is None:
            return "MISSING"
        if not status["tasks"]:
            connector = str(status["connector"]["state"])
            return "STARTING" if connector == "RUNNING" else connector
        task = status["tasks"][0]
        reason = task.get("trace", "").split("\n", 1)[0]
        return f"{task['state']} {reason}".strip()

    def slot(self) -> Slot | None:
        with self._shop() as connection:
            return self._slot_seen_by(connection)

    def wait_until_captured(self, timeout_seconds: float = 300) -> None:
        """Returns once everything committed in the shop before this call is in Kafka."""
        with self._shop() as connection:
            # A mark of our own in the log. A slot counts as confirmed up to where it was created,
            # so without one this would return while Debezium is still copying the tables.
            row = connection.execute(
                "SELECT pg_logical_emit_message(true, 'mlh', 'captured up to here')::text"
            ).fetchone()
            assert row is not None  # noqa: S101  # the function always returns a row
            mark: str = row[0]
            deadline = time.monotonic() + timeout_seconds
            while time.monotonic() < deadline:
                slot = self._slot_seen_by(connection)
                if slot is not None and slot.lost:
                    # Debezium itself goes on trying for half an hour, and says it is running.
                    raise SourceError(
                        "the shop no longer has the changes after the last capture. "
                        "`mlh recapture` copies the tables again"
                    )
                # Debezium confirms a position to the shop only after Kafka has the changes.
                if slot is not None and _place(slot.confirmed) >= _place(mark):
                    return
                state = self.state()
                if state.startswith("FAILED"):
                    raise SourceError(f"change capture failed: {state.removeprefix('FAILED ')}")
                if state in _AT_REST:
                    raise SourceError(f"nothing is being captured: the connector is {state}")
                time.sleep(0.2)
        raise SourceError(
            f"changes up to {mark} are not in Kafka after {timeout_seconds:.0f} s. "
            "Kafka Connect's log may say why"
        )

    def remove(self) -> None:
        """Forgets the connector and how far it was. The next start copies the tables.

        The shop goes on keeping its log for the slot until drop_slot().
        """
        if self.state() == "MISSING":
            return
        self._call("PUT", f"/connectors/{self._name}/stop")
        deadline = time.monotonic() + 60
        while True:
            try:
                self._call("DELETE", f"/connectors/{self._name}/offsets")
                break
            except SourceError:
                # Connect refuses while the connector is still stopping.
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)
        self._call("DELETE", f"/connectors/{self._name}")

    def drop_slot(self) -> None:
        with self._shop() as connection:
            deadline = time.monotonic() + 60
            while True:
                try:
                    connection.execute(
                        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
                        "WHERE slot_name = %s",
                        [self._slot_name],
                    )
                except psycopg.errors.ObjectInUse:
                    # Debezium's session ends a moment after its connector.
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.5)
                else:
                    return

    def _shop(self) -> psycopg.Connection:
        return psycopg.connect(self._settings.shop_conninfo("lake_cdc"), autocommit=True)

    def _slot_seen_by(self, connection: psycopg.Connection) -> Slot | None:
        row = connection.execute(_SLOT, [self._slot_name]).fetchone()
        return Slot(*row) if row else None

    def _config(self, contracts: list[TableContract]) -> dict[str, str]:
        settings = self._settings
        tables = {f"public.{contract.table}": contract.column_names for contract in contracts}
        return {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": settings.connect_shop_host,
            "database.port": str(settings.connect_shop_port),
            "database.dbname": settings.shop_database,
            "database.user": "lake_cdc",
            # Kafka Connect fills this in from its own environment; the password is not stored.
            "database.password": "${env:SHOP_CDC_PASSWORD}",
            "plugin.name": "pgoutput",
            "slot.name": self._slot_name,
            "publication.name": PUBLICATION,
            "publication.autocreate.mode": "disabled",
            "table.include.list": ",".join(tables),
            # The first copy asks for these columns only; it may not read the others.
            "column.include.list": ",".join(
                f"{table}.{column}" for table, columns in tables.items() for column in columns
            ),
            "topic.prefix": settings.shop_database,
            "topic.creation.default.partitions": "1",
            "topic.creation.default.replication.factor": "1",
            "topic.creation.default.retention.ms": str(7 * 24 * 3600 * 1000),
            "snapshot.mode": "initial",
            "decimal.handling.mode": "string",
            "time.precision.mode": "isostring",
            "tombstones.on.delete": "false",
            # The marks wait_until_captured() leaves in the log are not for Kafka.
            "message.prefix.exclude.list": "mlh",
            # By default an emptied table is skipped, and the lake would keep its rows.
            "skipped.operations": "none",
            # Keeps the slot moving, and the shop's log short, while the tables are quiet.
            "heartbeat.interval.ms": "1000",
            "status.update.interval.ms": "1000",
            "poll.interval.ms": "100",
            # The first copy of a table is hundreds of thousands of small messages.
            "max.batch.size": "8192",
            "max.queue.size": "32768",
            "producer.override.batch.size": "1048576",
            "producer.override.linger.ms": "20",
            "producer.override.compression.type": "zstd",
        }

    def _call(
        self,
        method: str,
        path: str,
        body: dict[str, str] | None = None,
        *,
        missing_is_none: bool = False,
    ) -> Any:
        try:
            response = httpx.request(
                method, f"{self._settings.connect_url}{path}", json=body, timeout=60
            )
            if missing_is_none and response.status_code == httpx.codes.NOT_FOUND:
                return None
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            raise SourceError(
                f"Kafka Connect refused {method} {path}: {error.response.text}"
            ) from error
        except httpx.HTTPError as error:
            raise SourceError(
                f"Kafka Connect does not answer at {self._settings.connect_url}: {error}"
            ) from error
        return response.json() if response.content else None


def _place(lsn: str) -> int:
    """A place in the shop's log, such as 1/8C51F478, as a number."""
    high, low = lsn.split("/")
    return (int(high, 16) << 32) + int(low, 16)
