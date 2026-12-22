"""Parcels over HTTP, with a partner's habits.

Whoever asks too fast is told to wait, now and then a request fails, and an update can be asked for
up to six hours after the time it carries.
"""

from __future__ import annotations

import base64
import binascii
import secrets
import threading
import time
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from psycopg.conninfo import make_conninfo
from psycopg.rows import class_row
from pydantic import AwareDatetime, BaseModel, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

LARGEST_PAGE = 500
_FIRST = datetime(1970, 1, 1, tzinfo=UTC)

_PAGE = """
SELECT tracking_number, status, weight_g, cost, recipient_name, recipient_phone,
    accepted_at, delivered_at, updated_at, id
FROM carrier.parcels
WHERE updated_at < %(before)s AND (updated_at, id) > (%(after)s, %(after_id)s)
ORDER BY updated_at, id
LIMIT %(limit)s
"""


class CarrierSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CARRIER_", frozen=True)

    api_key: SecretStr
    db_host: str = "127.0.0.1"
    db_port: int = 5432
    db_name: str = "shop"
    db_password: SecretStr
    requests_per_second: float = 20.0
    # One request in this many fails. 0 for none.
    fail_every: int = 25


class Parcel(BaseModel):
    tracking_number: str
    status: Literal["accepted", "in_transit", "at_branch", "delivered"]
    weight_g: int
    cost: Decimal
    recipient_name: str
    recipient_phone: str
    accepted_at: datetime
    delivered_at: datetime | None
    updated_at: datetime


class _Stored(Parcel):
    id: int


class Page(BaseModel):
    parcels: list[Parcel]
    # What to send as `after` for the next page; null on the last one.
    next: str | None


class Traffic:
    """Counts requests: refuses those that come too fast, and fails some of the others."""

    def __init__(self, per_second: float, fail_every: int) -> None:
        self._per_second = per_second
        self._fail_every = fail_every
        self._allowed = per_second
        self._counted_at = time.monotonic()
        self._served = 0
        self._lock = threading.Lock()

    def let_in(self) -> None:
        with self._lock:
            now = time.monotonic()
            earned = (now - self._counted_at) * self._per_second
            self._allowed = min(self._per_second, self._allowed + earned)
            self._counted_at = now
            if self._allowed < 1:
                raise HTTPException(
                    status.HTTP_429_TOO_MANY_REQUESTS, "too fast", {"Retry-After": "1"}
                )
            self._allowed -= 1
            self._served += 1
            if self._fail_every and self._served % self._fail_every == 0:
                raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "try again")


def create_app(settings: CarrierSettings | None = None) -> FastAPI:
    ours = settings or CarrierSettings()
    traffic = Traffic(ours.requests_per_second, ours.fail_every)
    conninfo = make_conninfo(
        host=ours.db_host,
        port=ours.db_port,
        dbname=ours.db_name,
        user="carrier_api",
        password=ours.db_password.get_secret_value(),
        connect_timeout=5,
    )
    app = FastAPI(title="Parcels", version="1")

    def check_key(x_api_key: Annotated[str, Header()] = "") -> None:
        if not secrets.compare_digest(x_api_key.encode(), ours.api_key.get_secret_value().encode()):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "unknown key")

    @app.exception_handler(psycopg.OperationalError)
    def no_database(_: Request, __: psycopg.OperationalError) -> JSONResponse:
        return JSONResponse({"detail": "try again"}, status.HTTP_503_SERVICE_UNAVAILABLE)

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        """Says nothing about the database: that is there only once somebody opens a shop."""
        return {"status": "ok"}

    @app.get("/v1/parcels", dependencies=[Depends(check_key), Depends(traffic.let_in)])
    def parcels(
        updated_to: AwareDatetime,
        updated_from: AwareDatetime = _FIRST,
        after: str | None = None,
        limit: Annotated[int, Query(ge=1, le=LARGEST_PAGE)] = LARGEST_PAGE,
    ) -> Page:
        """Parcels as they are now, last updated in `updated_from <= updated_at < updated_to`, the
        longest unchanged first. Pages do not shift while parcels change."""
        after_time, after_id = _read_place(after) if after else (updated_from, 0)
        with (
            psycopg.connect(conninfo) as connection,
            connection.cursor(row_factory=class_row(_Stored)) as cursor,
        ):
            found = cursor.execute(
                _PAGE,
                {
                    "before": updated_to,
                    "after": after_time,
                    "after_id": after_id,
                    "limit": limit,
                },
            ).fetchall()
        more = len(found) == limit
        return Page(
            parcels=[Parcel.model_validate(parcel, from_attributes=True) for parcel in found],
            next=_place(found[-1]) if more else None,
        )

    return app


def _place(parcel: _Stored) -> str:
    text = f"{parcel.updated_at.astimezone(UTC).isoformat()} {parcel.id}"
    return base64.urlsafe_b64encode(text.encode()).decode()


def _read_place(text: str) -> tuple[datetime, int]:
    try:
        moment, id_ = base64.urlsafe_b64decode(text).decode().split(" ")
        return datetime.fromisoformat(moment), int(id_)
    except (binascii.Error, ValueError) as error:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "`after` is not from this API") from error
